use confluent_kafka::{
    common::serialization::StringDeserializer,
    consumer::{Consumer, ConsumerConfig, KafkaConsumer},
};
use serde::Deserialize;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::sync::{RwLock, mpsc};
use tokio_keyed_executor::keyed_executor;

type OrderId = u32;
type Quantity = i32;
type Price = f32;
type Error = String;

#[derive(Clone, Deserialize)]
pub enum OrderEvent {
    OrderAccepted { event_sequence: u64, order_id: OrderId, quantity: Quantity },
    OrderAmended { event_sequence: u64, order_id: OrderId, new_quantity: Quantity },
    OrderCanceled { event_sequence: u64, order_id: OrderId },
    OrderExecuted { event_sequence: u64, order_id: OrderId, fill_quantity: Quantity, price: Price },
}

impl OrderEvent {
    pub fn event_sequence(&self) -> u64 {
        match self {
            Self::OrderAccepted { event_sequence, .. }
            | Self::OrderAmended { event_sequence, .. }
            | Self::OrderCanceled { event_sequence, .. }
            | Self::OrderExecuted { event_sequence, .. } => *event_sequence,
        }
    }

    pub fn order_id(&self) -> OrderId {
        match self {
            Self::OrderAccepted { order_id, .. }
            | Self::OrderAmended { order_id, .. }
            | Self::OrderCanceled { order_id, .. }
            | Self::OrderExecuted { order_id, .. } => *order_id,
        }
    }
}

#[derive(Clone)]
pub enum OrderStatus {
    Working,
    Cancelled,
    Filled,
}

#[derive(Clone)]
pub struct Order {
    pub order_id: OrderId,
    pub status: OrderStatus,
    pub quantity: Quantity,
    pub filled_quantity: Quantity,
    pub avg_price: Price,
    pub event_sequence: u64,
}

pub fn apply_event(order: Option<Order>, event: OrderEvent) -> Result<Order, Error> {
    match (order, event) {
        (Some(order), event) if order.order_id != event.order_id() => Err(format!("order {} but event for order {}", order.order_id, event.order_id())),
        (None, OrderEvent::OrderAccepted { order_id, quantity, event_sequence }) => {
            Ok(Order { order_id, status: OrderStatus::Working, quantity, filled_quantity: 0, avg_price: 0.0, event_sequence })
        }
        (None, OrderEvent::OrderAmended { order_id, .. } | OrderEvent::OrderCanceled { order_id, .. } | OrderEvent::OrderExecuted { order_id, .. }) => {
            Err(format!("order {order_id} does not exist"))
        }
        (Some(_), OrderEvent::OrderAccepted { order_id, .. }) => Err(format!("order {order_id} already exists")),
        (Some(order), OrderEvent::OrderAmended { event_sequence, new_quantity, .. }) if order.filled_quantity == new_quantity => {
            Ok(Order { status: OrderStatus::Filled, quantity: new_quantity, event_sequence, ..order })
        }
        (Some(order), OrderEvent::OrderAmended { event_sequence, new_quantity, .. }) => Ok(Order { quantity: new_quantity, event_sequence, ..order }),
        (Some(order), OrderEvent::OrderCanceled { event_sequence, .. }) if order.filled_quantity == 0 => {
            Ok(Order { status: OrderStatus::Cancelled, event_sequence, ..order })
        }
        (Some(order), OrderEvent::OrderCanceled { event_sequence, .. }) => Ok(Order { status: OrderStatus::Filled, event_sequence, ..order }),
        (Some(order), OrderEvent::OrderExecuted { event_sequence, fill_quantity, price, .. }) => {
            let filled_quantity = order.filled_quantity + fill_quantity;
            let status = if order.quantity == fill_quantity { OrderStatus::Filled } else { OrderStatus::Working };
            let avg_price = (order.filled_quantity as Price * order.avg_price + fill_quantity as Price * price) / filled_quantity as Price;
            Ok(Order { event_sequence, status, filled_quantity, avg_price, ..order })
        }
    }
}

#[derive(Default)]
pub struct OrderStore {
    orders: RwLock<HashMap<OrderId, Order>>,
}

impl OrderStore {
    pub async fn save(&self, order: Order) -> Result<(), Error> {
        self.orders.write().await.insert(order.order_id, order);
        Ok(())
    }

    pub async fn load(&self, order_id: &OrderId) -> Result<Option<Order>, Error> {
        let order = self.orders.read().await.get(order_id).cloned();
        Ok(order)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let props = HashMap::from([
        ("bootstrap.servers".to_string(), "localhost:9092".to_string()),
        ("group.id".to_string(), "my-group".to_string()),
        ("group.protocol".to_string(), "consumer".to_string()),
        ("auto.offset.reset".to_string(), "earliest".to_string()),
        ("enable.auto.commit".to_string(), "false".to_string()),
    ]);
    let config = ConsumerConfig::new(&props)?;
    let mut consumer = KafkaConsumer::<String, String>::new(config, StringDeserializer::new(), StringDeserializer::new())?;

    consumer.subscribe_with_topics(vec!["my-topic".to_string()]).await?;

    let order_store = Arc::new(OrderStore::default());

    let (sender, input) = mpsc::unbounded_channel();
    let (output, mut _results) = mpsc::unbounded_channel();
    keyed_executor(
        move |event: OrderEvent| {
            let order_store = order_store.clone();
            async move {
                let order = order_store.load(&event.order_id()).await?;
                let order = apply_event(order, event)?;
                order_store.save(order).await
            }
        },
        input,
        output,
    );

    loop {
        let records = consumer.poll(Duration::from_millis(500)).await?;
        for record in &records {
            let value = record.value().ok_or("order event record has no value")?;
            let event: OrderEvent = serde_json::from_str(value)?;
            sender.send((event.order_id(), event))?;
        }
        if !records.is_empty() {
            consumer.commit_async().await?;
        }
    }
}
