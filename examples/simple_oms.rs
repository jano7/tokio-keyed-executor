use confluent_kafka::{
    common::serialization::StringDeserializer,
    consumer::{Consumer, ConsumerConfig, KafkaConsumer},
};
use std::{collections::HashMap, time::Duration};

type ClOrdId = String;
type Err = String;

#[derive(Clone)]
pub enum Side {
    Buy,
    Sell,
}

pub enum OrderRequest {
    NewOrder {
        client_order_id: ClOrdId,
        side: Side,
        qty: u32,
        limit_price: Option<f32>,
    },
    OrderAmend,
    OrderCancel,
}

pub enum OrderEvent {
    OrderAccepted,
    OrderAmended,
    OrderCanceled,
    OrderExecuted,
    OrderRequestRejected,
}

#[derive(Clone)]
pub enum OrderStatus {
    New,
    Working,
    Cancelling,
    Amending,
    Cancelled,
    Executed,
}

#[derive(Clone)]
pub struct Order {
    pub client_order_id: ClOrdId,
    pub order_id: Option<u64>,
    pub side: Side,
    pub requested_qty: u32,
    pub filled_qty: u32,
    pub last_event_id: Option<u64>,
    pub status: OrderStatus,
}

pub struct OrderStore {
    orders: HashMap<String, Order>,
}

impl OrderStore {
    pub async fn save(&mut self, order: Order) -> Result<(), Err> {
        self.orders.insert(order.client_order_id.clone(), order);
        Ok(())
    }

    pub async fn load(&self, client_order_id: &ClOrdId) -> Result<Option<Order>, Err> {
        let order = self.orders.get(client_order_id).cloned();
        Ok(order)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let props = HashMap::from([
        (
            "bootstrap.servers".to_string(),
            "localhost:9092".to_string(),
        ),
        ("group.id".to_string(), "my-group".to_string()),
        ("group.protocol".to_string(), "consumer".to_string()),
        ("auto.offset.reset".to_string(), "earliest".to_string()),
        ("enable.auto.commit".to_string(), "false".to_string()),
    ]);
    let config = ConsumerConfig::new(&props)?;
    let mut consumer = KafkaConsumer::<String, String>::new(
        config,
        StringDeserializer::new(),
        StringDeserializer::new(),
    )?;

    consumer
        .subscribe_with_topics(vec!["my-topic".to_string()])
        .await?;

    loop {
        let records = consumer.poll(Duration::from_millis(500)).await?;
        for record in &records {
            println!(
                "{} [{}] at offset {}: key={:?} value={:?}",
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                record.value()
            );
        }
        if !records.is_empty() {
            consumer.commit_async().await?;
        }
    }
}
