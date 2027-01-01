mod kafka_source;

use confluent_kafka::{
    common::{
        Error as KafkaError,
        serialization::{Deserializer, Serializer, StringDeserializer, StringSerializer},
    },
    consumer::ConsumerConfig,
    producer::{KafkaProducer, Producer, ProducerConfig, ProducerRecord},
};
use kafka_source::KafkaSource;
use serde::{Deserialize, Serialize};
use std::{borrow::Cow, collections::HashMap, error::Error, sync::Arc, time::Duration};
use testcontainers_modules::{
    kafka::apache::{KAFKA_PORT, Kafka},
    testcontainers::{ImageExt, runners::AsyncRunner},
};
use tokio::{
    signal,
    sync::RwLock,
    time::{sleep, timeout},
};
use tokio_keyed_executor::{ExecutorError, ExecutorHandle, KeyedExecutor};

type OrderId = u32;
type Quantity = i32;
type Price = f32;
type Err = String;

#[derive(Clone, Debug, Deserialize, Serialize)]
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

pub struct OrderEventSerializer;

impl Serializer<OrderEvent> for OrderEventSerializer {
    async fn serialize<'a>(&'a self, topic: &'a str, event: Option<&'a OrderEvent>) -> Result<Option<Cow<'a, [u8]>>, KafkaError> {
        let Some(event) = event else { return Ok(None) };
        let bytes = serde_json::to_vec(event).map_err(|err| KafkaError::serialization(format!("failed to serialize order event on topic {topic}: {err}")))?;
        Ok(Some(Cow::Owned(bytes)))
    }
}

pub struct OrderEventDeserializer;

impl Deserializer<OrderEvent> for OrderEventDeserializer {
    async fn deserialize(&self, topic: &str, data: &[u8]) -> Result<OrderEvent, KafkaError> {
        serde_json::from_slice(data).map_err(|err| KafkaError::serialization(format!("invalid order event on topic {topic}: {err}")))
    }
}

#[derive(Clone, Debug)]
pub enum OrderStatus {
    Working,
    Cancelled,
    Filled,
}

#[derive(Clone, Debug)]
pub struct Order {
    pub order_id: OrderId,
    pub status: OrderStatus,
    pub quantity: Quantity,
    pub filled_quantity: Quantity,
    pub avg_price: Price,
    pub event_sequence: u64,
}

pub fn next_order_state(order: Option<Order>, event: OrderEvent) -> Result<Option<Order>, Err> {
    match (order, event) {
        (Some(order), event) if order.order_id != event.order_id() => Err(format!("order {} but event for order {}", order.order_id, event.order_id())),
        (Some(order), event) if order.event_sequence >= event.event_sequence() => Ok(None),
        (Some(order), _) if matches!(order.status, OrderStatus::Cancelled | OrderStatus::Filled) => {
            Err(format!("order {} is already {:?}", order.order_id, order.status))
        }
        (None, OrderEvent::OrderAccepted { order_id, quantity, .. }) if quantity <= 0 => {
            Err(format!("order {order_id} requires a positive quantity, got {quantity}"))
        }
        (None, OrderEvent::OrderAccepted { order_id, quantity, event_sequence }) => {
            Ok(Some(Order { order_id, status: OrderStatus::Working, quantity, filled_quantity: 0, avg_price: 0.0, event_sequence }))
        }
        (None, OrderEvent::OrderAmended { order_id, .. } | OrderEvent::OrderCanceled { order_id, .. } | OrderEvent::OrderExecuted { order_id, .. }) => {
            Err(format!("order {order_id} does not exist"))
        }
        (Some(_), OrderEvent::OrderAccepted { order_id, .. }) => Err(format!("order {order_id} already exists")),
        (Some(order), OrderEvent::OrderAmended { new_quantity, .. }) if new_quantity <= 0 || new_quantity < order.filled_quantity => {
            Err(format!("invalid amended quantity {new_quantity} for order {} with {} already filled", order.order_id, order.filled_quantity))
        }
        (Some(order), OrderEvent::OrderAmended { event_sequence, new_quantity, .. }) if order.filled_quantity == new_quantity => {
            Ok(Some(Order { status: OrderStatus::Filled, quantity: new_quantity, event_sequence, ..order }))
        }
        (Some(order), OrderEvent::OrderAmended { event_sequence, new_quantity, .. }) => Ok(Some(Order { quantity: new_quantity, event_sequence, ..order })),
        (Some(order), OrderEvent::OrderCanceled { event_sequence, .. }) if order.filled_quantity == 0 => {
            Ok(Some(Order { status: OrderStatus::Cancelled, event_sequence, ..order }))
        }
        (Some(order), OrderEvent::OrderCanceled { event_sequence, .. }) => {
            Ok(Some(Order { status: OrderStatus::Filled, quantity: order.filled_quantity, event_sequence, ..order }))
        }
        (Some(order), OrderEvent::OrderExecuted { event_sequence, fill_quantity, price, .. }) => {
            let remaining = order.quantity - order.filled_quantity;
            if fill_quantity <= 0 || fill_quantity > remaining {
                return Err(format!("invalid fill quantity {fill_quantity} for order {} with {remaining} remaining", order.order_id));
            }
            let filled_quantity = order.filled_quantity + fill_quantity;
            let status = if order.quantity == filled_quantity { OrderStatus::Filled } else { OrderStatus::Working };
            let avg_price = (order.filled_quantity as Price * order.avg_price + fill_quantity as Price * price) / filled_quantity as Price;
            Ok(Some(Order { event_sequence, status, filled_quantity, avg_price, ..order }))
        }
    }
}

#[derive(Default)]
pub struct OrderStore {
    orders: RwLock<HashMap<OrderId, Order>>,
}

impl OrderStore {
    pub async fn save(&self, order: Order) -> Result<(), Err> {
        self.orders.write().await.insert(order.order_id, order);
        Ok(())
    }

    pub async fn load(&self, order_id: &OrderId) -> Result<Option<Order>, Err> {
        let order = self.orders.read().await.get(order_id).cloned();
        Ok(order)
    }
}

#[derive(Default)]
pub struct SimpleOms {
    order_store: OrderStore,
}

impl SimpleOms {
    pub async fn update_order(&self, event: OrderEvent) -> Result<(), Err> {
        println!("{event:?}");
        let current = self.order_store.load(&event.order_id()).await?;
        match next_order_state(current, event) {
            Ok(Some(updated)) => {
                println!("{updated:?}");
                self.order_store.save(updated).await
            }
            Ok(None) => Ok(()), // duplicate event
            Err(reason) => {
                eprintln!("event rejected: {reason}");
                Ok(())
            }
        }
    }
}

const TOPIC: &str = "order-event";
const BACKOFF_TIMEOUT: Duration = Duration::from_secs(10);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

static ORDER_EVENTS: [OrderEvent; 5] = [
    OrderEvent::OrderAccepted { order_id: 1, event_sequence: 1, quantity: 100 },
    OrderEvent::OrderAccepted { order_id: 2, event_sequence: 2, quantity: 50 },
    OrderEvent::OrderAmended { order_id: 1, event_sequence: 3, new_quantity: 80 },
    OrderEvent::OrderCanceled { order_id: 2, event_sequence: 4 },
    OrderEvent::OrderExecuted { order_id: 1, event_sequence: 5, fill_quantity: 80, price: 12.50 },
];

async fn publish_sample_events(bootstrap_servers: &str) -> Result<(), Box<dyn Error>> {
    let props = HashMap::from([("bootstrap.servers".to_string(), bootstrap_servers.to_string())]);
    let producer = KafkaProducer::<String, OrderEvent>::new(ProducerConfig::new(&props)?, StringSerializer::new(), OrderEventSerializer)?;
    for event in &ORDER_EVENTS {
        let record = ProducerRecord::with_key(TOPIC.to_string(), Some(event.order_id().to_string()), Some(event.clone()));
        producer.send(record).await?.get().await?;
    }
    producer.close().await?;
    Ok(())
}

async fn create_order_event_source(bootstrap_servers: &str) -> Result<KafkaSource<String, OrderEvent>, KafkaError> {
    let props = HashMap::from([
        ("bootstrap.servers".to_string(), bootstrap_servers.to_string()),
        ("group.id".to_string(), "oms".to_string()),
        ("group.protocol".to_string(), "consumer".to_string()),
        ("auto.offset.reset".to_string(), "earliest".to_string()),
        ("enable.auto.commit".to_string(), "false".to_string()),
    ]);
    let config = ConsumerConfig::new(&props)?;
    let builder = KafkaSource::builder(config, StringDeserializer::new(), OrderEventDeserializer)?;
    builder.subscribe_with_topics(vec![TOPIC.to_string()]).await
}

async fn start_executor(bootstrap_servers: &str, oms: Arc<SimpleOms>) -> Result<ExecutorHandle<KafkaError, Err>, KafkaError> {
    let source = create_order_event_source(bootstrap_servers).await?;
    let handle_order_event = move |_: &String, event| {
        let oms = oms.clone();
        async move { oms.update_order(event).await }
    };
    Ok(KeyedExecutor::new(source).spawn(handle_order_event))
}

async fn stop_executor(mut executor: ExecutorHandle<KafkaError, Err>) -> Result<(), Box<dyn Error>> {
    executor.cancel();
    let result = match timeout(SHUTDOWN_TIMEOUT, executor.join()).await {
        Ok(result) => result,
        Err(_) => {
            eprintln!("shutdown timed out after {SHUTDOWN_TIMEOUT:?}, aborting executor");
            executor.abort();
            executor.join().await
        }
    };
    result.ok_or("executor closed")?.map_err(|err| format!("executor failed during shutdown: {err:?}").into())
}

async fn shutdown_signal() -> Result<(), Box<dyn Error>> {
    #[cfg(unix)]
    {
        let mut terminate = signal::unix::signal(signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = signal::ctrl_c() => result?,
            _ = terminate.recv() => {}
        }
    }

    #[cfg(not(unix))]
    signal::ctrl_c().await?;

    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    let kafka = Kafka::default().with_tag("4.0.1").start().await?;
    let bootstrap_servers = format!("{}:{}", kafka.get_host().await?, kafka.get_host_port_ipv4(KAFKA_PORT).await?);

    tokio::select! {
        biased;
        signal = &mut shutdown => return signal,
        result = publish_sample_events(&bootstrap_servers) => result?
    }

    let oms = Arc::new(SimpleOms::default());
    loop {
        let started = tokio::select! {
            biased;
            signal = &mut shutdown => return signal,
            result = start_executor(&bootstrap_servers, oms.clone()) => result,
        };
        let result = match started {
            Ok(mut executor) => tokio::select! {
                biased;
                signal = &mut shutdown => {
                    stop_executor(executor).await?;
                    return signal;
                }
                result = executor.join() => result.unwrap_or(Ok(())),
            },
            Err(err) => Err(ExecutorError::Source(err)),
        };
        match result {
            Ok(_) => return Err("executor closed unexpectedly".into()),
            Err(ExecutorError::Source(err)) if err.is_serialization_error() => return Err(Box::new(err)),
            Err(ExecutorError::Source(err)) => eprintln!("Kafka failed: {err}"),
            Err(ExecutorError::Task(err)) => eprintln!("order store failed: {err}"),
            Err(ExecutorError::Worker(err)) => return Err(err),
        }
        eprintln!("retrying in {BACKOFF_TIMEOUT:?}");
        tokio::select! {
            signal = &mut shutdown => return signal,
            _ = sleep(BACKOFF_TIMEOUT) => {}
        }
    }
}
