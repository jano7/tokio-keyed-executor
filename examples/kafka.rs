mod kafka_source;

use confluent_kafka::{
    common::serialization::{StringDeserializer, StringSerializer},
    consumer::ConsumerConfig,
    producer::{KafkaProducer, Producer, ProducerConfig, ProducerRecord},
};
use kafka_source::KafkaSource;
use std::{collections::HashMap, error::Error, future};
use testcontainers_modules::{
    kafka::apache::{KAFKA_PORT, Kafka},
    testcontainers::{ImageExt, runners::AsyncRunner},
};
use tokio::sync::mpsc;
use tokio_keyed_executor::KeyedExecutor;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let kafka = Kafka::default().with_tag("4.0.1").start().await?;
    let mut props = HashMap::from([("bootstrap.servers".into(), kafka.get_endpoint(KAFKA_PORT).await?.to_string())]);
    let producer = KafkaProducer::<String, String>::new(ProducerConfig::new(&props)?, StringSerializer::new(), StringSerializer::new())?;
    let readings = [("meter.a", "42"), ("meter.b", "10"), ("meter.a", "43")];
    for (meter, reading) in readings {
        let record = ProducerRecord::with_key("readings".into(), Some(meter.into()), Some(reading.into()));
        producer.send(record).await?.get().await?;
    }
    producer.close().await?;

    props.insert("group.id".into(), "meters".into());
    props.insert("group.protocol".into(), "consumer".into());
    props.insert("auto.offset.reset".into(), "earliest".into());
    props.insert("enable.auto.commit".into(), "false".into());
    let builder = KafkaSource::builder(ConsumerConfig::new(&props)?, StringDeserializer::new(), StringDeserializer::new())?;
    let source = builder.subscribe_with_topics(vec!["readings".into()]).await?;
    let (done, mut processed) = mpsc::unbounded_channel();
    let mut handle = KeyedExecutor::new(source).spawn(move |meter, reading| {
        println!("{meter} recorded {reading}");
        future::ready(done.send(()))
    });

    // Drain and commit the sample readings before stopping the broker.
    for _ in readings {
        if processed.recv().await.is_none() {
            break;
        }
    }
    handle.cancel();
    handle.join().await.unwrap()?;
    Ok(())
}
