use confluent_kafka::{
    common::serialization::StringDeserializer,
    consumer::{Consumer, ConsumerConfig, KafkaConsumer},
};
use std::{collections::HashMap, time::Duration};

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
