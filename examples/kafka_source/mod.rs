//! Kafka input with manual commits.

use confluent_kafka::{
    common::{Error, serialization::Deserializer},
    consumer::{Consumer, ConsumerConfig, KafkaConsumer},
};
use std::{collections::VecDeque, future::pending, time::Duration};
use tokio::{runtime::Handle, task::yield_now};
use tokio_keyed_executor::Source;

const POLL_TIMEOUT: Duration = Duration::from_millis(500);

/// A Kafka source subscribed to one or more topics with manual commits.
///
/// Call [`Self::builder`] followed by [`KafkaSourceBuilder::subscribe_with_topics`]
/// to create a source. A null record key or value is a terminal read error.
///
/// The source waits for every record from a nonempty poll to finish before
/// calling `commit_async` and polling again. On graceful shutdown it calls
/// `commit_sync` before closing, unless some records are still buffered.
/// Kafka can redeliver uncommitted records, including work that already finished.
pub struct KafkaSource<Key: Send + Sync + 'static, Value: Send + Sync + 'static> {
    // Only flush and Drop take the consumer, just before closing it.
    consumer: Option<KafkaConsumer<Key, Value>>,
    buffered: VecDeque<(Key, Value)>,
    in_flight: usize,
    dirty: bool,
}

impl<Key, Value> KafkaSource<Key, Value>
where
    Key: Send + Sync + 'static,
    Value: Send + Sync + 'static,
{
    /// Validate the commit settings and create a consumer ready for subscription.
    ///
    /// # Errors
    ///
    /// Returns an error if `group.id` is missing or empty, if `enable.auto.commit`
    /// is not `false`, or if [`KafkaConsumer::new`] fails. Automatic commits could
    /// acknowledge records that are still buffered or running.
    pub fn builder(
        config: ConsumerConfig,
        key_deserializer: impl Deserializer<Key>,
        value_deserializer: impl Deserializer<Value>,
    ) -> Result<KafkaSourceBuilder<Key, Value>, Error> {
        if config.get_string(ConsumerConfig::GROUP_ID_CONFIG)?.is_none_or(str::is_empty) {
            return Err(Error::config_message("KafkaSource requires a nonempty group.id"));
        }
        if config.get_boolean(ConsumerConfig::ENABLE_AUTO_COMMIT_CONFIG)? != Some(false) {
            return Err(Error::config_message("KafkaSource requires enable.auto.commit=false"));
        }
        let consumer = KafkaConsumer::new(config, key_deserializer, value_deserializer)?;
        let source = Self { consumer: Some(consumer), buffered: VecDeque::new(), in_flight: 0, dirty: false };
        Ok(KafkaSourceBuilder { source })
    }
}

/// A Kafka consumer awaiting topic subscription. Created by [`KafkaSource::builder`].
#[must_use = "call subscribe_with_topics to obtain a KafkaSource"]
pub struct KafkaSourceBuilder<Key: Send + Sync + 'static, Value: Send + Sync + 'static> {
    // Reuse KafkaSource's cleanup if subscription fails or is cancelled.
    source: KafkaSource<Key, Value>,
}

impl<Key: Send + Sync + 'static, Value: Send + Sync + 'static> KafkaSourceBuilder<Key, Value> {
    /// Subscribe to topics and return the source for [`tokio_keyed_executor::KeyedExecutor::new`].
    ///
    /// # Errors
    ///
    /// Returns an error if the topic list is empty or the consumer fails to subscribe.
    pub async fn subscribe_with_topics(mut self, topics: Vec<String>) -> Result<KafkaSource<Key, Value>, Error> {
        // Kafka treats an empty list as an unsubscribe request.
        if topics.is_empty() {
            return Err(Error::local_illegal_argument("KafkaSource requires at least one topic"));
        }
        self.source.consumer.as_mut().unwrap().subscribe_with_topics(topics).await?;
        Ok(self.source)
    }
}

impl<Key, Value> Source<Key, Value> for KafkaSource<Key, Value>
where
    Key: Clone + Send + Sync + 'static,
    Value: Clone + Send + Sync + 'static,
{
    type Error = Error;

    async fn read_batch(&mut self, buffer: &mut Vec<(Key, Value)>, limit: usize) -> Result<usize, Error> {
        if self.buffered.is_empty() {
            if self.in_flight > 0 {
                return pending().await;
            }
            let consumer = self.consumer.as_mut().unwrap();
            if self.dirty {
                consumer.commit_async().await?;
                self.dirty = false;
            }
            let records = loop {
                let records = consumer.poll(POLL_TIMEOUT).await?;
                if !records.is_empty() {
                    break records;
                }
                yield_now().await;
            };
            for record in &records {
                let (Some(key), Some(value)) = (record.key(), record.value()) else {
                    let field = if record.key().is_none() { "key" } else { "value" };
                    return Err(Error::serialization(format!("null {field} in {}-{} at offset {}", record.topic(), record.partition(), record.offset())));
                };
                self.buffered.push_back((key.clone(), value.clone()));
            }
        }
        let count = limit.min(self.buffered.len());
        self.in_flight += count;
        buffer.extend(self.buffered.drain(..count));
        Ok(count)
    }

    fn on_processed(&mut self, _key: &Key) {
        self.in_flight -= 1;
        self.dirty = true;
    }

    async fn flush(mut self) -> Result<(), Error> {
        let consumer = self.consumer.as_mut().unwrap();
        // Confirm the final positions even if the last commit was asynchronous.
        let commit = if self.in_flight == 0 && self.buffered.is_empty() { consumer.commit_sync().await } else { Ok(()) };
        let close = self.consumer.take().unwrap().close().await;
        commit.and(close)
    }
}

impl<Key: Send + Sync + 'static, Value: Send + Sync + 'static> Drop for KafkaSource<Key, Value> {
    fn drop(&mut self) {
        // An abort or error can skip flush or interrupt the final commit.
        if let Some(mut consumer) = self.consumer.take()
            && let Ok(handle) = Handle::try_current()
        {
            handle.spawn(async move { consumer.close().await });
        }
    }
}
