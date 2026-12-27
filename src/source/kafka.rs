//! Kafka input with manual commits.

use crate::Source;
use confluent_kafka::{
    common::{Error, serialization::Deserializer},
    consumer::{Consumer, ConsumerConfig, KafkaConsumer},
};
use std::{collections::VecDeque, future::pending, time::Duration};
use tokio::{runtime::Handle, task::yield_now};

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
pub struct KafkaSource<Key: Send + 'static, Value: Send + 'static, Client: Consumer<Key, Value> = KafkaConsumer<Key, Value>> {
    // Only flush and Drop take the consumer, just before closing it.
    consumer: Option<Client>,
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
    /// The executor accepts the source returned by [`KafkaSourceBuilder::subscribe_with_topics`].
    /// Passing the builder directly fails to compile.
    ///
    /// ```compile_fail,E0277
    /// use confluent_kafka::{common::serialization::StringDeserializer, consumer::ConsumerConfig};
    /// use tokio_keyed_executor::{KafkaSource, KeyedExecutor};
    ///
    /// fn start(config: ConsumerConfig) {
    ///     let builder = KafkaSource::builder(config, StringDeserializer::new(), StringDeserializer::new()).unwrap();
    ///     let _ = KeyedExecutor::new(builder);
    /// }
    /// ```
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
        Ok(KafkaSourceBuilder { source: Self::from_consumer(consumer) })
    }
}

impl<Key, Value, Client> KafkaSource<Key, Value, Client>
where
    Key: Send + 'static,
    Value: Send + 'static,
    Client: Consumer<Key, Value>,
{
    fn from_consumer(consumer: Client) -> Self {
        Self { consumer: Some(consumer), buffered: VecDeque::new(), in_flight: 0, dirty: false }
    }
}

/// A Kafka consumer awaiting topic subscription. Created by [`KafkaSource::builder`].
#[must_use = "call subscribe_with_topics to obtain a KafkaSource"]
pub struct KafkaSourceBuilder<Key: Send + Sync + 'static, Value: Send + Sync + 'static> {
    // Reuse KafkaSource's cleanup if subscription fails or is cancelled.
    source: KafkaSource<Key, Value>,
}

impl<Key: Send + Sync + 'static, Value: Send + Sync + 'static> KafkaSourceBuilder<Key, Value> {
    /// Subscribe to topics and return the source for [`crate::KeyedExecutor::new`].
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

impl<Key, Value, Client> Source<Key, Value> for KafkaSource<Key, Value, Client>
where
    Key: Clone + Send + 'static,
    Value: Clone + Send + 'static,
    Client: Consumer<Key, Value>,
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
                    return Err(Error::serialization(format!("null key or value in {}-{}", record.topic(), record.partition())));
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

impl<Key: Send + 'static, Value: Send + 'static, Client: Consumer<Key, Value>> Drop for KafkaSource<Key, Value, Client> {
    fn drop(&mut self) {
        // An abort or error can skip flush or interrupt the final commit.
        if let Some(mut consumer) = self.consumer.take()
            && let Ok(handle) = Handle::try_current()
        {
            handle.spawn(async move { consumer.close().await });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use confluent_kafka::{
        common::{TopicPartition, serialization::StringDeserializer},
        consumer::{ConsumerRecord, MockConsumer},
    };
    use std::collections::HashMap;

    type TestConsumer = MockConsumer<char, i64>;

    fn new_builder(group: Option<&str>, auto_commit: Option<&str>) -> Result<KafkaSourceBuilder<String, String>, Error> {
        let mut props =
            HashMap::from([("bootstrap.servers".to_string(), "127.0.0.1:9092".to_string()), ("group.protocol".to_string(), "consumer".to_string())]);
        if let Some(group) = group {
            props.insert("group.id".to_string(), group.to_string());
        }
        if let Some(auto_commit) = auto_commit {
            props.insert("enable.auto.commit".to_string(), auto_commit.to_string());
        }
        let config = ConsumerConfig::new(&props).unwrap();
        KafkaSource::builder(config, StringDeserializer::new(), StringDeserializer::new())
    }

    #[test]
    fn rejects_explicit_and_default_auto_commit() {
        for setting in [Some("true"), None] {
            let error = new_builder(Some("orders"), setting).err().unwrap();
            assert!(error.is_config_error());
            assert!(error.message().contains("enable.auto.commit=false"));
        }
    }

    #[test]
    fn rejects_missing_or_blank_consumer_group() {
        for group in [None, Some("  ")] {
            let error = new_builder(group, Some("false")).err().unwrap();
            assert!(error.is_config_error());
            assert!(error.message().contains("group.id"));
        }
    }

    #[tokio::test]
    async fn creates_and_subscribes_a_manual_commit_consumer() {
        let builder = new_builder(Some("orders"), Some("false")).unwrap();
        let mut source = builder.subscribe_with_topics(vec!["orders".to_string()]).await.unwrap();
        assert!(source.consumer.as_mut().unwrap().subscription().contains("orders"));
        source.flush().await.unwrap();
    }

    #[tokio::test]
    async fn rejects_empty_topic_lists_and_blank_topic_names() {
        for topics in [vec![], vec!["orders".to_string(), " ".to_string()]] {
            let builder = new_builder(Some("orders"), Some("false")).unwrap();
            let error = builder.subscribe_with_topics(topics).await.err().unwrap();
            assert!(error.is_local_illegal_argument_error());
        }
    }

    async fn consumer() -> TestConsumer {
        let mut consumer = TestConsumer::new("earliest").unwrap();
        let partitions = vec![TopicPartition::new("orders", 0), TopicPartition::new("orders", 1)];
        consumer.update_beginning_offsets(partitions.iter().map(|tp| (tp.clone(), 0)).collect());
        consumer.assign(partitions).await.unwrap();
        consumer
    }

    fn add(consumer: &mut TestConsumer, partition: i32, key: char, value: i64) {
        consumer.add_record(ConsumerRecord::new("orders", partition, value, Some(key), Some(value))).unwrap();
    }

    #[tokio::test]
    async fn cancelled_empty_poll_resumes_and_preserves_the_buffer() {
        let mut consumer = consumer().await;
        consumer.schedule_nop_poll_task(); // The first read is cancelled here.
        consumer.schedule_nop_poll_task(); // The resumed read must retry this poll.
        consumer.schedule_poll_task(Box::new(|consumer| add(consumer, 0, 'a', 3)));
        let mut source = KafkaSource::from_consumer(consumer);
        let mut buffer = vec![('x', 1)];
        tokio::select! {
            biased;
            result = source.read_batch(&mut buffer, 2) => panic!("empty poll returned {result:?}"),
            _ = std::future::ready(()) => {}
        }
        assert_eq!(buffer, [('x', 1)]);
        assert_eq!(source.read_batch(&mut buffer, 2).await.unwrap(), 1);
        assert_eq!(buffer, [('x', 1), ('a', 3)]);
    }

    #[tokio::test]
    async fn empty_polls_do_not_commit() {
        let mut consumer = consumer().await;
        // Initialize the mock's positions so even a commit before the first read is observable.
        consumer.poll(Duration::ZERO).await.unwrap();
        let mut source = KafkaSource::from_consumer(consumer);
        let mut buffer = Vec::new();
        for _ in 0..2 {
            tokio::select! {
                biased;
                result = source.read_batch(&mut buffer, 1) => panic!("empty poll returned {result:?}"),
                _ = std::future::ready(()) => {}
            }
        }
        let partitions = [TopicPartition::new("orders", 0), TopicPartition::new("orders", 1)];
        assert!(source.consumer.as_mut().unwrap().committed(&partitions).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn waits_for_the_whole_poll_before_committing_and_polling_again() {
        let mut consumer = consumer().await;
        add(&mut consumer, 0, 'a', 0);
        add(&mut consumer, 0, 'b', 1);
        add(&mut consumer, 0, 'c', 2);
        add(&mut consumer, 0, 'd', 3);
        consumer.set_max_poll_records(3).unwrap();
        let handle = consumer.handle();
        let mut source = KafkaSource::from_consumer(consumer);
        let mut buffer = Vec::new();
        assert_eq!(source.read_batch(&mut buffer, 1).await.unwrap(), 1);
        source.on_processed(&'a');
        assert_eq!(source.read_batch(&mut buffer, 5).await.unwrap(), 2);
        assert_eq!(buffer, [('a', 0), ('b', 1), ('c', 2)]);

        source.on_processed(&'c');
        tokio::select! {
            biased;
            result = source.read_batch(&mut buffer, 1) => panic!("read before all tasks finished: {result:?}"),
            _ = std::future::ready(()) => {}
        }
        let partitions = [TopicPartition::new("orders", 0)];
        assert!(source.consumer.as_mut().unwrap().committed(&partitions).await.unwrap().is_empty());

        source.on_processed(&'b');
        assert_eq!(source.read_batch(&mut buffer, 1).await.unwrap(), 1);
        assert_eq!(buffer.last(), Some(&('d', 3)));
        assert!(!source.consumer.as_mut().unwrap().committed(&partitions).await.unwrap().is_empty());
        assert!(!source.dirty);
        source.on_processed(&'d');
        source.flush().await.unwrap();
        assert!(handle.commit_sync().await.unwrap_err().is_local_illegal_state_error());
    }

    #[tokio::test]
    async fn flush_skips_commit_for_a_partially_delivered_poll() {
        let mut consumer = consumer().await;
        add(&mut consumer, 0, 'a', 0);
        add(&mut consumer, 0, 'b', 1);
        let mut source = KafkaSource::from_consumer(consumer);
        source.read_batch(&mut Vec::new(), 1).await.unwrap();
        source.on_processed(&'a');
        // The mock rejects commits after close but permits another close.
        source.consumer.as_mut().unwrap().close().await.unwrap();
        source.flush().await.unwrap();
    }

    #[tokio::test]
    async fn read_errors_do_not_append_partial_results() {
        let mut buffer = vec![('x', 3)];
        for (key, value) in [(None, Some(1)), (Some('a'), None)] {
            let mut consumer = consumer().await;
            add(&mut consumer, 0, 'a', 0);
            consumer.add_record(ConsumerRecord::new("orders", 0, 1, key, value)).unwrap();
            let mut source = KafkaSource::from_consumer(consumer);
            assert!(source.read_batch(&mut buffer, 2).await.unwrap_err().is_serialization_error());
            assert_eq!(buffer, [('x', 3)]);
        }

        let mut consumer = consumer().await;
        consumer.set_poll_error(Some(Error::wakeup("poll failed")));
        let mut source = KafkaSource::from_consumer(consumer);
        assert!(source.read_batch(&mut buffer, 2).await.unwrap_err().is_wakeup_error());
        assert_eq!(buffer, [('x', 3)]);
    }

    #[tokio::test]
    async fn flush_propagates_commit_failure() {
        let mut consumer = consumer().await;
        add(&mut consumer, 0, 'a', 0);
        let mut source = KafkaSource::from_consumer(consumer);
        source.read_batch(&mut Vec::new(), 1).await.unwrap();
        source.on_processed(&'a');
        source.consumer.as_mut().unwrap().close().await.unwrap();
        assert!(source.flush().await.is_err());
    }

    #[tokio::test]
    async fn dropping_without_flush_closes_the_consumer() {
        let consumer = consumer().await;
        let handle = consumer.handle();
        drop(KafkaSource::from_consumer(consumer));
        tokio::task::yield_now().await;
        assert!(handle.commit_sync().await.unwrap_err().is_local_illegal_state_error());
    }
}
