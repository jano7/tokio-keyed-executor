//! Kafka input with manual commits.

use crate::Source;
use confluent_kafka::{
    common::Error,
    consumer::{Consumer, KafkaConsumer},
};
use std::{collections::VecDeque, time::Duration};
use tokio::runtime::Handle;

const POLL_TIMEOUT: Duration = Duration::from_millis(500);

/// A source for a subscribed or manually assigned Kafka consumer.
///
/// Configure a consumer group with `enable.auto.commit=false`. Automatic commits
/// could acknowledge records that are still buffered or running. Records must
/// have both a key and a value. A null key or value is a terminal read error.
///
/// The source waits for every record from a nonempty poll to finish before
/// calling `commit_async` and polling again. On graceful shutdown it calls
/// `commit_sync` before closing, unless some records are still buffered.
/// Kafka can redeliver uncommitted records, including work that already finished.
pub struct KafkaSource<Key: Send + 'static, Value: Send + 'static, Client: Consumer<Key, Value> = KafkaConsumer<Key, Value>> {
    consumer: Option<Client>,
    buffered: VecDeque<(Key, Value)>,
    in_flight: usize,
    dirty: bool,
}

impl<Key, Value, Client> KafkaSource<Key, Value, Client>
where
    Key: Send + 'static,
    Value: Send + 'static,
    Client: Consumer<Key, Value>,
{
    pub fn new(consumer: Client) -> Self {
        Self { consumer: Some(consumer), buffered: VecDeque::new(), in_flight: 0, dirty: false }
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
        let consumer = self.consumer.as_mut().ok_or_else(|| Error::local_illegal_state("Kafka source is closed"))?;
        while self.buffered.is_empty() {
            if self.in_flight > 0 {
                // The executor cancels this read and retries after each completion.
                return std::future::pending().await;
            }
            if self.dirty {
                consumer.commit_async().await?;
                self.dirty = false;
            }
            let records = consumer.poll(POLL_TIMEOUT).await?;
            for record in &records {
                let (Some(key), Some(value)) = (record.key(), record.value()) else {
                    return Err(Error::serialization(format!("null key or value in {}-{}", record.topic(), record.partition())));
                };
                self.buffered.push_back((key.clone(), value.clone()));
            }
            if self.buffered.is_empty() {
                tokio::task::yield_now().await;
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

    async fn flush(&mut self) -> Result<(), Error> {
        let Some(consumer) = self.consumer.as_mut() else {
            return Ok(());
        };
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
        common::TopicPartition,
        consumer::{ConsumerRecord, MockConsumer},
    };

    type TestConsumer = MockConsumer<char, i64>;

    async fn consumer() -> TestConsumer {
        let mut consumer = MockConsumer::new("earliest").unwrap();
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
        consumer.schedule_nop_poll_task();
        consumer.schedule_poll_task(Box::new(|consumer| add(consumer, 0, 'a', 3)));
        let mut source = KafkaSource::new(consumer);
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
        let mut source = KafkaSource::new(consumer);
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
        let mut source = KafkaSource::new(consumer);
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
        let mut source = KafkaSource::new(consumer);
        source.read_batch(&mut Vec::new(), 1).await.unwrap();
        source.on_processed(&'a');
        // The mock rejects commits after close but permits another close.
        source.consumer.as_mut().unwrap().close().await.unwrap();
        source.flush().await.unwrap();
        assert!(source.consumer.is_none());
    }

    #[tokio::test]
    async fn read_errors_do_not_append_partial_results() {
        let mut buffer = vec![('x', 3)];
        for (key, value) in [(None, Some(1)), (Some('a'), None)] {
            let mut consumer = consumer().await;
            add(&mut consumer, 0, 'a', 0);
            consumer.add_record(ConsumerRecord::new("orders", 0, 1, key, value)).unwrap();
            let mut source = KafkaSource::new(consumer);
            assert!(source.read_batch(&mut buffer, 2).await.unwrap_err().is_serialization_error());
            assert_eq!(buffer, [('x', 3)]);
        }

        let mut consumer = consumer().await;
        consumer.set_poll_error(Some(Error::wakeup("poll failed")));
        let mut source = KafkaSource::new(consumer);
        assert!(source.read_batch(&mut buffer, 2).await.unwrap_err().is_wakeup_error());
        assert_eq!(buffer, [('x', 3)]);
    }

    #[tokio::test]
    async fn flush_propagates_commit_failure() {
        let mut consumer = consumer().await;
        add(&mut consumer, 0, 'a', 0);
        let mut source = KafkaSource::new(consumer);
        source.read_batch(&mut Vec::new(), 1).await.unwrap();
        source.on_processed(&'a');
        source.consumer.as_mut().unwrap().close().await.unwrap();
        assert!(source.flush().await.is_err());
        assert!(source.consumer.is_none());
    }

    #[tokio::test]
    async fn dropping_without_flush_closes_the_consumer() {
        let consumer = consumer().await;
        let handle = consumer.handle();
        drop(KafkaSource::new(consumer));
        tokio::task::yield_now().await;
        assert!(handle.commit_sync().await.unwrap_err().is_local_illegal_state_error());
    }
}
