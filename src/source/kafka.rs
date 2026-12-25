//! Kafka input with per-partition offset commits.

use crate::Source;
use confluent_kafka::{
    common::{Error, TopicPartition},
    consumer::{Consumer, ConsumerRecords, KafkaConsumer, OffsetAndMetadata},
};
use hashbrown::HashMap;
use std::{
    collections::{BTreeMap, VecDeque},
    hash::Hash,
    time::Duration,
};
use tokio::{runtime::Handle, time::Instant};

struct Record<Key, Value> {
    key: Key,
    value: Value,
    partition: TopicPartition,
    offset: i64,
    next: OffsetAndMetadata,
}

/// A source for a subscribed or manually assigned Kafka consumer.
///
/// Configure a consumer group with `enable.auto.commit=false`. Automatic commits
/// could acknowledge records that are still buffered or running. Records must
/// have both a key and a value. A null key or value is a terminal read error.
///
/// Each partition advances independently, up to its first unfinished record.
/// The source commits progress periodically while reading and on graceful
/// shutdown, then closes the consumer. An abort can interrupt the final commit
/// or close. Kafka can redeliver uncommitted records after an abort or failure.
/// If a rebalance revokes a partition with uncommitted work, the source
/// stops with an error so the next owner can resume at the committed offset.
pub struct KafkaSource<Key: Send + 'static, Value: Send + 'static, Client: Consumer<Key, Value> = KafkaConsumer<Key, Value>> {
    consumer: Option<Client>,
    buffered: VecDeque<Record<Key, Value>>,
    by_key: HashMap<Key, VecDeque<(TopicPartition, i64)>>,
    unfinished: HashMap<TopicPartition, BTreeMap<i64, OffsetAndMetadata>>,
    ready: std::collections::HashMap<TopicPartition, OffsetAndMetadata>,
    commit_interval: Duration,
    last_commit: Instant,
}

impl<Key, Value, Client> KafkaSource<Key, Value, Client>
where
    Key: Clone + Eq + Hash + Send + 'static,
    Value: Clone + Send + 'static,
    Client: Consumer<Key, Value>,
{
    /// Take ownership of a consumer configured for manual commits.
    pub fn new(consumer: Client) -> Self {
        Self {
            consumer: Some(consumer),
            buffered: VecDeque::new(),
            by_key: HashMap::new(),
            unfinished: HashMap::new(),
            ready: std::collections::HashMap::new(),
            commit_interval: Duration::from_secs(5),
            last_commit: Instant::now(),
        }
    }

    /// Set the minimum time between commits during reads (default five seconds).
    pub fn commit_interval(mut self, interval: Duration) -> Self {
        self.commit_interval = interval;
        self
    }

    fn consumer(&mut self) -> Result<&mut Client, Error> {
        self.consumer.as_mut().ok_or_else(|| Error::local_illegal_state("Kafka source is closed"))
    }

    fn check_assignment(&mut self) -> Result<(), Error> {
        if !self.unfinished.is_empty() || !self.ready.is_empty() {
            let assigned = self.consumer()?.assignment();
            if let Some(lost) = self.unfinished.keys().chain(self.ready.keys()).find(|tp| !assigned.contains(*tp)) {
                return Err(Error::local_illegal_state(format!("lost assignment for {lost} with uncommitted records")));
            }
        }
        Ok(())
    }

    fn buffer_poll(&mut self, records: ConsumerRecords<Key, Value>) -> Result<(), Error> {
        self.check_assignment()?;
        for partition in records.partitions() {
            let batch = records.records_with_partition(partition);
            // A partition can be reassigned to us at an earlier offset. Never
            // mix the replayed records with work from the old assignment.
            let unfinished = self.unfinished.get(partition).and_then(|pending| pending.last_key_value());
            let previous = unfinished.map(|(_, next)| next).or_else(|| self.ready.get(partition));
            if let (Some(first), Some(previous)) = (batch.first(), previous)
                && first.offset() < previous.offset()
            {
                return Err(Error::local_illegal_state(format!("offset moved backwards in {partition} with uncommitted records")));
            }
            for (index, record) in batch.iter().enumerate() {
                let offset = record.offset();
                let (Some(key), Some(value)) = (record.key(), record.value()) else {
                    return Err(Error::serialization(format!("null key or value in {partition} at offset {offset}")));
                };
                // The broker's next position can skip control records and compacted offsets.
                let next = match records.next_offsets().get(partition) {
                    Some(next) if index + 1 == batch.len() => next.clone(),
                    _ => OffsetAndMetadata::with_leader_epoch_metadata(offset + 1, record.leader_epoch(), "")?,
                };
                self.buffered.push_back(Record { key: key.clone(), value: value.clone(), partition: partition.clone(), offset, next });
            }
        }
        Ok(())
    }

    async fn commit(&mut self) -> Result<(), Error> {
        if self.ready.is_empty() {
            return Ok(());
        }
        self.check_assignment()?;
        // A worker completion can cancel read_batch during this await. Keep the
        // offsets until Kafka confirms them so a later read or flush can retry.
        let offsets = self.ready.clone();
        self.last_commit = Instant::now();
        self.consumer()?.commit_sync_with_offsets(offsets).await?;
        self.ready.clear();
        Ok(())
    }
}

impl<Key, Value, Client> Source<Key, Value> for KafkaSource<Key, Value, Client>
where
    Key: Clone + Eq + Hash + Send + 'static,
    Value: Clone + Send + 'static,
    Client: Consumer<Key, Value>,
{
    type Error = Error;

    async fn read_batch(&mut self, buffer: &mut Vec<(Key, Value)>, limit: usize) -> Result<usize, Error> {
        if limit == 0 {
            return Ok(0);
        }

        loop {
            if self.last_commit.elapsed() >= self.commit_interval {
                self.commit().await?;
            }
            if !self.buffered.is_empty() {
                break;
            }
            let records = self.consumer()?.poll(Duration::from_millis(500)).await?;
            self.buffer_poll(records)?;
            if self.buffered.is_empty() {
                // A poll timeout is not end of input. Some consumers return immediately.
                tokio::task::yield_now().await;
            }
        }

        let count = limit.min(self.buffered.len());
        for Record { key, value, partition, offset, next } in self.buffered.drain(..count) {
            self.unfinished.entry(partition.clone()).or_default().insert(offset, next);
            self.by_key.entry_ref(&key).or_default().push_back((partition, offset));
            buffer.push((key, value));
        }
        Ok(count)
    }

    fn on_processed(&mut self, key: &Key) {
        let queue = self.by_key.get_mut(key).expect("processed key must have an outstanding record");
        let (partition, offset) = queue.pop_front().unwrap();
        if queue.is_empty() {
            self.by_key.remove(key);
        }

        // Each unfinished record holds the next position after it and any
        // completed records immediately following it. Fold completed runs into
        // their predecessor so one slow key cannot cause unbounded growth.
        let pending = self.unfinished.get_mut(&partition).unwrap();
        let next = pending.remove(&offset).unwrap();
        if let Some((_, previous)) = pending.range_mut(..offset).next_back() {
            *previous = next;
        } else {
            if pending.is_empty() {
                self.unfinished.remove(&partition);
            }
            self.ready.insert(partition, next);
        }
    }

    async fn flush(&mut self) -> Result<(), Error> {
        let result = self.commit().await;
        if let Some(mut consumer) = self.consumer.take() {
            let closed = consumer.close().await;
            result.and(closed)
        } else {
            result
        }
    }
}

impl<Key: Send + 'static, Value: Send + 'static, Client: Consumer<Key, Value>> Drop for KafkaSource<Key, Value, Client> {
    fn drop(&mut self) {
        // If flush was skipped or interrupted during commit, close without another commit.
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
    use confluent_kafka::consumer::{ConsumerRecord, MockConsumer};

    type TestConsumer = MockConsumer<char, i64>;

    async fn consumer() -> TestConsumer {
        let mut consumer = MockConsumer::new("earliest").unwrap();
        let partitions = vec![TopicPartition::new("orders", 0), TopicPartition::new("orders", 1)];
        consumer.update_beginning_offsets(partitions.iter().map(|tp| (tp.clone(), 0)).collect());
        consumer.assign(partitions).await.unwrap();
        consumer
    }

    fn add(consumer: &mut TestConsumer, partition: i32, offset: i64, key: char) {
        consumer.add_record(ConsumerRecord::new("orders", partition, offset, Some(key), Some(offset))).unwrap();
    }

    async fn committed(consumer: &mut TestConsumer, partition: i32) -> Option<i64> {
        let tp = TopicPartition::new("orders", partition);
        let offsets = consumer.committed(std::slice::from_ref(&tp)).await.unwrap();
        offsets.get(&tp)?.as_ref().map(OffsetAndMetadata::offset)
    }

    #[tokio::test]
    async fn cancelled_empty_poll_resumes_and_preserves_the_buffer() {
        let mut consumer = consumer().await;
        consumer.schedule_nop_poll_task();
        consumer.schedule_poll_task(Box::new(|consumer| add(consumer, 0, 3, 'a')));
        let mut source = KafkaSource::new(consumer);
        let mut buffer = vec![('x', 1)];
        assert_eq!(source.read_batch(&mut buffer, 0).await.unwrap(), 0);
        assert_eq!(source.consumer().unwrap().last_poll_timeout(), None);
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
    async fn commits_only_delivered_records_from_a_large_poll() {
        let mut consumer = consumer().await;
        add(&mut consumer, 0, 0, 'a');
        add(&mut consumer, 0, 1, 'b');
        add(&mut consumer, 0, 2, 'c');
        let mut source = KafkaSource::new(consumer).commit_interval(Duration::ZERO);
        let mut buffer = Vec::new();
        assert_eq!(source.read_batch(&mut buffer, 1).await.unwrap(), 1);
        source.on_processed(&'a');
        assert_eq!(source.read_batch(&mut buffer, 5).await.unwrap(), 2);
        assert_eq!(buffer, [('a', 0), ('b', 1), ('c', 2)]);
        assert_eq!(committed(source.consumer().unwrap(), 0).await, Some(1));
        source.on_processed(&'b');
        source.on_processed(&'c');
        source.flush().await.unwrap();
        assert!(source.consumer.is_none());
        assert!(source.ready.is_empty());
    }

    #[tokio::test]
    async fn commits_completed_prefixes_independently_across_partitions_and_offset_gaps() {
        let mut consumer = consumer().await;
        for (offset, key) in [(4, 'a'), (6, 'b'), (10, 'a'), (11, 'c'), (15, 'd')] {
            add(&mut consumer, 0, offset, key);
        }
        add(&mut consumer, 1, 2, 'e');
        let mut source = KafkaSource::new(consumer);
        assert_eq!(source.read_batch(&mut Vec::new(), 6).await.unwrap(), 6);

        source.on_processed(&'b');
        source.on_processed(&'d');
        source.on_processed(&'e');
        source.commit().await.unwrap();
        assert_eq!(committed(source.consumer().unwrap(), 0).await, None);
        assert_eq!(committed(source.consumer().unwrap(), 1).await, Some(3));

        source.on_processed(&'a');
        source.commit().await.unwrap();
        assert_eq!(committed(source.consumer().unwrap(), 0).await, Some(7));
        source.on_processed(&'c');
        source.on_processed(&'a');
        source.commit().await.unwrap();
        assert_eq!(committed(source.consumer().unwrap(), 0).await, Some(16));
        assert!(source.by_key.is_empty());
        assert!(source.unfinished.is_empty());
    }

    #[tokio::test]
    async fn read_errors_do_not_append_partial_results() {
        let mut buffer = vec![('x', 3)];
        for (key, value) in [(None, Some(1)), (Some('a'), None)] {
            let mut consumer = consumer().await;
            add(&mut consumer, 0, 0, 'a');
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
        add(&mut consumer, 0, 0, 'a');
        let mut source = KafkaSource::new(consumer);
        source.read_batch(&mut Vec::new(), 1).await.unwrap();
        source.on_processed(&'a');
        source.consumer().unwrap().close().await.unwrap();
        assert!(source.flush().await.is_err());
    }

    #[tokio::test]
    async fn refuses_to_commit_after_losing_a_partition() {
        let mut consumer = consumer().await;
        add(&mut consumer, 0, 0, 'a');
        let mut source = KafkaSource::new(consumer);
        source.read_batch(&mut Vec::new(), 1).await.unwrap();
        source.on_processed(&'a');
        source.consumer().unwrap().assign(vec![TopicPartition::new("orders", 1)]).await.unwrap();
        assert!(source.flush().await.unwrap_err().is_local_illegal_state_error());
    }

    #[tokio::test]
    async fn replay_cannot_replace_an_unfinished_record() {
        let mut consumer = consumer().await;
        add(&mut consumer, 0, 0, 'a');
        let mut source = KafkaSource::new(consumer);
        let mut buffer = Vec::new();
        source.read_batch(&mut buffer, 1).await.unwrap();
        let consumer = source.consumer().unwrap();
        consumer.seek_with_offset(TopicPartition::new("orders", 0), 0).await.unwrap();
        add(consumer, 0, 0, 'a');
        assert!(source.read_batch(&mut buffer, 1).await.unwrap_err().is_local_illegal_state_error());
        assert_eq!(buffer, [('a', 0)]);
    }
}
