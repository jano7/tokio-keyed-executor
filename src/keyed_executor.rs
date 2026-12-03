use std::collections::{HashMap, hash_map::Entry};
use std::hash::Hash;
use std::thread::available_parallelism;
use tokio::sync::mpsc;

use crate::{InputReader, OutputWriter};

struct Worker<Key, In> {
    sender: mpsc::UnboundedSender<(Key, In)>,
    queued: u32,
}

impl<Key, In> Worker<Key, In>
where
    Key: Clone + Send + 'static,
    In: Send + 'static,
{
    fn new<Out, Err, F, Fut>(
        task: F,
        completed: mpsc::UnboundedSender<Key>,
        mut output: impl OutputWriter<Key, Out, Err> + Send + 'static,
    ) -> Self
    where
        F: Fn(Key, In) -> Fut + Send + 'static,
        Fut: Future<Output = Out> + Send + 'static,
        Out: Send + 'static,
    {
        let (sender, mut receiver) = mpsc::unbounded_channel::<(Key, In)>();
        tokio::spawn(async move {
            while let Some((key, input)) = receiver.recv().await {
                let out = (task)(key.clone(), input).await;
                let _ = output.write(Ok((key.clone(), out))).await;
                let _ = completed.send(key); // OK to ignore the error; the channel is either closed or dropped
            }
        });
        Self { sender, queued: 0 }
    }

    fn send(&mut self, key: Key, value: In) {
        self.queued = self.queued.saturating_add(1);
        let _ = self.sender.send((key, value));
    }

    fn completed(&mut self) -> bool {
        self.queued = self.queued.saturating_sub(1);
        self.queued == 0
    }
}

pub fn keyed_executor<Key, In, Out, Err, F, Fut>(
    task: F,
    mut input: impl InputReader<Key, In> + Send + 'static,
    output: impl OutputWriter<Key, Out, Err> + Clone + Send + 'static,
) where
    Key: Clone + Hash + Eq + Send + 'static,
    In: Send + 'static,
    Out: Send + 'static,
    F: Fn(Key, In) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Out> + Send + 'static,
{
    let (completed, mut completed_recv) = mpsc::unbounded_channel();
    let backpressure_threshold = available_parallelism().map_or(1, |count| count.get()) + 1;
    let mut available_workers = Vec::with_capacity(backpressure_threshold);
    for _ in 0..backpressure_threshold {
        available_workers.push(Worker::new(task.clone(), completed.clone(), output.clone()));
    }
    let mut waiting_for_completion = 0usize;
    let mut active_workers = HashMap::<Key, Worker<Key, In>>::new();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                input = input.read(), if waiting_for_completion < backpressure_threshold && !available_workers.is_empty() => {
                    let Some((key, input)) = input else {
                        break;
                    };
                    match active_workers.entry(key.clone()) {
                        Entry::Occupied(mut occupied_entry) => {
                            occupied_entry.get_mut().send(key, input);
                        },
                        Entry::Vacant(vacant_entry) => {
                            if let Some(mut worker) = available_workers.pop() {
                                worker.send(key, input);
                                vacant_entry.insert(worker);
                            }
                        },
                    }
                    waiting_for_completion = waiting_for_completion.saturating_add(1);
                },
                Some(key) = completed_recv.recv() => {
                    waiting_for_completion = waiting_for_completion.saturating_sub(1);
                    if let Some(worker) = active_workers.get_mut(&key) && worker.completed()
                        && let Some(worker) = active_workers.remove(&key) {
                        available_workers.push(worker);
                    }
                },
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::keyed_executor;
    use confluent_kafka::common::serialization::StringDeserializer;
    use confluent_kafka::consumer::{Consumer, ConsumerConfig, KafkaConsumer};
    use std::collections::HashMap;
    use std::time::Duration;
    use tokio::sync::mpsc;
    use tokio::time::timeout;

    #[tokio::test]
    async fn returns_task_result_with_original_key() {
        // Given: an executor that doubles its input
        let (sender, input) = mpsc::channel(1);
        let (output, mut receiver) = mpsc::channel(1);
        keyed_executor(|_, value: u32| async move { value * 2 }, input, output);

        // When: a value is sent with a key
        sender.send(("task", 21)).await.unwrap();

        // Then: the result contains the original key and the doubled value
        let result = timeout(Duration::from_secs(1), receiver.recv())
            .await
            .expect("task must complete within one second");
        assert_eq!(result, Some(Ok(("task", 42))));
    }

    #[tokio::test]
    async fn returns_task_results_with_multiple_keys() {
        // Given: an executor that doubles its input
        let (sender, input) = mpsc::unbounded_channel();
        let (output, mut receiver) = mpsc::channel(1);
        keyed_executor(|_, value: u32| async move { value * 2 }, input, output);

        // When: values are sent with three different keys
        sender.send(("first", 10)).unwrap();
        sender.send(("second", 20)).unwrap();
        sender.send(("third", 30)).unwrap();

        // Then: each result contains its original key and doubled value in any order
        let mut results = timeout(Duration::from_secs(1), async {
            let mut results = Vec::new();
            for _ in 0..3 {
                results.push(receiver.recv().await.unwrap().unwrap());
            }
            results
        })
        .await
        .expect("all tasks must complete within one second");
        results.sort_unstable();
        assert_eq!(results, vec![("first", 20), ("second", 40), ("third", 60)]);
    }

    #[tokio::test]
    async fn returns_multiple_values_per_key_in_submission_order() {
        // Given: an executor that doubles its input
        let (sender, input) = mpsc::channel(1);
        let (output, mut receiver) = mpsc::unbounded_channel::<Result<_, String>>();
        keyed_executor(|_, value: u32| async move { value * 2 }, input, output);
        let inputs = [
            ("first", 3),
            ("second", 20),
            ("third", 100),
            ("first", 1),
            ("second", 30),
            ("third", 300),
            ("first", 2),
            ("second", 10),
            ("third", 200),
        ];

        // When: three values are sent for each key with other keys between them
        for (key, value) in inputs {
            sender.send((key, value)).await.unwrap();
        }

        // Then: each key has all doubled values in submission order
        let results = timeout(Duration::from_secs(1), async {
            let mut results = HashMap::<_, Vec<_>>::new();
            for _ in 0..inputs.len() {
                let (key, value) = receiver.recv().await.unwrap().unwrap();
                results.entry(key).or_default().push(value);
            }
            results
        })
        .await
        .expect("all tasks must complete within one second");
        assert_eq!(
            results,
            HashMap::from([
                ("first", vec![6, 2, 4]),
                ("second", vec![40, 60, 20]),
                ("third", vec![200, 600, 400]),
            ])
        );
    }

    #[tokio::test]
    #[ignore = "no kafka service"]
    async fn kafka() -> Result<(), Box<dyn std::error::Error>> {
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

        // let (sender, receiver) = mpsc::unbounded_channel::<String>();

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
}
