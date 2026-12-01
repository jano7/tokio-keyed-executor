use std::collections::{HashMap, hash_map::Entry};
use std::hash::Hash;
use tokio::sync::mpsc;

struct Worker<Key, In> {
    sender: mpsc::UnboundedSender<(Key, In)>,
    queued: u32,
}

impl<Key, In> Worker<Key, In>
where
    Key: Clone + Send + 'static,
    In: Send + 'static,
{
    fn new<Out, F, Fut>(
        task: F,
        completed: mpsc::UnboundedSender<Key>,
        output: mpsc::Sender<(Key, Out)>,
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
                let _ = output.send((key.clone(), out)).await;
                let _ = completed.send(key);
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

#[derive(Clone)]
pub struct KeyedSender<Key, In> {
    input: mpsc::Sender<(Key, In)>,
}

impl<Key, In> KeyedSender<Key, In> {
    pub async fn send(&self, key: Key, value: In) {
        let _ = self.input.send((key, value)).await;
    }
}

pub struct CompletionReceiver<Key, Out> {
    output: mpsc::Receiver<(Key, Out)>,
}

impl<Key, Out> CompletionReceiver<Key, Out> {
    pub async fn recv(&mut self) -> (Key, Out) {
        self.output.recv().await.unwrap()
    }
}

const BACKPRESSURE_THRESHOLD: usize = 16;

// TODO change to input reader/output writer
pub fn keyed_executor<Key, In, Out, F, Fut>(
    task: F,
) -> (KeyedSender<Key, In>, CompletionReceiver<Key, Out>)
where
    Key: Clone + Hash + Eq + Send + 'static,
    In: Send + 'static,
    Out: Send + 'static,
    F: Fn(Key, In) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Out> + Send + 'static,
{
    let (input, mut input_recv) = mpsc::channel::<(Key, In)>(BACKPRESSURE_THRESHOLD);
    let (output_sender, output) = mpsc::channel(BACKPRESSURE_THRESHOLD);
    let (completed, mut completed_recv) = mpsc::unbounded_channel();
    let mut available_workers = Vec::with_capacity(BACKPRESSURE_THRESHOLD);
    for _ in 0..BACKPRESSURE_THRESHOLD {
        available_workers.push(Worker::new(
            task.clone(),
            completed.clone(),
            output_sender.clone(),
        ));
    }
    let mut waiting_for_completion = 0usize;
    let mut active_workers = HashMap::<Key, Worker<Key, In>>::new();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                input = input_recv.recv(), if waiting_for_completion < BACKPRESSURE_THRESHOLD && !available_workers.is_empty() => {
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

    (KeyedSender { input }, CompletionReceiver { output })
}

#[cfg(test)]
mod tests {
    use super::keyed_executor;
    use confluent_kafka::common::serialization::StringDeserializer;
    use confluent_kafka::consumer::{Consumer, ConsumerConfig, KafkaConsumer};
    use std::collections::HashMap;
    use std::time::Duration;
    use tokio::time::timeout;

    #[tokio::test]
    async fn returns_task_result_with_original_key() {
        // Given: an executor that doubles its input
        let (sender, mut receiver) = keyed_executor(|_, value: u32| async move { value * 2 });

        // When: a value is sent with a key
        sender.send("task", 21).await;

        // Then: the result contains the original key and the doubled value
        let result = timeout(Duration::from_secs(1), receiver.recv())
            .await
            .expect("task must complete within one second");
        assert_eq!(result, ("task", 42));
    }

    #[tokio::test]
    async fn returns_task_results_with_multiple_keys() {
        // Given: an executor that doubles its input
        let (sender, mut receiver) = keyed_executor(|_, value: u32| async move { value * 2 });

        // When: values are sent with three different keys
        sender.send("first", 10).await;
        sender.send("second", 20).await;
        sender.send("third", 30).await;

        // Then: each result contains its original key and doubled value in any order
        let mut results = timeout(Duration::from_secs(1), async {
            let mut results = Vec::new();
            for _ in 0..3 {
                results.push(receiver.recv().await);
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
        let (sender, mut receiver) = keyed_executor(|_, value: u32| async move { value * 2 });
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
            sender.send(key, value).await;
        }

        // Then: each key has all doubled values in submission order
        let results = timeout(Duration::from_secs(1), async {
            let mut results = HashMap::<_, Vec<_>>::new();
            for _ in 0..inputs.len() {
                let (key, value) = receiver.recv().await;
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
