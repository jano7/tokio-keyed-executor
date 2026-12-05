use crate::{InputReader, OutputWriter};
use hashbrown::{HashMap, hash_map::EntryRef};
use std::hash::{BuildHasher, Hash, RandomState};
use std::time::Duration;
use tokio::{runtime::Handle, sync::mpsc, task::JoinHandle, time::timeout};

struct Worker<Key, In> {
    sender: mpsc::UnboundedSender<(Key, In)>,
    handle: JoinHandle<()>,
    queued: usize,
}

impl<Key, In> Worker<Key, In>
where
    Key: Send + 'static,
    In: Send + 'static,
{
    fn new<Out, Err, Task, Fut>(
        mut task: Task,
        completed: mpsc::UnboundedSender<Key>,
        mut output: impl OutputWriter<Out, Err> + Send + 'static,
    ) -> Self
    where
        Task: FnMut(In) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Out, Err>> + Send + 'static,
    {
        let (sender, mut receiver) = mpsc::unbounded_channel::<(Key, In)>();
        let handle = tokio::spawn(async move {
            while let Some((key, input)) = receiver.recv().await {
                let out = task(input).await;
                if !output.write(out).await {
                    break;
                }
                let _ = completed.send(key); // OK to ignore the error; the channel is either closed or dropped
            }
        });
        Self {
            sender,
            handle,
            queued: 0,
        }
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

pub(crate) fn default_max_in_flight() -> usize {
    Handle::current().metrics().num_workers().max(2)
}

/// `task` should never panic. Instead it should return an error in case of a failure.
pub fn keyed_executor<Key, In, Out, Err, Task, Fut>(
    task: Task,
    input: impl InputReader<Key, In> + Send + 'static,
    output: impl OutputWriter<Out, Err> + Send + 'static,
) where
    Key: Clone + Hash + Eq + Send + 'static,
    In: Send + 'static,
    Task: FnMut(In) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Result<Out, Err>> + Send + 'static,
{
    keyed_executor_with_limits(task, input, output, default_max_in_flight(), None);
}

/// Uses the supplied [`BuildHasher`] to look up workers by key.
/// [`keyed_executor`] uses [`std::hash::RandomState`] by default.
///
/// To use aHash, run `cargo add ahash@0.8` in your application. Then call
/// `keyed_executor_with_hasher(task, input, output, ahash::RandomState::new())`.
pub fn keyed_executor_with_hasher<Key, In, Out, Err, Task, Fut>(
    task: Task,
    input: impl InputReader<Key, In> + Send + 'static,
    output: impl OutputWriter<Out, Err> + Send + 'static,
    hash_builder: impl BuildHasher + Send + 'static,
) where
    Key: Clone + Hash + Eq + Send + 'static,
    In: Send + 'static,
    Task: FnMut(In) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Result<Out, Err>> + Send + 'static,
{
    keyed_executor_with_limits_and_hasher(
        task,
        input,
        output,
        default_max_in_flight(),
        None,
        hash_builder,
    );
}

/// `task` should never panic. Instead it should return an error in case of a failure.
pub fn keyed_executor_with_limits<Key, In, Out, Err, Task, Fut>(
    task: Task,
    input: impl InputReader<Key, In> + Send + 'static,
    output: impl OutputWriter<Out, Err> + Send + 'static,
    max_in_flight: usize,
    worker_shutdown_timeout: Option<Duration>,
) where
    Key: Clone + Hash + Eq + Send + 'static,
    In: Send + 'static,
    Task: FnMut(In) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Result<Out, Err>> + Send + 'static,
{
    keyed_executor_with_limits_and_hasher(
        task,
        input,
        output,
        max_in_flight,
        worker_shutdown_timeout,
        RandomState::new(),
    );
}

/// Uses the limits from [`keyed_executor_with_limits`] and a custom [`BuildHasher`].
/// Pass the hash builder after the worker shutdown timeout, as in
/// `keyed_executor_with_limits_and_hasher(task, input, output, 8, None, ahash::RandomState::new())`.
pub fn keyed_executor_with_limits_and_hasher<Key, In, Out, Err, Task, Fut>(
    task: Task,
    mut input: impl InputReader<Key, In> + Send + 'static,
    output: impl OutputWriter<Out, Err> + Send + 'static,
    max_in_flight: usize,
    worker_shutdown_timeout: Option<Duration>,
    hash_builder: impl BuildHasher + Send + 'static,
) where
    Key: Clone + Hash + Eq + Send + 'static,
    In: Send + 'static,
    Task: FnMut(In) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Result<Out, Err>> + Send + 'static,
{
    assert!(
        max_in_flight >= 2,
        "max_in_flight must be at least 2 (got {max_in_flight})"
    );
    let (completed, mut completed_recv) = mpsc::unbounded_channel();
    let mut available_workers = Vec::with_capacity(max_in_flight);
    for _ in 0..max_in_flight {
        available_workers.push(Worker::new(task.clone(), completed.clone(), output.clone()));
    }
    let mut waiting_for_completion = 0usize;
    let mut active_workers =
        HashMap::<Key, Worker<Key, In>, _>::with_capacity_and_hasher(max_in_flight, hash_builder);

    tokio::spawn(async move {
        let mut batch = Vec::with_capacity(max_in_flight);
        let input_ended = loop {
            let limit = max_in_flight - waiting_for_completion;
            tokio::select! {
                biased;
                _ = output.closed() => break false,
                Some(key) = completed_recv.recv() => {
                    waiting_for_completion = waiting_for_completion.saturating_sub(1);
                    if let EntryRef::Occupied(mut entry) = active_workers.entry_ref(&key)
                        && entry.get_mut().completed()
                    {
                        available_workers.push(entry.remove());
                    }
                },
                read = input.read(&mut batch, limit), if limit > 0 => {
                    if read == 0 {
                        break true;
                    }
                    for (key, input) in batch.drain(..) {
                        let worker = active_workers.entry_ref(&key).or_insert_with(|| {
                            available_workers.pop().unwrap()
                        });
                        worker.send(key, input);
                    }
                    waiting_for_completion += read;
                },
            }
        };
        drop(input); // a running task may be waiting for the input to be released
        if input_ended {
            for _ in 0..waiting_for_completion {
                tokio::select! {
                    biased;
                    _ = output.closed() => break,
                    _ = completed_recv.recv() => {}
                }
            }
        }
        if let Some(worker_shutdown_timeout) = worker_shutdown_timeout {
            let mut handles: Vec<_> = active_workers
                .into_values()
                .chain(available_workers)
                .map(|worker| worker.handle)
                .collect();
            timeout(worker_shutdown_timeout, async {
                for handle in &mut handles {
                    let _ = handle.await;
                }
            })
            .await
            .unwrap_or_else(|_| {
                handles
                    .into_iter()
                    .filter(|handle| !handle.is_finished())
                    .for_each(|handle| handle.abort())
            });
        }
    });
}

#[cfg(test)]
mod tests {
    use super::{keyed_executor, keyed_executor_with_limits};
    use confluent_kafka::{
        common::serialization::StringDeserializer,
        consumer::{Consumer, ConsumerConfig, KafkaConsumer},
    };
    use std::{collections::HashMap, time::Duration};
    use tokio::{
        sync::{mpsc, oneshot},
        time::timeout,
    };

    #[tokio::test(flavor = "multi_thread", worker_threads = 5)]
    async fn basic() {
        let (sender, input) = mpsc::unbounded_channel();
        let (output, mut results) = mpsc::unbounded_channel();
        let mut counter: i32 = -1;
        keyed_executor(
            move |value: u32| {
                counter += 1;
                println!("init counter {counter}");
                async move {
                    counter += 1;
                    println!("processing {value} with counter {counter}");
                    Ok::<_, String>(value + 1)
                }
            },
            input,
            output,
        );

        println!("counter {counter}");

        sender.send((1, 1)).unwrap();
        sender.send((2, 2)).unwrap();
        sender.send((1, 3)).unwrap();
        sender.send((3, 4)).unwrap();
        sender.send((4, 5)).unwrap();
        sender.send((4, 6)).unwrap();
        sender.send((2, 7)).unwrap();

        // drop(sender);

        let mut count = 0;
        while let Some(Ok(value)) = results.recv().await {
            println!("{value} processed");
            count += 1;
            if count == 7 {
                drop(results);
                return;
            }
        }
    }

    #[tokio::test]
    async fn limits_unfinished_items_across_keys() {
        // Given room for three unfinished items across all keys
        let (sender, input) = mpsc::unbounded_channel();
        let (output, mut results) = mpsc::unbounded_channel();
        keyed_executor_with_limits(
            |(value, gate): (u32, Option<oneshot::Receiver<()>>)| async move {
                if let Some(gate) = gate {
                    gate.await.unwrap();
                }
                Ok::<_, ()>(value)
            },
            input,
            output,
            3,
            None,
        );

        // When the first item for key A waits and three items arrive for that key
        let (release, gate) = oneshot::channel();
        sender.send(('A', (1, Some(gate)))).unwrap();
        for (key, value) in [('A', 2), ('B', 4), ('A', 3), ('C', 5)] {
            sender.send((key, (value, None))).unwrap();
        }
        drop(sender);

        // Then B can finish, but input after the third A must wait for capacity
        assert_eq!(
            timeout(Duration::from_secs(1), results.recv())
                .await
                .unwrap(),
            Some(Ok(4))
        );
        assert!(
            timeout(Duration::from_millis(20), results.recv())
                .await
                .is_err()
        );
        release.send(()).unwrap();
        let mut remaining = Vec::new();
        timeout(Duration::from_secs(1), async {
            while let Some(result) = results.recv().await {
                remaining.push(result.unwrap());
            }
        })
        .await
        .unwrap();
        let (a, c): (Vec<_>, Vec<_>) = remaining.into_iter().partition(|value| *value != 5);
        assert_eq!(a, [1, 2, 3]);
        assert_eq!(c, [5]);
    }

    #[tokio::test]
    async fn waits_for_an_active_key_to_finish_before_starting_a_third_key() {
        // Given room for two unfinished items
        let (sender, input) = mpsc::unbounded_channel();
        let (started, mut starts) = mpsc::unbounded_channel();
        let (output, _results) = mpsc::unbounded_channel();
        keyed_executor_with_limits(
            move |(id, gate): (u32, oneshot::Receiver<()>)| {
                let started = started.clone();
                async move {
                    started.send(id).unwrap();
                    gate.await
                }
            },
            input,
            output,
            2,
            None,
        );

        // When three different keys arrive and each task waits for release
        let mut releases = Vec::new();
        for key in 1..=3 {
            let (release, gate) = oneshot::channel();
            releases.push(release);
            sender.send((key, (key, gate))).unwrap();
        }

        // Then the first two keys can start, and the third starts when one finishes
        let mut first = timeout(Duration::from_secs(1), async {
            [starts.recv().await.unwrap(), starts.recv().await.unwrap()]
        })
        .await
        .unwrap();
        first.sort_unstable();
        assert_eq!(first, [1, 2]);
        assert!(
            timeout(Duration::from_millis(20), starts.recv())
                .await
                .is_err()
        );
        releases.remove(0).send(()).unwrap();
        assert_eq!(
            timeout(Duration::from_secs(1), starts.recv())
                .await
                .unwrap(),
            Some(3)
        );
        for release in releases {
            release.send(()).unwrap();
        }
    }

    #[tokio::test]
    async fn returns_a_task_error_and_then_a_value_for_the_same_key() {
        // Given a task that returns the input as an error if doubling it would overflow
        let (sender, input) = mpsc::channel(1);
        let (output, mut receiver) = mpsc::channel(1);
        keyed_executor(
            |value: u32| async move { value.checked_mul(2).ok_or(value) },
            input,
            output,
        );

        // When the first input causes an overflow and the second input is valid
        sender.send(("task", u32::MAX)).await.unwrap();
        sender.send(("task", 21)).await.unwrap();

        // Then the executor sends the error followed by the doubled value
        let results = timeout(Duration::from_secs(1), async {
            [receiver.recv().await, receiver.recv().await]
        })
        .await
        .expect("both tasks must complete within one second");
        assert_eq!(results, [Some(Err(u32::MAX)), Some(Ok(42))]);
    }

    #[tokio::test]
    async fn returns_task_results_with_multiple_keys() {
        // Given: an executor that doubles its input
        let (sender, input) = mpsc::unbounded_channel();
        let (output, mut receiver) = mpsc::channel(1);
        keyed_executor(
            |value: u32| async move { Ok::<_, ()>(value * 2) },
            input,
            output,
        );

        // When: values are sent with three different keys
        sender.send(("first", 10)).unwrap();
        sender.send(("second", 20)).unwrap();
        sender.send(("third", 30)).unwrap();

        // Then all three doubled values arrive in any order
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
        assert_eq!(results, [20, 40, 60]);
    }

    #[tokio::test]
    async fn returns_multiple_values_per_key_in_submission_order() {
        // Given: an executor that doubles its input
        let (sender, input) = mpsc::channel(1);
        let (output, mut receiver) = mpsc::unbounded_channel::<Result<_, String>>();
        keyed_executor(|value: u32| async move { Ok(value * 2) }, input, output);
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
                let value = receiver.recv().await.unwrap().unwrap();
                let (key, _) = inputs
                    .iter()
                    .copied()
                    .find(|(_, input)| input * 2 == value)
                    .unwrap();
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
