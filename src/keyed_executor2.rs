use crate::InputReader;
use hashbrown::{HashMap, hash_map::EntryRef};
use std::hash::{BuildHasher, Hash};
use tokio::{
    sync::{mpsc, watch},
    task::JoinSet,
};

pub struct KeyedExecutor {
    worker_tasks: JoinSet<Result<(), Err>>,
    close_signal: watch::Sender<bool>,
}

impl KeyedExecutor {
    pub fn new<Key, In, Err, Task, Fut>(input: impl InputReader<Key, In> + Send + 'static, task: Task) -> Self
    where
        Key: Clone + Hash + Eq + Send + 'static,
        In: Send + 'static,
        Err: Send,
        Task: FnMut(In) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<(), Err>> + Send + 'static,
    {
        // keyed_executor_with_limits(task, input, output, default_max_in_flight(), None);
        todo!()
    }

    pub fn with_limits_and_hasher<Key, In, Err, Task, Fut>(
        mut input: impl InputReader<Key, In> + Send + 'static,
        task: Task,
        max_in_flight: usize,
        hash_builder: impl BuildHasher + Send + 'static,
    ) -> Self
    where
        Key: Clone + Hash + Eq + Send + 'static,
        In: Send + 'static,
        Err: Send + 'static,
        Task: FnMut(In) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<(), Err>> + Send + 'static,
    {
        assert!(max_in_flight >= 2, "max_in_flight must be at least 2 (got {max_in_flight})");
        let (close_signal, mut closed) = watch::channel(false);
        let (completed, mut completed_recv) = mpsc::unbounded_channel();
        let mut worker_tasks = JoinSet::new();
        let mut available_workers = Vec::with_capacity(max_in_flight);
        for _ in 0..max_in_flight {
            available_workers.push(Worker::start(task.clone(), completed.clone(), &mut worker_tasks));
        }
        let mut waiting_for_completion = 0usize;
        let mut active_workers = HashMap::<Key, Worker<Key, In>, _>::with_capacity_and_hasher(max_in_flight, hash_builder);

        tokio::spawn(async move {
            let mut batch = Vec::with_capacity(max_in_flight);
            let input_ended = loop {
                let limit = max_in_flight - waiting_for_completion;
                tokio::select! {
                    biased;
                    _ = closed.changed(), if *closed.borrow() => break false,
                    Some(key) = completed_recv.recv() => {
                        waiting_for_completion = waiting_for_completion.saturating_sub(1);
                        if let EntryRef::Occupied(mut entry) = active_workers.entry_ref(&key)
                            && entry.get_mut().queue_completed()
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
                                worker.enqueue(key, input);
                        }
                        waiting_for_completion += read;
                    },
                }
            };
            drop(input);
            if input_ended {
                for _ in 0..waiting_for_completion {
                    tokio::select! {
                        biased;
                        // _ = output.closed() => break,
                        _ = completed_recv.recv() => {}
                    }
                }
            }
        });
        Self { worker_tasks, close_signal }
    }
}

impl Drop for KeyedExecutor {
    fn drop(&mut self) {
        todo!()
    }
}

pub struct KeyedExecutorBuilder {
    max_in_flight: usize,
}

struct Worker<Key, In> {
    sender: mpsc::UnboundedSender<(Key, In)>,
    queued: usize,
}

impl<Key, In> Worker<Key, In>
where
    Key: Send + 'static,
    In: Send + 'static,
{
    fn start<Task, Fut, Err>(mut task: Task, task_completed: mpsc::UnboundedSender<Key>, tasks: &mut JoinSet<Result<(), Err>>) -> Self
    where
        Task: FnMut(In) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), Err>> + Send + 'static,
        Err: Send + 'static,
    {
        let (sender, mut receiver) = mpsc::unbounded_channel::<(Key, In)>();
        tasks.spawn(async move {
            while let Some((key, input)) = receiver.recv().await {
                task(input).await?;
                let _ = task_completed.send(key);
            }
            Ok(())
        });
        Self { sender, queued: 0 }
    }

    fn enqueue(&mut self, key: Key, value: In) {
        self.queued = self.queued.saturating_add(1);
        let _ = self.sender.send((key, value));
    }

    fn queue_completed(&mut self) -> bool {
        self.queued = self.queued.saturating_sub(1);
        self.queued == 0
    }
}
