use crate::InputReader;
use hashbrown::{HashMap, hash_map::EntryRef};
use std::{
    error::Error,
    fmt::{Debug, Display},
    hash::{BuildHasher, Hash},
};
use tokio::{
    sync::{mpsc, watch},
    task::{JoinError, JoinSet},
};

pub enum ExecutorError<Err> {
    Task(Err),
    Worker(JoinError),
    Abort,
}

impl<Err: Error + 'static> Error for ExecutorError<Err> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            ExecutorError::Task(err) => Some(err),
            ExecutorError::Worker(err) => Some(err),
            ExecutorError::Abort => None,
        }
    }
}

impl<Err: Error> Display for ExecutorError<Err> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Task(err) => write!(f, "task failed: {err}"),
            Self::Worker(err) => write!(f, "worker failed: {err}"),
            Self::Abort => f.write_str("executor aborted"),
        }
    }
}

impl<Err: Error> std::fmt::Debug for ExecutorError<Err> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Task(err) => f.debug_tuple("Task").field(err).finish(),
            Self::Worker(err) => f.debug_tuple("Worker").field(err).finish(),
            Self::Abort => write!(f, "Abort"),
        }
    }
}

#[derive(Clone)]
pub struct KeyedExecutor<Err> {
    close_signal: watch::Sender<bool>,
    closed_state: watch::Receiver<Result<(), ExecutorError<Err>>>,
}

impl<Err> KeyedExecutor<Err> {
    pub fn start<Key, In, Task, Fut>(input: impl InputReader<Key, In> + Send + 'static, task: Task) -> Self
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

    pub fn start_with_limits_and_hasher<Key, In, Task, Fut>(
        mut input: impl InputReader<Key, In> + Send + 'static,
        task: Task,
        max_in_flight: usize,
        hash_builder: impl BuildHasher + Send + 'static,
    ) -> Self
    where
        Key: Clone + Hash + Eq + Send + 'static,
        In: Send + 'static,
        Err: Send + Sync + 'static,
        Task: FnMut(In) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<(), Err>> + Send + 'static,
    {
        assert!(max_in_flight >= 2, "max_in_flight must be at least 2 (got {max_in_flight})");
        let (close_signal, mut closed) = watch::channel(false);
        let (closed_sender, closed_state) = watch::channel(Ok(()));
        closed.mark_unchanged();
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
                    _ = closed.changed() => break false,
                    task_closed = worker_tasks.join_next() => {
                        let error = match task_closed {
                            Some(Ok(Ok(()))) => break false,
                            Some(Ok(Err(err))) => ExecutorError::Task(err),
                            Some(Err(err)) => ExecutorError::Worker(err),
                            None => break false,
                        };
                        let _ = closed_sender.send_replace(Err(error));
                        break false
                    },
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
                        Err(_) = closed.changed() => break,// not good
                        _ = completed_recv.recv() => {}
                    }
                }
            }
        });
        Self { close_signal, closed_state }
    }

    pub fn close(&self) {
        self.close_signal.send_replace(true);
    }

    pub async fn closed(&mut self) -> Result<(), ExecutorError<Err>> {
        match self.closed_state.wait_for(|state| state.is_err()).await {
            Ok(_) => todo!(),
            Err(_) => todo!(), //self.closed_state.borrow_and_update().clone(),
        }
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
