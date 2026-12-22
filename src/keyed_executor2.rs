use crate::{InputReader, Source, cancel_handle::CancelHandle};
use hashbrown::{DefaultHashBuilder, HashMap, hash_map::EntryRef};
use std::{
    error::Error,
    fmt::{self, Display},
    hash::{BuildHasher, Hash},
};
use tokio::{
    runtime::Handle,
    sync::mpsc,
    task::{JoinHandle, JoinSet},
};

#[derive(Debug)]
pub enum ExecutorError<S, T> {
    Source(S),
    Task(T),
    Worker(Box<dyn Error + Send + 'static>),
}

impl<S, T> Error for ExecutorError<S, T>
where
    S: Error + 'static,
    T: Error + 'static,
{
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Source(err) => Some(err),
            Self::Task(err) => Some(err),
            Self::Worker(err) => Some(err.as_ref()),
        }
    }
}

impl<S, T> Display for ExecutorError<S, T>
where
    S: Error,
    T: Error,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Source(err) => write!(f, "source failed: {err}"),
            Self::Task(err) => write!(f, "task failed: {err}"),
            Self::Worker(err) => write!(f, "worker failed: {err}"),
        }
    }
}

#[must_use = "call spawn to start processing the source"]
pub struct KeyedExecutor<S, H = DefaultHashBuilder> {
    source: S,
    max_in_flight: usize,
    num_workers: usize,
    hash_builder: H,
}

impl<S> KeyedExecutor<S> {
    pub fn new(source: S) -> Self {
        let num_workers = Handle::current().metrics().num_workers().max(2);
        Self { source, max_in_flight: num_workers, num_workers, hash_builder: DefaultHashBuilder::default() }
    }
}

impl<S, H> KeyedExecutor<S, H> {
    pub fn max_in_flight(mut self, limit: usize) -> Self {
        self.max_in_flight = limit;
        self
    }

    pub fn num_workers(mut self, limit: usize) -> Self {
        self.num_workers = limit;
        self
    }

    pub fn hasher<B: BuildHasher>(self, hash_builder: B) -> KeyedExecutor<S, B> {
        KeyedExecutor { source: self.source, max_in_flight: self.max_in_flight, num_workers: self.num_workers, hash_builder }
    }

    pub fn spawn<K, V, T, F, E>(self, task: T) -> ExecutorHandle<S::Error, E>
    where
        S: Source<K, V> + Send + 'static,
        H: BuildHasher + Send + 'static,
        K: Clone + Hash + Eq + Send + 'static,
        V: Send + 'static,
        T: FnMut(&K, V) -> F + Clone + Send + 'static,
        F: Future<Output = Result<(), E>> + Send + 'static,
        E: Send + 'static,
    {
        let Self { mut source, max_in_flight, num_workers, hash_builder } = self;

        assert!(max_in_flight >= 2, "max_in_flight must be at least 2 (got {max_in_flight})");
        assert!(num_workers >= 2, "num_workers must be at least 2 (got {num_workers})");
        assert!(num_workers <= max_in_flight, "num_workers must be at most max_in_flight (got {num_workers} which is more than {max_in_flight})");

        let cancel_handle = CancelHandle::new();
        let cancel_rx = cancel_handle.clone();
        let mut worker_set = JoinSet::new();
        let (completed_key_tx, mut completed_key_rx) = mpsc::unbounded_channel();
        let mut idle_workers = Vec::with_capacity(max_in_flight);
        for _ in 0..max_in_flight {
            idle_workers.push(Worker::spawn(task.clone(), completed_key_tx.clone(), &mut worker_set));
        }
        let mut waiting_for_completion = 0usize;
        let mut busy_workers = HashMap::<K, Worker<K, V>, _>::with_capacity_and_hasher(max_in_flight, hash_builder);

        let join_handle = tokio::spawn(async move {
            let mut batch = Vec::with_capacity(max_in_flight);
            let mut result = Ok(());
            loop {
                let limit = (max_in_flight - waiting_for_completion).min(idle_workers.len());
                tokio::select! {
                    biased;
                    _ = cancel_rx.cancelled_or_aborted() => break,
                    Some(stopped) = worker_set.join_next() => {
                        result = match stopped {
                            Ok(Err(err)) => Err(ExecutorError::Task(err)),
                            Err(err) => Err(ExecutorError::Worker(Box::new(err))),
                            _ => panic!("unreachable"),
                        };
                        break;
                    },
                    Some(key) = completed_key_rx.recv() => {
                        waiting_for_completion -= 1;
                        if let EntryRef::Occupied(mut entry) = busy_workers.entry_ref(&key)
                            && entry.get_mut().queue_completed()
                        {
                            idle_workers.push(entry.remove());
                        }
                    }
                    read_result = source.read_batch(&mut batch, limit), if limit > 0 => {
                        match read_result {
                            Ok(read) => {
                                if read == 0 {
                                    break;
                                }
                                for (key, value) in batch.drain(..) {
                                    let worker = busy_workers.entry_ref(&key).or_insert_with(|| idle_workers.pop().unwrap());
                                    worker.enqueue(key, value);
                                }
                                waiting_for_completion += read;
                            },
                            Err(err) => {
                                result = Err(ExecutorError::Source(err));
                                break;
                            },
                        }
                    }
                }
            }

            drop(source);
            drop(busy_workers);
            drop(idle_workers);
            let mut aborted = false;
            if result.is_err() {
                worker_set.abort_all();
                aborted = true;
            }
            loop {
                tokio::select! {
                    biased;
                    _ = cancel_rx.aborted(), if !aborted => {
                        worker_set.abort_all();
                        aborted = true;
                    },
                    stopped = worker_set.join_next() => {
                        match stopped {
                            Some(Ok(Err(err))) if !aborted => {
                                result = Err(ExecutorError::Task(err));
                                worker_set.abort_all();
                                aborted = true;
                            },
                            Some(Err(err)) if !aborted => {
                                result = Err(ExecutorError::Worker(Box::new(err)));
                                worker_set.abort_all();
                                aborted = true;
                            },
                            None => break,
                            _ => {},
                        }
                    },
                }
            }
            result
        });
        ExecutorHandle { join_handle, cancel_handle }
    }
}

/// A single-owner handle to a running executor. Dropping it detaches the executor.
pub struct ExecutorHandle<S, T> {
    join_handle: JoinHandle<Result<(), ExecutorError<S, T>>>,
    cancel_handle: CancelHandle,
}

impl<S, T> ExecutorHandle<S, T> {
    /// Wait for the executor and its workers to stop and return the exit reason or error.
    pub async fn join(self) -> Result<(), ExecutorError<S, T>> {
        // self.handle.await.map_err(ExecutorError::worker)?
        todo!()
    }
}

struct Worker<Key, In> {
    sender: mpsc::UnboundedSender<(Key, In)>,
    queued: usize,
}

impl<Key, Value> Worker<Key, Value>
where
    Key: Send + 'static,
    Value: Send + 'static,
{
    fn spawn<Task, Fut, Err>(mut f: Task, completed_key_tx: mpsc::UnboundedSender<Key>, worker_set: &mut JoinSet<Result<(), Err>>) -> Self
    where
        Task: FnMut(&Key, Value) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), Err>> + Send + 'static,
        Err: Send + 'static,
    {
        let (sender, mut receiver) = mpsc::unbounded_channel::<(Key, Value)>();
        worker_set.spawn(async move {
            while let Some((key, input)) = receiver.recv().await {
                f(&key, input).await?;
                let _ = completed_key_tx.send(key);
            }
            Ok(())
        });
        Self { sender, queued: 0 }
    }

    fn enqueue(&mut self, key: Key, value: Value) {
        self.queued = self.queued.saturating_add(1);
        let _ = self.sender.send((key, value));
    }

    fn queue_completed(&mut self) -> bool {
        self.queued = self.queued.saturating_sub(1);
        self.queued == 0
    }
}
