mod error;
mod handle;
mod worker;

pub use error::ExecutorError;
pub use handle::ExecutorHandle;

use crate::Source;
use hashbrown::{DefaultHashBuilder, HashMap, hash_map::EntryRef};
use std::hash::{BuildHasher, Hash};
use tokio::runtime::Handle;
use tokio_util::sync::CancellationToken;
use worker::{Worker, WorkerSet};

#[must_use = "call spawn to start processing the source"]
pub struct KeyedExecutor<Input, HashBuilder = DefaultHashBuilder> {
    source: Input,
    max_in_flight: usize,
    num_workers: usize,
    hash_builder: HashBuilder,
}

impl<Input> KeyedExecutor<Input> {
    pub fn new<Key, Value>(source: Input) -> Self
    where
        Input: Source<Key, Value>,
    {
        let num_workers = Handle::current().metrics().num_workers().max(2);
        Self { source, max_in_flight: num_workers, num_workers, hash_builder: DefaultHashBuilder::default() }
    }
}

impl<Input, HashBuilder> KeyedExecutor<Input, HashBuilder> {
    pub fn max_in_flight(mut self, limit: usize) -> Self {
        self.max_in_flight = limit;
        self
    }

    pub fn num_workers(mut self, limit: usize) -> Self {
        self.num_workers = limit;
        self
    }

    pub fn hasher<NewHashBuilder: BuildHasher>(self, hash_builder: NewHashBuilder) -> KeyedExecutor<Input, NewHashBuilder> {
        KeyedExecutor { source: self.source, max_in_flight: self.max_in_flight, num_workers: self.num_workers, hash_builder }
    }

    pub fn spawn<Key, Value, Task, TaskFuture, TaskError>(self, task: Task) -> ExecutorHandle<Input::Error, TaskError>
    where
        Input: Source<Key, Value> + Send + 'static,
        HashBuilder: BuildHasher + Send + 'static,
        Key: Clone + Hash + Eq + Send + 'static,
        Value: Send + 'static,
        Task: FnMut(&Key, Value) -> TaskFuture + Clone + Send + 'static,
        TaskFuture: Future<Output = Result<(), TaskError>> + Send + 'static,
        TaskError: Send + 'static,
    {
        let Self { mut source, max_in_flight, num_workers, hash_builder } = self;

        assert!(max_in_flight >= 2, "max_in_flight must be at least 2 (got {max_in_flight})");
        assert!(num_workers >= 2, "num_workers must be at least 2 (got {num_workers})");
        assert!(num_workers <= max_in_flight, "num_workers must be at most max_in_flight (got {num_workers} which is more than {max_in_flight})");

        let cancel_token = CancellationToken::new();
        let abort_token = CancellationToken::new();
        let cancelled = cancel_token.clone().cancelled_owned();
        let aborted = abort_token.clone().cancelled_owned();
        let (mut workers, mut completed_key_rx) = WorkerSet::new();
        let mut idle_workers: Vec<_> = (0..num_workers).map(|_| workers.spawn(task.clone())).collect();
        let mut busy_workers = HashMap::<Key, Worker<Key, Value>, _>::with_capacity_and_hasher(num_workers, hash_builder);

        let join_handle = tokio::spawn(async move {
            tokio::pin!(cancelled, aborted);
            let mut batch = Vec::with_capacity(num_workers);
            let mut in_flight = 0;
            let mut reading = true;

            let result = loop {
                let limit = (max_in_flight - in_flight).min(idle_workers.len());
                tokio::select! {
                    biased;
                    _ = &mut aborted => break Ok(()),
                    _ = &mut cancelled, if reading => reading = false,
                    stopped = workers.join_next() => match stopped {
                        Some(Ok(Ok(()))) => continue,
                        Some(Ok(Err(err))) => break Err(ExecutorError::Task(err)),
                        Some(Err(err)) => break Err(ExecutorError::Worker(Box::new(err))),
                        None => return tokio::select! {
                            biased;
                            _ = &mut aborted => Ok(()),
                            result = async { source.flush().await } => result.map_err(ExecutorError::Source),
                        },
                    },
                    Some(key) = completed_key_rx.recv() => {
                        source.on_processed(&key);
                        in_flight -= 1;
                        if reading
                            && let EntryRef::Occupied(mut entry) = busy_workers.entry_ref(&key)
                            && entry.get_mut().complete_one()
                        {
                            idle_workers.push(entry.remove());
                        }
                    },
                    read = async { source.read_batch(&mut batch, limit).await }, if reading && limit > 0 => match read {
                        Ok(0) => reading = false,
                        Ok(count) => {
                            for (key, value) in batch.drain(..) {
                                let worker = busy_workers.entry_ref(&key).or_insert_with(|| idle_workers.pop().unwrap());
                                worker.submit(key, value);
                            }
                            in_flight += count;
                        }
                        Err(err) => break Err(ExecutorError::Source(err)),
                    },
                }

                if !reading && in_flight == 0 {
                    busy_workers.clear();
                    idle_workers.clear();
                }
            };

            workers.shutdown().await;
            result
        });
        ExecutorHandle::new(join_handle, cancel_token, abort_token)
    }
}
