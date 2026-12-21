use crate::{InputReader, default_max_in_flight};
use hashbrown::{DefaultHashBuilder, HashMap, hash_map::EntryRef};
use std::{
    error::Error,
    fmt::{self, Display},
    hash::{BuildHasher, Hash},
    sync::Arc,
};
use tokio::{
    runtime::Handle,
    sync::mpsc,
    task::{JoinHandle, JoinSet},
};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitReason {
    /// The input ended and all queued tasks finished successfully.
    Completed,
    /// The executor stopped in response to a cancellation request.
    Cancelled,
}

#[derive(Debug, Clone)]
pub enum ExecutorError<Err> {
    Source(Err),
    Task(Err),
    Worker(Arc<dyn Error + Send + Sync>),
}

impl<Err> ExecutorError<Err> {
    fn worker(err: impl Error + Send + Sync + 'static) -> Self {
        Self::Worker(Arc::new(err))
    }
}

impl<Err: Error + 'static> Error for ExecutorError<Err> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Source(err) | Self::Task(err) => Some(err),
            Self::Worker(err) => Some(err.as_ref()),
        }
    }
}

impl<Err: Error> Display for ExecutorError<Err> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Source(err) => write!(f, "source failed: {err}"),
            Self::Task(err) => write!(f, "task failed: {err}"),
            Self::Worker(err) => write!(f, "worker failed: {err}"),
        }
    }
}

/// Configure a background executor that processes each key's tasks in order.
///
/// ```
/// use tokio::sync::mpsc;
/// use tokio_keyed_executor::keyed_executor2::{ExitReason, KeyedExecutor};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let (tx, source) = mpsc::channel(8);
/// let (handle, _cancellation) = KeyedExecutor::new(source)
///     .max_in_flight(4)
///     .hasher(std::hash::RandomState::new())
///     .spawn(|value: String| async move { value.parse::<u32>().map(|_| ()) });
///
/// tx.send(("meter", "42".to_owned())).await.unwrap();
/// drop(tx);
/// assert_eq!(handle.join().await.unwrap(), ExitReason::Completed);
/// # }
/// ```
#[must_use = "call spawn to start processing the source"]
pub struct KeyedExecutor<S, H = DefaultHashBuilder> {
    source: S,
    max_in_flight: usize,
    num_workers: usize,
    hash_builder: H,
}

impl<S> KeyedExecutor<S> {
    /// Configure an executor without starting any tasks or reading the source.
    pub fn new(source: S) -> Self {
        let max_in_flight = Handle::current().metrics().num_workers().max(2);
        Self { source, max_in_flight, num_workers: max_in_flight, hash_builder: DefaultHashBuilder::default() }
    }
}

impl<S, H> KeyedExecutor<S, H> {
    /// Limit the number of queued and running tasks across all keys.
    /// Defaults to the runtime's worker count, with a minimum of two.
    ///
    /// # Panics
    ///
    /// Panics if the limit is less than two.
    pub fn max_in_flight(mut self, limit: usize) -> Self {
        assert!(limit >= 2, "max_in_flight must be at least 2 (got {limit})");
        self.max_in_flight = limit;
        self
    }

    pub fn num_workers(mut self, limit: usize) -> Self {
        assert!(limit >= 2, "num_workers must be at least 2 (got {limit})");
        self.num_workers = limit;
        self
    }

    /// Choose the hash builder used to look up workers by key.
    pub fn hasher<B: BuildHasher>(self, hash_builder: B) -> KeyedExecutor<S, B> {
        KeyedExecutor { source: self.source, max_in_flight: self.max_in_flight, num_workers: self.num_workers, hash_builder }
    }

    /// Start processing the source on the current Tokio runtime.
    ///
    /// End the input to drain queued work, or call `cancel()` on the returned
    /// token to stop queued and running tasks. Dropping the token has no effect.
    /// A task failure stops the executor and is returned by [`ExecutorHandle::join`].
    pub fn spawn<Key, In, Task, Fut, Err>(self, task: Task) -> (ExecutorHandle<Err>, CancellationToken)
    where
        S: InputReader<Key, In> + Send + 'static,
        H: BuildHasher + Send + 'static,
        Key: Clone + Hash + Eq + Send + 'static,
        In: Send + 'static,
        Err: Send + 'static,
        Task: FnMut(In) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<(), Err>> + Send + 'static,
    {
        let Self { mut source, max_in_flight, num_workers, hash_builder } = self;
        let cancellation = CancellationToken::new();
        let cancelled = cancellation.clone().cancelled_owned();
        let (completed, mut completed_recv) = mpsc::unbounded_channel();
        let mut worker_tasks = JoinSet::new();
        let mut idle_workers = Vec::with_capacity(max_in_flight);
        for _ in 0..max_in_flight {
            idle_workers.push(Worker::spawn(task.clone(), completed.clone(), &mut worker_tasks));
        }
        let mut waiting_for_completion = 0usize;
        let mut busy_workers = HashMap::<Key, Worker<Key, In>, _>::with_capacity_and_hasher(max_in_flight, hash_builder);

        let handle = tokio::spawn(async move {
            let run = async {
                let mut batch = Vec::with_capacity(max_in_flight);
                loop {
                    let limit = max_in_flight - waiting_for_completion;
                    tokio::select! {
                        biased;
                        // _ = cancelled => {

                        // },
                        Some(result) = worker_tasks.join_next() => {
                            result.map_err(ExecutorError::worker)?.map_err(ExecutorError::Task)?;
                        }
                        Some(key) = completed_recv.recv() => {
                            waiting_for_completion -= 1;
                            if let EntryRef::Occupied(mut entry) = busy_workers.entry_ref(&key)
                                && entry.get_mut().queue_completed()
                            {
                                idle_workers.push(entry.remove());
                            }
                        }
                        read = source.read(&mut batch, limit), if limit > 0 && !idle_workers.is_empty() => {
                            if read == 0 {
                                break;
                            }
                            for (key, input) in batch.drain(..) {
                                let worker = busy_workers.entry_ref(&key).or_insert_with(|| idle_workers.pop().unwrap());
                                worker.enqueue(key, input);
                            }
                            waiting_for_completion += read;
                        }
                    }
                }

                // Close the queues so workers finish after their last pending item.
                drop(source);
                drop(busy_workers);
                drop(idle_workers);
                while let Some(result) = worker_tasks.join_next().await {
                    result.map_err(ExecutorError::worker)?.map_err(ExecutorError::Task)?;
                }
                Ok(ExitReason::Completed)
            };
            let outcome = tokio::select! {
                biased;
                _ = cancelled => Ok(ExitReason::Cancelled),
                result = run => result,
            };
            worker_tasks.shutdown().await;
            outcome
        });
        (ExecutorHandle { handle }, cancellation)
    }
}

/// A single-owner handle to a running executor. Dropping it detaches the executor.
#[derive(Debug)]
pub struct ExecutorHandle<Err> {
    handle: JoinHandle<Result<ExitReason, ExecutorError<Err>>>,
}

impl<Err> ExecutorHandle<Err> {
    /// Wait for the executor and its workers to stop and return the exit reason or error.
    pub async fn join(self) -> Result<ExitReason, ExecutorError<Err>> {
        self.handle.await.map_err(ExecutorError::worker)?
    }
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
    fn spawn<Task, Fut, Err>(mut task: Task, task_completed: mpsc::UnboundedSender<Key>, tasks: &mut JoinSet<Result<(), Err>>) -> Self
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        cell::Cell,
        hash::DefaultHasher,
        sync::atomic::{AtomicBool, Ordering},
        time::Duration,
    };
    use tokio::sync::oneshot;
    use tokio::time::timeout;

    #[tokio::test]
    #[should_panic(expected = "max_in_flight must be at least 2")]
    async fn validates_the_limit_before_spawn() {
        let (_, rx) = mpsc::channel::<(u8, u8)>(1);
        let _ = KeyedExecutor::new(rx).max_in_flight(1);
    }

    #[tokio::test]
    async fn uses_the_configured_capacity_and_hasher() {
        struct RecordingBuilder(Arc<AtomicBool>);

        impl BuildHasher for RecordingBuilder {
            type Hasher = DefaultHasher;

            fn build_hasher(&self) -> Self::Hasher {
                self.0.store(true, Ordering::Relaxed);
                DefaultHasher::new()
            }
        }

        let used = Arc::new(AtomicBool::new(false));
        let (tx, rx) = mpsc::channel(4);
        for key in 0..4 {
            tx.try_send((key, ())).unwrap();
        }
        let (started, mut running) = mpsc::unbounded_channel();
        let (handle, cancellation) = KeyedExecutor::new(rx).max_in_flight(3).hasher(RecordingBuilder(used.clone())).spawn(move |()| {
            started.send(()).unwrap();
            std::future::pending::<Result<(), ()>>()
        });

        // Three keys can start concurrently. The fourth must stay in the input.
        for _ in 0..3 {
            assert_eq!(timeout(Duration::from_secs(2), running.recv()).await.unwrap(), Some(()));
        }
        assert_eq!(tx.capacity(), 3);
        assert!(used.load(Ordering::Relaxed));
        cancellation.cancel();
        assert_eq!(handle.join().await.unwrap(), ExitReason::Cancelled);
    }

    #[tokio::test]
    async fn join_reports_completion_after_queued_tasks_finish() {
        let (tx, rx) = mpsc::unbounded_channel();
        tx.send((1, 10)).unwrap();
        tx.send((1, 20)).unwrap();
        drop(tx);

        let (output, mut results) = mpsc::unbounded_channel();
        let (handle, _) = KeyedExecutor::new(rx).spawn(move |value| {
            let output = output.clone();
            async move {
                tokio::task::yield_now().await;
                output.send(value).unwrap();
                Ok::<_, ()>(())
            }
        });

        assert_eq!(handle.join().await.unwrap(), ExitReason::Completed);
        assert_eq!(results.try_recv().unwrap(), 10);
        assert_eq!(results.try_recv().unwrap(), 20);
    }

    #[tokio::test]
    async fn cancel_stops_running_work_during_drain() {
        let (tx, rx) = mpsc::unbounded_channel();
        let (started, running) = oneshot::channel();
        let (stopped, mut dropped) = oneshot::channel::<()>();
        tx.send((1, (started, stopped))).unwrap();
        drop(tx);

        let (handle, cancellation) = KeyedExecutor::new(rx).spawn(|(started, stopped)| async move {
            let _guard = stopped;
            started.send(()).unwrap();
            std::future::pending::<Result<(), ()>>().await
        });
        running.await.unwrap();
        cancellation.clone().cancel();

        assert_eq!(handle.join().await.unwrap(), ExitReason::Cancelled);
        assert_eq!(dropped.try_recv(), Err(oneshot::error::TryRecvError::Closed));
    }

    #[tokio::test]
    async fn join_returns_the_original_task_error_without_clone_or_sync() {
        struct Failure(Cell<i32>);

        let (tx, rx) = mpsc::unbounded_channel();
        tx.send((1, ())).unwrap();
        let (handle, _) = KeyedExecutor::new(rx).spawn(|()| async { Err(Failure(Cell::new(42))) });

        assert!(matches!(handle.join().await, Err(ExecutorError::Task(Failure(value))) if value.get() == 42));
    }

    #[tokio::test]
    async fn join_reports_a_worker_panic() {
        let (tx, rx) = mpsc::unbounded_channel();
        tx.send((1, ())).unwrap();
        let (handle, _) = KeyedExecutor::new(rx).spawn(|()| -> std::future::Ready<Result<(), ()>> { panic!("worker panic") });

        assert!(matches!(handle.join().await, Err(ExecutorError::Worker(_))));
    }
}
