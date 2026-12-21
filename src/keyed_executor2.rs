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
    Worker(Box<dyn Error>),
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

/// Configure a background executor that processes each key's tasks in order.
///
/// ```
/// use tokio::sync::mpsc;
/// use tokio_keyed_executor::keyed_executor2::KeyedExecutor;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let (tx, source) = mpsc::channel(8);
/// let handle = KeyedExecutor::new(source)
///     .max_in_flight(4)
///     .hasher(std::hash::RandomState::new())
///     .spawn(|value: String| async move { value.parse::<u32>().map(|_| ()) });
///
/// tx.send(("meter", "42".to_owned())).await.unwrap();
/// drop(tx);
/// assert!(handle.join().await.is_ok());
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
    pub fn new(source: S) -> Self {
        let num_workers = Handle::current().metrics().num_workers().max(2);
        Self { source, max_in_flight: num_workers, num_workers, hash_builder: DefaultHashBuilder::default() }
    }
}

impl<S, H> KeyedExecutor<S, H> {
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

    pub fn hasher<B: BuildHasher>(self, hash_builder: B) -> KeyedExecutor<S, B> {
        KeyedExecutor { source: self.source, max_in_flight: self.max_in_flight, num_workers: self.num_workers, hash_builder }
    }

    pub fn spawn<K, V, T, F, E>(self, task: T) -> ExecutorHandle<S::Error, E>
    where
        S: Source<K, V> + Send + 'static,
        H: BuildHasher + Send + 'static,
        K: Clone + Hash + Eq + Send + 'static,
        V: Send + 'static,
        E: Send + 'static,
        F: Future<Output = Result<(), E>> + Send + 'static,
        T: FnMut(V) -> F + Clone + Send + 'static,
    {
        // let Self { mut source, max_in_flight, num_workers, hash_builder } = self;
        // let cancellation = CancelHandle::new();
        // // let cancelled = cancellation.clone().cancelled_owned();
        // let (completed, mut completed_recv) = mpsc::unbounded_channel();
        // let mut worker_tasks = JoinSet::new();
        // let mut idle_workers = Vec::with_capacity(max_in_flight);
        // for _ in 0..max_in_flight {
        //     idle_workers.push(Worker::spawn(task.clone(), completed.clone(), &mut worker_tasks));
        // }
        // let mut waiting_for_completion = 0usize;
        // let mut busy_workers = HashMap::<K, Worker<K, V>, _>::with_capacity_and_hasher(max_in_flight, hash_builder);

        // let handle = tokio::spawn(async move {
        //     let run = async {
        //         let mut batch = Vec::with_capacity(max_in_flight);
        //         loop {
        //             let limit = max_in_flight - waiting_for_completion;
        //             tokio::select! {
        //                 biased;
        //                 // _ = cancelled => {

        //                 // },
        //                 Some(result) = worker_tasks.join_next() => {
        //                     result.map_err(ExecutorError::Worker)?.map_err(ExecutorError::Task)?;
        //                 }
        //                 Some(key) = completed_recv.recv() => {
        //                     waiting_for_completion -= 1;
        //                     if let EntryRef::Occupied(mut entry) = busy_workers.entry_ref(&key)
        //                         && entry.get_mut().queue_completed()
        //                     {
        //                         idle_workers.push(entry.remove());
        //                     }
        //                 }
        //                 read = source.read(&mut batch, limit), if limit > 0 && !idle_workers.is_empty() => {
        //                     if read == 0 {
        //                         break;
        //                     }
        //                     for (key, input) in batch.drain(..) {
        //                         let worker = busy_workers.entry_ref(&key).or_insert_with(|| idle_workers.pop().unwrap());
        //                         worker.enqueue(key, input);
        //                     }
        //                     waiting_for_completion += read;
        //                 }
        //             }
        //         }

        //         // Close the queues so workers finish after their last pending item.
        //         drop(source);
        //         drop(busy_workers);
        //         drop(idle_workers);
        //         while let Some(result) = worker_tasks.join_next().await {
        //             result.map_err(ExecutorError::Worker)?.map_err(ExecutorError::Task)?;
        //         }
        //         Ok(())
        //     };
        //     let outcome = tokio::select! {
        //         biased;
        //         _ = cancelled => Ok(()),
        //         result = run => result,
        //     };
        //     worker_tasks.shutdown().await;
        //     outcome
        // });
        // ExecutorHandle { handle }
        todo!()
    }
}

/// A single-owner handle to a running executor. Dropping it detaches the executor.
#[derive(Debug)]
pub struct ExecutorHandle<S, T> {
    handle: JoinHandle<Result<(), ExecutorError<S, T>>>,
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
