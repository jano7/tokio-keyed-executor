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

/// Configures a pool of Tokio workers that process a [`Source`] in order per key.
///
/// Each task finishes before the next task for the same key starts. Tasks for
/// different keys can run concurrently and finish in any order. Processing
/// starts when you call [`spawn`](Self::spawn).
///
/// # Examples
///
/// Order 7 always prints `created` before `shipped`. Order 8 can print
/// before, between, or after those events.
///
/// ```
/// use std::convert::Infallible;
/// use tokio::sync::mpsc;
/// use tokio_keyed_executor::KeyedExecutor;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let (sender, input) = mpsc::channel(3);
/// let mut handle = KeyedExecutor::new(input)
///     .num_workers(2)
///     .max_in_flight(8)
///     .spawn(|&order, event| async move {
///         println!("Order {order} {event}");
///         Ok::<_, Infallible>(())
///     });
///
/// sender.send((7, "created")).await.unwrap();
/// sender.send((8, "created")).await.unwrap();
/// sender.send((7, "shipped")).await.unwrap();
/// drop(sender); // Signal the end of input.
///
/// handle.join().await.unwrap().unwrap();
/// # }
/// ```
#[must_use = "call spawn to start processing the source"]
pub struct KeyedExecutor<Input, HashBuilder = DefaultHashBuilder> {
    source: Input,
    max_in_flight: usize,
    num_workers: usize,
    hash_builder: HashBuilder,
}

impl<Input> KeyedExecutor<Input> {
    /// Creates an executor for `source` using [`hashbrown::DefaultHashBuilder`].
    ///
    /// [`num_workers`](Self::num_workers) defaults to the current Tokio runtime's
    /// worker count, with a minimum of two. [`max_in_flight`](Self::max_in_flight)
    /// defaults to eight times that initial worker count.
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime.
    pub fn new<Key, Value>(source: Input) -> Self
    where
        Input: Source<Key, Value>,
    {
        let num_workers = Handle::current().metrics().num_workers().max(2);
        Self { source, max_in_flight: num_workers * 8, num_workers, hash_builder: DefaultHashBuilder::default() }
    }
}

impl<Input, HashBuilder> KeyedExecutor<Input, HashBuilder> {
    /// Limits the total number of queued and running items across all keys.
    ///
    /// Each item counts toward the limit until the executor reports its
    /// success to [`Source::on_processed`]. The limit must be at least
    /// [`num_workers`](Self::num_workers) when you call [`spawn`](Self::spawn).
    pub fn max_in_flight(mut self, limit: usize) -> Self {
        self.max_in_flight = limit;
        self
    }

    /// Sets the number of workers, limiting how many keys can run concurrently.
    ///
    /// Changing this setting leaves [`max_in_flight`](Self::max_in_flight)
    /// unchanged. [`spawn`](Self::spawn) requires at least two workers.
    pub fn num_workers(mut self, limit: usize) -> Self {
        self.num_workers = limit;
        self
    }

    /// Sets the [`BuildHasher`] used to look up the worker for each active key.
    ///
    /// For the standard library's randomized hashing, pass
    /// [`std::hash::RandomState::new()`].
    pub fn hasher<NewHashBuilder: BuildHasher>(self, hash_builder: NewHashBuilder) -> KeyedExecutor<Input, NewHashBuilder> {
        KeyedExecutor { source: self.source, max_in_flight: self.max_in_flight, num_workers: self.num_workers, hash_builder }
    }

    /// Starts processing on the current Tokio runtime.
    ///
    /// Each worker calls its own clone of `task` with a borrowed key and an
    /// owned value. Copy or clone the key before moving it into the returned
    /// future. Once a key's queue drains, a different worker may handle its
    /// next item.
    ///
    /// At the end of input or after [`ExecutorHandle::cancel`], the executor
    /// finishes outstanding work and calls [`Source::flush`]. Dropping the
    /// handle requests an [abort](ExecutorHandle::abort), which can interrupt
    /// both draining and flushing.
    ///
    /// Await [`ExecutorHandle::join`] to observe the result. A source read
    /// error, task error, or worker panic stops processing for all keys and
    /// skips the flush. These failures and flush errors are reported as
    /// [`ExecutorError`].
    ///
    /// # Panics
    ///
    /// Panics outside a Tokio runtime or unless `2 <= num_workers <= max_in_flight`.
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

#[cfg(test)]
mod tests {
    use super::KeyedExecutor;
    use tokio::{runtime::Builder, sync::mpsc};

    #[test]
    fn default_in_flight_limit_is_eight_times_the_initial_worker_count() {
        for (threads, workers, max_in_flight) in [(1, 2, 16), (3, 3, 24)] {
            let runtime = Builder::new_multi_thread().worker_threads(threads).build().unwrap();
            let _guard = runtime.enter();
            let (_, input) = mpsc::channel::<((), ())>(1);
            let executor = KeyedExecutor::new(input);

            assert_eq!(executor.num_workers, workers);
            assert_eq!(executor.max_in_flight, max_in_flight);
        }
    }
}
