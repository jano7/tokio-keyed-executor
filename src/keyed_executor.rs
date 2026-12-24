use crate::Source;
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
use tokio_util::sync::CancellationToken;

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

        let cancel_token = CancellationToken::new();
        let abort_token = CancellationToken::new();
        let cancelled = cancel_token.clone().cancelled_owned();
        let aborted = abort_token.clone().cancelled_owned();
        let (mut workers, mut completed_key_rx) = WorkerSet::new();
        let mut idle_workers: Vec<_> = (0..num_workers).map(|_| workers.spawn(task.clone())).collect();
        let mut busy_workers = HashMap::<K, Worker<K, V>, _>::with_capacity_and_hasher(num_workers, hash_builder);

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
                        Some(Ok(())) => continue,
                        Some(Err(err)) => break Err(err),
                        None => return source.flush().await.map_err(ExecutorError::Source),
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
                    // select! evaluates expressions even for disabled branches, but only polls enabled ones.
                    // The async wrapper ensures read_batch is called only when the wrapper is polled.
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
        ExecutorHandle { join_handle: Some(join_handle), cancel_token, abort_token }
    }
}

/// A single-owner handle to a running executor. Dropping it requests an abort.
pub struct ExecutorHandle<S, T> {
    join_handle: Option<JoinHandle<Result<(), ExecutorError<S, T>>>>,
    cancel_token: CancellationToken,
    abort_token: CancellationToken,
}

impl<S, T> ExecutorHandle<S, T> {
    /// Wait for the executor and its workers to stop.
    ///
    /// The first completed join returns `Some(result)`, whether the executor
    /// succeeded or failed. Later calls return `None` immediately.
    ///
    /// # Cancellation safety
    ///
    /// This method is cancellation-safe.
    pub async fn join(&mut self) -> Option<Result<(), ExecutorError<S, T>>> {
        let result = self.join_handle.as_mut()?.await;
        self.join_handle = None;
        Some(result.unwrap_or_else(|err| Err(ExecutorError::Worker(Box::new(err)))))
    }

    /// Request a graceful shutdown. The executor stops reading new input,
    /// finishes queued and running tasks, then flushes the source.
    pub fn cancel(&self) {
        self.cancel_token.cancel();
    }

    /// Request an abort, discarding pending completion notifications.
    /// This can interrupt draining after [`Self::cancel`]. A flush already in
    /// progress runs to completion. Workers have stopped when [`Self::join`] returns.
    pub fn abort(&self) {
        self.abort_token.cancel();
    }
}

impl<S, T> Drop for ExecutorHandle<S, T> {
    fn drop(&mut self) {
        self.abort();
    }
}

struct WorkerSet<K, E> {
    workers: JoinSet<Result<(), E>>,
    completed_key_tx: mpsc::UnboundedSender<K>,
}

impl<K, E> WorkerSet<K, E>
where
    K: Send + 'static,
    E: Send + 'static,
{
    fn new() -> (Self, mpsc::UnboundedReceiver<K>) {
        let (completed_key_tx, completed_key_rx) = mpsc::unbounded_channel();
        (Self { workers: JoinSet::new(), completed_key_tx }, completed_key_rx)
    }

    fn spawn<V, T, F>(&mut self, mut task: T) -> Worker<K, V>
    where
        V: Send + 'static,
        T: FnMut(&K, V) -> F + Send + 'static,
        F: Future<Output = Result<(), E>> + Send + 'static,
    {
        let (input_tx, mut input_rx) = mpsc::unbounded_channel::<(K, V)>();
        let completed_key_tx = self.completed_key_tx.clone();
        self.workers.spawn(async move {
            while let Some((key, value)) = input_rx.recv().await {
                task(&key, value).await?;
                let _ = completed_key_tx.send(key);
            }
            Ok(())
        });
        Worker { input_tx, pending: 0 }
    }

    async fn join_next<S>(&mut self) -> Option<Result<(), ExecutorError<S, E>>> {
        Some(match self.workers.join_next().await? {
            Ok(result) => result.map_err(ExecutorError::Task),
            Err(err) => Err(ExecutorError::Worker(Box::new(err))),
        })
    }

    async fn shutdown(mut self) {
        self.workers.shutdown().await;
    }
}

struct Worker<K, V> {
    input_tx: mpsc::UnboundedSender<(K, V)>,
    pending: usize,
}

impl<K, V> Worker<K, V> {
    fn submit(&mut self, key: K, value: V) {
        self.pending += 1;
        let _ = self.input_tx.send((key, value));
    }

    fn complete_one(&mut self) -> bool {
        self.pending -= 1;
        self.pending == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{convert::Infallible, future, time::Duration};
    use tokio::{sync::oneshot, time::timeout};

    #[tokio::test]
    async fn abort_stops_reading_without_cancel() {
        let (_sender, input) = mpsc::channel::<((), ())>(1);
        let mut handle = KeyedExecutor::new(input).spawn(|_, _| future::ready(Ok::<_, Infallible>(())));

        handle.abort();
        assert!(!handle.cancel_token.is_cancelled());
        assert!(matches!(timeout(Duration::from_secs(1), handle.join()).await, Ok(Some(Ok(())))));
    }

    struct BlockingSource {
        item: Option<oneshot::Sender<()>>,
        read_cancelled: CancellationToken,
    }

    impl Source<(), oneshot::Sender<()>> for BlockingSource {
        type Error = Infallible;

        async fn read_batch(&mut self, batch: &mut Vec<((), oneshot::Sender<()>)>, _: usize) -> Result<usize, Infallible> {
            if let Some(item) = self.item.take() {
                batch.push(((), item));
                return Ok(1);
            }
            // Signal when the executor drops the pending read to start draining.
            let _guard = self.read_cancelled.clone().drop_guard();
            future::pending().await
        }
    }

    #[tokio::test]
    async fn abort_interrupts_a_graceful_drain() {
        let (started, running) = oneshot::channel();
        let read_cancelled = CancellationToken::new();
        let source = BlockingSource { item: Some(started), read_cancelled: read_cancelled.clone() };
        let mut handle = KeyedExecutor::new(source).spawn(|_, started| {
            started.send(()).unwrap();
            future::pending::<Result<(), Infallible>>()
        });

        running.await.unwrap();
        handle.cancel();
        timeout(Duration::from_secs(1), read_cancelled.cancelled()).await.unwrap();
        assert!(!handle.abort_token.is_cancelled());

        handle.abort();
        assert!(matches!(timeout(Duration::from_secs(1), handle.join()).await, Ok(Some(Ok(())))));
    }
}
