use crate::{ExecutorError, ExecutorHandle, KeyedExecutor, Source};
use std::{
    convert::Infallible,
    hash::{BuildHasher, Hash},
    pin::{Pin, pin},
    task::{Context, Poll, ready},
};
use tokio::sync::mpsc;
use tokio_stream::{Stream, StreamExt};

struct StreamInput<Upstream> {
    stream: Pin<Box<Upstream>>,
}

impl<Upstream> StreamInput<Upstream> {
    fn new(stream: Upstream) -> Self {
        Self { stream: Box::pin(stream) }
    }
}

impl<Upstream, Key, Value> Source<Key, Value> for StreamInput<Upstream>
where
    Upstream: Stream<Item = (Key, Value)> + Send,
    Key: Send,
    Value: Send,
{
    type Error = Infallible;

    async fn read_batch(&mut self, buffer: &mut Vec<(Key, Value)>, limit: usize) -> Result<usize, Self::Error> {
        if limit == 0 {
            return Ok(0);
        }
        let Some(item) = self.stream.next().await else {
            return Ok(0);
        };
        buffer.push(item);
        Ok(1)
    }
}

const OUTPUT_BUFFER_SIZE: usize = 16;

struct MappedStream<MappedValue, MapperError> {
    handle: ExecutorHandle<Infallible, MapperError>,
    output: mpsc::Receiver<MappedValue>,
}

impl<MappedValue, MapperError> Stream for MappedStream<MappedValue, MapperError> {
    type Item = Result<MappedValue, ExecutorError<Infallible, MapperError>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Drain buffered successes before reporting the executor's terminal error.
        if let Some(value) = ready!(self.output.poll_recv(cx)) {
            return Poll::Ready(Some(Ok(value)));
        }
        match ready!(pin!(self.handle.join()).poll(cx)) {
            Some(Err(err)) => Poll::Ready(Some(Err(err))),
            Some(Ok(())) | None => Poll::Ready(None),
        }
    }
}

fn spawn_map<Upstream, Key, Value, Mapper, MapperFuture, MappedValue, MapperError>(
    executor: KeyedExecutor<StreamInput<Upstream>, impl BuildHasher + Send + 'static>,
    mut f: Mapper,
) -> MappedStream<MappedValue, MapperError>
where
    Upstream: Stream<Item = (Key, Value)> + Send + 'static,
    Key: Clone + Eq + Hash + Send + 'static,
    Value: Send + 'static,
    MappedValue: Send + 'static,
    MapperError: Send + 'static,
    Mapper: FnMut(&Key, Value) -> MapperFuture + Clone + Send + 'static,
    MapperFuture: Future<Output = Result<MappedValue, MapperError>> + Send + 'static,
{
    let (sender, output) = mpsc::channel(OUTPUT_BUFFER_SIZE);
    let handle = executor.spawn(move |key, value| {
        let future = f(key, value);
        let sender = sender.clone();
        async move {
            let value = future.await?;
            // Closing the receiver also drops the handle and requests an abort.
            let _ = sender.send(value).await;
            Ok(())
        }
    });
    MappedStream { handle, output }
}

/// Asynchronous mapping for streams of `(key, value)` pairs.
pub trait KeyedStreamExt<Key, Value>: Stream<Item = (Key, Value)> + Sized {
    /// Maps values asynchronously in input order per key.
    ///
    /// Each worker calls its own clone of `f` with a reference to the key and
    /// the owned value. Different keys can run concurrently. The worker count
    /// and in-flight limit default to those of [`KeyedExecutor::new`].
    ///
    /// A task error or worker panic stops the executor for all keys. After any
    /// buffered successes, the stream yields one [`ExecutorError::Task`] or
    /// [`ExecutorError::Worker`] and ends. Dropping the stream requests an abort.
    ///
    /// # Examples
    ///
    /// ```
    /// use tokio_keyed_executor::{ExecutorError, KeyedStreamExt};
    /// use tokio_stream::{StreamExt, iter};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let mut readings = iter([("meter", "42"), ("meter", "invalid")])
    ///     .keyed_map(|&key, text| async move {
    ///         text.parse::<u32>().map(|value| (key, value))
    ///     });
    ///
    /// assert!(matches!(readings.next().await, Some(Ok(("meter", 42)))));
    /// assert!(matches!(readings.next().await, Some(Err(ExecutorError::Task(_)))));
    /// assert!(readings.next().await.is_none());
    /// # }
    /// ```
    fn keyed_map<Mapper, MapperFuture, MappedValue, MapperError>(
        self,
        f: Mapper,
    ) -> impl Stream<Item = Result<MappedValue, ExecutorError<Infallible, MapperError>>> + Unpin + Send
    where
        Self: Send + 'static,
        Key: Clone + Eq + Hash + Send + 'static,
        Value: Send + 'static,
        MappedValue: Send + 'static,
        MapperError: Send + 'static,
        Mapper: FnMut(&Key, Value) -> MapperFuture + Clone + Send + 'static,
        MapperFuture: Future<Output = Result<MappedValue, MapperError>> + Send + 'static,
    {
        spawn_map(KeyedExecutor::new(StreamInput::new(self)), f)
    }

    /// Maps the stream with the supplied [`BuildHasher`] for its keys.
    /// [`keyed_map`](Self::keyed_map) uses [`hashbrown::DefaultHashBuilder`] by default.
    ///
    /// For standard library hashing, call
    /// `stream.keyed_map_with_hasher(task, std::hash::RandomState::new())`.
    fn keyed_map_with_hasher<Mapper, MapperFuture, MappedValue, MapperError>(
        self,
        f: Mapper,
        hash_builder: impl BuildHasher + Send + 'static,
    ) -> impl Stream<Item = Result<MappedValue, ExecutorError<Infallible, MapperError>>> + Unpin + Send
    where
        Self: Send + 'static,
        Key: Clone + Eq + Hash + Send + 'static,
        Value: Send + 'static,
        MappedValue: Send + 'static,
        MapperError: Send + 'static,
        Mapper: FnMut(&Key, Value) -> MapperFuture + Clone + Send + 'static,
        MapperFuture: Future<Output = Result<MappedValue, MapperError>> + Send + 'static,
    {
        spawn_map(KeyedExecutor::new(StreamInput::new(self)).hasher(hash_builder), f)
    }

    /// Like [`keyed_map`](Self::keyed_map), with explicit limits on unfinished
    /// items across all keys and the number of workers.
    ///
    /// # Panics
    ///
    /// Panics unless `2 <= num_workers <= max_in_flight`.
    fn keyed_map_with_limits<Mapper, MapperFuture, MappedValue, MapperError>(
        self,
        f: Mapper,
        max_in_flight: usize,
        num_workers: usize,
    ) -> impl Stream<Item = Result<MappedValue, ExecutorError<Infallible, MapperError>>> + Unpin + Send
    where
        Self: Send + 'static,
        Key: Clone + Eq + Hash + Send + 'static,
        Value: Send + 'static,
        MappedValue: Send + 'static,
        MapperError: Send + 'static,
        Mapper: FnMut(&Key, Value) -> MapperFuture + Clone + Send + 'static,
        MapperFuture: Future<Output = Result<MappedValue, MapperError>> + Send + 'static,
    {
        let executor = KeyedExecutor::new(StreamInput::new(self)).max_in_flight(max_in_flight).num_workers(num_workers);
        spawn_map(executor, f)
    }

    /// Uses the limits from [`keyed_map_with_limits`](Self::keyed_map_with_limits)
    /// and a custom [`BuildHasher`].
    fn keyed_map_with_limits_and_hasher<Mapper, MapperFuture, MappedValue, MapperError>(
        self,
        f: Mapper,
        max_in_flight: usize,
        num_workers: usize,
        hash_builder: impl BuildHasher + Send + 'static,
    ) -> impl Stream<Item = Result<MappedValue, ExecutorError<Infallible, MapperError>>> + Unpin + Send
    where
        Self: Send + 'static,
        Key: Clone + Eq + Hash + Send + 'static,
        Value: Send + 'static,
        MappedValue: Send + 'static,
        MapperError: Send + 'static,
        Mapper: FnMut(&Key, Value) -> MapperFuture + Clone + Send + 'static,
        MapperFuture: Future<Output = Result<MappedValue, MapperError>> + Send + 'static,
    {
        let executor = KeyedExecutor::new(StreamInput::new(self)).max_in_flight(max_in_flight).num_workers(num_workers).hasher(hash_builder);
        spawn_map(executor, f)
    }
}

impl<Upstream, Key, Value> KeyedStreamExt<Key, Value> for Upstream where Upstream: Stream<Item = (Key, Value)> {}
