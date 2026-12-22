use crate::Source;
use hashbrown::DefaultHashBuilder;
use std::{
    convert::Infallible,
    hash::{BuildHasher, Hash},
    pin::Pin,
    time::Duration,
};
use tokio::sync::mpsc;
use tokio_stream::{Stream, StreamExt, wrappers::ReceiverStream};

struct StreamInput<S> {
    stream: Pin<Box<S>>,
}

impl<S> StreamInput<S> {
    fn new(stream: S) -> Self {
        Self { stream: Box::pin(stream) }
    }
}

impl<S, Key, Value> Source<Key, Value> for StreamInput<S>
where
    S: Stream<Item = (Key, Value)> + Send,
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

pub trait KeyedStreamExt<Key, Value>: Stream<Item = (Key, Value)> + Sized {
    /// Maps values asynchronously in input order per key.
    ///
    /// Different keys may run concurrently. The closure receives only the value
    /// from each `(key, value)` pair, and the output stream yields its results.
    /// After yielding an error, the stream skips later inputs for that key.
    fn keyed_map<F, Fut, Out, Err>(self, f: F) -> impl Stream<Item = Result<Out, Err>> + Unpin + Send
    where
        Self: Send + 'static,
        Key: Clone + Eq + Hash + Send + 'static,
        Value: Send + 'static,
        Out: Send + 'static,
        Err: Send + 'static,
        F: FnMut(&Key, Value) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<Out, Err>> + Send + 'static,
    {
        self.keyed_map_with_limits(f, 1, None)
    }

    /// Maps the stream with the supplied [`BuildHasher`] for its keys.
    /// [`keyed_map`](Self::keyed_map) uses hashbrown's [`DefaultHashBuilder`] by default.
    ///
    /// For standard library hashing, call
    /// `stream.keyed_map_with_hasher(task, std::hash::RandomState::new())`.
    fn keyed_map_with_hasher<F, Fut, Out, Err>(
        self,
        f: F,
        hash_builder: impl BuildHasher + Send + 'static,
    ) -> impl Stream<Item = Result<Out, Err>> + Unpin + Send
    where
        Self: Send + 'static,
        Key: Clone + Eq + Hash + Send + 'static,
        Value: Send + 'static,
        Out: Send + 'static,
        Err: Send + 'static,
        F: FnMut(&Key, Value) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<Out, Err>> + Send + 'static,
    {
        self.keyed_map_with_limits_and_hasher(f, 2, None, hash_builder)
    }

    fn keyed_map_with_limits<F, Fut, Out, Err>(
        self,
        f: F,
        max_in_flight: usize,
        worker_shutdown_timeout: Option<Duration>,
    ) -> impl Stream<Item = Result<Out, Err>> + Unpin + Send
    where
        Self: Send + 'static,
        Key: Clone + Eq + Hash + Send + 'static,
        Value: Send + 'static,
        Out: Send + 'static,
        Err: Send + 'static,
        F: FnMut(&Key, Value) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<Out, Err>> + Send + 'static,
    {
        self.keyed_map_with_limits_and_hasher(f, max_in_flight, worker_shutdown_timeout, DefaultHashBuilder::default())
    }

    /// Uses the limits from [`keyed_map_with_limits`](Self::keyed_map_with_limits)
    /// and a custom [`BuildHasher`]. Pass the hash builder after the worker shutdown
    /// timeout, as in `stream.keyed_map_with_limits_and_hasher(task, 8, None, std::hash::RandomState::new())`.
    fn keyed_map_with_limits_and_hasher<F, Fut, Out, Err>(
        self,
        f: F,
        max_in_flight: usize,
        worker_shutdown_timeout: Option<Duration>,
        hash_builder: impl BuildHasher + Send + 'static,
    ) -> impl Stream<Item = Result<Out, Err>> + Unpin + Send
    where
        Self: Send + 'static,
        Key: Clone + Eq + Hash + Send + 'static,
        Value: Send + 'static,
        Out: Send + 'static,
        Err: Send + 'static,
        F: FnMut(&Key, Value) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<Out, Err>> + Send + 'static,
    {
        let (output_writer, output_reader) = mpsc::channel(OUTPUT_BUFFER_SIZE);
        keyed_executor_with_limits_and_hasher(f, StreamInput::new(self), output_writer, max_in_flight, worker_shutdown_timeout, hash_builder);
        ReceiverStream::new(output_reader)
    }
}

impl<S, Key, Value> KeyedStreamExt<Key, Value> for S where S: Stream<Item = (Key, Value)> {}
