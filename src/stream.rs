use crate::{InputReader, default_max_in_flight, keyed_executor_with_limits_and_hasher};
use hashbrown::DefaultHashBuilder;
use std::{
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
        Self {
            stream: Box::pin(stream),
        }
    }
}

impl<S, Key, In> InputReader<Key, In> for StreamInput<S>
where
    S: Stream<Item = (Key, In)> + Send,
    Key: Send,
    In: Send,
{
    async fn read(&mut self, buffer: &mut Vec<(Key, In)>, limit: usize) -> usize {
        if limit == 0 {
            return 0;
        }
        let Some(item) = self.stream.next().await else {
            return 0;
        };
        buffer.push(item);
        1
    }
}

const OUTPUT_BUFFER_SIZE: usize = 16;

pub trait KeyedStreamExt<Key, In>: Stream<Item = (Key, In)> + Sized {
    /// Maps values asynchronously in input order per key.
    ///
    /// Different keys may run concurrently. The closure receives only the value
    /// from each `(key, value)` pair, and the output stream yields its results.
    /// After yielding an error, the stream skips later inputs for that key.
    fn keyed_map<F, Fut, Out, Err>(
        self,
        f: F,
    ) -> impl Stream<Item = Result<Out, Err>> + Unpin + Send
    where
        Self: Send + 'static,
        Key: Clone + Eq + Hash + Send + 'static,
        In: Send + 'static,
        Out: Send + 'static,
        Err: Send + 'static,
        F: FnMut(In) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<Out, Err>> + Send + 'static,
    {
        self.keyed_map_with_limits(f, default_max_in_flight(), None)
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
        In: Send + 'static,
        Out: Send + 'static,
        Err: Send + 'static,
        F: FnMut(In) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<Out, Err>> + Send + 'static,
    {
        self.keyed_map_with_limits_and_hasher(f, default_max_in_flight(), None, hash_builder)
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
        In: Send + 'static,
        Out: Send + 'static,
        Err: Send + 'static,
        F: FnMut(In) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<Out, Err>> + Send + 'static,
    {
        self.keyed_map_with_limits_and_hasher(
            f,
            max_in_flight,
            worker_shutdown_timeout,
            DefaultHashBuilder::default(),
        )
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
        In: Send + 'static,
        Out: Send + 'static,
        Err: Send + 'static,
        F: FnMut(In) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<Out, Err>> + Send + 'static,
    {
        let (output_writer, output_reader) = mpsc::channel(OUTPUT_BUFFER_SIZE);
        keyed_executor_with_limits_and_hasher(
            f,
            StreamInput::new(self),
            output_writer,
            max_in_flight,
            worker_shutdown_timeout,
            hash_builder,
        );
        ReceiverStream::new(output_reader)
    }
}

impl<S, Key, In> KeyedStreamExt<Key, In> for S where S: Stream<Item = (Key, In)> {}

#[cfg(test)]
mod tests {
    use super::KeyedStreamExt;
    use std::hash::{BuildHasher, DefaultHasher};
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    use std::time::Duration;
    use tokio::sync::{Notify, broadcast, mpsc};
    use tokio::time::timeout;
    use tokio_stream::{StreamExt, iter, wrappers::ReceiverStream};

    #[tokio::test]
    async fn uses_the_supplied_hash_builder() {
        // Given a hash builder that records its use
        struct RecordingBuilder(Arc<AtomicBool>);

        impl BuildHasher for RecordingBuilder {
            type Hasher = DefaultHasher;

            fn build_hasher(&self) -> Self::Hasher {
                self.0.store(true, Ordering::Relaxed);
                DefaultHasher::new()
            }
        }

        let used = Arc::new(AtomicBool::new(false));
        let input = iter([("a", 1), ("a", 2)]);

        // When the stream processes two items with the same key
        let results = input
            .keyed_map_with_hasher(
                |value| std::future::ready(Ok::<_, ()>(value)),
                RecordingBuilder(used.clone()),
            )
            .collect::<Vec<_>>()
            .await;

        // Then the executor uses the builder and returns both items in order
        assert!(used.load(Ordering::Relaxed));
        assert_eq!(results, [Ok(1), Ok(2)]);
    }

    #[tokio::test]
    async fn maps_keys_concurrently_and_drains_each_key_in_order() {
        // Given a first task that waits for a task with a different key
        let ready = std::sync::Arc::new(Notify::new());
        let input = iter([("a", 1), ("b", 2), ("a", 3)]).then(|pair| async move { pair });
        let mapped = input.keyed_map(move |value| {
            let ready = ready.clone();
            async move {
                match value {
                    1 => ready.notified().await,
                    2 => ready.notify_one(),
                    _ => {}
                }
                Ok::<_, ()>(value * 2)
            }
        });

        // When the consumer reads the mapped stream to its end
        let results = timeout(Duration::from_secs(2), mapped.collect::<Vec<_>>())
            .await
            .unwrap();

        // Then each key keeps its original order and all results arrive
        let (a, b): (Vec<_>, Vec<_>) = results
            .into_iter()
            .map(Result::unwrap)
            .partition(|value| *value != 4);
        assert_eq!(a, [2, 6]);
        assert_eq!(b, [4]);
    }

    // review this test - seems to be a nonsense
    #[tokio::test]
    async fn drops_the_finished_source_before_the_last_task_completes() {
        // Given a source that owns the only sender for a broadcast channel
        let (sender, _) = broadcast::channel::<()>(1);
        let input = iter([()]).map(move |()| ((), sender.subscribe()));

        // When the last task waits for the source to release the sender
        let mapped = input.keyed_map(|mut receiver| async move {
            Ok::<_, ()>(receiver.recv().await.unwrap_err())
        });
        let results = timeout(Duration::from_secs(1), mapped.collect::<Vec<_>>()).await;

        // Then the task observes the closed channel and the mapped stream ends
        assert_eq!(results.unwrap(), [Ok(broadcast::error::RecvError::Closed)]);
    }

    #[tokio::test]
    async fn dropping_the_mapped_stream_releases_an_idle_source() {
        // Given an open source that has produced one result
        let (sender, input) = mpsc::channel(1);
        let mut mapped =
            ReceiverStream::new(input).keyed_map(|value| std::future::ready(Ok::<_, ()>(value)));
        sender.send(("a", 1)).await.unwrap();
        assert_eq!(mapped.next().await, Some(Ok(1)));

        // When the consumer drops the mapped stream while the source is idle
        drop(mapped);

        // Then the executor releases the source
        timeout(Duration::from_secs(20), sender.closed())
            .await
            .unwrap();
    }
}
