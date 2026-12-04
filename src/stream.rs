use crate::{InputReader, keyed_executor_with_limits};
use std::pin::Pin;
use std::{hash::Hash, time::Duration};
use tokio::runtime::Handle;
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
{
    async fn read(&mut self) -> Option<(Key, In)> {
        self.stream.next().await
    }
}

const OUTPUT_BUFFER_SIZE: usize = 16;

pub trait KeyedStreamExt<Key, In>: Stream<Item = (Key, In)> + Sized {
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
        F: Fn(In) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<Out, Err>> + Send + 'static,
    {
        let max_in_flight = Handle::current().metrics().num_workers();
        self.keyed_map_with_limits(f, max_in_flight, None)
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
        F: Fn(In) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<Out, Err>> + Send + 'static,
    {
        let (output_writer, output_reader) = mpsc::channel(OUTPUT_BUFFER_SIZE);
        keyed_executor_with_limits(
            f,
            StreamInput::new(self),
            output_writer,
            max_in_flight,
            worker_shutdown_timeout,
        );
        ReceiverStream::new(output_reader)
    }
}

impl<S, Key, In> KeyedStreamExt<Key, In> for S where S: Stream<Item = (Key, In)> {}

#[cfg(test)]
mod tests {
    use super::KeyedStreamExt;
    use std::time::Duration;
    use tokio::sync::{Notify, broadcast, mpsc};
    use tokio::time::timeout;
    use tokio_stream::{StreamExt, iter, wrappers::ReceiverStream};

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

    #[tokio::test]
    async fn drops_the_finished_source_before_the_last_task_completes() {
        // Given a source that owns the only sender for a broadcast channel
        let (sender, _) = broadcast::channel::<()>(1);
        let input = iter([()]).map(move |()| ((), sender.subscribe()));

        // When the last task waits for the source to release the sender
        let mapped = input.keyed_map(|mut receiver| async move { receiver.recv().await });
        let results = timeout(Duration::from_secs(1), mapped.collect::<Vec<_>>()).await;

        // Then the task observes the closed channel and the mapped stream ends
        assert_eq!(results.unwrap(), [Err(broadcast::error::RecvError::Closed)]);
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
