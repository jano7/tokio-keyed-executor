use crate::{InputReader, keyed_executor_with_max_in_flight};
use futures_util::{Stream, StreamExt, stream::poll_fn};
use std::hash::Hash;
use std::pin::Pin;
use tokio::runtime::Handle;
use tokio::sync::mpsc;

struct StreamInput<S, T> {
    stream: Pin<Box<S>>,
    output: mpsc::Sender<T>,
}

impl<S, T> StreamInput<S, T> {
    fn new(stream: S, output: mpsc::Sender<T>) -> Self {
        Self {
            stream: Box::pin(stream),
            output: output.clone(),
        }
    }
}

impl<S, T, Key, In> InputReader<Key, In> for StreamInput<S, T>
where
    S: Stream<Item = (Key, In)> + Send,
    T: Send,
{
    async fn read(&mut self) -> Option<(Key, In)> {
        tokio::select! {
            biased;
            _ = self.output.closed() => None,
            item = self.stream.next() => item,
        }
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
        F: Fn(Key, In) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<Out, Err>> + Send + 'static,
    {
        let max_in_flight = Handle::current().metrics().num_workers();
        self.keyed_map_with_max_in_flight(f, max_in_flight)
    }

    fn keyed_map_with_max_in_flight<F, Fut, Out, Err>(
        self,
        f: F,
        max_in_flight: usize,
    ) -> impl Stream<Item = Result<Out, Err>> + Unpin + Send
    where
        Self: Send + 'static,
        Key: Clone + Eq + Hash + Send + 'static,
        In: Send + 'static,
        Out: Send + 'static,
        Err: Send + 'static,
        F: Fn(Key, In) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Result<Out, Err>> + Send + 'static,
    {
        let (output_writer, mut output_reader) = mpsc::channel(OUTPUT_BUFFER_SIZE);
        keyed_executor_with_max_in_flight(
            f,
            StreamInput::new(self, output_writer.clone()),
            output_writer,
            max_in_flight,
        );
        poll_fn(move |cx| output_reader.poll_recv(cx))
    }
}

impl<S, Key, In> KeyedStreamExt<Key, In> for S where S: Stream<Item = (Key, In)> {}

#[cfg(test)]
mod tests {
    use super::KeyedStreamExt;
    use std::time::Duration;
    use tokio::sync::{Notify, mpsc};
    use tokio::time::timeout;
    use tokio_stream::{StreamExt, iter, wrappers::ReceiverStream};

    #[tokio::test]
    async fn maps_keys_concurrently_and_drains_each_key_in_order() {
        // Given a first task that waits for a task with a different key
        let ready = std::sync::Arc::new(Notify::new());
        let input = iter([("a", 1), ("b", 2), ("a", 3)]).then(|pair| async move { pair });
        let mapped = input.keyed_map(move |key, value| {
            let ready = ready.clone();
            async move {
                match (key, value) {
                    ("a", 1) => ready.notified().await,
                    ("b", 2) => ready.notify_one(),
                    _ => {}
                }
                Ok::<_, ()>((key, value * 2))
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
            .partition(|p| p.0 == "a");
        assert_eq!(a, [("a", 2), ("a", 6)]);
        assert_eq!(b, [("b", 4)]);
    }

    #[tokio::test]
    async fn dropping_the_mapped_stream_releases_an_idle_source() {
        // Given an open source that has produced one result
        let (sender, input) = mpsc::channel(1);
        let mut mapped =
            ReceiverStream::new(input).keyed_map(|_, value| std::future::ready(Ok::<_, ()>(value)));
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
