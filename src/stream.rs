use crate::{InputReader, keyed_executor};
use futures_util::{Stream, StreamExt, stream::poll_fn};
use std::hash::Hash;
use std::pin::Pin;
use tokio::sync::mpsc;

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

pub trait KeyedStreamExt<Key, In>: Stream<Item = (Key, In)> + Sized {
    fn keyed_map<F, Fut, Out>(
        self,
        task: F,
    ) -> impl Stream<Item = Result<(Key, Out), String>> + Unpin + Send
    where
        Self: Send + 'static,
        Key: Clone + Eq + Hash + Send + 'static,
        In: Send + 'static,
        Out: Send + 'static,
        F: Fn(Key, In) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = Out> + Send + 'static,
    {
        let (output, mut results) = mpsc::channel(16);
        keyed_executor(task, StreamInput::new(self), output);
        poll_fn(move |cx| results.poll_recv(cx))
    }
}

impl<S, Key, In> KeyedStreamExt<Key, In> for S where S: Stream<Item = (Key, In)> {}
