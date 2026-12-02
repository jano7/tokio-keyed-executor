use std::hash::Hash;
use std::pin::Pin;

use futures_util::{Stream, StreamExt, stream::poll_fn};
use tokio::sync::mpsc;

use crate::{InputReader, keyed_executor};

struct StreamInput<S, T> {
    stream: Pin<Box<S>>,
    output: mpsc::Sender<T>,
}

impl<S, Key, In, T> InputReader<Key, In> for StreamInput<S, T>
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
        let mut start = Some(move || {
            let input = StreamInput {
                stream: Box::pin(self),
                output: output.clone(),
            };
            keyed_executor(task, input, output);
        });
        poll_fn(move |cx| {
            if let Some(start) = start.take() {
                start();
            }
            results.poll_recv(cx)
        })
    }
}

impl<S, Key, In> KeyedStreamExt<Key, In> for S where S: Stream<Item = (Key, In)> {}
