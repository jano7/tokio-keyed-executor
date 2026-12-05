use std::future::pending;
use tokio::sync::{broadcast, mpsc};

pub trait InputReader<Key, In> {
    /// The executor runs one read at a time. Tokio can move the task between threads.
    /// A read must be cancellation-safe. If the executor drops the future before
    /// it returns an item, the next read must be able to continue without losing
    /// or duplicating an item.
    fn read(&mut self) -> impl Future<Output = Option<(Key, In)>> + Send;
}

impl<Key: Send, In: Send> InputReader<Key, In> for mpsc::Receiver<(Key, In)> {
    fn read(&mut self) -> impl Future<Output = Option<(Key, In)>> + Send {
        self.recv()
    }
}

impl<Key: Send, In: Send> InputReader<Key, In> for mpsc::UnboundedReceiver<(Key, In)> {
    fn read(&mut self) -> impl Future<Output = Option<(Key, In)>> + Send {
        self.recv()
    }
}

pub trait OutputWriter<Out, Err>: Clone {
    fn write(&mut self, out: Result<Out, Err>) -> impl Future<Output = bool> + Send;

    fn closed(&self) -> impl Future<Output = ()> + Send;
}

impl<Out: Send, Err: Send> OutputWriter<Out, Err> for mpsc::Sender<Result<Out, Err>> {
    async fn write(&mut self, out: Result<Out, Err>) -> bool {
        self.send(out).await.is_ok()
    }

    fn closed(&self) -> impl Future<Output = ()> + Send {
        mpsc::Sender::closed(self)
    }
}

impl<Out: Send, Err: Send> OutputWriter<Out, Err> for mpsc::UnboundedSender<Result<Out, Err>> {
    async fn write(&mut self, out: Result<Out, Err>) -> bool {
        self.send(out).is_ok()
    }

    fn closed(&self) -> impl Future<Output = ()> + Send {
        mpsc::UnboundedSender::closed(self)
    }
}

impl<Out: Send, Err: Send> OutputWriter<Out, Err> for broadcast::Sender<Result<Out, Err>> {
    async fn write(&mut self, out: Result<Out, Err>) -> bool {
        self.send(out).is_ok()
    }

    fn closed(&self) -> impl Future<Output = ()> + Send {
        broadcast::Sender::closed(self)
    }
}

#[derive(Clone)]
pub struct Drain;

impl<Out: Send, Err: Send> OutputWriter<Out, Err> for Drain {
    async fn write(&mut self, _: Result<Out, Err>) -> bool {
        true
    }

    fn closed(&self) -> impl Future<Output = ()> + Send {
        pending()
    }
}
