use std::future::pending;
use tokio::sync::{broadcast, mpsc};

pub trait InputReader<Key, In> {
    /// Append up to `limit` items in input order and return the number appended.
    /// Return zero for a zero limit or at the end of input.
    /// The executor runs one read at a time. A cancelled read must leave the buffer
    /// unchanged and allow the next read to continue without losing or duplicating items.
    fn read(
        &mut self,
        buffer: &mut Vec<(Key, In)>,
        limit: usize,
    ) -> impl Future<Output = usize> + Send;
}

impl<Key: Send, In: Send> InputReader<Key, In> for mpsc::Receiver<(Key, In)> {
    fn read(
        &mut self,
        buffer: &mut Vec<(Key, In)>,
        limit: usize,
    ) -> impl Future<Output = usize> + Send {
        self.recv_many(buffer, limit)
    }
}

impl<Key: Send, In: Send> InputReader<Key, In> for mpsc::UnboundedReceiver<(Key, In)> {
    fn read(
        &mut self,
        buffer: &mut Vec<(Key, In)>,
        limit: usize,
    ) -> impl Future<Output = usize> + Send {
        self.recv_many(buffer, limit)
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

/// # Warning
///
/// Use broadcast output with caution when receivers can disconnect. If the
/// last receiver disconnects, the executor can stop reading input. If a worker
/// sends a result while no receiver is connected, the worker stops. A new
/// receiver can then subscribe before the dispatcher observes the disconnect,
/// leaving the dispatcher waiting indefinitely for that worker.
///
/// To keep the executor running, subscribe the new receiver before dropping
/// the last connected receiver.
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

#[cfg(test)]
mod tests {
    use super::{InputReader, mpsc};

    #[tokio::test]
    async fn channel_readers_append_queued_items_up_to_the_limit() {
        // Given two closed input channels with three items each
        let (bounded_sender, bounded) = mpsc::channel(3);
        let (unbounded_sender, unbounded) = mpsc::unbounded_channel();
        for item in [(1, 10), (2, 20), (1, 30)] {
            bounded_sender.try_send(item).unwrap();
            unbounded_sender.send(item).unwrap();
        }
        drop(bounded_sender);
        drop(unbounded_sender);

        async fn check(mut reader: impl InputReader<u8, u8>) {
            // When the reader appends batches to a buffer that already contains an item
            let mut buffer = vec![(0, 0)];
            let zero_limit = reader.read(&mut buffer, 0).await;
            let first = reader.read(&mut buffer, 2).await;
            let last = reader.read(&mut buffer, 2).await;
            let end = reader.read(&mut buffer, 2).await;

            // Then each read returns its item count and the buffer retains input order
            assert_eq!([zero_limit, first, last, end], [0, 2, 1, 0]);
            assert_eq!(buffer, [(0, 0), (1, 10), (2, 20), (1, 30)]);
        }

        check(bounded).await;
        check(unbounded).await;
    }
}
