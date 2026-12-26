//! Batched input and per-key acknowledgements for keyed tasks.

#[cfg(feature = "nats")]
pub mod jetstream;
#[cfg(feature = "kafka")]
pub mod kafka;

#[cfg(feature = "nats")]
pub use jetstream::{JetStreamError, JetStreamSource};
#[cfg(feature = "kafka")]
pub use kafka::{KafkaSource, KafkaSourceBuilder};

use std::convert::Infallible;
use tokio::sync::mpsc;

/// Supplies `(Key, Value)` pairs to the keyed executor.
///
/// For each key, the executor processes values in the order it receives them.
/// Tasks for different keys can finish in any order. Use [`Self::on_processed`]
/// to record successes and [`Self::flush`] to persist pending acknowledgements.
///
/// # Examples
///
/// Both bounded and unbounded Tokio `mpsc` receivers of `(Key, Value)` pairs
/// already implement `Source`. This wrapper shows how a custom source can
/// delegate reads to [`recv_many`](tokio::sync::mpsc::Receiver::recv_many)
/// and use the default acknowledgement methods.
///
/// ```
/// use std::convert::Infallible;
/// use tokio::sync::mpsc;
/// use tokio_keyed_executor::Source;
///
/// struct Events(mpsc::Receiver<(u64, String)>);
///
/// impl Source<u64, String> for Events {
///     type Error = Infallible;
///
///     async fn read_batch(
///         &mut self,
///         buffer: &mut Vec<(u64, String)>,
///         limit: usize,
///     ) -> Result<usize, Self::Error> {
///         Ok(self.0.recv_many(buffer, limit).await)
///     }
/// }
/// ```
pub trait Source<Key, Value>: Sized {
    /// The error returned by [`Self::read_batch`] or [`Self::flush`].
    /// Use [`std::convert::Infallible`] if both operations always succeed.
    type Error: Send + 'static;

    /// Append up to `limit` items to `buffer` in source order, preserving
    /// existing items. Return the number appended.
    ///
    /// `limit` must be at least 1. The executor guarantees this.
    ///
    /// Wait for at least one item, an error, or the end of input.
    /// Return `Ok(0)` only at the end of input.
    ///
    /// # Errors
    ///
    /// Return `Err` on a terminal read failure and leave `buffer` unchanged.
    /// The executor aborts without calling [`Self::flush`].
    ///
    /// # Cancellation safety
    ///
    /// The executor may drop a pending read whenever a worker finishes an item
    /// or shutdown begins. Leave `buffer` unchanged and keep the source ready
    /// for [`Self::on_processed`], another read, or [`Self::flush`].
    /// Any subsequent read must resume without losing or duplicating items.
    fn read_batch(&mut self, buffer: &mut Vec<(Key, Value)>, limit: usize) -> impl Future<Output = Result<usize, Self::Error>> + Send;

    /// Record successful processing of the oldest outstanding item for this key.
    ///
    /// During normal operation and graceful shutdown, the executor reports each
    /// success once. If the executor aborts before flushing, it discards
    /// pending notifications and skips [`Self::flush`]. This also happens on
    /// a task error, worker panic, or source read error.
    ///
    /// For each key, notifications arrive in the order the items were read. For example,
    /// if the keys are `A, B, A`, the notification for `B` can arrive first,
    /// but the first notification for `A` always refers to the first `A`.
    ///
    /// The default implementation does nothing.
    fn on_processed(&mut self, _key: &Key) {}

    /// Persist pending acknowledgements recorded by [`Self::on_processed`].
    ///
    /// At the end of input or after [`crate::ExecutorHandle::cancel`], the
    /// executor calls this method once after all tasks have completed
    /// successfully and [`Self::on_processed`] has reported every success.
    /// An earlier abort or error skips the flush.
    ///
    /// The default implementation drops the source and succeeds.
    ///
    /// # Errors
    ///
    /// Return `Err` if the source cannot persist the pending acknowledgements.
    ///
    /// # Cancellation safety
    ///
    /// This method need not be cancellation-safe. If the executor is aborted
    /// during a flush, it drops the future and the source without retrying.
    fn flush(self) -> impl Future<Output = Result<(), Self::Error>> + Send {
        async { Ok(()) }
    }
}

impl<Key, Value> Source<Key, Value> for mpsc::Receiver<(Key, Value)>
where
    Key: Send,
    Value: Send,
{
    type Error = Infallible;

    async fn read_batch(&mut self, buffer: &mut Vec<(Key, Value)>, limit: usize) -> Result<usize, Self::Error> {
        Ok(self.recv_many(buffer, limit).await)
    }
}

impl<Key, Value> Source<Key, Value> for mpsc::UnboundedReceiver<(Key, Value)>
where
    Key: Send,
    Value: Send,
{
    type Error = Infallible;

    async fn read_batch(&mut self, buffer: &mut Vec<(Key, Value)>, limit: usize) -> Result<usize, Self::Error> {
        Ok(self.recv_many(buffer, limit).await)
    }
}
