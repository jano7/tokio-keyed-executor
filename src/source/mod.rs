//! Batched input and per-key acknowledgements for keyed tasks.

/// Supplies `(Key, Value)` pairs to the keyed executor.
///
/// For each key, the executor processes values in the order it receives them.
/// Tasks for different keys can finish in any order. Use [`Self::on_processed`]
/// to record each success and [`Self::flush`] to persist pending acknowledgements.
///
/// # Examples
///
/// A channel source can delegate reads to [`recv_many`](tokio::sync::mpsc::Receiver::recv_many)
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
pub trait Source<Key, Value> {
    /// The error returned by [`Self::read_batch`] or [`Self::flush`].
    /// Use [`std::convert::Infallible`] if both operations always succeed.
    type Error;

    /// Append up to `limit` items to `buffer` in the order they appear in the
    /// source. Preserve existing items and return the number appended.
    ///
    /// If `limit` is zero, return `Ok(0)` immediately without consuming input.
    /// Otherwise, wait for at least one item, an error, or the end of input.
    /// With a positive limit, `Ok(0)` signals the end of input.
    ///
    /// # Errors
    ///
    /// Return `Err` on a terminal read failure and leave `buffer` unchanged.
    ///
    /// # Cancellation safety
    ///
    /// If the future is dropped before it completes, leave `buffer` unchanged.
    /// The next read must resume without losing or duplicating items.
    fn read_batch(&mut self, buffer: &mut Vec<(Key, Value)>, limit: usize) -> impl Future<Output = Result<usize, Self::Error>> + Send;

    /// Record successful processing of the oldest outstanding item for this key.
    ///
    /// Called once per successful task. For each key, report successes in the
    /// order the items were read. For example, if the keys are `A, B, A`, the
    /// notification for `B` can arrive first, but the first notification for
    /// `A` always refers to the first `A`.
    ///
    /// The default implementation does nothing.
    fn on_processed(&mut self, _key: &Key) {}

    /// Persist pending acknowledgements recorded by [`Self::on_processed`].
    ///
    /// Called only once at graceful shutdown of the keyed executor when it waits
    /// for outstanding tasks to finish and before awaiting this method and at last
    /// dropping the source.
    /// 
    /// The default implementation does nothing and succeeds.
    ///
    /// # Errors
    ///
    /// Return `Err` if the source cannot persist the pending acknowledgements.
    /// 
    /// # Cancellation safety
    /// 
    /// The implementation does not have to be cancel-safe.
    fn flush(&mut self) -> impl Future<Output = Result<(), Self::Error>> + Send {
        async { Ok(()) }
    }
}
