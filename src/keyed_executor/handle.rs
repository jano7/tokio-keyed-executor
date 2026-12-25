use super::ExecutorError;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// A handle to a running executor. Dropping it requests an abort.
pub struct ExecutorHandle<SourceError, TaskError> {
    join_handle: Option<JoinHandle<Result<(), ExecutorError<SourceError, TaskError>>>>,
    cancel_token: CancellationToken,
    abort_token: CancellationToken,
}

impl<SourceError, TaskError> ExecutorHandle<SourceError, TaskError> {
    pub(super) fn new(
        join_handle: JoinHandle<Result<(), ExecutorError<SourceError, TaskError>>>,
        cancel_token: CancellationToken,
        abort_token: CancellationToken,
    ) -> Self {
        Self { join_handle: Some(join_handle), cancel_token, abort_token }
    }

    /// Wait for the executor and its workers to stop.
    ///
    /// The first completed join returns `Some(result)`, whether the executor
    /// succeeded or failed. Later calls return `None` immediately.
    ///
    /// # Cancellation safety
    ///
    /// This method is cancellation-safe.
    pub async fn join(&mut self) -> Option<Result<(), ExecutorError<SourceError, TaskError>>> {
        let result = self.join_handle.as_mut()?.await;
        self.join_handle = None;
        Some(result.unwrap_or_else(|err| Err(ExecutorError::Worker(Box::new(err)))))
    }

    /// Request a graceful shutdown. The executor stops reading new input,
    /// finishes queued and running tasks, then flushes the source.
    pub fn cancel(&self) {
        self.cancel_token.cancel();
    }

    /// Request an abort, discarding pending completion notifications.
    ///
    /// This can interrupt draining after [`Self::cancel`]. The executor skips
    /// the source flush or drops it without retrying if it is already in progress.
    /// Workers have stopped when [`Self::join`] returns.
    pub fn abort(&self) {
        self.abort_token.cancel();
    }
}

impl<SourceError, TaskError> Drop for ExecutorHandle<SourceError, TaskError> {
    fn drop(&mut self) {
        self.abort();
    }
}
