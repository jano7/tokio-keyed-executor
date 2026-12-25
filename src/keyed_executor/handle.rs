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
    /// This can interrupt draining after [`Self::cancel`]. A flush already in
    /// progress runs to completion. Workers have stopped when [`Self::join`] returns.
    pub fn abort(&self) {
        self.abort_token.cancel();
    }
}

impl<SourceError, TaskError> Drop for ExecutorHandle<SourceError, TaskError> {
    fn drop(&mut self) {
        self.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::CancellationToken;
    use crate::{KeyedExecutor, Source};
    use std::{convert::Infallible, future, time::Duration};
    use tokio::{
        sync::{mpsc, oneshot},
        time::timeout,
    };

    #[tokio::test]
    async fn abort_stops_reading_without_cancel() {
        let (_sender, input) = mpsc::channel::<((), ())>(1);
        let mut handle = KeyedExecutor::new(input).spawn(|_, _| future::ready(Ok::<_, Infallible>(())));

        handle.abort();
        assert!(!handle.cancel_token.is_cancelled());
        assert!(matches!(timeout(Duration::from_secs(1), handle.join()).await, Ok(Some(Ok(())))));
    }

    struct BlockingSource {
        item: Option<oneshot::Sender<()>>,
        read_cancelled: CancellationToken,
    }

    impl Source<(), oneshot::Sender<()>> for BlockingSource {
        type Error = Infallible;

        async fn read_batch(&mut self, batch: &mut Vec<((), oneshot::Sender<()>)>, _: usize) -> Result<usize, Infallible> {
            if let Some(item) = self.item.take() {
                batch.push(((), item));
                return Ok(1);
            }
            // Signal when the executor drops the pending read to start draining.
            let _guard = self.read_cancelled.clone().drop_guard();
            future::pending().await
        }
    }

    #[tokio::test]
    async fn abort_interrupts_a_graceful_drain() {
        let (started, running) = oneshot::channel();
        let read_cancelled = CancellationToken::new();
        let source = BlockingSource { item: Some(started), read_cancelled: read_cancelled.clone() };
        let mut handle = KeyedExecutor::new(source).spawn(|_, started| {
            started.send(()).unwrap();
            future::pending::<Result<(), Infallible>>()
        });

        running.await.unwrap();
        handle.cancel();
        timeout(Duration::from_secs(1), read_cancelled.cancelled()).await.unwrap();
        assert!(!handle.abort_token.is_cancelled());

        handle.abort();
        assert!(matches!(timeout(Duration::from_secs(1), handle.join()).await, Ok(Some(Ok(())))));
    }
}
