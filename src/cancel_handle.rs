use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub(crate) struct CancelHandle {
    cancel: CancellationToken,
    abort: CancellationToken,
}

impl CancelHandle {
    pub fn new() -> Self {
        let abort = CancellationToken::new();
        let cancel = abort.child_token(); // Abort propagates to cancel, but cancel never propagates to abort.
        Self { cancel, abort }
    }

    pub fn cancel(&self) {
        self.cancel.cancel();
    }

    pub fn abort(&self) {
        self.abort.cancel();
    }

    pub async fn cancelled_or_aborted(&self) {
        self.cancel.cancelled().await;
    }

    pub async fn aborted(&self) {
        self.abort.cancelled().await;
    }
}

#[cfg(test)]
mod tests {
    use super::CancelHandle;
    use std::{
        pin::pin,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Context, Poll, Wake, Waker},
    };

    #[derive(Default)]
    struct WakeupCounter(AtomicUsize);

    impl Wake for WakeupCounter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    impl WakeupCounter {
        fn wakeup_count(&self) -> usize {
            self.0.load(Ordering::Relaxed)
        }
    }

    #[track_caller]
    fn assert_poll(future: impl Future<Output = ()>, expected: Poll<()>) -> Arc<WakeupCounter> {
        let counter = Arc::new(WakeupCounter::default());
        let waker = Waker::from(counter.clone());
        assert_eq!(pin!(future).poll(&mut Context::from_waker(&waker)), expected);
        assert_eq!(counter.wakeup_count(), 0, "waiter woke itself during poll");
        counter
    }

    #[test]
    fn cancel_completes_combined_wait() {
        let handle = CancelHandle::new();
        let mut combined = pin!(handle.cancelled_or_aborted());
        let mut aborted = pin!(handle.aborted());
        let combined_wake = assert_poll(combined.as_mut(), Poll::Pending);
        let aborted_wake = assert_poll(aborted.as_mut(), Poll::Pending);

        handle.cancel();
        assert_eq!(combined_wake.wakeup_count(), 1);
        assert_eq!(aborted_wake.wakeup_count(), 0);
        assert_poll(combined, Poll::Ready(()));
        assert_poll(aborted, Poll::Pending);
    }

    #[test]
    fn abort_completes_aborted_wait_after_cancel() {
        let handle = CancelHandle::new();
        let mut combined = pin!(handle.cancelled_or_aborted());
        let mut aborted = pin!(handle.aborted());
        let combined_wake = assert_poll(combined.as_mut(), Poll::Pending);
        let aborted_wake = assert_poll(aborted.as_mut(), Poll::Pending);

        handle.cancel();
        assert_eq!(combined_wake.wakeup_count(), 1);
        assert_eq!(aborted_wake.wakeup_count(), 0);
        assert_poll(combined, Poll::Ready(()));

        handle.abort();
        assert_eq!(combined_wake.wakeup_count(), 1);
        assert_eq!(aborted_wake.wakeup_count(), 1);
        assert_poll(handle.cancelled_or_aborted(), Poll::Ready(()));
        assert_poll(aborted, Poll::Ready(()));
    }

    #[test]
    fn abort_completes_both_waits_without_prior_cancel() {
        let handle = CancelHandle::new();
        let mut combined = pin!(handle.cancelled_or_aborted());
        let mut aborted = pin!(handle.aborted());
        let combined_wake = assert_poll(combined.as_mut(), Poll::Pending);
        let aborted_wake = assert_poll(aborted.as_mut(), Poll::Pending);

        handle.abort();
        assert_eq!(combined_wake.wakeup_count(), 1);
        assert_eq!(aborted_wake.wakeup_count(), 1);
        assert_poll(combined, Poll::Ready(()));
        assert_poll(aborted, Poll::Ready(()));
    }

    #[test]
    fn cancel_on_clone_wakes_only_combined_waits_on_both_handles() {
        let handle = CancelHandle::new();
        let clone = handle.clone();
        let mut combined = pin!(handle.cancelled_or_aborted());
        let mut aborted = pin!(handle.aborted());
        let combined_wake = assert_poll(combined.as_mut(), Poll::Pending);
        let aborted_wake = assert_poll(aborted.as_mut(), Poll::Pending);
        let mut combined_clone = pin!(clone.cancelled_or_aborted());
        let mut aborted_clone = pin!(clone.aborted());
        let combined_wake_clone = assert_poll(combined_clone.as_mut(), Poll::Pending);
        let aborted_wake_clone = assert_poll(aborted_clone.as_mut(), Poll::Pending);

        clone.cancel();
        assert_eq!(combined_wake.wakeup_count(), 1);
        assert_eq!(aborted_wake.wakeup_count(), 0);
        assert_poll(combined, Poll::Ready(()));
        assert_poll(aborted, Poll::Pending);
        assert_eq!(combined_wake_clone.wakeup_count(), 1);
        assert_eq!(aborted_wake_clone.wakeup_count(), 0);
        assert_poll(combined_clone, Poll::Ready(()));
        assert_poll(aborted_clone, Poll::Pending);
    }

    #[test]
    fn abort_on_clone_wakes_all_waits_on_both_handles() {
        let handle = CancelHandle::new();
        let clone = handle.clone();
        let mut combined = pin!(handle.cancelled_or_aborted());
        let mut aborted = pin!(handle.aborted());
        let combined_wake = assert_poll(combined.as_mut(), Poll::Pending);
        let aborted_wake = assert_poll(aborted.as_mut(), Poll::Pending);
        let mut combined_clone = pin!(clone.cancelled_or_aborted());
        let mut aborted_clone = pin!(clone.aborted());
        let combined_wake_clone = assert_poll(combined_clone.as_mut(), Poll::Pending);
        let aborted_wake_clone = assert_poll(aborted_clone.as_mut(), Poll::Pending);

        clone.abort();
        assert_eq!(combined_wake.wakeup_count(), 1);
        assert_eq!(aborted_wake.wakeup_count(), 1);
        assert_poll(combined, Poll::Ready(()));
        assert_poll(aborted, Poll::Ready(()));
        assert_eq!(combined_wake_clone.wakeup_count(), 1);
        assert_eq!(aborted_wake_clone.wakeup_count(), 1);
        assert_poll(combined_clone, Poll::Ready(()));
        assert_poll(aborted_clone, Poll::Ready(()));
    }

    #[test]
    fn existing_and_new_clones_observe_cancel_then_abort() {
        let handle = CancelHandle::new();
        let before_cancel = handle.clone();

        handle.cancel();
        let after_cancel = handle.clone();
        for clone in [&before_cancel, &after_cancel] {
            assert_poll(clone.cancelled_or_aborted(), Poll::Ready(()));
            assert_poll(clone.aborted(), Poll::Pending);
        }

        handle.abort();
        let after_abort = handle.clone();
        for clone in [&before_cancel, &after_cancel, &after_abort] {
            assert_poll(clone.cancelled_or_aborted(), Poll::Ready(()));
            assert_poll(clone.aborted(), Poll::Ready(()));
        }
    }

    #[test]
    fn cancel_is_idempotent() {
        let handle = CancelHandle::new();
        let mut combined = pin!(handle.cancelled_or_aborted());
        let mut aborted = pin!(handle.aborted());
        let combined_wake = assert_poll(combined.as_mut(), Poll::Pending);
        let aborted_wake = assert_poll(aborted.as_mut(), Poll::Pending);

        for _ in 0..3 {
            handle.cancel();
            assert_eq!(combined_wake.wakeup_count(), 1);
            assert_eq!(aborted_wake.wakeup_count(), 0);
            assert_poll(handle.cancelled_or_aborted(), Poll::Ready(()));
            assert_poll(handle.aborted(), Poll::Pending);
        }
        assert_poll(combined, Poll::Ready(()));
        assert_poll(aborted, Poll::Pending);
    }

    #[test]
    fn abort_is_idempotent() {
        let handle = CancelHandle::new();
        let mut combined = pin!(handle.cancelled_or_aborted());
        let mut aborted = pin!(handle.aborted());
        let combined_wake = assert_poll(combined.as_mut(), Poll::Pending);
        let aborted_wake = assert_poll(aborted.as_mut(), Poll::Pending);

        for _ in 0..3 {
            handle.abort();
            assert_eq!(combined_wake.wakeup_count(), 1);
            assert_eq!(aborted_wake.wakeup_count(), 1);
            assert_poll(handle.cancelled_or_aborted(), Poll::Ready(()));
            assert_poll(handle.aborted(), Poll::Ready(()));
        }
        assert_poll(combined, Poll::Ready(()));
        assert_poll(aborted, Poll::Ready(()));
    }

    #[test]
    fn later_waits_observe_cancel_immediately() {
        let handle = CancelHandle::new();

        handle.cancel();
        for _ in 0..3 {
            assert_poll(handle.cancelled_or_aborted(), Poll::Ready(()));
        }
    }

    #[test]
    fn later_waits_observe_abort_immediately() {
        let handle = CancelHandle::new();

        handle.abort();
        for _ in 0..3 {
            assert_poll(handle.cancelled_or_aborted(), Poll::Ready(()));
            assert_poll(handle.aborted(), Poll::Ready(()));
        }
    }

    #[test]
    fn cancel_cannot_undo_abort() {
        let handle = CancelHandle::new();
        let mut combined = pin!(handle.cancelled_or_aborted());
        let mut aborted = pin!(handle.aborted());
        let combined_wake = assert_poll(combined.as_mut(), Poll::Pending);
        let aborted_wake = assert_poll(aborted.as_mut(), Poll::Pending);

        handle.abort();
        assert_eq!(combined_wake.wakeup_count(), 1);
        assert_eq!(aborted_wake.wakeup_count(), 1);

        handle.cancel();
        assert_eq!(combined_wake.wakeup_count(), 1);
        assert_eq!(aborted_wake.wakeup_count(), 1);
        assert_poll(combined, Poll::Ready(()));
        assert_poll(aborted, Poll::Ready(()));
        assert_poll(handle.cancelled_or_aborted(), Poll::Ready(()));
        assert_poll(handle.aborted(), Poll::Ready(()));
    }
}
