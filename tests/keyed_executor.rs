use std::{convert::Infallible, future, sync::Arc, time::Duration};
use tokio::{
    sync::{Notify, mpsc, oneshot},
    time::timeout,
};
use tokio_keyed_executor::{ExecutorError, ExecutorHandle, KeyedExecutor, Source};
use tokio_util::sync::CancellationToken;

struct RecordingSource {
    input: mpsc::UnboundedReceiver<(char, u8)>,
    ended: bool,
    processed: Vec<char>,
    flushes: mpsc::UnboundedSender<Vec<char>>,
}

impl Source<char, u8> for RecordingSource {
    type Error = Infallible;

    fn read_batch(&mut self, buffer: &mut Vec<(char, u8)>, limit: usize) -> impl Future<Output = Result<usize, Infallible>> + Send {
        assert!(!self.ended, "read_batch called after end of input");
        assert!(limit > 0, "read_batch called with a zero limit");
        async move {
            let count = self.input.recv_many(buffer, limit).await;
            self.ended = count == 0;
            Ok(count)
        }
    }

    fn on_processed(&mut self, key: &char) {
        self.processed.push(*key);
    }

    async fn flush(&mut self) -> Result<(), Infallible> {
        self.flushes.send(std::mem::take(&mut self.processed)).unwrap();
        Ok(())
    }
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

struct BlockingFlush {
    started: mpsc::UnboundedSender<()>,
}

impl Source<(), ()> for BlockingFlush {
    type Error = Infallible;

    async fn read_batch(&mut self, _: &mut Vec<((), ())>, _: usize) -> Result<usize, Infallible> {
        Ok(0)
    }

    async fn flush(&mut self) -> Result<(), Infallible> {
        self.started.send(()).unwrap();
        future::pending().await
    }
}

fn executor(items: &[(char, u8)]) -> (KeyedExecutor<RecordingSource>, mpsc::UnboundedReceiver<Vec<char>>) {
    let (sender, input) = mpsc::unbounded_channel();
    for &item in items {
        sender.send(item).unwrap();
    }
    let (flushes, receiver) = mpsc::unbounded_channel();
    let source = RecordingSource { input, ended: false, processed: Vec::new(), flushes };
    (KeyedExecutor::new(source).num_workers(2).max_in_flight(2), receiver)
}

#[tokio::test]
async fn end_of_input_flushes_all_completions_once() {
    let (executor, mut flushes) = executor(&[('a', 1), ('b', 1), ('a', 2), ('c', 1)]);
    let mut handle = executor.spawn(|_, _| future::ready(Ok::<_, Infallible>(())));

    handle.join().await.unwrap().unwrap();
    let mut processed = flushes.recv().await.unwrap();
    processed.sort_unstable();
    assert_eq!(processed, ['a', 'a', 'b', 'c']);
    assert_eq!(flushes.recv().await, None);
}

#[tokio::test]
async fn cancel_finishes_queued_work_without_reading_more() {
    let (executor, mut flushes) = executor(&[('a', 1), ('a', 2), ('b', 3)]);
    let (started, mut values) = mpsc::unbounded_channel();
    let gate = Arc::new(Notify::new());
    let worker_gate = gate.clone();
    let mut handle = executor.spawn(move |_, value| {
        started.send(value).unwrap();
        let gate = worker_gate.clone();
        async move {
            if value == 1 {
                gate.notified().await;
            }
            Ok::<_, Infallible>(())
        }
    });

    assert_eq!(values.recv().await, Some(1));
    handle.cancel();
    gate.notify_one();
    handle.join().await.unwrap().unwrap();
    assert_eq!(values.recv().await, Some(2));
    assert_eq!(values.recv().await, None);
    assert_eq!(flushes.recv().await, Some(vec!['a', 'a']));
    assert_eq!(flushes.recv().await, None);
}

#[tokio::test]
async fn abort_stops_reading_without_cancel() {
    let (_sender, input) = mpsc::channel::<((), ())>(1);
    let mut handle = KeyedExecutor::new(input).spawn(|_, _| future::ready(Ok::<_, Infallible>(())));

    handle.abort();
    assert!(matches!(timeout(Duration::from_secs(1), handle.join()).await, Ok(Some(Ok(())))));
}

#[tokio::test]
async fn abort_stops_workers_without_flushing() {
    let (executor, mut flushes) = executor(&[('a', 1)]);
    let (started, mut values) = mpsc::unbounded_channel();
    let mut handle = executor.spawn(move |_, value| {
        started.send(value).unwrap();
        future::pending::<Result<(), Infallible>>()
    });

    assert_eq!(values.recv().await, Some(1));
    handle.abort();
    handle.join().await.unwrap().unwrap();
    assert!(values.is_closed());
    assert_eq!(flushes.recv().await, None);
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

    handle.abort();
    assert!(matches!(timeout(Duration::from_secs(1), handle.join()).await, Ok(Some(Ok(())))));
}

#[tokio::test]
async fn abort_interrupts_flush_after_cancel() {
    let (started, mut flushes) = mpsc::unbounded_channel();
    let mut handle = KeyedExecutor::new(BlockingFlush { started }).spawn(|_, _| future::ready(Ok::<_, Infallible>(())));

    handle.cancel();
    assert_eq!(timeout(Duration::from_secs(1), flushes.recv()).await.unwrap(), Some(()));
    handle.abort();

    assert!(matches!(timeout(Duration::from_secs(1), handle.join()).await, Ok(Some(Ok(())))));
    assert!(flushes.is_closed());
    assert_eq!(flushes.recv().await, None);
}

#[tokio::test]
async fn dropping_handle_interrupts_flush_at_end_of_input() {
    let (started, mut flushes) = mpsc::unbounded_channel();
    let handle = KeyedExecutor::new(BlockingFlush { started }).spawn(|_, _| future::ready(Ok::<_, Infallible>(())));

    assert_eq!(timeout(Duration::from_secs(1), flushes.recv()).await.unwrap(), Some(()));
    drop(handle);
    assert_eq!(timeout(Duration::from_secs(1), flushes.recv()).await.unwrap(), None);
}

#[tokio::test]
async fn task_error_while_draining_skips_flush() {
    let (executor, mut flushes) = executor(&[('a', 1)]);
    let mut handle = executor.spawn(|_, value| future::ready(Err(value)));

    assert!(matches!(handle.join().await, Some(Err(ExecutorError::Task(1)))));
    assert_eq!(flushes.recv().await, None);
}

#[tokio::test]
async fn worker_panic_reports_worker_error_and_skips_flush() {
    let (executor, mut flushes) = executor(&[('a', 1)]);
    let mut handle: ExecutorHandle<_, Infallible> = executor.spawn(|_, _| async { panic!("worker panic") });

    assert!(matches!(handle.join().await, Some(Err(ExecutorError::Worker(_)))));
    assert_eq!(flushes.recv().await, None);
}
