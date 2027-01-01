use std::{
    convert::Infallible,
    future,
    hash::{BuildHasher, Hasher},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{Barrier, Mutex, Notify, Semaphore, mpsc, oneshot},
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

    async fn flush(self) -> Result<(), Infallible> {
        self.flushes.send(self.processed).unwrap();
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

    async fn flush(self) -> Result<(), Infallible> {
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

async fn join<S, T>(mut handle: ExecutorHandle<S, T>) -> Result<(), ExecutorError<S, T>> {
    timeout(Duration::from_secs(1), handle.join()).await.expect("executor stalled").expect("already joined")
}

#[tokio::test]
#[should_panic(expected = "max_in_flight must be at least 2")]
async fn max_in_flight_below_two_panics() {
    let (executor, _flushes) = executor(&[]);
    executor.max_in_flight(1).spawn(|_, _| future::ready(Ok::<_, Infallible>(())));
}

#[tokio::test]
#[should_panic(expected = "num_workers must be at least 2")]
async fn num_workers_below_two_panics() {
    let (executor, _flushes) = executor(&[]);
    executor.num_workers(1).spawn(|_, _| future::ready(Ok::<_, Infallible>(())));
}

#[tokio::test]
#[should_panic(expected = "num_workers must be at most max_in_flight")]
async fn num_workers_exceeding_max_in_flight_panics() {
    let (executor, _flushes) = executor(&[]);
    executor.num_workers(3).spawn(|_, _| future::ready(Ok::<_, Infallible>(())));
}

#[tokio::test]
async fn same_key_runs_sequentially_in_source_order_across_batches() {
    let (executor, _flushes) = executor(&[('a', 1), ('a', 2), ('b', 1), ('a', 3), ('a', 4), ('a', 5)]);
    let completed = Arc::new(Mutex::new(Vec::new()));
    let values = completed.clone();
    let barrier = Arc::new(Barrier::new(2));
    let handle = executor.num_workers(3).max_in_flight(4).spawn(move |&key, value| {
        let values = values.clone();
        let barrier = barrier.clone();
        async move {
            if key == 'b' {
                barrier.wait().await;
            } else {
                let mut values = values.try_lock().expect("tasks for the same key overlapped");
                if value == 1 {
                    barrier.wait().await;
                }
                values.push(value);
            }
            Ok::<_, Infallible>(())
        }
    });

    join(handle).await.unwrap();
    assert_eq!(*completed.lock().await, [1, 2, 3, 4, 5]);
}

struct CollidingHashBuilder(Arc<AtomicBool>);
struct ConstantHasher;

impl BuildHasher for CollidingHashBuilder {
    type Hasher = ConstantHasher;

    fn build_hasher(&self) -> ConstantHasher {
        self.0.store(true, Ordering::Relaxed);
        ConstantHasher
    }
}

impl Hasher for ConstantHasher {
    fn write(&mut self, _: &[u8]) {}

    fn finish(&self) -> u64 {
        0
    }
}

#[tokio::test]
async fn different_keys_run_concurrently_even_when_the_custom_hasher_collides() {
    let (executor, _flushes) = executor(&[('a', 1), ('b', 2)]);
    let used = Arc::new(AtomicBool::new(false));
    let barrier = Arc::new(Barrier::new(2));
    let handle = executor.hasher(CollidingHashBuilder(used.clone())).spawn(move |_, _| {
        let barrier = barrier.clone();
        async move {
            barrier.wait().await;
            Ok::<_, Infallible>(())
        }
    });

    join(handle).await.unwrap();
    assert!(used.load(Ordering::Relaxed));
}

#[tokio::test]
async fn worker_limit_bounds_concurrency_and_idle_workers_accept_new_keys() {
    let (executor, mut flushes) = executor(&[('a', 1), ('b', 2), ('c', 3), ('d', 4), ('e', 5), ('f', 6)]);
    let slots = Arc::new(Semaphore::new(3));
    let gate = Arc::new(Semaphore::new(0));
    let release = gate.clone();
    let (started, mut keys) = mpsc::unbounded_channel();
    let mut handle = executor.num_workers(3).max_in_flight(6).spawn(move |&key, _| {
        let slot = slots.clone().try_acquire_owned().expect("more than three tasks running");
        let gate = gate.clone();
        started.send(key).unwrap();
        async move {
            gate.acquire().await.unwrap().forget();
            drop(slot);
            Ok::<_, Infallible>(())
        }
    });

    timeout(Duration::from_secs(1), async {
        for expected in [['a', 'b', 'c'], ['d', 'e', 'f']] {
            let mut running = [keys.recv().await.unwrap(), keys.recv().await.unwrap(), keys.recv().await.unwrap()];
            running.sort_unstable();
            assert_eq!(running, expected);
            release.add_permits(3);
        }
        handle.join().await.unwrap().unwrap();
    })
    .await
    .unwrap();
    assert_eq!(flushes.recv().await.unwrap().len(), 6);
}

#[tokio::test]
async fn max_in_flight_limits_reads_until_an_item_is_processed() {
    struct CountingSource {
        read: usize,
        processed: usize,
        release: Arc<Notify>,
    }

    impl Source<(), usize> for CountingSource {
        type Error = Infallible;

        async fn read_batch(&mut self, batch: &mut Vec<((), usize)>, limit: usize) -> Result<usize, Infallible> {
            let pending = self.read - self.processed;
            assert!(limit > 0 && pending + limit <= 4);
            let count = limit.min(5 - self.read);
            for _ in 0..count {
                self.read += 1;
                batch.push(((), self.read));
                // Let the first task finish only when the window is full.
                // The fifth read must wait for the first acknowledgement.
                if self.read >= 4 {
                    assert_eq!(self.processed, self.read - 4);
                    self.release.notify_one();
                }
            }
            Ok(count)
        }

        fn on_processed(&mut self, _: &()) {
            self.processed += 1;
        }

        async fn flush(self) -> Result<(), Infallible> {
            assert_eq!(self.processed, 5);
            Ok(())
        }
    }

    let gate = Arc::new(Notify::new());
    let source = CountingSource { read: 0, processed: 0, release: gate.clone() };
    let handle = KeyedExecutor::new(source).num_workers(3).max_in_flight(4).spawn(move |_, value| {
        let gate = gate.clone();
        async move {
            if value <= 2 {
                gate.notified().await;
            }
            Ok::<_, Infallible>(())
        }
    });

    join(handle).await.unwrap();
}

#[tokio::test]
async fn empty_source_flushes_once() {
    let (executor, mut flushes) = executor(&[]);
    let handle: ExecutorHandle<_, Infallible> = executor.spawn(|_, _| async { panic!("unexpected task") });

    join(handle).await.unwrap();
    assert_eq!(flushes.recv().await, Some(vec![]));
    assert_eq!(flushes.recv().await, None);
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
async fn task_error_aborts_other_workers() {
    let (executor, mut flushes) = executor(&[('a', 1), ('b', 2)]);
    let started = Arc::new(Notify::new());
    let stopped = CancellationToken::new();
    let worker_stopped = stopped.clone();
    let handle = executor.spawn(move |&key, _| {
        let started = started.clone();
        let stopped = worker_stopped.clone();
        async move {
            if key == 'a' {
                let _guard = stopped.drop_guard();
                started.notify_one();
                return future::pending().await;
            }
            started.notified().await;
            Err(key)
        }
    });

    assert!(matches!(join(handle).await, Err(ExecutorError::Task('b'))));
    assert!(stopped.is_cancelled());
    assert_eq!(flushes.recv().await, None);
}

struct FailingSource {
    input: mpsc::UnboundedReceiver<Result<(), &'static str>>,
    flushed: CancellationToken,
}

impl Source<(), ()> for FailingSource {
    type Error = &'static str;

    async fn read_batch(&mut self, batch: &mut Vec<((), ())>, _: usize) -> Result<usize, Self::Error> {
        match self.input.recv().await.transpose()? {
            Some(()) => {
                batch.push(((), ()));
                Ok(1)
            }
            None => Ok(0),
        }
    }

    async fn flush(self) -> Result<(), Self::Error> {
        self.flushed.cancel();
        Err("flush")
    }
}

#[tokio::test]
async fn source_read_error_aborts_running_work_without_flushing() {
    let (sender, input) = mpsc::unbounded_channel();
    let flushed = CancellationToken::new();
    let stopped = CancellationToken::new();
    let source = FailingSource { input, flushed: flushed.clone() };
    sender.send(Ok(())).unwrap();
    let worker_stopped = stopped.clone();
    let handle = KeyedExecutor::new(source).spawn(move |_, _| {
        let stopped = worker_stopped.clone();
        let sender = sender.clone();
        async move {
            let _guard = stopped.drop_guard();
            sender.send(Err("read")).unwrap();
            future::pending::<Result<(), Infallible>>().await
        }
    });

    assert!(matches!(join(handle).await, Err(ExecutorError::Source("read"))));
    assert!(stopped.is_cancelled());
    assert!(!flushed.is_cancelled());
}

#[tokio::test]
async fn source_flush_error_is_propagated() {
    let (sender, input) = mpsc::unbounded_channel();
    drop(sender);
    let source = FailingSource { input, flushed: CancellationToken::new() };
    let handle = KeyedExecutor::new(source).spawn(|_, _| future::ready(Ok::<_, Infallible>(())));

    assert!(matches!(join(handle).await, Err(ExecutorError::Source("flush"))));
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
