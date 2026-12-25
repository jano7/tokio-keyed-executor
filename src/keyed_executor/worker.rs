use tokio::{
    sync::mpsc,
    task::{JoinError, JoinSet},
};

pub(super) struct WorkerSet<Key, TaskError> {
    workers: JoinSet<Result<(), TaskError>>,
    completed_key_tx: mpsc::UnboundedSender<Key>,
}

impl<Key, TaskError> WorkerSet<Key, TaskError>
where
    Key: Send + 'static,
    TaskError: Send + 'static,
{
    pub(super) fn new() -> (Self, mpsc::UnboundedReceiver<Key>) {
        let (completed_key_tx, completed_key_rx) = mpsc::unbounded_channel();
        (Self { workers: JoinSet::new(), completed_key_tx }, completed_key_rx)
    }

    pub(super) fn spawn<Value, Task, TaskFuture>(&mut self, mut task: Task) -> Worker<Key, Value>
    where
        Value: Send + 'static,
        Task: FnMut(&Key, Value) -> TaskFuture + Send + 'static,
        TaskFuture: Future<Output = Result<(), TaskError>> + Send + 'static,
    {
        let (input_tx, mut input_rx) = mpsc::unbounded_channel::<(Key, Value)>();
        let completed_key_tx = self.completed_key_tx.clone();
        self.workers.spawn(async move {
            while let Some((key, value)) = input_rx.recv().await {
                task(&key, value).await?;
                let _ = completed_key_tx.send(key);
            }
            Ok(())
        });
        Worker { input_tx, pending: 0 }
    }

    pub(super) async fn join_next(&mut self) -> Option<Result<Result<(), TaskError>, JoinError>> {
        self.workers.join_next().await
    }

    pub(super) async fn shutdown(mut self) {
        self.workers.shutdown().await;
    }
}

pub(super) struct Worker<Key, Value> {
    input_tx: mpsc::UnboundedSender<(Key, Value)>,
    pending: usize,
}

impl<Key, Value> Worker<Key, Value> {
    pub(super) fn submit(&mut self, key: Key, value: Value) {
        self.pending += 1;
        let _ = self.input_tx.send((key, value));
    }

    pub(super) fn complete_one(&mut self) -> bool {
        self.pending -= 1;
        self.pending == 0
    }
}
