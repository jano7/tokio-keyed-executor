//! NATS JetStream input with explicit, per-message acknowledgements.

use crate::Source;
use async_nats::jetstream::consumer::{AckPolicy, PullConsumer, StreamError, pull::MessagesError};
use futures_util::{
    FutureExt, StreamExt, TryStreamExt,
    future::BoxFuture,
    stream::{BoxStream, FuturesUnordered},
};
use hashbrown::{HashMap, hash_map::EntryRef};
use std::{collections::VecDeque, hash::Hash};

/// A failure opening, reading, decoding or acknowledging JetStream messages.
#[derive(Debug, thiserror::Error)]
pub enum JetStreamError {
    #[error("JetStreamSource requires AckPolicy::Explicit, got {0:?}")]
    AckPolicy(AckPolicy),
    #[error("failed to open the JetStream message stream: {0}")]
    Stream(#[from] StreamError),
    #[error("failed to read a JetStream message: {0}")]
    Read(#[from] MessagesError),
    #[error("failed to decode a JetStream message: {0}")]
    Decode(#[source] async_nats::Error),
    #[error("failed to acknowledge a JetStream message: {0}")]
    Ack(#[source] async_nats::Error),
}

type Ack = BoxFuture<'static, Result<(), async_nats::Error>>;
type Delivery<Key, Value> = Result<(Key, Value, Ack), JetStreamError>;

/// A pull consumer that acknowledges each successfully processed message individually.
///
/// The source waits for JetStream to confirm completed work before reading more
/// messages and on graceful shutdown. Unacknowledged messages can be redelivered.
///
/// # Examples
///
/// Process numeric readings in order for each NATS subject. The Ctrl+C
/// handler requires Tokio's `signal` feature.
///
/// ```no_run
/// use async_nats::jetstream::{self, consumer::PullConsumer};
/// use std::convert::Infallible;
/// use tokio_keyed_executor::{JetStreamSource, KeyedExecutor};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), async_nats::Error> {
/// let client = async_nats::connect("127.0.0.1:4222").await?;
/// let stream = jetstream::new(client).get_stream("METERS").await?;
/// let consumer: PullConsumer = stream.get_consumer("readings").await?;
/// let source = JetStreamSource::new(&consumer, |message| {
///     let reading = std::str::from_utf8(&message.payload)?.parse::<u64>()?;
///     Ok((message.subject.to_string(), reading))
/// }).await?;
///
/// let mut handle = KeyedExecutor::new(source).spawn(|meter, reading| {
///     println!("{meter} recorded {reading}");
///     async { Ok::<_, Infallible>(()) }
/// });
/// let result = tokio::select! {
///     result = handle.join() => result,
///     _ = tokio::signal::ctrl_c() => {
///         handle.cancel();
///         handle.join().await
///     }
/// };
/// if let Some(Err(err)) = result {
///     eprintln!("{err}");
/// }
/// # Ok(())
/// # }
/// ```
pub struct JetStreamSource<Key, Value> {
    messages: BoxStream<'static, Delivery<Key, Value>>,
    in_flight: HashMap<Key, VecDeque<Ack>>,
    pending: FuturesUnordered<Ack>,
}

impl<Key, Value> JetStreamSource<Key, Value> {
    /// Open a continuous message stream on an existing pull consumer.
    ///
    /// `decode` receives the owned NATS message with the acknowledgement reply
    /// subject removed. It can use the subject, headers or payload to produce
    /// the executor's key and value. A decoding error stops the executor.
    ///
    /// # Errors
    ///
    /// Returns an error if the consumer does not use [`AckPolicy::Explicit`]
    /// or the message stream cannot be opened. Cumulative acknowledgements
    /// could acknowledge unfinished tasks for other keys.
    pub async fn new(
        consumer: &PullConsumer,
        mut decode: impl FnMut(async_nats::Message) -> Result<(Key, Value), async_nats::Error> + Send + 'static,
    ) -> Result<Self, JetStreamError> {
        let policy = consumer.cached_info().config.ack_policy;
        if policy != AckPolicy::Explicit {
            return Err(JetStreamError::AckPolicy(policy));
        }
        let messages = consumer.messages().await?.map(move |message| {
            let (message, acker) = message?.split();
            let (key, value) = decode(message).map_err(JetStreamError::Decode)?;
            let ack = async move { acker.double_ack().await }.boxed();
            Ok((key, value, ack))
        });
        Ok(Self::from_deliveries(messages.boxed()))
    }

    fn from_deliveries(messages: BoxStream<'static, Delivery<Key, Value>>) -> Self {
        Self { messages, in_flight: HashMap::new(), pending: FuturesUnordered::new() }
    }
}

async fn acknowledge_processed(pending: &mut FuturesUnordered<Ack>) -> Result<(), JetStreamError> {
    // Keep the futures on the source so a cancelled read can resume them.
    while let Some(result) = pending.next().await {
        result.map_err(JetStreamError::Ack)?;
    }
    Ok(())
}

impl<Key, Value> Source<Key, Value> for JetStreamSource<Key, Value>
where
    Key: Clone + Eq + Hash + Send,
    Value: Send,
{
    type Error = JetStreamError;

    async fn read_batch(&mut self, buffer: &mut Vec<(Key, Value)>, limit: usize) -> Result<usize, Self::Error> {
        acknowledge_processed(&mut self.pending).await?;
        // Wait for the first message only. A failed batch leaves the buffer unchanged.
        let Some(batch) = self.messages.by_ref().try_ready_chunks(limit).try_next().await.map_err(|err| err.1)? else {
            return Ok(0);
        };
        let count = batch.len();
        for (key, value, ack) in batch {
            self.in_flight.entry_ref(&key).or_default().push_back(ack);
            buffer.push((key, value));
        }
        Ok(count)
    }

    fn on_processed(&mut self, key: &Key) {
        let EntryRef::Occupied(mut entry) = self.in_flight.entry_ref(key) else {
            unreachable!("no outstanding JetStream message for the completed key");
        };
        self.pending.push(entry.get_mut().pop_front().unwrap());
        if entry.get().is_empty() {
            entry.remove();
        }
    }

    async fn flush(mut self) -> Result<(), Self::Error> {
        // Stop pulling before the final acknowledgements free consumer capacity.
        drop(self.messages);
        acknowledge_processed(&mut self.pending).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::stream;
    use tokio::sync::{mpsc, oneshot};

    fn delivery(key: char, value: u8, acks: &mpsc::UnboundedSender<u8>) -> Delivery<char, u8> {
        let acks = acks.clone();
        let ack = async move {
            acks.send(value).unwrap();
            Ok(())
        };
        Ok((key, value, ack.boxed()))
    }

    #[tokio::test]
    async fn acknowledges_only_completed_messages_in_order_per_key() {
        let (acks, mut received) = mpsc::unbounded_channel();
        let messages = stream::iter([delivery('a', 1, &acks), delivery('b', 2, &acks), delivery('a', 3, &acks)]);
        let mut source = JetStreamSource::from_deliveries(messages.boxed());
        let mut buffer = vec![('x', 0)];

        assert_eq!(source.read_batch(&mut buffer, 2).await.unwrap(), 2);
        assert_eq!(buffer, [('x', 0), ('a', 1), ('b', 2)]);
        assert!(received.is_empty());

        source.on_processed(&'b');
        assert_eq!(source.read_batch(&mut buffer, 2).await.unwrap(), 1);
        assert_eq!(buffer.last(), Some(&('a', 3)));
        assert_eq!(received.try_recv().unwrap(), 2);
        assert!(received.is_empty());

        source.on_processed(&'a');
        assert_eq!(source.read_batch(&mut buffer, 1).await.unwrap(), 0);
        assert_eq!(received.try_recv().unwrap(), 1);
        assert!(received.is_empty());

        source.on_processed(&'a');
        assert!(source.in_flight.is_empty());
        source.flush().await.unwrap();
        assert_eq!(received.try_recv().unwrap(), 3);
        assert!(received.is_empty());
    }

    #[tokio::test]
    async fn cancelled_read_resumes_without_waiting_for_a_full_batch() {
        let (sender, receiver) = oneshot::channel();
        let (acks, mut received) = mpsc::unbounded_channel();
        let messages = stream::once(async move { receiver.await.unwrap() }).chain(stream::pending());
        let mut source = JetStreamSource::from_deliveries(messages.boxed());
        let mut buffer = vec![('x', 0)];
        assert!(source.read_batch(&mut buffer, 2).now_or_never().is_none());
        assert_eq!(buffer, [('x', 0)]);

        sender.send(delivery('a', 1, &acks)).unwrap_or_else(|_| panic!("read lost the receiver"));
        assert_eq!(source.read_batch(&mut buffer, 2).now_or_never().unwrap().unwrap(), 1);
        assert_eq!(buffer, [('x', 0), ('a', 1)]);
        drop(source);
        assert!(received.try_recv().is_err());
    }

    #[tokio::test]
    async fn flush_resumes_an_acknowledgement_interrupted_by_a_cancelled_read() {
        let (started, mut start) = oneshot::channel();
        let (finish, finished) = oneshot::channel();
        let ack = async move {
            started.send(()).unwrap();
            finished.await.unwrap()
        };
        let mut source = JetStreamSource::from_deliveries(stream::iter([Ok(('a', 1, ack.boxed()))]).boxed());
        let mut buffer = Vec::new();
        source.read_batch(&mut buffer, 1).await.unwrap();
        source.on_processed(&'a');
        assert!(source.read_batch(&mut buffer, 1).now_or_never().is_none());
        start.try_recv().unwrap();
        assert_eq!(buffer, [('a', 1)]);

        finish.send(Err("ack failed".into())).unwrap();
        assert!(matches!(source.flush().await, Err(JetStreamError::Ack(_))));
    }

    #[tokio::test]
    async fn a_failed_batch_does_not_append_or_acknowledge_partial_results() {
        let (acks, received) = mpsc::unbounded_channel();
        let messages = stream::iter([delivery('a', 1, &acks), Err(JetStreamError::Decode("invalid payload".into()))]);
        let mut source = JetStreamSource::from_deliveries(messages.boxed());
        let mut buffer = vec![('x', 0)];
        assert!(matches!(source.read_batch(&mut buffer, 2).await, Err(JetStreamError::Decode(_))));
        assert_eq!(buffer, [('x', 0)]);
        assert!(source.in_flight.is_empty());
        assert!(received.is_empty());
    }

    #[tokio::test]
    async fn an_acknowledgement_error_stops_the_next_read() {
        let ack = async { Err("ack failed".into()) };
        let mut source = JetStreamSource::from_deliveries(stream::iter([Ok(('a', 1, ack.boxed()))]).boxed());
        let mut buffer = Vec::new();
        source.read_batch(&mut buffer, 1).await.unwrap();
        source.on_processed(&'a');
        assert!(matches!(source.read_batch(&mut buffer, 1).await, Err(JetStreamError::Ack(_))));
        assert_eq!(buffer, [('a', 1)]);
    }
}
