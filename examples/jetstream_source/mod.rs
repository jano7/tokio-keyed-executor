//! NATS JetStream input with explicit, per-message acknowledgements.

use async_nats::jetstream::consumer::{AckPolicy, PullConsumer, StreamError, pull::MessagesError};
use futures_util::{
    FutureExt, StreamExt, TryStreamExt,
    future::BoxFuture,
    stream::{BoxStream, FuturesUnordered},
};
use hashbrown::{HashMap, hash_map::EntryRef};
use std::{collections::VecDeque, hash::Hash};
use tokio_keyed_executor::Source;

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
        Ok(Self { messages: messages.boxed(), in_flight: HashMap::new(), pending: FuturesUnordered::new() })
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
        drop(self.messages);
        acknowledge_processed(&mut self.pending).await
    }
}
