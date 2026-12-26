#![cfg(feature = "nats")]

use async_nats::jetstream::{
    self,
    consumer::{AckPolicy, pull},
    stream::{Config, StorageType},
};
use std::time::Duration;
use testcontainers_modules::{
    nats::{Nats, NatsServerCmd},
    testcontainers::{ImageExt, runners::AsyncRunner},
};
use tokio::{sync::mpsc, time::timeout};
use tokio_keyed_executor::{ExecutorError, JetStreamError, JetStreamSource, KeyedExecutor};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn jetstream_tracks_individual_completions_and_leaves_failures_unacknowledged() -> Result<(), async_nats::Error> {
    const STREAM: &str = "EVENTS";

    let cmd = NatsServerCmd::default().with_jetstream();
    let nats = Nats::default().with_tag("2.14.2-alpine").with_cmd(&cmd).start().await?;
    let host = nats.get_host().await?;
    let port = nats.get_host_port_ipv4(4222).await?;
    let client = async_nats::connect(format!("{host}:{port}")).await?;
    let js = jetstream::new(client);
    let stream = js.create_stream(Config { name: STREAM.into(), storage: StorageType::Memory, ..Default::default() }).await?;

    for ack_policy in [AckPolicy::None, AckPolicy::All] {
        let consumer = stream.create_consumer(pull::Config { ack_policy, ..Default::default() }).await?;
        let result = JetStreamSource::new(&consumer, |_| Ok(((), ()))).await;
        assert!(matches!(result, Err(JetStreamError::AckPolicy(policy)) if policy == ack_policy));
    }

    let consumer = stream.create_consumer(pull::Config { max_ack_pending: 2, ..Default::default() }).await?;
    for event in ["a1", "b2", "b3"] {
        js.publish(STREAM, event.into()).await?.await?;
    }

    let source = JetStreamSource::new(&consumer, |msg| Ok((msg.payload[0], msg.payload[1]))).await?;
    let (started, mut events) = mpsc::unbounded_channel();
    let release = CancellationToken::new();
    let gate = release.clone();
    let mut handle = KeyedExecutor::new(source).num_workers(2).max_in_flight(2).spawn(move |&key, value| {
        let gate = gate.clone();
        started.send((key, value)).unwrap();
        async move {
            if value != b'2' {
                gate.cancelled().await;
            }
            Ok::<_, std::convert::Infallible>(())
        }
    });

    // The third delivery requires an acknowledgement for b2 while a1 is still running.
    let mut seen = Vec::new();
    for _ in 0..3 {
        seen.push(timeout(Duration::from_secs(5), events.recv()).await?.unwrap());
    }
    seen.sort_unstable();
    assert_eq!(seen, [(b'a', b'1'), (b'b', b'2'), (b'b', b'3')]);
    let info = consumer.get_info().await?;
    assert_eq!(info.ack_floor.stream_sequence, 0);
    assert_eq!(info.num_ack_pending, 2);

    handle.cancel();
    release.cancel();
    timeout(Duration::from_secs(5), handle.join()).await?.unwrap().unwrap();
    let info = consumer.get_info().await?;
    assert_eq!(info.ack_floor.stream_sequence, 3);
    assert_eq!(info.num_ack_pending, 0);

    js.publish(STREAM, "fail".into()).await?.await?;
    let source = JetStreamSource::new(&consumer, |msg| Ok(((), msg.payload))).await?;
    let mut handle = KeyedExecutor::new(source).spawn(|_, _| async { Err("task failed") });
    assert!(matches!(timeout(Duration::from_secs(5), handle.join()).await?, Some(Err(ExecutorError::Task("task failed")))));
    assert_eq!(consumer.get_info().await?.num_ack_pending, 1);

    nats.stop().await?;
    Ok(())
}
