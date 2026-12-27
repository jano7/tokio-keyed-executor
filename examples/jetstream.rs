mod jetstream_source;

use async_nats::jetstream::{
    self,
    consumer::{AckPolicy, pull},
    stream::Config,
};
use jetstream_source::JetStreamSource;
use std::{error::Error, future};
use testcontainers_modules::{
    nats::{Nats, NatsServerCmd},
    testcontainers::{ImageExt, runners::AsyncRunner},
};
use tokio::sync::mpsc;
use tokio_keyed_executor::KeyedExecutor;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let cmd = NatsServerCmd::default().with_jetstream();
    let nats = Nats::default().with_tag("2.14.2-alpine").with_cmd(&cmd).start().await?;
    let client = async_nats::connect(nats.get_endpoint(4222).await?.to_string()).await?;
    let js = jetstream::new(client);
    let stream = js.create_stream(Config { name: "METERS".into(), subjects: vec!["meter.*".into()], ..Default::default() }).await?;

    let readings = [("meter.a", "42"), ("meter.b", "10"), ("meter.a", "43")];
    for (subject, reading) in readings {
        js.publish(subject, reading.into()).await?.await?;
    }

    let consumer = stream.create_consumer(pull::Config { ack_policy: AckPolicy::Explicit, ..Default::default() }).await?;
    let source = JetStreamSource::new(&consumer, |message| {
        let reading = std::str::from_utf8(&message.payload)?.parse::<u64>()?;
        Ok((message.subject.to_string(), reading))
    })
    .await?;
    let (done, mut processed) = mpsc::unbounded_channel();
    let mut handle = KeyedExecutor::new(source).spawn(move |meter, reading| {
        println!("{meter} recorded {reading}");
        future::ready(done.send(()))
    });

    // Drain and acknowledge the sample readings before stopping the broker.
    for _ in readings {
        if processed.recv().await.is_none() {
            break;
        }
    }
    handle.cancel();
    handle.join().await.unwrap()?;
    Ok(())
}
