# tokio-keyed-executor

This small library provides an optimized solution to a problem where tasks for a particular key need to be processed sequentially as they arrive, but, on the other hand, tasks for unrelated keys can be processed in parallel. Moreover, this library works well in a situation where all the possible keys and their number are not known upfront.

The inspiration comes from my earlier Java implementation of a [Key Sequential Executor](https://github.com/jano7/executor). This implementation is specific to [tokio](https://tokio.rs) runtime.

**This library is a work in progress.**

## Process channel input

Call `KeyedExecutor::new(input).spawn(task)` on a Tokio runtime. Each worker calls its own clone of the task with a reference to the key and the owned value. Keep the returned handle alive while the executor runs.

```rust
use tokio::sync::mpsc;
use tokio_keyed_executor::{ExecutorError, KeyedExecutor};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let (sender, input) = mpsc::channel(2);
    let mut handle = KeyedExecutor::new(input).spawn(|&meter, text: &'static str| async move {
        let reading = text.parse::<u32>()?;
        println!("{meter} recorded {reading}");
        Ok::<_, std::num::ParseIntError>(())
    });

    sender.send(("meter", "42")).await.unwrap();
    sender.send(("meter", "invalid")).await.unwrap();
    drop(sender);

    assert!(matches!(handle.join().await, Some(Err(ExecutorError::Task(_)))));
}
```

Both bounded and unbounded Tokio `mpsc` receivers implement `Source`. You can implement `Source` for other inputs.

## Process Kafka records

Enable the `kafka` feature. Create a `confluent_kafka::consumer::ConsumerConfig` with a nonempty `group.id` and `enable.auto.commit=false`. Omitting `enable.auto.commit` enables automatic commits by default for a consumer group, so the constructor rejects it.

On a Tokio runtime, `KafkaSource::builder(config, key_deserializer, value_deserializer)?` validates the settings and returns a builder. Calling `builder.subscribe_with_topics(topics).await?` consumes the builder and returns a `KafkaSource` once the consumer subscribes to at least one topic. Pass that source to `KeyedExecutor::new(source)` as shown in the [simple_oms example](https://github.com/jano7/tokio-keyed-executor/blob/main/examples/simple_oms.rs). A null record key or value stops processing with a source error.

Each Kafka poll can supply several executor batches. Tasks for different keys can run concurrently within a poll. Once all records from a nonempty poll finish successfully, `KafkaSource` calls `commit_async()` before polling again. One slow task can delay the next poll across all partitions. Choose `max.poll.records` so the executor can process a full poll within `max.poll.interval.ms`.

Call `handle.cancel()` and await `handle.join()` to drain tasks and close the consumer. The source calls `commit_sync()` before closing if it delivered the entire poll. If records are still buffered, it skips the final commit so Kafka can redeliver them. This can also replay completed work since the last successful commit.

## Process NATS JetStream messages

Enable the `nats` feature and use an `async-nats` 0.52 [pull consumer](https://docs.nats.io/learn/jetstream/pull-consumers) with `AckPolicy::Explicit`. Pass the consumer and a decoder to `JetStreamSource::new`. For example, `JetStreamSource::new(&consumer, |msg| Ok((msg.subject.to_string(), msg.payload))).await?` groups messages by subject and passes the payload bytes to each task. The decoder can also read headers or deserialize the payload to choose a key.

Pass the source to `KeyedExecutor::new(source)`. The source acknowledges each message after its task succeeds, so other keys can advance while a slow task runs. It waits for JetStream to confirm acknowledgements before reading the next batch and on graceful shutdown. Read, decode and acknowledgement failures stop the executor with `ExecutorError::Source`.

The client can prefetch messages beyond `max_in_flight`. Use the consumer's `max_ack_pending` to bound outstanding deliveries and allow enough `ack_wait` for queuing and processing. JetStream can redeliver unacknowledged messages, including completed work after an abort or failure.

To run the optional integration test, set `NATS_URL` to a JetStream-enabled test server and run `cargo test --features nats --test jetstream -- --ignored`.

## Map a stream

With the `stream` feature enabled, import `tokio_keyed_executor::KeyedStreamExt` and call `stream.keyed_map(task)` on a stream of `(key, value)` pairs. The task receives `(&key, value)` and returns a future that resolves to `Result<Out, Err>`. The mapped stream yields `Result<Out, ExecutorError<Infallible, Err>>` in order for each key. Results for different keys can interleave.

A task error or worker panic stops processing for all keys. The mapped stream drains buffered successes, yields one `ExecutorError::Task` or `ExecutorError::Worker`, and ends.

## Key hashing

Both APIs use hashbrown's default hasher. To use the standard library's randomized hashing, pass `std::hash::RandomState::new()` to the executor's `.hasher(...)` method or call `stream.keyed_map_with_hasher(task, std::hash::RandomState::new())`.

## Capacity and shutdown

Use `KeyedExecutor::new(input).max_in_flight(8).num_workers(4)` or `stream.keyed_map_with_limits(task, 8, 4)` to allow up to eight unfinished items and four workers. For a custom hasher, pass it last to `keyed_map_with_limits_and_hasher`.

- `max_in_flight` counts queued and running items across all keys, including tasks waiting to send a result to the mapped stream's bounded output buffer.
- `num_workers` limits how many keys can run concurrently. Both settings default to the Tokio runtime's worker count, with a minimum of two. The worker count must be at most `max_in_flight`.

To drain work, end the input and await `handle.join()` or read the mapped stream to the end. For channel input, drop all senders. Calling `handle.cancel()` stops new reads, lets queued and running tasks finish, then flushes the source.

Calling `handle.abort()`, dropping the handle, or dropping the mapped stream requests an abort. An abort can interrupt both draining and flushing, even after `handle.cancel()`. The executor skips the flush if it hasn't started and drops an in-progress flush without retrying. Some acknowledgements may already have been persisted.

## Run the `simple_oms` example

`simple_oms` publishes order events to Kafka and uses the keyed executor to process each order's events in sequence. The example uses Testcontainers to start a Kafka broker, so it requires a running Docker-compatible daemon accessible to your user. This requirement applies only to running the example.

From the repository root, run:

```sh
cargo run --features kafka --example simple_oms
```

Press Ctrl+C to drain the executor and close the Kafka consumer.

If startup fails with `SocketNotFoundError("/var/run/docker.sock")`, check that the daemon is running. If it uses a different socket, set `DOCKER_HOST` to that socket's `unix://` URI before running the example.

## License

[MIT License][license-file]

[license-file]: ./LICENSE
