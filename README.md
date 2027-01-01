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

## Map a stream

With the `stream` feature enabled, import `tokio_keyed_executor::KeyedStreamExt` and call `stream.keyed_map(task)` on a stream of `(key, value)` pairs. The task receives `(&key, value)` and returns a future that resolves to `Result<Out, Err>`. The mapped stream yields `Result<Out, ExecutorError<Infallible, Err>>` in order for each key. Results for different keys can interleave.

A task error or worker panic stops processing for all keys. The mapped stream drains buffered successes, yields one `ExecutorError::Task` or `ExecutorError::Worker`, and ends.

## Key hashing

Both APIs use hashbrown's default hasher. To use the standard library's randomized hashing, pass `std::hash::RandomState::new()` to the executor's `.hasher(...)` method or call `stream.keyed_map_with_hasher(task, std::hash::RandomState::new())`.

## Capacity and shutdown

Use `KeyedExecutor::new(input).max_in_flight(8).num_workers(4)` or `stream.keyed_map_with_limits(task, 8, 4)` to allow up to eight unfinished items and four workers. For a custom hasher, pass it last to `keyed_map_with_limits_and_hasher`.

- `num_workers` limits how many keys can run concurrently. It defaults to the Tokio runtime's worker count, with a minimum of two, and must be at most `max_in_flight`.
- `max_in_flight` counts queued and running items across all keys, including tasks waiting to send a result to the mapped stream's bounded output buffer. It defaults to eight times the initial worker count. Calling `.num_workers(...)` later leaves this limit unchanged.

To drain work, end the input and await `handle.join()` or read the mapped stream to the end. For channel input, drop all senders. Calling `handle.cancel()` stops new reads, lets queued and running tasks finish, then flushes the source.

Calling `handle.abort()`, dropping the handle, or dropping the mapped stream requests an abort. An abort can interrupt both draining and flushing, even after `handle.cancel()`. The executor skips the flush if it hasn't started and drops an in-progress flush without retrying. Some acknowledgements may already have been persisted.

## Benchmark processing throughput

Run `cargo bench --bench processing` to compare a sequential receive loop on a single Tokio thread with a `KeyedExecutor` using four workers on four runtime threads and up to 64 items in flight.

The benchmark measures minimal work, CPU work and a simulated asynchronous wait of 1 ms per item. Each workload runs with a single key (`1`), 64 keys in round-robin order (`64`) and bursts of repeated keys (`zipf_bursts`).

For each burst, the benchmark selects one of 64 keys from a Zipf distribution with exponent 1.1. Each burst lasts at least one event and has a 25% chance of ending after each event, giving a geometric distribution with a mean of four events. Consecutive bursts can pick the same key. Run `cargo bench --bench processing -- zipf_bursts` to measure just this pattern.

Both implementations replay the same precomputed sequence from a prefilled channel. The burst generator uses a fixed seed of 42. Timing includes executor startup and draining, and excludes runtime creation, sequence generation and channel setup.

Criterion reports time per batch and throughput in items per second with confidence intervals. Compare `single_threaded` and `keyed` for the same workload and key pattern in `target/criterion/report/index.html`. On subsequent runs, Criterion compares each benchmark with its own previous result.

### Tune `max_in_flight`

Run `cargo bench --bench max_in_flight` to sweep the limit on the same `zipf_bursts` input. This benchmark uses Tokio's default multi-thread runtime and sets `num_workers` to the runtime's reported worker count. It requires at least two runtime threads.

Each group names the worker count, workload and batch size. The last number in each result is the absolute `max_in_flight` limit. The async workload also runs with 512 events to check how well results from the short 64-event sequence hold up. Use `cargo bench --bench max_in_flight -- AsyncWait_512` to run just that group.

Compare throughput within a group. When several limits give similar results, the smallest of those limits bounds the amount of queued work more tightly.

## Run the broker examples

The crate includes three examples in `examples/`. They use Testcontainers to start a temporary broker and require a running Docker-compatible daemon.

From the crate root, run any of the following commands.

```sh
cargo run --example jetstream
cargo run --example kafka
cargo run --example simple_oms
```

The first two examples publish three readings, print them in order for each meter, then drain the executor and exit. The output for different meters can interleave.

- [JetStream][jetstream-example] uses the NATS subject as the key. Its [pull consumer][jetstream-source] uses `AckPolicy::Explicit` to acknowledge each message after its task succeeds.
- [Kafka][kafka-example] uses the record key as the meter ID. Its [source][kafka-source] disables automatic commits and commits offsets only after all records from a poll finish successfully.
- [Simple OMS][simple-oms-example] processes Kafka events in sequence for each order. The OMS logs rejected order events and counts them as processed so the batch can commit. A null key or value, a deserialization error, or a worker failure stops the example. It waits 10 seconds before retrying other Kafka source errors or order store failures and ignores events already applied to the in-memory store. Ctrl+C or SIGTERM on Unix stops retries and gives the executor 10 seconds to drain and flush before aborting.

If startup fails with `SocketNotFoundError("/var/run/docker.sock")`, check that the daemon is running. If it uses a different socket, set `DOCKER_HOST` to that socket's `unix://` URI before running the example.

## License

[MIT License][license-file]

[jetstream-example]: ./examples/jetstream.rs
[jetstream-source]: ./examples/jetstream_source/mod.rs
[kafka-example]: ./examples/kafka.rs
[kafka-source]: ./examples/kafka_source/mod.rs
[simple-oms-example]: ./examples/simple_oms.rs
[license-file]: ./LICENSE
