# tokio-keyed-executor

This small library provides an optimized solution to a problem where tasks for a particular key need to be processed sequentially as they arrive, but, on the other hand, tasks for unrelated keys can be processed in parallel. Moreover, this library works well in a situation where all the possible keys and their number are not known upfront.

The inspiration comes from my earlier Java implementation of a [Key Sequential Executor](https://github.com/jano7/executor). This implementation is specific to [tokio](https://tokio.rs) runtime.

**This library is a work in progress.**

## Installation

Use Rust 1.88 or later. The stream example requires the `stream` feature and `tokio-stream`. For channel input alone, omit both.

```toml
[dependencies]
tokio-keyed-executor = { version = "0.1.0", features = ["stream"] }
tokio = { version = "1", features = ["macros", "rt", "sync"] }
tokio-stream = "0.1"
```

## Process a stream

Call `keyed_map` on a stream of `(key, value)` pairs inside a Tokio runtime. The task receives the value. Include the key in the value if you need it in the result. Results for different keys can arrive in any order.

```rust
# #[cfg(not(feature = "stream"))]
# fn main() {}
# #[cfg(feature = "stream")]
#[tokio::main(flavor = "current_thread")]
async fn main() {
    use std::collections::HashMap;
    use tokio_keyed_executor::KeyedStreamExt;
    use tokio_stream::{self as stream, StreamExt};

    let events = [("A", "create"), ("B", "create"), ("A", "amend")];
    let mut results = stream::iter(events)
        .map(|(id, event)| (id, (id, event)))
        .keyed_map(|event| async move { Ok::<_, ()>(event) });

    let mut history = HashMap::new();
    while let Some(result) = results.next().await {
        let (id, event) = result.unwrap();
        history.entry(id).or_insert_with(Vec::new).push(event);
    }

    assert_eq!(history["A"], ["create", "amend"]);
    assert_eq!(history["B"], ["create"]);
}
```

## Process channel input

Call `keyed_executor(task, input, output)` to start the executor in the background. The output receives one `Result` for each item while it stays open. Return `Err` if a task fails. The worker sends the error and proceeds to the next item for that key. A panic can stop the worker and leave the executor waiting for it.

```rust
use tokio::sync::mpsc;
use tokio_keyed_executor::keyed_executor;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let (sender, input) = mpsc::channel(2);
    let (output, mut results) = mpsc::channel(2);
    keyed_executor(
        |text: &'static str| async move { text.parse::<u32>() },
        input,
        output,
    );

    sender.send(("meter", "invalid")).await.unwrap();
    sender.send(("meter", "42")).await.unwrap();
    drop(sender);

    assert!(results.recv().await.unwrap().is_err());
    assert_eq!(results.recv().await, Some(Ok(42)));
    assert_eq!(results.recv().await, None);
}
```

Both bounded and unbounded Tokio `mpsc` channels work for input and output. Use `Drain` as the output to discard results. You can also use a Tokio `broadcast` sender for output. When you replace its last receiver, subscribe the new receiver first. A gap with no receivers can stop a worker and leave the executor waiting.

For custom I/O, implement `InputReader` or `OutputWriter`. A reader appends up to the requested limit in input order and returns the number of items it appended. For a positive limit, zero means the input has ended. If a read is cancelled, it must preserve the buffer and the input position. A writer returns `true` after a successful write. Its `closed()` future signals when the executor must stop reading.

## Key hashing

The executor and stream APIs use hashbrown's default hasher (currently foldhash) to look up workers by key. For the same randomized hashing as the standard library's `HashMap`, pass `std::hash::RandomState::new()` as the final argument.

- For streams, call `stream.keyed_map_with_hasher(task, std::hash::RandomState::new())`.
- For channels, call `keyed_executor_with_hasher(task, input, output, std::hash::RandomState::new())`.

Both APIs accept any `BuildHasher + Send + 'static`. When setting limits, use the corresponding `_with_limits_and_hasher` variant and pass the hash builder after the worker shutdown timeout.

## Capacity and shutdown

Use `keyed_map_with_limits(task, max_in_flight, worker_shutdown_timeout)` for a stream. For channels, pass the same two limits after the output argument to `keyed_executor_with_limits`.

- `max_in_flight` limits unfinished items across all keys. Each item uses a slot from the time the executor reads it until the worker writes its result. Items waiting for an earlier task with the same key also use slots. When all slots are in use, the executor pauses input. Use bounded channels to limit the items buffered outside the executor.
- The minimum value is 2. The default is the number of Tokio runtime worker threads, with a minimum of 2.

To finish all work, end the input and keep reading results until the output ends. For `mpsc` input, drop all input senders. To stop reading input early, drop the mapped stream or close the output receiver. Work already in progress can continue.

`worker_shutdown_timeout` sets how long the executor waits for workers to stop before it aborts them. The default is `None`. If input ends and output stays open, the executor waits for all results before it starts this timeout.

## License

[MIT License][license-file]

[license-file]: ./LICENSE
