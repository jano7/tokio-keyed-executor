# tokio-keyed-executor

Key Sequential Executor for Tokio

**!!! Work In Progress !!!**

## Map a stream of key/value pairs

Import `KeyedStreamExt` to use `keyedMap`. The first poll starts the executor.
The task takes a key and a value. Tasks with the same key run in input order.
Tasks with different keys can run at the same time.
The output stream yields the executor's `Result<(Key, Out), String>` items.

```rust
use tokio_keyed_executor::KeyedStreamExt;
use tokio_stream::{iter, StreamExt};

#[tokio::main]
async fn main() {
    let input = iter([("a", 2), ("a", 3)]);
    let mut output = input.keyedMap(|_, value| async move { value * 10 });

    assert_eq!(output.next().await, Some(Ok(("a", 20))));
    assert_eq!(output.next().await, Some(Ok(("a", 30))));
    assert_eq!(output.next().await, None);
}
```
