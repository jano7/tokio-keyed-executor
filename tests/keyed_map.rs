use std::time::Duration;
use tokio::sync::{Notify, mpsc};
use tokio::time::timeout;
use tokio_keyed_executor::KeyedStreamExt;
use tokio_stream::{StreamExt, iter, wrappers::ReceiverStream};

#[tokio::test]
async fn maps_keys_concurrently_and_drains_each_key_in_order() {
    // Given a first task that waits for a task with a different key
    let ready = std::sync::Arc::new(Notify::new());
    let input = iter([("a", 1), ("b", 2), ("a", 3)]).then(|pair| async move { pair });
    let mapped = input.keyed_map(move |key, value| {
        let ready = ready.clone();
        async move {
            match (key, value) {
                ("a", 1) => ready.notified().await,
                ("b", 2) => ready.notify_one(),
                _ => {}
            }
            value * 2
        }
    });

    // When the consumer reads the mapped stream to its end
    let results = timeout(Duration::from_secs(2), mapped.collect::<Vec<_>>())
        .await
        .unwrap();

    // Then each key keeps its original order and all results arrive
    let (a, b): (Vec<_>, Vec<_>) = results
        .into_iter()
        .map(Result::unwrap)
        .partition(|p| p.0 == "a");
    assert_eq!(a, [("a", 2), ("a", 6)]);
    assert_eq!(b, [("b", 4)]);
}

#[tokio::test]
async fn dropping_the_mapped_stream_releases_an_idle_source() {
    // Given an open source that has produced one result
    let (sender, input) = mpsc::channel(1);
    let mut mapped = ReceiverStream::new(input).keyed_map(|_, value| std::future::ready(value));
    sender.send(("a", 1)).await.unwrap();
    assert_eq!(mapped.next().await, Some(Ok(("a", 1))));

    // When the consumer drops the mapped stream while the source is idle
    drop(mapped);

    // Then the executor releases the source
    timeout(Duration::from_secs(2), sender.closed())
        .await
        .unwrap();
}
