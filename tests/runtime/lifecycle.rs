use beavers::{App, Emit, InMemorySink, IterSource, Subscription};

#[tokio::test]
async fn finite_input_publishes_then_acks() {
    let source = IterSource::new([1, 2, 3]);
    let acks = source.acknowledgements();
    let sink = InMemorySink::<i32>::default();
    App::new()
        .subscribe(
            "finite_input_publishes_then_acks",
            source,
            sink.clone(),
            |n: i32| async move { Ok(n * 2) },
        )
        .run()
        .await
        .unwrap();
    assert_eq!(sink.values(), vec![2, 4, 6]);
    assert_eq!(acks.count(), 3);
}

#[tokio::test]
async fn explicit_many_and_none_and_plain_vec() {
    let sink = InMemorySink::default();
    App::new()
        .subscription(Subscription::new(
            "explicit_many_and_none_and_plain_vec",
            IterSource::new([0, 1]),
            sink.clone(),
            |n| async move {
                Ok(if n == 0 {
                    Emit::None
                } else {
                    Emit::Many(vec![1, 2])
                })
            },
        ))
        .run()
        .await
        .unwrap();
    assert_eq!(sink.values(), vec![1, 2]);

    let sink = InMemorySink::default();
    App::new()
        .subscribe(
            "explicit_many_and_none_and_plain_vec",
            IterSource::new([1]),
            sink.clone(),
            |n| async move { Ok(vec![n, n]) },
        )
        .run()
        .await
        .unwrap();
    assert_eq!(sink.values(), vec![vec![1, 1]]);
}

#[tokio::test]
async fn subscribe_takes_emit_handlers() {
    let sink = InMemorySink::<i32>::default();
    App::new()
        .subscribe(
            "subscribe_takes_emit_handlers",
            IterSource::new([2]),
            sink.clone(),
            |n: i32| async move { Ok(Emit::Many(vec![n; n as usize])) },
        )
        .run()
        .await
        .unwrap();
    assert_eq!(sink.values(), vec![2, 2]);
}
