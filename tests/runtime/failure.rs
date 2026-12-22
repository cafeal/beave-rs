use super::fixtures::{Flaky, Waiting, fast};
use beavers::{
    App, BoxError, DeadLetter, Emit, FailureKind, HandlerError, InMemorySink, IterSource,
    MapMetadata, Subscription,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

#[tokio::test]
async fn reject_goes_to_dlq_before_ack() {
    let source = IterSource::new([7]);
    let acks = source.acknowledgements();
    let dlq = InMemorySink::default();
    App::new()
        .subscription(
            Subscription::new(
                "orders",
                source,
                InMemorySink::<i32>::default(),
                |_: i32| async { Err::<i32, _>(HandlerError::Reject(BoxError::from("invalid"))) },
            )
            .dead_letter(dlq.clone()),
        )
        .run()
        .await
        .unwrap();
    let [dead_letter]: [DeadLetter<i32, ()>; 1] = dlq.values().try_into().unwrap();
    assert_eq!(dead_letter.subscription, "orders");
    assert_eq!(dead_letter.failure, FailureKind::Rejected);
    assert_eq!(dead_letter.error, "invalid");
    assert_eq!(dead_letter.attempts, 1);
    assert_eq!(dead_letter.input, Some(7));
    assert_eq!(acks.count(), 1);
}

#[tokio::test]
async fn rejects_without_dlq_and_fatal_leave_input_unacked() {
    for fatal in [false, true] {
        let source = IterSource::new([1]);
        let acks = source.acknowledgements();
        assert!(
            App::new()
                .subscribe(
                    "rejects_without_dlq_and_fatal_leave_input_unacked",
                    source,
                    InMemorySink::<i32>::default(),
                    move |_| async move {
                        Err::<i32, _>(if fatal {
                            HandlerError::Fatal(BoxError::from("fatal"))
                        } else {
                            HandlerError::Reject(BoxError::from("reject"))
                        })
                    }
                )
                .run()
                .await
                .is_err()
        );
        assert_eq!(acks.count(), 0);
    }
}

#[tokio::test]
async fn fatal_stops_other_subscription_waiting_for_input() {
    let app = App::new()
        .subscribe(
            "waiting",
            Waiting,
            InMemorySink::<i32>::default(),
            |n: i32| async move { Ok(n) },
        )
        .subscribe(
            "failing",
            IterSource::new([1]),
            InMemorySink::<i32>::default(),
            |_: i32| async { Err::<i32, _>(HandlerError::Fatal(BoxError::from("stop"))) },
        );
    assert!(
        tokio::time::timeout(Duration::from_secs(1), app.run())
            .await
            .unwrap()
            .is_err()
    );
}

#[tokio::test]
async fn failed_dlq_does_not_ack() {
    let source = IterSource::new([1]);
    let acks = source.acknowledgements();
    let dlq = Flaky {
        calls: Arc::default(),
        acks: acks.clone(),
        fail_always: true,
    };
    assert!(
        App::new()
            .subscription(
                Subscription::new(
                    "failed_dlq_does_not_ack",
                    source,
                    InMemorySink::<i32>::default(),
                    |_: i32| async {
                        Err::<i32, _>(HandlerError::Reject(BoxError::from("reject")))
                    }
                )
                .dead_letter_with(dlq, |dead_letter| Ok(dead_letter.input.unwrap()))
                .dead_letter_retry(fast())
            )
            .run()
            .await
            .is_err()
    );
    assert_eq!(acks.count(), 0);
}

#[tokio::test]
async fn mapping_failure_does_not_rerun_handler_or_publish() {
    let source = IterSource::new([1]);
    let acks = source.acknowledgements();
    let sink = InMemorySink::<i32>::default();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    assert!(
        App::new()
            .subscription(
                Subscription::new(
                    "mapping_failure_does_not_rerun_handler_or_publish",
                    source,
                    sink.clone(),
                    move |n: i32| {
                        counter.fetch_add(1, Ordering::SeqCst);
                        async move { Ok(n) }
                    }
                )
                .middleware(MapMetadata::new(|_, _| {
                    Err(HandlerError::Retry(BoxError::from("mapping failed")))
                }))
            )
            .run()
            .await
            .is_err()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(sink.values().is_empty());
    assert_eq!(acks.count(), 0);
}

#[tokio::test]
async fn rejected_mapping_publishes_no_output_and_dead_letters_input() {
    let source = IterSource::new([3]);
    let acks = source.acknowledgements();
    let sink = InMemorySink::default();
    let dlq = InMemorySink::default();
    App::new()
        .subscription(
            Subscription::new(
                "rejected_mapping_publishes_no_output_and_dead_letters_input",
                source,
                sink.clone(),
                |n| async move { Ok(Emit::Many(vec![n, n + 1])) },
            )
            .middleware(MapMetadata::new(|_, n: i32| {
                if n % 2 == 0 {
                    Err(HandlerError::Reject(BoxError::from("unmappable")))
                } else {
                    Ok(n)
                }
            }))
            .dead_letter(dlq.clone()),
        )
        .run()
        .await
        .unwrap();
    assert!(sink.values().is_empty());
    let [dead_letter]: [DeadLetter<i32, ()>; 1] = dlq.values().try_into().unwrap();
    assert_eq!(dead_letter.failure, FailureKind::Rejected);
    assert_eq!(dead_letter.input, Some(3));
    assert_eq!(acks.count(), 1);
}

#[tokio::test]
async fn rejected_mapping_without_dlq_leaves_input_unacked() {
    let source = IterSource::new([1]);
    let acks = source.acknowledgements();
    let sink = InMemorySink::<i32>::default();
    assert!(
        App::new()
            .subscription(
                Subscription::new(
                    "rejected_mapping_without_dlq_leaves_input_unacked",
                    source,
                    sink.clone(),
                    |n: i32| async move { Ok(n) }
                )
                .middleware(MapMetadata::new(|_, _| Err::<i32, _>(
                    HandlerError::Reject(BoxError::from("reject"))
                )))
            )
            .run()
            .await
            .is_err()
    );
    assert!(sink.values().is_empty());
    assert_eq!(acks.count(), 0);
}
