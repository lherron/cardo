use super::*;

#[test]
fn subscription_has_snapshot_and_resync() {
    let owner = runtime(2);
    let mut sub = owner.client(ClientRole::Tui).subscribe().unwrap();
    assert_eq!(sub.cursor(), sub.initial().cursor);
    assert_eq!(sub.resync().unwrap().cursor, sub.cursor());
    let shutdown = owner
        .request_shutdown(ShutdownRequest {
            policy: ShutdownPolicy::Discard,
        })
        .unwrap();
    assert!(matches!(
        shutdown.reply.recv().unwrap().outcome,
        RequestOutcome::Lifecycle(LifecycleOutcome::Shutdown(_))
    ));
}

#[test]
fn subscription_byte_limit_lags_before_count_limit_and_refunds_on_receive() {
    let owner = scripted_with_bytes(8, 4096, 4096);
    let client = owner.client(ClientRole::External);
    let mut stalled = client.subscribe().unwrap();
    let mut draining = client.subscribe().unwrap();
    for _ in 0..12 {
        let mut request = operation("change");
        let Request::Command(CommandRequest::Unguarded(command)) = &mut request else {
            unreachable!()
        };
        command.arguments = json!({"document_id": "x".repeat(512)});
        client.request(request).unwrap().reply.recv().unwrap();
        for _ in 0..2 {
            assert!(matches!(draining.recv(), Some(Observation::Change(_))));
        }
    }
    assert_eq!(owner.test_subscriber_count(), 1);
    let mut queued = 0;
    while matches!(stalled.recv(), Some(Observation::Change(_))) {
        queued += 1;
    }
    assert!(
        queued > 0 && queued < 24,
        "byte bound did not limit backlog"
    );
    assert!(stalled.recv().is_none());
    let mut oversized = client.subscribe().unwrap();
    let mut request = operation("change");
    let Request::Command(CommandRequest::Unguarded(command)) = &mut request else {
        unreachable!()
    };
    command.arguments = json!({"document_id": "x".repeat(8192)});
    client.request(request).unwrap().reply.recv().unwrap();
    assert!(matches!(oversized.recv(), Some(Observation::Lagged { .. })));
    assert!(oversized.recv().is_none());
}
#[test]
fn correlated_receipt_survives_live_subscription_overflow() {
    let detail = json!({"receipt_id": "receipt-direct", "revision": 7});
    let owner = RuntimeOwner::start(
        Adapter {
            changes: vec![AdapterChange {
                kind: ChangeKind::Receipt,
                detail: Some(detail.clone()),
                ..change()
            }],
        },
        Arc::new(Executor),
        Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
        test_config(2, 1),
    );
    let client = owner.client(ClientRole::External);
    let mut stalled = client.subscribe().unwrap();
    let reply = client.request(command()).unwrap().reply.recv().unwrap();
    assert_eq!(reply.receipt, Some(detail));
    assert_eq!(owner.test_subscriber_count(), 0);
    assert!(matches!(stalled.recv(), Some(Observation::Change(_))));
    assert!(matches!(stalled.recv(), Some(Observation::Lagged { .. })));
}
#[test]
fn subscribers_share_one_change_without_changing_its_serialization() {
    let owner = scripted(8, 8);
    let client = owner.client(ClientRole::External);
    let mut subscribers: Vec<_> = (0..9).map(|_| client.subscribe().unwrap()).collect();
    let receipt = client.request(operation("change")).unwrap();
    let reply = receipt.reply.recv().unwrap();
    let changes: Vec<_> = subscribers
        .iter_mut()
        .map(|sub| match sub.recv().unwrap() {
            Observation::Change(change) => change,
            other => panic!("expected change, got {other:?}"),
        })
        .collect();
    let first = &changes[0];
    for change in &changes {
        assert!(
            std::ptr::eq(&first.change, &change.change),
            "fan-out deep-copied the change for a subscriber"
        );
        assert_eq!(change.cause, Some(reply.command_id));
        assert_eq!(change.seq, first.seq);
    }
    let observation = Observation::Change(first.clone());
    let encoded = serde_json::to_value(&observation).unwrap();
    assert_eq!(encoded, json!({"Change": first}));
    assert_eq!(
        serde_json::from_value::<Observation>(encoded).unwrap(),
        observation
    );
}
#[test]
fn an_overflowed_subscription_ends_with_one_lag_and_resubscribes() {
    let owner = scripted(8, 1);
    let client = owner.client(ClientRole::External);
    let mut sub = client.subscribe().unwrap();
    for _ in 0..3 {
        let receipt = client.request(operation("change")).unwrap();
        let _ = receipt.reply.recv().unwrap();
    }
    // The owner dropped the overflowed subscriber at once: nothing
    // lingers, and no later change is needed to deliver the lag.
    assert_eq!(owner.test_subscriber_count(), 0);
    assert!(matches!(sub.recv(), Some(Observation::Change(_))));
    assert!(matches!(sub.recv(), Some(Observation::Lagged { .. })));
    assert!(sub.recv().is_none());
    // resync is a plain snapshot; it does not re-arm the subscription.
    assert_eq!(sub.resync().unwrap().availability, Availability::Running);
    let receipt = client.request(operation("change")).unwrap();
    let _ = receipt.reply.recv().unwrap();
    assert!(sub.recv().is_none());
    // Recovery is a new subscription: snapshot and cursor together.
    let mut again = client.subscribe().unwrap();
    assert_eq!(again.cursor(), again.initial().cursor);
    let receipt = client.request(operation("change")).unwrap();
    let _ = receipt.reply.recv().unwrap();
    assert!(
        matches!(again.recv(), Some(Observation::Change(change)) if change.seq > again.initial().cursor)
    );
}

struct PollingAdapter(bool);
impl fixture::FixtureAdapter for PollingAdapter {
    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
        if self.0 {
            Ok(AdapterPollReport { changes: vec![] })
        } else {
            self.0 = true;
            Ok(AdapterPollReport {
                changes: vec![AdapterChange {
                    kind: ChangeKind::JobChanged,
                    graph: None,
                    detail: None,
                    graph_id: None,
                    registry_generation: Some(9),
                    job: None,
                }],
            })
        }
    }
}
#[test]
fn poll_driven_changes_are_captured_without_a_command_cause() {
    let owner = RuntimeOwner::start(
        PollingAdapter(false),
        Arc::new(HoldExecutor),
        Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
        test_config(2, 2),
    );
    let mut sub = owner.client(ClientRole::Tui).subscribe().unwrap();
    assert!(matches!(
        sub.recv(),
        Some(Observation::Change(change))
            if change.cause.is_none() && change.change.kind == ChangeKind::JobChanged
    ));
}

#[test]
fn dropped_subscription_registry_removal_allows_later_work() {
    let owner = RuntimeOwner::start(
        ScriptAdapter,
        Arc::new(HoldExecutor),
        Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
        test_config(4, 4),
    );
    assert_eq!(owner.test_subscriber_count(), 0);
    let client = owner.client(ClientRole::External);
    let dropped = client.subscribe().unwrap();
    assert_eq!(owner.test_subscriber_count(), 1);
    drop(dropped);
    wait_subscriber_count(&owner, 0);
    let mut live = client.subscribe().unwrap();
    assert_eq!(
        owner.test_subscriber_count(),
        1,
        "no retained dead entry may remain"
    );
    let receipt = client.request(operation("change")).unwrap();
    assert!(matches!(
        receipt.reply.recv().unwrap().outcome,
        RequestOutcome::Command(CommandOutcome::Succeeded { .. })
    ));
    let (changes, _) = drain_subscription(&mut live);
    assert!(
        changes
            .iter()
            .any(|change| change.cause == Some(receipt.command_id)),
        "later change must proceed with live subscription"
    );
    drop(live);
    wait_subscriber_count(&owner, 0);
    let mut again = client.subscribe().unwrap();
    assert_eq!(owner.test_subscriber_count(), 1);
    let receipt = client.request(operation("change")).unwrap();
    let _ = receipt.reply.recv().unwrap();
    let (changes, _) = drain_subscription(&mut again);
    assert!(!changes.is_empty(), "re-subscription must receive changes");
}

/// A stream says why it ended, however full its queue is when the owner
/// stops: `Lagged` when a change did not fit, and `Closed` otherwise. The
/// sizes run past the number of changes, so one of them is exactly full.
#[test]
fn a_subscriber_reads_why_its_stream_ended_at_any_queue_size() {
    let mut closed = 0;
    for size in 1..=12 {
        let owner = scripted_with_bytes(2, size, DEFAULT_SUBSCRIPTION_BYTES);
        let client = owner.client(ClientRole::External);
        let mut stalled = client.subscribe().unwrap();
        client
            .request(operation("change"))
            .unwrap()
            .reply
            .recv()
            .unwrap();
        owner
            .request_shutdown(ShutdownRequest {
                policy: ShutdownPolicy::Discard,
            })
            .unwrap()
            .reply
            .recv()
            .unwrap();
        let mut last = None;
        while let Some(observation) = stalled.recv() {
            last = Some(observation);
        }
        match last {
            Some(Observation::Closed { .. }) => closed += 1,
            Some(Observation::Lagged { .. }) => {}
            other => panic!("queue size {size}: the stream ended with no reason: {other:?}"),
        }
    }
    assert!(
        closed > 0 && closed < 12,
        "{closed} of 12 sizes held every change"
    );
}
