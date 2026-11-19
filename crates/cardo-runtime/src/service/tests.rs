use super::*;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct Adapter {
    changes: Vec<AdapterChange>,
}
impl DispatchAdapter for Adapter {
    fn apply_shutdown_policy(
        &mut self,
        _: CommandId,
        _: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: json!(null),
            }),
            changes: vec![],
            shutdown_persistence: Some(ShutdownPersistence::NotSaved),
        })
    }
    fn dispatch(
        &mut self,
        _: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: command.arguments,
            }),
            changes: std::mem::take(&mut self.changes),
            shutdown_persistence: None,
        })
    }
    fn dispatch_guarded(
        &mut self,
        id: CommandId,
        _: TargetFence,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.dispatch(id, command)
    }
    fn complete_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(match completion.result {
                Ok(value) => CommandOutcome::Succeeded { value },
                Err(failure) => CommandOutcome::Unavailable { failure },
            }),
            changes: vec![],
            shutdown_persistence: None,
        })
    }
    fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
        Ok(AdapterCancelReport {
            disposition: AdapterCancelDisposition::Suppressed,
            changes: vec![],
        })
    }
    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
        Ok(AdapterPollReport { changes: vec![] })
    }
    fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        Ok(AdapterSnapshot {
            graphs: BTreeMap::new(),
            registry_generation: 0,
            jobs: vec![],
        })
    }
    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        Ok(vec![])
    }
}
struct Executor;
impl WorkExecutor for Executor {
    fn start(
        &self,
        work: WorkRequest,
        sender: Sender<WorkCompletion>,
    ) -> Result<(), ExecutorFailure> {
        sender
            .send(WorkCompletion {
                work_id: work.work_id,
                command_id: work.command_id,
                result: Ok(json!("done")),
            })
            .unwrap();
        Ok(())
    }
    fn cancel(&self, _: WorkId) -> Result<ExecutionCancel, ExecutorFailure> {
        Ok(ExecutionCancel::Requested)
    }
}
struct Lifecycle(Arc<AtomicUsize>);
impl LifecycleParticipant for Lifecycle {
    fn request(
        &mut self,
        request: LifecycleRequest,
        sender: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
    ) -> Result<(), LifecycleFailure> {
        let n = self.0.fetch_add(1, Ordering::SeqCst);
        let completion = match request {
            LifecycleRequest::ResetActor => LifecycleCompletion::Reset(ActorResetReport {
                retired_generation: n as u64,
                active_generation: n as u64 + 1,
                settled: vec![],
                cancelled: vec![],
                uncertain: vec![],
            }),
            LifecycleRequest::Stop { .. } => LifecycleCompletion::Stopped(ParticipantStopped {
                retired_generation: n as u64,
                settled: vec![],
                cancelled: vec![],
                uncertain: vec![],
            }),
        };
        sender.send(Ok(completion)).unwrap();
        Ok(())
    }
    fn join(self: Box<Self>) -> Result<(), LifecycleFailure> {
        Ok(())
    }
}
fn runtime(capacity: usize) -> RuntimeOwner {
    RuntimeOwner::start(
        Adapter::default(),
        Arc::new(Executor),
        Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
        RuntimeConfig {
            command_capacity: capacity,
            subscription_capacity: 1,
            subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    )
}
fn command() -> Request {
    Request::Command(CommandRequest::Unguarded(KernelCommand {
        provider_directory: None,
        connection: None,
        caller: None,
        operation: "test".into(),
        arguments: json!({"ok":true}),
        persistence: None,
        cause: None,
    }))
}
fn operation(name: &str) -> Request {
    Request::Command(CommandRequest::Unguarded(KernelCommand {
        provider_directory: None,
        connection: None,
        caller: None,
        operation: name.into(),
        arguments: json!({"operation":name}),
        persistence: None,
        cause: None,
    }))
}
fn change() -> AdapterChange {
    AdapterChange {
        kind: ChangeKind::AuthoredCommitted,
        graph: None,
        detail: None,
        graph_id: None,
        registry_generation: None,
        job: None,
    }
}
#[derive(Default)]
struct ScriptAdapter;
impl DispatchAdapter for ScriptAdapter {
    fn apply_shutdown_policy(
        &mut self,
        _: CommandId,
        _: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: json!(null),
            }),
            changes: vec![],
            shutdown_persistence: Some(ShutdownPersistence::NotSaved),
        })
    }
    fn dispatch(
        &mut self,
        id: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let graph = command
            .arguments
            .get("document_id")
            .map(|id| json!({ "document_id": id }));
        let disposition = if command.operation == "pending" {
            AdapterDisposition::Pending(WorkRequest {
                work_id: Uuid::new_v4(),
                command_id: id,
                kind: "held".into(),
                input: command.arguments,
                fence: None,
            })
        } else {
            AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: command.arguments,
            })
        };
        Ok(AdapterDispatchReport {
            disposition,
            changes: match command.operation.as_str() {
                "change" | "open" | "close" => {
                    let kind = match command.operation.as_str() {
                        "open" => ChangeKind::GraphOpened,
                        "close" => ChangeKind::GraphClosed,
                        _ => ChangeKind::AuthoredCommitted,
                    };
                    vec![AdapterChange {
                        kind,
                        detail: graph,
                        ..change()
                    }]
                }
                _ => vec![],
            },
            shutdown_persistence: None,
        })
    }
    fn dispatch_guarded(
        &mut self,
        id: CommandId,
        _: TargetFence,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.dispatch(id, command)
    }
    fn complete_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: completion.result.unwrap_or(json!(null)),
            }),
            changes: vec![],
            shutdown_persistence: None,
        })
    }
    fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
        Ok(AdapterCancelReport {
            disposition: AdapterCancelDisposition::Suppressed,
            changes: vec![],
        })
    }
    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
        Ok(AdapterPollReport { changes: vec![] })
    }
    fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        Ok(AdapterSnapshot {
            graphs: BTreeMap::new(),
            registry_generation: 0,
            jobs: vec![],
        })
    }
    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        Ok(vec![])
    }
}
struct HoldExecutor;
impl WorkExecutor for HoldExecutor {
    fn start(&self, _: WorkRequest, _: Sender<WorkCompletion>) -> Result<(), ExecutorFailure> {
        Ok(())
    }
    fn cancel(&self, _: WorkId) -> Result<ExecutionCancel, ExecutorFailure> {
        Ok(ExecutionCancel::Requested)
    }
}
struct QuietLifecycle;
impl LifecycleParticipant for QuietLifecycle {
    fn request(
        &mut self,
        _: LifecycleRequest,
        _: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
    ) -> Result<(), LifecycleFailure> {
        Ok(())
    }
    fn join(self: Box<Self>) -> Result<(), LifecycleFailure> {
        Ok(())
    }
}
fn scripted(capacity: usize, subscription_capacity: usize) -> RuntimeOwner {
    scripted_with_bytes(capacity, subscription_capacity, DEFAULT_SUBSCRIPTION_BYTES)
}
fn scripted_with_bytes(
    capacity: usize,
    subscription_capacity: usize,
    subscription_bytes: usize,
) -> RuntimeOwner {
    RuntimeOwner::start(
        ScriptAdapter,
        Arc::new(HoldExecutor),
        Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
        RuntimeConfig {
            command_capacity: capacity,
            subscription_capacity,
            subscription_bytes,
            terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    )
}
#[test]
fn correlated_reply_follows_admission() {
    let owner = runtime(2);
    let receipt = owner
        .client(ClientRole::External)
        .request(command())
        .unwrap();
    let reply = receipt.reply.recv().unwrap();
    assert!(matches!(
        reply.outcome,
        RequestOutcome::Command(CommandOutcome::Succeeded { .. })
    ));
    assert!(reply.admitted_seq < reply.terminal_seq);
}
#[test]
fn capacity_permit_releases_only_at_terminal_record_drop() {
    let capacity = Arc::new(Capacity::new(1));
    let permit = capacity.acquire().expect("first command admitted");
    assert!(capacity.acquire().is_none(), "second command is refused");
    drop(permit);
    assert!(
        capacity.acquire().is_some(),
        "terminal disposal frees capacity"
    );
}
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
fn shutdown_terminalizes_each_accepted_pending_command() {
    let owner = scripted(3, 1);
    let client = owner.client(ClientRole::External);
    let first = client.request(operation("pending")).unwrap();
    let second = client.request(operation("pending")).unwrap();
    let shutdown = owner
        .request_shutdown(ShutdownRequest {
            policy: ShutdownPolicy::Discard,
        })
        .unwrap();
    for receipt in [first, second] {
        assert!(matches!(
            receipt.reply.recv().unwrap().outcome,
            RequestOutcome::Command(CommandOutcome::Unavailable { .. })
        ));
    }
    let reply = shutdown.reply.recv().unwrap();
    assert!(
        matches!(reply.outcome, RequestOutcome::Lifecycle(LifecycleOutcome::Shutdown(ShutdownReport { cancelled, .. })) if cancelled.len() == 2)
    );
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
        RuntimeConfig {
            command_capacity: 2,
            subscription_capacity: 1,
            subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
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
fn ringed(ring_events: usize, ring_bytes: usize) -> RuntimeOwner {
    RuntimeOwner::start(
        ScriptAdapter,
        Arc::new(HoldExecutor),
        Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
        RuntimeConfig {
            command_capacity: 4,
            subscription_capacity: 64,
            subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
            control_poll_millis: 1,
            ring_events,
            ring_bytes,
        },
    )
}
/// One request of a plain operation captures exactly one change, its
/// ResultSettled, and consumes one more seq for the terminal reply.
fn settle(client: &KernelClient) -> CorrelatedReply {
    client
        .request(operation("test"))
        .unwrap()
        .reply
        .recv()
        .unwrap()
}
fn replayed(resumed: Resumed) -> (Vec<RingLine>, Subscription) {
    match resumed {
        Resumed::Replay {
            lines,
            subscription,
        } => (lines, subscription),
        Resumed::Lagged { oldest, newest, .. } => {
            panic!("expected a replay, got lag ({oldest}..={newest})")
        }
    }
}
#[test]
fn the_ring_evicts_by_count_and_an_evicted_cursor_lags() {
    let owner = ringed(8, usize::MAX);
    let client = owner.client(ClientRole::External);
    let replies: Vec<_> = (0..8).map(|_| settle(&client)).collect();
    let (lines, _) = replayed(client.resume(0, None).unwrap());
    assert_eq!(lines.len(), 8, "eight captures fit an eight-line ring");
    // Each settled line precedes its terminal seq; cursors are not dense.
    for (line, reply) in lines.iter().zip(&replies) {
        assert!(reply.admitted_seq < line.cursor && line.cursor < reply.terminal_seq);
    }
    settle(&client);
    match client.resume(0, None).unwrap() {
        Resumed::Lagged {
            after,
            oldest,
            newest,
        } => {
            assert_eq!(after, 0);
            assert_eq!(oldest, lines[1].cursor, "the first line was evicted");
            assert_eq!(newest, client.snapshot().unwrap().cursor);
        }
        Resumed::Replay { .. } => panic!("the ninth capture evicts the first line"),
    }
    // The evicted line's own cursor is still a valid resume point.
    let (kept, _) = replayed(client.resume(lines[0].cursor, None).unwrap());
    assert_eq!(kept.len(), 8);
    assert_eq!(kept[..7], lines[1..]);
}
#[test]
fn the_ring_evicts_by_bytes() {
    let probe = ringed(8, usize::MAX);
    let client = probe.client(ClientRole::External);
    settle(&client);
    let (lines, _) = replayed(client.resume(0, None).unwrap());
    let budget = lines[0].line.len();
    let owner = ringed(8, budget);
    let client = owner.client(ClientRole::External);
    settle(&client);
    let (first, _) = replayed(client.resume(0, None).unwrap());
    assert_eq!(first.len(), 1, "one line fits a one-line budget");
    settle(&client);
    assert!(matches!(
        client.resume(0, None).unwrap(),
        Resumed::Lagged { .. }
    ));
    let (second, _) = replayed(client.resume(first[0].cursor, None).unwrap());
    assert_eq!(second.len(), 1);
    assert!(second[0].cursor > first[0].cursor);
}
/// A command addressed to `document`: `open`, `close` and `change`
/// capture a line for it, any other operation only its settlement.
fn addressed(client: &KernelClient, operation: &str, graph: &str) -> CorrelatedReply {
    client
        .request(Request::Command(CommandRequest::Unguarded(KernelCommand {
            provider_directory: None,
            connection: None,
            caller: None,
            operation: operation.into(),
            arguments: json!({ "document_id": graph }),
            persistence: None,
            cause: None,
        })))
        .unwrap()
        .reply
        .recv()
        .unwrap()
}
fn only(ids: &[&str]) -> Option<BTreeSet<String>> {
    Some(ids.iter().map(|id| id.to_string()).collect())
}
fn described(lines: &[RingLine]) -> Vec<(String, String)> {
    lines
        .iter()
        .map(|line| {
            let body: Value = serde_json::from_str(&line.line).unwrap();
            let event = &body["event"];
            (
                event["document_id"].as_str().unwrap_or("").to_string(),
                event["kind"].as_str().unwrap().to_string(),
            )
        })
        .collect()
}
#[test]
fn a_chatty_graph_cannot_push_another_graphs_cursor_off_the_ring() {
    let owner = ringed(4, usize::MAX);
    let client = owner.client(ClientRole::External);
    addressed(&client, "open", "A");
    addressed(&client, "open", "B");
    addressed(&client, "change", "A");
    let c = client.snapshot().unwrap().cursor;
    // Each command to B captures a line and a settlement, ten times
    // B's bound of four.
    for _ in 0..20 {
        addressed(&client, "change", "B");
    }
    addressed(&client, "change", "A");
    let (lines, _) = replayed(client.resume(c, only(&["A"])).unwrap());
    assert_eq!(
        described(&lines),
        [("A", "authored.committed"), ("A", "result.settled")]
            .map(|(id, kind)| (id.to_string(), kind.to_string())),
        "A's lines after c, nothing of B, no gap"
    );
    // B's settlements are B's: B's own lane passed c.
    assert!(matches!(
        client.resume(c, only(&["B"])).unwrap(),
        Resumed::Lagged { .. }
    ));
    // A subscriber with no filter asked for B too.
    assert!(matches!(
        client.resume(c, None).unwrap(),
        Resumed::Lagged { .. }
    ));
}
#[test]
fn only_an_open_creates_a_lane_and_a_close_retires_it() {
    let owner = ringed(4, usize::MAX);
    let client = owner.client(ClientRole::External);
    addressed(&client, "open", "A");
    addressed(&client, "open", "B");
    addressed(&client, "change", "A");
    // Commands addressed to ids that were never opened create no lane;
    // their settlements carry the id and fall in the kernel lane.
    let before = client.snapshot().unwrap().cursor;
    for index in 0..20 {
        addressed(&client, "change", &format!("never-{index}"));
    }
    assert_eq!(owner.test_lanes(), ["A", "B"]);
    // Each command consumes four seqs: admitted, line, settlement, terminal.
    let last = client.snapshot().unwrap().cursor - 4;
    let (kernel, _) = replayed(client.resume(last, only(&[])).unwrap());
    assert_eq!(
        described(&kernel),
        [
            ("never-19", "authored.committed"),
            ("never-19", "result.settled")
        ]
        .map(|(id, kind)| (id.to_string(), kind.to_string()))
    );
    assert!(
        matches!(
            client.resume(before, only(&["A"])).unwrap(),
            Resumed::Lagged { .. }
        ),
        "the kernel lane every resume consults passed `before`"
    );
    let c = client.snapshot().unwrap().cursor;
    // B closes: its lane goes, the close's settlement is the kernel
    // lane's, and A still resumes.
    addressed(&client, "close", "B");
    assert_eq!(owner.test_lanes(), ["A"]);
    addressed(&client, "change", "A");
    // The owner hands back the consulted lanes' lines; the wire's
    // filter then drops B's settlement from the kernel lane.
    let (lines, _) = replayed(client.resume(c, only(&["A"])).unwrap());
    assert_eq!(
        described(&lines),
        [
            ("B", "result.settled"),
            ("A", "authored.committed"),
            ("A", "result.settled"),
        ]
        .map(|(id, kind)| (id.to_string(), kind.to_string()))
    );
    // A cursor before the close lags when it names B or no graph.
    for graphs in [only(&["B"]), None] {
        assert!(matches!(
            client.resume(c, graphs).unwrap(),
            Resumed::Lagged { .. }
        ));
    }
    // B reopens past its bound: A is untouched.
    addressed(&client, "open", "B");
    for _ in 0..10 {
        addressed(&client, "change", "B");
    }
    assert_eq!(owner.test_lanes(), ["A", "B"]);
    assert_eq!(replayed(client.resume(c, only(&["A"])).unwrap()).0.len(), 3);
}
#[test]
fn a_resume_replays_then_goes_live_with_no_gap() {
    let owner = ringed(64, usize::MAX);
    let client = owner.client(ClientRole::External);
    let start = client.snapshot().unwrap().cursor;
    for _ in 0..3 {
        settle(&client);
    }
    let (lines, mut live) = replayed(client.resume(start, None).unwrap());
    assert_eq!(lines.len(), 3);
    assert!(lines.windows(2).all(|pair| pair[0].cursor < pair[1].cursor));
    let newest = live.cursor();
    assert!(lines[2].cursor <= newest);
    // A replayed line is the live line: same serialisation.
    let body: Value = serde_json::from_str(&lines[0].line).unwrap();
    assert_eq!(body["event"]["kind"], "result.settled");
    assert_eq!(body["event"]["cursor"], lines[0].cursor);
    settle(&client);
    let Some(Observation::Change(change)) = live.recv() else {
        panic!("the next change arrives live");
    };
    assert!(change.seq > newest);
    assert_eq!(
        json!({ "event": event_body(&change).unwrap() }).to_string(),
        client.resume(change.seq - 1, None).map(replayed).unwrap().0[0]
            .line
            .as_ref()
    );
    // after == newest replays nothing; after > newest lags.
    let newest = client.snapshot().unwrap().cursor;
    assert!(replayed(client.resume(newest, None).unwrap()).0.is_empty());
    assert!(matches!(
        client.resume(newest + 1, None).unwrap(),
        Resumed::Lagged { .. }
    ));
}
#[test]
fn tombstones_are_origin_scoped_and_guarded_fences_refuse() {
    let owner = runtime(5);
    let origin = owner.client(ClientRole::External);
    let foreign = owner.client(ClientRole::External);
    let receipt = origin.request(command()).unwrap();
    let id = receipt.command_id;
    let _ = receipt.reply.recv().unwrap();
    let foreign_cancel = foreign.cancel(id).unwrap().reply.recv().unwrap();
    assert!(matches!(
        foreign_cancel.outcome,
        RequestOutcome::Cancel(CancelOutcome::UnknownOrExpired { .. })
    ));
    let origin_cancel = origin.cancel(id).unwrap().reply.recv().unwrap();
    assert!(matches!(
        origin_cancel.outcome,
        RequestOutcome::Cancel(CancelOutcome::AlreadyTerminal { .. })
    ));
    let stale = origin
        .request(Request::Command(CommandRequest::Guarded {
            fence: TargetFence {
                graph_id: None,
                session_token: None,
                expected_revision: None,
                host_incarnation: 2,
                reads: None,
            },
            command: KernelCommand {
                provider_directory: None,
                connection: None,
                caller: None,
                operation: "test".into(),
                arguments: json!({}),
                persistence: None,
                cause: None,
            },
        }))
        .unwrap()
        .reply
        .recv()
        .unwrap();
    assert!(
        matches!(stale.outcome, RequestOutcome::Command(CommandOutcome::Refused { failure }) if failure.code == "host_incarnation_conflict")
    );
}
#[test]
fn owner_loss_keeps_control_and_command_reply_algebra() {
    let (command, reset) = {
        let owner = RuntimeOwner::start(
            ScriptAdapter,
            Arc::new(HoldExecutor),
            Box::new(QuietLifecycle),
            RuntimeConfig {
                command_capacity: 3,
                subscription_capacity: 1,
                subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
                terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
                control_poll_millis: 1,
                ring_events: DEFAULT_RING_EVENTS,
                ring_bytes: DEFAULT_RING_BYTES,
            },
        );
        let command = owner
            .client(ClientRole::External)
            .request(operation("pending"))
            .unwrap();
        let reset = owner.request_actor_reset().unwrap();
        (command, reset)
    };
    assert!(
        matches!(command.reply.recv().unwrap().outcome, RequestOutcome::Command(CommandOutcome::Uncertain { failure }) if failure.code == "owner_lost")
    );
    assert!(
        matches!(reset.reply.recv().unwrap().outcome, RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain { failure }) if failure.code == "owner_lost")
    );
}
#[test]
fn public_capacity_cancel_and_reset_paths_remain_live() {
    let owner = scripted(2, 1);
    let client = owner.client(ClientRole::External);
    let pending = client.request(operation("pending")).unwrap();
    let cancelled = client.cancel(pending.command_id).unwrap();
    assert!(matches!(
        pending.reply.recv().unwrap().outcome,
        RequestOutcome::Command(CommandOutcome::Unavailable { .. })
    ));
    assert!(matches!(
        cancelled.reply.recv().unwrap().outcome,
        RequestOutcome::Cancel(CancelOutcome::Suppressed { .. })
    ));
    let owner = runtime(3);
    assert!(matches!(
        owner
            .request_actor_reset()
            .unwrap()
            .reply
            .recv()
            .unwrap()
            .outcome,
        RequestOutcome::Lifecycle(LifecycleOutcome::Reset(_))
    ));
    assert!(matches!(
        owner
            .client(ClientRole::External)
            .request(command())
            .unwrap()
            .reply
            .recv()
            .unwrap()
            .outcome,
        RequestOutcome::Command(CommandOutcome::Succeeded { .. })
    ));
}
#[test]
fn terminal_tombstone_window_evicts_oldest_and_dropped_subscriber_never_blocks() {
    let owner = runtime(6);
    let client = owner.client(ClientRole::External);
    let first = client.request(command()).unwrap();
    let first_id = first.command_id;
    let _ = first.reply.recv().unwrap();
    let second = client.request(command()).unwrap();
    let _ = second.reply.recv().unwrap();
    let third = client.request(command()).unwrap();
    let third_id = third.command_id;
    let _ = third.reply.recv().unwrap();
    assert!(matches!(
        client
            .cancel(first_id)
            .unwrap()
            .reply
            .recv()
            .unwrap()
            .outcome,
        RequestOutcome::Cancel(CancelOutcome::UnknownOrExpired { .. })
    ));
    assert!(matches!(
        client
            .cancel(third_id)
            .unwrap()
            .reply
            .recv()
            .unwrap()
            .outcome,
        RequestOutcome::Cancel(CancelOutcome::AlreadyTerminal { .. })
    ));
    let dropped = client.subscribe().unwrap();
    drop(dropped);
    assert!(matches!(
        client
            .request(command())
            .unwrap()
            .reply
            .recv()
            .unwrap()
            .outcome,
        RequestOutcome::Command(CommandOutcome::Succeeded { .. })
    ));
}
struct PollingAdapter(bool);
impl DispatchAdapter for PollingAdapter {
    fn apply_shutdown_policy(
        &mut self,
        _: CommandId,
        _: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: json!(null),
            }),
            changes: vec![],
            shutdown_persistence: None,
        })
    }
    fn dispatch(
        &mut self,
        _: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: command.arguments,
            }),
            changes: vec![],
            shutdown_persistence: None,
        })
    }
    fn dispatch_guarded(
        &mut self,
        id: CommandId,
        _: TargetFence,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.dispatch(id, command)
    }
    fn complete_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: completion.result.unwrap_or(json!(null)),
            }),
            changes: vec![],
            shutdown_persistence: None,
        })
    }
    fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
        Ok(AdapterCancelReport {
            disposition: AdapterCancelDisposition::Suppressed,
            changes: vec![],
        })
    }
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
    fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        Ok(AdapterSnapshot {
            graphs: BTreeMap::new(),
            registry_generation: 0,
            jobs: vec![],
        })
    }
    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        Ok(vec![])
    }
}
#[test]
fn poll_driven_changes_are_captured_without_a_command_cause() {
    let owner = RuntimeOwner::start(
        PollingAdapter(false),
        Arc::new(HoldExecutor),
        Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
        RuntimeConfig {
            command_capacity: 2,
            subscription_capacity: 2,
            subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    let mut sub = owner.client(ClientRole::Tui).subscribe().unwrap();
    assert!(matches!(
        sub.recv(),
        Some(Observation::Change(change))
            if change.cause.is_none() && change.change.kind == ChangeKind::JobChanged
    ));
}
struct PolicyAdapter {
    seen: Arc<Mutex<Vec<(CommandId, ShutdownPolicy)>>>,
    final_calls: Arc<AtomicUsize>,
    result: Result<AdapterDisposition, DispatchFailure>,
}
impl DispatchAdapter for PolicyAdapter {
    fn apply_shutdown_policy(
        &mut self,
        id: CommandId,
        policy: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.seen.lock().unwrap().push((id, policy));
        self.result
            .clone()
            .map(|disposition| AdapterDispatchReport {
                disposition,
                changes: vec![change()],
                shutdown_persistence: Some(ShutdownPersistence::NotSaved),
            })
    }
    fn dispatch(
        &mut self,
        _: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: command.arguments,
            }),
            changes: vec![],
            shutdown_persistence: None,
        })
    }
    fn dispatch_guarded(
        &mut self,
        id: CommandId,
        _: TargetFence,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.dispatch(id, command)
    }
    fn complete_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: completion.result.unwrap_or(json!(null)),
            }),
            changes: vec![],
            shutdown_persistence: None,
        })
    }
    fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
        Ok(AdapterCancelReport {
            disposition: AdapterCancelDisposition::Suppressed,
            changes: vec![],
        })
    }
    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
        Ok(AdapterPollReport { changes: vec![] })
    }
    fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        Ok(AdapterSnapshot {
            graphs: BTreeMap::new(),
            registry_generation: 0,
            jobs: vec![],
        })
    }
    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        self.final_calls.fetch_add(1, Ordering::SeqCst);
        Ok(vec![])
    }
}
fn policy_owner(
    result: Result<AdapterDisposition, DispatchFailure>,
) -> (
    RuntimeOwner,
    Arc<Mutex<Vec<(CommandId, ShutdownPolicy)>>>,
    Arc<AtomicUsize>,
) {
    let seen = Arc::new(Mutex::new(vec![]));
    let final_calls = Arc::new(AtomicUsize::new(0));
    let owner = RuntimeOwner::start(
        PolicyAdapter {
            seen: seen.clone(),
            final_calls: final_calls.clone(),
            result,
        },
        Arc::new(Executor),
        Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
        RuntimeConfig {
            command_capacity: 4,
            subscription_capacity: 2,
            subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    (owner, seen, final_calls)
}
#[test]
fn immediate_policies_delegate_once_under_admitted_shutdown_identity() {
    for policy in [
        ShutdownPolicy::RequireClean,
        ShutdownPolicy::SaveTo("x".into()),
        ShutdownPolicy::Discard,
    ] {
        let (owner, seen, final_calls) = policy_owner(Ok(AdapterDisposition::Complete(
            CommandOutcome::Succeeded { value: json!(null) },
        )));
        let receipt = owner
            .request_shutdown(ShutdownRequest {
                policy: policy.clone(),
            })
            .unwrap();
        let id = receipt.command_id;
        assert!(matches!(
            receipt.reply.recv().unwrap().outcome,
            RequestOutcome::Lifecycle(LifecycleOutcome::Shutdown(_))
        ));
        assert_eq!(&*seen.lock().unwrap(), &vec![(id, policy)]);
        assert_eq!(final_calls.load(Ordering::SeqCst), 1);
    }
}
#[test]
fn policy_failure_preserves_live_owner_without_final_shutdown() {
    let (owner, seen, final_calls) =
        policy_owner(Ok(AdapterDisposition::Complete(CommandOutcome::Refused {
            failure: dispatch_failure("refused", "no"),
        })));
    let receipt = owner
        .request_shutdown(ShutdownRequest {
            policy: ShutdownPolicy::Discard,
        })
        .unwrap();
    assert!(matches!(
        receipt.reply.recv().unwrap().outcome,
        RequestOutcome::Lifecycle(LifecycleOutcome::Refused { .. })
    ));
    assert_eq!(seen.lock().unwrap().len(), 1);
    assert_eq!(final_calls.load(Ordering::SeqCst), 0);
    assert!(matches!(
        owner
            .client(ClientRole::External)
            .request(command())
            .unwrap()
            .reply
            .recv()
            .unwrap()
            .outcome,
        RequestOutcome::Command(CommandOutcome::Succeeded { .. })
    ));
    let (owner, seen, final_calls) = policy_owner(Err(dispatch_failure("lost", "ambiguous")));
    let receipt = owner
        .request_shutdown(ShutdownRequest {
            policy: ShutdownPolicy::Discard,
        })
        .unwrap();
    assert!(matches!(
        receipt.reply.recv().unwrap().outcome,
        RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain { .. })
    ));
    assert_eq!(seen.lock().unwrap().len(), 1);
    assert_eq!(final_calls.load(Ordering::SeqCst), 0);
    assert!(matches!(
        owner
            .client(ClientRole::External)
            .request(command())
            .unwrap()
            .reply
            .recv()
            .unwrap()
            .outcome,
        RequestOutcome::Command(CommandOutcome::Succeeded { .. })
    ));
}
struct PendingPolicyAdapter(Arc<AtomicUsize>);
impl DispatchAdapter for PendingPolicyAdapter {
    fn apply_shutdown_policy(
        &mut self,
        id: CommandId,
        _: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Pending(WorkRequest {
                work_id: Uuid::new_v4(),
                command_id: id,
                kind: "policy".into(),
                input: json!({}),
                fence: None,
            }),
            changes: vec![change()],
            shutdown_persistence: None,
        })
    }
    fn dispatch(
        &mut self,
        _: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: command.arguments,
            }),
            changes: vec![],
            shutdown_persistence: None,
        })
    }
    fn dispatch_guarded(
        &mut self,
        id: CommandId,
        _: TargetFence,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.dispatch(id, command)
    }
    fn complete_work(
        &mut self,
        _: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: json!("policy"),
            }),
            changes: vec![change()],
            shutdown_persistence: None,
        })
    }
    fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
        Ok(AdapterCancelReport {
            disposition: AdapterCancelDisposition::Suppressed,
            changes: vec![],
        })
    }
    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
        Ok(AdapterPollReport { changes: vec![] })
    }
    fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        Ok(AdapterSnapshot {
            graphs: BTreeMap::new(),
            registry_generation: 0,
            jobs: vec![],
        })
    }
    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        Ok(vec![])
    }
}
#[test]
fn pending_policy_uses_shutdown_identity_and_is_not_cancellable() {
    let calls = Arc::new(AtomicUsize::new(0));
    let owner = RuntimeOwner::start(
        PendingPolicyAdapter(calls.clone()),
        Arc::new(HoldExecutor),
        Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
        RuntimeConfig {
            command_capacity: 3,
            subscription_capacity: 2,
            subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    let receipt = owner
        .request_shutdown(ShutdownRequest {
            policy: ShutdownPolicy::Discard,
        })
        .unwrap();
    let cancellation = owner
        .client(ClientRole::Owner)
        .cancel(receipt.command_id)
        .unwrap()
        .reply
        .recv()
        .unwrap();
    assert!(
        matches!(cancellation.outcome, RequestOutcome::Cancel(CancelOutcome::Refused { failure, .. }) if failure.code == "target_not_cancellable")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}
struct CountingLifecycle {
    requests: Arc<Mutex<Vec<LifecycleRequest>>>,
    stops: Arc<AtomicUsize>,
}
impl LifecycleParticipant for CountingLifecycle {
    fn request(
        &mut self,
        request: LifecycleRequest,
        sender: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
    ) -> Result<(), LifecycleFailure> {
        if matches!(request, LifecycleRequest::Stop { .. }) {
            self.stops.fetch_add(1, Ordering::SeqCst);
        }
        let completion = match &request {
            LifecycleRequest::ResetActor => LifecycleCompletion::Reset(ActorResetReport {
                retired_generation: 0,
                active_generation: 1,
                settled: vec![],
                cancelled: vec![],
                uncertain: vec![],
            }),
            LifecycleRequest::Stop { .. } => LifecycleCompletion::Stopped(ParticipantStopped {
                retired_generation: 0,
                settled: vec![],
                cancelled: vec![],
                uncertain: vec![],
            }),
        };
        self.requests.lock().unwrap().push(request);
        sender.send(Ok(completion)).unwrap();
        Ok(())
    }
    fn join(self: Box<Self>) -> Result<(), LifecycleFailure> {
        Ok(())
    }
}
struct ManualExecutor {
    tx: crossbeam_channel::Sender<(WorkRequest, Sender<WorkCompletion>)>,
    fail_start: bool,
}
impl WorkExecutor for ManualExecutor {
    fn start(
        &self,
        work: WorkRequest,
        completion: Sender<WorkCompletion>,
    ) -> Result<(), ExecutorFailure> {
        if self.fail_start {
            return Err(ExecutorFailure {
                code: "executor_start_failed".into(),
                message: "executor refused to start".into(),
            });
        }
        let _ = self.tx.send((work, completion));
        Ok(())
    }
    fn cancel(&self, _: WorkId) -> Result<ExecutionCancel, ExecutorFailure> {
        Ok(ExecutionCancel::Requested)
    }
}
struct FailingExecutor;
impl WorkExecutor for FailingExecutor {
    fn start(&self, _: WorkRequest, _: Sender<WorkCompletion>) -> Result<(), ExecutorFailure> {
        Err(ExecutorFailure {
            code: "executor_start_failed".into(),
            message: "known pre-start failure".into(),
        })
    }
    fn cancel(&self, _: WorkId) -> Result<ExecutionCancel, ExecutorFailure> {
        Ok(ExecutionCancel::Requested)
    }
}
fn wait_subscriber_count(owner: &RuntimeOwner, expected: usize) {
    let start = std::time::Instant::now();
    while owner.test_subscriber_count() != expected {
        assert!(
            start.elapsed() < std::time::Duration::from_secs(2),
            "subscriber count did not reach {expected}"
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}
fn drain_subscription(sub: &mut Subscription) -> (Vec<Arc<ServiceChange>>, bool) {
    let mut changes = vec![];
    let mut closed = false;
    let start = std::time::Instant::now();
    while start.elapsed() < std::time::Duration::from_secs(2) {
        match sub.try_recv_now() {
            Some(Observation::Change(change)) => changes.push(change),
            Some(Observation::Closed { .. }) => {
                closed = true;
                break;
            }
            Some(Observation::Lagged { .. }) => {}
            None => {
                if closed {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(5));
                if start.elapsed() >= std::time::Duration::from_millis(400) && !changes.is_empty() {
                    break;
                }
            }
        }
    }
    (changes, closed)
}
struct SuccessPendingAdapter {
    seen: Arc<Mutex<Vec<(CommandId, ShutdownPolicy)>>>,
    policy_calls: Arc<AtomicUsize>,
    final_calls: Arc<AtomicUsize>,
}
impl DispatchAdapter for SuccessPendingAdapter {
    fn apply_shutdown_policy(
        &mut self,
        id: CommandId,
        policy: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.policy_calls.fetch_add(1, Ordering::SeqCst);
        self.seen.lock().unwrap().push((id, policy));
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Pending(WorkRequest {
                work_id: Uuid::new_v4(),
                command_id: id,
                kind: "policy".into(),
                input: json!({}),
                fence: None,
            }),
            changes: vec![change()],
            shutdown_persistence: None,
        })
    }
    fn dispatch(
        &mut self,
        id: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        if command.operation == "hold" {
            Ok(AdapterDispatchReport {
                disposition: AdapterDisposition::Pending(WorkRequest {
                    work_id: Uuid::new_v4(),
                    command_id: id,
                    kind: "held".into(),
                    input: command.arguments,
                    fence: None,
                }),
                changes: vec![],
                shutdown_persistence: None,
            })
        } else {
            Ok(AdapterDispatchReport {
                disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                    value: command.arguments,
                }),
                changes: vec![],
                shutdown_persistence: None,
            })
        }
    }
    fn dispatch_guarded(
        &mut self,
        id: CommandId,
        _: TargetFence,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.dispatch(id, command)
    }
    fn complete_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: completion.result.unwrap_or(json!(null)),
            }),
            changes: vec![change()],
            shutdown_persistence: Some(ShutdownPersistence::NotSaved),
        })
    }
    fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
        Ok(AdapterCancelReport {
            disposition: AdapterCancelDisposition::Suppressed,
            changes: vec![],
        })
    }
    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
        Ok(AdapterPollReport { changes: vec![] })
    }
    fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        Ok(AdapterSnapshot {
            graphs: BTreeMap::new(),
            registry_generation: 0,
            jobs: vec![],
        })
    }
    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        self.final_calls.fetch_add(1, Ordering::SeqCst);
        Ok(vec![])
    }
}
#[test]
fn pending_policy_success_sequences_caused_changes_then_single_teardown() {
    let seen = Arc::new(Mutex::new(vec![]));
    let policy_calls = Arc::new(AtomicUsize::new(0));
    let final_calls = Arc::new(AtomicUsize::new(0));
    let lifecycle_requests = Arc::new(Mutex::new(vec![]));
    let stops = Arc::new(AtomicUsize::new(0));
    let (manual_tx, manual_rx) =
        crossbeam_channel::unbounded::<(WorkRequest, Sender<WorkCompletion>)>();
    let owner = RuntimeOwner::start(
        SuccessPendingAdapter {
            seen: seen.clone(),
            policy_calls: policy_calls.clone(),
            final_calls: final_calls.clone(),
        },
        Arc::new(ManualExecutor {
            tx: manual_tx,
            fail_start: false,
        }),
        Box::new(CountingLifecycle {
            requests: lifecycle_requests.clone(),
            stops: stops.clone(),
        }),
        RuntimeConfig {
            command_capacity: 3,
            subscription_capacity: 8,
            subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(4).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    let mut sub = owner.client(ClientRole::Tui).subscribe().unwrap();
    let receipt = owner
        .request_shutdown(ShutdownRequest {
            policy: ShutdownPolicy::Discard,
        })
        .unwrap();
    let shutdown_id = receipt.command_id;
    // The receipt is admission; the owner applies the policy after it.
    let asked = std::time::Instant::now();
    while policy_calls.load(Ordering::SeqCst) == 0 {
        assert!(
            asked.elapsed() < std::time::Duration::from_secs(2),
            "the shutdown policy was not applied"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    assert_eq!(policy_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        &*seen.lock().unwrap(),
        &vec![(shutdown_id, ShutdownPolicy::Discard)]
    );
    let cancellation = owner
        .client(ClientRole::Owner)
        .cancel(shutdown_id)
        .unwrap()
        .reply
        .recv()
        .unwrap();
    assert!(
        matches!(cancellation.outcome, RequestOutcome::Cancel(CancelOutcome::Refused { failure, .. }) if failure.code == "target_not_cancellable")
    );
    let client = owner.client(ClientRole::External);
    let hold1 = client.request(operation("hold")).unwrap();
    let hold2 = client.request(operation("hold")).unwrap();
    let full = client.request(operation("hold"));
    assert!(
        matches!(&full, Err(refusal) if refusal.code == "command_capacity"),
        "pending shutdown plus two holds must exhaust capacity 3"
    );
    let mut shutdown_sender = None;
    let start = std::time::Instant::now();
    while shutdown_sender.is_none() {
        assert!(
            start.elapsed() < std::time::Duration::from_secs(2),
            "shutdown work was not started"
        );
        match manual_rx.recv_timeout(std::time::Duration::from_millis(50)) {
            Ok((work, sender)) => {
                if work.command_id == shutdown_id {
                    shutdown_sender = Some((work, sender));
                }
            }
            Err(_) => {}
        }
    }
    let (work, sender) = shutdown_sender.unwrap();
    sender
        .send(WorkCompletion {
            work_id: work.work_id,
            command_id: shutdown_id,
            result: Ok(json!("saved")),
        })
        .unwrap();
    let reply = receipt.reply.recv().unwrap();
    let (admitted, terminal) = (reply.admitted_seq, reply.terminal_seq);
    assert!(matches!(
        reply.outcome,
        RequestOutcome::Lifecycle(LifecycleOutcome::Shutdown(_))
    ));
    assert!(admitted < terminal);
    for receipt in [hold1, hold2] {
        assert!(matches!(
            receipt.reply.recv().unwrap().outcome,
            RequestOutcome::Command(CommandOutcome::Unavailable { .. })
        ));
    }
    let (changes, closed) = drain_subscription(&mut sub);
    let caused: Vec<_> = changes
        .iter()
        .filter(|change| change.cause == Some(shutdown_id))
        .collect();
    assert!(
        caused.len() >= 2,
        "expected apply plus completion policy changes with shutdown cause"
    );
    for change in &caused {
        assert!(
            admitted < change.seq && change.seq <= terminal,
            "caused change must precede lifecycle reply"
        );
    }
    assert!(closed, "successful shutdown must broadcast Closed");
    assert_eq!(stops.load(Ordering::SeqCst), 1);
    assert_eq!(
        lifecycle_requests.lock().unwrap().len(),
        1,
        "exactly one participant request (Stop)"
    );
    assert_eq!(final_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        policy_calls.load(Ordering::SeqCst),
        1,
        "policy must not be reapplied by final teardown"
    );
}
struct SimplePendingAdapter {
    seen: Arc<Mutex<Vec<(CommandId, ShutdownPolicy)>>>,
    policy_calls: Arc<AtomicUsize>,
    final_calls: Arc<AtomicUsize>,
}
impl DispatchAdapter for SimplePendingAdapter {
    fn apply_shutdown_policy(
        &mut self,
        id: CommandId,
        policy: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.policy_calls.fetch_add(1, Ordering::SeqCst);
        self.seen.lock().unwrap().push((id, policy));
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Pending(WorkRequest {
                work_id: Uuid::new_v4(),
                command_id: id,
                kind: "policy".into(),
                input: json!({}),
                fence: None,
            }),
            changes: vec![change()],
            shutdown_persistence: None,
        })
    }
    fn dispatch(
        &mut self,
        _: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: command.arguments,
            }),
            changes: vec![],
            shutdown_persistence: None,
        })
    }
    fn dispatch_guarded(
        &mut self,
        id: CommandId,
        _: TargetFence,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.dispatch(id, command)
    }
    fn complete_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: completion.result.unwrap_or(json!(null)),
            }),
            changes: vec![change()],
            shutdown_persistence: None,
        })
    }
    fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
        Ok(AdapterCancelReport {
            disposition: AdapterCancelDisposition::Suppressed,
            changes: vec![],
        })
    }
    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
        Ok(AdapterPollReport { changes: vec![] })
    }
    fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        Ok(AdapterSnapshot {
            graphs: BTreeMap::new(),
            registry_generation: 0,
            jobs: vec![],
        })
    }
    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        self.final_calls.fetch_add(1, Ordering::SeqCst);
        Ok(vec![])
    }
}
#[test]
fn pending_policy_executor_start_failure_is_unavailable_without_teardown() {
    let seen = Arc::new(Mutex::new(vec![]));
    let policy_calls = Arc::new(AtomicUsize::new(0));
    let final_calls = Arc::new(AtomicUsize::new(0));
    let stops = Arc::new(AtomicUsize::new(0));
    let owner = RuntimeOwner::start(
        SimplePendingAdapter {
            seen: seen.clone(),
            policy_calls: policy_calls.clone(),
            final_calls: final_calls.clone(),
        },
        Arc::new(FailingExecutor),
        Box::new(CountingLifecycle {
            requests: Arc::new(Mutex::new(vec![])),
            stops: stops.clone(),
        }),
        RuntimeConfig {
            command_capacity: 3,
            subscription_capacity: 2,
            subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    let receipt = owner
        .request_shutdown(ShutdownRequest {
            policy: ShutdownPolicy::Discard,
        })
        .unwrap();
    let reply = receipt.reply.recv().unwrap();
    assert!(matches!(
        reply.outcome,
        RequestOutcome::Lifecycle(LifecycleOutcome::Unavailable { .. })
    ));
    assert_eq!(policy_calls.load(Ordering::SeqCst), 1);
    assert_eq!(stops.load(Ordering::SeqCst), 0);
    assert_eq!(final_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        owner
            .client(ClientRole::External)
            .snapshot()
            .unwrap()
            .availability,
        Availability::Running
    );
    assert!(matches!(
        owner
            .client(ClientRole::External)
            .request(command())
            .unwrap()
            .reply
            .recv()
            .unwrap()
            .outcome,
        RequestOutcome::Command(CommandOutcome::Succeeded { .. })
    ));
}
struct AmbiguousCompleteAdapter {
    policy_calls: Arc<AtomicUsize>,
    final_calls: Arc<AtomicUsize>,
    mode: &'static str,
}
impl DispatchAdapter for AmbiguousCompleteAdapter {
    fn apply_shutdown_policy(
        &mut self,
        id: CommandId,
        _: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.policy_calls.fetch_add(1, Ordering::SeqCst);
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Pending(WorkRequest {
                work_id: Uuid::new_v4(),
                command_id: id,
                kind: "policy".into(),
                input: json!({}),
                fence: None,
            }),
            changes: vec![change()],
            shutdown_persistence: None,
        })
    }
    fn dispatch(
        &mut self,
        _: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: command.arguments,
            }),
            changes: vec![],
            shutdown_persistence: None,
        })
    }
    fn dispatch_guarded(
        &mut self,
        id: CommandId,
        _: TargetFence,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.dispatch(id, command)
    }
    fn complete_work(
        &mut self,
        _: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        if self.mode == "error" {
            Err(dispatch_failure("ambiguous", "completion lost"))
        } else {
            Ok(AdapterDispatchReport {
                disposition: AdapterDisposition::Pending(WorkRequest {
                    work_id: Uuid::new_v4(),
                    command_id: Uuid::new_v4(),
                    kind: "again".into(),
                    input: json!({}),
                    fence: None,
                }),
                changes: vec![],
                shutdown_persistence: None,
            })
        }
    }
    fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
        Ok(AdapterCancelReport {
            disposition: AdapterCancelDisposition::Suppressed,
            changes: vec![],
        })
    }
    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
        Ok(AdapterPollReport { changes: vec![] })
    }
    fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        Ok(AdapterSnapshot {
            graphs: BTreeMap::new(),
            registry_generation: 0,
            jobs: vec![],
        })
    }
    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        self.final_calls.fetch_add(1, Ordering::SeqCst);
        Ok(vec![])
    }
}
#[test]
fn pending_policy_adapter_error_is_uncertain_without_teardown() {
    let policy_calls = Arc::new(AtomicUsize::new(0));
    let final_calls = Arc::new(AtomicUsize::new(0));
    let stops = Arc::new(AtomicUsize::new(0));
    let (manual_tx, manual_rx) =
        crossbeam_channel::unbounded::<(WorkRequest, Sender<WorkCompletion>)>();
    let owner = RuntimeOwner::start(
        AmbiguousCompleteAdapter {
            policy_calls: policy_calls.clone(),
            final_calls: final_calls.clone(),
            mode: "error",
        },
        Arc::new(ManualExecutor {
            tx: manual_tx,
            fail_start: false,
        }),
        Box::new(CountingLifecycle {
            requests: Arc::new(Mutex::new(vec![])),
            stops: stops.clone(),
        }),
        RuntimeConfig {
            command_capacity: 3,
            subscription_capacity: 2,
            subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    let receipt = owner
        .request_shutdown(ShutdownRequest {
            policy: ShutdownPolicy::Discard,
        })
        .unwrap();
    let shutdown_id = receipt.command_id;
    let (work, sender) = manual_rx
        .recv_timeout(std::time::Duration::from_secs(2))
        .expect("pending policy work must start");
    assert_eq!(work.command_id, shutdown_id);
    sender
        .send(WorkCompletion {
            work_id: work.work_id,
            command_id: shutdown_id,
            result: Ok(json!("done")),
        })
        .unwrap();
    let reply = receipt.reply.recv().unwrap();
    assert!(
        matches!(
            reply.outcome,
            RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain { .. })
        ),
        "post-accept adapter ambiguity must be Uncertain, not fabricated success"
    );
    assert_eq!(stops.load(Ordering::SeqCst), 0);
    assert_eq!(final_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        owner
            .client(ClientRole::External)
            .snapshot()
            .unwrap()
            .availability,
        Availability::Running
    );
    assert!(matches!(
        owner
            .client(ClientRole::External)
            .request(command())
            .unwrap()
            .reply
            .recv()
            .unwrap()
            .outcome,
        RequestOutcome::Command(CommandOutcome::Succeeded { .. })
    ));
}
#[test]
fn pending_policy_second_pending_is_uncertain_without_teardown() {
    let policy_calls = Arc::new(AtomicUsize::new(0));
    let final_calls = Arc::new(AtomicUsize::new(0));
    let stops = Arc::new(AtomicUsize::new(0));
    let (manual_tx, manual_rx) =
        crossbeam_channel::unbounded::<(WorkRequest, Sender<WorkCompletion>)>();
    let owner = RuntimeOwner::start(
        AmbiguousCompleteAdapter {
            policy_calls: policy_calls.clone(),
            final_calls: final_calls.clone(),
            mode: "pending",
        },
        Arc::new(ManualExecutor {
            tx: manual_tx,
            fail_start: false,
        }),
        Box::new(CountingLifecycle {
            requests: Arc::new(Mutex::new(vec![])),
            stops: stops.clone(),
        }),
        RuntimeConfig {
            command_capacity: 3,
            subscription_capacity: 2,
            subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    let receipt = owner
        .request_shutdown(ShutdownRequest {
            policy: ShutdownPolicy::Discard,
        })
        .unwrap();
    let shutdown_id = receipt.command_id;
    let (work, sender) = manual_rx
        .recv_timeout(std::time::Duration::from_secs(2))
        .expect("pending policy work must start");
    assert_eq!(work.command_id, shutdown_id);
    sender
        .send(WorkCompletion {
            work_id: work.work_id,
            command_id: shutdown_id,
            result: Ok(json!("done")),
        })
        .unwrap();
    let reply = receipt.reply.recv().unwrap();
    assert!(matches!(
        reply.outcome,
        RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain { failure })
        if failure.code == "shutdown_policy_pending_twice"
    ));
    assert_eq!(stops.load(Ordering::SeqCst), 0);
    assert_eq!(final_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        owner
            .client(ClientRole::External)
            .snapshot()
            .unwrap()
            .availability,
        Availability::Running
    );
}
#[test]
fn immediate_complete_unavailable_and_uncertain_are_truthful_without_teardown() {
    for (outcome, expected) in [
        (
            CommandOutcome::Unavailable {
                failure: dispatch_failure("busy", "not ready"),
            },
            "Unavailable",
        ),
        (
            CommandOutcome::Uncertain {
                failure: dispatch_failure("lost", "ambiguous"),
            },
            "Uncertain",
        ),
    ] {
        let (owner, seen, final_calls) = policy_owner(Ok(AdapterDisposition::Complete(outcome)));
        let receipt = owner
            .request_shutdown(ShutdownRequest {
                policy: ShutdownPolicy::Discard,
            })
            .unwrap();
        let reply = receipt.reply.recv().unwrap();
        assert!(
            matches!(&reply.outcome, RequestOutcome::Lifecycle(outcome)
                if format!("{outcome:?}").contains(expected)),
            "expected immediate {expected}"
        );
        assert_eq!(seen.lock().unwrap().len(), 1);
        assert_eq!(final_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            owner
                .client(ClientRole::External)
                .snapshot()
                .unwrap()
                .availability,
            Availability::Running,
            "failed policy must leave availability truthful"
        );
        assert!(matches!(
            owner
                .client(ClientRole::External)
                .request(command())
                .unwrap()
                .reply
                .recv()
                .unwrap()
                .outcome,
            RequestOutcome::Command(CommandOutcome::Succeeded { .. })
        ));
    }
}
struct AttestingAdapter {
    attestation: Option<ShutdownPersistence>,
    final_calls: Arc<AtomicUsize>,
}
impl DispatchAdapter for AttestingAdapter {
    fn apply_shutdown_policy(
        &mut self,
        _: CommandId,
        _: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: json!(null),
            }),
            changes: vec![change()],
            shutdown_persistence: self.attestation.clone(),
        })
    }
    fn dispatch(
        &mut self,
        _: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: command.arguments,
            }),
            changes: vec![],
            shutdown_persistence: None,
        })
    }
    fn dispatch_guarded(
        &mut self,
        id: CommandId,
        _: TargetFence,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.dispatch(id, command)
    }
    fn complete_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: completion.result.unwrap_or(json!(null)),
            }),
            changes: vec![],
            shutdown_persistence: None,
        })
    }
    fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
        Ok(AdapterCancelReport {
            disposition: AdapterCancelDisposition::Suppressed,
            changes: vec![],
        })
    }
    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
        Ok(AdapterPollReport { changes: vec![] })
    }
    fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        Ok(AdapterSnapshot {
            graphs: BTreeMap::new(),
            registry_generation: 0,
            jobs: vec![],
        })
    }
    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        self.final_calls.fetch_add(1, Ordering::SeqCst);
        Ok(vec![])
    }
}
fn attesting_owner(
    attestation: Option<ShutdownPersistence>,
) -> (RuntimeOwner, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let final_calls = Arc::new(AtomicUsize::new(0));
    let stops = Arc::new(AtomicUsize::new(0));
    let owner = RuntimeOwner::start(
        AttestingAdapter {
            attestation,
            final_calls: final_calls.clone(),
        },
        Arc::new(Executor),
        Box::new(CountingLifecycle {
            requests: Arc::new(Mutex::new(vec![])),
            stops: stops.clone(),
        }),
        RuntimeConfig {
            command_capacity: 3,
            subscription_capacity: 2,
            subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    (owner, final_calls, stops)
}
#[test]
fn shutdown_saved_attestation_derives_saved_flag() {
    let (owner, final_calls, stops) = attesting_owner(Some(ShutdownPersistence::Saved {
        destination: "workspace.cardo.json".into(),
        revision: 7,
    }));
    let reply = owner
        .request_shutdown(ShutdownRequest {
            policy: ShutdownPolicy::SaveTo("workspace.cardo.json".into()),
        })
        .unwrap()
        .reply
        .recv()
        .unwrap();
    assert!(
        matches!(&reply.outcome, RequestOutcome::Lifecycle(LifecycleOutcome::Shutdown(report)) if report.saved),
        "Saved attestation must derive saved=true"
    );
    assert_eq!(stops.load(Ordering::SeqCst), 1);
    assert_eq!(final_calls.load(Ordering::SeqCst), 1);
    let (owner, final_calls, stops) = attesting_owner(Some(ShutdownPersistence::NotSaved));
    let reply = owner
        .request_shutdown(ShutdownRequest {
            policy: ShutdownPolicy::Discard,
        })
        .unwrap()
        .reply
        .recv()
        .unwrap();
    assert!(
        matches!(&reply.outcome, RequestOutcome::Lifecycle(LifecycleOutcome::Shutdown(report)) if !report.saved),
        "NotSaved attestation must derive saved=false"
    );
    assert_eq!(stops.load(Ordering::SeqCst), 1);
    assert_eq!(final_calls.load(Ordering::SeqCst), 1);
}
#[test]
fn shutdown_success_without_attestation_is_uncertain() {
    let (owner, final_calls, stops) = attesting_owner(None);
    let reply = owner
        .request_shutdown(ShutdownRequest {
            policy: ShutdownPolicy::Discard,
        })
        .unwrap()
        .reply
        .recv()
        .unwrap();
    assert!(
        matches!(
            &reply.outcome,
            RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain { failure })
            if failure.code == "shutdown_unattested"
        ),
        "apparent success without attestation must be Uncertain"
    );
    assert_eq!(stops.load(Ordering::SeqCst), 0);
    assert_eq!(final_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        owner
            .client(ClientRole::External)
            .snapshot()
            .unwrap()
            .availability,
        Availability::Running
    );
    assert!(matches!(
        owner
            .client(ClientRole::External)
            .request(command())
            .unwrap()
            .reply
            .recv()
            .unwrap()
            .outcome,
        RequestOutcome::Command(CommandOutcome::Succeeded { .. })
    ));
}
#[test]
fn pending_terminal_saved_attestation_sets_saved_flag() {
    let (manual_tx, manual_rx) =
        crossbeam_channel::unbounded::<(WorkRequest, Sender<WorkCompletion>)>();
    let final_calls = Arc::new(AtomicUsize::new(0));
    let stops = Arc::new(AtomicUsize::new(0));
    let owner = RuntimeOwner::start(
        PendingSavedAdapter {
            final_calls: final_calls.clone(),
        },
        Arc::new(ManualExecutor {
            tx: manual_tx,
            fail_start: false,
        }),
        Box::new(CountingLifecycle {
            requests: Arc::new(Mutex::new(vec![])),
            stops: stops.clone(),
        }),
        RuntimeConfig {
            command_capacity: 3,
            subscription_capacity: 2,
            subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    let receipt = owner
        .request_shutdown(ShutdownRequest {
            policy: ShutdownPolicy::SaveTo("workspace.cardo.json".into()),
        })
        .unwrap();
    let shutdown_id = receipt.command_id;
    let (work, sender) = manual_rx
        .recv_timeout(std::time::Duration::from_secs(2))
        .expect("pending policy work must start");
    assert_eq!(work.command_id, shutdown_id);
    sender
        .send(WorkCompletion {
            work_id: work.work_id,
            command_id: shutdown_id,
            result: Ok(json!("saved")),
        })
        .unwrap();
    let reply = receipt.reply.recv().unwrap();
    assert!(
        matches!(&reply.outcome, RequestOutcome::Lifecycle(LifecycleOutcome::Shutdown(report)) if report.saved),
        "terminal Saved attestation must derive saved=true"
    );
    assert_eq!(stops.load(Ordering::SeqCst), 1);
    assert_eq!(final_calls.load(Ordering::SeqCst), 1);
}
struct PendingSavedAdapter {
    final_calls: Arc<AtomicUsize>,
}
impl DispatchAdapter for PendingSavedAdapter {
    fn apply_shutdown_policy(
        &mut self,
        id: CommandId,
        _: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Pending(WorkRequest {
                work_id: Uuid::new_v4(),
                command_id: id,
                kind: "policy".into(),
                input: json!({}),
                fence: None,
            }),
            changes: vec![change()],
            shutdown_persistence: None,
        })
    }
    fn dispatch(
        &mut self,
        _: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: command.arguments,
            }),
            changes: vec![],
            shutdown_persistence: None,
        })
    }
    fn dispatch_guarded(
        &mut self,
        id: CommandId,
        _: TargetFence,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.dispatch(id, command)
    }
    fn complete_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: completion.result.unwrap_or(json!(null)),
            }),
            changes: vec![change()],
            shutdown_persistence: Some(ShutdownPersistence::Saved {
                destination: "workspace.cardo.json".into(),
                revision: 9,
            }),
        })
    }
    fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
        Ok(AdapterCancelReport {
            disposition: AdapterCancelDisposition::Suppressed,
            changes: vec![],
        })
    }
    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
        Ok(AdapterPollReport { changes: vec![] })
    }
    fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        Ok(AdapterSnapshot {
            graphs: BTreeMap::new(),
            registry_generation: 0,
            jobs: vec![],
        })
    }
    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        self.final_calls.fetch_add(1, Ordering::SeqCst);
        Ok(vec![])
    }
}
#[test]
fn dropped_subscription_registry_removal_allows_later_work() {
    let owner = RuntimeOwner::start(
        ScriptAdapter,
        Arc::new(HoldExecutor),
        Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
        RuntimeConfig {
            command_capacity: 4,
            subscription_capacity: 4,
            subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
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
struct OrdinaryCauseAdapter;
impl DispatchAdapter for OrdinaryCauseAdapter {
    fn apply_shutdown_policy(
        &mut self,
        _: CommandId,
        _: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: json!(null),
            }),
            changes: vec![],
            shutdown_persistence: None,
        })
    }
    fn dispatch(
        &mut self,
        id: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        if command.operation == "hold_cause" {
            Ok(AdapterDispatchReport {
                disposition: AdapterDisposition::Pending(WorkRequest {
                    work_id: Uuid::new_v4(),
                    command_id: id,
                    kind: "held".into(),
                    input: command.arguments,
                    fence: None,
                }),
                changes: vec![change()],
                shutdown_persistence: None,
            })
        } else {
            Ok(AdapterDispatchReport {
                disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                    value: command.arguments,
                }),
                changes: vec![],
                shutdown_persistence: None,
            })
        }
    }
    fn dispatch_guarded(
        &mut self,
        id: CommandId,
        _: TargetFence,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.dispatch(id, command)
    }
    fn complete_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: completion.result.unwrap_or(json!(null)),
            }),
            changes: vec![change()],
            shutdown_persistence: None,
        })
    }
    fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
        Ok(AdapterCancelReport {
            disposition: AdapterCancelDisposition::Suppressed,
            changes: vec![],
        })
    }
    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
        Ok(AdapterPollReport { changes: vec![] })
    }
    fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        Ok(AdapterSnapshot {
            graphs: BTreeMap::new(),
            registry_generation: 0,
            jobs: vec![],
        })
    }
    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        Ok(vec![])
    }
}
#[test]
fn ordinary_pending_completion_carries_cause_before_terminal_reply() {
    let (manual_tx, manual_rx) =
        crossbeam_channel::unbounded::<(WorkRequest, Sender<WorkCompletion>)>();
    let owner = RuntimeOwner::start(
        OrdinaryCauseAdapter,
        Arc::new(ManualExecutor {
            tx: manual_tx,
            fail_start: false,
        }),
        Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
        RuntimeConfig {
            command_capacity: 3,
            subscription_capacity: 8,
            subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    let mut sub = owner.client(ClientRole::Tui).subscribe().unwrap();
    let receipt = owner
        .client(ClientRole::External)
        .request(operation("hold_cause"))
        .unwrap();
    let id = receipt.command_id;
    let (work, sender) = manual_rx
        .recv_timeout(std::time::Duration::from_secs(2))
        .expect("ordinary work must start");
    assert_eq!(work.command_id, id);
    sender
        .send(WorkCompletion {
            work_id: work.work_id,
            command_id: id,
            result: Ok(json!("done")),
        })
        .unwrap();
    let reply = receipt.reply.recv().unwrap();
    assert!(matches!(
        reply.outcome,
        RequestOutcome::Command(CommandOutcome::Succeeded { .. })
    ));
    let (changes, _) = drain_subscription(&mut sub);
    let caused: Vec<_> = changes
        .iter()
        .filter(|change| change.cause == Some(id))
        .collect();
    assert!(
        caused.len() >= 2,
        "dispatch plus completion must both carry the originating command cause"
    );
    for change in &caused {
        assert!(reply.admitted_seq < change.seq && change.seq <= reply.terminal_seq);
    }
    let settled = caused
        .iter()
        .find(|change| change.change.kind == ChangeKind::ResultSettled)
        .expect("settled capture");
    assert_eq!(
        settled.change.detail,
        serde_json::to_value(&reply.outcome).ok()
    );
    assert!(settled.seq < reply.terminal_seq);
}

mod owner_wake;

#[test]
fn registry_inspection_default_bypasses_admission_without_advancing_cursor() {
    let owner = runtime(1);
    let client = owner.client(ClientRole::External);
    let before = client.snapshot().unwrap().cursor;
    let permit = client.capacity.acquire().unwrap();
    assert!(client.capacity.acquire().is_none());
    assert!(client.inspect_registry().unwrap().is_none());
    assert_eq!(client.snapshot().unwrap().cursor, before);
    drop(permit);
    owner.join().unwrap();
    assert_eq!(
        client.inspect_registry().unwrap_err().code,
        "owner_unavailable"
    );
}

/// Holds the owner inside one dispatch until the test opens the gate, so
/// the owner's input queue can be filled deterministically.
struct GatedAdapter {
    entered: Sender<()>,
    gate: Receiver<()>,
}
impl DispatchAdapter for GatedAdapter {
    fn apply_shutdown_policy(
        &mut self,
        id: CommandId,
        policy: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Adapter::default().apply_shutdown_policy(id, policy)
    }
    fn dispatch(
        &mut self,
        id: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let _ = self.entered.send(());
        let _ = self.gate.recv();
        Adapter::default().dispatch(id, command)
    }
    fn dispatch_guarded(
        &mut self,
        id: CommandId,
        _: TargetFence,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.dispatch(id, command)
    }
    fn complete_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Adapter::default().complete_work(completion)
    }
    fn cancel_work(&mut self, work: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
        Adapter::default().cancel_work(work)
    }
    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
        Ok(AdapterPollReport { changes: vec![] })
    }
    fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        Adapter::default().snapshot()
    }
    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        Ok(vec![])
    }
}
#[test]
fn a_full_owner_queue_refuses_subscribe_and_resume_as_capacity_not_stopped() {
    let (entered_tx, entered) = crossbeam_channel::bounded(1);
    let (open, gate) = crossbeam_channel::bounded(0);
    let owner = RuntimeOwner::start(
        GatedAdapter {
            entered: entered_tx,
            gate,
        },
        Arc::new(Executor),
        Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
        RuntimeConfig {
            command_capacity: 1,
            subscription_capacity: 8,
            subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    let client = owner.client(ClientRole::External);
    // The owner takes one command and is held inside its dispatch.
    let held = client.request(command()).unwrap();
    entered.recv().unwrap();
    // A waiting subscribe fills the one-slot input queue.
    let waiting = {
        let client = client.clone();
        std::thread::spawn(move || client.subscribe().map(|_| ()))
    };
    while client.sender.is_empty() {
        std::thread::yield_now();
    }
    let full = client
        .subscribe()
        .err()
        .expect("subscribe on a full queue refuses");
    assert_eq!(full.code, "command_capacity", "{full:?}");
    let full = client
        .resume(0, None)
        .err()
        .expect("resume on a full queue refuses");
    assert_eq!(full.code, "command_capacity", "{full:?}");
    // The owner was never stopped: once released, it serves both.
    open.send(()).unwrap();
    held.reply.recv().unwrap();
    waiting.join().unwrap().unwrap();
    assert!(client.subscribe().is_ok());
}
