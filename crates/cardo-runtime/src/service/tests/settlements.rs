use super::*;

fn ringed(ring_events: usize, ring_bytes: usize) -> RuntimeOwner {
    RuntimeOwner::start(
        ScriptAdapter,
        Arc::new(HoldExecutor),
        Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
        RuntimeConfig {
            ring_events,
            ring_bytes,
            ..test_config(4, 64)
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
fn a_settlement_replays_the_live_bytes_and_precedes_its_reply() {
    let owner = ringed(64, usize::MAX);
    let client = owner.client(ClientRole::External);
    let payload: Value = serde_json::from_str(
        r#"{"nested":{"float":1.25e-6,"list":[-0.0,9007199254740993,null,{"message":"quote: \""}]}}"#,
    )
    .unwrap();
    let request = || {
        client
            .request(Request::Command(CommandRequest::Unguarded(KernelCommand {
                arguments: payload.clone(),
                operation: "test".into(),
                provider_directory: None,
                connection: None,
                caller: None,
                persistence: None,
                cause: None,
            })))
            .unwrap()
            .reply
            .recv()
            .unwrap()
    };

    // Retain the first settlement before any live subscriber exists.
    let first = request();
    let (lines, live) = replayed(client.resume(first.admitted_seq, None).unwrap());
    let [line] = &lines[..] else {
        panic!("one settlement")
    };
    assert!(first.admitted_seq < line.cursor && line.cursor < first.terminal_seq);
    assert_eq!(
        serde_json::from_str::<Value>(&line.line).unwrap()["event"]["detail"],
        serde_json::to_value(&first.outcome).unwrap()
    );

    let second = request();
    let Observation::Change(change) = live.receiver().try_recv().unwrap().observation else {
        panic!("settlement must already be queued when the reply is received");
    };
    assert_eq!(change.cause, Some(second.command_id));
    assert!(second.admitted_seq < change.seq && change.seq < second.terminal_seq);
    assert_eq!(
        change.change.detail,
        serde_json::to_value(&second.outcome).ok()
    );
    let (replayed, _) = replayed(client.resume(second.admitted_seq, None).unwrap());
    assert_eq!(replayed.len(), 1);
    assert_eq!(replayed[0].cursor, change.seq);
    assert_eq!(
        replayed[0].line.as_ref(),
        json!({"event": event_body(&change).unwrap()}).to_string()
    );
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

struct OrdinaryCauseAdapter;
impl fixture::FixtureAdapter for OrdinaryCauseAdapter {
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
        test_config(3, 8),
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

/// Answers by operation: `read` and `read.keyed` succeed unfenced,
/// `read.fenced` with a fence, `read.refused` refuses, `write` succeeds.
/// Every `read*` is advertised as a read; `read.keyed` is keyed on `key`.
#[derive(Default)]
struct Classified {
    dispatched: Arc<AtomicUsize>,
}
impl DispatchAdapter for Classified {
    fn reads(&mut self, command: &KernelCommand) -> bool {
        command.operation.starts_with("read")
    }
    fn idempotency(&self, command: &KernelCommand) -> Option<IdempotencyKey> {
        (command.operation == "read.keyed").then(|| IdempotencyKey {
            scope: command.operation.clone(),
            key: command.arguments["key"].as_str().expect("key").into(),
            horizon: std::time::Duration::from_secs(60),
        })
    }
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
        self.dispatched.fetch_add(1, Ordering::SeqCst);
        let value = command.arguments;
        let outcome = match command.operation.as_str() {
            "read.refused" => return Err(dispatch_failure("refused_read", "the read refuses")),
            "read.fenced" => CommandOutcome::Read {
                value,
                fence: cardo_core::WholeGraphFence {
                    graph_id: "g".into(),
                    session: "s".into(),
                    revision: 7,
                },
            },
            _ => CommandOutcome::Succeeded { value },
        };
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(outcome),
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
        unreachable!("no pending work")
    }
    fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
        unreachable!("no pending work")
    }
    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
        Ok(AdapterPollReport { changes: vec![] })
    }
    fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        Ok(AdapterSnapshot {
            graphs: Default::default(),
            registry_generation: 0,
            jobs: vec![],
        })
    }
    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        Ok(vec![])
    }
}

#[test]
fn a_successful_read_settles_with_its_status_and_no_result() {
    let adapter = Classified::default();
    let dispatched = adapter.dispatched.clone();
    let owner = RuntimeOwner::start(
        adapter,
        Arc::new(HoldExecutor),
        Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
        RuntimeConfig {
            terminal_tombstone_capacity: NonZeroUsize::new(8).unwrap(),
            ring_events: 64,
            ring_bytes: usize::MAX,
            ..test_config(4, 64)
        },
    );
    let client = owner.client(ClientRole::External);
    let live = client.subscribe().unwrap();
    let request = |operation: &str, arguments: Value| {
        client
            .request(Request::Command(CommandRequest::Unguarded(KernelCommand {
                arguments,
                operation: operation.into(),
                provider_directory: None,
                connection: None,
                caller: None,
                persistence: None,
                cause: None,
            })))
            .unwrap()
            .reply
            .recv()
            .unwrap()
    };
    // Each settlement as the in-process subscriber sees it, checked against
    // the replayed ring line, which must be the same bytes as the live one.
    let settled = |reply: &CorrelatedReply| {
        let Observation::Change(change) = live.receiver().try_recv().unwrap().observation else {
            panic!("settlement is queued before the reply");
        };
        assert_eq!(change.cause, Some(reply.command_id));
        let (lines, _) = replayed(client.resume(reply.admitted_seq, None).unwrap());
        let [line] = &lines[..] else {
            panic!("one settlement")
        };
        assert_eq!(
            line.line.as_ref(),
            json!({"event": event_body(&change).unwrap()}).to_string()
        );
        change.change.detail.clone().expect("settlement detail")
    };
    let result = json!({"rows": [1, 2, 3]});

    let read = request("read", result.clone());
    assert_eq!(
        read.outcome,
        RequestOutcome::Command(CommandOutcome::Succeeded {
            value: result.clone()
        })
    );
    assert_eq!(settled(&read), json!({"Command": {"Succeeded": {}}}));

    let fenced = request("read.fenced", result.clone());
    assert!(
        matches!(&fenced.outcome, RequestOutcome::Command(CommandOutcome::Read { value, .. }) if *value == result)
    );
    assert_eq!(
        settled(&fenced),
        json!({"Command": {"Read": {"fence": {"document_id": "g", "session": "s", "revision": 7}}}})
    );

    // A null result is omitted too, not left as null.
    let null = request("read", Value::Null);
    assert_eq!(settled(&null), json!({"Command": {"Succeeded": {}}}));

    let write = request("write", result.clone());
    assert_eq!(
        settled(&write),
        json!({"Command": {"Succeeded": {"value": result}}})
    );

    let refused = request("read.refused", json!({}));
    assert_eq!(
        settled(&refused),
        json!({"Command": {"Refused": {"failure": {
            "code": "refused_read", "message": "the read refuses", "details": {}}}}})
    );

    // A same-key retry answers the stored result without dispatching and
    // settles as the read it was admitted as.
    let keyed = json!({"key": "k-1", "rows": [4]});
    let first = request("read.keyed", keyed.clone());
    assert_eq!(settled(&first), json!({"Command": {"Succeeded": {}}}));
    let before = dispatched.load(Ordering::SeqCst);
    let retry = request("read.keyed", keyed.clone());
    assert_eq!(
        dispatched.load(Ordering::SeqCst),
        before,
        "the retry is a replay"
    );
    assert_eq!(
        retry.outcome,
        RequestOutcome::Command(CommandOutcome::Succeeded { value: keyed })
    );
    assert_eq!(settled(&retry), json!({"Command": {"Succeeded": {}}}));
}
