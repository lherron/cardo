use super::*;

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
            test_config(3, 1),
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
impl fixture::FixtureAdapter for GatedAdapter {
    fn apply_shutdown_policy(
        &mut self,
        id: CommandId,
        policy: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        DispatchAdapter::apply_shutdown_policy(&mut Adapter::default(), id, policy)
    }
    fn dispatch(
        &mut self,
        id: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let _ = self.entered.send(());
        let _ = self.gate.recv();
        DispatchAdapter::dispatch(&mut Adapter::default(), id, command)
    }
    fn complete_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        DispatchAdapter::complete_work(&mut Adapter::default(), completion)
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
        test_config(1, 8),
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
    // The dropped subscription's close notification uses a separate lane.
    assert!(client.subscribe().is_ok());
}

/// A stopped owner is unavailable, not busy: a caller that waits for capacity
/// must not retry it forever.
#[test]
fn a_request_to_a_stopped_owner_is_refused_owner_unavailable() {
    let owner = scripted(1, 1);
    let client = owner.client(ClientRole::External);
    owner.join().unwrap();
    let refused = client
        .request(command())
        .err()
        .expect("no owner to admit it");
    assert_eq!(refused.code, "owner_unavailable", "{refused:?}");
    let refused = client.subscribe().err().expect("no owner to subscribe to");
    assert_eq!(refused.code, "owner_unavailable", "{refused:?}");
}
