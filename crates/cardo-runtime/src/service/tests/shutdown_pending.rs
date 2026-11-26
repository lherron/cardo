use super::*;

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

struct SuccessPendingAdapter {
    seen: Arc<Mutex<Vec<(CommandId, ShutdownPolicy)>>>,
    policy_calls: Arc<AtomicUsize>,
    final_calls: Arc<AtomicUsize>,
}
impl fixture::FixtureAdapter for SuccessPendingAdapter {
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
            terminal_tombstone_capacity: NonZeroUsize::new(4).unwrap(),
            ..test_config(3, 8)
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
impl fixture::FixtureAdapter for SimplePendingAdapter {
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
        test_config(3, 2),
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
impl fixture::FixtureAdapter for AmbiguousCompleteAdapter {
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
        test_config(3, 2),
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
        test_config(3, 2),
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
