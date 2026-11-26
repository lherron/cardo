use super::*;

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

struct PolicyAdapter {
    seen: Arc<Mutex<Vec<(CommandId, ShutdownPolicy)>>>,
    final_calls: Arc<AtomicUsize>,
    result: Result<AdapterDisposition, DispatchFailure>,
}
impl fixture::FixtureAdapter for PolicyAdapter {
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
        test_config(4, 2),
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
impl fixture::FixtureAdapter for PendingPolicyAdapter {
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
}
#[test]
fn pending_policy_uses_shutdown_identity_and_is_not_cancellable() {
    let calls = Arc::new(AtomicUsize::new(0));
    let owner = RuntimeOwner::start(
        PendingPolicyAdapter(calls.clone()),
        Arc::new(HoldExecutor),
        Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
        test_config(3, 2),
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
impl fixture::FixtureAdapter for AttestingAdapter {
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
        test_config(3, 2),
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
        test_config(3, 2),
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
impl fixture::FixtureAdapter for PendingSavedAdapter {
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
    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        self.final_calls.fetch_add(1, Ordering::SeqCst);
        Ok(vec![])
    }
}
