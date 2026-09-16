use super::*;
use serde_json::json;
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone)]
struct Catalog {
    descriptor: CapabilityDescriptor,
}
impl CapabilityCatalog for Catalog {
    fn list(&self) -> HostResult<Vec<CapabilityDescriptor>> {
        Ok(vec![self.descriptor.clone()])
    }
    fn get(&self, id: &CapabilityId) -> HostResult<Option<CapabilityDescriptor>> {
        Ok((&self.descriptor.id == id).then(|| self.descriptor.clone()))
    }
}

struct PassingAdmission;
impl Admission for PassingAdmission {
    fn decide(
        &self,
        proposal: &Proposal,
        _: &CapabilityDescriptor,
        _: SteeringGeneration,
    ) -> HostResult<Decision> {
        Ok(Decision::Proceed {
            final_input: proposal.input.clone(),
            intervention: None,
        })
    }
}

struct InvalidTransform;
impl Admission for InvalidTransform {
    fn decide(
        &self,
        _: &Proposal,
        _: &CapabilityDescriptor,
        _: SteeringGeneration,
    ) -> HostResult<Decision> {
        Ok(Decision::Proceed {
            final_input: json!({"name":"note", "unknown":true}),
            intervention: Some(Intervention {
                source: "test".into(),
                reason: "negative transform".into(),
            }),
        })
    }
}

struct DeferringAdmission;
impl Admission for DeferringAdmission {
    fn decide(
        &self,
        _: &Proposal,
        _: &CapabilityDescriptor,
        _: SteeringGeneration,
    ) -> HostResult<Decision> {
        Ok(Decision::Defer {
            reason: "review".into(),
        })
    }
}

struct BlockingAdmission {
    entered: Mutex<Option<std::sync::mpsc::SyncSender<()>>>,
    release: Arc<(Mutex<bool>, Condvar)>,
}
impl Admission for BlockingAdmission {
    fn decide(
        &self,
        proposal: &Proposal,
        _: &CapabilityDescriptor,
        _: SteeringGeneration,
    ) -> HostResult<Decision> {
        if let Some(entered) = self.entered.lock().unwrap().take() {
            entered.send(()).unwrap();
        }
        let (lock, condition) = &*self.release;
        let mut released = lock.lock().unwrap();
        while !*released {
            released = condition.wait(released).unwrap();
        }
        Ok(Decision::Proceed {
            final_input: proposal.input.clone(),
            intervention: None,
        })
    }
}

struct Provider {
    calls: Arc<AtomicUsize>,
}
impl CapabilityProvider for Provider {
    fn execute(&mut self, request: BoundRequest) -> HostResult<ProviderOutcome> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(ProviderOutcome {
            value: json!({"name":request.final_input["name"]}),
            receipt: Some(json!({"ok":true})),
            effect_observed: true,
        })
    }
    fn cancel(&mut self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: true,
            cleanup_proven: false,
        })
    }
    fn reconcile(&mut self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        Ok(Reconciliation {
            disposition: "uncertain_no_receipt".into(),
            evidence: None,
        })
    }
}

struct Projector;
impl ResultProjector for Projector {
    fn project(&self, outcome: ProviderOutcome, _: u64) -> HostResult<DeliveredProjection> {
        Ok(DeliveredProjection {
            value: outcome.value,
            capture_id: None,
            truncated: false,
        })
    }
}

fn root(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("arris-host-{name}-{}", Uuid::new_v4()));
    fs::create_dir_all(&path).unwrap();
    path
}

fn descriptor() -> CapabilityDescriptor {
    CapabilityDescriptor {
        id: CapabilityId {
            name: "test.write".into(),
            version: 1,
        },
        namespace: None,
        title: "test".into(),
        input_schema: json!({"type":"object","properties":{"name":{"type":"string"}},"required":["name"],"additionalProperties":false}),
        output_schema: json!({"type":"object","properties":{"name":{"type":"string"}},"required":["name"],"additionalProperties":false}),
        target_kind: TargetKind::External,
        effect_kind: EffectKind::ExternalEffect,
        provider: ProviderBinding {
            provider_id: "test".into(),
            generation: 1,
        },
        cancellation: Cancellation::Unsupported,
        reconciliation: ReconciliationKind::ReceiptLookup,
        max_input_bytes: INLINE_PAYLOAD_LIMIT,
        max_output_bytes: INLINE_PAYLOAD_LIMIT,
    }
}

fn proposal() -> Proposal {
    Proposal {
        caller: CallerContext {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            caller_id: CallerId::parse("caller:direct").unwrap(),
            actor_id: None,
            actor_instance_id: None,
            assignment_id: None,
            turn_id: None,
            call_id: None,
            steering_generation: SteeringGeneration(0),
        },
        capability: descriptor().id,
        target: CommandTarget::External {
            provider_id: "test".into(),
            locator: "note".into(),
            observed_generation: None,
        },
        input: json!({"name":"note"}),
    }
}

fn executor(path: &Path, admission: Arc<dyn Admission>, calls: Arc<AtomicUsize>) -> HostExecutor {
    let descriptor = descriptor();
    HostExecutor::open(
        path,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: None,
            turn_id: None,
            provider: descriptor.provider.clone(),
        },
        Arc::new(Catalog { descriptor }),
        admission,
        Box::new(Provider { calls }),
        Arc::new(Projector),
    )
    .unwrap()
}

#[test]
fn transformed_unknown_field_is_refused_before_provider() {
    let path = root("transform-red");
    let calls = Arc::new(AtomicUsize::new(0));
    let mut host = executor(&path, Arc::new(InvalidTransform), calls.clone());
    let record = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    assert_eq!(record.status, ActionStatus::Refused);
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert_eq!(
        host.journal()
            .history(&record.action_id)
            .unwrap()
            .iter()
            .map(|r| r.status)
            .collect::<Vec<_>>(),
        vec![
            ActionStatus::Proposed,
            ActionStatus::Proposed,
            ActionStatus::Refused
        ]
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn defer_reopens_and_only_host_resume_dispatches() {
    let path = root("defer");
    let calls = Arc::new(AtomicUsize::new(0));
    let mut host = executor(&path, Arc::new(DeferringAdmission), calls.clone());
    let deferred = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    assert_eq!(deferred.status, ActionStatus::Deferred);
    assert_eq!(deferred.deferred_owner.as_deref(), Some("host"));
    drop(host);
    let mut reopened = SqliteActionStore::open(&path).unwrap();
    assert_eq!(reopened.reopen().unwrap()[0].status, ActionStatus::Deferred);
    drop(reopened);
    let mut host = executor(&path, Arc::new(PassingAdmission), calls.clone());
    let delivered = host
        .resume_deferred_with(
            &deferred.action_id,
            deferred.record_version,
            Decision::Proceed {
                final_input: deferred.original_proposal.input.clone(),
                intervention: Some(Intervention {
                    source: "host".into(),
                    reason: "approved".into(),
                }),
            },
            DeliveryDirective::Deliver,
        )
        .unwrap();
    assert_eq!(delivered.status, ActionStatus::Delivered);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn delivery_retry_never_reinvokes_provider() {
    let path = root("delivery");
    let calls = Arc::new(AtomicUsize::new(0));
    let mut host = executor(&path, Arc::new(PassingAdmission), calls.clone());
    let pending = host
        .invoke(proposal(), DeliveryDirective::Fail("lost".into()))
        .unwrap();
    assert_eq!(pending.status, ActionStatus::DeliveryPending);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    drop(host);
    let mut reopened = SqliteActionStore::open(&path).unwrap();
    assert_eq!(
        reopened.reopen().unwrap()[0].status,
        ActionStatus::DeliveryPending
    );
    drop(reopened);
    let mut host = executor(&path, Arc::new(PassingAdmission), calls.clone());
    let delivered = host
        .retry_delivery_with(&pending.action_id, DeliveryDirective::Deliver)
        .unwrap();
    assert_eq!(delivered.status, ActionStatus::Delivered);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(delivered.delivery_attempts[1].scheduled_delay_ms, Some(100));
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn running_reopens_as_uncertain_without_replay() {
    let path = root("uncertain");
    let calls = Arc::new(AtomicUsize::new(0));
    let mut host = executor(&path, Arc::new(PassingAdmission), calls.clone());
    let error = host
        .invoke(proposal(), DeliveryDirective::CrashAfterProvider)
        .unwrap_err();
    assert_eq!(error.code, "injected_crash_window");
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    drop(host);
    let mut reopened = SqliteActionStore::open(&path).unwrap();
    let records = reopened.reopen().unwrap();
    assert_eq!(records[0].status, ActionStatus::OutcomeUncertain);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    fs::remove_dir_all(path).unwrap();
}

struct RecoveryProvider {
    calls: Arc<AtomicUsize>,
    disposition: &'static str,
    evidence: Option<Value>,
}

impl CapabilityProvider for RecoveryProvider {
    fn execute(&mut self, request: BoundRequest) -> HostResult<ProviderOutcome> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(ProviderOutcome {
            value: json!({"name":request.final_input["name"]}),
            receipt: Some(json!({"operation":"existing"})),
            effect_observed: true,
        })
    }

    fn cancel(&mut self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: true,
            cleanup_proven: false,
        })
    }

    fn reconcile(&mut self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        Ok(Reconciliation {
            disposition: self.disposition.into(),
            evidence: self.evidence.clone(),
        })
    }
}

fn recovery_executor(
    path: &Path,
    calls: Arc<AtomicUsize>,
    disposition: &'static str,
    evidence: Option<Value>,
) -> HostExecutor {
    let descriptor = descriptor();
    HostExecutor::open(
        path,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: None,
            turn_id: None,
            provider: descriptor.provider.clone(),
        },
        Arc::new(Catalog { descriptor }),
        Arc::new(PassingAdmission),
        Box::new(RecoveryProvider {
            calls,
            disposition,
            evidence,
        }),
        Arc::new(Projector),
    )
    .unwrap()
}

#[test]
fn confirmed_reconciliation_enters_delivery_pending_and_redelivers_without_reinvocation() {
    let path = root("confirmed-reconciliation-delivery");
    let calls = Arc::new(AtomicUsize::new(0));
    let recovered_outcome = ProviderOutcome {
        value: json!({"name":"note"}),
        receipt: Some(json!({"operation":"existing"})),
        effect_observed: true,
    };
    let evidence = Some(json!({
        "outcome": serde_json::to_value(&recovered_outcome).unwrap()
    }));
    let mut host = recovery_executor(&path, calls.clone(), "effect_confirmed", evidence.clone());
    assert_eq!(
        host.invoke(proposal(), DeliveryDirective::CrashAfterProvider)
            .unwrap_err()
            .code,
        "injected_crash_window"
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    drop(host);

    let mut store = SqliteActionStore::open(&path).unwrap();
    let uncertain = store.reopen().unwrap().remove(0);
    drop(store);

    let mut host = recovery_executor(&path, calls.clone(), "effect_confirmed", evidence);
    let pending = host.reconcile_uncertain(&uncertain.action_id).unwrap();
    assert_eq!(pending.status, ActionStatus::DeliveryPending);
    assert_eq!(
        pending.delivered_projection.as_ref().unwrap().value,
        recovered_outcome.value
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1);

    let delivered = host.retry_delivery(&pending.action_id).unwrap();
    assert_eq!(delivered.status, ActionStatus::Delivered);
    assert!(delivered.facts.delivered);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        host.journal()
            .history(&pending.action_id)
            .unwrap()
            .into_iter()
            .map(|record| record.status)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .take(4)
            .collect::<Vec<_>>(),
        vec![
            ActionStatus::Delivered,
            ActionStatus::DeliveryPending,
            ActionStatus::OutcomeKnown,
            ActionStatus::OutcomeUncertain,
        ]
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn uncertain_reconciliation_appends_its_evidence_durably() {
    let path = root("uncertain-reconciliation-evidence");
    let calls = Arc::new(AtomicUsize::new(0));
    let evidence = Some(json!({"receipt":"missing", "checked":true}));
    let mut host = recovery_executor(
        &path,
        calls.clone(),
        "uncertain_no_receipt",
        evidence.clone(),
    );
    assert_eq!(
        host.invoke(proposal(), DeliveryDirective::CrashAfterProvider)
            .unwrap_err()
            .code,
        "injected_crash_window"
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    drop(host);

    let mut store = SqliteActionStore::open(&path).unwrap();
    let uncertain = store.reopen().unwrap().remove(0);
    let history_before = store.history(&uncertain.action_id).unwrap().len();
    drop(store);

    let mut host = recovery_executor(
        &path,
        calls.clone(),
        "uncertain_no_receipt",
        evidence.clone(),
    );
    let reconciled = host.reconcile_uncertain(&uncertain.action_id).unwrap();
    assert_eq!(reconciled.status, ActionStatus::OutcomeUncertain);
    assert_eq!(reconciled.record_version, uncertain.record_version + 1);
    assert_eq!(
        reconciled.reconciliation.as_ref().unwrap().evidence,
        evidence
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    drop(host);

    let reopened = SqliteActionStore::open(&path).unwrap();
    let durable = reopened.inspect(&uncertain.action_id).unwrap().unwrap();
    assert_eq!(
        reopened.history(&uncertain.action_id).unwrap().len(),
        history_before + 1
    );
    assert_eq!(durable.status, ActionStatus::OutcomeUncertain);
    assert_eq!(durable.record_version, reconciled.record_version);
    assert_eq!(durable.reconciliation, reconciled.reconciliation);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn event_pressure_coalesces_with_durable_gap_and_terminal() {
    let path = root("events");
    let mut store = SqliteActionStore::open(&path).unwrap();
    let mut bus = EventBus::default();
    let subscriber = bus.subscribe();
    for index in 0..10_000 {
        bus.publish_progress(index.to_string());
    }
    let terminal = bus.next_terminal_event("provider_finished");
    bus.publish_durable(&mut store, terminal).unwrap();
    let mut initial = Vec::new();
    while let Some(event) = subscriber.try_recv() {
        initial.push(event);
    }
    assert_eq!(initial.len(), SUBSCRIBER_EVENT_CAPACITY);
    assert_eq!(bus.flush_coalesced(&mut store).unwrap(), 1);
    let coalesced: Vec<_> = std::iter::from_fn(|| subscriber.try_recv()).collect();
    assert!(coalesced.iter().any(|event| matches!(
        event,
        HostEvent::Gap {
            first_sequence: 1025,
            last_sequence: 10_000,
            ..
        }
    )));
    assert!(coalesced.iter().any(|event| matches!(
        event,
        HostEvent::Progress {
            sequence: 10_000,
            ..
        }
    )));
    let replay = store.replay_host_events().unwrap();
    assert!(replay.iter().any(
        |event| matches!(event, HostEvent::Terminal { name, .. } if name == "provider_finished")
    ));
    assert!(
        replay
            .iter()
            .any(|event| matches!(event, HostEvent::Gap { .. }))
    );
    fs::remove_dir_all(path).unwrap();
}

struct BlockingProvider {
    calls: Arc<AtomicUsize>,
    entered: Option<std::sync::mpsc::SyncSender<()>>,
    release: Arc<(Mutex<bool>, Condvar)>,
}

impl CapabilityProvider for BlockingProvider {
    fn execute(&mut self, request: BoundRequest) -> HostResult<ProviderOutcome> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if let Some(entered) = self.entered.take() {
            entered.send(()).unwrap();
        }
        let (lock, condition) = &*self.release;
        let mut released = lock.lock().unwrap();
        while !*released {
            released = condition.wait(released).unwrap();
        }
        Ok(ProviderOutcome {
            value: json!({"name":request.final_input["name"]}),
            receipt: None,
            effect_observed: false,
        })
    }
    fn cancel(&mut self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: true,
            cleanup_proven: false,
        })
    }
    fn reconcile(&mut self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        Ok(Reconciliation {
            disposition: "uncertain_no_receipt".into(),
            evidence: None,
        })
    }
}

#[test]
fn stalled_provider_keeps_controls_under_one_second_and_queue_bounded() {
    let path = root("stalled");
    let descriptor = descriptor();
    let calls = Arc::new(AtomicUsize::new(0));
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let executor = HostExecutor::open(
        &path,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: None,
            turn_id: None,
            provider: descriptor.provider.clone(),
        },
        Arc::new(Catalog { descriptor }),
        Arc::new(PassingAdmission),
        Box::new(BlockingProvider {
            calls: calls.clone(),
            entered: Some(entered_tx),
            release: release.clone(),
        }),
        Arc::new(Projector),
    )
    .unwrap();
    let client = start_host_service(executor);
    let first = client
        .try_invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    entered_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    let queued: Vec<_> = (0..HOST_COMMAND_CAPACITY)
        .map(|_| {
            client
                .try_invoke(proposal(), DeliveryDirective::Deliver)
                .unwrap()
        })
        .collect();
    assert_eq!(
        client
            .try_invoke(proposal(), DeliveryDirective::Deliver)
            .unwrap_err()
            .code,
        "command_capacity"
    );
    let handle = client.handle();
    for _ in 0..20 {
        let started = Instant::now();
        assert_eq!(handle.inspect_pending().unwrap().len(), 1);
        handle.stop().unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
    }
    assert_eq!(handle.accepted_control_count(), 40);
    let (lock, condition) = &*release;
    *lock.lock().unwrap() = true;
    condition.notify_all();
    assert_eq!(first.wait().unwrap().status, ActionStatus::Delivered);
    drop(queued);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn steering_change_during_rule_is_caught_by_predispatch_recheck() {
    let path = root("predispatch-steering");
    let calls = Arc::new(AtomicUsize::new(0));
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let admission = Arc::new(BlockingAdmission {
        entered: Mutex::new(Some(entered_tx)),
        release: release.clone(),
    });
    let descriptor = descriptor();
    let actor_instance_id = ActorInstanceId::parse("actor-instance:resident").unwrap();
    let turn_id = TurnId::parse("turn:resident").unwrap();
    let mut host = HostExecutor::open(
        &path,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: Some(actor_instance_id.clone()),
            turn_id: Some(turn_id.clone()),
            provider: descriptor.provider.clone(),
        },
        Arc::new(Catalog { descriptor }),
        admission,
        Box::new(Provider {
            calls: calls.clone(),
        }),
        Arc::new(Projector),
    )
    .unwrap();
    let mut resident = proposal();
    resident.caller = CallerContext {
        workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
        caller_id: CallerId::parse("caller:resident").unwrap(),
        actor_id: Some(ActorId::parse("actor:resident").unwrap()),
        actor_instance_id: Some(actor_instance_id),
        assignment_id: Some(AssignmentId::parse("assignment:resident").unwrap()),
        turn_id: Some(turn_id),
        call_id: Some(CallId::parse("call:resident").unwrap()),
        steering_generation: SteeringGeneration(0),
    };
    let handle = host.handle();
    let invocation =
        std::thread::spawn(move || host.invoke(resident, DeliveryDirective::Deliver).unwrap());
    entered_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    assert_eq!(handle.steer(), SteeringGeneration(1));
    let (lock, condition) = &*release;
    *lock.lock().unwrap() = true;
    condition.notify_all();
    let record = invocation.join().unwrap();
    assert_eq!(record.status, ActionStatus::Refused);
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn replacement_resident_captures_the_current_generation_from_the_host_handle() {
    let path = root("replacement-steering-capture");
    let calls = Arc::new(AtomicUsize::new(0));
    let descriptor = descriptor();
    let old_instance = ActorInstanceId::parse("actor-instance:old").unwrap();
    let new_instance = ActorInstanceId::parse("actor-instance:new").unwrap();
    let turn_id = TurnId::parse("turn:resident").unwrap();
    let mut host = HostExecutor::open(
        &path,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: Some(old_instance.clone()),
            turn_id: Some(turn_id.clone()),
            provider: descriptor.provider.clone(),
        },
        Arc::new(Catalog { descriptor }),
        Arc::new(PassingAdmission),
        Box::new(Provider {
            calls: calls.clone(),
        }),
        Arc::new(Projector),
    )
    .unwrap();
    let handle = host.handle();

    let mut old = proposal();
    old.caller = CallerContext {
        workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
        caller_id: CallerId::parse("caller:resident").unwrap(),
        actor_id: Some(ActorId::parse("actor:resident").unwrap()),
        actor_instance_id: Some(old_instance),
        assignment_id: Some(AssignmentId::parse("assignment:resident").unwrap()),
        turn_id: Some(turn_id.clone()),
        call_id: Some(CallId::parse("call:old").unwrap()),
        steering_generation: SteeringGeneration(0),
    };

    handle.stop().unwrap();
    handle.retire_instance(Some(new_instance.clone()));
    handle.resume_admission();
    let current = handle.current_steering_generation();
    assert_eq!(current, SteeringGeneration(2));

    let stale = host
        .invoke(old.clone(), DeliveryDirective::Deliver)
        .unwrap();
    assert_eq!(stale.status, ActionStatus::Refused);
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    let mut replacement = old;
    replacement.caller.actor_instance_id = Some(new_instance);
    replacement.caller.call_id = Some(CallId::parse("call:new").unwrap());
    replacement.caller.turn_id = Some(turn_id);
    replacement.caller.steering_generation = current;
    let delivered = host
        .invoke(replacement, DeliveryDirective::Deliver)
        .unwrap();
    assert_eq!(delivered.status, ActionStatus::Delivered);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn turns_are_fifo_with_only_the_head_running() {
    let path = root("turn-fifo");
    let calls = Arc::new(AtomicUsize::new(0));
    let mut host = executor(&path, Arc::new(PassingAdmission), calls);
    let request = TurnRequest {
        workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
        assignment_id: AssignmentId::parse("assignment:test").unwrap(),
        input: json!({}),
    };
    let first = host.submit_turn(request.clone()).unwrap();
    let second = host.submit_turn(request).unwrap();
    assert_eq!(first.state, TurnState::Running);
    assert_eq!(second.state, TurnState::Queued);
    assert_eq!(
        host.inspect(&first.turn_id).unwrap().state,
        TurnState::Running
    );
    assert_eq!(
        host.inspect(&second.turn_id).unwrap().state,
        TurnState::Queued
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn active_turn_transitions_preserve_terminal_inspection_and_promote_one_successor() {
    let path = root("turn-transition");
    let calls = Arc::new(AtomicUsize::new(0));
    let mut host = executor(&path, Arc::new(PassingAdmission), calls);
    let request = TurnRequest {
        workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
        assignment_id: AssignmentId::parse("assignment:test").unwrap(),
        input: json!({}),
    };
    let first = host.submit_turn(request.clone()).unwrap();
    let second = host.submit_turn(request.clone()).unwrap();
    let third = host.submit_turn(request).unwrap();

    assert_eq!(
        host.transition_turn(&first.turn_id, TurnState::Waiting)
            .unwrap()
            .state,
        TurnState::Waiting
    );
    assert_eq!(
        host.inspect(&first.turn_id).unwrap().state,
        TurnState::Waiting
    );
    host.transition_turn(&first.turn_id, TurnState::Running)
        .unwrap();
    host.transition_turn(&first.turn_id, TurnState::Finished)
        .unwrap();

    assert_eq!(
        host.inspect(&first.turn_id).unwrap().state,
        TurnState::Finished
    );
    assert_eq!(
        host.inspect(&second.turn_id).unwrap().state,
        TurnState::Running
    );
    assert_eq!(
        host.inspect(&third.turn_id).unwrap().state,
        TurnState::Queued
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn queued_and_invalid_turn_transitions_do_not_advance_the_fifo() {
    let path = root("turn-transition-refusal");
    let calls = Arc::new(AtomicUsize::new(0));
    let mut host = executor(&path, Arc::new(PassingAdmission), calls);
    let request = TurnRequest {
        workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
        assignment_id: AssignmentId::parse("assignment:test").unwrap(),
        input: json!({}),
    };
    let first = host.submit_turn(request.clone()).unwrap();
    let second = host.submit_turn(request).unwrap();

    assert_eq!(
        host.transition_turn(&second.turn_id, TurnState::Finished)
            .unwrap_err()
            .code,
        "turn_not_active"
    );
    assert_eq!(
        host.transition_turn(&first.turn_id, TurnState::Queued)
            .unwrap_err()
            .code,
        "invalid_turn_transition"
    );
    assert_eq!(
        host.inspect(&first.turn_id).unwrap().state,
        TurnState::Running
    );
    assert_eq!(
        host.inspect(&second.turn_id).unwrap().state,
        TurnState::Queued
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn stopped_turn_is_terminalized_before_the_successor_runs() {
    let path = root("turn-stop-transition");
    let calls = Arc::new(AtomicUsize::new(0));
    let mut host = executor(&path, Arc::new(PassingAdmission), calls);
    let request = TurnRequest {
        workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
        assignment_id: AssignmentId::parse("assignment:test").unwrap(),
        input: json!({}),
    };
    let first = host.submit_turn(request.clone()).unwrap();
    let second = host.submit_turn(request).unwrap();

    host.stop(&first.turn_id).unwrap();
    host.transition_turn(&first.turn_id, TurnState::Interrupted)
        .unwrap();
    assert_eq!(
        host.inspect(&first.turn_id).unwrap().state,
        TurnState::Interrupted
    );
    assert_eq!(
        host.inspect(&second.turn_id).unwrap().state,
        TurnState::Running
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn stop_fences_resident_dispatch_but_not_a_direct_caller() {
    let path = root("direct-after-stop");
    let calls = Arc::new(AtomicUsize::new(0));
    let descriptor = descriptor();
    let actor_instance_id = ActorInstanceId::parse("actor-instance:resident").unwrap();
    let turn_id = TurnId::parse("turn:resident").unwrap();
    let mut host = HostExecutor::open(
        &path,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: Some(actor_instance_id.clone()),
            turn_id: Some(turn_id.clone()),
            provider: descriptor.provider.clone(),
        },
        Arc::new(Catalog { descriptor }),
        Arc::new(PassingAdmission),
        Box::new(Provider {
            calls: calls.clone(),
        }),
        Arc::new(Projector),
    )
    .unwrap();
    let mut resident = proposal();
    resident.caller = CallerContext {
        workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
        caller_id: CallerId::parse("caller:resident").unwrap(),
        actor_id: Some(ActorId::parse("actor:resident").unwrap()),
        actor_instance_id: Some(actor_instance_id),
        assignment_id: Some(AssignmentId::parse("assignment:resident").unwrap()),
        turn_id: Some(turn_id.clone()),
        call_id: Some(CallId::parse("call:resident").unwrap()),
        steering_generation: SteeringGeneration(0),
    };

    host.stop(&turn_id).unwrap();
    let refused = host.invoke(resident, DeliveryDirective::Deliver).unwrap();
    assert_eq!(refused.status, ActionStatus::Refused);
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    let delivered = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    assert_eq!(delivered.status, ActionStatus::Delivered);
    assert_eq!(
        delivered.delivered_projection.unwrap().value,
        json!({"name":"note"})
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn array_fields_validate_each_item_against_the_declared_item_schema() {
    let schema = json!({
        "type":"object",
        "properties":{"edits":{"type":"array","items":{"type":"object","properties":{"object_id":{"type":"string"}},"required":["object_id"],"additionalProperties":false},"maxItems":2}},
        "required":["edits"],
        "additionalProperties":false
    });
    schema::validate_closed(&schema, &json!({"edits":[{"object_id":"draft"}]}), 4096).unwrap();
    assert_eq!(
        schema::validate_closed(&schema, &json!({"edits":[{"object_id":1}]}), 4096)
            .unwrap_err()
            .code,
        "input_type"
    );
    assert_eq!(
        schema::validate_closed(&schema, &json!({"edits":[{"nope":"draft"}]}), 4096)
            .unwrap_err()
            .code,
        "unknown_input_field"
    );
    assert_eq!(
        schema::validate_closed(&schema, &json!({"edits":{"object_id":"draft"}}), 4096)
            .unwrap_err()
            .code,
        "input_type"
    );
    assert_eq!(
        schema::validate_closed(
            &schema,
            &json!({"edits":[{"object_id":"a"},{"object_id":"b"},{"object_id":"c"}]}),
            4096
        )
        .unwrap_err()
        .code,
        "array_too_long"
    );
}

#[test]
fn only_a_named_map_field_admits_keys_the_schema_does_not_name() {
    let open = json!({
        "type":"object",
        "properties":{"payload":{"type":"object","properties":{},"additionalProperties":true}},
        "required":["payload"],
        "additionalProperties":false
    });
    schema::validate_closed(&open, &json!({"payload":{"anything":[1,2,3]}}), 4096).unwrap();
    assert_eq!(
        schema::validate_closed(&open, &json!({"payload":{}, "extra":1}), 4096)
            .unwrap_err()
            .code,
        "unknown_input_field"
    );
    let typed = json!({
        "type":"object",
        "properties":{},
        "additionalProperties":{"type":"string"}
    });
    schema::validate_closed(&typed, &json!({"any":"text"}), 4096).unwrap();
    assert_eq!(
        schema::validate_closed(&typed, &json!({"any":7}), 4096)
            .unwrap_err()
            .code,
        "input_type"
    );
    let undeclared = json!({"type":"object","properties":{}});
    assert_eq!(
        schema::validate_closed(&undeclared, &json!({}), 4096)
            .unwrap_err()
            .code,
        "invalid_schema"
    );
}

#[test]
fn an_observed_effect_sets_only_the_fact_its_effect_kind_declares() {
    fn facts_for(effect_kind: EffectKind) -> ActionFacts {
        let path = root("effect-kind-facts");
        let mut descriptor = descriptor();
        descriptor.effect_kind = effect_kind;
        let mut host = HostExecutor::open(
            &path,
            HostConfiguration {
                workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
                actor_instance_id: None,
                turn_id: None,
                provider: descriptor.provider.clone(),
            },
            Arc::new(Catalog { descriptor }),
            Arc::new(PassingAdmission),
            Box::new(Provider {
                calls: Arc::new(AtomicUsize::new(0)),
            }),
            Arc::new(Projector),
        )
        .unwrap();
        let record = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
        assert!(record.provider_outcome.as_ref().unwrap().effect_observed);
        fs::remove_dir_all(path).unwrap();
        record.facts
    }
    let external = facts_for(EffectKind::ExternalEffect);
    assert!(external.externally_effected && !external.committed && !external.saved);
    let mutation = facts_for(EffectKind::NativeMutation);
    assert!(mutation.committed && !mutation.saved && !mutation.externally_effected);
    let save = facts_for(EffectKind::NativeSave);
    assert!(save.saved && !save.committed && !save.externally_effected);
    let read = facts_for(EffectKind::Read);
    assert!(!read.committed && !read.saved && !read.externally_effected);
}

#[test]
fn a_route_composed_beside_the_primary_provider_is_admitted_under_its_own_binding() {
    // A second route joined to this workspace answers for its own generation.
    // Before it is registered the host rightly calls it stale, which is what
    // makes the registration meaningful rather than a formality.
    let path = root("co-provider");
    let mut beside = descriptor();
    beside.id = CapabilityId {
        name: "beside.write".into(),
        version: 1,
    };
    beside.provider = ProviderBinding {
        provider_id: "beside".into(),
        generation: 1,
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let primary = descriptor();
    let host = HostExecutor::open(
        &path,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: None,
            turn_id: None,
            provider: primary.provider.clone(),
        },
        Arc::new(TwoRouteCatalog {
            descriptors: vec![primary, beside.clone()],
        }),
        Arc::new(PassingAdmission),
        Box::new(Provider {
            calls: calls.clone(),
        }),
        Arc::new(Projector),
    )
    .unwrap();
    let mut host = host;

    let mut beside_proposal = proposal();
    beside_proposal.capability = beside.id.clone();
    beside_proposal.target = CommandTarget::External {
        provider_id: "beside".into(),
        locator: "note".into(),
        observed_generation: None,
    };

    let record = host
        .invoke(beside_proposal.clone(), DeliveryDirective::Deliver)
        .expect("the refusal is recorded, not raised");
    assert_eq!(record.status, ActionStatus::Refused);
    assert_eq!(refusal_code(&record), "stale_provider_binding");
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    host.register_co_provider(beside.provider.clone());
    let record = host
        .invoke(beside_proposal, DeliveryDirective::Deliver)
        .expect("a registered co-provider route is current");
    assert_eq!(record.status, ActionStatus::Delivered);
    assert_eq!(calls.load(Ordering::Relaxed), 1);

    // The primary route is untouched by the registration.
    let record = host
        .invoke(proposal(), DeliveryDirective::Deliver)
        .expect("the primary route still runs");
    assert_eq!(record.status, ActionStatus::Delivered);
}

#[test]
fn replacing_the_primary_binding_does_not_retire_a_co_composed_route() {
    // The kernel epoch moving is exactly the case the separate binding exists
    // for: the drawing route goes stale, the host-owned route does not.
    let path = root("co-provider-epoch");
    let mut beside = descriptor();
    beside.id = CapabilityId {
        name: "beside.write".into(),
        version: 1,
    };
    beside.provider = ProviderBinding {
        provider_id: "beside".into(),
        generation: 1,
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let primary = descriptor();
    let mut host = HostExecutor::open(
        &path,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: None,
            turn_id: None,
            provider: primary.provider.clone(),
        },
        Arc::new(TwoRouteCatalog {
            descriptors: vec![primary, beside.clone()],
        }),
        Arc::new(PassingAdmission),
        Box::new(Provider { calls }),
        Arc::new(Projector),
    )
    .unwrap();
    host.register_co_provider(beside.provider.clone());
    host.handle().replace_provider_binding(ProviderBinding {
        provider_id: "test".into(),
        generation: 2,
    });

    let record = host
        .invoke(proposal(), DeliveryDirective::Deliver)
        .expect("the refusal is recorded, not raised");
    assert_eq!(record.status, ActionStatus::Refused);
    assert_eq!(refusal_code(&record), "stale_provider_binding");

    let mut beside_proposal = proposal();
    beside_proposal.capability = beside.id;
    beside_proposal.target = CommandTarget::External {
        provider_id: "beside".into(),
        locator: "note".into(),
        observed_generation: None,
    };
    let record = host
        .invoke(beside_proposal, DeliveryDirective::Deliver)
        .expect("the co-composed route never depended on that generation");
    assert_eq!(record.status, ActionStatus::Delivered);
}

struct TwoRouteCatalog {
    descriptors: Vec<CapabilityDescriptor>,
}
impl CapabilityCatalog for TwoRouteCatalog {
    fn list(&self) -> HostResult<Vec<CapabilityDescriptor>> {
        Ok(self.descriptors.clone())
    }
    fn get(&self, id: &CapabilityId) -> HostResult<Option<CapabilityDescriptor>> {
        Ok(self
            .descriptors
            .iter()
            .find(|descriptor| &descriptor.id == id)
            .cloned())
    }
}

fn refusal_code(record: &ActionRecord) -> &str {
    match record.decision.as_ref() {
        Some(Decision::Refuse { refusal }) => &refusal.code,
        other => panic!("expected a refusal decision, got {other:?}"),
    }
}
