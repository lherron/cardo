use super::*;
use serde_json::{Value, json};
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

struct OversizedTransform;
impl Admission for OversizedTransform {
    fn decide(
        &self,
        _: &Proposal,
        _: &CapabilityDescriptor,
        _: SteeringGeneration,
    ) -> HostResult<Decision> {
        Ok(Decision::Proceed {
            final_input: json!({"blob":"x".repeat((INLINE_PAYLOAD_LIMIT + 10) as usize)}),
            intervention: None,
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

struct OversizedTransformProvider {
    seen_bytes: Arc<AtomicUsize>,
}
impl CapabilityProvider for OversizedTransformProvider {
    fn execute(&self, request: BoundRequest) -> HostResult<ProviderOutcome> {
        self.seen_bytes.store(
            serde_json::to_vec(&request.final_input)
                .map_err(|error| HostError::new("test_json", error.to_string()))?
                .len(),
            Ordering::Relaxed,
        );
        Ok(ProviderOutcome {
            value: json!({"name":"delivered"}),
            receipt: None,
            effect_observed: true,
        })
    }
    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: false,
            cleanup_proven: false,
        })
    }
    fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        Ok(Reconciliation {
            disposition: "effect_confirmed".into(),
            evidence: None,
        })
    }
}
impl CapabilityProvider for Provider {
    fn execute(&self, request: BoundRequest) -> HostResult<ProviderOutcome> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(ProviderOutcome {
            value: json!({"name":request.final_input["name"]}),
            receipt: Some(json!({"ok":true})),
            effect_observed: true,
        })
    }
    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: true,
            cleanup_proven: false,
        })
    }
    fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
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
        delegated_dispatch: DelegatedDispatch::Serial,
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
    let host = executor(&path, Arc::new(InvalidTransform), calls.clone());
    let record = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    assert_eq!(record.status, ActionStatus::Refused);
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert_eq!(
        host.ledger_history(&record.action_id)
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
    let host = executor(&path, Arc::new(DeferringAdmission), calls.clone());
    let deferred = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    assert_eq!(deferred.status, ActionStatus::Deferred);
    assert_eq!(deferred.deferred_owner.as_deref(), Some("host"));
    drop(host);
    let mut reopened = SqliteActionStore::open(&path).unwrap();
    assert_eq!(reopened.reopen().unwrap()[0].status, ActionStatus::Deferred);
    drop(reopened);
    let host = executor(&path, Arc::new(PassingAdmission), calls.clone());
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
    let host = executor(&path, Arc::new(PassingAdmission), calls.clone());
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
    let host = executor(&path, Arc::new(PassingAdmission), calls.clone());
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
    let host = executor(&path, Arc::new(PassingAdmission), calls.clone());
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
    fn execute(&self, request: BoundRequest) -> HostResult<ProviderOutcome> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(ProviderOutcome {
            value: json!({"name":request.final_input["name"]}),
            receipt: Some(json!({"operation":"existing"})),
            effect_observed: true,
        })
    }

    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: true,
            cleanup_proven: false,
        })
    }

    fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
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
    let host = recovery_executor(&path, calls.clone(), "effect_confirmed", evidence.clone());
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

    let host = recovery_executor(&path, calls.clone(), "effect_confirmed", evidence);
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
        host.ledger_history(&pending.action_id)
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
    let host = recovery_executor(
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

    let host = recovery_executor(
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
    entered: Mutex<Option<std::sync::mpsc::SyncSender<()>>>,
    release: Arc<(Mutex<bool>, Condvar)>,
}

impl CapabilityProvider for BlockingProvider {
    fn execute(&self, request: BoundRequest) -> HostResult<ProviderOutcome> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if let Some(entered) = self.entered.lock().unwrap().take() {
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
    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: true,
            cleanup_proven: false,
        })
    }
    fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        Ok(Reconciliation {
            disposition: "uncertain_no_receipt".into(),
            evidence: None,
        })
    }
}

#[test]
fn bounded_pool_keeps_controls_responsive_and_permits_recycle() {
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
            entered: Mutex::new(Some(entered_tx)),
            release: release.clone(),
        }),
        Arc::new(Projector),
    )
    .unwrap();
    let client = start_host_service(executor);
    // Astra R5 ruling: HOST_COMMAND_CAPACITY bounds queued plus active
    // accepted commands. Fill it exactly: 1 active plus K-1 queued.
    let first = client
        .try_invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    entered_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    let queued: Vec<_> = (0..HOST_COMMAND_CAPACITY - 1)
        .map(|_| {
            client
                .try_invoke(proposal(), DeliveryDirective::Deliver)
                .unwrap()
        })
        .collect();
    // At most W executions are ever held in the provider: workers start
    // asynchronously, so wait for the full pool with a bound, prove no more
    // arrive, and only then assert the cap.
    let deadline = Instant::now() + Duration::from_secs(10);
    while calls.load(Ordering::Relaxed) != HOST_SERVICE_WORKERS {
        assert!(
            Instant::now() < deadline,
            "only {} of {} workers reached the stalled provider",
            calls.load(Ordering::Relaxed),
            HOST_SERVICE_WORKERS
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(
        calls.load(Ordering::Relaxed),
        HOST_SERVICE_WORKERS,
        "a held provider occupies at most one worker each, never the pool"
    );
    // K+1 refuses synchronously with command_capacity even though workers
    // drained the queue long ago: the bound is permits, not queue depth.
    assert_eq!(
        client
            .try_invoke(proposal(), DeliveryDirective::Deliver)
            .unwrap_err()
            .code,
        "command_capacity"
    );
    // Control stays responsive while the pool is parked in the provider:
    // journal reads and stop land in well under a second each.
    let handle = client.handle();
    for _ in 0..20 {
        let started = Instant::now();
        handle.inspect_pending().unwrap();
        handle.stop().unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
    }
    assert_eq!(handle.accepted_control_count(), 40);
    // Releasing the provider lets parked dispatches terminalize. Capacity is
    // released by service terminalization, not by waiting for those results.
    let (lock, condition) = &*release;
    *lock.lock().unwrap() = true;
    condition.notify_all();
    assert_eq!(first.wait().unwrap().status, ActionStatus::Delivered);
    let recycled = client
        .try_invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    for receipt in queued {
        assert_eq!(receipt.wait().unwrap().status, ActionStatus::Delivered);
    }
    assert_eq!(recycled.wait().unwrap().status, ActionStatus::Delivered);
    fs::remove_dir_all(path).unwrap();
}

/// A held provider with a counted release gate.  Each released provider call
/// consumes one budget unit, which lets the disconnect proof terminalize
/// precisely one accepted command before admitting its replacement.
struct CountedBlockingProvider {
    calls: Arc<AtomicUsize>,
    completed: Arc<AtomicUsize>,
    entered: Mutex<Option<std::sync::mpsc::SyncSender<()>>>,
    budget: Arc<(Mutex<usize>, Condvar)>,
}

impl CapabilityProvider for CountedBlockingProvider {
    fn execute(&self, request: BoundRequest) -> HostResult<ProviderOutcome> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if let Some(entered) = self.entered.lock().unwrap().take() {
            entered.send(()).unwrap();
        }
        let (budget, wake) = &*self.budget;
        let mut available = budget.lock().unwrap();
        while *available == 0 {
            available = wake.wait(available).unwrap();
        }
        *available -= 1;
        drop(available);
        self.completed.fetch_add(1, Ordering::Relaxed);
        Ok(ProviderOutcome {
            value: json!({"name":request.final_input["name"]}),
            receipt: None,
            effect_observed: false,
        })
    }

    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: true,
            cleanup_proven: false,
        })
    }

    fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        Ok(Reconciliation {
            disposition: "uncertain_no_receipt".into(),
            evidence: None,
        })
    }
}

fn wait_for_count(counter: &AtomicUsize, expected: usize, label: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while counter.load(Ordering::Relaxed) != expected {
        assert!(
            Instant::now() < deadline,
            "{label}: expected {expected}, got {}",
            counter.load(Ordering::Relaxed)
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn dropping_waiters_keeps_accepted_commands_at_capacity_until_terminal() {
    let path = root("disconnect-capacity");
    let descriptor = descriptor();
    let calls = Arc::new(AtomicUsize::new(0));
    let completed = Arc::new(AtomicUsize::new(0));
    let budget = Arc::new((Mutex::new(0), Condvar::new()));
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
        Box::new(CountedBlockingProvider {
            calls: calls.clone(),
            completed: completed.clone(),
            entered: Mutex::new(Some(entered_tx)),
            budget: budget.clone(),
        }),
        Arc::new(Projector),
    )
    .unwrap();
    let client = start_host_service(executor);

    // Fill K accepted nonterminal commands (the fixed pool holds W and the
    // rest remain FIFO-queued), then disconnect every subscriber.
    let first = client
        .try_invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    entered_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    let rest: Vec<_> = (0..HOST_COMMAND_CAPACITY - 1)
        .map(|_| {
            client
                .try_invoke(proposal(), DeliveryDirective::Deliver)
                .unwrap()
        })
        .collect();
    wait_for_count(
        &calls,
        HOST_SERVICE_WORKERS,
        "the fixed worker pool holds at most W disconnected commands",
    );
    drop(first);
    drop(rest);

    assert_eq!(
        client
            .try_invoke(proposal(), DeliveryDirective::Deliver)
            .unwrap_err()
            .code,
        "command_capacity",
        "waiter disconnect must not return a command-owned permit"
    );

    // Terminalize exactly one accepted command. Its service-owned permit
    // releases once even though there is no waiter, so exactly one new
    // admission succeeds and the next still refuses at K.
    let (available, wake) = &*budget;
    *available.lock().unwrap() = 1;
    wake.notify_one();
    let deadline = Instant::now() + Duration::from_secs(10);
    let replacement = loop {
        match client.try_invoke(proposal(), DeliveryDirective::Deliver) {
            Ok(invocation) => break invocation,
            Err(error) if error.code == "command_capacity" && Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(error) => panic!("one terminal command must free one admission: {error:?}"),
        }
    };
    assert_eq!(
        completed.load(Ordering::Relaxed),
        1,
        "the replacement must follow exactly one terminal command"
    );
    assert_eq!(
        client
            .try_invoke(proposal(), DeliveryDirective::Deliver)
            .unwrap_err()
            .code,
        "command_capacity"
    );
    drop(replacement);

    // Let every remaining accepted command terminalize before cleanup; no
    // receiver is required for either execution or permit release.
    *available.lock().unwrap() = HOST_COMMAND_CAPACITY;
    wake.notify_all();
    wait_for_count(
        &completed,
        HOST_COMMAND_CAPACITY + 1,
        "all disconnected commands terminalize",
    );
    let handle = client.handle();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !handle.inspect_pending().unwrap().is_empty() {
        assert!(
            Instant::now() < deadline,
            "all disconnected commands must reach terminal journal outcomes"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(client);
    std::thread::sleep(Duration::from_millis(50));
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn last_client_shutdown_joins_workers_without_replacement() {
    let path = root("orderly-shutdown");
    let descriptor = descriptor();
    let calls = Arc::new(AtomicUsize::new(0));
    let completed = Arc::new(AtomicUsize::new(0));
    let budget = Arc::new((Mutex::new(0), Condvar::new()));
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let host = HostExecutor::open(
        &path,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: None,
            turn_id: None,
            provider: descriptor.provider.clone(),
        },
        Arc::new(Catalog { descriptor }),
        Arc::new(PassingAdmission),
        Box::new(CountedBlockingProvider {
            calls: calls.clone(),
            completed: completed.clone(),
            entered: Mutex::new(Some(entered_tx)),
            budget: budget.clone(),
        }),
        Arc::new(Projector),
    )
    .unwrap();
    let client = start_host_service(host);
    let service = Arc::clone(&client.service);
    assert_eq!(
        service.worker_spawns.load(Ordering::Relaxed),
        HOST_SERVICE_WORKERS
    );
    // Hold W running commands and one FIFO-queued accepted command. Shutdown
    // must drain the queued command rather than only joining already-idle
    // workers.
    let accepted: Vec<_> = (0..HOST_SERVICE_WORKERS + 1)
        .map(|_| {
            client
                .try_invoke(proposal(), DeliveryDirective::Deliver)
                .unwrap()
        })
        .collect();
    entered_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    wait_for_count(
        &calls,
        HOST_SERVICE_WORKERS,
        "the extra accepted command remains FIFO-queued before shutdown",
    );

    // Last-client drop closes the service sender and blocks until drain/join.
    // Release after shutdown starts, proving accepted queued work terminalizes
    // before the service-owned supervisor can return.
    let (shutdown_done_tx, shutdown_done_rx) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        drop(client);
        let _ = shutdown_done_tx.send(());
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    while !service.shutting_down.load(Ordering::Acquire) {
        assert!(Instant::now() < deadline, "last-client shutdown must start");
        std::thread::sleep(Duration::from_millis(5));
    }
    let (available, wake) = &*budget;
    *available.lock().unwrap() = HOST_SERVICE_WORKERS + 1;
    wake.notify_all();
    shutdown_done_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("shutdown must drain and join");
    for invocation in accepted {
        assert_eq!(invocation.wait().unwrap().status, ActionStatus::Delivered);
    }
    assert_eq!(
        completed.load(Ordering::Relaxed),
        HOST_SERVICE_WORKERS + 1,
        "every accepted running and queued command terminalizes before join"
    );
    assert!(service.shutting_down.load(Ordering::Acquire));
    assert!(
        service.supervisor.lock().unwrap().is_none(),
        "last-client shutdown joins the supervisor"
    );
    assert_eq!(
        service.worker_spawns.load(Ordering::Relaxed),
        HOST_SERVICE_WORKERS,
        "orderly close never replaces a normal receiver-close worker"
    );
    fs::remove_dir_all(path).unwrap();
}

/// A provider that stalls one named action while letting all others through,
/// so a test can hold exactly one worker and prove the rest of the pool and
/// the controls stay live.
struct SelectiveStallProvider {
    calls: Arc<AtomicUsize>,
    entered: Mutex<Option<std::sync::mpsc::SyncSender<()>>>,
    release: Arc<(Mutex<bool>, Condvar)>,
}

impl CapabilityProvider for SelectiveStallProvider {
    fn execute(&self, request: BoundRequest) -> HostResult<ProviderOutcome> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if request.final_input.get("name").and_then(Value::as_str) == Some("stall") {
            if let Some(entered) = self.entered.lock().unwrap().take() {
                entered.send(()).unwrap();
            }
            let (lock, condition) = &*self.release;
            let mut released = lock.lock().unwrap();
            while !*released {
                released = condition.wait(released).unwrap();
            }
        }
        Ok(ProviderOutcome {
            value: json!({"name":request.final_input["name"]}),
            receipt: None,
            effect_observed: true,
        })
    }
    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: true,
            cleanup_proven: false,
        })
    }
    fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        Ok(Reconciliation {
            disposition: "uncertain_no_receipt".into(),
            evidence: None,
        })
    }
}

#[test]
fn independent_work_completes_while_one_dispatch_is_held() {
    let path = root("one-hold");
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
        Box::new(SelectiveStallProvider {
            calls: calls.clone(),
            entered: Mutex::new(Some(entered_tx)),
            release: release.clone(),
        }),
        Arc::new(Projector),
    )
    .unwrap();
    let client = start_host_service(executor);
    // Hold exactly one worker inside the provider.
    let mut stalled = proposal();
    stalled.input = json!({"name":"stall"});
    let held = client
        .try_invoke(stalled, DeliveryDirective::Deliver)
        .unwrap();
    entered_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    // Independent work on another worker completes while that one is held,
    // and repeated inspect/stop stay responsive throughout.
    let fast = client
        .try_invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    assert_eq!(fast.wait().unwrap().status, ActionStatus::Delivered);
    let handle = client.handle();
    for _ in 0..20 {
        let started = Instant::now();
        handle.inspect_pending().unwrap();
        handle.stop().unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
    }
    assert_eq!(handle.accepted_control_count(), 40);
    let (lock, condition) = &*release;
    *lock.lock().unwrap() = true;
    condition.notify_all();
    assert_eq!(held.wait().unwrap().status, ActionStatus::Delivered);
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    fs::remove_dir_all(path).unwrap();
}

/// A provider that panics a bounded number of times before succeeding, so
/// the panic-terminalization path is exercisable without killing a worker.
struct PanickingProvider {
    calls: Arc<AtomicUsize>,
    panics_remaining: AtomicUsize,
}

impl CapabilityProvider for PanickingProvider {
    fn execute(&self, request: BoundRequest) -> HostResult<ProviderOutcome> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if self.panics_remaining.fetch_sub(1, Ordering::Relaxed) > 0 {
            panic!("injected provider panic for terminalization proof");
        }
        Ok(ProviderOutcome {
            value: json!({"name":request.final_input["name"]}),
            receipt: None,
            effect_observed: true,
        })
    }
    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: true,
            cleanup_proven: false,
        })
    }
    fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        Ok(Reconciliation {
            disposition: "uncertain_no_receipt".into(),
            evidence: None,
        })
    }
}

fn panicking_executor(
    path: &std::path::Path,
    calls: Arc<AtomicUsize>,
    panics: usize,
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
        Box::new(PanickingProvider {
            calls,
            panics_remaining: AtomicUsize::new(panics),
        }),
        Arc::new(Projector),
    )
    .unwrap()
}

#[test]
fn provider_panic_terminalizes_uncertain_and_stays_reconcilable() {
    let path = root("panic-terminal");
    let calls = Arc::new(AtomicUsize::new(0));
    let host = panicking_executor(&path, calls, 1);
    // The waiter completes with the terminal record, never an error: after
    // durable Running the action is live OutcomeUncertain, with no outcome
    // claimed and no Failed invented when an effect may have occurred.
    let record = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    assert_eq!(record.status, ActionStatus::OutcomeUncertain);
    assert!(record.provider_outcome.is_none());
    let history = host.ledger_history(&record.action_id).unwrap();
    let tail: Vec<ActionStatus> = history.iter().map(|record| record.status).collect();
    assert!(tail.len() >= 2, "history must show the run: {tail:?}");
    assert_eq!(
        tail[tail.len() - 2..],
        [ActionStatus::Running, ActionStatus::OutcomeUncertain]
    );
    // Reconciliation remains possible: the provider answer is recorded and
    // the action stays honestly uncertain rather than refused.
    let reconciled = host.reconcile_uncertain(&record.action_id).unwrap();
    assert_eq!(reconciled.status, ActionStatus::OutcomeUncertain);
    assert!(reconciled.reconciliation.is_some());
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn panicking_service_worker_survives_and_later_work_succeeds() {
    let path = root("panic-service");
    let calls = Arc::new(AtomicUsize::new(0));
    let client = start_host_service(panicking_executor(&path, calls.clone(), 1));
    // The waiter completes with the terminal uncertain record even though
    // the provider blew up mid-action...
    let panicked = client
        .try_invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    assert_eq!(
        panicked.wait().unwrap().status,
        ActionStatus::OutcomeUncertain
    );
    // ...and the same pool serves later work: the panic killed no worker.
    let recovered = client
        .try_invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    assert_eq!(recovered.wait().unwrap().status, ActionStatus::Delivered);
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn lost_worker_resolves_waiter_honestly_and_pool_recovers() {
    use super::{ABANDON_ACCEPTED_COMMAND, ABANDON_TEST_LOCK};
    let _serial = ABANDON_TEST_LOCK.lock().unwrap();
    let path = root("worker-loss");
    let calls = Arc::new(AtomicUsize::new(0));
    let executor = panicking_executor(&path, calls.clone(), 0);
    let target = executor.run_root();
    let client = start_host_service(executor);
    // Kill exactly one worker while it holds an accepted command. Only the
    // pulling worker can trip the hook; every other worker stays parked in
    // recv, so the loss is deterministic.
    *ABANDON_ACCEPTED_COMMAND.lock().unwrap() = Some(target);
    let doomed = client
        .try_invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    // The waiter resolves with an honest terminal loss error instead of
    // hanging; the watchdog keeps a broken supervisor from hanging the test.
    let (done, settled) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = done.send(doomed.wait());
    });
    let outcome = settled
        .recv_timeout(Duration::from_secs(10))
        .expect("lost worker waiter must resolve");
    assert_eq!(outcome.unwrap_err().code, "worker_lost");
    wait_for_count(
        &client.service.worker_spawns,
        HOST_SERVICE_WORKERS + 1,
        "a live worker loss replaces exactly its fixed-pool slot",
    );
    // The supervisor replaced the lost worker: later work succeeds on a
    // whole pool, and the lost command's permit was freed at its honest
    // worker-loss terminal service outcome rather than by waiter receipt.
    let recovered = client
        .try_invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    assert_eq!(recovered.wait().unwrap().status, ActionStatus::Delivered);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn worker_loss_during_last_client_shutdown_still_resolves_honestly() {
    use super::{ABANDON_ACCEPTED_COMMAND, ABANDON_READY, ABANDON_RELEASE, ABANDON_TEST_LOCK};
    let _serial = ABANDON_TEST_LOCK.lock().unwrap();
    let path = root("worker-loss-shutdown-race");
    let calls = Arc::new(AtomicUsize::new(0));
    let executor = panicking_executor(&path, calls, 0);
    let target = executor.run_root();
    let client = start_host_service(executor);
    let service = Arc::clone(&client.service);
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
    *ABANDON_READY.lock().unwrap() = Some(ready_tx);
    *ABANDON_RELEASE.lock().unwrap() = Some(release_rx);
    *ABANDON_ACCEPTED_COMMAND.lock().unwrap() = Some(target);
    let doomed = client
        .try_invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    // The worker has registered the accepted command but is paused before its
    // injected panic. Keep the receiver alive while last-client shutdown
    // starts, then trigger the loss at that exact race boundary.
    ready_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let (shutdown_done_tx, shutdown_done_rx) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        drop(client);
        let _ = shutdown_done_tx.send(());
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    while !service.shutting_down.load(Ordering::Acquire) {
        assert!(Instant::now() < deadline, "last-client shutdown must start");
        std::thread::sleep(Duration::from_millis(5));
    }
    release_tx.send(()).unwrap();
    assert_eq!(
        doomed.wait().unwrap_err().code,
        "worker_lost",
        "panic during shutdown must still resolve the registered command"
    );
    shutdown_done_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("shutdown must join after resolving loss");
    assert!(service.supervisor.lock().unwrap().is_none());
    assert_eq!(
        service.worker_spawns.load(Ordering::Relaxed),
        HOST_SERVICE_WORKERS,
        "shutdown never replaces a worker lost after admission closed"
    );
    assert_eq!(
        *service.permits.available.lock().unwrap(),
        HOST_COMMAND_CAPACITY,
        "worker-loss resolution releases the command permit exactly once"
    );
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
    let host = HostExecutor::open(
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
    let host = HostExecutor::open(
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
    let host = executor(&path, Arc::new(PassingAdmission), calls);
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
    let host = executor(&path, Arc::new(PassingAdmission), calls);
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
    let host = executor(&path, Arc::new(PassingAdmission), calls);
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
    let host = executor(&path, Arc::new(PassingAdmission), calls);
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
    let host = HostExecutor::open(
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
        let host = HostExecutor::open(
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
    let host = host;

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

struct OversizedEffectProvider;
impl CapabilityProvider for OversizedEffectProvider {
    fn execute(&self, _: BoundRequest) -> HostResult<ProviderOutcome> {
        Ok(ProviderOutcome {
            // Deliberately just over the inline ceiling, never the historical
            // multi-gigabyte incident.  It crossed the provider effect point.
            value: json!({"name":"x".repeat((INLINE_PAYLOAD_LIMIT + 1) as usize)}),
            receipt: Some(json!({"receipt":"effect-observed"})),
            effect_observed: true,
        })
    }
    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: false,
            cleanup_proven: false,
        })
    }
    fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        Ok(Reconciliation {
            disposition: "effect_confirmed".into(),
            evidence: None,
        })
    }
}

struct OverCaptureEffectProvider;
impl CapabilityProvider for OverCaptureEffectProvider {
    fn execute(&self, _: BoundRequest) -> HostResult<ProviderOutcome> {
        Ok(ProviderOutcome {
            value: json!({"name":"x".repeat((CAPTURE_LIMIT + 1) as usize)}),
            receipt: None,
            effect_observed: true,
        })
    }
    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: false,
            cleanup_proven: false,
        })
    }
    fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        Ok(Reconciliation {
            disposition: "effect_confirmed".into(),
            evidence: None,
        })
    }
}

struct UniqueOversizedEffectProvider(AtomicUsize);
impl CapabilityProvider for UniqueOversizedEffectProvider {
    fn execute(&self, _: BoundRequest) -> HostResult<ProviderOutcome> {
        let call = self.0.fetch_add(1, Ordering::Relaxed);
        Ok(ProviderOutcome {
            value: json!({"call":call,"name":"x".repeat((INLINE_PAYLOAD_LIMIT + 10) as usize)}),
            receipt: None,
            effect_observed: true,
        })
    }
    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: false,
            cleanup_proven: false,
        })
    }
    fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        Ok(Reconciliation {
            disposition: "effect_confirmed".into(),
            evidence: None,
        })
    }
}

#[test]
fn oversized_invalid_effect_is_captured_once_and_its_effect_fact_survives() {
    let path = root("bounded-invalid-effect");
    let host = HostExecutor::open(
        &path,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: None,
            turn_id: None,
            provider: descriptor().provider.clone(),
        },
        Arc::new(Catalog {
            descriptor: descriptor(),
        }),
        Arc::new(PassingAdmission),
        Box::new(OversizedEffectProvider),
        Arc::new(Projector),
    )
    .unwrap();
    let returned = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    assert!(returned.facts.externally_effected);
    let durable = host.inspect_ledger(&returned.action_id).unwrap().unwrap();
    assert!(durable.facts.externally_effected);
    assert_eq!(
        durable.delivered_projection.unwrap().value["status"],
        "effect_known_output_invalid"
    );
    let fact = durable
        .payload_facts
        .iter()
        .find(|fact| fact.field == "provider_output")
        .unwrap();
    assert_eq!(fact.disposition, "captured");
    assert!(fact.original_bytes > INLINE_PAYLOAD_LIMIT);
    let store = SqliteActionStore::open(&path).unwrap();
    assert!(store.capture_bytes().unwrap() <= CAPTURE_TOTAL_LIMIT);
    assert!(store.storage_bytes() <= ACTION_JOURNAL_LIMIT);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn effect_larger_than_a_capture_is_truthfully_omitted() {
    let path = root("over-capture-effect");
    let host = HostExecutor::open(
        &path,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: None,
            turn_id: None,
            provider: descriptor().provider.clone(),
        },
        Arc::new(Catalog {
            descriptor: descriptor(),
        }),
        Arc::new(PassingAdmission),
        Box::new(OverCaptureEffectProvider),
        Arc::new(Projector),
    )
    .unwrap();
    let returned = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    let durable = host.inspect_ledger(&returned.action_id).unwrap().unwrap();
    assert!(durable.facts.externally_effected);
    assert_eq!(
        durable.delivered_projection.unwrap().value["status"],
        "effect_known_capture_omitted"
    );
    assert_eq!(
        durable
            .payload_facts
            .iter()
            .find(|fact| fact.field == "provider_output")
            .unwrap()
            .omission_reason
            .as_deref(),
        Some("omitted_over_capture_limit")
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn transformed_decision_is_bounded_on_disk_but_dispatches_the_original_value() {
    let path = root("oversized-transformed-decision");
    let mut descriptor = descriptor();
    descriptor.input_schema = json!({"type":"object","properties":{"blob":{"type":"string"}},"required":["blob"],"additionalProperties":false});
    descriptor.max_input_bytes = CAPTURE_LIMIT;
    let mut transformed_proposal = proposal();
    transformed_proposal.capability = descriptor.id.clone();
    transformed_proposal.input = json!({"blob":"small"});
    let seen_bytes = Arc::new(AtomicUsize::new(0));
    let host = HostExecutor::open(
        &path,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: None,
            turn_id: None,
            provider: descriptor.provider.clone(),
        },
        Arc::new(Catalog { descriptor }),
        Arc::new(OversizedTransform),
        Box::new(OversizedTransformProvider {
            seen_bytes: seen_bytes.clone(),
        }),
        Arc::new(Projector),
    )
    .unwrap();
    let returned = host
        .invoke(transformed_proposal, DeliveryDirective::Deliver)
        .unwrap();
    assert!(seen_bytes.load(Ordering::Relaxed) > INLINE_PAYLOAD_LIMIT as usize);
    let durable = host.inspect_ledger(&returned.action_id).unwrap().unwrap();
    let Some(Decision::Proceed { final_input, .. }) = durable.decision else {
        panic!("proceed decision persisted")
    };
    assert_eq!(final_input["status"], "captured");
    assert_eq!(
        durable
            .payload_facts
            .iter()
            .filter(|fact| fact.field == "tool_result")
            .count(),
        1,
        "decision and final request share one durable payload fact"
    );
    let database = rusqlite::Connection::open(path.join("host/action-journal.sqlite3")).unwrap();
    for table in ["action_records", "action_events"] {
        let mut statement = database
            .prepare(&format!("SELECT record_json FROM {table}"))
            .unwrap();
        let rows: Vec<String> = statement
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(
            rows.iter()
                .all(|row| row.len() as u64 <= INLINE_PAYLOAD_LIMIT)
        );
    }
    assert!(
        host.ledger_history(&returned.action_id)
            .unwrap()
            .iter()
            .all(|record| match record.decision.as_ref() {
                Some(Decision::Proceed { final_input, .. }) => {
                    final_input["status"] == "payload_not_retained_in_history"
                }
                _ => true,
            })
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn history_rows_keep_only_the_facts_known_at_each_transition() {
    let path = root("truthful-history");
    let host = executor(
        &path,
        Arc::new(PassingAdmission),
        Arc::new(AtomicUsize::new(0)),
    );
    let record = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    let history = host.ledger_history(&record.action_id).unwrap();
    let proposed = history.first().unwrap();
    assert_eq!(proposed.status, ActionStatus::Proposed);
    assert!(!proposed.facts.externally_effected);
    assert!(!proposed.facts.delivered);
    assert!(proposed.provider_outcome.is_none());
    assert!(proposed.delivered_projection.is_none());
    let delivered = history.last().unwrap();
    assert_eq!(delivered.status, ActionStatus::Delivered);
    assert!(delivered.facts.externally_effected);
    assert!(delivered.facts.delivered);
    assert!(delivered.provider_outcome.is_some());
    assert!(delivered.delivered_projection.is_some());
    let sequence_and_status: Vec<_> = history
        .iter()
        .map(|record| (record.sequence, record.status, record.facts.clone()))
        .collect();
    drop(host);
    let reopened = SqliteActionStore::open(&path).unwrap();
    let restored = reopened.history(&record.action_id).unwrap();
    assert_eq!(
        restored
            .iter()
            .map(|record| (record.sequence, record.status, record.facts.clone()))
            .collect::<Vec<_>>(),
        sequence_and_status
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn legacy_migration_sanitizes_every_payload_field_with_the_shared_policy() {
    let path = root("legacy-full-payload-migration");
    let action_id = ActionId::parse("action:legacy-large").unwrap();
    let mut record = ActionRecord {
        action_id: action_id.clone(),
        record_version: 2,
        sequence: 1,
        created_at_ms: 1,
        updated_at_ms: 2,
        status: ActionStatus::Delivered,
        original_proposal: proposal(),
        decision: None,
        rule_observations: vec![],
        final_request: None,
        provider_outcome: Some(ProviderOutcome {
            value: json!({"output":"o".repeat((INLINE_PAYLOAD_LIMIT + 10) as usize)}),
            receipt: Some(json!({"receipt":"r".repeat((INLINE_PAYLOAD_LIMIT + 10) as usize)})),
            effect_observed: true,
        }),
        reconciliation: Some(Reconciliation {
            disposition: "effect_confirmed".into(),
            evidence: Some(json!({"observation":"e".repeat((CAPTURE_LIMIT + 10) as usize)})),
        }),
        delivered_projection: Some(DeliveredProjection {
            value: json!({"projection":"p".repeat((INLINE_PAYLOAD_LIMIT + 10) as usize)}),
            capture_id: None,
            truncated: false,
        }),
        delivery_attempts: vec![],
        cancellation_observations: vec![],
        deferred_owner: None,
        facts: ActionFacts {
            accepted: true,
            committed: true,
            saved: false,
            externally_effected: true,
            delivered: true,
        },
        payload_facts: vec![],
        correlation: None,
        outcome_sequence: None,
    };
    record.original_proposal.input =
        json!({"request":"q".repeat((INLINE_PAYLOAD_LIMIT + 10) as usize)});
    let mut proposed = record.clone();
    proposed.record_version = 1;
    proposed.updated_at_ms = 1;
    proposed.status = ActionStatus::Proposed;
    proposed.provider_outcome = None;
    proposed.reconciliation = None;
    proposed.delivered_projection = None;
    proposed.facts = ActionFacts::default();
    proposed.original_proposal.input =
        json!({"request":"old".repeat((INLINE_PAYLOAD_LIMIT + 10) as usize)});
    let host_dir = path.join("host");
    fs::create_dir_all(&host_dir).unwrap();
    let connection = rusqlite::Connection::open(host_dir.join("action-journal.sqlite3")).unwrap();
    connection.execute_batch("CREATE TABLE action_events (sequence INTEGER PRIMARY KEY AUTOINCREMENT, action_id TEXT NOT NULL, record_version INTEGER NOT NULL, status TEXT NOT NULL, record_json TEXT NOT NULL, created_at_ms INTEGER NOT NULL, UNIQUE(action_id, record_version));").unwrap();
    connection.execute("INSERT INTO action_events(action_id,record_version,status,record_json,created_at_ms) VALUES(?1,?2,?3,?4,?5)", rusqlite::params![action_id.as_str(), 1i64, "Proposed", serde_json::to_string(&proposed).unwrap(), 1i64]).unwrap();
    connection.execute("INSERT INTO action_events(action_id,record_version,status,record_json,created_at_ms) VALUES(?1,?2,?3,?4,?5)", rusqlite::params![action_id.as_str(), 2i64, "Delivered", serde_json::to_string(&record).unwrap(), 2i64]).unwrap();
    drop(connection);
    let store = SqliteActionStore::open(&path).unwrap();
    let migrated = store.inspect(&action_id).unwrap().unwrap();
    assert!(
        migrated.facts.committed && migrated.facts.externally_effected && migrated.facts.delivered
    );
    assert_eq!(
        migrated
            .payload_facts
            .iter()
            .find(|fact| fact.field == "provider_output")
            .unwrap()
            .disposition,
        "captured"
    );
    assert_eq!(
        migrated
            .payload_facts
            .iter()
            .find(|fact| fact.field == "provider_receipt")
            .unwrap()
            .disposition,
        "captured"
    );
    assert_eq!(
        migrated
            .payload_facts
            .iter()
            .find(|fact| fact.field == "model_visible_capture")
            .unwrap()
            .disposition,
        "captured"
    );
    assert_eq!(
        migrated
            .payload_facts
            .iter()
            .find(|fact| fact.field == "native_observation")
            .unwrap()
            .omission_reason
            .as_deref(),
        Some("omitted_over_capture_limit")
    );
    assert!(store.storage_bytes() <= ACTION_JOURNAL_LIMIT);
    assert!(store.capture_bytes().unwrap() <= CAPTURE_TOTAL_LIMIT);
    let history = store.history(&action_id).unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].status, ActionStatus::Proposed);
    assert!(!history[0].facts.externally_effected);
    assert!(history[0].provider_outcome.is_none());
    let old_capture_sha = history[0].original_proposal.input["sha256"]
        .as_str()
        .unwrap();
    assert!(
        !path
            .join("host/captures")
            .join(format!("{old_capture_sha}.json"))
            .exists(),
        "migration GC removes capture bodies referenced only by compact history"
    );
    let current_capture = migrated
        .payload_facts
        .iter()
        .find(|fact| fact.field == "request")
        .unwrap()
        .capture_id
        .as_ref()
        .unwrap();
    assert!(
        path.join("host/captures")
            .join(format!(
                "{}.json",
                current_capture.as_str().trim_start_matches("capture:")
            ))
            .exists()
    );
    drop(store);
    let reopened = SqliteActionStore::open(&path).unwrap();
    assert_eq!(
        reopened
            .history(&action_id)
            .unwrap()
            .iter()
            .map(|entry| entry.sequence)
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn retired_captured_action_refuses_as_retired_terminal_not_unknown() {
    let path = root("retired-capture");
    let host = HostExecutor::open(
        &path,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: None,
            turn_id: None,
            provider: descriptor().provider.clone(),
        },
        Arc::new(Catalog {
            descriptor: descriptor(),
        }),
        Arc::new(PassingAdmission),
        Box::new(UniqueOversizedEffectProvider(AtomicUsize::new(0))),
        Arc::new(Projector),
    )
    .unwrap();
    let retired = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    let connection = rusqlite::Connection::open(path.join("host/action-journal.sqlite3")).unwrap();
    connection
        .execute(
            "UPDATE action_records SET terminal_at_ms=0 WHERE action_id=?1",
            [retired.action_id.as_str()],
        )
        .unwrap();
    drop(connection);
    let _ = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    let error = host.retry_delivery(&retired.action_id).unwrap_err();
    assert_eq!(error.code, "retired_terminal");
    assert_eq!(
        host.reconcile_uncertain(&retired.action_id)
            .unwrap_err()
            .code,
        "retired_terminal"
    );
    assert_eq!(
        host.inspect_ledger(&retired.action_id).unwrap_err().code,
        "retired_terminal"
    );
    let compact = host
        .inspect_retired_action(&retired.action_id)
        .unwrap()
        .unwrap();
    assert_eq!(compact.facts, retired.facts);
    assert!(compact.facts.externally_effected);
    assert!(compact.expires_at_ms > compact.retired_at_ms);
    let handle = host.handle();
    drop(host);
    let reopened_compact = handle
        .inspect_retired_action(&retired.action_id)
        .unwrap()
        .unwrap();
    assert_eq!(reopened_compact, compact);
    let store = SqliteActionStore::open(&path).unwrap();
    let tombstone = store.retired(&retired.action_id).unwrap().unwrap();
    assert!(
        tombstone
            .payload_facts
            .iter()
            .all(|fact| fact.capture_id.is_none())
    );
    let expired_sha = tombstone
        .payload_facts
        .iter()
        .find(|fact| fact.field == "provider_output")
        .unwrap()
        .sha256
        .clone();
    assert!(
        !path
            .join("host/captures")
            .join(format!("{expired_sha}.json"))
            .exists()
    );
    drop(store);
    let reopened = SqliteActionStore::open(&path).unwrap();
    assert!(reopened.retired(&retired.action_id).unwrap().is_some());
    assert!(
        tombstone
            .payload_facts
            .iter()
            .any(|fact| fact.omission_reason.as_deref()
                == Some("capture_expired_after_terminal_retirement"))
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn legacy_host_events_move_idempotently_to_the_separate_journal_on_reopen() {
    let path = root("legacy-host-events");
    let host_dir = path.join("host");
    fs::create_dir_all(&host_dir).unwrap();
    let connection = rusqlite::Connection::open(host_dir.join("action-journal.sqlite3")).unwrap();
    connection.execute_batch("CREATE TABLE action_events (sequence INTEGER PRIMARY KEY AUTOINCREMENT, action_id TEXT NOT NULL, record_version INTEGER NOT NULL, status TEXT NOT NULL, record_json TEXT NOT NULL, created_at_ms INTEGER NOT NULL, UNIQUE(action_id, record_version)); CREATE TABLE host_events (sequence INTEGER PRIMARY KEY, event_json TEXT NOT NULL);").unwrap();
    let event = HostEvent::Terminal {
        sequence: 7,
        name: "legacy_terminal".into(),
    };
    connection
        .execute(
            "INSERT INTO host_events(sequence,event_json) VALUES(?1,?2)",
            rusqlite::params![7i64, serde_json::to_string(&event).unwrap()],
        )
        .unwrap();
    drop(connection);
    let store = SqliteActionStore::open(&path).unwrap();
    assert_eq!(store.replay_host_events().unwrap(), vec![event.clone()]);
    drop(store);
    let reopened = SqliteActionStore::open(&path).unwrap();
    assert_eq!(reopened.replay_host_events().unwrap(), vec![event]);
    let legacy = rusqlite::Connection::open(path.join("host/action-journal.sqlite3")).unwrap();
    let old_count: i64 = legacy
        .query_row("SELECT COUNT(*) FROM host_events", [], |row| row.get(0))
        .unwrap();
    assert_eq!(old_count, 0);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn terminal_retirement_accepts_more_than_the_old_lifetime_limit() {
    // The old host refused a new action once ACTION_RETENTION_LIMIT actions
    // were retained. Retain exactly that many terminal actions (one real
    // delivered action plus bulk copies of it, compact enough that the row
    // ceiling, not the byte ceiling, governs), then invoke once more: it must
    // deliver the action the old cap refused, and terminal retirement must
    // bring the journal back within the row ceiling.
    let path = root("sustained-terminal-retirement");
    let calls = Arc::new(AtomicUsize::new(0));
    let host = executor(&path, Arc::new(PassingAdmission), calls.clone());
    let first = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    assert_eq!(first.status, ActionStatus::Delivered);
    let store = SqliteActionStore::open(&path).unwrap();
    let mut connection = rusqlite::Connection::open(store.path()).unwrap();
    copy_terminal_action(
        &mut connection,
        first.action_id.as_str(),
        ACTION_RETENTION_LIMIT - 1,
    );
    let records = |connection: &rusqlite::Connection| -> i64 {
        connection
            .query_row("SELECT COUNT(*) FROM action_records", [], |row| row.get(0))
            .unwrap()
    };
    assert_eq!(records(&connection), ACTION_RETENTION_LIMIT as i64);

    let beyond = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    assert_eq!(beyond.status, ActionStatus::Delivered);
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    let count = records(&connection);
    assert!(
        count <= ACTION_RETENTION_LIMIT as i64,
        "terminal retirement must bring the journal back within the row ceiling: {count}"
    );
    let retired: i64 = connection
        .query_row("SELECT COUNT(*) FROM action_tombstones", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert!(
        retired > 0,
        "sustained use must exercise terminal retirement"
    );
    assert!(store.storage_bytes() <= ACTION_JOURNAL_LIMIT);
    fs::remove_dir_all(path).unwrap();
}

/// Adds `copies` terminal actions to the journal in one transaction, each a
/// copy of `source`'s record and its latest journal event under a fresh action
/// id and its own sequence, so a test can reach the retention limit without
/// that many invokes.
fn copy_terminal_action(connection: &mut rusqlite::Connection, source: &str, copies: u64) {
    let tx = connection.transaction().unwrap();
    let events: Vec<(i64, String, String, i64)> = {
        let mut statement = tx
            .prepare(
                "SELECT record_version,status,record_json,created_at_ms FROM action_events WHERE action_id=?1 ORDER BY record_version DESC LIMIT 1",
            )
            .unwrap();
        statement
            .query_map([source], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    let (version, status, created, updated, terminal, record): (
        i64,
        String,
        i64,
        i64,
        Option<i64>,
        String,
    ) = tx
        .query_row(
            "SELECT record_version,status,created_at_ms,updated_at_ms,terminal_at_ms,record_json FROM action_records WHERE action_id=?1",
            [source],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .unwrap();
    let retarget = |json: &str, id: &str, sequence: i64| -> String {
        if json == "{}" {
            return json.to_owned();
        }
        let mut value: Value = serde_json::from_str(&json.replace(source, id)).unwrap();
        value["sequence"] = json!(sequence);
        value.to_string()
    };
    for _ in 0..copies {
        let id = format!("action:{}", Uuid::new_v4().simple());
        let mut sequence = 0;
        for (event_version, event_status, json, at) in &events {
            tx.execute(
                "INSERT INTO action_events(action_id,record_version,status,record_json,created_at_ms) VALUES(?1,?2,?3,'{}',?4)",
                rusqlite::params![id, event_version, event_status, at],
            )
            .unwrap();
            sequence = tx.last_insert_rowid();
            tx.execute(
                "UPDATE action_events SET record_json=?1 WHERE sequence=?2",
                rusqlite::params![retarget(json, &id, sequence), sequence],
            )
            .unwrap();
        }
        tx.execute(
            "INSERT INTO action_records(action_id,record_version,sequence,status,created_at_ms,updated_at_ms,terminal_at_ms,record_json) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
            rusqlite::params![
                id,
                version,
                sequence,
                status,
                created,
                updated,
                terminal,
                retarget(&record, &id, sequence)
            ],
        )
        .unwrap();
    }
    tx.commit().unwrap();
}

#[test]
fn host_events_are_independently_retired_at_the_terminal_limit() {
    let path = root("event-retention");
    let mut store = SqliteActionStore::open(&path).unwrap();
    for sequence in 1..=(ACTION_RETENTION_LIMIT + 1) {
        store
            .append_host_event(&HostEvent::Terminal {
                sequence,
                name: "done".into(),
            })
            .unwrap();
    }
    assert_eq!(
        store.replay_host_events().unwrap().len(),
        ACTION_RETENTION_LIMIT as usize
    );
    assert!(store.event_storage_bytes() <= EVENT_JOURNAL_LIMIT);
    fs::remove_dir_all(path).unwrap();
}

/// Steers the host from inside the provider call: the resident caller's
/// captured generation retires while its effect is in flight.
struct SteeringProvider {
    handle: Arc<Mutex<Option<HostHandle>>>,
    calls: Arc<AtomicUsize>,
}
impl CapabilityProvider for SteeringProvider {
    fn execute(&self, request: BoundRequest) -> HostResult<ProviderOutcome> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.handle.lock().unwrap().as_ref().unwrap().steer();
        Ok(ProviderOutcome {
            value: json!({"name":request.final_input["name"]}),
            receipt: None,
            effect_observed: true,
        })
    }
    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: false,
            cleanup_proven: false,
        })
    }
    fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        Ok(Reconciliation {
            disposition: "uncertain_no_receipt".into(),
            evidence: None,
        })
    }
}

fn resident_caller(instance: &ActorInstanceId, turn: &TurnId) -> CallerContext {
    CallerContext {
        workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
        caller_id: CallerId::parse("caller:resident").unwrap(),
        actor_id: Some(ActorId::parse("actor:resident").unwrap()),
        actor_instance_id: Some(instance.clone()),
        assignment_id: Some(AssignmentId::parse("assignment:resident").unwrap()),
        turn_id: Some(turn.clone()),
        call_id: Some(CallId::parse("call:resident").unwrap()),
        steering_generation: SteeringGeneration(0),
    }
}

// cardo-agent v1 §3.6: resident callers keep their in-process retirement
// fence. An effect that lands after the resident's steering generation
// retired keeps its fact but is never projected as a current result; a
// direct caller under the same steer is projected normally.
#[test]
fn retired_steering_suppresses_a_resident_callers_late_result() {
    let path = root("retired-steering-suppression");
    let calls = Arc::new(AtomicUsize::new(0));
    let slot = Arc::new(Mutex::new(None));
    let instance = ActorInstanceId::parse("actor-instance:resident").unwrap();
    let turn = TurnId::parse("turn:resident").unwrap();
    let descriptor = descriptor();
    let host = HostExecutor::open(
        &path,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: Some(instance.clone()),
            turn_id: Some(turn.clone()),
            provider: descriptor.provider.clone(),
        },
        Arc::new(Catalog { descriptor }),
        Arc::new(PassingAdmission),
        Box::new(SteeringProvider {
            handle: slot.clone(),
            calls: calls.clone(),
        }),
        Arc::new(Projector),
    )
    .unwrap();
    *slot.lock().unwrap() = Some(host.handle());

    let mut resident = proposal();
    resident.caller = resident_caller(&instance, &turn);
    let record = host.invoke(resident, DeliveryDirective::Deliver).unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(record.facts.externally_effected, "the effect fact is kept");
    let projection = record.delivered_projection.clone().unwrap().value;
    assert_eq!(projection["status"], "suppressed");
    assert_eq!(projection["code"], "retired_binding_after_effect");

    let direct = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(
        direct.delivered_projection.unwrap().value,
        json!({"name":"note"})
    );
    fs::remove_dir_all(path).unwrap();
}

/// Returns a provider output of a fixed size, so the journal must inline,
/// capture or omit it.
struct SizedProvider(usize);
impl CapabilityProvider for SizedProvider {
    fn execute(&self, _: BoundRequest) -> HostResult<ProviderOutcome> {
        Ok(ProviderOutcome {
            value: json!({"name":"x".repeat(self.0)}),
            receipt: None,
            effect_observed: true,
        })
    }
    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: false,
            cleanup_proven: false,
        })
    }
    fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        Ok(Reconciliation {
            disposition: "uncertain_no_receipt".into(),
            evidence: None,
        })
    }
}

/// Dies between the durable OutcomeKnown append and DeliveryPending.
struct DyingProjector;
impl ResultProjector for DyingProjector {
    fn project(&self, _: ProviderOutcome, _: u64) -> HostResult<DeliveredProjection> {
        panic!("the host dies before projecting");
    }
}

fn sized_executor(path: &Path, size: usize, projector: Arc<dyn ResultProjector>) -> HostExecutor {
    let mut descriptor = descriptor();
    descriptor.max_output_bytes = 4 * CAPTURE_LIMIT;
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
        Box::new(SizedProvider(size)),
        projector,
    )
    .unwrap()
}

fn fact<'a>(record: &'a ActionRecord, field: &str) -> &'a PayloadFact {
    record
        .payload_facts
        .iter()
        .find(|fact| fact.field == field)
        .unwrap()
}

/// Leaves one action durably at OutcomeKnown, as a crash would, and returns
/// it after the next executor's reopen.
fn reopened_after_known(name: &str, size: usize) -> (PathBuf, ActionRecord, ActionRecord) {
    let path = root(name);
    let host = sized_executor(&path, size, Arc::new(DyingProjector));
    let died = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        host.invoke(proposal(), DeliveryDirective::Deliver)
    }));
    assert!(died.is_err());
    drop(host);
    let host = sized_executor(&path, size, Arc::new(Projector));
    let known = host.unresolved().unwrap().pop().unwrap();
    assert_eq!(known.status, ActionStatus::OutcomeKnown);
    host.reopen().unwrap();
    let reopened = host.inspect_ledger(&known.action_id).unwrap().unwrap();
    (path, known, reopened)
}

// cardo-agent v1 §3.5 (F7): a captured provider output is rehydrated from its
// capture and projected through the ordinary path, never the storage marker.
#[test]
fn reopen_rebuilds_a_known_projection_from_the_rehydrated_capture() {
    let (path, known, reopened) =
        reopened_after_known("reopen-captured", (INLINE_PAYLOAD_LIMIT * 2) as usize);
    assert_eq!(fact(&known, "provider_output").disposition, "captured");
    assert_eq!(
        known.provider_outcome.as_ref().unwrap().value["status"],
        "captured",
        "the journal persisted a storage marker"
    );
    assert_eq!(reopened.status, ActionStatus::DeliveryPending);
    assert_eq!(reopened.outcome_sequence, known.outcome_sequence);
    assert!(reopened.outcome_sequence.is_some());
    // The identity projector projected exactly the original bytes, whose
    // identity the journal recorded when the provider returned them.
    let projected = fact(&reopened, "model_visible_capture");
    let original = fact(&known, "provider_output");
    assert_eq!(projected.disposition, "captured");
    assert_eq!(projected.sha256, original.sha256);
    assert_eq!(projected.original_bytes, original.original_bytes);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn reopen_projects_an_inline_known_output_unchanged() {
    let (path, _, reopened) = reopened_after_known("reopen-inline", 16);
    assert_eq!(reopened.status, ActionStatus::DeliveryPending);
    assert_eq!(
        reopened.delivered_projection.unwrap().value,
        json!({"name":"x".repeat(16)})
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn reopen_gives_an_omitted_known_output_the_capture_omitted_projection() {
    let (path, known, reopened) =
        reopened_after_known("reopen-omitted", (CAPTURE_LIMIT + 1024) as usize);
    assert_eq!(fact(&known, "provider_output").disposition, "omitted");
    assert_eq!(reopened.status, ActionStatus::DeliveryPending);
    assert_eq!(
        reopened.delivered_projection.unwrap().value["status"],
        "effect_known_capture_omitted"
    );
    assert!(reopened.facts.externally_effected);
    fs::remove_dir_all(path).unwrap();
}

// cardo-agent v1 §3.5 (F8): reconciliation sets the fact the descriptor's
// effect kind declares, not a hard-coded externally_effected.
#[test]
fn reconciled_effect_sets_the_fact_its_effect_kind_declares() {
    struct Confirming;
    impl CapabilityProvider for Confirming {
        fn execute(&self, _: BoundRequest) -> HostResult<ProviderOutcome> {
            panic!("dies mid-effect");
        }
        fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
            Ok(CancelReceipt {
                requested: false,
                cleanup_proven: false,
            })
        }
        fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
            Ok(Reconciliation {
                disposition: "effect_confirmed".into(),
                evidence: Some(
                    json!({"outcome": {"value": {"name": "note"}, "receipt": null,
                                                  "effect_observed": true}}),
                ),
            })
        }
    }
    for (effect_kind, expected) in [
        (
            EffectKind::NativeMutation,
            ActionFacts {
                committed: true,
                ..ActionFacts::default()
            },
        ),
        (
            EffectKind::NativeSave,
            ActionFacts {
                saved: true,
                ..ActionFacts::default()
            },
        ),
        (
            EffectKind::ExternalEffect,
            ActionFacts {
                externally_effected: true,
                ..ActionFacts::default()
            },
        ),
    ] {
        let path = root("reconcile-effect-kind");
        let mut descriptor = descriptor();
        descriptor.effect_kind = effect_kind;
        let host = HostExecutor::open(
            &path,
            HostConfiguration {
                workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
                actor_instance_id: None,
                turn_id: None,
                provider: descriptor.provider.clone(),
            },
            Arc::new(Catalog { descriptor }),
            Arc::new(PassingAdmission),
            Box::new(Confirming),
            Arc::new(Projector),
        )
        .unwrap();
        let uncertain = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
        assert_eq!(uncertain.status, ActionStatus::OutcomeUncertain);
        let reconciled = host.reconcile_uncertain(&uncertain.action_id).unwrap();
        assert_eq!(reconciled.status, ActionStatus::DeliveryPending);
        assert_eq!(
            ActionFacts {
                accepted: false,
                ..reconciled.facts.clone()
            },
            expected,
            "{effect_kind:?}"
        );
        fs::remove_dir_all(path).unwrap();
    }
}
