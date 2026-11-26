use super::*;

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

#[test]
fn defer_reopens_and_only_host_resume_dispatches() {
    let path = root("defer");
    let calls = Arc::new(AtomicUsize::new(0));
    let host = executor(&path, Arc::new(DeferringAdmission), calls.clone());
    let deferred = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    assert_eq!(deferred.status, ActionStatus::Deferred);
    assert_eq!(deferred.deferred_owner.as_deref(), Some("host"));
    drop(host);
    let mut reopened = SqliteActionStore::open(&path);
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
    let mut reopened = SqliteActionStore::open(&path);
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
    let mut reopened = SqliteActionStore::open(&path);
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
        test_configuration(descriptor.provider.clone()),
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

    let mut store = SqliteActionStore::open(&path);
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

    let mut store = SqliteActionStore::open(&path);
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

    let reopened = SqliteActionStore::open(&path);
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
            test_configuration(descriptor.provider.clone()),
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
