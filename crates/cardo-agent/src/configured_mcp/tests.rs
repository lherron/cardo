use super::*;
use serde_json::{Value, json};
use std::sync::atomic::Ordering;

pub(super) struct Catalog(pub(super) CapabilityDescriptor);
impl CapabilityCatalog for Catalog {
    fn list(&self) -> HostResult<Vec<CapabilityDescriptor>> {
        Ok(vec![self.0.clone()])
    }
    fn get(&self, id: &CapabilityId) -> HostResult<Option<CapabilityDescriptor>> {
        Ok((&self.0.id == id).then(|| self.0.clone()))
    }
}

pub(super) enum Rule {
    Proceed,
    Transform,
    Refuse,
    Defer,
}
pub(super) struct Policy(pub(super) Rule);
impl Admission for Policy {
    fn decide(
        &self,
        proposal: &Proposal,
        _: &CapabilityDescriptor,
        _: SteeringGeneration,
    ) -> HostResult<Decision> {
        Ok(match self.0 {
            Rule::Proceed => Decision::Proceed {
                final_input: proposal.input.clone(),
                intervention: None,
            },
            Rule::Transform => {
                let mut final_input = proposal.input.clone();
                final_input["name"] = json!("transformed");
                Decision::Proceed {
                    final_input,
                    intervention: Some(Intervention {
                        source: "test_policy".into(),
                        reason: "canonical note name".into(),
                    }),
                }
            }
            Rule::Refuse => Decision::Refuse {
                refusal: Refusal {
                    code: "product_refusal".into(),
                    message: "policy refused".into(),
                    owning_task: None,
                },
            },
            Rule::Defer => Decision::Defer {
                reason: "review".into(),
            },
        })
    }
}

pub(super) struct Projector;
impl ResultProjector for Projector {
    fn project(&self, outcome: ProviderOutcome, _: u64) -> HostResult<DeliveredProjection> {
        Ok(DeliveredProjection {
            value: outcome.value,
            capture_id: None,
            truncated: false,
        })
    }
}

/// Stands in for the provider's own durable receipt store during
/// reconciliation. It never executes on this route.
pub(super) struct ReceiptLookup {
    pub(super) confirmed: bool,
}
impl CapabilityProvider for ReceiptLookup {
    fn execute(&self, _: BoundRequest) -> HostResult<ProviderOutcome> {
        panic!("the configured route never calls execute on the host provider");
    }
    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: true,
            cleanup_proven: false,
        })
    }
    fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        Ok(if self.confirmed {
            Reconciliation {
                disposition: "effect_confirmed".into(),
                evidence: Some(json!({"outcome":{
                    "value":{"name":"note"}, "receipt":{"generation":1}, "effect_observed":true
                }})),
            }
        } else {
            Reconciliation {
                disposition: "uncertain_no_receipt".into(),
                evidence: None,
            }
        })
    }
}

pub(super) fn descriptor() -> CapabilityDescriptor {
    CapabilityDescriptor {
        id: CapabilityId {
            name: "scratch.write_note".into(),
            version: 1,
        },
        namespace: None,
        title: "configured scratch write".into(),
        input_schema: json!({"type":"object","properties":{"name":{"type":"string"}},
                             "required":["name"],"additionalProperties":false}),
        output_schema: json!({"type":"object","properties":{"name":{"type":"string"}},
                              "required":["name"],"additionalProperties":false}),
        target_kind: TargetKind::External,
        effect_kind: EffectKind::ExternalEffect,
        provider: ProviderBinding {
            provider_id: "scratch".into(),
            generation: 1,
        },
        cancellation: Cancellation::Cooperative,
        reconciliation: ReconciliationKind::ReceiptLookup,
        max_input_bytes: INLINE_PAYLOAD_LIMIT,
        max_output_bytes: INLINE_PAYLOAD_LIMIT,
        delegated_dispatch: DelegatedDispatch::Serial,
    }
}

pub(super) fn proposal() -> Proposal {
    Proposal {
        caller: CallerContext {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            caller_id: CallerId::parse("caller:resident:actor:a").unwrap(),
            actor_id: Some(ActorId::parse("actor:test").unwrap()),
            actor_instance_id: Some(ActorInstanceId::parse("actor-instance:test").unwrap()),
            assignment_id: Some(AssignmentId::parse("assignment:test").unwrap()),
            turn_id: Some(TurnId::parse("turn:test").unwrap()),
            call_id: Some(CallId::parse("call:test").unwrap()),
            steering_generation: SteeringGeneration(0),
        },
        capability: descriptor().id,
        target: CommandTarget::External {
            provider_id: "scratch".into(),
            locator: "note".into(),
            observed_generation: None,
        },
        input: json!({"name":"note"}),
    }
}

pub(super) fn workspace_root(label: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("arris-configured-{label}-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&path).unwrap();
    path
}

fn host(label: &str, rule: Rule, confirmed: bool) -> (DelegatedExecutionHost, PathBuf) {
    let path = workspace_root(label);
    let descriptor = descriptor();
    let host = DelegatedExecutionHost::open(
        &path,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: Some(ActorInstanceId::parse("actor-instance:test").unwrap()),
            turn_id: Some(TurnId::parse("turn:test").unwrap()),
            provider: descriptor.provider.clone(),
        },
        Arc::new(Catalog(descriptor)),
        Arc::new(Policy(rule)),
        Arc::new(Projector),
        Some(Box::new(ReceiptLookup { confirmed })),
    )
    .unwrap();
    (host, path)
}

fn statuses(host: &DelegatedExecutionHost, action_id: &ActionId) -> Vec<ActionStatus> {
    host.history(action_id)
        .unwrap()
        .iter()
        .map(|record| record.status)
        .collect()
}

#[test]
fn a_refused_admission_takes_no_slot_and_prepares_no_dispatch() {
    let (host, path) = host("refuse", Rule::Refuse, false);
    let outcome = host.admit(proposal()).unwrap();
    let AdmissionOutcome::Refused { action_id, refusal } = outcome else {
        panic!("expected a refusal");
    };
    assert_eq!(refusal.code, "product_refusal");
    let action_id = action_id.expect("a refusal after allocation names its action");
    assert_eq!(host.slot_holder(), None);
    let record = host.inspect(&action_id).unwrap().unwrap();
    assert_eq!(record.status, ActionStatus::Refused);
    assert!(
        record.final_request.is_none(),
        "a refusal must never record a dispatched request"
    );
    assert!(!record.facts.accepted);
    assert_eq!(
        statuses(&host, &action_id),
        vec![ActionStatus::Proposed, ActionStatus::Refused]
    );
    std::fs::remove_dir_all(path).unwrap();
}

// cardo-agent v1 §3.4/§3.5: a retired configured action is unknown, like
// one that never existed; there are no tombstones.
#[test]
fn a_retired_configured_action_is_unknown() {
    let (host, path) = host("retired-unknown", Rule::Refuse, false);
    let AdmissionOutcome::Refused {
        action_id: Some(action_id),
        ..
    } = host.admit(proposal()).unwrap()
    else {
        panic!("refusal terminalizes")
    };
    let connection = rusqlite::Connection::open(path.join("host/action-journal.sqlite3")).unwrap();
    connection
        .execute(
            "UPDATE actions SET updated_at_ms = 0 WHERE action_id = ?1",
            [action_id.as_str()],
        )
        .unwrap();
    drop(connection);
    // The next new action ages the week-old refusal out.
    let _ = host.admit(proposal()).unwrap();
    assert_eq!(
        host.readmit(&action_id, 2).unwrap_err().code,
        "unknown_action"
    );
    assert!(host.inspect(&action_id).unwrap().is_none());
    assert_eq!(
        host.reconcile(&action_id).unwrap_err().code,
        "unknown_action"
    );
    let reopened = host;
    let never = ActionId::parse("action:never-known").unwrap();
    assert_eq!(
        reopened.readmit(&never, 1).unwrap_err().code,
        "unknown_action"
    );
    assert!(reopened.inspect(&never).unwrap().is_none());
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn a_deferral_owns_no_slot_and_only_a_host_resume_readmits_it() {
    let (host, path) = host("defer", Rule::Defer, false);
    let AdmissionOutcome::Deferred {
        action_id,
        record_version,
    } = host.admit(proposal()).unwrap()
    else {
        panic!("expected a deferral");
    };
    assert_eq!(
        host.slot_holder(),
        None,
        "a deferred action holds no dispatch slot"
    );
    assert_eq!(
        host.readmit(&action_id, record_version).unwrap_err().code,
        "deferred_not_resumed",
        "the actor cannot self-resume a deferred action"
    );
    let resumed = host
        .resume_deferred(
            &action_id,
            record_version,
            Decision::Proceed {
                final_input: json!({"name":"note"}),
                intervention: Some(Intervention {
                    source: "host_control".into(),
                    reason: "explicit_resume".into(),
                }),
            },
        )
        .unwrap();
    let AdmissionOutcome::Authorized { authorization } =
        host.readmit(&action_id, resumed.record_version).unwrap()
    else {
        panic!("a resumed deferral must authorize");
    };
    assert_eq!(host.slot_holder(), Some(action_id.clone()));
    // Every final check ran again on the resumed path.
    let record = host.inspect(&action_id).unwrap().unwrap();
    let repeated: Vec<&str> = record
        .rule_observations
        .iter()
        .filter(|observation| observation.order == 7)
        .map(|observation| observation.rule.as_str())
        .collect();
    assert!(
        repeated.contains(&"fence_redispatch")
            && repeated.contains(&"descriptor_schema_provider_redispatch")
            && repeated.contains(&"target_preconditions_redispatch"),
        "resume must rerun the pre-dispatch fences, saw {repeated:?}"
    );
    assert_eq!(authorization.action_id, action_id);
    std::fs::remove_dir_all(path).unwrap();
}

// Spec §3.2: a store error mid-dispatch costs that action only. Its
// record went with the old file, so it releases the serial slot and the
// next admission is authorized at once.
#[test]
fn a_store_error_mid_dispatch_frees_the_serial_slot() {
    let (host, path) = host("store-error-slot", Rule::Proceed, false);
    let AdmissionOutcome::Authorized { authorization } = host.admit(proposal()).unwrap() else {
        panic!("expected an authorization");
    };
    assert!(matches!(
        host.consume(&authorization).unwrap(),
        ConsumeOutcome::Ready { .. }
    ));
    host.journal().break_for_test();
    let outcome = DelegatedCallOutcome::Completed {
        value: json!({"name": "note"}),
        is_error: false,
    };
    assert!(host.complete(&authorization, outcome).is_err());
    assert_eq!(host.slot_holder(), None);
    let started = std::time::Instant::now();
    assert!(matches!(
        host.admit(proposal()).unwrap(),
        AdmissionOutcome::Authorized { .. }
    ));
    assert!(started.elapsed() < SLOT_WAIT / 2);
    assert_eq!(host.journal().stats().replacements.len(), 1);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn a_dispatch_authorization_is_spent_exactly_once() {
    let (host, path) = host("one-use", Rule::Proceed, false);
    let AdmissionOutcome::Authorized { authorization } = host.admit(proposal()).unwrap() else {
        panic!("expected an authorization");
    };
    let ConsumeOutcome::Ready { final_input } = host.consume(&authorization).unwrap() else {
        panic!("expected the first consume to be ready");
    };
    assert_eq!(final_input, json!({"name":"note"}));
    let ConsumeOutcome::Refused { refusal } = host.consume(&authorization).unwrap() else {
        panic!("a second consume of one authorization must refuse");
    };
    assert_eq!(refusal.code, "dispatch_token_spent");
    assert_eq!(
        host.inspect(&authorization.action_id)
            .unwrap()
            .unwrap()
            .status,
        ActionStatus::Running,
        "the refused second consume must not move the record"
    );
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn a_transform_is_revalidated_and_is_what_consume_hands_the_transport() {
    let (host, path) = host("transform", Rule::Transform, false);
    let AdmissionOutcome::Authorized { authorization } = host.admit(proposal()).unwrap() else {
        panic!("expected an authorization");
    };
    let record = host.inspect(&authorization.action_id).unwrap().unwrap();
    assert_eq!(record.original_proposal.input, json!({"name":"note"}));
    assert_eq!(
        record.final_request.as_ref().unwrap().final_input,
        json!({"name":"transformed"})
    );
    assert!(
        record
            .rule_observations
            .iter()
            .any(|observation| observation.order == 6
                && observation.rule == "transformed_closed_schema"),
        "the transformed request must pass closed-schema validation"
    );
    let ConsumeOutcome::Ready { final_input } = host.consume(&authorization).unwrap() else {
        panic!("expected ready");
    };
    assert_eq!(final_input, json!({"name":"transformed"}));
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn consume_refuses_behind_a_stop_fence_and_performs_no_dispatch() {
    let (host, path) = host("stop", Rule::Proceed, false);
    let AdmissionOutcome::Authorized { authorization } = host.admit(proposal()).unwrap() else {
        panic!("expected an authorization");
    };
    host.handle().stop().unwrap();
    let ConsumeOutcome::Refused { refusal } = host.consume(&authorization).unwrap() else {
        panic!("a stopped host must refuse consume");
    };
    assert_eq!(refusal.code, "stopped");
    assert_eq!(
        host.inspect(&authorization.action_id)
            .unwrap()
            .unwrap()
            .status,
        ActionStatus::Refused
    );
    assert_eq!(
        host.slot_holder(),
        None,
        "a refused consume releases the slot"
    );
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn completion_is_durable_before_delivery_and_delivery_names_the_acked_sequence() {
    let (host, path) = host("complete", Rule::Proceed, false);
    let AdmissionOutcome::Authorized { authorization } = host.admit(proposal()).unwrap() else {
        panic!("expected an authorization");
    };
    assert_eq!(host.slot_holder(), Some(authorization.action_id.clone()));
    host.consume(&authorization).unwrap();
    assert_eq!(
        host.slot_holder(),
        Some(authorization.action_id.clone()),
        "the slot is held across the transport call"
    );
    let ack = host
        .complete(
            &authorization,
            DelegatedCallOutcome::Completed {
                value: json!({"name":"note"}),
                is_error: false,
            },
        )
        .unwrap();
    assert_eq!(host.slot_holder(), None, "the ack releases the slot");
    let record = host.inspect(&ack.action_id).unwrap().unwrap();
    assert_eq!(record.status, ActionStatus::DeliveryPending);
    assert!(record.facts.externally_effected);
    assert!(!record.facts.delivered);
    assert_eq!(
        host.delivered(&ack.action_id, ack.outcome_sequence + 1)
            .unwrap_err()
            .code,
        "stale_outcome_sequence"
    );
    let delivered = host
        .delivered(&ack.action_id, ack.outcome_sequence)
        .unwrap();
    assert_eq!(delivered.status, ActionStatus::Delivered);
    assert!(delivered.facts.delivered);
    assert_eq!(
        statuses(&host, &ack.action_id),
        vec![
            ActionStatus::Proposed,
            ActionStatus::DispatchPrepared,
            ActionStatus::Running,
            ActionStatus::OutcomeKnown,
            ActionStatus::DeliveryPending,
            ActionStatus::Delivered,
        ]
    );
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn completion_after_resident_stop_records_the_effect_but_suppresses_success() {
    let (host, path) = host("late-stop", Rule::Proceed, false);
    let AdmissionOutcome::Authorized { authorization } = host.admit(proposal()).unwrap() else {
        panic!("expected an authorization");
    };
    host.consume(&authorization).unwrap();
    host.handle().stop().unwrap();
    let ack = host
        .complete(
            &authorization,
            DelegatedCallOutcome::Completed {
                value: json!({"name":"note"}),
                is_error: false,
            },
        )
        .unwrap();
    assert_eq!(ack.projection.value["status"], "suppressed");
    assert_eq!(ack.projection.value["code"], "retired_binding_after_effect");
    let record = host.inspect(&ack.action_id).unwrap().unwrap();
    assert_eq!(record.status, ActionStatus::DeliveryPending);
    assert!(record.facts.externally_effected);
    assert_eq!(host.slot_holder(), None);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn a_transport_failure_is_uncertain_never_delivered_and_reconciles_by_receipt() {
    let (host, path) = host("uncertain", Rule::Proceed, true);
    let AdmissionOutcome::Authorized { authorization } = host.admit(proposal()).unwrap() else {
        panic!("expected an authorization");
    };
    host.consume(&authorization).unwrap();
    let ack = host
        .complete(
            &authorization,
            DelegatedCallOutcome::TransportFailed {
                code: "timed_out".into(),
                message: "no response".into(),
            },
        )
        .unwrap();
    assert_eq!(ack.projection.value["status"], "uncertain");
    let record = host.inspect(&ack.action_id).unwrap().unwrap();
    assert_eq!(record.status, ActionStatus::OutcomeUncertain);
    assert!(!record.facts.externally_effected);
    assert_eq!(
        host.delivered(&ack.action_id, ack.outcome_sequence)
            .unwrap_err()
            .code,
        "not_delivery_pending",
        "an uncertain outcome must never become a model-visible delivery"
    );
    let reconciled = host.reconcile(&ack.action_id).unwrap();
    assert_eq!(reconciled.status, ActionStatus::OutcomeKnown);
    assert!(reconciled.facts.externally_effected);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn reopen_marks_a_running_dispatch_uncertain_without_replay() {
    let (host, path) = host("reopen-running", Rule::Proceed, true);
    let AdmissionOutcome::Authorized { authorization } = host.admit(proposal()).unwrap() else {
        panic!("expected an authorization");
    };
    host.consume(&authorization).unwrap();
    let action_id = authorization.action_id;
    assert_eq!(
        host.inspect(&action_id).unwrap().unwrap().status,
        ActionStatus::Running
    );
    drop(host);

    let descriptor = descriptor();
    let reopened = DelegatedExecutionHost::open(
        &path,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: Some(ActorInstanceId::parse("actor-instance:test").unwrap()),
            turn_id: Some(TurnId::parse("turn:test").unwrap()),
            provider: descriptor.provider.clone(),
        },
        Arc::new(Catalog(descriptor)),
        Arc::new(Policy(Rule::Proceed)),
        Arc::new(Projector),
        Some(Box::new(ReceiptLookup { confirmed: true })),
    )
    .unwrap();
    let pending = reopened.reopen().unwrap();
    let record = pending
        .iter()
        .find(|record| record.action_id == action_id)
        .unwrap();
    assert_eq!(record.status, ActionStatus::OutcomeUncertain);
    assert_eq!(
        record.reconciliation.as_ref().unwrap().disposition,
        "required_after_unacknowledged_execution"
    );
    assert_eq!(reopened.slot_holder(), None);
    assert_eq!(
        statuses(&reopened, &action_id),
        vec![
            ActionStatus::Proposed,
            ActionStatus::DispatchPrepared,
            ActionStatus::Running,
            ActionStatus::OutcomeUncertain,
        ]
    );
    assert_eq!(
        reopened.reconcile(&action_id).unwrap().status,
        ActionStatus::OutcomeKnown
    );
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn abandoning_before_consume_records_no_effect_and_after_consume_records_uncertainty() {
    let (before, before_path) = host("abandon-before", Rule::Proceed, false);
    let AdmissionOutcome::Authorized { authorization } = before.admit(proposal()).unwrap() else {
        panic!("expected an authorization");
    };
    let record = before
        .abandon(&authorization.action_id, AbandonReason::NotDispatched)
        .unwrap();
    assert_eq!(record.status, ActionStatus::Refused);
    assert!(!record.facts.externally_effected);
    assert_eq!(before.slot_holder(), None);

    let (after, after_path) = host("abandon-after", Rule::Proceed, false);
    let AdmissionOutcome::Authorized { authorization } = after.admit(proposal()).unwrap() else {
        panic!("expected an authorization");
    };
    after.consume(&authorization).unwrap();
    assert_eq!(
        after
            .abandon(&authorization.action_id, AbandonReason::NotDispatched)
            .unwrap_err()
            .code,
        "dispatch_already_consumed",
        "a consumed dispatch may not be recorded as never dispatched"
    );
    assert_eq!(
        after.slot_holder(),
        Some(authorization.action_id.clone()),
        "an invalid abandon cannot release an unresolved dispatch"
    );
    let record = after
        .abandon(&authorization.action_id, AbandonReason::DispatchUncertain)
        .unwrap();
    assert_eq!(record.status, ActionStatus::OutcomeUncertain);
    assert_eq!(
        record.delivered_projection.unwrap().value["status"],
        "uncertain"
    );
    assert_eq!(after.slot_holder(), None);
    std::fs::remove_dir_all(before_path).unwrap();
    std::fs::remove_dir_all(after_path).unwrap();
}

#[test]
fn a_second_admission_waits_for_the_serial_slot_the_first_call_holds() {
    let (host, path) = host("serial", Rule::Proceed, false);
    let host = Arc::new(host);
    let AdmissionOutcome::Authorized { authorization } = host.admit(proposal()).unwrap() else {
        panic!("expected an authorization");
    };
    host.consume(&authorization).unwrap();
    let waiting = Arc::new(AtomicU64::new(0));
    let second = {
        let host = host.clone();
        let waiting = waiting.clone();
        std::thread::spawn(move || {
            waiting.store(1, Ordering::Release);
            host.admit(proposal()).unwrap()
        })
    };
    while waiting.load(Ordering::Acquire) == 0 {
        std::thread::yield_now();
    }
    std::thread::sleep(Duration::from_millis(50));
    assert!(!second.is_finished(), "the second call must wait");
    assert_eq!(host.slot_holder(), Some(authorization.action_id.clone()));
    host.complete(
        &authorization,
        DelegatedCallOutcome::Completed {
            value: json!({"name":"note"}),
            is_error: false,
        },
    )
    .unwrap();
    let AdmissionOutcome::Authorized {
        authorization: next,
    } = second.join().unwrap()
    else {
        panic!("the waiting call must authorize once the slot frees");
    };
    assert_ne!(next.action_id, authorization.action_id);
    assert_eq!(host.slot_holder(), Some(next.action_id));
    std::fs::remove_dir_all(path).unwrap();
}
