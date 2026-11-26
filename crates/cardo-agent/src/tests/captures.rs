use super::*;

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

#[test]
fn an_observed_effect_sets_only_the_fact_its_effect_kind_declares() {
    fn facts_for(effect_kind: EffectKind) -> ActionFacts {
        let path = root("effect-kind-facts");
        let mut descriptor = descriptor();
        descriptor.effect_kind = effect_kind;
        let host = HostExecutor::open(
            &path,
            test_configuration(descriptor.provider.clone()),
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

#[test]
fn oversized_invalid_effect_is_captured_once_and_its_effect_fact_survives() {
    let path = root("bounded-invalid-effect");
    let host = HostExecutor::open(
        &path,
        test_configuration(descriptor().provider.clone()),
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
    let store = SqliteActionStore::open(&path);
    assert!(store.capture_bytes().unwrap() <= CAPTURE_TOTAL_LIMIT);
    assert!(store.stats().used_bytes <= ACTION_JOURNAL_LIMIT);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn effect_larger_than_a_capture_is_truthfully_omitted() {
    let path = root("over-capture-effect");
    let host = HostExecutor::open(
        &path,
        test_configuration(descriptor().provider.clone()),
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
        test_configuration(descriptor.provider.clone()),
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
    let mut statement = database.prepare("SELECT record_json FROM actions").unwrap();
    let rows: Vec<String> = statement
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(
        rows.iter()
            .all(|row| row.len() as u64 <= INLINE_PAYLOAD_LIMIT)
    );
    fs::remove_dir_all(path).unwrap();
}

// cardo-agent v1 §3.5: each record carries its own transition log, version,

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
        test_configuration(descriptor.provider.clone()),
        Arc::new(Catalog { descriptor }),
        Arc::new(PassingAdmission),
        Box::new(SizedProvider(size)),
        projector,
    )
    .unwrap()
}

/// Leaves one action durably at OutcomeKnown, as a crash would, and returns
/// it after the next executor's reopen.
fn reopened_after_known(name: &str, size: usize) -> (PathBuf, ActionRecord, ActionRecord) {
    reopened_after_known_with(name, size, |_| {})
}

fn reopened_after_known_with(
    name: &str,
    size: usize,
    before_reopen: impl FnOnce(&Path),
) -> (PathBuf, ActionRecord, ActionRecord) {
    let path = root(name);
    let host = sized_executor(&path, size, Arc::new(DyingProjector));
    let died = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        host.invoke(proposal(), DeliveryDirective::Deliver)
    }));
    assert!(died.is_err());
    drop(host);
    before_reopen(&path);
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

// cardo-agent v1 §3.5: a known outcome whose capture is gone is projected as
// omitted at reopen; recovery does not fail on it.
#[test]
fn reopen_projects_a_known_output_whose_capture_is_missing_as_omitted() {
    let (path, known, reopened) = reopened_after_known_with(
        "reopen-missing-capture",
        (INLINE_PAYLOAD_LIMIT * 2) as usize,
        |path| {
            for entry in fs::read_dir(path.join("host/captures")).unwrap() {
                fs::remove_file(entry.unwrap().path()).unwrap();
            }
        },
    );
    assert_eq!(fact(&known, "provider_output").disposition, "captured");
    assert_eq!(reopened.status, ActionStatus::DeliveryPending);
    assert_eq!(
        reopened.delivered_projection.unwrap().value["status"],
        "effect_known_capture_omitted"
    );
    assert!(reopened.facts.externally_effected);
    fs::remove_dir_all(path).unwrap();
}
