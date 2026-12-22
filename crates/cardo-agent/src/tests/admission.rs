use super::*;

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
    crate::remove_scratch_dir(path);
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
        test_configuration(primary.provider.clone()),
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
    // The primary provider's generation moving is exactly the case the separate
    // binding exists for: the primary route goes stale, the one beside it does
    // not.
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
        test_configuration(primary.provider.clone()),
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
