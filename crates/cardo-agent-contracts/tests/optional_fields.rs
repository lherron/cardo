use cardo_agent_contracts::{CapabilityDescriptor, Correlation, DelegatedDispatch};

// cardo-agent v1 §3.2/§3.3a: the optional fields are absent from the
// serialized form of every value that does not use them, so descriptors
// and records without them keep their exact bytes.
#[test]
fn optional_fields_serialize_only_when_used() {
    let descriptor = serde_json::json!({
        "id": {"name": "t", "version": 1}, "title": "t", "input_schema": {}, "output_schema": {},
        "target_kind": "workspace", "effect_kind": "read",
        "provider": {"provider_id": "p", "generation": 1}, "cancellation": "unsupported",
        "reconciliation": "none", "max_input_bytes": 1, "max_output_bytes": 1
    });
    let parsed: CapabilityDescriptor = serde_json::from_value(descriptor.clone()).unwrap();
    assert_eq!(parsed.delegated_dispatch, DelegatedDispatch::Serial);
    assert_eq!(serde_json::to_value(&parsed).unwrap(), descriptor);
    let concurrent = CapabilityDescriptor {
        delegated_dispatch: DelegatedDispatch::Concurrent,
        ..parsed
    };
    assert_eq!(
        serde_json::to_value(&concurrent).unwrap()["delegated_dispatch"],
        "concurrent"
    );

    let correlation = Correlation {
        conversation: "c".into(),
        turn: None,
        call: "k".into(),
    };
    assert_eq!(
        serde_json::to_string(&correlation).unwrap(),
        r#"{"conversation":"c","call":"k"}"#
    );
}
