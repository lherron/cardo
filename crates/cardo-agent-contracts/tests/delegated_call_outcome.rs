use cardo_agent_contracts::DelegatedCallOutcome::{Completed, TransportFailed};

// The serialized form is a contract; the Rust type name is not part of it.
#[test]
fn delegated_call_outcome_serde_form_is_pinned() {
    for (outcome, expected) in [
        (
            Completed {
                value: serde_json::json!({"ok": 1}),
                is_error: false,
            },
            r#"{"kind":"completed","value":{"ok":1},"is_error":false}"#,
        ),
        (
            TransportFailed {
                code: "closed".into(),
                message: "gone".into(),
            },
            r#"{"kind":"transport_failed","code":"closed","message":"gone"}"#,
        ),
    ] {
        assert_eq!(serde_json::to_string(&outcome).unwrap(), expected);
    }
}
