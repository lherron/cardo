//! A provider may not take a built-in operation's name (wire v3 §4).

use super::*;

#[test]
fn enable_and_reload_refuse_a_built_in_name() {
    let mut adapter = CoreAdapter::<CoreRules>::new(
        || CoreRules,
        |_| Ok(Vec::<CoreEdit>::new()),
        Duration::from_secs(2),
    );
    let worker_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("examples");
    adapter.worker("shadow", test_worker(&worker_dir));
    let owner = start_adapter(adapter, 8, 8);
    let client = owner.client(ClientRole::Tui);
    let provider = |name: &str| {
        let mut provider = ProviderDeclarations::new("shadow", "1");
        provider.operations = vec![
            command_declaration("shadow.fine", object(&[]), object(&[])),
            command_declaration(name, object(&[]), object(&[])),
        ];
        provider.to_json()
    };
    let refused = |operation: &str, name: &str| {
        let CommandOutcome::Refused { failure } = call(&client, operation, provider(name)) else {
            panic!("{operation} took the built-in {name}");
        };
        assert_eq!(failure.code, "activation_refused", "{failure:?}");
        let violation = &failure.details["violations"][0];
        assert_eq!(violation["path"], "operations[1].name");
        assert!(violation["message"].as_str().unwrap().contains(name));
    };
    let names = [
        "graph.inspect",
        "document.inspect",
        "node.set",
        "resync",
        "registry.enable",
        "owner.list",
        "subscriptions.status",
    ];
    for name in names {
        refused("registry.enable", name);
    }
    // A name that only shares a built-in's first word is a provider's to take.
    value(call(&client, "registry.enable", provider("node.health")));
    for name in names {
        refused("registry.reload", name);
    }
}

/// The codes of a handler that raised or panicked are in discovery's list.
#[test]
fn discovery_lists_the_handler_codes() {
    let listed = cardo_runtime::wire3::card::errors().to_string();
    for code in ["handler_failed", "handler_panicked"] {
        assert!(
            listed.contains(&format!("\"{code}\"")),
            "{code} is not listed"
        );
    }
}
