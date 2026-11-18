//! Every operation protocol 3 discovery answers describes each of its input
//! fields, cardo's own built-ins included (lattice §6.1, rule
//! `undescribed_argument`). Found by Arris stage 8 (T-13710): 22 base verbs
//! had undescribed fields. A plain kernel, and one with derived work, a
//! store's subscriptions and an attachable type, so every optional built-in
//! is present.
use cardo_app::derived::{ExecutionDomain, RegistryView};
use cardo_app::{App, StoreMigrations};
use cardo_core::{Graph, ProviderDeclarations, Refusal};
use cardo_execution::{ExecutionError, worker::WorkerBackend};
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;

fn discover(socket: &std::path::Path) -> Value {
    let mut stream = UnixStream::connect(socket).expect("connect");
    writeln!(
        stream,
        "{}",
        json!({"id": 1, "op": "registry.discover", "args": {}})
    )
    .unwrap();
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line).unwrap();
    let reply: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["result"]["protocol"]["major"], 3, "{reply}");
    reply["result"].clone()
}

/// Each operation's undescribed input fields, by the rule protocol 3
/// enforces on providers (`cardo_core::undescribed_arguments`).
fn undescribed(discovery: &Value) -> Vec<String> {
    let mut missing = Vec::new();
    for operation in discovery["operations"].as_array().expect("operations") {
        // Only what the rule reads: the name and the input schema.
        let entry = json!({"name": operation["name"], "effect": "read", "fences": "none",
            "input": operation["input"], "output": {"kind": "json"}});
        let provider = json!({"provider": "probe", "version": "1", "operations": [entry]});
        let declarations = ProviderDeclarations::from_json(&provider)
            .unwrap_or_else(|e| panic!("{} does not parse: {e:?}", operation["name"]));
        missing.extend(
            cardo_core::undescribed_arguments(&declarations)
                .into_iter()
                .map(|v| v.message),
        );
    }
    missing
}

fn names(discovery: &Value) -> Vec<&str> {
    discovery["operations"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|op| op["name"].as_str())
        .collect()
}

struct Native;
impl ExecutionDomain for Native {
    type Submission = Value;
    fn execute(
        &self,
        _: &mut dyn WorkerBackend,
        _: &Value,
        _: &Value,
    ) -> Result<Value, ExecutionError> {
        Ok(json!({}))
    }
}

fn attachable() -> Value {
    json!({"provider": "probe", "version": "1", "node_types": [{
        "name": "probe.window", "schema_version": 1, "root": true, "edits": "generic",
        "description": "a window to attach to",
        "payload": {"kind": "object", "fields": {
            "generation": {"kind": "integer", "minimum": 0.0}}, "required": ["generation"]},
        "attachable": {"transport": "tmux-attach", "fence": ["generation"]},
    }]})
}

fn check(app: App, expected: &[&str]) {
    let running = cardo_app::test::start(app).ok().expect("the app serves");
    let discovery = discover(running.socket());
    let present = names(&discovery);
    for name in expected {
        assert!(present.contains(name), "{name} missing from {present:?}");
    }
    let missing = undescribed(&discovery);
    assert!(
        missing.is_empty(),
        "{} undescribed input fields:\n{}",
        missing.len(),
        missing.join("\n")
    );
    assert_eq!(running.stop().0, 0);
}

#[test]
fn a_plain_kernel_describes_every_operation_input_field() {
    check(
        App::new("described-plain"),
        &[
            "graph.open",
            "graph.close",
            "graph.batch",
            "ingest.attach",
            "events.subscribe",
            "registry.enable",
        ],
    );
}

#[test]
fn a_full_kernel_describes_every_operation_input_field() {
    let app = App::new("described-full")
        .provider_json(attachable())
        .attacher("probe.window", |_, _| unreachable!("never attached"))
        .store(StoreMigrations::new("probe", &[]))
        .derived(
            Native,
            |_: &Graph<cardo_core::CoreRules>, _: &RegistryView, _: &Value| -> Result<_, Refusal> {
                Ok(None)
            },
        );
    check(
        app,
        &[
            "resource.attach",
            "subscriptions.status",
            "job.start",
            "graph.batch",
            "ingest.attach",
            "query.subscribe",
        ],
    );
}
