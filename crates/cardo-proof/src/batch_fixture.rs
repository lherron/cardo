//! `cardo-proof batch-fixture [--cache-off]`: a kernel that counts how often its
//! handler runs, for `conformance/batch_dry_run_suite.py`.
//!
//! It proves that a growing dry run of `graph.batch` runs only its new calls, and
//! that the answers are the same with that reuse switched off
//! (`docs/cardo-wire-v3.md` §7.1). `batch-fixture.put` can also sleep, refuse or
//! reserve an id, and `batch-fixture.count` answers the counts.

use cardo_app::{App, Exit, GraphHandler, GraphSpec, Handler, OperationResult, Unfenced};
use cardo_core::{CoreEdit, CoreRules, Format, OperationDeclaration};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub fn run() -> Exit {
    let (app, cache_off) = App::with_arguments(
        "batch-fixture",
        "batch-fixture [--cache-off]",
        |rest| match rest
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .as_slice()
        {
            ["batch-fixture"] => Ok(false),
            ["batch-fixture", "--cache-off"] => Ok(true),
            _ => Err("use batch-fixture [--cache-off]".into()),
        },
    );
    let counts = Arc::new(Mutex::new(BTreeMap::<String, usize>::new()));
    let observed = counts.clone();
    let count: OperationDeclaration = serde_json::from_value(json!({
        "name":"batch-fixture.count", "effect":"read", "fences":"none",
        "input":{"kind":"object","fields":{}}, "output":{"kind":"json"}
    }))
    .unwrap();
    app.limits(cardo_app::Limits { batch_seconds: 2, batch_cache: !cache_off, ..Default::default() })
        .graph(GraphSpec::new("items", Format::new("batch-fixture", 1)))
        .provider_json(json!({"provider":"batch-fixture", "version":"1",
            "node_types":[{"name":"batch-fixture.item","root":true,"schema_version":1,
                "natural_key":["name"],"edits":"domain_only",
                "payload":{"kind":"object","required":["name"],"fields":{"name":{"kind":"string"}}}}],
            "operations":[{"name":"batch-fixture.put", "effect":"write", "fences":"document",
                "input":{"kind":"object","required":["name"],"fields":{
                    "name":{"kind":"string","description":"The natural key."},"sleep_ms":{"kind":"integer","description":"Milliseconds spent by this call."},"refuse":{"kind":"boolean","description":"Refuse the probe."},"reserve":{"kind":"boolean","description":"Reserve an id inside the handler."},"reserve_prefix":{"kind":"string","description":"The prefix for a reserved id."}}},
                "output":{"kind":"json"}}]}))
        .handlers::<Handler<CoreRules>>([
            GraphHandler::<CoreRules>::new("batch-fixture.put", "batch-fixture", move |graph,_,args| {
                let name = args["name"].as_str().unwrap().to_string();
                *counts.lock().unwrap().entry(name.clone()).or_default() += 1;
                std::thread::sleep(Duration::from_millis(args["sleep_ms"].as_u64().unwrap_or(0)));
                let ids = if args["reserve"] == true { graph.provision(1, args["reserve_prefix"].as_str()) } else { vec![] };
                if args["refuse"] == true {
                    return Err(cardo_core::Refusal::invalid("probe_refused", "the probe refused"));
                }
                Ok(OperationResult::write(json!({"name":name,"reserved":ids}), vec![CoreEdit::Upsert {
                    type_name:"batch-fixture.item".into(), key: serde_json::from_value(json!({"name":name})).unwrap(),
                    payload:json!({"name":name}),domain:json!({}), hierarchies:Default::default(),
                }]))
            }).into(),
            Unfenced::new(count, move |_| Ok(json!(*observed.lock().unwrap()))).into(),
        ]).run()
}
