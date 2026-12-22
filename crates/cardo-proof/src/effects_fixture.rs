//! `cardo-proof effects-fixture`: a kernel whose keyed handlers have an effect
//! outside the graph and then fail.
//!
//! It shows what a repeated idempotency key does after a handler has appended to
//! a list and then panicked (`effects.panic`) or answered the wrong type
//! (`effects.output`), and after a plain refusal (`effects.refusal`).
//! `effects.collection` answers the appends and how often each handler ran. The
//! handlers write no graph or store, and never report their effect to cardo.

use cardo_app::{App, Exit, GraphHandler, GraphSpec, OperationResult, Unfenced};
use cardo_core::{CoreRules, Format, Refusal};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
#[derive(Default)]
struct Collection {
    appends: Vec<String>,
    calls: BTreeMap<String, usize>,
}
pub fn run() -> Exit {
    let (app, ()) = App::with_arguments("effects", "effects-fixture", |rest| {
        if rest == ["effects-fixture"] {
            Ok(())
        } else {
            Err("use effects-fixture".into())
        }
    });
    let collection = Arc::new(Mutex::new(Collection::default()));
    let mut provider = json!({"provider":"effects","version":"1","operations":[]});
    let mut handlers = Vec::new();
    for case in ["panic", "output", "refusal"] {
        let name = format!("effects.{case}");
        provider["operations"].as_array_mut().expect("ops").push(json!({
            "name":name,"kind":"command","effect":"write","fences":"document",
            "idempotency":{"field":"key","horizon_s":3600},
            "input":{"kind":"object","fields":{"key":{"kind":"string","description":"Replay key."}},"required":["key"]},
            "output":{"kind":"integer","description":"One valid integer."}}));
        let state = collection.clone();
        handlers.push(GraphHandler::<CoreRules>::new(
            &name,
            "effects",
            move |_, _, _| {
                {
                    let mut state = state.lock().expect("service collection");
                    *state.calls.entry(case.into()).or_default() += 1;
                    if case != "refusal" {
                        state.appends.push(case.into());
                    }
                }
                match case {
                    "panic" => panic!("neutral service append completed"),
                    "output" => Ok(OperationResult::read(json!({"invalid":"integer required"}))),
                    _ => Err(Refusal::invalid(
                        "control_refusal",
                        "ordinary refusal without append",
                    )),
                }
            },
        ));
    }
    let read = collection.clone();
    let declaration = serde_json::from_value(
        json!({"name":"effects.collection","effect":"read","fences":"none",
        "input":{"kind":"object","fields":{}},"output":{"kind":"json"}}),
    )
    .expect("declaration");
    let reader = Unfenced::new(declaration, move |_| {
        let state = read.lock().expect("service collection");
        Ok(json!({"appends":state.appends,"calls":state.calls}))
    });
    app.format(Format::new("effects", 1))
        .provider_json(provider)
        .graph(
            GraphSpec::new("world", Format::new("effects", 1))
                .durability(cardo_app::Durability::ExplicitSave),
        )
        .handlers(handlers)
        .handlers([reader])
        .run()
}
