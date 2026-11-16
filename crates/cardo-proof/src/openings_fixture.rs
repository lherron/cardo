//! Section 36's real Rust app. Directory source is supplied by acceptance.
use cardo_app::{App, Exit, GraphHandler, GraphSpec};
use cardo_core::graph_data::{Candidate, Changes, Node};
use cardo_core::{Context, CoreEdit, CoreRules, Format, PreparedCheck, Refusal, Rules};
use serde_json::json;
use std::{path::PathBuf, sync::Arc};

struct HostRules;
impl Rules for HostRules {
    type Edit = CoreEdit;
    fn apply(
        &self,
        candidate: &mut Candidate,
        edits: &[CoreEdit],
        context: &Context,
    ) -> Result<(), Refusal> {
        CoreRules.apply(candidate, edits, context)
    }
    fn checks(
        &self,
        nodes: &im::OrdMap<String, Arc<Node>>,
        changes: &Changes,
        _: &Context,
    ) -> Vec<PreparedCheck> {
        changes
            .created
            .iter()
            .chain(&changes.changed)
            .filter_map(|id| nodes.get(id))
            .filter(|n| n.type_name == "openings.host")
            .map(|n| PreparedCheck {
                provider: "checks".into(),
                check: "checks.allowed".into(),
                value: n.payload["n"].clone(),
                path: "host.parameters".into(),
            })
            .collect()
    }
}

pub fn run() -> Exit {
    let (app, (file, own, existing)) = App::with_arguments(
        "openings",
        "openings-fixture --file PATH [--own DIR] [--existing]",
        |rest| {
            let value = |flag| {
                rest.iter()
                    .position(|a| a == flag)
                    .and_then(|i| rest.get(i + 1))
                    .map(PathBuf::from)
            };
            Ok((
                value("--file").expect("file"),
                value("--own"),
                rest.iter().any(|a| a == "--existing"),
            ))
        },
    );
    let app = if let Some(own) = own {
        app.own_dir(own)
    } else {
        app
    };
    let spec = GraphSpec::new("world", Format::new("openings", 1))
        .at(file)
        .durability(cardo_app::Durability::ExplicitSave);
    let spec = if existing { spec.existing() } else { spec };
    app.rules(|| HostRules, cardo_app::decode_core_edits).graph(spec).provider_json(json!({"provider":"openings","version":"1",
        "node_types":[{"name":"openings.host","schema_version":1,"root":true,"edits":"generic","payload":{"kind":"object","fields":{"n":{"kind":"integer"}}}}],
        "operations":[{"name":"openings.rust_registry","effect":"read","fences":"document","input":{"kind":"object","fields":{}},"output":{"kind":"json"}}]}))
        .handlers([GraphHandler::<HostRules>::new("openings.rust_registry","openings",|_,ctx,_| Ok(cardo_app::OperationResult::read(ctx.registry().to_json())))]).run()
}
