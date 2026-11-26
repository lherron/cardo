//! Graph guard tests, written from spec §4 and §8.2.
use cardo_core::graph_data::{Candidate, Changes, GraphData, Link, Node, NodeLayer};
use cardo_core::{
    CommitStore, Context, CoreEdit, CoreRules, Fence, FenceForm, Graph, HistoryPolicy, Origin,
    ProviderDeclarations, ReceiptKind, Refusal, Registry, Rules, Target, WholeGraphFence,
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

#[path = "graph/guards.rs"]
mod guards;
#[path = "graph/history.rs"]
mod history;
#[path = "graph/keyed.rs"]
mod keyed;

fn core_provider() -> ProviderDeclarations {
    serde_json::from_value(json!({
        "provider": "core-test", "version": "1",
        "hierarchies": [{"name": "group"}],
        "node_types": [
            {"name": "item", "schema_version": 1, "root": true, "parents": {"group": {}},
             "payload": {"kind": "object", "fields": {
                "width": {"kind": "number"},
                "needs": {"kind": "reference", "on_delete": "refuse"}
             }}},
            {"name": "checked", "schema_version": 1, "root": true, "validate": true,
             "parents": {"group": {}},
             "payload": {"kind": "object", "fields": {"width": {"kind": "number"}}}},
            {"name": "dependent", "schema_version": 1, "root": true, "parents": {"group": {}},
             "payload": {"kind": "object", "required": ["needs"], "fields": {
                "needs": {"kind": "reference", "on_delete": "refuse"},
                "width": {"kind": "number"}
             }}}
        ]
    }))
    .unwrap()
}

fn ext_provider() -> ProviderDeclarations {
    serde_json::from_value(json!({
        "provider": "ext", "version": "1",
        "node_types": [
            {"name": "ext_item", "schema_version": 1, "root": true, "parents": {"group": {}},
             "payload": {"kind": "object", "fields": {"width": {"kind": "number"}}}}
        ]
    }))
    .unwrap()
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    registry.enable(core_provider()).unwrap();
    registry.enable(ext_provider()).unwrap();
    registry
}

fn node(id: &str, type_name: &str, payload: Value) -> Node {
    let provider = if type_name == "ext_item" {
        "ext"
    } else {
        "core-test"
    };
    let mut node = Node::new(id, type_name, 1, provider, payload);
    node.hierarchies.insert(
        "group".into(),
        Link {
            parent: None,
            order: None,
        },
    );
    node
}

fn create(id: &str) -> CoreEdit {
    CoreEdit::Create(node(id, "item", json!({"width": 1})))
}

fn width(id: &str, value: i64) -> CoreEdit {
    CoreEdit::SetField {
        id: id.into(),
        layer: NodeLayer::Payload,
        field: "width".into(),
        value: json!(value),
    }
}

fn origin() -> Origin {
    Origin::new("test.edit", "agent")
}

fn fenced(doc: &Graph<CoreRules>) -> Target {
    doc.fence().into()
}

fn rule(refusal: Refusal) -> String {
    match refusal {
        Refusal::Guard { rule, .. } => rule.to_string(),
        Refusal::InvalidCandidate { rule, .. } => rule,
        other => format!("{other}"),
    }
}

fn commit(
    doc: &mut Graph<CoreRules>,
    target: &Target,
    edits: Vec<CoreEdit>,
    ctx: &Context,
) -> Result<cardo_core::Receipt, Refusal> {
    let stage = doc.stage(target, edits, origin(), ctx)?;
    doc.commit(stage, ctx)
}

fn width_of(doc: &Graph<CoreRules>, id: &str) -> Value {
    doc.graph_data().get(id).unwrap().payload["width"].clone()
}

/// A graph at revision 1 holding items a and b.
fn seeded(policy: HistoryPolicy, ctx: &Context) -> Graph<CoreRules> {
    let mut doc = Graph::create(CoreRules, "doc", policy);
    commit(
        &mut doc,
        &Target::Current,
        vec![create("a"), create("b")],
        ctx,
    )
    .unwrap();
    doc
}
