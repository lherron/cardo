//! Graph guard tests, written from spec §4 and §8.2.
use cardo_core::graph_data::{Candidate, Changes, GraphData, Link, Node, NodeLayer};
use cardo_core::{
    CommitStore, Context, CoreEdit, CoreRules, Fence, FenceForm, Graph, HistoryPolicy, Origin,
    ProviderDeclarations, ReceiptKind, Refusal, Registry, Rules, Target, WholeGraphFence,
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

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

#[test]
fn incremental_candidate_validation_agrees_with_full_for_changed_nodes_and_deletion() {
    let ctx = registry().context();
    let doc = seeded(HistoryPolicy::None, &ctx);
    let cases: Vec<(&str, Box<dyn Fn(&mut Candidate)>)> = vec![
        (
            "valid payload",
            Box::new(|candidate| {
                candidate
                    .set_field(
                        "a",
                        NodeLayer::Payload,
                        "width",
                        json!(2),
                        &registry().context(),
                    )
                    .unwrap();
            }),
        ),
        (
            "bad payload",
            Box::new(|candidate| {
                candidate
                    .set_field(
                        "a",
                        NodeLayer::Payload,
                        "width",
                        json!("bad"),
                        &registry().context(),
                    )
                    .unwrap();
            }),
        ),
        (
            "missing reference",
            Box::new(|candidate| {
                candidate
                    .set_field(
                        "a",
                        NodeLayer::Payload,
                        "needs",
                        json!("gone"),
                        &registry().context(),
                    )
                    .unwrap();
            }),
        ),
        (
            "cycle",
            Box::new(|candidate| {
                candidate
                    .set_link(
                        "a",
                        "group",
                        Link {
                            parent: Some("b".into()),
                            order: None,
                        },
                        &registry().context(),
                    )
                    .unwrap();
                candidate
                    .set_link(
                        "b",
                        "group",
                        Link {
                            parent: Some("a".into()),
                            order: None,
                        },
                        &registry().context(),
                    )
                    .unwrap();
            }),
        ),
        (
            "delete",
            Box::new(|candidate| {
                candidate
                    .delete(&["a".into()], &registry().context())
                    .unwrap();
            }),
        ),
    ];
    for (label, mutate) in cases {
        let mut candidate = doc.graph_data().candidate();
        mutate(&mut candidate);
        assert_eq!(
            candidate.validate_incremental(&ctx).map_err(rule),
            candidate.validate(&ctx).map_err(rule),
            "{label}"
        );
    }
}

#[test]
fn fence_refuses_wrong_graph_stale_session_and_stale_revision_with_no_change() {
    let ctx = registry().context();
    let mut doc = seeded(HistoryPolicy::Full, &ctx);
    let good = doc.fence();
    let wrong_doc = WholeGraphFence {
        graph_id: "other".into(),
        ..good.clone()
    };
    let wrong_session = WholeGraphFence {
        session: "s-old".into(),
        ..good.clone()
    };
    let wrong_revision = WholeGraphFence {
        revision: 0,
        ..good.clone()
    };
    for (fence, expected) in [
        (wrong_doc, "document_mismatch"),
        (wrong_session, "stale_session"),
        (wrong_revision, "stale_revision"),
    ] {
        let refused = commit(&mut doc, &fence.into(), vec![width("a", 5)], &ctx).unwrap_err();
        assert_eq!(rule(refused), expected);
        assert_eq!(doc.revision(), 1);
        assert_eq!(width_of(&doc, "a"), json!(1));
        assert_eq!(doc.undo_depth(), 1);
    }
    let receipt = commit(&mut doc, &good.into(), vec![width("a", 5)], &ctx).unwrap();
    assert_eq!(receipt.fence, FenceForm::WholeGraph);
    assert_eq!((receipt.revision_before, receipt.revision_after), (1, 2));
}

#[test]
fn a_session_from_before_a_load_is_stale_and_sessions_never_repeat() {
    let ctx = registry().context();
    let mut doc = seeded(HistoryPolicy::Full, &ctx);
    let before = doc.fence();
    let saved = doc.graph_data().clone();
    doc.load(saved.clone(), &ctx).unwrap();
    let first_load = doc.session().to_string();
    doc.load(saved, &ctx).unwrap();
    assert_ne!(first_load, doc.session());
    assert_ne!(before.session, first_load);
    assert_eq!(
        doc.revision(),
        before.revision,
        "load restores the revision"
    );
    let refused = commit(&mut doc, &before.into(), vec![width("a", 2)], &ctx).unwrap_err();
    assert_eq!(rule(refused), "stale_session");
}

#[test]
fn a_stage_is_never_swapped_after_another_commit() {
    let ctx = registry().context();
    let mut doc = seeded(HistoryPolicy::Full, &ctx);
    let old = doc
        .stage(&Target::Current, vec![width("a", 7)], origin(), &ctx)
        .unwrap();
    commit(&mut doc, &Target::Current, vec![width("b", 9)], &ctx).unwrap();
    assert_eq!(rule(doc.commit(old, &ctx).unwrap_err()), "stale_revision");
    assert_eq!(width_of(&doc, "b"), json!(9));
    assert_eq!(width_of(&doc, "a"), json!(1));
    assert_eq!(doc.revision(), 2);
}

#[test]
fn a_stage_from_a_previous_session_is_refused() {
    let ctx = registry().context();
    let mut doc = seeded(HistoryPolicy::Full, &ctx);
    let stage = doc
        .stage(&Target::Current, vec![width("a", 7)], origin(), &ctx)
        .unwrap();
    doc.load(doc.graph_data().clone(), &ctx).unwrap();
    assert_eq!(rule(doc.commit(stage, &ctx).unwrap_err()), "stale_session");
}

#[test]
fn commit_refuses_when_the_registry_generation_moved_after_staging() {
    let mut registry = registry();
    let ctx = registry.context();
    let mut doc = seeded(HistoryPolicy::Full, &ctx);
    let stage = doc
        .stage(&Target::Current, vec![width("a", 3)], origin(), &ctx)
        .unwrap();
    assert_eq!(stage.generation(), ctx.generation());
    registry.reload(core_provider()).unwrap();
    let moved = registry.context();
    let refused = doc.commit(stage, &moved).unwrap_err();
    assert_eq!(rule(refused), "registry_generation_moved");
    assert_eq!(doc.revision(), 1);
    assert_eq!(width_of(&doc, "a"), json!(1));
}

#[test]
fn extension_checks_are_listed_and_block_commit_until_passed() {
    let ctx = registry().context();
    let mut doc = seeded(HistoryPolicy::Full, &ctx);
    let edits = vec![
        CoreEdit::Create(node("c", "checked", json!({"width": 1}))),
        width("a", 2),
    ];
    let stage = doc
        .stage(&Target::Current, edits.clone(), origin(), &ctx)
        .unwrap();
    assert_eq!(
        stage.extension_checks().iter().collect::<Vec<_>>(),
        ["c"],
        "only nodes whose type declares validate"
    );
    assert_eq!(
        rule(doc.commit(stage, &ctx).unwrap_err()),
        "extension_checks_pending"
    );
    assert_eq!(doc.revision(), 1);
    let mut stage = doc.stage(&Target::Current, edits, origin(), &ctx).unwrap();
    stage.extension_checks_passed();
    doc.commit(stage, &ctx).unwrap();
    assert!(doc.graph_data().get("c").is_some());
}

struct FlakyStore {
    fail: Arc<Mutex<bool>>,
    written: Arc<Mutex<Vec<u64>>>,
}

impl CommitStore for FlakyStore {
    fn write(&mut self, next: &GraphData) -> Result<(), Refusal> {
        if *self.fail.lock().unwrap() {
            return Err(Refusal::invalid("store_failed", "disk full"));
        }
        self.written.lock().unwrap().push(next.revision());
        Ok(())
    }
}

#[test]
fn a_store_failure_refuses_commit_undo_and_redo_with_no_change() {
    let ctx = registry().context();
    let mut doc = seeded(HistoryPolicy::Full, &ctx);
    let fail = Arc::new(Mutex::new(false));
    let written = Arc::new(Mutex::new(Vec::new()));
    doc.set_store(Some(Box::new(FlakyStore {
        fail: fail.clone(),
        written: written.clone(),
    })));
    commit(&mut doc, &Target::Current, vec![width("a", 2)], &ctx).unwrap();
    doc.undo(&Target::Current, "gui", &ctx).unwrap();
    assert_eq!(*written.lock().unwrap(), [2, 3], "written before the swap");
    *fail.lock().unwrap() = true;
    let snapshot = (doc.revision(), doc.undo_depth(), doc.redo_depth());
    assert_eq!(
        rule(commit(&mut doc, &Target::Current, vec![width("a", 9)], &ctx).unwrap_err()),
        "store_failed"
    );
    assert_eq!(
        rule(doc.redo(&Target::Current, "gui", &ctx).unwrap_err()),
        "store_failed"
    );
    assert_eq!(
        rule(doc.undo(&Target::Current, "gui", &ctx).unwrap_err()),
        "store_failed"
    );
    assert_eq!(
        snapshot,
        (doc.revision(), doc.undo_depth(), doc.redo_depth())
    );
    assert_eq!(width_of(&doc, "a"), json!(1));
    *fail.lock().unwrap() = false;
    doc.redo(&Target::Current, "gui", &ctx).unwrap();
    assert_eq!(width_of(&doc, "a"), json!(2));
}

struct NoWideItems;

impl Rules for NoWideItems {
    type Edit = CoreEdit;
    fn apply(
        &self,
        candidate: &mut cardo_core::graph_data::Candidate,
        edits: &[CoreEdit],
        context: &Context,
    ) -> Result<(), Refusal> {
        CoreRules.apply(candidate, edits, context)
    }
    fn validate(
        &self,
        nodes: &im::OrdMap<String, Arc<Node>>,
        _context: &Context,
    ) -> Result<(), Refusal> {
        let total: f64 = nodes
            .values()
            .filter_map(|n| n.payload["width"].as_f64())
            .sum();
        if total > 100.0 {
            return Err(Refusal::invalid("too_wide", format!("{total}")));
        }
        Ok(())
    }
}

#[test]
fn apply_schema_structural_and_domain_refusals_leave_nothing() {
    let ctx = registry().context();
    let mut doc = Graph::create(NoWideItems, "doc", HistoryPolicy::Full);
    let stage = doc
        .stage(&Target::Current, vec![create("a")], origin(), &ctx)
        .unwrap();
    doc.commit(stage, &ctx).unwrap();
    let cases: Vec<(Vec<CoreEdit>, &str)> = vec![
        (vec![width("missing", 1)], "node_missing"),
        (
            vec![CoreEdit::SetField {
                id: "a".into(),
                layer: NodeLayer::Payload,
                field: "width".into(),
                value: json!("wide"),
            }],
            "schema refused",
        ),
        (
            vec![CoreEdit::SetField {
                id: "a".into(),
                layer: NodeLayer::Payload,
                field: "needs".into(),
                value: json!("ghost"),
            }],
            "reference_missing",
        ),
        (vec![create("b"), width("b", 500)], "too_wide"),
    ];
    for (edits, expected) in cases {
        let refused = doc
            .stage(&Target::Current, edits, origin(), &ctx)
            .unwrap_err();
        assert!(
            rule(refused.clone()).starts_with(expected),
            "{expected}: {refused}"
        );
        assert_eq!(doc.revision(), 1);
        assert_eq!(doc.graph_data().nodes().len(), 1);
        assert_eq!(doc.undo_depth(), 1);
    }
}

#[test]
fn undo_and_redo_restore_verbatim_and_advance_the_revision() {
    let ctx = registry().context();
    let mut doc = seeded(HistoryPolicy::Full, &ctx);
    let first = commit(&mut doc, &Target::Current, vec![width("a", 2)], &ctx).unwrap();
    let undo = doc.undo(&fenced(&doc), "gui", &ctx).unwrap();
    assert_eq!(undo.kind, ReceiptKind::Undo);
    assert_eq!((undo.revision_before, undo.revision_after), (2, 3));
    assert_eq!(
        undo.restores_receipt_id.as_deref(),
        Some(first.receipt_id.as_str())
    );
    assert_eq!(undo.touched.iter().collect::<Vec<_>>(), ["a"]);
    assert_eq!((undo.undo_depth, undo.redo_depth), (1, 1));
    assert_eq!(width_of(&doc, "a"), json!(1));
    let redo = doc.redo(&Target::Current, "gui", &ctx).unwrap();
    assert_eq!(redo.revision_after, 4, "the revision never goes backwards");
    assert_eq!(width_of(&doc, "a"), json!(2));
    // Undoing a create deletes it; the receipt says so.
    doc.undo(&Target::Current, "gui", &ctx).unwrap();
    let undo_create = doc.undo(&Target::Current, "gui", &ctx).unwrap();
    assert_eq!(undo_create.deleted.len(), 2);
    assert!(doc.graph_data().nodes().is_empty());
    assert_eq!(
        rule(doc.undo(&Target::Current, "gui", &ctx).unwrap_err()),
        "history_unavailable"
    );
    let stale = WholeGraphFence {
        revision: 1,
        ..doc.fence()
    };
    assert_eq!(
        rule(doc.redo(&stale.into(), "gui", &ctx).unwrap_err()),
        "stale_revision"
    );
}

#[test]
fn a_new_edit_after_undo_discards_the_redo_branch() {
    let ctx = registry().context();
    let mut doc = seeded(HistoryPolicy::Full, &ctx);
    commit(&mut doc, &Target::Current, vec![width("a", 2)], &ctx).unwrap();
    commit(&mut doc, &Target::Current, vec![width("a", 3)], &ctx).unwrap();
    doc.undo(&Target::Current, "gui", &ctx).unwrap();
    doc.undo(&Target::Current, "gui", &ctx).unwrap();
    let receipt = commit(&mut doc, &Target::Current, vec![width("b", 5)], &ctx).unwrap();
    assert_eq!(receipt.redo_branch_discarded, 2);
    assert_eq!(receipt.redo_depth, 0);
    assert_eq!(
        rule(doc.redo(&Target::Current, "gui", &ctx).unwrap_err()),
        "history_unavailable"
    );
}

#[test]
fn history_policies_none_bounded_and_full() {
    let ctx = registry().context();
    let mut none = seeded(HistoryPolicy::None, &ctx);
    commit(&mut none, &Target::Current, vec![width("a", 2)], &ctx).unwrap();
    assert_eq!(
        rule(none.undo(&Target::Current, "gui", &ctx).unwrap_err()),
        "history_unavailable"
    );
    let mut bounded = seeded(HistoryPolicy::Bounded(2), &ctx);
    for w in 2..6 {
        commit(&mut bounded, &Target::Current, vec![width("a", w)], &ctx).unwrap();
    }
    assert_eq!(bounded.undo_depth(), 2);
    bounded.undo(&Target::Current, "gui", &ctx).unwrap();
    bounded.undo(&Target::Current, "gui", &ctx).unwrap();
    assert_eq!(
        width_of(&bounded, "a"),
        json!(3),
        "the oldest entries dropped"
    );
    let mut full = seeded(HistoryPolicy::Full, &ctx);
    for w in 2..6 {
        commit(&mut full, &Target::Current, vec![width("a", w)], &ctx).unwrap();
    }
    assert_eq!(full.undo_depth(), 5);
    let history: Vec<_> = full
        .history()
        .map(|r| (r.operation.as_str(), r.revision_before, r.revision_after))
        .collect();
    assert_eq!(history.len(), 5);
    assert_eq!(history[4], ("test.edit", 4, 5));
}

#[test]
fn history_is_cleared_on_load() {
    let ctx = registry().context();
    let mut doc = seeded(HistoryPolicy::Full, &ctx);
    doc.load(doc.graph_data().clone(), &ctx).unwrap();
    assert_eq!(
        rule(doc.undo(&Target::Current, "gui", &ctx).unwrap_err()),
        "history_unavailable"
    );
}

#[test]
fn receipts_carry_the_spec_fields() {
    let ctx = registry().context();
    let mut doc = Graph::create(CoreRules, "doc", HistoryPolicy::Full);
    let stage = doc
        .stage(
            &Target::Current,
            vec![create("a"), create("b")],
            Origin::new("shape.add", "gui"),
            &ctx,
        )
        .unwrap();
    let receipt = doc.commit(stage, &ctx).unwrap();
    let wire = serde_json::to_value(&receipt).unwrap();
    assert_eq!(
        wire,
        json!({
            "receipt_id": receipt.receipt_id,
            "kind": "commit",
            "document_id": "doc",
            "operation": "shape.add",
            "client_role": "gui",
            "session": doc.session(),
            "registry_generation": ctx.generation(),
            "fence": "current",
            "revision_before": 0,
            "revision_after": 1,
            "created": ["a", "b"],
            "touched": [],
            "deleted": [],
            "redo_branch_discarded": 0,
            "undo_depth": 1,
            "redo_depth": 0,
        })
    );
    let receipt = commit(
        &mut doc,
        &Target::Current,
        vec![width("a", 3), CoreEdit::Delete(vec!["b".into()])],
        &ctx,
    )
    .unwrap();
    assert_eq!(receipt.touched.iter().collect::<Vec<_>>(), ["a"]);
    assert_eq!(receipt.deleted.iter().collect::<Vec<_>>(), ["b"]);
    assert_ne!(receipt.receipt_id, wire["receipt_id"]);
}

struct SummaryRules;

impl Rules for SummaryRules {
    type Edit = CoreEdit;

    fn apply(
        &self,
        candidate: &mut Candidate,
        edits: &[Self::Edit],
        context: &Context,
    ) -> Result<(), Refusal> {
        edits
            .iter()
            .try_for_each(|edit| edit.apply(candidate, context))
    }

    fn receipt_summary(
        &self,
        edits: &[Self::Edit],
        before: &GraphData,
        candidate: &Candidate,
        changes: &Changes,
    ) -> Option<Value> {
        Some(json!({
            "edits": edits.len(),
            "before_revision": before.revision(),
            "created": changes.created.len(),
            "candidate_has_a": candidate.get("a").is_some(),
        }))
    }
}

#[test]
fn domain_summary_is_kept_on_the_commit_and_history_receipt() {
    let ctx = registry().context();
    let mut doc = Graph::create(SummaryRules, "doc", HistoryPolicy::Full);
    let stage = doc
        .stage(&Target::Current, vec![create("a")], origin(), &ctx)
        .unwrap();
    let receipt = doc.commit(stage, &ctx).unwrap();
    let expected = json!({"edits": 1, "before_revision": 0, "created": 1, "candidate_has_a": true});
    assert_eq!(receipt.summary, Some(expected.clone()));
    assert_eq!(doc.history().next().unwrap().summary, Some(expected));
    assert_eq!(
        doc.undo(&Target::Current, "gui", &ctx).unwrap().summary,
        None
    );
}

#[test]
fn the_target_is_a_tagged_wire_type_and_refuses_unknown_keys() {
    let fence = WholeGraphFence {
        graph_id: "doc".into(),
        session: "s-1".into(),
        revision: 4,
    };
    let target: Target = fence.clone().into();
    let wire = serde_json::to_value(&target).unwrap();
    assert_eq!(
        wire,
        json!({"fence": {"kind": "whole_document", "document_id": "doc", "session": "s-1", "revision": 4}})
    );
    assert_eq!(serde_json::from_value::<Target>(wire).unwrap(), target);
    assert_eq!(
        serde_json::to_value(Target::Current).unwrap(),
        json!("current")
    );
    assert_eq!(
        serde_json::from_value::<Target>(json!("current")).unwrap(),
        Target::Current
    );
    for bad in [
        json!({"fence": {"kind": "whole_document", "document_id": "doc", "session": "s", "revision": 1, "extra": 1}}),
        json!({"fence": {"kind": "node_scoped", "document_id": "doc"}}),
        json!({"fence": {"document_id": "doc", "session": "s", "revision": 1}}),
        json!(null),
    ] {
        assert!(
            serde_json::from_value::<Target>(bad.clone()).is_err(),
            "{bad}"
        );
    }
    assert!(matches!(target, Target::Fence(Fence::WholeGraph(f)) if f == fence));
}

fn with_unavailable(ctx: &Context) -> (Registry, Graph<CoreRules>) {
    let mut registry = registry();
    let mut doc = Graph::create(CoreRules, "doc", HistoryPolicy::Full);
    commit(
        &mut doc,
        &Target::Current,
        vec![
            create("plain"),
            CoreEdit::Create(node("x", "ext_item", json!({"width": 1}))),
            CoreEdit::Create(node("dep", "dependent", json!({"needs": "x"}))),
            CoreEdit::Create(node("loose", "item", json!({"needs": "x"}))),
        ],
        ctx,
    )
    .unwrap();
    registry.disable("ext").unwrap();
    (registry, doc)
}

#[test]
fn unavailable_nodes_refuse_edits_and_extend_over_required_references_only() {
    let ctx = registry().context();
    let (registry, mut doc) = with_unavailable(&ctx);
    let ctx = registry.context();
    assert_eq!(
        rule(commit(&mut doc, &Target::Current, vec![width("x", 2)], &ctx).unwrap_err()),
        "node_unavailable"
    );
    assert_eq!(
        rule(commit(&mut doc, &Target::Current, vec![width("dep", 2)], &ctx).unwrap_err()),
        "required_target_unavailable"
    );
    commit(&mut doc, &Target::Current, vec![width("loose", 2)], &ctx).unwrap();
    commit(&mut doc, &Target::Current, vec![width("plain", 2)], &ctx).unwrap();
    assert_eq!(
        doc.graph_data().get("x").unwrap().payload,
        json!({"width": 1})
    );
}

#[test]
fn load_never_fails_on_an_unavailable_type_and_keeps_it_verbatim() {
    let full = registry().context();
    let (registry, doc) = with_unavailable(&full);
    let ctx = registry.context();
    let saved: Vec<Value> = doc
        .graph_data()
        .nodes()
        .values()
        .map(|n| serde_json::to_value(n.as_ref()).unwrap())
        .collect();
    let nodes = saved
        .iter()
        .map(|v| serde_json::from_value::<Node>(v.clone()).unwrap());
    let loaded = GraphData::from_nodes("doc", doc.revision(), nodes).unwrap();
    let reopened = Graph::open(CoreRules, loaded, HistoryPolicy::Full, &ctx).unwrap();
    let resaved: Vec<Value> = reopened
        .graph_data()
        .nodes()
        .values()
        .map(|n| serde_json::to_value(n.as_ref()).unwrap())
        .collect();
    assert_eq!(saved, resaved, "unavailable content round-trips verbatim");
    assert_eq!(reopened.revision(), doc.revision());
    assert!(
        registry
            .context()
            .registry()
            .node_type("ext_item", 1)
            .is_none()
    );
}

#[test]
fn undo_after_a_provider_disable_restores_verbatim_without_revalidation() {
    let mut registry = registry();
    let ctx = registry.context();
    let mut doc = Graph::create(CoreRules, "doc", HistoryPolicy::Full);
    commit(
        &mut doc,
        &Target::Current,
        vec![CoreEdit::Create(node("x", "ext_item", json!({"width": 1})))],
        &ctx,
    )
    .unwrap();
    commit(
        &mut doc,
        &Target::Current,
        vec![CoreEdit::Delete(vec!["x".into()])],
        &ctx,
    )
    .unwrap();
    registry.disable("ext").unwrap();
    let ctx = registry.context();
    let receipt = doc.undo(&Target::Current, "gui", &ctx).unwrap();
    assert_eq!(receipt.created.iter().collect::<Vec<_>>(), ["x"]);
    assert_eq!(receipt.registry_generation, ctx.generation());
    assert!(
        doc.graph_data().get("x").is_some(),
        "restored, now unavailable"
    );
    assert_eq!(
        rule(commit(&mut doc, &Target::Current, vec![width("x", 2)], &ctx).unwrap_err()),
        "node_unavailable"
    );
}

#[test]
fn provisioned_ids_are_usable_through_the_guard() {
    let ctx = registry().context();
    let mut doc = seeded(HistoryPolicy::Full, &ctx);
    let ids = doc.provision(2, Some("p"));
    commit(&mut doc, &Target::Current, vec![create(&ids[0])], &ctx).unwrap();
    assert!(!doc.provision(10, Some("p")).contains(&ids[1]));
}

#[test]
fn graph_is_send() {
    fn send<T: Send>() {}
    send::<Graph<CoreRules>>();
}

// Ingest v1 §2: natural keys, upsert, rebuildable graphs, node-scoped fence.

fn keyed_registry() -> Registry {
    let mut registry = registry();
    registry
        .enable(
            serde_json::from_value(json!({
                "provider": "obs", "version": "1",
                "node_types": [
                    {"name": "obs", "schema_version": 1, "root": true, "observation": true,
                     "natural_key": ["name"],
                     "payload": {"kind": "object", "required": ["name"], "fields": {
                        "name": {"kind": "string"}, "n": {"kind": "integer"}
                     }}}
                ]
            }))
            .unwrap(),
        )
        .unwrap();
    registry
        .enable_reserved(
            serde_json::from_value(json!({
                "provider": "cardo", "version": "1",
                "node_types": [
                    {"name": "cardo.ingest_cursor", "schema_version": 1, "root": true,
                     "payload": {"kind": "object", "fields": {"cursor": {"kind": "json"}}}}
                ]
            }))
            .unwrap(),
        )
        .unwrap();
    registry
}

fn key(name: &str) -> serde_json::Map<String, Value> {
    json!({"name": name}).as_object().unwrap().clone()
}

fn upsert(name: &str, n: i64) -> CoreEdit {
    CoreEdit::Upsert {
        type_name: "obs".into(),
        key: key(name),
        payload: json!({"name": name, "n": n}),
        domain: json!({}),
        hierarchies: Default::default(),
    }
}

fn remove_by_key(name: &str) -> CoreEdit {
    CoreEdit::RemoveByKey {
        type_name: "obs".into(),
        key: key(name),
    }
}

fn cursor(value: i64) -> CoreEdit {
    CoreEdit::PutById {
        id: "ingest-cursor:b".into(),
        type_name: "cardo.ingest_cursor".into(),
        payload: json!({"cursor": value}),
        domain: json!({}),
    }
}

fn core_commit(
    doc: &mut Graph<CoreRules>,
    target: &Target,
    edits: Vec<CoreEdit>,
    ctx: &Context,
) -> Result<cardo_core::Receipt, Refusal> {
    let stage = doc.stage_core(target, edits, origin(), ctx)?;
    doc.commit(stage, ctx)
}

fn id_of(doc: &Graph<CoreRules>, name: &str) -> Option<String> {
    doc.graph_data()
        .nodes()
        .values()
        .find(|node| node.type_name == "obs" && node.payload["name"] == json!(name))
        .map(|node| node.id.clone())
}

fn node_scoped(doc: &Graph<CoreRules>, reads: Value) -> Target {
    serde_json::from_value(json!({"fence": {
        "kind": "node_scoped", "document_id": doc.graph_id(),
        "session": doc.session(), "reads": reads
    }}))
    .unwrap()
}

#[test]
fn natural_key_declarations_are_checked_and_the_cardo_prefix_is_reserved() {
    let refused = |registry: &mut Registry, provider: Value| {
        let error = registry
            .enable(serde_json::from_value(provider).unwrap())
            .unwrap_err();
        match error {
            Refusal::ActivationRefused { violations, .. } => violations[0].rule.to_string(),
            other => panic!("{other}"),
        }
    };
    let mut registry = registry();
    let typed = |name: &str, key: Value, fields: Value| {
        json!({"provider": "p", "version": "1", "node_types": [
            {"name": name, "schema_version": 1, "natural_key": key,
             "payload": {"kind": "object", "fields": fields}}]})
    };
    assert_eq!(
        refused(
            &mut registry,
            typed("t", json!(["w"]), json!({"w": {"kind": "number"}}))
        ),
        "natural_key_field"
    );
    assert_eq!(
        refused(&mut registry, typed("t", json!(["missing"]), json!({}))),
        "natural_key_field"
    );
    assert_eq!(
        refused(&mut registry, typed("cardo.x", json!([]), json!({}))),
        "reserved_name"
    );
    registry
        .enable(
            serde_json::from_value(typed("t", json!(["w"]), json!({"w": {"kind": "string"}})))
                .unwrap(),
        )
        .unwrap();
}

#[test]
fn natural_keys_are_unique_per_type_and_upsert_and_remove_are_idempotent() {
    let ctx = keyed_registry().context();
    let mut doc = Graph::create(CoreRules, "doc", HistoryPolicy::Full);
    let obs = |id: &str, name: &str| {
        let mut node = Node::new(id, "obs", 1, "obs", json!({"name": name}));
        node.hierarchies.insert(
            "group".into(),
            Link {
                parent: None,
                order: None,
            },
        );
        CoreEdit::Create(node)
    };
    let err = core_commit(
        &mut doc,
        &Target::Current,
        vec![obs("x", "a"), obs("y", "a")],
        &ctx,
    )
    .unwrap_err();
    assert_eq!(rule(err), "natural_key_conflict");

    let first = core_commit(&mut doc, &Target::Current, vec![upsert("a", 1)], &ctx).unwrap();
    assert_eq!(first.created.len(), 1);
    let a = id_of(&doc, "a").unwrap();
    assert!(a.starts_with("obs-"));
    // Replaying the same upsert changes nothing but the revision.
    let replay = core_commit(&mut doc, &Target::Current, vec![upsert("a", 1)], &ctx).unwrap();
    assert!(replay.created.is_empty() && replay.touched.is_empty());
    let changed = core_commit(&mut doc, &Target::Current, vec![upsert("a", 2)], &ctx).unwrap();
    assert_eq!(changed.touched.iter().collect::<Vec<_>>(), vec![&a]);
    assert_eq!(doc.graph_data().get(&a).unwrap().payload["n"], json!(2));

    // A plain create of an existing key is a conflict, not a second node.
    let err = core_commit(&mut doc, &Target::Current, vec![obs("z", "a")], &ctx).unwrap_err();
    assert_eq!(rule(err), "natural_key_conflict");
    let err = core_commit(
        &mut doc,
        &Target::Current,
        vec![CoreEdit::Upsert {
            type_name: "obs".into(),
            key: key("a"),
            payload: json!({"name": "b"}),
            domain: json!({}),
            hierarchies: Default::default(),
        }],
        &ctx,
    )
    .unwrap_err();
    assert_eq!(rule(err), "natural_key_mismatch");
    let err = core_commit(
        &mut doc,
        &Target::Current,
        vec![CoreEdit::RemoveByKey {
            type_name: "item".into(),
            key: key("a"),
        }],
        &ctx,
    )
    .unwrap_err();
    assert_eq!(rule(err), "natural_key_undeclared");

    // Two upserts of one key in a batch land on one node.
    core_commit(
        &mut doc,
        &Target::Current,
        vec![upsert("c", 1), upsert("c", 3)],
        &ctx,
    )
    .unwrap();
    assert_eq!(
        doc.graph_data()
            .get(&id_of(&doc, "c").unwrap())
            .unwrap()
            .payload["n"],
        json!(3)
    );

    let removed = core_commit(&mut doc, &Target::Current, vec![remove_by_key("a")], &ctx).unwrap();
    assert_eq!(removed.deleted.iter().collect::<Vec<_>>(), vec![&a]);
    let again = core_commit(&mut doc, &Target::Current, vec![remove_by_key("a")], &ctx).unwrap();
    assert!(again.deleted.is_empty());
    // The key is free again, and a recreated node never reuses the old id.
    core_commit(&mut doc, &Target::Current, vec![upsert("a", 1)], &ctx).unwrap();
    assert_ne!(id_of(&doc, "a").unwrap(), a);

    // Undo restores verbatim, and the index follows it.
    doc.undo(&Target::Current, "agent", &ctx).unwrap();
    doc.undo(&Target::Current, "agent", &ctx).unwrap();
    doc.undo(&Target::Current, "agent", &ctx).unwrap();
    assert_eq!(id_of(&doc, "a").unwrap(), a);
    let err = core_commit(&mut doc, &Target::Current, vec![obs("z", "a")], &ctx).unwrap_err();
    assert_eq!(rule(err), "natural_key_conflict");
}

#[test]
fn a_loaded_graph_with_a_duplicate_key_is_refused() {
    let ctx = keyed_registry().context();
    let obs = |id: &str| {
        let mut node = Node::new(id, "obs", 1, "obs", json!({"name": "same"}));
        node.hierarchies.insert(
            "group".into(),
            Link {
                parent: None,
                order: None,
            },
        );
        node
    };
    let graph_data = GraphData::from_nodes("doc", 3, [obs("x"), obs("y")]).unwrap();
    let err = Graph::open(CoreRules, graph_data, HistoryPolicy::None, &ctx)
        .err()
        .unwrap();
    assert_eq!(rule(err), "natural_key_conflict");
}

#[test]
fn node_scoped_fence_checks_node_and_absent_and_rebases_on_commit() {
    let ctx = keyed_registry().context();
    let mut doc = Graph::create(CoreRules, "doc", HistoryPolicy::Full);
    core_commit(&mut doc, &Target::Current, vec![upsert("other", 0)], &ctx).unwrap();

    // First run: the cursor is absent.
    let bootstrap = node_scoped(&doc, json!([{"kind": "absent", "id": "ingest-cursor:b"}]));
    let stage = doc
        .stage_core(&bootstrap, vec![upsert("a", 1), cursor(1)], origin(), &ctx)
        .unwrap();
    // Another writer commits to an unrelated node in between.
    core_commit(&mut doc, &Target::Current, vec![upsert("other", 1)], &ctx).unwrap();
    let receipt = doc.commit(stage, &ctx).unwrap();
    assert!(receipt.rebased);
    assert_eq!(receipt.fence, FenceForm::NodeScoped);
    assert_eq!(json!(receipt)["rebased"], json!(true));
    assert_eq!(
        doc.graph_data()
            .get(&id_of(&doc, "other").unwrap())
            .unwrap()
            .payload["n"],
        json!(1)
    );

    // The same premise now fails: the cursor exists.
    let err = core_commit(&mut doc, &bootstrap, vec![cursor(9)], &ctx).unwrap_err();
    assert_eq!(rule(err), "stale_read");

    // node(X)@r holds until X changes; an unmoved commit is not rebased.
    let at = doc
        .graph_data()
        .get("ingest-cursor:b")
        .unwrap()
        .updated_revision;
    let next = node_scoped(
        &doc,
        json!([{"kind": "node", "id": "ingest-cursor:b", "revision": at}]),
    );
    let receipt = core_commit(&mut doc, &next, vec![upsert("a", 2), cursor(2)], &ctx).unwrap();
    assert!(!receipt.rebased);
    assert!(json!(receipt).get("rebased").is_none());

    // A stage whose cursor moved before commit is discarded, never swapped.
    let stale = node_scoped(
        &doc,
        json!([{"kind": "node", "id": "ingest-cursor:b", "revision": doc.revision()}]),
    );
    let stage = doc
        .stage_core(&stale, vec![upsert("a", 3), cursor(3)], origin(), &ctx)
        .unwrap();
    core_commit(&mut doc, &Target::Current, vec![cursor(4)], &ctx).unwrap();
    let before = doc.revision();
    assert_eq!(rule(doc.commit(stage, &ctx).unwrap_err()), "stale_read");
    assert_eq!(doc.revision(), before);
    assert_eq!(
        doc.graph_data().get("ingest-cursor:b").unwrap().payload["cursor"],
        json!(4)
    );

    // Unknown predicate kinds (key, children, all) do not parse.
    let deferred: Result<Target, _> = serde_json::from_value(json!({"fence": {
        "kind": "node_scoped", "document_id": "doc", "session": doc.session(),
        "reads": [{"kind": "all", "type": "obs", "revision": 1}]}}));
    assert!(deferred.is_err());
    // A stale session is refused as for any fence.
    let other = serde_json::from_value(json!({"fence": {
        "kind": "node_scoped", "document_id": "doc", "session": "s-old", "reads": []}}))
    .unwrap();
    assert_eq!(
        rule(core_commit(&mut doc, &other, vec![], &ctx).unwrap_err()),
        "stale_session"
    );
}

#[test]
fn concurrent_upserts_of_different_keys_both_commit_with_distinct_ids() {
    let ctx = keyed_registry().context();
    let mut doc = Graph::create(CoreRules, "doc", HistoryPolicy::None);
    let fence = node_scoped(&doc, json!([]));
    let first = doc
        .stage_core(&fence, vec![upsert("a", 1)], origin(), &ctx)
        .unwrap();
    let second = doc
        .stage_core(&fence, vec![upsert("b", 1)], origin(), &ctx)
        .unwrap();
    let one = doc.commit(first, &ctx).unwrap();
    let two = doc.commit(second, &ctx).unwrap();
    assert!(!one.rebased && two.rebased);
    assert_ne!(one.created, two.created);
    assert_eq!(two.created.iter().next(), id_of(&doc, "b").as_ref());
    assert_eq!(doc.graph_data().nodes().len(), 2);
}

#[test]
fn a_rebuildable_graph_admits_only_observations_and_the_cursor() {
    let ctx = keyed_registry().context();
    let mut doc = Graph::create_rebuildable(CoreRules, "doc", HistoryPolicy::None);
    assert!(doc.is_rebuildable());
    let err = core_commit(&mut doc, &Target::Current, vec![create("i")], &ctx).unwrap_err();
    assert_eq!(rule(err), "not_rebuildable");
    core_commit(
        &mut doc,
        &Target::Current,
        vec![upsert("a", 1), cursor(1)],
        &ctx,
    )
    .unwrap();

    let mut plain = Graph::create(CoreRules, "doc", HistoryPolicy::None);
    core_commit(&mut plain, &Target::Current, vec![create("i")], &ctx).unwrap();
    let err = Graph::open_rebuildable(
        CoreRules,
        plain.graph_data().clone(),
        HistoryPolicy::None,
        &ctx,
    )
    .err()
    .unwrap();
    assert_eq!(rule(err), "not_rebuildable");
}

// Ingest v1 §2.1, key-addressed targets in upsert (T-12184).

fn targets_registry() -> Registry {
    let mut registry = keyed_registry();
    registry
        .enable(
            serde_json::from_value(json!({
                "provider": "kt", "version": "1",
                "hierarchies": [{"name": "lineage"},
                                {"name": "ranked", "ordered": true, "sort_key": "authored"}],
                "node_types": [
                    {"name": "host", "schema_version": 1, "root": true, "natural_key": ["name"],
                     "parents": {"group": {}}, "ports": {"out": {"kind": "number"}},
                     "payload": {"kind": "object", "required": ["name"],
                                 "fields": {"name": {"kind": "string"}}}},
                    {"name": "member", "schema_version": 1, "root": true, "natural_key": ["name"],
                     "parents": {"group": {}, "lineage": {"types": ["host"]}, "ranked": {"types": ["host"]}},
                     "payload": {"kind": "object", "required": ["name"], "fields": {
                        "name": {"kind": "string"},
                        "one": {"kind": "reference", "targets": {"types": ["host"]}, "on_delete": "cascade"},
                        "many": {"kind": "reference", "cardinality": "list", "on_delete": "clear"},
                        "either": {"kind": "reference_or_literal", "reference": {"on_delete": "clear"},
                                   "literal": {"kind": "string"}},
                        "port": {"kind": "port_reference", "reference": {"on_delete": "clear"}},
                        "nested": {"kind": "object", "fields": {
                            "deep": {"kind": "array", "items": {"kind": "reference", "on_delete": "clear"}}}},
                        "data": {"kind": "json"}
                     }}}
                ]
            }))
            .unwrap(),
        )
        .unwrap();
    registry
}

fn wire_upsert(body: Value) -> CoreEdit {
    cardo_core::decode_core_edit("upsert", body)
        .unwrap()
        .unwrap()
}

fn host(name: &str) -> CoreEdit {
    wire_upsert(json!({"type": "host", "key": {"name": name}, "payload": {"name": name}}))
}

fn to(type_name: &str, name: &str) -> Value {
    json!({"type": type_name, "key": {"name": name}})
}

fn keyed_id(doc: &Graph<CoreRules>, type_name: &str, name: &str) -> String {
    doc.graph_data()
        .nodes()
        .values()
        .find(|node| node.type_name == type_name && node.payload["name"] == json!(name))
        .map(|node| node.id.clone())
        .unwrap()
}

fn lineage(doc: &Graph<CoreRules>, id: &str) -> Option<String> {
    doc.graph_data().get(id).unwrap().hierarchies["lineage"]
        .parent
        .clone()
}

fn unknown_target(refusal: Refusal) -> (String, String) {
    match refusal {
        Refusal::InvalidCandidate {
            rule,
            message,
            violations,
            ..
        } => {
            assert_eq!(rule, "unknown_target", "{message}");
            assert_eq!(violations.len(), 1);
            assert_eq!(violations[0].rule, "unknown_target");
            (violations[0].path.clone(), message)
        }
        other => panic!("{other}"),
    }
}

#[test]
fn keyed_targets_resolve_at_declared_reference_positions_only() {
    let ctx = targets_registry().context();
    let mut doc = Graph::create(CoreRules, "doc", HistoryPolicy::Full);
    let member = wire_upsert(json!({
        "type": "member", "key": {"name": "m"},
        "hierarchies": {"lineage": {"parent": to("host", "h1")}},
        "payload": {"name": "m", "one": to("host", "h1"),
                    "many": [to("host", "h1"), to("host", "h2")],
                    "either": {"ref": to("host", "h2")},
                    "port": {"node": to("host", "h1"), "port": "out"},
                    "nested": {"deep": [to("host", "h2")]},
                    "data": to("host", "h1")}
    }));
    // One batch: the hosts, then the member keyed to them.
    let receipt = core_commit(
        &mut doc,
        &Target::Current,
        vec![host("h1"), host("h2"), member.clone()],
        &ctx,
    )
    .unwrap();
    assert_eq!(receipt.created.len(), 3);
    let (h1, h2, m) = (
        keyed_id(&doc, "host", "h1"),
        keyed_id(&doc, "host", "h2"),
        keyed_id(&doc, "member", "m"),
    );
    let payload = &doc.graph_data().get(&m).unwrap().payload;
    assert_eq!(payload["one"], json!(h1));
    assert_eq!(payload["many"], json!([h1, h2]));
    assert_eq!(payload["either"], json!({"ref": h2}));
    assert_eq!(payload["port"], json!({"node": h1, "port": "out"}));
    assert_eq!(payload["nested"], json!({"deep": [h2]}));
    // Ordinary data that looks like a target is stored as written.
    assert_eq!(payload["data"], to("host", "h1"));
    assert_eq!(lineage(&doc, &m), Some(h1.clone()));
    // Unnamed hierarchies are roots, as for any created node.
    assert_eq!(
        doc.graph_data().get(&m).unwrap().hierarchies["group"].parent,
        None
    );
    // Replaying the batch, targets and links included, changes nothing.
    let replay = core_commit(
        &mut doc,
        &Target::Current,
        vec![host("h1"), host("h2"), member],
        &ctx,
    )
    .unwrap();
    assert!(replay.created.is_empty() && replay.touched.is_empty() && replay.deleted.is_empty());
    // The stored ids are ordinary references: on_delete applies.
    core_commit(
        &mut doc,
        &Target::Current,
        vec![CoreEdit::Delete(vec![h1])],
        &ctx,
    )
    .unwrap();
    assert!(
        doc.graph_data().get(&m).is_none(),
        "one: cascade took the member"
    );
}

#[test]
fn an_absent_target_refuses_unknown_target_at_its_edit_and_path() {
    let ctx = targets_registry().context();
    let mut doc = Graph::create(CoreRules, "doc", HistoryPolicy::Full);
    let member = |payload: Value, hierarchies: Value| {
        wire_upsert(json!({"type": "member", "key": {"name": "m"},
                           "payload": payload, "hierarchies": hierarchies}))
    };
    let refused = |doc: &mut Graph<CoreRules>, edits| {
        let before = doc.revision();
        let error = core_commit(doc, &Target::Current, edits, &ctx).unwrap_err();
        assert_eq!(doc.revision(), before);
        unknown_target(error)
    };
    let (path, message) = refused(
        &mut doc,
        vec![
            host("h1"),
            member(
                json!({"name": "m", "many": [to("host", "h1"), to("host", "gone")]}),
                json!({}),
            ),
        ],
    );
    assert_eq!(path, "edits[1].payload.many[1]");
    assert_eq!(
        message,
        r#"edits[1].payload.many[1]: no live host has the key {"name":"gone"}"#
    );
    let (path, _) = refused(
        &mut doc,
        vec![
            host("h1"),
            member(
                json!({"name": "m"}),
                json!({"lineage": {"parent": to("host", "gone")}}),
            ),
        ],
    );
    assert_eq!(path, "edits[1].hierarchies.lineage.parent");
    // No forward targets: the parent's upsert after its child is too late.
    let (path, _) = refused(
        &mut doc,
        vec![
            member(
                json!({"name": "m"}),
                json!({"lineage": {"parent": to("host", "h3")}}),
            ),
            host("h3"),
        ],
    );
    assert_eq!(path, "edits[0].hierarchies.lineage.parent");
    // A target's key is checked as an upsert's key is.
    let error = core_commit(
        &mut doc,
        &Target::Current,
        vec![member(
            json!({"name": "m", "one": {"type": "host", "key": {"id": "h1"}}}),
            json!({}),
        )],
        &ctx,
    )
    .unwrap_err();
    assert_eq!(rule(error), "natural_key_mismatch");
}

#[test]
fn upsert_relinks_named_hierarchies_and_keeps_the_rest() {
    let ctx = targets_registry().context();
    let mut doc = Graph::create(CoreRules, "doc", HistoryPolicy::Full);
    let member = |hierarchies: Value| {
        wire_upsert(json!({"type": "member", "key": {"name": "m"},
                           "payload": {"name": "m"}, "hierarchies": hierarchies}))
    };
    let under = |name: &str| json!({"lineage": {"parent": to("host", name)}});
    core_commit(
        &mut doc,
        &Target::Current,
        vec![host("h1"), host("h2"), member(under("h1"))],
        &ctx,
    )
    .unwrap();
    let (h2, m) = (keyed_id(&doc, "host", "h2"), keyed_id(&doc, "member", "m"));
    // Re-upserted under h2: moved, same id.
    let moved = core_commit(&mut doc, &Target::Current, vec![member(under("h2"))], &ctx).unwrap();
    assert_eq!(moved.touched.iter().collect::<Vec<_>>(), [&m]);
    assert_eq!(lineage(&doc, &m), Some(h2.clone()));
    // Omitting hierarchies leaves the link alone, and changes nothing.
    let kept = core_commit(&mut doc, &Target::Current, vec![member(json!({}))], &ctx).unwrap();
    assert!(kept.touched.is_empty());
    assert_eq!(lineage(&doc, &m), Some(h2));
    // null makes it a root, where the type admits one.
    core_commit(
        &mut doc,
        &Target::Current,
        vec![member(json!({"lineage": {"parent": null}}))],
        &ctx,
    )
    .unwrap();
    assert_eq!(lineage(&doc, &m), None);
    // An authored-sorted hierarchy needs an order a keyed link lacks.
    let error = core_commit(
        &mut doc,
        &Target::Current,
        vec![member(json!({"ranked": {"parent": to("host", "h1")}}))],
        &ctx,
    )
    .unwrap_err();
    assert_eq!(rule(error), "order_missing");
    let error = core_commit(
        &mut doc,
        &Target::Current,
        vec![member(json!({"nowhere": {"parent": null}}))],
        &ctx,
    )
    .unwrap_err();
    assert!(matches!(
        error,
        Refusal::UnknownDeclaration {
            family: "hierarchy",
            ..
        }
    ));
    // A placement is {"parent": target | null}, nothing else.
    for bad in [json!({"lineage": {}}), json!({"lineage": {"parent": "h1"}})] {
        let body = json!({"type": "member", "key": {"name": "m"}, "payload": {"name": "m"},
                          "hierarchies": bad});
        let error = cardo_core::decode_core_edit("upsert", body)
            .unwrap()
            .unwrap_err();
        assert_eq!(rule(error), "edit_rejected");
    }
}
