use super::*;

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
