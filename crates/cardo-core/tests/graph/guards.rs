use super::*;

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
