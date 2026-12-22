use super::*;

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

// Ingest v1 §2.1, key-addressed targets in upsert.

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

#[test]
fn deleting_a_target_clears_references_held_as_array_items() {
    let mut registry = Registry::new();
    registry
        .enable(
            serde_json::from_value(json!({
                "provider": "p", "version": "1",
                "node_types": [
                    {"name": "t", "schema_version": 1, "root": true, "ports": {"out": {"kind": "number"}},
                     "payload": {"kind": "object", "fields": {}}},
                    {"name": "h", "schema_version": 1, "root": true, "payload": {"kind": "object", "fields": {
                        "plain": {"kind": "array", "items": {"kind": "reference", "on_delete": "clear"}},
                        "either": {"kind": "array", "items": {"kind": "reference_or_literal",
                            "reference": {"on_delete": "clear"}, "literal": {"kind": "string"}}},
                        "ports": {"kind": "array", "items": {"kind": "port_reference",
                            "reference": {"on_delete": "clear"}}},
                        "nested": {"kind": "array", "items": {"kind": "array",
                            "items": {"kind": "reference", "on_delete": "clear"}}}}}}
                ]
            }))
            .unwrap(),
        )
        .unwrap();
    let context = registry.context();
    let mut graph = Graph::create(CoreRules, "g", HistoryPolicy::Full);
    let payload = json!({
        "plain": ["x", "keep", "x"],
        "either": [{"ref": "x"}, {"literal": "x"}],
        "ports": [{"node": "x", "port": "out"}, {"node": "keep", "port": "out"}],
        "nested": [["x"], ["keep", "x"]],
    });
    let edits = vec![
        CoreEdit::Create(Node::new("x", "t", 1, "p", json!({}))),
        CoreEdit::Create(Node::new("keep", "t", 1, "p", json!({}))),
        CoreEdit::Create(Node::new("h", "h", 1, "p", payload)),
    ];
    let stage = graph
        .stage(
            &Target::Current,
            edits,
            Origin::new("add", "test"),
            &context,
        )
        .unwrap();
    graph.commit(stage, &context).unwrap();
    let stage = graph
        .stage(
            &Target::Current,
            vec![CoreEdit::Delete(vec!["x".into()])],
            Origin::new("delete", "test"),
            &context,
        )
        .unwrap();
    graph.commit(stage, &context).unwrap();
    assert_eq!(
        graph.graph_data().get("h").unwrap().payload,
        json!({
            "plain": ["keep"],
            "either": [{"literal": "x"}],
            "ports": [{"node": "keep", "port": "out"}],
            "nested": [[], ["keep"]],
        })
    );

    // A dangling reference is refused by its path, which names the holder once.
    let dangling = Node::new("d", "h", 1, "p", json!({"plain": ["gone"]}));
    let Err(Refusal::InvalidCandidate { rule, message, .. }) = graph.stage(
        &Target::Current,
        vec![CoreEdit::Create(dangling)],
        Origin::new("add", "test"),
        &context,
    ) else {
        panic!("a dangling reference was accepted");
    };
    assert_eq!(
        (rule.as_str(), message.as_str()),
        ("reference_missing", "d.plain[0] -> gone")
    );
}
