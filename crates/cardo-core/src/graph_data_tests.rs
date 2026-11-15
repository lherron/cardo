use super::{GraphData, Link, Node, NodeLayer};
use crate::{Context, ProviderDeclarations, Registry};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

fn context(sort_key: &str) -> Context {
    context_with_cascade(sort_key, false)
}
fn context_with_cascade(sort_key: &str, cascade: bool) -> Context {
    let on_delete = if cascade { "cascade" } else { "refuse" };
    let sort_key = if sort_key == "authored" {
        json!("authored")
    } else {
        json!({"domain":"plane,order"})
    };
    let mut provider = json!({
        "provider": "test", "version": "1",
        "node_families": [{"name":"base", "domain_attributes": {
            "kind":"object", "fields":{"plane":{"kind":"integer"},"order":{"kind":"integer"}}
        }}],
        "hierarchies": [
            {"name":"group", "ordered":false, "on_delete":on_delete},
            {"name":"owner", "ordered":true, "sort_key":sort_key, "on_delete":on_delete}
        ],
        "node_types": [
            {"name":"item", "schema_version":1, "family":"base", "root":true,
                "parents":{"group":{},"owner":{}},
                "ports":{"out":{"kind":"number"}},
                "payload":{"kind":"object", "fields":{
                    "name":{"kind":"string"},
                    "ref":{"kind":"reference", "on_delete":"refuse", "targets":{"types":["item"]}},
                    "clear":{"kind":"reference", "on_delete":"clear"},
                    "cascade":{"kind":"reference", "on_delete":"cascade"},
                    "required_ref":{"kind":"reference", "on_delete":"refuse"},
                    "choice":{"kind":"reference_or_literal", "reference":{}, "literal":{"kind":"string"}},
                    "port":{"kind":"port_reference", "reference":{}},
                    "refs":{"kind":"reference", "cardinality":"list", "on_delete":"clear"}
                }}
            }
        ]
    });
    let mut required = provider["node_types"][0].clone();
    required["name"] = json!("required");
    required["payload"]["required"] = json!(["required_ref"]);
    provider["node_types"]
        .as_array_mut()
        .unwrap()
        .push(required);
    let provider: ProviderDeclarations = serde_json::from_value(provider).unwrap();
    let mut registry = Registry::new();
    registry.enable(provider).unwrap();
    registry.context()
}
fn node(id: &str, payload: Value, parent: Option<&str>, order: Option<&str>) -> Node {
    let mut node = Node::new(id, "item", 1, "test", payload);
    node.hierarchies.insert(
        "group".into(),
        Link {
            parent: parent.map(str::to_string),
            order: None,
        },
    );
    node.hierarchies.insert(
        "owner".into(),
        Link {
            parent: parent.map(str::to_string),
            order: order.map(str::to_string),
        },
    );
    node
}
fn check_rule(error: crate::Refusal, rule: &str) {
    assert!(
        matches!(error, crate::Refusal::InvalidCandidate { rule: found, .. } if found == rule),
        "expected {rule}"
    );
}
#[test]
fn ids_are_one_namespace_and_provisioned_ids_are_session_unique() {
    let mut doc = GraphData::new("d");
    let ids = doc.provision(2, Some("x"));
    let mut candidate = doc.candidate();
    candidate
        .create(node(&ids[0], json!({}), None, None))
        .unwrap();
    check_rule(
        candidate
            .create(node(&ids[0], json!({}), None, None))
            .unwrap_err(),
        "duplicate_id",
    );
    doc.install(candidate).unwrap();
    let mut candidate = doc.candidate();
    candidate
        .delete(&[ids[0].clone()], &context("authored"))
        .unwrap();
    doc.install(candidate).unwrap();
    assert!(!doc.provision(100, Some("x")).contains(&ids[0]));
    let loaded = GraphData::from_nodes("d", 2, [node(&ids[1], json!({}), None, None)]).unwrap();
    let mut loaded = loaded;
    assert_ne!(loaded.provision(1, Some("x")), vec![ids[1].clone()]);
    check_rule(
        GraphData::from_nodes(
            "d",
            0,
            [
                node("same", json!({}), None, None),
                node("same", json!({}), None, None),
            ],
        )
        .unwrap_err(),
        "duplicate_id",
    );
}
#[test]
fn hierarchy_order_parent_cycle_and_orphaning_are_checked() {
    let ctx = context("authored");
    let mut doc = GraphData::new("d");
    let mut c = doc.candidate();
    c.create(node("root", json!({}), None, None)).unwrap();
    c.create(node("b", json!({}), Some("root"), Some("b")))
        .unwrap();
    c.create(node("a", json!({}), Some("root"), Some("a")))
        .unwrap();
    c.validate(&ctx).unwrap();
    doc.install(c).unwrap();
    assert_eq!(doc.children("root", "owner", &ctx).unwrap(), ["a", "b"]);
    let mut c = doc.candidate();
    check_rule(
        c.delete(&["root".into()], &ctx).unwrap_err(),
        "delete_has_child",
    );
    c.set_link(
        "root",
        "group",
        Link {
            parent: Some("a".into()),
            order: None,
        },
        &ctx,
    )
    .unwrap();
    check_rule(c.validate(&ctx).unwrap_err(), "hierarchy_cycle");
    let mut c = doc.candidate();
    c.set_link(
        "a",
        "owner",
        Link {
            parent: Some("missing".into()),
            order: Some("a".into()),
        },
        &ctx,
    )
    .unwrap();
    check_rule(c.validate(&ctx).unwrap_err(), "parent_missing");
}
#[test]
fn domain_order_and_references_use_declarations_only() {
    let ctx = context("domain:plane,order");
    let mut doc = GraphData::new("d");
    let mut c = doc.candidate();
    c.create(node("root", json!({}), None, None)).unwrap();
    let mut b = node(
        "b",
        json!({"choice":{"ref":"a"},"port":{"node":"a","port":"out"}}),
        Some("root"),
        None,
    );
    b.domain_attributes = json!({"plane":1,"order":1});
    c.create(b).unwrap();
    let mut a = node("a", json!({"name":"A"}), Some("root"), None);
    a.domain_attributes = json!({"plane":0,"order":5});
    c.create(a).unwrap();
    c.validate(&ctx).unwrap();
    doc.install(c).unwrap();
    assert_eq!(doc.children("root", "owner", &ctx).unwrap(), ["a", "b"]);
    let mut c = doc.candidate();
    c.set_field(
        "b",
        NodeLayer::Payload,
        "port",
        json!({"node":"a","port":"absent"}),
        &ctx,
    )
    .unwrap();
    check_rule(c.validate(&ctx).unwrap_err(), "port_missing");
}
#[test]
fn delete_policies_and_copy_remap_are_complete() {
    let ctx = context("authored");
    let mut doc = GraphData::new("d");
    let mut c = doc.candidate();
    c.create(node("root", json!({}), None, None)).unwrap();
    c.create(node("a", json!({}), Some("root"), Some("a")))
        .unwrap();
    c.create(node(
        "b",
        json!({"ref":"a", "choice":{"ref":"a"}, "refs":["a"]}),
        Some("a"),
        Some("b"),
    ))
    .unwrap();
    c.validate(&ctx).unwrap();
    doc.install(c).unwrap();
    let mut c = doc.candidate();
    check_rule(c.delete(&["a".into()], &ctx).unwrap_err(), "delete_refused");
    let ids = doc
        .copy_subtree(&mut c, "a", "owner", Some("copy"), &ctx)
        .unwrap();
    c.validate(&ctx).unwrap();
    assert_eq!(c.get(&ids["b"]).unwrap().payload["ref"], ids["a"]);
    assert_eq!(c.get(&ids["b"]).unwrap().payload["choice"]["ref"], ids["a"]);
    assert_eq!(c.get(&ids["b"]).unwrap().payload["refs"][0], ids["a"]);
    doc.install(c).unwrap();
    let mut c = doc.candidate();
    c.delete(&[ids["a"].clone(), ids["b"].clone()], &ctx)
        .unwrap();
    c.validate(&ctx).unwrap();
}
#[test]
fn clear_and_cascade_do_not_lose_unrelated_content() {
    let ctx = context("authored");
    let mut doc = GraphData::new("d");
    let mut c = doc.candidate();
    c.create(node("a", json!({}), None, None)).unwrap();
    c.create(node("b", json!({"clear":"a", "name":"keep"}), None, None))
        .unwrap();
    c.create(node("c", json!({"cascade":"a"}), None, None))
        .unwrap();
    c.validate(&ctx).unwrap();
    doc.install(c).unwrap();
    let mut c = doc.candidate();
    c.delete(&["a".into()], &ctx).unwrap();
    c.validate(&ctx).unwrap();
    assert!(c.get("a").is_none() && c.get("c").is_none());
    assert_eq!(c.get("b").unwrap().payload, json!({"name":"keep"}));
}
#[test]
fn unavailable_nodes_round_trip_and_required_dependents_refuse_edit() {
    let ctx = context("authored");
    let mut unknown = node("missing", json!({"opaque": [1,2]}), None, None);
    unknown.type_name = "unloaded".into();
    let mut holder = node("holder", json!({"required_ref":"missing"}), None, None);
    holder.type_name = "required".into();
    let doc = GraphData::from_nodes("d", 7, [unknown.clone(), holder]).unwrap();
    let mut c = doc.candidate();
    c.validate(&ctx).unwrap();
    check_rule(
        c.set_field("holder", NodeLayer::Payload, "name", json!("x"), &ctx)
            .unwrap_err(),
        "required_target_unavailable",
    );
    check_rule(
        c.set_field("missing", NodeLayer::Payload, "opaque", json!(2), &ctx)
            .unwrap_err(),
        "node_unavailable",
    );
    assert_eq!(
        serde_json::to_value(doc.get("missing").unwrap().as_ref()).unwrap()["payload"],
        unknown.payload
    );
}
#[test]
fn null_is_not_unset_and_typed_views_share_a_node_revision() {
    let ctx = context("authored");
    let mut doc = GraphData::new("d");
    let mut c = doc.candidate();
    c.create(node("a", json!({"name":"x"}), None, None))
        .unwrap();
    c.validate(&ctx).unwrap();
    doc.install(c).unwrap();
    let one = doc
        .get("a")
        .unwrap()
        .payload_view::<BTreeMap<String, String>>()
        .unwrap();
    let two = doc
        .get("a")
        .unwrap()
        .payload_view::<BTreeMap<String, String>>()
        .unwrap();
    assert!(Arc::ptr_eq(&one, &two));
    let mut c = doc.candidate();
    c.set_field("a", NodeLayer::Payload, "name", Value::Null, &ctx)
        .unwrap();
    assert!(c.validate(&ctx).is_err());
    let mut c = doc.candidate();
    c.remove_field("a", NodeLayer::Payload, "name", &ctx)
        .unwrap();
    c.validate(&ctx).unwrap();
    assert_eq!(c.get("a").unwrap().updated_revision, 2);
}
#[test]
fn public_api_has_no_derived_result_channel() {
    let node = node("a", json!({}), None, None);
    let mut wire = serde_json::to_value(node).unwrap();
    assert!(wire.get("evaluation_result").is_none());
    wire.as_object_mut()
        .unwrap()
        .insert("evaluation_result".into(), json!({"cached":true}));
    assert!(serde_json::from_value::<Node>(wire).is_err());
}

#[test]
fn fractional_order_keys_insert_without_renumbering() {
    use super::order_between;
    let left = "a";
    let right = "a0x";
    let middle = order_between(Some(left), Some(right)).unwrap();
    assert!(left < middle.as_str() && middle.as_str() < right);
    let earlier = order_between(None, Some(left)).unwrap();
    assert!(earlier.as_str() < left);
    let later = order_between(Some(right), None).unwrap();
    assert!(right < later.as_str());
    let mut upper = "a1".to_string();
    for _ in 0..20 {
        let next = order_between(Some("a"), Some(&upper)).unwrap();
        assert!("a" < next.as_str() && next < upper);
        upper = next;
    }
}

#[test]
fn loaded_known_nodes_are_schema_checked_while_unknown_nodes_are_preserved() {
    let ctx = context("authored");
    let invalid = node("invalid", json!({"unexpected":true}), None, None);
    let doc = GraphData::from_nodes("d", 4, [invalid]).unwrap();
    assert!(doc.validate_loaded(&ctx).is_err());
    let mut unknown = node("opaque", json!({"unexpected":true}), None, None);
    unknown.type_name = "unloaded".into();
    let doc = GraphData::from_nodes("d", 4, [unknown]).unwrap();
    doc.validate_loaded(&ctx).unwrap();
}

#[test]
fn hierarchy_cascade_is_explicit_and_recurses() {
    let ctx = context_with_cascade("authored", true);
    let mut doc = GraphData::new("d");
    let mut c = doc.candidate();
    c.create(node("root", json!({}), None, None)).unwrap();
    c.create(node("child", json!({}), Some("root"), Some("a")))
        .unwrap();
    c.create(node("grandchild", json!({}), Some("child"), Some("a")))
        .unwrap();
    c.validate(&ctx).unwrap();
    doc.install(c).unwrap();
    let mut c = doc.candidate();
    c.delete(&["root".into()], &ctx).unwrap();
    assert!(c.get("child").is_none() && c.get("grandchild").is_none());
    c.validate(&ctx).unwrap();
}

#[test]
fn reference_target_and_list_cardinality_are_structural() {
    let ctx = context("authored");
    let mut c = GraphData::new("d").candidate();
    c.create(node("a", json!({}), None, None)).unwrap();
    let mut required = node("other", json!({"required_ref":"a"}), None, None);
    required.type_name = "required".into();
    c.create(required).unwrap();
    c.create(node("holder", json!({"ref":"other"}), None, None))
        .unwrap();
    check_rule(c.validate(&ctx).unwrap_err(), "reference_target");
    c.set_field("holder", NodeLayer::Payload, "ref", json!("a"), &ctx)
        .unwrap();
    c.set_field("holder", NodeLayer::Payload, "refs", json!("a"), &ctx)
        .unwrap();
    assert!(c.validate(&ctx).is_err());
}

#[test]
fn clearing_multiple_list_references_removes_each_matching_slot() {
    let ctx = context("authored");
    let mut doc = GraphData::new("d");
    let mut c = doc.candidate();
    c.create(node("a", json!({}), None, None)).unwrap();
    c.create(node("b", json!({}), None, None)).unwrap();
    c.create(node(
        "holder",
        json!({"refs":["a","a","b","a"]}),
        None,
        None,
    ))
    .unwrap();
    c.validate(&ctx).unwrap();
    doc.install(c).unwrap();
    let mut c = doc.candidate();
    c.delete(&["a".into()], &ctx).unwrap();
    c.validate(&ctx).unwrap();
    assert_eq!(c.get("holder").unwrap().payload["refs"], json!(["b"]));
}

#[test]
fn create_then_delete_is_net_empty_but_provisioner_remembers_id() {
    let ctx = context("authored");
    let mut doc = GraphData::new("d");
    let mut c = doc.candidate();
    c.create(node("n-1", json!({}), None, None)).unwrap();
    c.delete(&["n-1".into()], &ctx).unwrap();
    assert!(c.changes().created.is_empty() && c.changes().deleted.is_empty());
    doc.install(c).unwrap();
    assert_ne!(doc.provision(1, Some("n")), vec!["n-1"]);
}

#[test]
fn replace_is_a_new_incarnation_and_rechecks_holders() {
    let ctx = context("authored");
    let base = GraphData::from_nodes(
        "d",
        1,
        vec![
            node("t", json!({}), None, None),
            node("holder", json!({"ref": "t", "clear": "t"}), None, None),
        ],
    )
    .unwrap();
    // Same type: the holder's references keep naming the new incarnation.
    let mut c = base.candidate();
    c.replace(node("t", json!({"name": "again"}), None, None), &ctx)
        .unwrap();
    c.validate_incremental(&ctx).unwrap();
    assert_eq!(c.get("holder").unwrap().payload["clear"], json!("t"));
    assert!(c.changes().created.contains("t") && c.changes().deleted.contains("t"));
    assert_eq!(c.get("t").unwrap().created_revision, 2);
    // Another type: the untouched holder's `ref` may only name an `item`.
    let mut c = base.candidate();
    let mut other = node("t", json!({"required_ref": "holder"}), None, None);
    other.type_name = "required".into();
    c.replace(other, &ctx).unwrap();
    check_rule(
        c.validate_incremental(&ctx).unwrap_err(),
        "reference_target",
    );
    check_rule(c.validate(&ctx).unwrap_err(), "reference_target");
}
