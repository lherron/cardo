//! Spec §3.1–3.3: the Registry, the Context and schema content model v1.
//! Each field kind and option is exercised accepted and refused, through the
//! JSON wire an extension uses.

use cardo_core::schema::{
    Cardinality, DeclaredStep, OnDelete, PathSegment, ReferenceKind, ReferenceSchema, StringSchema,
    Targets,
};
use cardo_core::{
    Context, NodeTypeDeclaration, ProviderDeclarations, Refusal, Registry, Schema, Violation,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn schema(wire: Value) -> Schema {
    let schema: Schema = serde_json::from_value(wire.clone())
        .unwrap_or_else(|error| panic!("{wire} should parse: {error}"));
    assert!(
        schema.check_declaration("s").is_empty(),
        "{wire} should be a valid declaration: {:?}",
        schema.check_declaration("s")
    );
    schema
}

fn wire_refused(wire: Value) {
    assert!(
        serde_json::from_value::<Schema>(wire.clone()).is_err(),
        "{wire} should be refused on the wire"
    );
}

fn declaration_refused(wire: Value, rule: &str) {
    let schema: Schema = serde_json::from_value(wire.clone()).unwrap();
    let violations = schema.check_declaration("s");
    assert!(
        violations.iter().any(|v| v.rule == rule),
        "{wire} should be refused by {rule}: {violations:?}"
    );
}

fn ok(schema: &Schema, value: Value) {
    assert_eq!(schema.check(&value, "n1"), Ok(()), "{value} should pass");
}

/// Asserts `value` is refused with exactly one violation, at `path` by `rule`.
fn refused(schema: &Schema, value: Value, path: &str, rule: &str) {
    let violations = schema.check(&value, "n1").expect_err("should be refused");
    assert_eq!(
        violations
            .iter()
            .map(|v| (v.path.as_str(), v.rule.as_str()))
            .collect::<Vec<_>>(),
        vec![(path, rule)],
        "{value}: {violations:?}"
    );
}

#[test]
fn number_bounds_exclusivity_default_and_unit() {
    let s = schema(json!({"kind": "number", "minimum": 0, "maximum": 10, "unit": "px"}));
    ok(&s, json!(0));
    ok(&s, json!(10));
    ok(&s, json!(2.5));
    refused(&s, json!(-0.5), "n1", "minimum");
    refused(&s, json!(10.5), "n1", "maximum");
    refused(&s, json!("3"), "n1", "kind");

    let s = schema(
        json!({"kind": "number", "minimum": 0, "exclusive_minimum": true,
                          "maximum": 1, "exclusive_maximum": true}),
    );
    ok(&s, json!(0.5));
    refused(&s, json!(0), "n1", "minimum");
    refused(&s, json!(1), "n1", "maximum");

    schema(json!({"kind": "number", "minimum": 0, "default": 0}));
    declaration_refused(
        json!({"kind": "number", "minimum": 1, "default": 0}),
        "default",
    );
    declaration_refused(
        json!({"kind": "number", "minimum": 2, "maximum": 1}),
        "bounds",
    );
    declaration_refused(
        json!({"kind": "number", "exclusive_minimum": true}),
        "bounds",
    );
    declaration_refused(json!({"kind": "number", "unit": " "}), "unit");
    wire_refused(json!({"kind": "number", "min": 0}));
}

#[test]
fn integer_refuses_fractions() {
    let s = schema(json!({"kind": "integer", "minimum": 1, "default": 3}));
    ok(&s, json!(3));
    refused(&s, json!(3.5), "n1", "kind");
    refused(&s, json!(0), "n1", "minimum");
    declaration_refused(json!({"kind": "integer", "default": 1.5}), "default");
}

#[test]
fn boolean_and_null() {
    let s = schema(json!({"kind": "boolean", "default": true}));
    ok(&s, json!(false));
    refused(&s, json!("true"), "n1", "kind");
    let violations = s.check(&Value::Null, "n1").unwrap_err();
    assert!(violations[0].message.contains("omit the field"));
    wire_refused(json!({"kind": "boolean", "default": "yes"}));
}

#[test]
fn string_nonblank_pattern_and_max_length() {
    let s = schema(
        json!({"kind": "string", "nonblank": true, "pattern": "^[a-z]+$",
                          "max_length": 3}),
    );
    ok(&s, json!("abc"));
    refused(
        &schema(json!({"kind": "string", "nonblank": true})),
        json!("  "),
        "n1",
        "nonblank",
    );
    refused(&s, json!("ab1"), "n1", "pattern");
    refused(&s, json!("abcd"), "n1", "max_length");
    // Length is counted in characters, not bytes.
    ok(
        &schema(json!({"kind": "string", "max_length": 2})),
        json!("éé"),
    );
    refused(&s, json!(1), "n1", "kind");
    wire_refused(json!({"kind": "string", "pattern": "("}));
    declaration_refused(
        json!({"kind": "string", "nonblank": true, "max_length": 0}),
        "max_length",
    );
}

#[test]
fn enum_is_a_closed_value_list() {
    let s = schema(json!({"kind": "enum", "values": ["a", "b"]}));
    ok(&s, json!("a"));
    refused(&s, json!("c"), "n1", "enum");
    refused(&s, json!(1), "n1", "kind");
    declaration_refused(json!({"kind": "enum", "values": []}), "enum");
    declaration_refused(json!({"kind": "enum", "values": ["a", "a"]}), "enum");
    wire_refused(json!({"kind": "enum"}));
}

#[test]
fn object_is_closed_and_names_nested_fields() {
    let s = schema(json!({"kind": "object", "required": ["a"], "fields": {
        "a": {"kind": "object", "fields": {"b": {"kind": "integer"}}},
        "c": {"kind": "boolean"},
    }}));
    ok(&s, json!({"a": {"b": 1}}));
    refused(&s, json!({"a": {"b": "x"}}), "n1.a.b", "kind");
    refused(&s, json!({"a": {}, "z": 1}), "n1.z", "unknown_field");
    refused(&s, json!({"c": true}), "n1.a", "required");
    refused(&s, json!({"a": {}, "c": null}), "n1.c", "kind");
    refused(&s, json!([]), "n1", "kind");
    declaration_refused(
        json!({"kind": "object", "required": ["x"], "fields": {}}),
        "required",
    );
    wire_refused(json!({"kind": "object", "fields": {}, "additional": true}));
}

#[test]
fn nullable_fields_store_an_explicit_null() {
    // D2.b: a domain may distinguish an explicit none from unset.
    let s = schema(json!({"kind": "object", "nullable": ["stroke"], "fields": {
        "stroke": {"kind": "string"}, "fill": {"kind": "string"}}}));
    ok(&s, json!({"stroke": null}));
    ok(&s, json!({}));
    ok(&s, json!({"stroke": "#000000"}));
    refused(&s, json!({"stroke": 3}), "n1.stroke", "kind");
    refused(&s, json!({"fill": null}), "n1.fill", "kind");
    declaration_refused(
        json!({"kind": "object", "nullable": ["x"], "fields": {}}),
        "nullable",
    );
    declaration_refused(
        json!({"kind": "object", "nullable": ["x", "x"], "fields": {"x": {"kind": "number"}}}),
        "nullable",
    );
}

#[test]
fn array_items_and_max_length() {
    let s = schema(json!({"kind": "array", "max_length": 2, "items": {"kind": "integer"}}));
    ok(&s, json!([1, 2]));
    refused(&s, json!([1, "x"]), "n1[1]", "kind");
    refused(&s, json!([1, 2, 3]), "n1", "max_length");
    refused(&s, json!({}), "n1", "kind");
    wire_refused(json!({"kind": "array"}));
}

#[test]
fn reference_targets_on_delete_and_cardinality() {
    let one = schema(json!({"kind": "reference",
        "targets": {"types": ["box"], "capabilities": ["placed"]}, "on_delete": "cascade"}));
    let Schema::Reference(spec) = &one else {
        panic!()
    };
    assert_eq!(spec.on_delete, OnDelete::Cascade);
    assert_eq!(spec.cardinality, Cardinality::One);
    assert_eq!(spec.targets.capabilities, vec!["placed"]);
    ok(&one, json!("box-1"));
    refused(&one, json!(""), "n1", "reference");
    refused(&one, json!(["box-1"]), "n1", "reference");

    let list = schema(json!({"kind": "reference", "cardinality": "list", "on_delete": "clear"}));
    ok(&list, json!(["a", "b"]));
    refused(&list, json!("a"), "n1", "cardinality");
    refused(&list, json!(["a", 2]), "n1[1]", "reference");

    wire_refused(json!({"kind": "reference", "on_delete": "orphan"}));
    wire_refused(json!({"kind": "reference", "cardinality": "many"}));
    wire_refused(json!({"kind": "reference", "targets": {"kinds": []}}));
    declaration_refused(
        json!({"kind": "object", "required": ["r"], "fields": {
            "r": {"kind": "reference", "on_delete": "clear"}}}),
        "on_delete",
    );
}

#[test]
fn reference_or_literal_is_tagged() {
    let s = schema(json!({"kind": "reference_or_literal",
        "reference": {"targets": {"types": ["box"]}},
        "literal": {"kind": "object", "required": ["x"], "fields": {"x": {"kind": "number"}}}}));
    ok(&s, json!({"ref": "box-1"}));
    ok(&s, json!({"literal": {"x": 1}}));
    refused(&s, json!({"literal": {"x": "1"}}), "n1.literal.x", "kind");
    refused(&s, json!({"ref": ""}), "n1.ref", "reference");
    refused(&s, json!("box-1"), "n1", "reference_or_literal");
    refused(
        &s,
        json!({"ref": "a", "literal": {"x": 1}}),
        "n1",
        "reference_or_literal",
    );
    declaration_refused(
        json!({"kind": "reference_or_literal", "reference": {"cardinality": "list"},
               "literal": {"kind": "number"}}),
        "cardinality",
    );
    wire_refused(json!({"kind": "reference_or_literal", "reference": {}}));
}

#[test]
fn port_reference_names_node_and_port() {
    let s = schema(json!({"kind": "port_reference", "reference": {}}));
    ok(&s, json!({"node": "a", "port": "out"}));
    refused(&s, json!({"node": "a"}), "n1", "port_reference");
    refused(
        &s,
        json!({"node": "a", "port": "out", "x": 1}),
        "n1",
        "port_reference",
    );
    let list = schema(json!({"kind": "port_reference", "reference": {"cardinality": "list"}}));
    ok(&list, json!([{"node": "a", "port": "out"}]));
    refused(
        &list,
        json!([{"node": "a", "port": ""}]),
        "n1[0]",
        "port_reference",
    );
}

#[test]
fn json_is_opaque_but_not_null() {
    let s = schema(json!({"kind": "json"}));
    ok(&s, json!({"anything": [1, "x"]}));
    ok(&s, json!(0));
    refused(&s, Value::Null, "n1", "kind");
    wire_refused(json!({"kind": "json", "items": {"kind": "number"}}));
    wire_refused(json!({"kind": "any"}));
}

#[test]
fn rust_form_and_json_form_are_one_representation() {
    let rust = Schema::object([
        (
            "name",
            Schema::String(StringSchema {
                nonblank: true,
                pattern: Some(cardo_core::schema::Pattern::new("^x").unwrap()),
                max_length: Some(8),
                description: String::new(),
            }),
        ),
        (
            "owner",
            Schema::Reference(ReferenceSchema {
                targets: Targets {
                    types: vec!["box".into()],
                    capabilities: Vec::new(),
                },
                on_delete: OnDelete::Refuse,
                cardinality: Cardinality::One,
                description: String::new(),
            }),
        ),
    ]);
    let wire = serde_json::to_value(&rust).unwrap();
    assert_eq!(
        wire,
        json!({"kind": "object", "fields": {
            "name": {"kind": "string", "nonblank": true, "pattern": "^x", "max_length": 8},
            "owner": {"kind": "reference", "targets": {"types": ["box"]},
                      "on_delete": "refuse", "cardinality": "one"}}})
    );
    assert_eq!(serde_json::from_value::<Schema>(wire).unwrap(), rust);
}

#[test]
fn default_is_declarative_only() {
    let s = schema(json!({"kind": "object", "required": ["n"], "fields": {
        "n": {"kind": "number", "default": 1},
        "b": {"kind": "boolean", "default": true}}}));
    // A required field with a default is still missing when not authored.
    refused(&s, json!({}), "n1.n", "required");
    // An optional field with a default stays absent: nothing is filled in.
    let authored = json!({"n": 2});
    let before = authored.clone();
    ok(&s, authored.clone());
    assert_eq!(authored, before);
    let mut registry = Registry::new();
    let mut provider = ProviderDeclarations::new("p", "1");
    provider.node_types.push(node_type("t", s));
    let snapshot = registry.enable(provider).unwrap();
    assert!(snapshot.check_node("n1", "t", 1, &authored, None).is_ok());
    assert_eq!(authored, json!({"n": 2}));
}

#[test]
fn references_are_found_by_declaration_and_by_value() {
    let s = schema(json!({"kind": "object", "fields": {
        "one": {"kind": "reference"},
        "many": {"kind": "array", "items": {"kind": "object", "fields": {
            "to": {"kind": "port_reference", "reference": {"on_delete": "cascade"}}}}},
        "end": {"kind": "reference_or_literal", "reference": {},
                "literal": {"kind": "object", "fields": {"via": {"kind": "reference"}}}},
        "opaque": {"kind": "json"}}}));
    let declared: Vec<_> = s
        .declared_references()
        .into_iter()
        .map(|r| (r.path, r.kind))
        .collect();
    assert_eq!(
        declared,
        vec![
            (
                vec![DeclaredStep::Field("end".into())],
                ReferenceKind::ReferenceOrLiteral
            ),
            (
                vec![
                    DeclaredStep::Field("many".into()),
                    DeclaredStep::Items,
                    DeclaredStep::Field("to".into())
                ],
                ReferenceKind::PortReference
            ),
            (
                vec![DeclaredStep::Field("one".into())],
                ReferenceKind::Reference
            ),
        ]
    );
    let value = json!({
        "one": "a",
        "many": [{"to": {"node": "b", "port": "out"}}],
        "end": {"literal": {"via": "c"}},
        "opaque": {"one": "not-a-reference"}});
    ok(&s, value.clone());
    let held: Vec<_> = s
        .held_references(&value)
        .into_iter()
        .map(|r| {
            (
                cardo_core::schema::render_path("n1", &r.path),
                r.target,
                r.port,
            )
        })
        .collect();
    assert_eq!(
        held,
        vec![
            ("n1.end.literal.via".into(), "c".into(), None),
            ("n1.many[0].to".into(), "b".into(), Some("out".into())),
            ("n1.one".into(), "a".into(), None),
        ]
    );
    assert_eq!(
        s.held_references(&value)[1].path,
        vec![
            PathSegment::Key("many".into()),
            PathSegment::Index(0),
            PathSegment::Key("to".into())
        ]
    );
}

fn node_type(name: &str, payload: Schema) -> NodeTypeDeclaration {
    NodeTypeDeclaration {
        metadata: None,
        description: String::new(),
        hints: Default::default(),
        edits: Default::default(),
        attachable: None,
        name: name.into(),
        schema_version: 1,
        family: None,
        payload,
        capabilities: Vec::new(),
        ports: BTreeMap::new(),
        parents: BTreeMap::new(),
        root: true,
        validate: false,
        natural_key: Vec::new(),
        observation: false,
        live_until: None,
    }
}

fn domain() -> ProviderDeclarations {
    ProviderDeclarations::from_json(&json!({
        "provider": "domain",
        "version": "1.0",
        "node_families": [{"name": "placed", "domain_attributes": {"kind": "object",
            "fields": {"plane": {"kind": "enum", "values": ["ground", "page"]}}}}],
        "hierarchies": [
            {"name": "group"},
            {"name": "owner", "ordered": true, "sort_key": {"domain": "plane_order"}}],
        "edit_kinds": [{"name": "move", "schema": {"kind": "object", "fields": {}}}],
        "errors": [{"code": "domain.bad", "description": "bad"}],
        "families": {"router": [{"name": "orthogonal", "schema": {"kind": "json"}}]},
    }))
    .unwrap()
}

fn extension() -> Value {
    json!({
        "provider": "ext",
        "version": "0.1",
        "node_types": [{
            "name": "ext.rect",
            "schema_version": 2,
            "family": "placed",
            "payload": {"kind": "object", "required": ["width"], "fields": {
                "width": {"kind": "number", "minimum": 0}}},
            "capabilities": ["placed"],
            "ports": {"area": {"kind": "number"}},
            "parents": {"owner": {"capabilities": ["container"]}},
            "root": false}],
        "operations": [{"name": "ext.fit", "input": {"kind": "json"}, "output": {"kind": "json"}}],
    })
}

fn refusal_rules(refusal: Refusal) -> (String, Vec<Violation>) {
    match refusal {
        Refusal::ActivationRefused {
            provider,
            violations,
        } => (provider, violations),
        other => panic!("expected an activation refusal, got {other:?}"),
    }
}

#[test]
fn node_type_declaration_and_check_node() {
    let mut registry = Registry::new();
    registry.enable(domain()).unwrap();
    let snapshot = registry
        .enable(ProviderDeclarations::from_json(&extension()).unwrap())
        .unwrap();
    let rect = snapshot.node_type("ext.rect", 2).expect("interpreted");
    assert_eq!(rect.provider, "ext");
    assert!(snapshot.node_type("ext.rect", 1).is_none());
    assert_eq!(
        snapshot.hierarchies()["owner"].declaration.sort_key,
        Some(cardo_core::SortKey::Domain("plane_order".into()))
    );
    assert!(!snapshot.hierarchies()["group"].declaration.ordered);
    assert_eq!(
        snapshot.families()["router"]["orthogonal"].provider,
        "domain"
    );
    assert!(
        snapshot
            .check_node(
                "r1",
                "ext.rect",
                2,
                &json!({"width": 1}),
                Some(&json!({"plane": "page"}))
            )
            .is_ok()
    );
    let Err(Refusal::SchemaRefused { violations }) = snapshot.check_node(
        "r1",
        "ext.rect",
        2,
        &json!({"width": -1}),
        Some(&json!({"plane": "sky"})),
    ) else {
        panic!("expected schema refusal")
    };
    let paths: Vec<_> = violations.iter().map(|v| v.path.as_str()).collect();
    assert_eq!(paths, vec!["r1.width", "r1.plane"]);
    assert!(matches!(
        snapshot.check_node("r1", "ext.rect", 1, &json!({"width": 1}), None),
        Err(Refusal::UnknownDeclaration {
            family: "node_type",
            ..
        })
    ));
    let fields = snapshot.reference_fields("ext.rect").unwrap();
    assert!(fields.is_empty());
}

#[test]
fn provider_declaration_refusals() {
    let cases = [
        (json!({"schema_version": 0}), "schema_version"),
        (json!({"payload": {"kind": "number"}}), "kind"),
        (json!({"name": " "}), "blank_name"),
    ];
    for (patch, rule) in cases {
        let mut wire = extension();
        for (key, value) in patch.as_object().unwrap() {
            wire["node_types"][0][key] = value.clone();
        }
        wire["node_types"][0]["parents"] = json!({});
        wire["node_types"][0]["family"] = Value::Null;
        wire["node_types"][0]
            .as_object_mut()
            .unwrap()
            .remove("family");
        let mut registry = Registry::new();
        let (_, violations) = refusal_rules(
            registry
                .enable(ProviderDeclarations::from_json(&wire).unwrap())
                .unwrap_err(),
        );
        assert!(
            violations.iter().any(|v| v.rule == rule),
            "{rule}: {violations:?}"
        );
        assert_eq!(registry.generation(), 0);
    }

    let mut registry = Registry::new();
    for (hierarchy, rule) in [
        (json!({"name": "h", "ordered": true}), "sort_key"),
        (json!({"name": "h", "sort_key": "authored"}), "sort_key"),
    ] {
        let mut provider = ProviderDeclarations::new("p", "1");
        provider.hierarchies = vec![serde_json::from_value(hierarchy).unwrap()];
        let (_, violations) = refusal_rules(registry.enable(provider).unwrap_err());
        assert_eq!(violations[0].rule, rule);
    }

    let mut provider = ProviderDeclarations::new("p", "1");
    provider.families.insert("node_type".into(), Vec::new());
    let (_, violations) = refusal_rules(registry.enable(provider).unwrap_err());
    assert_eq!(violations[0].rule, "family_name");

    // Unknown keys are refused anywhere in the wire.
    let mut wire = extension();
    wire["node_types"][0]["subtypes"] = json!(["width"]);
    assert!(matches!(
        ProviderDeclarations::from_json(&wire),
        Err(Refusal::ActivationRefused { ref provider, .. }) if provider == "ext"
    ));
    let mut wire = extension();
    wire["inherits"] = json!("base");
    assert!(ProviderDeclarations::from_json(&wire).is_err());
}

#[test]
fn collision_refuses_the_whole_activation() {
    let mut registry = Registry::new();
    let before = registry.enable(domain()).unwrap();
    let mut wire = extension();
    // One colliding name among otherwise new declarations.
    wire["families"] = json!({"router": [{"name": "orthogonal", "schema": {"kind": "json"}}]});
    let (provider, violations) = refusal_rules(
        registry
            .enable(ProviderDeclarations::from_json(&wire).unwrap())
            .unwrap_err(),
    );
    assert_eq!(provider, "ext");
    assert_eq!(violations.len(), 1);
    assert_eq!(violations[0].rule, "collision");
    assert_eq!(violations[0].path, "router:orthogonal");
    assert!(violations[0].message.contains("\"ext\""));
    assert!(violations[0].message.contains("\"domain\""));
    // Nothing from the refused provider was registered.
    let after = registry.snapshot();
    assert!(std::sync::Arc::ptr_eq(&before, &after));
    assert_eq!(after.generation(), 1);
    assert!(after.operations().is_empty());
    assert!(after.node_types().is_empty());
    assert!(!after.providers().contains_key("ext"));

    // A duplicate inside one provider collides too.
    let mut twice = ProviderDeclarations::new("twice", "1");
    twice.node_types = vec![
        node_type("t", Schema::object([])),
        node_type("t", Schema::object([])),
    ];
    let (_, violations) = refusal_rules(registry.enable(twice).unwrap_err());
    assert_eq!(violations[0].rule, "collision");
}

#[test]
fn enable_reload_and_disable_make_new_snapshots() {
    let mut registry = Registry::new();
    assert_eq!(registry.generation(), 0);
    let g1 = registry.enable(domain()).unwrap();
    let g2 = registry
        .enable(ProviderDeclarations::from_json(&extension()).unwrap())
        .unwrap();
    assert_eq!((g1.generation(), g2.generation()), (1, 2));
    let context: Context = registry.context();
    assert_eq!(context.generation(), 2);

    assert!(registry.enable(domain()).is_err(), "already enabled");
    let mut wire = extension();
    wire["node_types"][0]["schema_version"] = json!(3);
    let g3 = registry
        .reload(ProviderDeclarations::from_json(&wire).unwrap())
        .unwrap();
    assert_eq!(g3.generation(), 3);
    assert!(g3.node_type("ext.rect", 3).is_some());
    // Snapshots are never edited in place: earlier ones still say what they said.
    assert!(g2.node_type("ext.rect", 2).is_some());
    assert_eq!(context.generation(), 2);
    assert!(context.registry().node_type("ext.rect", 2).is_some());

    // Disabling the domain would orphan ext's family and hierarchy.
    let (provider, violations) = refusal_rules(registry.disable("domain").unwrap_err());
    assert_eq!(provider, "domain");
    let rules: Vec<_> = violations.iter().map(|v| v.rule.as_str()).collect();
    assert_eq!(rules, vec!["unknown_node_family", "unknown_hierarchy"]);
    assert_eq!(registry.generation(), 3);

    let g4 = registry.disable("ext").unwrap();
    assert_eq!(g4.generation(), 4);
    assert!(g4.operations().is_empty());
    let g5 = registry.disable("domain").unwrap();
    assert_eq!(g5.generation(), 5);
    assert!(g5.providers().is_empty());
    assert!(registry.disable("domain").is_err());
    assert!(
        registry.reload(domain()).is_err(),
        "reload needs an active provider"
    );

    // Enabling ext before its domain refuses; the order is the caller's.
    let (_, violations) = refusal_rules(
        registry
            .enable(ProviderDeclarations::from_json(&extension()).unwrap())
            .unwrap_err(),
    );
    assert_eq!(violations[0].rule, "unknown_node_family");
    assert_eq!(registry.generation(), 5);
}

#[test]
fn declarations_round_trip_through_json() {
    let declarations = ProviderDeclarations::from_json(&extension()).unwrap();
    let wire = declarations.to_json();
    assert_eq!(
        ProviderDeclarations::from_json(&wire).unwrap(),
        declarations
    );
}
