//! Registry declarations for the UI provider.

use std::collections::BTreeMap;

use cardo_core::schema::{
    ArraySchema, BooleanSchema, EnumSchema, JsonSchema, NumberSchema, ObjectSchema, StringSchema,
    Targets,
};
use cardo_core::{
    EditKindDeclaration, ErrorDeclaration, GuideDeclaration, HierarchyDeclaration,
    HierarchyOnDelete, NodeEdits, NodeTypeDeclaration, NodeTypeHints, OperationDeclaration,
    OperationEffect, OperationExample, OperationFences, OperationKind, ProviderDeclarations,
    Schema, SortKey,
};
use serde_json::json;

use crate::{GENERIC, NODE_TYPES, PLACEMENTS, PROVIDER, TREE};

fn object(fields: Vec<(&str, Schema)>, required: &[&str]) -> Schema {
    nullable_object(fields, required, &[])
}
fn nullable_object(fields: Vec<(&str, Schema)>, required: &[&str], nullable: &[&str]) -> Schema {
    Schema::Object(ObjectSchema {
        fields: fields
            .into_iter()
            .map(|(name, schema)| (name.to_string(), schema))
            .collect(),
        required: required.iter().map(|name| name.to_string()).collect(),
        nullable: nullable.iter().map(|name| name.to_string()).collect(),
        description: String::new(),
    })
}
fn string() -> Schema {
    Schema::String(StringSchema::default())
}
fn nonblank() -> Schema {
    Schema::String(StringSchema {
        nonblank: true,
        ..StringSchema::default()
    })
}
fn boolean() -> Schema {
    Schema::Boolean(BooleanSchema::default())
}
fn one_of(values: &[&str]) -> Schema {
    Schema::Enum(EnumSchema {
        values: values.iter().map(|value| value.to_string()).collect(),
        description: String::new(),
    })
}
fn json_value() -> Schema {
    Schema::Json(JsonSchema::default())
}
fn array(items: Schema) -> Schema {
    Schema::Array(ArraySchema {
        items: Box::new(items),
        max_length: None,
        description: String::new(),
    })
}

/// One node type's declaration: its payload, the parents it admits in
/// `tree` (none means a root), its description and its title/summary hints.
/// Every type is `edits: domain_only` but `leaf` and `mount` (`docs/cardo-wire-v3.md` §14):
/// the others are written only through this provider's own edits.
fn node_type(
    name: &str,
    description: &str,
    payload: Schema,
    parents: &[&str],
    title: &str,
    summary: &[&str],
) -> NodeTypeDeclaration {
    NodeTypeDeclaration {
        metadata: None,
        name: name.into(),
        schema_version: 1,
        family: None,
        payload,
        capabilities: Vec::new(),
        ports: BTreeMap::new(),
        parents: if parents.is_empty() {
            BTreeMap::new()
        } else {
            BTreeMap::from([(
                TREE.to_string(),
                Targets {
                    types: parents.iter().map(|parent| parent.to_string()).collect(),
                    capabilities: Vec::new(),
                },
            )])
        },
        root: parents.is_empty(),
        validate: false,
        natural_key: Vec::new(),
        observation: false,
        live_until: None,
        description: description.into(),
        hints: NodeTypeHints {
            title_field: (!title.is_empty()).then(|| title.into()),
            summary_fields: summary.iter().map(|field| field.to_string()).collect(),
            ..NodeTypeHints::default()
        },
        edits: if GENERIC.contains(&name) {
            NodeEdits::Generic
        } else {
            NodeEdits::DomainOnly
        },
        attachable: None,
    }
}

fn node_types() -> Vec<NodeTypeDeclaration> {
    let ratio = Schema::Number(NumberSchema {
        minimum: Some(0.0),
        maximum: Some(1.0),
        exclusive_minimum: true,
        exclusive_maximum: true,
        ..NumberSchema::default()
    })
    .described("The first child's share of the split, strictly between 0 and 1.");
    let binding = object(
        vec![
            (
                "pane",
                string().described("The plugin pane an island leaf shows."),
            ),
            (
                "instance",
                string().described("Identity for one instance of an island pane."),
            ),
            (
                "mount",
                string().described("The mount a resource leaf reads from."),
            ),
            (
                "owner",
                string().described("The owner on the bound mount; absent uses the mount's existing default routing."),
            ),
            (
                "document_id",
                string().described("The graph on that mount, when it serves several."),
            ),
            (
                "id",
                string().described("The bound node's id; a shell leaf's key."),
            ),
            // The bound node's type and natural key let a viewer find it again
            // after the mounted kernel restarts, when a rebuilt graph may give
            // it another id (`docs/cardo-projections-v1.md` §5).
            ("type", string().described("The bound node's type.")),
            (
                "key",
                json_value().described("The bound node's natural key, to find it again by."),
            ),
            // A shell leaf's working directory: where a restore reopens it
            // (its last reported pwd). Its key is `id`.
            (
                "cwd",
                string().described("A shell leaf's working directory, where a restore reopens it."),
            ),
        ],
        &[],
    )
    .described("What the leaf shows.");
    let generation = Schema::Integer(NumberSchema {
        minimum: Some(0.0),
        ..NumberSchema::default()
    })
    .described("The kernel's registry generation when the host last read it.");
    let mut mount = node_type(
        "mount",
        "A kernel the host serves graphs from.",
        object(
            vec![
                (
                    "name",
                    nonblank().described("The mount's name, its natural key."),
                ),
                ("socket", nonblank().described("The kernel's socket path.")),
                (
                    "documents",
                    array(string().described("A graph name."))
                        .described("The graphs the mount shows."),
                ),
                ("generation", generation),
            ],
            &["name", "socket", "documents", "generation"],
        ),
        &[],
        "name",
        &["socket", "generation"],
    );
    mount.natural_key = vec!["name".into()];
    vec![
        node_type(
            "window",
            "A host window.",
            object(
                vec![("title", string().described("The window's title."))],
                &["title"],
            ),
            &[],
            "title",
            &[],
        ),
        node_type(
            "workspace",
            "A named set of slots in a window.",
            object(
                vec![
                    ("name", nonblank().described("The workspace's name.")),
                    ("color", string().described("An accent color, as the host names one.")),
                    ("archived", boolean().described("Whether the workspace is put away.")),
                ],
                &["name", "archived"],
            ),
            &["window"],
            "name",
            &["color"],
        ),
        node_type(
            "slot",
            "A workspace region: left, main, right or bottom. A workspace has one main slot.",
            object(
                vec![
                    (
                        "placement",
                        one_of(PLACEMENTS).described("Where the slot sits; one slot per placement."),
                    ),
                    ("shown", boolean().described("Whether the slot is open.")),
                ],
                &["placement", "shown"],
            ),
            &["workspace"],
            "placement",
            &[],
        ),
        node_type(
            "tab",
            "A tab in a slot. Layout names a plugin layout, absent means a split tree; a project tab names its project.",
            object(
                vec![
                    ("title", string().described("The tab's title.")),
                    ("layout", string().described("A plugin layout; absent for a split tree.")),
                    ("color", string().described("An accent color, as the host names one.")),
                    ("hidden", boolean().described("Whether the tab is hidden from the strip.")),
                    (
                        "kind",
                        one_of(&["plain", "project"]).described("A plain tab, or a project's."),
                    ),
                    ("project", string().described("The project a project tab belongs to.")),
                ],
                &["hidden"],
            ),
            &["slot"],
            "title",
            &[],
        ),
        node_type(
            "container",
            "A two-way split with its ratio. It has exactly two children.",
            object(
                vec![
                    (
                        "direction",
                        one_of(&["horizontal", "vertical"]).described("How the two children sit."),
                    ),
                    ("ratio", ratio),
                ],
                &["direction", "ratio"],
            ),
            &["tab", "container"],
            "",
            &[],
        ),
        node_type(
            "leaf",
            "A pane: empty, a plugin island, a resource from a mount, or a host shell.",
            object(
                vec![
                    (
                        "kind",
                        one_of(&["empty", "island", "resource", "shell"])
                            .described("What the pane holds; island needs binding.pane, resource binding.mount and binding.id."),
                    ),
                    ("binding", binding),
                    ("state", json_value().described("The owning plugin's own state for the pane.")),
                ],
                &["kind", "binding", "state"],
            ),
            &["tab", "container"],
            "binding.pane",
            &[],
        ),
        mount,
    ]
}

pub(super) fn edit_kinds() -> Vec<EditKindDeclaration> {
    let kind = |name: &str, description: &str, schema: Schema| EditKindDeclaration {
        name: name.into(),
        schema,
        description: description.into(),
    };
    let parent = || nonblank().described("The parent in tree; null or absent makes a root.");
    let order = || {
        nonblank().described(
            "The fractional order key among the parent's children; required with a parent.",
        )
    };
    vec![
        kind(
            "ui.create",
            "Create a node; parent and order place it in tree, absent parent makes a root.",
            nullable_object(
                vec![
                    (
                        "id",
                        nonblank().described("The new node's id, chosen by the client."),
                    ),
                    ("type", one_of(NODE_TYPES).described("The node's type.")),
                    (
                        "payload",
                        json_value().described("The node's payload, as its type declares."),
                    ),
                    ("parent", parent()),
                    ("order", order()),
                ],
                &["id", "type", "payload"],
                &["parent"],
            ),
        ),
        kind(
            "ui.patch",
            "Set and unset dotted payload paths of a node.",
            object(
                vec![
                    ("id", nonblank().described("The node to change.")),
                    (
                        "set",
                        json_value().described("Dotted payload paths to their new values."),
                    ),
                    (
                        "unset",
                        array(nonblank().described("A dotted payload path."))
                            .described("Paths to remove."),
                    ),
                ],
                &["id", "set"],
            ),
        ),
        kind(
            "ui.move",
            "Re-link a node in tree under a new parent and order.",
            nullable_object(
                vec![
                    ("id", nonblank().described("The node to move.")),
                    ("parent", parent()),
                    ("order", order()),
                ],
                &["id"],
                &["parent"],
            ),
        ),
        kind(
            "ui.remove",
            "Delete a node; its tree children cascade.",
            object(
                vec![("id", nonblank().described("The node to delete."))],
                &["id"],
            ),
        ),
    ]
}

fn operations(edits: &[EditKindDeclaration]) -> Vec<OperationDeclaration> {
    let kinds: Vec<_> = edits
        .iter()
        .map(|edit| edit.name.as_str())
        .chain(["upsert", "remove_by_key"])
        .collect();
    // Each kind's own shape is checked when the batch is decoded.
    let wire_edit = nullable_object(
        vec![
            (
                "kind",
                one_of(&kinds).described(
                    "The edit kind; the other fields are that kind's, as edit_kinds declares.",
                ),
            ),
            ("id", nonblank().described("The node the edit names.")),
            (
                "type",
                nonblank().described("The node type, for ui.create, upsert and remove_by_key."),
            ),
            (
                "payload",
                json_value().described("The payload, for ui.create and upsert."),
            ),
            (
                "parent",
                nonblank()
                    .described("The parent in tree, for ui.create and ui.move; null for a root."),
            ),
            (
                "order",
                nonblank().described("The order key among the parent's children."),
            ),
            (
                "set",
                json_value().described("Dotted payload paths to new values, for ui.patch."),
            ),
            (
                "unset",
                array(nonblank().described("A dotted payload path."))
                    .described("Paths to remove, for ui.patch."),
            ),
            (
                "key",
                json_value().described("The natural key, for upsert and remove_by_key of a mount."),
            ),
            (
                "domain",
                json_value().described("Domain attributes, for upsert."),
            ),
        ],
        &["kind"],
        &["parent"],
    )
    .described("One edit.");
    vec![OperationDeclaration {
        errors: Vec::new(),
        replaces: Vec::new(),
        long: false,
        timeout: None,
        idempotency: None,
        reports_catch_up: false,
        holds: false,
        name: "ui.apply_batch".into(),
        kind: OperationKind::Command,
        writes: Vec::new(),
        source: None,
        input: object(
            vec![(
                "edits",
                array(wire_edit).described("The edits, applied in order as one commit."),
            )],
            &["edits"],
        ),
        output: object(vec![], &[]),
        effect: OperationEffect::Write,
        fences: OperationFences::Graph,
        description: "Apply a batch of ui edits to the UI graph in one commit. The pane law judges the result.".into(),
        examples: vec![
            OperationExample {
                args: json!({"edits": [
                    {"kind": "ui.create", "id": "w1", "type": "window", "payload": {"title": "Main"}},
                    {"kind": "ui.create", "id": "ws1", "type": "workspace", "payload": {"name": "home", "archived": false}, "parent": "w1", "order": "a0"},
                    {"kind": "ui.create", "id": "s1", "type": "slot", "payload": {"placement": "main", "shown": true}, "parent": "ws1", "order": "a0"}
                ]}),
                note: "a window with a workspace and its main slot".into(),
            },
            OperationExample {
                args: json!({"edits": [{"kind": "ui.patch", "id": "w1", "set": {"title": "Renamed"}}]}),
                note: "rename a window".into(),
            },
        ],
    }]
}

/// The provider's guide, listed on its card.
const GUIDE: &str = "Layout: windows, workspaces, slots, tabs and panes
The ui graph is one tree: window > workspace > slot > tab > container or leaf.

- Read it with graph.query or graph.inspect; both answer a fence.
- Write with ui.apply_batch and that fence. ui.create takes a parent and an
  order key (compute one between the neighbours' links.tree.order);
  ui.patch sets dotted payload paths; ui.move re-links; ui.remove cascades.
- The pane law refuses a workspace without exactly one main slot, a
  container without two children, an island leaf without binding.pane and a
  resource leaf without binding.mount and binding.id. Each refusal's fix says
  what to send.
";

/// The `ui` provider's declarations: node types, the `tree` hierarchy, edit
/// kinds, the one error of its own, the write operation and a guide.
pub fn contribution() -> ProviderDeclarations {
    let mut declarations = ProviderDeclarations::new(PROVIDER, env!("CARGO_PKG_VERSION"));
    declarations.node_types = node_types();
    declarations.hierarchies = vec![HierarchyDeclaration {
        name: TREE.into(),
        ordered: true,
        sort_key: Some(SortKey::Authored),
        on_delete: HierarchyOnDelete::Cascade,
    }];
    declarations.edit_kinds = edit_kinds();
    // `edit_rejected` (pane_law/<rule> in its message) is the base
    // provider's; ui declares only its own.
    declarations.errors = vec![ErrorDeclaration {
        code: "ui.unknown_node".into(),
        description: "An edit named a node the graph lacks.".into(),
    }];
    declarations.operations = operations(&declarations.edit_kinds);
    declarations.guides = vec![GuideDeclaration {
        name: "layout".into(),
        text: GUIDE.into(),
    }];
    declarations
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn island_instance_is_admitted_but_unknown_binding_fields_are_refused() {
        let leaf = node_types()
            .into_iter()
            .find(|node| node.name == "leaf")
            .unwrap();
        let mut payload = json!({"kind": "island", "state": {}, "binding": {"pane": "probe:show", "instance": "i-12345678"}});
        assert_eq!(leaf.payload.check(&payload, "leaf"), Ok(()));
        payload["binding"]["undeclared"] = json!("refuse");
        let violations = leaf.payload.check(&payload, "leaf").unwrap_err();
        assert!(violations.iter().any(|v| v.rule == "unknown_field"));
    }
}
