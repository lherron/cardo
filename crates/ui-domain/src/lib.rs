//! The `ui` domain (wire v2 §4): the UI document a generic host such as
//! loggia renders. Seven node types under one ordered `tree` hierarchy, the
//! `ui.apply_batch` edit kinds, and the pane law as a whole-document rule.
//!
//! The document holds structure, identity (`leaf.binding`) and plugin-owned
//! leaf state. Frames, widths, scroll, focus and selection are host state
//! keyed by node id and never reach it. Like the nonvisual domain it keeps no
//! document state: revision, session, history and persistence are the
//! Document guard's and the runtime's.

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use cardo_core::doms::Placements;
use cardo_core::doms::{Candidate, Link, Node, path_segments};
use cardo_core::schema::{
    ArraySchema, BooleanSchema, EnumSchema, JsonSchema, NumberSchema, ObjectSchema, StringSchema,
    Targets,
};
use cardo_core::{
    Context, CoreEdit, Document, Domain, EditKindDeclaration, ErrorDeclaration,
    HierarchyDeclaration, HierarchyOnDelete, NodeEdits, NodeTypeDeclaration, NodeTypeHints,
    OperationDeclaration, OperationEffect, OperationFences, OperationKind, ProviderDeclarations,
    Refusal, Schema, SortKey, Violation, decode_batch, decode_core_edit,
};
use cardo_runtime::core_adapter::{OperationBinding, OperationResult};
use im::OrdMap;
use serde::Deserialize;
use serde_json::{Map, Value, json};

/// The provider name of every `ui` declaration.
pub const PROVIDER: &str = "ui";
/// The one hierarchy: who is under whom, in authored order.
pub const TREE: &str = "tree";
/// The document id cardo-ui serves.
pub const DOCUMENT: &str = "ui";
/// The node types, in declaration order.
pub const NODE_TYPES: &[&str] = &[
    "window",
    "workspace",
    "slot",
    "tab",
    "container",
    "leaf",
    "mount",
];
/// Slot placements; the pane law allows one slot of each per workspace.
pub const PLACEMENTS: &[&str] = &["left", "main", "right", "bottom"];

/// Closed edit kinds over the UI document.
#[derive(Clone, Debug, PartialEq)]
pub enum UiEdit {
    Create {
        id: String,
        type_name: String,
        payload: Value,
        parent: Option<String>,
        order: Option<String>,
    },
    /// Dotted payload paths to set and to remove.
    Patch {
        id: String,
        set: Map<String, Value>,
        unset: Vec<String>,
    },
    Move {
        id: String,
        parent: Option<String>,
        order: Option<String>,
    },
    Remove {
        id: String,
    },
    /// The kernel's wire kinds, for `mount` (natural key `name`).
    Upsert {
        type_name: String,
        key: Map<String, Value>,
        payload: Value,
        domain: Value,
        hierarchies: Placements,
    },
    RemoveByKey {
        type_name: String,
        key: Map<String, Value>,
    },
}

/// The `ui` domain: it applies edits to a candidate and holds the pane law.
#[derive(Clone, Copy, Debug, Default)]
pub struct UiDomain;

fn unknown_node(id: &str) -> Refusal {
    Refusal::invalid("ui.unknown_node", format!("no node {id:?}"))
}

fn tree_link(parent: &Option<String>, order: &Option<String>) -> Result<Link, Refusal> {
    if parent.is_none() && order.is_some() {
        return Err(Refusal::invalid(
            "edit_rejected",
            "order is only for a node with a parent",
        ));
    }
    Ok(Link {
        parent: parent.clone(),
        order: order.clone(),
    })
}

impl Domain for UiDomain {
    type Edit = UiEdit;

    fn apply(
        &self,
        candidate: &mut Candidate,
        edits: &[UiEdit],
        context: &Context,
    ) -> Result<(), Refusal> {
        for (index, edit) in edits.iter().enumerate() {
            match edit {
                UiEdit::Create {
                    id,
                    type_name,
                    payload,
                    parent,
                    order,
                } => {
                    let mut node = Node::new(id, type_name, 1, PROVIDER, payload.clone());
                    node.hierarchies
                        .insert(TREE.into(), tree_link(parent, order)?);
                    candidate.create(node)?;
                }
                UiEdit::Patch { id, set, unset } => {
                    if candidate.get(id).is_none() {
                        return Err(unknown_node(id));
                    }
                    candidate.patch_payload(id, set, unset, context)?;
                }
                UiEdit::Move { id, parent, order } => {
                    if candidate.get(id).is_none() {
                        return Err(unknown_node(id));
                    }
                    candidate.set_link(id, TREE, tree_link(parent, order)?, context)?;
                }
                UiEdit::Remove { id } => {
                    if candidate.get(id).is_none() {
                        return Err(unknown_node(id));
                    }
                    candidate.delete(std::slice::from_ref(id), context)?;
                }
                UiEdit::Upsert {
                    type_name,
                    key,
                    payload,
                    domain,
                    hierarchies,
                } => candidate
                    .upsert(
                        type_name,
                        key,
                        payload.clone(),
                        domain.clone(),
                        hierarchies,
                        context,
                    )
                    .map_err(|refusal| refusal.in_edit(index))?,
                UiEdit::RemoveByKey { type_name, key } => {
                    candidate.remove_by_key(type_name, key, context)?
                }
            }
        }
        Ok(())
    }

    /// The pane law, on the whole candidate (and on every load).
    fn validate(&self, nodes: &OrdMap<String, Arc<Node>>, _: &Context) -> Result<(), Refusal> {
        let mut children: BTreeMap<&str, Vec<&Node>> = BTreeMap::new();
        for node in nodes.values() {
            if let Some(parent) = node.hierarchies.get(TREE).and_then(|l| l.parent.as_deref()) {
                children.entry(parent).or_default().push(node);
            }
        }
        // The violation names the offending node and the law (wire v2 §8.1).
        let law = |rule: &'static str, node: &str, message: String| {
            let violation = Violation::new(node, rule, message.clone());
            Refusal::invalid_at(
                "edit_rejected",
                format!("{rule}: {message}"),
                vec![violation],
            )
        };
        for node in nodes.values() {
            let under = children
                .get(node.id.as_str())
                .map_or(&[][..], Vec::as_slice);
            match node.type_name.as_str() {
                "workspace" => {
                    let mut placements = BTreeMap::new();
                    for slot in under.iter().filter(|n| n.type_name == "slot") {
                        let placement = slot.payload["placement"].as_str().unwrap_or_default();
                        if let Some(other) = placements.insert(placement, &slot.id) {
                            return Err(law(
                                "pane_law/one_main",
                                &slot.id,
                                format!(
                                    "workspace {} has two {placement} slots ({other}, {})",
                                    node.id, slot.id
                                ),
                            ));
                        }
                    }
                    if !placements.contains_key("main") {
                        return Err(law(
                            "pane_law/one_main",
                            &node.id,
                            format!("workspace {} has no main slot", node.id),
                        ));
                    }
                }
                "container" if under.len() != 2 => {
                    return Err(law(
                        "pane_law/container_arity",
                        &node.id,
                        format!("container {} has {} children, not 2", node.id, under.len()),
                    ));
                }
                "leaf" => {
                    let binding = &node.payload["binding"];
                    let has = |field: &str| binding.get(field).is_some_and(Value::is_string);
                    match node.payload["kind"].as_str() {
                        Some("island") if !has("pane") => {
                            return Err(law(
                                "pane_law/island_binding",
                                &node.id,
                                format!("island leaf {} needs binding.pane", node.id),
                            ));
                        }
                        Some("resource") if !(has("mount") && has("id")) => {
                            return Err(law(
                                "pane_law/resource_binding",
                                &node.id,
                                format!(
                                    "resource leaf {} needs binding.mount and binding.id",
                                    node.id
                                ),
                            ));
                        }
                        _ => {}
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateWire {
    id: String,
    #[serde(rename = "type")]
    type_name: String,
    payload: Value,
    #[serde(default)]
    parent: Option<String>,
    #[serde(default)]
    order: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchWire {
    id: String,
    set: Map<String, Value>,
    #[serde(default)]
    unset: Vec<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MoveWire {
    id: String,
    #[serde(default)]
    parent: Option<String>,
    #[serde(default)]
    order: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoveWire {
    id: String,
}

/// The declared edit-kind schemas, keyed by kind.
fn edit_kind_schemas() -> &'static BTreeMap<String, Schema> {
    static SCHEMAS: OnceLock<BTreeMap<String, Schema>> = OnceLock::new();
    SCHEMAS.get_or_init(|| {
        contribution()
            .edit_kinds
            .into_iter()
            .map(|kind| (kind.name, kind.schema))
            .collect()
    })
}

/// Decode a wire batch `[{"kind": ..., ...}]`. Each edit is checked against
/// its declared edit-kind schema first; unknown kinds and fields are refused.
pub fn decode_edits(wire: Value) -> Result<Vec<UiEdit>, Refusal> {
    decode_batch(wire, decode_edit)
}

fn decode_edit(wire: Value, subject: &str) -> Result<UiEdit, Refusal> {
    let Value::Object(mut fields) = wire else {
        return Err(Refusal::invalid(
            "edit_rejected",
            "an edit must be an object",
        ));
    };
    let Some(Value::String(kind)) = fields.remove("kind") else {
        return Err(Refusal::invalid(
            "edit_rejected",
            "an edit needs a string kind",
        ));
    };
    if let Some(core) = decode_core_edit(&kind, Value::Object(fields.clone())) {
        return match core? {
            CoreEdit::Upsert {
                type_name,
                key,
                payload,
                domain,
                hierarchies,
            } => Ok(UiEdit::Upsert {
                type_name,
                key,
                payload,
                domain,
                hierarchies,
            }),
            CoreEdit::RemoveByKey { type_name, key } => Ok(UiEdit::RemoveByKey { type_name, key }),
            _ => unreachable!("decode_core_edit yields only wire kinds"),
        };
    }
    let schema = edit_kind_schemas()
        .get(&kind)
        .ok_or_else(|| Refusal::invalid("edit_rejected", format!("unknown edit kind {kind:?}")))?;
    let body = Value::Object(fields);
    schema
        .check(&body, subject)
        .map_err(|violations| Refusal::SchemaRefused { violations })?;
    let malformed = |e: serde_json::Error| Refusal::invalid("edit_rejected", e.to_string());
    Ok(match kind.as_str() {
        "ui.create" => {
            let CreateWire {
                id,
                type_name,
                payload,
                parent,
                order,
            } = serde_json::from_value(body).map_err(malformed)?;
            if !payload.is_object() {
                return Err(Refusal::invalid(
                    "edit_rejected",
                    "a payload must be an object",
                ));
            }
            UiEdit::Create {
                id,
                type_name,
                payload,
                parent,
                order,
            }
        }
        "ui.patch" => {
            let PatchWire { id, set, unset } = serde_json::from_value(body).map_err(malformed)?;
            for path in set.keys().chain(&unset) {
                path_segments(path)?;
            }
            UiEdit::Patch { id, set, unset }
        }
        "ui.move" => {
            let MoveWire { id, parent, order } = serde_json::from_value(body).map_err(malformed)?;
            UiEdit::Move { id, parent, order }
        }
        _ => {
            let RemoveWire { id } = serde_json::from_value(body).map_err(malformed)?;
            UiEdit::Remove { id }
        }
    })
}

// --- declarations ----------------------------------------------------------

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
    })
}
fn json_value() -> Schema {
    Schema::Json(JsonSchema::default())
}
fn array(items: Schema) -> Schema {
    Schema::Array(ArraySchema {
        items: Box::new(items),
        max_length: None,
    })
}

/// One node type's declaration: its payload, the parents it admits in
/// `tree` (none means a root), its description and its title/summary hints.
/// Every type is `edits: domain_only` but `leaf` and `mount` (wire v2 §7.1):
/// the pane law owns the structure, and `ui.*` edit kinds stay its door.
fn node_type(
    name: &str,
    description: &str,
    payload: Schema,
    parents: &[&str],
    title: &str,
    summary: &[&str],
) -> NodeTypeDeclaration {
    NodeTypeDeclaration {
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

/// The types a generic editor may write through `node.*` (leaf state, the
/// mount table); `validate` still judges every such commit.
pub const GENERIC: &[&str] = &["leaf", "mount"];

fn node_types() -> Vec<NodeTypeDeclaration> {
    let ratio = Schema::Number(NumberSchema {
        minimum: Some(0.0),
        maximum: Some(1.0),
        exclusive_minimum: true,
        exclusive_maximum: true,
        ..NumberSchema::default()
    });
    let binding = object(
        vec![
            ("pane", string()),
            // Optional identity for one instance of an island pane.
            ("instance", string()),
            ("mount", string()),
            ("document_id", string()),
            ("id", string()),
            // The bound row's type and natural key, so a host can re-resolve
            // `id` after an incarnation change (projections v1 §5).
            ("type", string()),
            ("key", json_value()),
            // A shell leaf's working directory: where a restore reopens it
            // (its last reported pwd). Its key is `id`.
            ("cwd", string()),
        ],
        &[],
    );
    let generation = Schema::Integer(NumberSchema {
        minimum: Some(0.0),
        ..NumberSchema::default()
    });
    let mut mount = node_type(
        "mount",
        "a kernel the host serves documents from",
        object(
            vec![
                ("name", nonblank()),
                ("socket", nonblank()),
                ("documents", array(string())),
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
            "a host window",
            object(vec![("title", string())], &["title"]),
            &[],
            "title",
            &[],
        ),
        node_type(
            "workspace",
            "a named set of slots in a window",
            object(
                vec![
                    ("name", nonblank()),
                    ("color", string()),
                    ("archived", boolean()),
                ],
                &["name", "archived"],
            ),
            &["window"],
            "name",
            &["color"],
        ),
        node_type(
            "slot",
            "a workspace region (left, main, right or bottom)",
            object(
                vec![("placement", one_of(PLACEMENTS)), ("shown", boolean())],
                &["placement", "shown"],
            ),
            &["workspace"],
            "placement",
            &[],
        ),
        node_type(
            "tab",
            "a tab in a slot; layout names a plugin layout, absent means a split tree; a project tab names its project",
            object(
                vec![
                    ("title", string()),
                    ("layout", string()),
                    ("color", string()),
                    ("hidden", boolean()),
                    ("kind", one_of(&["plain", "project"])),
                    ("project", string()),
                ],
                &["hidden"],
            ),
            &["slot"],
            "title",
            &[],
        ),
        node_type(
            "container",
            "a two-way split with its ratio",
            object(
                vec![
                    ("direction", one_of(&["horizontal", "vertical"])),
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
            "a pane: empty, a plugin island, a resource from a mount, or a host shell",
            object(
                vec![
                    ("kind", one_of(&["empty", "island", "resource", "shell"])),
                    ("binding", binding),
                    ("state", json_value()),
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

/// The kind field's values in a `ui.apply_batch` edit.
const EDIT_KINDS: &[&str] = &[
    "ui.create",
    "ui.patch",
    "ui.move",
    "ui.remove",
    "upsert",
    "remove_by_key",
];

fn edit_kinds() -> Vec<EditKindDeclaration> {
    let kind = |name: &str, description: &str, schema: Schema| EditKindDeclaration {
        name: name.into(),
        schema,
        description: description.into(),
    };
    vec![
        kind(
            "ui.create",
            "create a node; parent and order place it in tree, absent parent makes a root",
            nullable_object(
                vec![
                    ("id", nonblank()),
                    ("type", one_of(NODE_TYPES)),
                    ("payload", json_value()),
                    ("parent", nonblank()),
                    ("order", nonblank()),
                ],
                &["id", "type", "payload"],
                &["parent"],
            ),
        ),
        kind(
            "ui.patch",
            "set and unset dotted payload paths of a node",
            object(
                vec![
                    ("id", nonblank()),
                    ("set", json_value()),
                    ("unset", array(nonblank())),
                ],
                &["id", "set"],
            ),
        ),
        kind(
            "ui.move",
            "re-link a node in tree under a new parent and order",
            nullable_object(
                vec![
                    ("id", nonblank()),
                    ("parent", nonblank()),
                    ("order", nonblank()),
                ],
                &["id"],
                &["parent"],
            ),
        ),
        kind(
            "ui.remove",
            "delete a node; its tree children cascade",
            object(vec![("id", nonblank())], &["id"]),
        ),
    ]
}

fn operations() -> Vec<OperationDeclaration> {
    // Each kind's own shape is checked when the batch is decoded.
    let wire_edit = nullable_object(
        vec![
            ("kind", one_of(EDIT_KINDS)),
            ("id", nonblank()),
            ("type", nonblank()),
            ("payload", json_value()),
            ("parent", nonblank()),
            ("order", nonblank()),
            ("set", json_value()),
            ("unset", array(nonblank())),
            ("key", json_value()),
            ("domain", json_value()),
        ],
        &["kind"],
        &["parent"],
    );
    vec![OperationDeclaration {
        idempotency: None,
        reports_catch_up: false,
        holds: false,
        name: "ui.apply_batch".into(),
        kind: OperationKind::Command,
        writes: Vec::new(),
        source: None,
        input: object(vec![("edits", array(wire_edit))], &["edits"]),
        output: object(vec![], &[]),
        effect: OperationEffect::Write,
        fences: OperationFences::Document,
        description: "apply a batch of ui edits to the UI document".into(),
    }]
}

/// The `ui` provider's declarations: node types, the `tree` hierarchy, edit
/// kinds, errors and the one write operation.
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
        description: "an edit named a node the document lacks".into(),
    }];
    declarations.operations = operations();
    declarations
}

/// The runtime binding for `ui.apply_batch`. Reads are the kernel's
/// `document.inspect` (and, in wire v2, `document.query`).
pub fn bindings()
-> Vec<OperationBinding<Document<UiDomain>, Context, OperationResult<UiEdit>, Refusal>> {
    vec![OperationBinding {
        name: "ui.apply_batch".into(),
        provider: PROVIDER.into(),
        declaration: (),
        handler: Box::new(|_, _, mut arguments| {
            let edits = decode_edits(arguments["edits"].take())?;
            Ok(OperationResult::write(json!({}), edits))
        }),
    }]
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
