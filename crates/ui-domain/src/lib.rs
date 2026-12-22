//! A reference provider that keeps a window layout as a graph.
//!
//! Its nodes are the windows, workspaces, slots, tabs and panes of a viewer,
//! the process that draws them for a person. They hang in one ordered
//! hierarchy, `tree`. One operation, `ui.apply_batch`, writes them.
//! `docs/cardo-wire-v3.md` §31 specifies the types and rules, and the
//! `cardo-ui` crate is a kernel that serves them.
//!
//! You would not normally depend on this crate. Read it as an example of a
//! provider written in Rust, and depend on it only to serve this same graph
//! from a kernel of your own. A kernel takes four things from it:
//!
//! - [`contribution`] declares the types, edits and operation as data.
//! - [`decode_edits`] turns a wire batch into [`UiEdit`]s.
//! - [`UiRules`] applies those edits and checks the whole graph.
//! - [`bindings`] is the handler behind `ui.apply_batch`.
//!
//! The provider holds no state of its own. The graph holds the nodes, their
//! revision and history, and the runtime saves them. Window frames, widths,
//! scroll, focus and selection belong to the viewer and are not in the graph.
//!
//! # Example
//!
//! A refused batch changes nothing, and an accepted one commits whole:
//!
//! ```
//! use cardo_core::{Graph, HistoryPolicy, Origin, Refusal, Registry, Target};
//! use serde_json::json;
//! use ui_domain::{GRAPH, UiRules, contribution, decode_edits};
//!
//! # fn main() -> Result<(), Refusal> {
//! let mut registry = Registry::new();
//! registry.enable(contribution())?;
//! let context = registry.context();
//! let mut graph = Graph::create(UiRules, GRAPH, HistoryPolicy::Full);
//! let origin = Origin::new("ui.apply_batch", "example");
//!
//! let window = json!({"kind": "ui.create", "id": "w1", "type": "window",
//!     "payload": {"title": "Main"}});
//! let workspace = json!({"kind": "ui.create", "id": "ws1", "type": "workspace",
//!     "payload": {"name": "home", "archived": false}, "parent": "w1", "order": "a0"});
//! let slot = json!({"kind": "ui.create", "id": "s1", "type": "slot",
//!     "payload": {"placement": "main", "shown": true}, "parent": "ws1", "order": "a0"});
//!
//! // A workspace needs a main slot.
//! let edits = decode_edits(json!([window, workspace]))?;
//! assert!(graph.stage(&Target::Current, edits, origin.clone(), &context).is_err());
//!
//! let edits = decode_edits(json!([window, workspace, slot]))?;
//! let stage = graph.stage(&Target::Current, edits, origin, &context)?;
//! graph.commit(stage, &context)?;
//! assert_eq!(graph.revision(), 1);
//! assert_eq!(graph.graph_data().nodes().len(), 3);
//! # Ok(())
//! # }
//! ```

use std::collections::BTreeMap;
use std::sync::OnceLock;

use cardo_core::graph_data::Placements;
use cardo_core::graph_data::{Candidate, Link, Node, path_segments};
use cardo_core::schema::{
    ArraySchema, BooleanSchema, EnumSchema, JsonSchema, NumberSchema, ObjectSchema, StringSchema,
    Targets,
};
use cardo_core::{
    Context, CoreEdit, EditKindDeclaration, ErrorDeclaration, GuideDeclaration,
    HierarchyDeclaration, HierarchyOnDelete, NodeEdits, NodeTypeDeclaration, NodeTypeHints,
    OperationDeclaration, OperationEffect, OperationExample, OperationFences, OperationKind,
    ProviderDeclarations, Refusal, Rules, Schema, SortKey, Violation, decode_batch,
    decode_core_edit,
};
use cardo_runtime::core_adapter::OperationResult;
use cardo_runtime::operation::GraphHandler;
use serde::Deserialize;
use serde_json::{Map, Value, json};

/// The provider name of every `ui` declaration.
pub const PROVIDER: &str = "ui";
/// The one hierarchy. Siblings sort by the order key their author gave.
pub const TREE: &str = "tree";
/// The name of the graph the `cardo-ui` kernel serves.
pub const GRAPH: &str = "ui";
/// The names of the node types, in declaration order.
pub const NODE_TYPES: &[&str] = &[
    "window",
    "workspace",
    "slot",
    "tab",
    "container",
    "leaf",
    "mount",
];
/// Where a slot may sit. A workspace has at most one slot in each place, and
/// must have a `main` one.
pub const PLACEMENTS: &[&str] = &["left", "main", "right", "bottom"];

/// One decoded edit of a `ui.apply_batch` call. There are no other kinds.
#[derive(Clone, Debug, PartialEq)]
pub enum UiEdit {
    /// `ui.create`: create a node and place it in [`TREE`].
    Create {
        /// The new node's id, chosen by the client.
        id: String,
        /// One of [`NODE_TYPES`].
        type_name: String,
        /// The payload, as the type declares it.
        payload: Value,
        /// The node to put it under, or `None` for a root.
        parent: Option<String>,
        /// The sort key among the parent's children. Needed with a parent and
        /// refused without one.
        order: Option<String>,
    },
    /// `ui.patch`: change some fields of a node's payload.
    Patch {
        /// The node to change.
        id: String,
        /// Dotted payload paths and their new values.
        set: Map<String, Value>,
        /// Dotted payload paths to remove, after `set` is applied.
        unset: Vec<String>,
    },
    /// `ui.move`: replace a node's parent and order in [`TREE`].
    Move {
        /// The node to move.
        id: String,
        /// The node to put it under, or `None` for a root.
        parent: Option<String>,
        /// The sort key among the parent's children. Needed with a parent and
        /// refused without one.
        order: Option<String>,
    },
    /// `ui.remove`: delete a node and everything under it.
    Remove {
        /// The node to delete.
        id: String,
    },
    /// `upsert`: create or replace the node that has a natural key. Of these
    /// types only `mount` has one, its `name`.
    Upsert {
        /// The node type. It must declare a natural key.
        type_name: String,
        /// The natural key. Each field must have the same value in the payload
        /// or the domain attributes.
        key: Map<String, Value>,
        /// The whole new payload.
        payload: Value,
        /// The whole new domain attributes.
        domain: Value,
        /// The parent to link to, for each hierarchy named.
        hierarchies: Placements,
    },
    /// `remove_by_key`: delete the node that has a natural key, if there is one.
    RemoveByKey {
        /// The node type. It must declare a natural key.
        type_name: String,
        /// The natural key's fields and values.
        key: Map<String, Value>,
    },
}

/// The rules of the `ui` graph: how each edit applies, and the pane law.
///
/// The pane law is four checks on the whole graph. A workspace has one main
/// slot and no two slots in one place. A container has exactly two children. An
/// island leaf has `binding.pane`. A resource leaf has `binding.mount` and
/// `binding.id`.
#[derive(Clone, Copy, Debug, Default)]
pub struct UiRules;

fn unknown_node(id: &str) -> Refusal {
    Refusal::invalid_fix(
        "ui.unknown_node",
        "",
        format!("no node {id:?}"),
        format!("name a node the graph holds (read it with graph.query), or ui.create {id} first"),
    )
}

fn tree_link(parent: &Option<String>, order: &Option<String>) -> Result<Link, Refusal> {
    if parent.is_none() && order.is_some() {
        return Err(Refusal::invalid_fix(
            "edit_rejected",
            "",
            "order is only for a node with a parent",
            "send a parent with order, or neither for a root",
        ));
    }
    Ok(Link {
        parent: parent.clone(),
        order: order.clone(),
    })
}

impl Rules for UiRules {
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
    fn validate(&self, nodes: &cardo_core::Nodes, _: &Context) -> Result<(), Refusal> {
        let mut children: BTreeMap<&str, Vec<&Node>> = BTreeMap::new();
        for node in nodes.values() {
            if let Some(parent) = node.hierarchies.get(TREE).and_then(|l| l.parent.as_deref()) {
                children.entry(parent).or_default().push(node);
            }
        }
        // The violation names the offending node and the law (`docs/cardo-wire-v3.md` §15).
        let law = |rule: &'static str, node: &str, message: String, fix: String| {
            let violation =
                Violation::new(node, rule, message.clone()).with_fix(Value::String(fix));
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
                                format!(
                                    "give slot {} a placement workspace {} has no slot for, or remove one of the two",
                                    slot.id, node.id
                                ),
                            ));
                        }
                    }
                    if !placements.contains_key("main") {
                        return Err(law(
                            "pane_law/one_main",
                            &node.id,
                            format!("workspace {} has no main slot", node.id),
                            format!(
                                "ui.create a slot with placement main under workspace {}",
                                node.id
                            ),
                        ));
                    }
                }
                "container" if under.len() != 2 => {
                    return Err(law(
                        "pane_law/container_arity",
                        &node.id,
                        format!("container {} has {} children, not 2", node.id, under.len()),
                        format!(
                            "give container {} exactly two children, or remove it and keep its one child",
                            node.id
                        ),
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
                                format!(
                                    "set binding.pane on leaf {} to the pane it shows",
                                    node.id
                                ),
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
                                format!(
                                    "set binding.mount and binding.id on leaf {} to the mount and node it shows",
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

const KINDS_FIX: &str =
    "send kind as one of ui.create, ui.patch, ui.move, ui.remove, upsert or remove_by_key";

/// Decode a wire batch `[{"kind": ..., ...}]`. Each edit is checked against
/// its declared schema. Unknown kinds and fields are refused.
pub fn decode_edits(wire: Value) -> Result<Vec<UiEdit>, Refusal> {
    decode_batch(wire, decode_edit)
}

fn decode_edit(wire: Value, subject: &str) -> Result<UiEdit, Refusal> {
    let Value::Object(mut fields) = wire else {
        return Err(Refusal::invalid_fix(
            "edit_rejected",
            subject,
            "an edit must be an object",
            "send each edit as an object with a kind, such as {\"kind\": \"ui.create\", ...}",
        ));
    };
    let Some(Value::String(kind)) = fields.remove("kind") else {
        return Err(Refusal::invalid_fix(
            "edit_rejected",
            &format!("{subject}.kind"),
            "an edit needs a string kind",
            KINDS_FIX,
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
    let schema = edit_kind_schemas().get(&kind).ok_or_else(|| {
        Refusal::invalid_fix(
            "edit_rejected",
            &format!("{subject}.kind"),
            format!("unknown edit kind {kind:?}"),
            KINDS_FIX,
        )
    })?;
    let body = Value::Object(fields);
    schema
        .check(&body, subject)
        .map_err(|violations| Refusal::SchemaRefused { violations })?;
    let malformed = |e: serde_json::Error| {
        Refusal::invalid_fix(
            "edit_rejected",
            subject,
            e.to_string(),
            "send the fields the edit kind's schema in registry.discover declares",
        )
    };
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
                return Err(Refusal::invalid_fix(
                    "edit_rejected",
                    &format!("{subject}.payload"),
                    "a payload must be an object",
                    "send payload as an object of the type's fields",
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

/// The types a client may also write with the generic `node.*` operations.
/// The pane law still checks every such commit.
pub const GENERIC: &[&str] = &["leaf", "mount"];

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

/// The kind field's values in a `ui.apply_batch` edit.
const EDIT_KINDS: &[&str] = &[
    "ui.create",
    "ui.patch",
    "ui.move",
    "ui.remove",
    "upsert",
    "remove_by_key",
];

fn node_id(what: &str) -> Schema {
    nonblank().described(what)
}

fn edit_kinds() -> Vec<EditKindDeclaration> {
    let kind = |name: &str, description: &str, schema: Schema| EditKindDeclaration {
        name: name.into(),
        schema,
        description: description.into(),
    };
    let parent = || node_id("The parent in tree; null or absent makes a root.");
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
                    ("id", node_id("The new node's id, chosen by the client.")),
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
                    ("id", node_id("The node to change.")),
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
                    ("id", node_id("The node to move.")),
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
            object(vec![("id", node_id("The node to delete."))], &["id"]),
        ),
    ]
}

fn operations() -> Vec<OperationDeclaration> {
    // Each kind's own shape is checked when the batch is decoded.
    let wire_edit = nullable_object(
        vec![
            (
                "kind",
                one_of(EDIT_KINDS).described(
                    "The edit kind; the other fields are that kind's, as edit_kinds declares.",
                ),
            ),
            ("id", node_id("The node the edit names.")),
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
    declarations.operations = operations();
    declarations.guides = vec![GuideDeclaration {
        name: "layout".into(),
        text: GUIDE.into(),
    }];
    declarations
}

/// The handler for `ui.apply_batch`, the provider's only operation. Clients
/// read the graph with the kernel's own `graph.inspect` and `graph.query`.
pub fn bindings() -> Vec<GraphHandler<UiRules>> {
    vec![GraphHandler::new(
        "ui.apply_batch",
        PROVIDER,
        |_, _, mut arguments| {
            let edits = decode_edits(arguments["edits"].take())?;
            Ok(OperationResult::write(json!({}), edits))
        },
    )]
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
