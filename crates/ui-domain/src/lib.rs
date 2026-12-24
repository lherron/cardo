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

mod declarations;
mod wire;

pub use declarations::contribution;
pub use wire::decode_edits;

use std::collections::BTreeMap;

use cardo_core::graph_data::{Candidate, Link, Node, Placements};
use cardo_core::{Context, Refusal, Rules, Violation};
use cardo_runtime::core_adapter::OperationResult;
use cardo_runtime::operation::GraphHandler;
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

/// The types a client may also write with the generic `node.*` operations.
/// The pane law still checks every such commit.
pub const GENERIC: &[&str] = &["leaf", "mount"];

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

fn require_node(candidate: &Candidate, id: &str) -> Result<(), Refusal> {
    if candidate.get(id).is_some() {
        return Ok(());
    }
    Err(Refusal::invalid_fix(
        "ui.unknown_node",
        "",
        format!("no node {id:?}"),
        format!("name a node the graph holds (read it with graph.query), or ui.create {id} first"),
    ))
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
                    require_node(candidate, id)?;
                    candidate.patch_payload(id, set, unset, context)?;
                }
                UiEdit::Move { id, parent, order } => {
                    require_node(candidate, id)?;
                    candidate.set_link(id, TREE, tree_link(parent, order)?, context)?;
                }
                UiEdit::Remove { id } => {
                    require_node(candidate, id)?;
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
