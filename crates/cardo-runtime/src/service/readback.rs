//! The owner's state as a reader sees it: each graph and job, and the
//! snapshots that hold them.

use super::{DispatchFailure, ServiceSeq};
use cardo_core::graph::Nodes;
use cardo_core::graph_data::Node;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// The number of a registry snapshot. It increases when a provider is enabled,
/// reloaded or disabled.
pub type RegistryGeneration = u64;
/// Whether the owner admits requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Availability {
    /// Requests are admitted.
    Running,
    /// Shutdown has begun: new requests are refused, and existing work is being
    /// ended.
    Closing,
    /// The owner's input queue disconnected without a shutdown. Nothing is
    /// admitted or subscribed.
    Unavailable,
}
/// Whether authored contains the complete graph or a receipt delta.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadbackExtent {
    /// Every node.
    Full,
    /// Only the nodes a receipt created or touched. Empty for a change that is
    /// not a receipt.
    Changed,
}
/// One graph as its owner read it, at one revision.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GraphReadback {
    /// Whether `authored` holds every node or only the changed ones.
    pub extent: ReadbackExtent,
    /// The graph's name.
    #[serde(rename = "document_id")]
    pub graph_id: String,
    /// The graph's session. Opening or loading a graph starts a new one.
    pub session_token: String,
    /// The graph's revision.
    pub revision: u64,
    /// The nodes: `{"nodes": […]}` for a full readback, `{"changed": […]}` for
    /// a delta. `Err` says why the graph can't be read.
    pub authored: Result<Value, DispatchFailure>,
    /// Whether this is the graph's present state. `CoreAdapter` always sets it.
    pub current: bool,
    /// The graph's persistence facts from its owner (wire v3 §8.1.1).
    /// Absent when the producer supplies none, as on a closed graph.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persistence: Option<PersistenceReadback>,
    /// The owner's retained undo/redo counts at this same session and
    /// revision (wire v3 §6.1). Absent when no owner observation exists,
    /// as on a closed graph; never a fabricated zero.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history: Option<HistoryReadback>,
}
/// A graph's undo and redo availability (wire v3 §6.1): counts of the
/// entries its history policy retains. It confers no right to undo.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryReadback {
    /// How many commits can be undone.
    pub undo_depth: usize,
    /// How many undone commits can be redone.
    pub redo_depth: usize,
}
impl HistoryReadback {
    /// The counts `graph` retains now.
    pub fn of<R: cardo_core::Rules>(graph: &cardo_core::Graph<R>) -> Self {
        Self {
            undo_depth: graph.undo_depth(),
            redo_depth: graph.redo_depth(),
        }
    }
}
/// One graph's persistence facts (wire v3 §8.1.1). The confirmed saved
/// baseline itself stays private owner state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum PersistenceReadback {
    /// `dirty` compares current authored content with the last confirmed
    /// saved content; `saved_revision` is the revision that save wrote.
    ExplicitSave {
        /// The path a save writes to. `None` until the graph has one.
        active_destination: Option<String>,
        /// The revision last confirmed saved there. `None` when no save is
        /// confirmed.
        saved_revision: Option<u64>,
        /// Whether there is unsaved content. Before the first save, a graph
        /// opened without a source is compared with its content at open, and
        /// any other graph is dirty.
        dirty: bool,
    },
    /// Every commit is written before it is answered.
    PerCommit {
        /// The path commits are written to.
        active_destination: String,
    },
    /// The graph is not saved.
    None,
}
/// One derived-work job's row.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobReadback {
    /// The job's id.
    pub job_id: String,
    /// The graph the job was started from.
    #[serde(rename = "document_id")]
    pub graph_id: String,
    /// That graph's session when the job was started.
    pub session_token: String,
    /// That graph's revision when the job was started.
    pub revision: u64,
    /// The registry generation the job was started under.
    pub epoch: u64,
    /// `queued`, `running`, `succeeded`, `failed`, `canceled` or `obsolete`.
    pub state: String,
    /// Whether the job's result can be fetched as a current one. True exactly
    /// when `state` is `succeeded`.
    pub current: bool,
}
/// The adapter's present state, as
/// [`DispatchAdapter::snapshot`](super::DispatchAdapter::snapshot) reads it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdapterSnapshot {
    /// Every open graph by name.
    #[serde(rename = "documents")]
    pub graphs: BTreeMap<String, GraphReadback>,
    /// The current registry generation.
    pub registry_generation: RegistryGeneration,
    /// Every derived-work job in the table.
    pub jobs: Vec<JobReadback>,
}
/// One graph for a reader that wants some of its nodes, as
/// [`DispatchAdapter::graph_snapshot`](super::DispatchAdapter::graph_snapshot)
/// reads it. The owner hands out the node map, which costs the same for any
/// size of graph, and the reader's thread serialises the nodes it needs.
#[derive(Debug, Clone)]
pub struct GraphSnapshot {
    /// The graph; `None` when no graph has that name. Its `authored` has no
    /// `nodes` member when the field [`nodes`](Self::nodes) has them.
    pub readback: Option<GraphReadback>,
    /// The graph's nodes by id. An adapter that shows a node differently from
    /// how the graph holds it replaces it here, without changing its id or
    /// type. `None` when `readback` has the nodes.
    pub nodes: Option<Nodes>,
    /// The current registry generation.
    pub registry_generation: RegistryGeneration,
}
impl GraphSnapshot {
    /// The readback with the nodes that `wanted` accepts, in id order. One that
    /// already had its nodes keeps them all.
    pub(crate) fn read(self, wanted: impl Fn(&Node) -> bool) -> Option<GraphReadback> {
        let mut readback = self.readback?;
        if let (Some(nodes), Ok(Value::Object(authored))) = (self.nodes, &mut readback.authored) {
            let nodes: Vec<_> = nodes
                .values()
                .map(AsRef::as_ref)
                .filter(|node| wanted(node))
                .collect();
            authored.insert("nodes".into(), json!(nodes));
        }
        Some(readback)
    }
}
/// The owner's state at one point in its sequence.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ServiceSnapshot {
    /// The sequence number the state was read at. Every later change has a
    /// greater one.
    pub cursor: ServiceSeq,
    /// The incarnation of the owner that `cursor` belongs to.
    pub host_incarnation: u64,
    /// Whether the owner was admitting requests.
    pub availability: Availability,
    /// Every open graph by name.
    #[serde(rename = "documents")]
    pub graphs: BTreeMap<String, GraphReadback>,
    /// The current registry generation.
    pub registry_generation: RegistryGeneration,
    /// Every derived-work job in the table.
    pub jobs: Vec<JobReadback>,
}
