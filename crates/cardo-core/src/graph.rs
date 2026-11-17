//! The Graph guard (spec §4, §8.2): fence, stage/commit, history
//! and receipts over one graph's data.
//!
//! `Graph` is the only way outside this crate to reach a new graph
//! state. It owns the one revision counter (inside its `GraphData`), the session,
//! history. Every write names a `Target`; a refusal changes
//! nothing. Receipts are returned, never persisted here.

use crate::graph_data::{
    Candidate, Changes, GraphData, KeyedTarget, Link, Node, NodeLayer, Placements,
};
use crate::registry::{Context, INGEST_CURSOR_TYPE};
use crate::{Fence, ReadPredicate, Refusal, Target, WholeGraphFence};
use im::OrdMap;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

type Nodes = OrdMap<String, Arc<Node>>;

/// A value check prepared by the host's Rust rules for a stage, never a load.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedCheck {
    pub provider: String,
    pub check: String,
    pub value: Value,
    pub path: String,
}

/// Which existing stage boundary prepares checks. Ingest keeps its legacy
/// type-validate refusal, and migration never reruns named directory checks.
#[derive(Clone, Copy, Debug)]
enum CheckMode {
    Ordinary,
    Ingest,
    Migration,
}

/// A product's Rust layer: its edit kinds and whole-graph rules.
pub trait Rules {
    type Edit: Clone;
    /// Apply edits to the candidate only (stage step 3).
    fn apply(
        &self,
        candidate: &mut Candidate,
        edits: &[Self::Edit],
        context: &Context,
    ) -> Result<(), Refusal>;
    /// Whole-graph rules (step 6), run on every stage and load,
    /// including batches made only of core edits.
    fn validate(&self, _nodes: &Nodes, _context: &Context) -> Result<(), Refusal> {
        Ok(())
    }
    /// Validation after `apply` and core candidate checks. The default runs
    /// the same whole-graph rule as load. Rules whose `apply` already
    /// validated the complete candidate may check only changed nodes here;
    /// load still calls `validate` on the whole saved graph.
    fn validate_staged(
        &self,
        nodes: &Nodes,
        _changes: &Changes,
        context: &Context,
    ) -> Result<(), Refusal> {
        self.validate(nodes, context)
    }
    /// Directory predicates for ordinary stages, excluding ingest and migration. These
    /// run in the extension boundary before commit, including dry runs.
    fn checks(&self, _nodes: &Nodes, _changes: &Changes, _context: &Context) -> Vec<PreparedCheck> {
        Vec::new()
    }
    /// Optional rules facts for a successful commit receipt. The candidate
    /// has passed every check, and the receipt remains owned by Graph.
    fn receipt_summary(
        &self,
        _edits: &[Self::Edit],
        _before: &GraphData,
        _candidate: &Candidate,
        _changes: &Changes,
    ) -> Option<Value> {
        None
    }
}

/// The kernel's own edits. Rules may embed these in their edit kind.
#[derive(Clone, Debug)]
pub enum CoreEdit {
    Create(Node),
    /// Runtime-only migration; deliberately absent from every wire decoder.
    MigratePayload {
        id: String,
        from_version: u64,
        to_version: u64,
        payload: Value,
    },
    ReplaceLayer {
        id: String,
        layer: NodeLayer,
        value: Value,
    },
    SetField {
        id: String,
        layer: NodeLayer,
        field: String,
        value: Value,
    },
    RemoveField {
        id: String,
        layer: NodeLayer,
        field: String,
    },
    /// Set, then remove, dotted payload paths (`Candidate::patch_payload`).
    PatchPayload {
        id: String,
        set: Map<String, Value>,
        unset: Vec<String>,
    },
    SetLink {
        id: String,
        hierarchy: String,
        link: Link,
    },
    Delete(Vec<String>),
    /// Upsert by natural key (spec §2.11). Wire kind `upsert`. Its
    /// `hierarchies` place the node by key-addressed parents (ingest §2.1).
    Upsert {
        type_name: String,
        key: Map<String, Value>,
        payload: Value,
        domain: Value,
        hierarchies: Placements,
    },
    /// Delete by natural key, or nothing. Wire kind `remove_by_key`.
    RemoveByKey {
        type_name: String,
        key: Map<String, Value>,
    },
    /// Create or replace a node under a fixed id. Runtime-internal (the
    /// ingest cursor node, ingest spec §3.2): no wire decoder produces it.
    PutById {
        id: String,
        type_name: String,
        payload: Value,
        domain: Value,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpsertWire {
    #[serde(rename = "type")]
    type_name: String,
    key: Map<String, Value>,
    payload: Value,
    #[serde(default = "empty_object")]
    domain: Value,
    #[serde(default)]
    hierarchies: BTreeMap<String, PlacementWire>,
}

/// `{"parent": <target> | null}`; `parent` is required.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PlacementWire {
    parent: Value,
}

impl PlacementWire {
    fn parent(self, hierarchy: &str) -> Result<Option<KeyedTarget>, Refusal> {
        if self.parent.is_null() {
            return Ok(None);
        }
        KeyedTarget::from_value(&self.parent)
            .map(Some)
            .ok_or_else(|| {
                Refusal::invalid(
                    "edit_rejected",
                    format!("hierarchies.{hierarchy}.parent is {{type, key}} or null"),
                )
            })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoveByKeyWire {
    #[serde(rename = "type")]
    type_name: String,
    key: Map<String, Value>,
}

fn empty_object() -> Value {
    Value::Object(Map::new())
}

/// Decode a wire batch `[edit, ...]` with `decode`, which checks one edit
/// against its schema with the subject it is given (`edits[1]`). Schema
/// violations are collected across edits in order (wire v2 §8.2); any other
/// refusal stops the batch at that edit.
pub fn decode_batch<E>(
    wire: Value,
    decode: impl Fn(Value, &str) -> Result<E, Refusal>,
) -> Result<Vec<E>, Refusal> {
    let Value::Array(items) = wire else {
        return Err(Refusal::invalid("edit_rejected", "edits must be an array"));
    };
    let mut edits = Vec::with_capacity(items.len());
    let mut violations = Vec::new();
    for (index, item) in items.into_iter().enumerate() {
        match decode(item, &format!("edits[{index}]")) {
            Ok(edit) => edits.push(edit),
            Err(Refusal::SchemaRefused { violations: found }) => violations.extend(found),
            Err(refusal) if violations.is_empty() => return Err(refusal),
            Err(_) => break,
        }
    }
    if violations.is_empty() {
        Ok(edits)
    } else {
        Err(Refusal::SchemaRefused { violations })
    }
}

/// Decode a wire core edit: `upsert {type, key, payload, domain?,
/// hierarchies?}` or `remove_by_key {type, key}`, with `kind` already removed
/// from `body`. `None` means the kind is not a core wire kind; unknown
/// fields refuse.
pub fn decode_core_edit(kind: &str, body: Value) -> Option<Result<CoreEdit, Refusal>> {
    let malformed = |e: serde_json::Error| Refusal::invalid("edit_rejected", e.to_string());
    Some(match kind {
        "upsert" => serde_json::from_value(body).map_err(malformed).and_then(
            |UpsertWire {
                 type_name,
                 key,
                 payload,
                 domain,
                 hierarchies,
             }| {
                Ok(CoreEdit::Upsert {
                    type_name,
                    key,
                    payload,
                    domain,
                    hierarchies: hierarchies
                        .into_iter()
                        .map(|(name, placement)| {
                            let parent = placement.parent(&name)?;
                            Ok((name, parent))
                        })
                        .collect::<Result<_, Refusal>>()?,
                })
            },
        ),
        "remove_by_key" => serde_json::from_value(body)
            .map_err(malformed)
            .map(|RemoveByKeyWire { type_name, key }| CoreEdit::RemoveByKey { type_name, key }),
        _ => return None,
    })
}

impl CoreEdit {
    pub fn apply(&self, candidate: &mut Candidate, context: &Context) -> Result<(), Refusal> {
        match self {
            Self::Create(node) => candidate.create(node.clone()),
            Self::MigratePayload {
                id,
                from_version,
                to_version,
                payload,
            } => {
                candidate.migrate_payload(id, *from_version, *to_version, payload.clone(), context)
            }
            Self::ReplaceLayer { id, layer, value } => {
                candidate.replace_layer(id, *layer, value.clone(), context)
            }
            Self::SetField {
                id,
                layer,
                field,
                value,
            } => candidate.set_field(id, *layer, field, value.clone(), context),
            Self::RemoveField { id, layer, field } => {
                candidate.remove_field(id, *layer, field, context)
            }
            Self::PatchPayload { id, set, unset } => {
                candidate.patch_payload(id, set, unset, context)
            }
            Self::SetLink {
                id,
                hierarchy,
                link,
            } => candidate.set_link(id, hierarchy, link.clone(), context),
            Self::Delete(ids) => candidate.delete(ids, context),
            Self::Upsert {
                type_name,
                key,
                payload,
                domain,
                hierarchies,
            } => candidate.upsert(
                type_name,
                key,
                payload.clone(),
                domain.clone(),
                hierarchies,
                context,
            ),
            Self::RemoveByKey { type_name, key } => {
                candidate.remove_by_key(type_name, key, context)
            }
            Self::PutById {
                id,
                type_name,
                payload,
                domain,
            } => candidate.put(id, type_name, payload.clone(), domain.clone(), context),
        }
    }
}

/// Rules with core edits only and no whole-graph check.
#[derive(Clone, Copy, Debug, Default)]
pub struct CoreRules;

impl Rules for CoreRules {
    type Edit = CoreEdit;
    fn apply(
        &self,
        candidate: &mut Candidate,
        edits: &[CoreEdit],
        context: &Context,
    ) -> Result<(), Refusal> {
        edits.iter().enumerate().try_for_each(|(index, edit)| {
            edit.apply(candidate, context)
                .map_err(|refusal| refusal.in_edit(index))
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoryPolicy {
    None,
    Bounded(usize),
    Full,
}

/// Who asked: recorded on the receipt.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Origin {
    pub operation: String,
    pub client_role: String,
    /// Why, in the product's words (wire v2 §12): an opaque JSON object the
    /// receipt carries verbatim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<Value>,
}

impl Origin {
    pub fn new(operation: impl Into<String>, client_role: impl Into<String>) -> Self {
        Self {
            operation: operation.into(),
            client_role: client_role.into(),
            cause: None,
        }
    }

    pub fn with_cause(mut self, cause: Option<Value>) -> Self {
        self.cause = cause;
        self
    }
}

/// Which fence form a write presented.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FenceForm {
    #[serde(rename = "whole_document")]
    WholeGraph,
    NodeScoped,
    Current,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReceiptKind {
    Commit,
    Undo,
    Redo,
}

/// Returned by every commit, undo and redo (spec §4.5). Not persisted.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub receipt_id: String,
    pub kind: ReceiptKind,
    #[serde(rename = "document_id")]
    pub graph_id: String,
    pub operation: String,
    pub client_role: String,
    pub session: String,
    pub registry_generation: u64,
    pub fence: FenceForm,
    pub revision_before: u64,
    pub revision_after: u64,
    pub created: BTreeSet<String>,
    pub touched: BTreeSet<String>,
    pub deleted: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<Value>,
    pub redo_branch_discarded: usize,
    pub undo_depth: usize,
    pub redo_depth: usize,
    /// For undo and redo: the commit receipt whose state was restored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restores_receipt_id: Option<String>,
    /// The graph moved after staging, the node-scoped fence still held,
    /// and commit re-applied the batch to live state (spec §4.2).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rebased: bool,
    /// The command's cause (wire v2 §12), when it had one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<Value>,
}

/// A validated candidate (steps 1–6) that has not been committed.
///
/// Extension checks (step 7) are the runtime's: `extension_checks` names the
/// created or changed nodes whose type declares an extension `validate`. The
/// runtime runs them and calls `extension_checks_passed`, or drops the stage.
/// Commit refuses while any remain.
#[derive(Clone, Debug)]
pub struct Stage<E> {
    graph_id: String,
    session: String,
    base_revision: u64,
    generation: u64,
    candidate: Candidate,
    edits: Vec<E>,
    /// Kernel edits applied after `edits`, in the same batch (`stage_core`).
    core: Vec<CoreEdit>,
    target: Target,
    origin: Origin,
    fence: FenceForm,
    extension_checks: BTreeSet<String>,
    prepared_checks: Vec<PreparedCheck>,
    checked_prepared: Vec<PreparedCheck>,
    check_mode: CheckMode,
    /// Set by [`Graph::rebase_for_commit`]: the receipt reports `rebased`.
    rebased: bool,
    /// A queued batch's stage ([`Graph::finish_batch`]): its candidate holds
    /// its calls' edits in their order, which a rebase would not keep, so
    /// commit refuses it stale rather than rebase it.
    batched: bool,
}

impl<E> Stage<E> {
    pub fn candidate(&self) -> &Candidate {
        &self.candidate
    }
    pub fn base_revision(&self) -> u64 {
        self.base_revision
    }
    pub fn generation(&self) -> u64 {
        self.generation
    }
    pub fn origin(&self) -> &Origin {
        &self.origin
    }
    /// The rules' edits this stage applied against the candidate.
    pub fn edits(&self) -> &[E] {
        &self.edits
    }
    /// Kernel edits held by this stage.
    pub fn core_edits(&self) -> &[CoreEdit] {
        &self.core
    }

    /// The original fence of a batch that proposed no host or kernel edits.
    /// A runtime may finish this checked stage without committing, after
    /// checking this fence and the stage's registry generation again.
    /// Real edits whose final candidate is unchanged are still commits.
    pub fn no_edit_batch_fence(&self) -> Option<WholeGraphFence> {
        (self.batched && self.edits.is_empty() && self.core.is_empty()).then(|| WholeGraphFence {
            graph_id: self.graph_id.clone(),
            session: self.session.clone(),
            revision: self.base_revision,
        })
    }

    pub fn extension_checks(&self) -> &BTreeSet<String> {
        &self.extension_checks
    }
    pub fn prepared_checks(&self) -> &[PreparedCheck] {
        &self.prepared_checks
    }
    pub fn extension_checks_passed(&mut self) {
        self.extension_checks.clear();
        self.checked_prepared.append(&mut self.prepared_checks);
    }
}

/// A queued batch being built (design `cardo-lattice-v1.md` §5.7): several
/// calls' edits applied in order to one candidate, each call seeing what
/// the calls before it left. Dropping it discards everything.
#[derive(Clone)]
pub struct Batch<E> {
    target: Target,
    fence: FenceForm,
    origin: Origin,
    generation: u64,
    candidate: Candidate,
    edits: Vec<E>,
    core: Vec<CoreEdit>,
}

impl<E> Batch<E> {
    pub fn candidate(&self) -> &Candidate {
        &self.candidate
    }
    pub fn target(&self) -> &Target {
        &self.target
    }
    pub fn generation(&self) -> u64 {
        self.generation
    }
}

/// Per-commit durability (spec §8.1): called with the next state after every
/// check and before the swap, for commit, undo and redo. An error refuses
/// the write and leaves the graph unchanged.
pub trait CommitStore: Send {
    fn write(&mut self, next: &GraphData) -> Result<(), Refusal>;
}

struct HistoryEntry {
    /// The commit receipt, as issued.
    receipt: Receipt,
    before: Nodes,
    after: Nodes,
    changes: Changes,
}

/// Optional graph-owned rules. `None` delegates to the Rust rules; `Some`
/// replaces their whole-graph validation for this graph. The callback runs
/// synchronously in the write lane and must enforce its own extension bound.
pub type GraphValidator = Arc<
    dyn Fn(&WholeGraphFence, &Nodes, &Changes, &Context) -> Option<Result<(), Refusal>>
        + Send
        + Sync,
>;

pub struct Graph<D: Rules> {
    rules: D,
    validator: Option<GraphValidator>,
    graph_data: GraphData,
    session: String,
    policy: HistoryPolicy,
    undo: VecDeque<HistoryEntry>,
    redo: Vec<HistoryEntry>,
    next_receipt: u64,
    store: Option<Box<dyn CommitStore>>,
    rebuildable: bool,
}

impl<D: Rules> Graph<D> {
    /// A new empty graph at revision 0 with a new session.
    pub fn create(rules: D, graph_id: impl Into<String>, policy: HistoryPolicy) -> Self {
        Self {
            rules,
            validator: None,
            graph_data: GraphData::new(graph_id),
            session: mint_session(),
            policy,
            undo: VecDeque::new(),
            redo: Vec::new(),
            next_receipt: 0,
            store: None,
            rebuildable: false,
        }
    }

    /// A new empty rebuildable graph (spec §2.12): it admits only node
    /// types declared `observation: true`, plus the ingest cursor type.
    /// Rebuildable is fixed when a graph is created or opened.
    pub fn create_rebuildable(
        rules: D,
        graph_id: impl Into<String>,
        policy: HistoryPolicy,
    ) -> Self {
        let mut graph = Self::create(rules, graph_id, policy);
        graph.rebuildable = true;
        graph
    }

    /// `open` for a rebuildable graph; every loaded node must be admitted.
    pub fn open_rebuildable(
        rules: D,
        graph_data: GraphData,
        policy: HistoryPolicy,
        context: &Context,
    ) -> Result<Self, Refusal> {
        let mut graph = Self::create_rebuildable(rules, graph_data.graph_id(), policy);
        graph.load(graph_data, context)?;
        Ok(graph)
    }

    /// Open a loaded graph: new session, revision restored from it. An
    /// unavailable type never fails a load; structure and the rules do.
    pub fn open(
        rules: D,
        graph_data: GraphData,
        policy: HistoryPolicy,
        context: &Context,
    ) -> Result<Self, Refusal> {
        let mut graph = Self::create(rules, graph_data.graph_id(), policy);
        graph.load(graph_data, context)?;
        Ok(graph)
    }

    /// Open saved data with an internal migration staged before rules see
    /// it. The caller attaches durability and commits before serving it.
    /// Ordinary load admission is unchanged when no migration is declared.
    pub fn open_migrating(
        rules: D,
        mut data: GraphData,
        policy: HistoryPolicy,
        rebuildable: bool,
        edits: Vec<CoreEdit>,
        context: &Context,
        validator: Option<GraphValidator>,
    ) -> Result<(Self, Stage<D::Edit>), Refusal> {
        if edits.is_empty()
            || !edits
                .iter()
                .all(|e| matches!(e, CoreEdit::MigratePayload { .. }))
        {
            return Err(Refusal::invalid(
                "migration_edits_required",
                "only internal migration edits",
            ));
        }
        data.validate_loaded(context)?;
        data.index_keys(context)?;
        let mut graph = if rebuildable {
            Self::create_rebuildable(rules, data.graph_id(), policy)
        } else {
            Self::create(rules, data.graph_id(), policy)
        };
        graph.graph_data = data;
        graph.set_validator(validator);
        let stage =
            graph.stage_migrations(edits, Origin::new("registry.migrate", "kernel"), context)?;
        // Opening judges the entire rewritten graph, including unchanged
        // available nodes, just as normal load admission does.
        stage.candidate.validate(context)?;
        graph.check_rebuildable(
            stage.candidate.nodes(),
            stage.candidate.nodes().keys(),
            context,
        )?;
        Ok((graph, stage))
    }

    /// Load or reset: a new session and history cleared, the revision
    /// taken from the loaded graph. A refused load changes nothing.
    pub fn load(&mut self, mut graph_data: GraphData, context: &Context) -> Result<(), Refusal> {
        graph_data.validate_loaded(context)?;
        graph_data.index_keys(context)?;
        self.check_rebuildable(graph_data.nodes(), graph_data.nodes().keys(), context)?;
        self.validate_nodes(graph_data.nodes(), &Changes::default(), context, false)?;
        self.graph_data = graph_data;
        self.session = mint_session();
        self.undo.clear();
        self.redo.clear();
        Ok(())
    }

    /// Install graph-owned validation before loading or staging any state.
    pub fn set_validator(&mut self, validator: Option<GraphValidator>) {
        self.validator = validator;
    }

    fn validate_nodes(
        &self,
        nodes: &Nodes,
        changes: &Changes,
        context: &Context,
        staged: bool,
    ) -> Result<(), Refusal> {
        if let Some(result) = self
            .validator
            .as_ref()
            .and_then(|check| check(&self.fence(), nodes, changes, context))
        {
            return result;
        }
        if staged {
            self.rules.validate_staged(nodes, changes, context)
        } else {
            self.rules.validate(nodes, context)
        }
    }

    /// Check native owner invariants against a proposed registry without mutation.
    /// Directory validators govern real load, stage and migration candidates;
    /// a registry reload alone does not invent a candidate write. Provider schema
    /// changes are checked by the existing migration preparation.
    pub fn validate_current(&self, context: &Context) -> Result<(), Refusal> {
        self.rules.validate(self.graph_data.nodes(), context)
    }

    pub fn set_store(&mut self, store: Option<Box<dyn CommitStore>>) {
        self.store = store;
    }
    pub fn graph_data(&self) -> &GraphData {
        &self.graph_data
    }
    pub fn rules(&self) -> &D {
        &self.rules
    }
    pub fn graph_id(&self) -> &str {
        self.graph_data.graph_id()
    }
    pub fn session(&self) -> &str {
        &self.session
    }
    pub fn revision(&self) -> u64 {
        self.graph_data.revision()
    }
    pub fn is_rebuildable(&self) -> bool {
        self.rebuildable
    }
    pub fn history_policy(&self) -> HistoryPolicy {
        self.policy
    }
    pub fn undo_depth(&self) -> usize {
        self.undo.len()
    }
    pub fn redo_depth(&self) -> usize {
        self.redo.len()
    }
    /// The fence a client presents to write against the current state.
    pub fn fence(&self) -> WholeGraphFence {
        WholeGraphFence {
            graph_id: self.graph_id().into(),
            session: self.session.clone(),
            revision: self.revision(),
        }
    }
    /// Ids unique in the graph and never issued in this session (§2.4).
    pub fn provision(&mut self, count: usize, prefix: Option<&str>) -> Vec<String> {
        self.graph_data.provision(count, prefix)
    }

    /// Checked in every build. Order: graph id, session, revision.
    /// Public so a runtime can judge a request's fence before work that must
    /// not start against a stale target; stage, undo and redo call it
    /// again themselves.
    pub fn check_target(&self, target: &Target) -> Result<FenceForm, Refusal> {
        match target {
            Target::Current => Ok(FenceForm::Current),
            Target::Fence(Fence::WholeGraph(fence)) => {
                self.check_fence(&fence.graph_id, &fence.session, fence.revision)?;
                Ok(FenceForm::WholeGraph)
            }
            Target::Fence(Fence::NodeScoped(fence)) => {
                self.check_session(&fence.graph_id, &fence.session)?;
                for read in &fence.reads {
                    self.check_read(read)?;
                }
                Ok(FenceForm::NodeScoped)
            }
        }
    }
    fn check_read(&self, read: &ReadPredicate) -> Result<(), Refusal> {
        let (holds, message) = match read {
            ReadPredicate::Node { id, revision } => match self.graph_data.get(id) {
                Some(node) if node.updated_revision == *revision => (true, String::new()),
                Some(node) => (
                    false,
                    format!(
                        "node {id:?} is at revision {}, not {revision}",
                        node.updated_revision
                    ),
                ),
                None => (false, format!("node {id:?} does not exist")),
            },
            ReadPredicate::Absent { id } => (
                self.graph_data.get(id).is_none(),
                format!("node {id:?} exists"),
            ),
        };
        if holds {
            Ok(())
        } else {
            Err(guard("stale_read", message))
        }
    }
    fn check_fence(&self, graph_id: &str, session: &str, revision: u64) -> Result<(), Refusal> {
        self.check_session(graph_id, session)?;
        if revision != self.revision() {
            return Err(guard(
                "stale_revision",
                format!("revision {revision} is not current {}", self.revision()),
            ));
        }
        Ok(())
    }
    fn check_session(&self, graph_id: &str, session: &str) -> Result<(), Refusal> {
        if graph_id != self.graph_id() {
            return Err(guard(
                "document_mismatch",
                format!("{graph_id:?} is not {:?}", self.graph_id()),
            ));
        }
        if session != self.session {
            return Err(guard(
                "stale_session",
                format!("session {session:?} is not the document's current session"),
            ));
        }
        Ok(())
    }

    /// Stage steps 1–6 and list the step-7 extension checks. Pure: a refusal
    /// leaves the graph unchanged.
    pub fn stage(
        &self,
        target: &Target,
        edits: Vec<D::Edit>,
        origin: Origin,
        context: &Context,
    ) -> Result<Stage<D::Edit>, Refusal> {
        let fence = self.check_target(target)?;
        self.stage_live(
            target.clone(),
            fence,
            edits,
            &mut Vec::new(),
            origin,
            context,
            CheckMode::Ordinary,
        )
    }

    /// Stage a batch of kernel edits under any rules, such as an ingest run's
    /// upserts and removes plus its cursor `PutById` (ingest spec §3.3).
    /// The rules still run on the candidate.
    pub fn stage_core(
        &self,
        target: &Target,
        core: Vec<CoreEdit>,
        origin: Origin,
        context: &Context,
    ) -> Result<Stage<D::Edit>, Refusal> {
        self.stage_core_retaining(target, core, origin, context)
            .map_err(|(refusal, _)| refusal)
    }

    /// Stage internal payload rewrites before product apply-time validation.
    /// Uses the existing batch path so even rules that validate in `apply`
    /// see the rewritten candidate. No ordinary stage changes its order.
    pub fn stage_migrations(
        &self,
        core: Vec<CoreEdit>,
        origin: Origin,
        context: &Context,
    ) -> Result<Stage<D::Edit>, Refusal> {
        if core.is_empty()
            || !core
                .iter()
                .all(|edit| matches!(edit, CoreEdit::MigratePayload { .. }))
        {
            return Err(Refusal::invalid(
                "migration_edits_required",
                "only internal migration edits",
            ));
        }
        let mut batch = self.begin_batch(&Target::Current, origin, context)?;
        self.batch_apply_core(&mut batch, core, context)?;
        self.batch_apply(&mut batch, Vec::new(), context)?;
        self.finish_batch_inner(batch, context, CheckMode::Migration)
    }

    /// Like `stage_core`, returning the original batch on refusal. Successful
    /// staging moves the edits into the stage without cloning them.
    pub fn stage_core_retaining(
        &self,
        target: &Target,
        core: Vec<CoreEdit>,
        origin: Origin,
        context: &Context,
    ) -> Result<Stage<D::Edit>, (Refusal, Vec<CoreEdit>)> {
        self.stage_core_with_checks(target, core, origin, context, CheckMode::Ordinary)
    }

    /// Internal ingest staging: preserve type validates for the ingest
    /// admission guard, but do not ask the host for ordinary-stage checks.
    pub fn stage_ingest(
        &self,
        target: &Target,
        core: Vec<CoreEdit>,
        origin: Origin,
        context: &Context,
    ) -> Result<Stage<D::Edit>, (Refusal, Vec<CoreEdit>)> {
        self.stage_core_with_checks(target, core, origin, context, CheckMode::Ingest)
    }

    fn stage_core_with_checks(
        &self,
        target: &Target,
        mut core: Vec<CoreEdit>,
        origin: Origin,
        context: &Context,
        check_mode: CheckMode,
    ) -> Result<Stage<D::Edit>, (Refusal, Vec<CoreEdit>)> {
        let result = self.check_target(target).and_then(|fence| {
            self.stage_live(
                target.clone(),
                fence,
                Vec::new(),
                &mut core,
                origin,
                context,
                check_mode,
            )
        });
        result.map_err(|refusal| (refusal, core))
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_live(
        &self,
        target: Target,
        fence: FenceForm,
        edits: Vec<D::Edit>,
        core: &mut Vec<CoreEdit>,
        origin: Origin,
        context: &Context,
        check_mode: CheckMode,
    ) -> Result<Stage<D::Edit>, Refusal> {
        let mut candidate = self.graph_data.candidate();
        self.rules.apply(&mut candidate, &edits, context)?;
        for (index, edit) in core.iter().enumerate() {
            edit.apply(&mut candidate, context)
                .map_err(|refusal| refusal.in_edit(index))?;
        }
        candidate.sync_keys(context)?;
        candidate.validate_incremental(context)?;
        let changes = candidate.changes();
        self.check_rebuildable(
            candidate.nodes(),
            changes.created.iter().chain(&changes.changed),
            context,
        )?;
        self.validate_nodes(candidate.nodes(), candidate.changes(), context, true)?;
        let changes = candidate.changes();
        let prepared_checks = if matches!(check_mode, CheckMode::Ordinary) {
            self.rules.checks(candidate.nodes(), changes, context)
        } else {
            Vec::new()
        };
        let extension_checks = changes
            .created
            .iter()
            .chain(&changes.changed)
            .filter(|id| {
                candidate.get(id).is_some_and(|node| {
                    context
                        .registry()
                        .node_type(&node.type_name, node.schema_version)
                        .is_some_and(|entry| {
                            entry.declaration.validate
                                && (!matches!(check_mode, CheckMode::Migration)
                                    || !context
                                        .registry()
                                        .checks()
                                        .get(&node.type_name)
                                        .is_some_and(|c| c.provider == node.provider))
                        })
                })
            })
            .cloned()
            .collect();
        Ok(Stage {
            graph_id: self.graph_id().into(),
            session: self.session.clone(),
            base_revision: self.revision(),
            generation: context.generation(),
            candidate,
            edits,
            core: std::mem::take(core),
            target,
            origin,
            fence,
            extension_checks,
            prepared_checks,
            checked_prepared: Vec::new(),
            check_mode,
            rebased: false,
            batched: false,
        })
    }

    /// Begin a queued batch (design `cardo-lattice-v1.md` §5.7) under
    /// `target`, checked now. Pure: the graph is unchanged until the stage
    /// [`finish_batch`](Self::finish_batch) answers is committed.
    pub fn begin_batch(
        &self,
        target: &Target,
        origin: Origin,
        context: &Context,
    ) -> Result<Batch<D::Edit>, Refusal> {
        let fence = self.check_target(target)?;
        Ok(Batch {
            target: target.clone(),
            fence,
            origin,
            generation: context.generation(),
            candidate: self.graph_data.candidate(),
            edits: Vec::new(),
            core: Vec::new(),
        })
    }

    /// Apply one call's rules edits to the batch's candidate, with the
    /// candidate's key, schema and structure checks. The whole-graph rules
    /// wait for [`finish_batch`](Self::finish_batch).
    pub fn batch_apply(
        &self,
        batch: &mut Batch<D::Edit>,
        edits: Vec<D::Edit>,
        context: &Context,
    ) -> Result<(), Refusal> {
        self.rules.apply(&mut batch.candidate, &edits, context)?;
        batch.candidate.sync_keys(context)?;
        batch.candidate.validate_incremental(context)?;
        batch.edits.extend(edits);
        Ok(())
    }

    /// [`batch_apply`](Self::batch_apply) for one call's kernel edits.
    pub fn batch_apply_core(
        &self,
        batch: &mut Batch<D::Edit>,
        core: Vec<CoreEdit>,
        context: &Context,
    ) -> Result<(), Refusal> {
        for (index, edit) in core.iter().enumerate() {
            edit.apply(&mut batch.candidate, context)
                .map_err(|refusal| refusal.in_edit(index))?;
        }
        batch.candidate.sync_keys(context)?;
        batch.candidate.validate_incremental(context)?;
        batch.core.extend(core);
        Ok(())
    }

    /// The graph as the batch's calls so far have left it, for the next
    /// call to read: this graph's id, session and revision over the
    /// candidate's nodes, with no history and no store. Ids it provisions
    /// are taken back with [`batch_adopt_ids`](Self::batch_adopt_ids).
    pub fn batch_view(&self, batch: &Batch<D::Edit>, rules: D) -> Graph<D> {
        Graph {
            rules,
            validator: self.validator.clone(),
            graph_data: self.graph_data.with_candidate(&batch.candidate),
            session: self.session.clone(),
            policy: self.policy,
            undo: VecDeque::new(),
            redo: Vec::new(),
            next_receipt: self.next_receipt,
            store: None,
            rebuildable: self.rebuildable,
        }
    }

    /// Ids a call provisioned on its [`batch_view`](Self::batch_view) are
    /// issued in this graph, whether or not the batch commits (an id taken
    /// by a refused call is a gap), and the candidate mints none of them.
    pub fn batch_adopt_ids(&mut self, batch: &mut Batch<D::Edit>, view: &Graph<D>) {
        self.graph_data
            .adopt_issued(&mut batch.candidate, &view.graph_data);
    }

    /// Keep ids provisioned by a dry-run handler in its candidate alone.
    /// The committed graph's allocator is unchanged.
    pub fn batch_adopt_candidate_ids(&self, batch: &mut Batch<D::Edit>, view: &Graph<D>) {
        let mut data = self.graph_data.with_candidate(&batch.candidate);
        data.adopt_issued(&mut batch.candidate, &view.graph_data);
    }

    /// A commit resuming a preview issues ids reserved by its handlers,
    /// just as running those handlers in a committed batch would do.
    pub fn batch_publish_ids(&mut self, batch: &Batch<D::Edit>) {
        self.graph_data.publish_candidate_ids(&batch.candidate);
    }

    /// The batch's stage: the rebuildable check and the rules' whole-graph
    /// validation, once, on the final candidate, and the extension checks
    /// it needs. Its commit makes one revision and one undo step. It is
    /// never rebased: a graph that moved under it refuses `stale_revision`.
    pub fn finish_batch(
        &self,
        batch: Batch<D::Edit>,
        context: &Context,
    ) -> Result<Stage<D::Edit>, Refusal> {
        self.finish_batch_inner(batch, context, CheckMode::Ordinary)
    }

    fn finish_batch_inner(
        &self,
        batch: Batch<D::Edit>,
        context: &Context,
        check_mode: CheckMode,
    ) -> Result<Stage<D::Edit>, Refusal> {
        let Batch {
            target,
            fence,
            origin,
            generation,
            candidate,
            edits,
            core,
        } = batch;
        let changes = candidate.changes();
        self.check_rebuildable(
            candidate.nodes(),
            changes.created.iter().chain(&changes.changed),
            context,
        )?;
        self.validate_nodes(candidate.nodes(), candidate.changes(), context, true)?;
        let changes = candidate.changes();
        let prepared_checks = if matches!(check_mode, CheckMode::Ordinary) {
            self.rules.checks(candidate.nodes(), changes, context)
        } else {
            Vec::new()
        };
        let extension_checks = changes
            .created
            .iter()
            .chain(&changes.changed)
            .filter(|id| {
                candidate.get(id).is_some_and(|node| {
                    context
                        .registry()
                        .node_type(&node.type_name, node.schema_version)
                        .is_some_and(|entry| {
                            entry.declaration.validate
                                && (!matches!(check_mode, CheckMode::Migration)
                                    || !context
                                        .registry()
                                        .checks()
                                        .get(&node.type_name)
                                        .is_some_and(|c| c.provider == node.provider))
                        })
                })
            })
            .cloned()
            .collect();
        Ok(Stage {
            graph_id: self.graph_id().into(),
            session: self.session.clone(),
            base_revision: candidate.base_revision(),
            generation,
            candidate,
            edits,
            core,
            target,
            origin,
            fence,
            extension_checks,
            prepared_checks,
            checked_prepared: Vec::new(),
            check_mode,
            rebased: false,
            batched: true,
        })
    }

    /// A rebuildable graph admits only observation types and the ingest
    /// cursor type (`not_rebuildable`).
    fn check_rebuildable<'a>(
        &self,
        nodes: &Nodes,
        ids: impl IntoIterator<Item = &'a String>,
        context: &Context,
    ) -> Result<(), Refusal> {
        if !self.rebuildable {
            return Ok(());
        }
        for id in ids {
            let Some(node) = nodes.get(id) else { continue };
            let admitted = node.type_name == INGEST_CURSOR_TYPE
                || context
                    .registry()
                    .node_types()
                    .get(&node.type_name)
                    .is_some_and(|entry| entry.declaration.observation);
            if !admitted {
                return Err(Refusal::invalid(
                    "not_rebuildable",
                    format!(
                        "{id} is a {}, not an observation type, in a rebuildable document",
                        node.type_name
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Commit found the graph moved past a node-scoped stage: re-check
    /// its predicates against live state and re-apply its edits there.
    /// Extension checks already passed stand for nodes whose staged value
    /// is unchanged; any other check refuses `extension_checks_pending`.
    fn rebase(&self, stage: Stage<D::Edit>, context: &Context) -> Result<Stage<D::Edit>, Refusal> {
        let fence = self.check_target(&stage.target)?;
        let mut fresh = self.stage_live(
            stage.target.clone(),
            fence,
            stage.edits.clone(),
            &mut stage.core.clone(),
            stage.origin.clone(),
            context,
            stage.check_mode,
        )?;
        let pending: BTreeSet<String> = fresh
            .extension_checks
            .iter()
            .filter(
                |id| match (stage.candidate.get(id), fresh.candidate.get(id)) {
                    (Some(old), Some(new)) => !same_node(old, new),
                    _ => true,
                },
            )
            .cloned()
            .collect();
        if !pending.is_empty() || fresh.prepared_checks != stage.checked_prepared {
            return Err(guard(
                "extension_checks_pending",
                format!("rebase changed nodes needing extension checks: {pending:?}"),
            ));
        }
        fresh.extension_checks_passed();
        Ok(fresh)
    }

    /// Whether commit would rebase `stage`: node-scoped, the graph moved,
    /// same registry generation, no extension checks pending.
    fn needs_rebase(&self, stage: &Stage<D::Edit>, context: &Context) -> bool {
        stage.fence == FenceForm::NodeScoped
            && !stage.batched
            && stage.base_revision != self.revision()
            && stage.generation == context.generation()
            && stage.extension_checks.is_empty()
            && stage.prepared_checks.is_empty()
    }

    /// The rebase step of [`commit`](Self::commit), on its own: pure, so a
    /// runtime can run it inside its panic boundary, where the rules it
    /// re-runs may panic without anything having changed. A stage that
    /// needs no rebase is answered as it is; commit then rebases nothing.
    pub fn rebase_for_commit(
        &self,
        stage: Stage<D::Edit>,
        context: &Context,
    ) -> Result<Stage<D::Edit>, Refusal> {
        if !self.needs_rebase(&stage, context) {
            return Ok(stage);
        }
        self.check_session(&stage.graph_id, &stage.session)?;
        let mut fresh = self.rebase(stage, context)?;
        fresh.rebased = true;
        Ok(fresh)
    }

    /// Step 8. Commits only if the graph is still at the staged revision
    /// in the same session and registry generation. A node-scoped stage
    /// whose graph moved is rebased onto live state instead, and never
    /// swapped in stale.
    pub fn commit(
        &mut self,
        mut stage: Stage<D::Edit>,
        context: &Context,
    ) -> Result<Receipt, Refusal> {
        let mut rebased = stage.rebased;
        if self.needs_rebase(&stage, context) {
            self.check_session(&stage.graph_id, &stage.session)?;
            stage = self.rebase(stage, context)?;
            rebased = true;
        }
        self.check_fence(&stage.graph_id, &stage.session, stage.base_revision)?;
        if stage.generation != context.generation() {
            return Err(guard(
                "registry_generation_moved",
                format!(
                    "staged at generation {}, now {}",
                    stage.generation,
                    context.generation()
                ),
            ));
        }
        if !stage.extension_checks.is_empty() || !stage.prepared_checks.is_empty() {
            return Err(guard(
                "extension_checks_pending",
                format!("{:?}", stage.extension_checks),
            ));
        }
        let changes = stage.candidate.changes().clone();
        let summary =
            self.rules
                .receipt_summary(&stage.edits, &self.graph_data, &stage.candidate, &changes);
        let before = self.graph_data.nodes().clone();
        let mut next = self.graph_data.clone();
        next.install(stage.candidate)?;
        self.write_store(&next)?;
        let revision_before = self.revision();
        self.graph_data = next;
        let discarded = self.redo.len();
        self.redo.clear();
        let receipt = Receipt {
            receipt_id: self.next_receipt_id(),
            kind: ReceiptKind::Commit,
            graph_id: self.graph_id().into(),
            operation: stage.origin.operation,
            client_role: stage.origin.client_role,
            session: self.session.clone(),
            registry_generation: context.generation(),
            fence: stage.fence,
            revision_before,
            revision_after: self.revision(),
            created: changes.created.clone(),
            touched: changes.changed.clone(),
            deleted: changes.deleted.clone(),
            summary,
            redo_branch_discarded: discarded,
            undo_depth: 0,
            redo_depth: 0,
            restores_receipt_id: None,
            rebased,
            cause: stage.origin.cause,
        };
        self.push_history(HistoryEntry {
            receipt: receipt.clone(),
            before,
            after: self.graph_data.nodes().clone(),
            changes,
        });
        Ok(self.with_depths(receipt))
    }

    /// The commit receipts that undo would revert, oldest first.
    pub fn history(&self) -> impl Iterator<Item = &Receipt> {
        self.undo.iter().map(|entry| &entry.receipt)
    }

    /// Restore the state before the last commit verbatim, as a new revision.
    /// Nothing is re-validated or re-run; nodes the current Context cannot
    /// interpret simply become unavailable content.
    pub fn undo(
        &mut self,
        target: &Target,
        client_role: &str,
        context: &Context,
    ) -> Result<Receipt, Refusal> {
        let fence = self.check_target(target)?;
        let entry = self
            .undo
            .back()
            .ok_or_else(|| guard("history_unavailable", "nothing to undo".into()))?;
        let mut next = self.graph_data.clone();
        next.restore(entry.before.clone());
        self.write_store(&next)?;
        let entry = self.undo.pop_back().expect("checked above");
        let changes = Changes {
            created: entry.changes.deleted.clone(),
            changed: entry.changes.changed.clone(),
            deleted: entry.changes.created.clone(),
        };
        let receipt = self.history_receipt(
            next,
            ReceiptKind::Undo,
            fence,
            client_role,
            context,
            &entry,
            changes,
        );
        self.redo.push(entry);
        Ok(self.with_depths(receipt))
    }

    pub fn redo(
        &mut self,
        target: &Target,
        client_role: &str,
        context: &Context,
    ) -> Result<Receipt, Refusal> {
        let fence = self.check_target(target)?;
        let entry = self
            .redo
            .last()
            .ok_or_else(|| guard("history_unavailable", "nothing to redo".into()))?;
        let mut next = self.graph_data.clone();
        next.restore(entry.after.clone());
        self.write_store(&next)?;
        let entry = self.redo.pop().expect("checked above");
        let changes = entry.changes.clone();
        let receipt = self.history_receipt(
            next,
            ReceiptKind::Redo,
            fence,
            client_role,
            context,
            &entry,
            changes,
        );
        self.undo.push_back(entry);
        Ok(self.with_depths(receipt))
    }

    #[allow(clippy::too_many_arguments)]
    fn history_receipt(
        &mut self,
        next: GraphData,
        kind: ReceiptKind,
        fence: FenceForm,
        client_role: &str,
        context: &Context,
        entry: &HistoryEntry,
        changes: Changes,
    ) -> Receipt {
        let revision_before = self.revision();
        self.graph_data = next;
        Receipt {
            receipt_id: self.next_receipt_id(),
            kind,
            graph_id: self.graph_id().into(),
            operation: match kind {
                ReceiptKind::Undo => "undo",
                _ => "redo",
            }
            .into(),
            client_role: client_role.into(),
            session: self.session.clone(),
            registry_generation: context.generation(),
            fence,
            revision_before,
            revision_after: self.revision(),
            created: changes.created,
            touched: changes.changed,
            deleted: changes.deleted,
            summary: None,
            redo_branch_discarded: 0,
            undo_depth: 0,
            redo_depth: 0,
            restores_receipt_id: Some(entry.receipt.receipt_id.clone()),
            rebased: false,
            cause: None,
        }
    }
    fn with_depths(&self, mut receipt: Receipt) -> Receipt {
        receipt.undo_depth = self.undo.len();
        receipt.redo_depth = self.redo.len();
        receipt
    }

    fn write_store(&mut self, next: &GraphData) -> Result<(), Refusal> {
        match &mut self.store {
            Some(store) => store.write(next),
            None => Ok(()),
        }
    }
    fn next_receipt_id(&mut self) -> String {
        self.next_receipt += 1;
        format!("rcp-{}", self.next_receipt)
    }
    fn push_history(&mut self, entry: HistoryEntry) {
        match self.policy {
            HistoryPolicy::None => {}
            HistoryPolicy::Full => self.undo.push_back(entry),
            HistoryPolicy::Bounded(limit) => {
                self.undo.push_back(entry);
                while self.undo.len() > limit {
                    self.undo.pop_front();
                }
            }
        }
    }
}

/// The inputs an extension check judges: everything authored on the node.
fn same_node(a: &Node, b: &Node) -> bool {
    a.type_name == b.type_name
        && a.schema_version == b.schema_version
        && a.payload == b.payload
        && a.domain_attributes == b.domain_attributes
        && a.hierarchies == b.hierarchies
}

fn guard(rule: &'static str, message: String) -> Refusal {
    Refusal::Guard { rule, message }
}

/// Sessions are unique across process restarts as well as within one: wall
/// clock nanoseconds, process id and a process-wide counter. A client that
/// holds a session from before a restart or a load is refused as stale.
fn mint_session() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    let count = NEXT.fetch_add(1, Ordering::Relaxed);
    format!("s-{nanos:x}-{:x}-{count}", std::process::id())
}
