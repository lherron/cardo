//! The Graph guard (spec §4, §8.2): fence, stage/commit, history
//! and receipts over one graph's data.
//!
//! `Graph` is the only way outside this crate to reach a new graph
//! state. It owns the one revision counter (inside its `GraphData`), the session
//! and the history. Every write names a `Target`; a refusal changes
//! nothing. Receipts are returned, never persisted here.

mod core_edits;
mod history;
mod staging;

pub use core_edits::{CoreEdit, CoreRules, decode_batch, decode_core_edit};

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

/// A whole graph's nodes by id, as [`Rules::validate`] reads them. Iteration is
/// in id order.
pub type Nodes = OrdMap<String, Arc<Node>>;
/// One difference between two [`Nodes`], as [`Nodes::diff`](OrdMap::diff) lists them.
pub use im::ordmap::DiffItem as OrdMapDiff;

/// A named value check that Rust rules ask for on a stage, never on a load.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedCheck {
    /// The provider that declares the check.
    pub provider: String,
    /// The check's name in that provider's `checks`.
    pub check: String,
    /// The JSON value handed to the check.
    pub value: Value,
    /// Prefix for the path of each violation the check reports; may be empty.
    pub path: String,
}

/// Which kind of stage is being checked. Only an ordinary one asks the rules for
/// named checks. An ingest stage still lists type validates, because the runtime
/// refuses an ingest edit that needs one. A migration never reruns a module's
/// named checks.
#[derive(Clone, Copy, Debug)]
enum CheckMode {
    Ordinary,
    Ingest,
    Migration,
}

/// A product's Rust layer: its edit kinds and whole-graph rules.
pub trait Rules {
    /// One edit of the product's own vocabulary.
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
    /// Named module checks to run on an ordinary stage; ingest and migration
    /// stages do not ask. They run before commit, and on dry runs too.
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

/// How many commits a graph keeps in memory for undo.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoryPolicy {
    /// Keep nothing: undo is refused `history_unavailable`.
    None,
    /// Keep at most this many commits, dropping the oldest first.
    Bounded(usize),
    /// Keep every commit until the graph is loaded again or dropped.
    Full,
}

/// Who asked: recorded on the receipt.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Origin {
    /// The operation that made the write, by name.
    pub operation: String,
    /// A label for the kind of client that asked, such as `agent`. Nothing here
    /// interprets it.
    pub client_role: String,
    /// Why, in the product's words (`docs/cardo-wire-v3.md` §18): an opaque JSON object the
    /// receipt carries verbatim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<Value>,
}

impl Origin {
    /// An origin with no cause.
    pub fn new(operation: impl Into<String>, client_role: impl Into<String>) -> Self {
        Self {
            operation: operation.into(),
            client_role: client_role.into(),
            cause: None,
        }
    }

    /// This origin with `cause` set, or cleared by `None`.
    pub fn with_cause(mut self, cause: Option<Value>) -> Self {
        self.cause = cause;
        self
    }
}

/// Which fence form a write presented.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FenceForm {
    /// The whole-graph fence: graph id, session and revision.
    #[serde(rename = "whole_document")]
    WholeGraph,
    /// The node-scoped fence: graph id, session and read predicates.
    NodeScoped,
    /// No fence: the write named the current state explicitly.
    Current,
}

/// What kind of write a receipt records.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReceiptKind {
    /// Edits were staged and committed.
    Commit,
    /// The last commit still in history was undone.
    Undo,
    /// The last undone commit was restored.
    Redo,
}

/// Returned by every commit, undo and redo (spec §4.5). Not persisted.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    /// `rcp-<n>`, unique within one [`Graph`] value and restarted by a new one.
    pub receipt_id: String,
    /// Whether this was a commit, an undo or a redo.
    pub kind: ReceiptKind,
    /// The graph written.
    #[serde(rename = "document_id")]
    pub graph_id: String,
    /// The origin's operation name; `undo` or `redo` for those writes.
    pub operation: String,
    /// The client label from the write's [`Origin`], or the one given to undo or redo.
    pub client_role: String,
    /// The graph's session at the write.
    pub session: String,
    /// The registry generation the write ran under.
    pub registry_generation: u64,
    /// The fence form the write presented.
    pub fence: FenceForm,
    /// The graph's revision before the write.
    pub revision_before: u64,
    /// The graph's revision after the write, always one higher.
    pub revision_after: u64,
    /// Ids of nodes the write added, including nodes an undo brought back.
    pub created: BTreeSet<String>,
    /// Ids of nodes that existed before and after the write and were changed by it.
    pub touched: BTreeSet<String>,
    /// Ids the write removed. A node replaced under its own id is in `created` too.
    pub deleted: BTreeSet<String>,
    /// The rules' summary of a commit ([`Rules::receipt_summary`]); `None` for undo and
    /// redo.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<Value>,
    /// How many undone commits this commit made impossible to redo.
    pub redo_branch_discarded: usize,
    /// How many commits can be undone after this write.
    pub undo_depth: usize,
    /// How many commits can be redone after this write.
    pub redo_depth: usize,
    /// For undo and redo: the commit receipt whose state was restored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restores_receipt_id: Option<String>,
    /// The graph moved after staging, the node-scoped fence still held,
    /// and commit re-applied the batch to live state (spec §4.2).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rebased: bool,
    /// The command's cause (`docs/cardo-wire-v3.md` §18), when it had one.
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
    /// The graph state this stage would commit.
    pub fn candidate(&self) -> &Candidate {
        &self.candidate
    }
    /// The graph revision the candidate was copied from.
    pub fn base_revision(&self) -> u64 {
        self.base_revision
    }
    /// The registry generation the stage was checked under; commit refuses any other.
    pub fn generation(&self) -> u64 {
        self.generation
    }
    /// Who asked for the write.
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

    /// Ids of created or changed nodes whose type declares `validate`, still to be
    /// checked.
    pub fn extension_checks(&self) -> &BTreeSet<String> {
        &self.extension_checks
    }
    /// The named checks the rules prepared, still to be run.
    pub fn prepared_checks(&self) -> &[PreparedCheck] {
        &self.prepared_checks
    }
    /// Records that every outstanding check passed, so commit no longer refuses the
    /// stage.
    pub fn extension_checks_passed(&mut self) {
        self.extension_checks.clear();
        self.checked_prepared.append(&mut self.prepared_checks);
    }
}

/// A queued batch being built (lattice §5.7): several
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
    /// The graph as the calls applied so far have left it.
    pub fn candidate(&self) -> &Candidate {
        &self.candidate
    }
    /// The target the batch was begun under.
    pub fn target(&self) -> &Target {
        &self.target
    }
    /// The registry generation the batch was begun under.
    pub fn generation(&self) -> u64 {
        self.generation
    }
}

/// Per-commit durability (spec §8.1): called with the next state after every
/// check and before the swap, for commit, undo and redo. An error refuses
/// the write and leaves the graph unchanged.
pub trait CommitStore: Send {
    /// Saves `next` durably, or refuses the write.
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

/// One graph behind its guard: data, session, history, rules and optional store.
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
    /// Module validators govern real load, stage and migration candidates;
    /// a registry reload alone does not invent a candidate write. Provider schema
    /// changes are checked by the existing migration preparation.
    pub fn validate_current(&self, context: &Context) -> Result<(), Refusal> {
        self.rules.validate(self.graph_data.nodes(), context)
    }

    /// Sets where each later commit, undo and redo is saved; `None` keeps them in
    /// memory only.
    pub fn set_store(&mut self, store: Option<Box<dyn CommitStore>>) {
        self.store = store;
    }
    /// The current committed state.
    pub fn graph_data(&self) -> &GraphData {
        &self.graph_data
    }
    /// The product rules this graph was created or opened with.
    pub fn rules(&self) -> &D {
        &self.rules
    }
    /// The id that names this graph in fences and in its saved file.
    pub fn graph_id(&self) -> &str {
        self.graph_data.graph_id()
    }
    /// The current session, minted when the graph is created and at each load.
    pub fn session(&self) -> &str {
        &self.session
    }
    /// The current revision: 0 when created, then one higher after each write.
    pub fn revision(&self) -> u64 {
        self.graph_data.revision()
    }
    /// Whether the graph admits only observation types and the ingest cursor.
    pub fn is_rebuildable(&self) -> bool {
        self.rebuildable
    }
    /// The history policy fixed when the graph was created or opened.
    pub fn history_policy(&self) -> HistoryPolicy {
        self.policy
    }
    /// How many commits can be undone now.
    pub fn undo_depth(&self) -> usize {
        self.undo.len()
    }
    /// How many undone commits can be redone now.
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
