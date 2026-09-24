//! The Document guard (spec §4, §8.2): fence, stage/commit, history,
//! receipts and trials over one `doms` document.
//!
//! `Document` is the only way outside this crate to reach a new document
//! state. It owns the one revision counter (inside its `Doms`), the session,
//! history and trials. Every write names a `Target`; a refusal changes
//! nothing. Receipts are returned, never persisted here.

use crate::doms::{Candidate, Changes, Doms, Link, Node, NodeLayer};
use crate::registry::Context;
use crate::{Fence, Refusal, Target, WholeDocumentFence};
use im::OrdMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

type Nodes = OrdMap<String, Arc<Node>>;

/// A product's Rust layer: its edit kinds and whole-document rules.
pub trait Domain {
    type Edit: Clone;
    /// Apply edits to the candidate only (stage step 3).
    fn apply(
        &self,
        candidate: &mut Candidate,
        edits: &[Self::Edit],
        context: &Context,
    ) -> Result<(), Refusal>;
    /// Whole-document rules (step 6), run on every stage, trial and load,
    /// including batches made only of core edits.
    fn validate(&self, _nodes: &Nodes, _context: &Context) -> Result<(), Refusal> {
        Ok(())
    }
    /// Validation after `apply` and core candidate checks. The default runs
    /// the same whole-document rule as load. A domain whose `apply` already
    /// validated the complete candidate may check only changed nodes here;
    /// load still calls `validate` on the whole saved document.
    fn validate_staged(
        &self,
        nodes: &Nodes,
        _changes: &Changes,
        context: &Context,
    ) -> Result<(), Refusal> {
        self.validate(nodes, context)
    }
    /// Optional domain facts for a successful commit receipt. The candidate
    /// has passed every check, and the receipt remains owned by Document.
    fn receipt_summary(
        &self,
        _edits: &[Self::Edit],
        _before: &Doms,
        _candidate: &Candidate,
        _changes: &Changes,
    ) -> Option<Value> {
        None
    }
}

/// The kernel's own edits. A domain may embed these in its edit kind.
#[derive(Clone, Debug)]
pub enum CoreEdit {
    Create(Node),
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
    SetLink {
        id: String,
        hierarchy: String,
        link: Link,
    },
    Delete(Vec<String>),
}

impl CoreEdit {
    pub fn apply(&self, candidate: &mut Candidate, context: &Context) -> Result<(), Refusal> {
        match self {
            Self::Create(node) => candidate.create(node.clone()),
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
            Self::SetLink {
                id,
                hierarchy,
                link,
            } => candidate.set_link(id, hierarchy, link.clone(), context),
            Self::Delete(ids) => candidate.delete(ids, context),
        }
    }
}

/// A domain with core edits only and no whole-document rules.
#[derive(Clone, Copy, Debug, Default)]
pub struct CoreDomain;

impl Domain for CoreDomain {
    type Edit = CoreEdit;
    fn apply(
        &self,
        candidate: &mut Candidate,
        edits: &[CoreEdit],
        context: &Context,
    ) -> Result<(), Refusal> {
        edits
            .iter()
            .try_for_each(|edit| edit.apply(candidate, context))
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
}

impl Origin {
    pub fn new(operation: impl Into<String>, client_role: impl Into<String>) -> Self {
        Self {
            operation: operation.into(),
            client_role: client_role.into(),
        }
    }
}

/// Which fence form a write presented.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FenceForm {
    WholeDocument,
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
    pub document_id: String,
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
    /// A trial's edits were re-staged against live state at apply.
    pub rebased: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trial_id: Option<String>,
    /// For undo and redo: the commit receipt whose state was restored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restores_receipt_id: Option<String>,
}

/// A validated candidate (steps 1–6) that has not been committed.
///
/// Extension checks (step 7) are the runtime's: `extension_checks` names the
/// created or changed nodes whose type declares an extension `validate`. The
/// runtime runs them and calls `extension_checks_passed`, or drops the stage.
/// Commit refuses while any remain.
#[derive(Clone, Debug)]
pub struct Stage<E> {
    document_id: String,
    session: String,
    base_revision: u64,
    generation: u64,
    candidate: Candidate,
    edits: Vec<E>,
    origin: Origin,
    fence: FenceForm,
    extension_checks: BTreeSet<String>,
    rebased: bool,
    trial_id: Option<String>,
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
    pub fn rebased(&self) -> bool {
        self.rebased
    }
    pub fn trial_id(&self) -> Option<&str> {
        self.trial_id.as_deref()
    }
    /// The domain edits this stage applied (a re-staged trial's are the
    /// ones applied against live state).
    pub fn edits(&self) -> &[E] {
        &self.edits
    }
    pub fn extension_checks(&self) -> &BTreeSet<String> {
        &self.extension_checks
    }
    pub fn extension_checks_passed(&mut self) {
        self.extension_checks.clear();
    }
}

/// Per-commit durability (spec §8.1): called with the next state after every
/// check and before the swap, for commit, undo and redo. An error refuses
/// the write and leaves the document unchanged.
pub trait CommitStore: Send {
    fn write(&mut self, next: &Doms) -> Result<(), Refusal>;
}

struct HistoryEntry {
    /// The commit receipt, as issued.
    receipt: Receipt,
    before: Nodes,
    after: Nodes,
    changes: Changes,
}

pub struct Document<D: Domain> {
    domain: D,
    doms: Doms,
    session: String,
    policy: HistoryPolicy,
    undo: VecDeque<HistoryEntry>,
    redo: Vec<HistoryEntry>,
    trials: BTreeMap<String, Stage<D::Edit>>,
    next_trial: u64,
    next_receipt: u64,
    store: Option<Box<dyn CommitStore>>,
}

impl<D: Domain> Document<D> {
    /// A new empty document at revision 0 with a new session.
    pub fn create(domain: D, document_id: impl Into<String>, policy: HistoryPolicy) -> Self {
        Self {
            domain,
            doms: Doms::new(document_id),
            session: mint_session(),
            policy,
            undo: VecDeque::new(),
            redo: Vec::new(),
            trials: BTreeMap::new(),
            next_trial: 0,
            next_receipt: 0,
            store: None,
        }
    }

    /// Open a loaded document: new session, revision restored from it. An
    /// unavailable type never fails a load; structure and domain rules do.
    pub fn open(
        domain: D,
        doms: Doms,
        policy: HistoryPolicy,
        context: &Context,
    ) -> Result<Self, Refusal> {
        let mut document = Self::create(domain, doms.document_id(), policy);
        document.load(doms, context)?;
        Ok(document)
    }

    /// Load or reset: a new session, history and trials cleared, the revision
    /// taken from the loaded document. A refused load changes nothing.
    pub fn load(&mut self, doms: Doms, context: &Context) -> Result<(), Refusal> {
        doms.validate_loaded(context)?;
        self.domain.validate(doms.nodes(), context)?;
        self.doms = doms;
        self.session = mint_session();
        self.undo.clear();
        self.redo.clear();
        self.trials.clear();
        Ok(())
    }

    pub fn set_store(&mut self, store: Option<Box<dyn CommitStore>>) {
        self.store = store;
    }
    pub fn doms(&self) -> &Doms {
        &self.doms
    }
    pub fn domain(&self) -> &D {
        &self.domain
    }
    pub fn document_id(&self) -> &str {
        self.doms.document_id()
    }
    pub fn session(&self) -> &str {
        &self.session
    }
    pub fn revision(&self) -> u64 {
        self.doms.revision()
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
    pub fn fence(&self) -> WholeDocumentFence {
        WholeDocumentFence {
            document_id: self.document_id().into(),
            session: self.session.clone(),
            revision: self.revision(),
        }
    }
    /// Ids unique in the document and never issued in this session (§2.4).
    pub fn provision(&mut self, count: usize, prefix: Option<&str>) -> Vec<String> {
        self.doms.provision(count, prefix)
    }

    /// Checked in every build. Order: document id, session, revision.
    /// Public so a runtime can judge a request's fence before work that must
    /// not start against a stale target; stage, undo, redo and trials call it
    /// again themselves.
    pub fn check_target(&self, target: &Target) -> Result<FenceForm, Refusal> {
        let Target::Fence(Fence::WholeDocument(fence)) = target else {
            return Ok(FenceForm::Current);
        };
        self.check_fence(&fence.document_id, &fence.session, fence.revision)?;
        Ok(FenceForm::WholeDocument)
    }
    fn check_fence(&self, document_id: &str, session: &str, revision: u64) -> Result<(), Refusal> {
        if document_id != self.document_id() {
            return Err(guard(
                "document_mismatch",
                format!("{document_id:?} is not {:?}", self.document_id()),
            ));
        }
        if session != self.session {
            return Err(guard(
                "stale_session",
                format!("session {session:?} is not the document's current session"),
            ));
        }
        if revision != self.revision() {
            return Err(guard(
                "stale_revision",
                format!("revision {revision} is not current {}", self.revision()),
            ));
        }
        Ok(())
    }

    /// Stage steps 1–6 and list the step-7 extension checks. Pure: a refusal
    /// leaves the document unchanged.
    pub fn stage(
        &self,
        target: &Target,
        edits: Vec<D::Edit>,
        origin: Origin,
        context: &Context,
    ) -> Result<Stage<D::Edit>, Refusal> {
        let fence = self.check_target(target)?;
        self.stage_live(fence, edits, origin, context)
    }

    fn stage_live(
        &self,
        fence: FenceForm,
        edits: Vec<D::Edit>,
        origin: Origin,
        context: &Context,
    ) -> Result<Stage<D::Edit>, Refusal> {
        let mut candidate = self.doms.candidate();
        self.domain.apply(&mut candidate, &edits, context)?;
        candidate.validate_incremental(context)?;
        self.domain
            .validate_staged(candidate.nodes(), candidate.changes(), context)?;
        let changes = candidate.changes();
        let extension_checks = changes
            .created
            .iter()
            .chain(&changes.changed)
            .filter(|id| {
                candidate.get(id).is_some_and(|node| {
                    context
                        .registry()
                        .node_type(&node.type_name, node.schema_version)
                        .is_some_and(|entry| entry.declaration.validate)
                })
            })
            .cloned()
            .collect();
        Ok(Stage {
            document_id: self.document_id().into(),
            session: self.session.clone(),
            base_revision: self.revision(),
            generation: context.generation(),
            candidate,
            edits,
            origin,
            fence,
            extension_checks,
            rebased: false,
            trial_id: None,
        })
    }

    /// Step 8. Commits only if the document is still at the staged revision
    /// in the same session and registry generation; there is no rebase.
    pub fn commit(&mut self, stage: Stage<D::Edit>, context: &Context) -> Result<Receipt, Refusal> {
        self.check_fence(&stage.document_id, &stage.session, stage.base_revision)?;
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
        if !stage.extension_checks.is_empty() {
            return Err(guard(
                "extension_checks_pending",
                format!("{:?}", stage.extension_checks),
            ));
        }
        if let Some(trial_id) = &stage.trial_id
            && !self.trials.contains_key(trial_id)
        {
            return Err(guard("trial_unknown", trial_id.clone()));
        }
        let changes = stage.candidate.changes().clone();
        let summary =
            self.domain
                .receipt_summary(&stage.edits, &self.doms, &stage.candidate, &changes);
        let before = self.doms.nodes().clone();
        let mut next = self.doms.clone();
        next.install(stage.candidate)?;
        self.write_store(&next)?;
        let revision_before = self.revision();
        self.doms = next;
        let discarded = self.redo.len();
        self.redo.clear();
        if let Some(trial_id) = &stage.trial_id {
            self.trials.remove(trial_id);
        }
        let receipt = Receipt {
            receipt_id: self.next_receipt_id(),
            kind: ReceiptKind::Commit,
            document_id: self.document_id().into(),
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
            rebased: stage.rebased,
            trial_id: stage.trial_id,
            restores_receipt_id: None,
        };
        self.push_history(HistoryEntry {
            receipt: receipt.clone(),
            before,
            after: self.doms.nodes().clone(),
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
        let mut next = self.doms.clone();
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
        let mut next = self.doms.clone();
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
        next: Doms,
        kind: ReceiptKind,
        fence: FenceForm,
        client_role: &str,
        context: &Context,
        entry: &HistoryEntry,
        changes: Changes,
    ) -> Receipt {
        let revision_before = self.revision();
        self.doms = next;
        Receipt {
            receipt_id: self.next_receipt_id(),
            kind,
            document_id: self.document_id().into(),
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
            rebased: false,
            trial_id: None,
            restores_receipt_id: Some(entry.receipt.receipt_id.clone()),
        }
    }
    fn with_depths(&self, mut receipt: Receipt) -> Receipt {
        receipt.undo_depth = self.undo.len();
        receipt.redo_depth = self.redo.len();
        receipt
    }

    /// Retain a stage (steps 1–6) under a new trial id.
    pub fn trial_begin(
        &mut self,
        target: &Target,
        edits: Vec<D::Edit>,
        origin: Origin,
        context: &Context,
    ) -> Result<String, Refusal> {
        let mut stage = self.stage(target, edits, origin, context)?;
        self.next_trial += 1;
        let trial_id = format!("trial-{}", self.next_trial);
        stage.trial_id = Some(trial_id.clone());
        self.trials.insert(trial_id.clone(), stage);
        Ok(trial_id)
    }
    /// The trial's retained stage; its candidate is never current.
    pub fn trial(&self, trial_id: &str) -> Result<&Stage<D::Edit>, Refusal> {
        self.trials
            .get(trial_id)
            .ok_or_else(|| guard("trial_unknown", trial_id.into()))
    }
    pub fn trial_ids(&self) -> impl Iterator<Item = &str> {
        self.trials.keys().map(String::as_str)
    }
    pub fn trial_discard(&mut self, trial_id: &str) -> Result<(), Refusal> {
        self.trials
            .remove(trial_id)
            .map(drop)
            .ok_or_else(|| guard("trial_unknown", trial_id.into()))
    }
    /// The stage `trial.apply` commits. The retained candidate is reused only
    /// if the document and registry have not moved; otherwise the trial's
    /// edits are re-staged against live state and marked `rebased`, so a
    /// retained candidate can never erase a later commit. The trial is
    /// removed when the returned stage commits.
    pub fn trial_stage(
        &self,
        trial_id: &str,
        target: &Target,
        context: &Context,
    ) -> Result<Stage<D::Edit>, Refusal> {
        let fence = self.check_target(target)?;
        let trial = self.trial(trial_id)?;
        let mut stage =
            if trial.base_revision == self.revision() && trial.generation == context.generation() {
                trial.clone()
            } else {
                let mut stage =
                    self.stage_live(fence, trial.edits.clone(), trial.origin.clone(), context)?;
                stage.rebased = trial.base_revision != self.revision();
                stage
            };
        stage.fence = fence;
        stage.trial_id = Some(trial_id.into());
        Ok(stage)
    }

    fn write_store(&mut self, next: &Doms) -> Result<(), Refusal> {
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
