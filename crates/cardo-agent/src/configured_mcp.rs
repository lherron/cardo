//! Host side of the delegated execution cycle (`docs/cardo-agent-v1.md` §3.3).
//!
//! The caller makes the transport call itself. The usual case is an agent
//! runtime calling an MCP server it is configured with, hence the module's
//! name. This host keeps everything that makes that call accountable: durable
//! admission under the same rule order as the in-process route, host-owned
//! deferral, a one-use dispatch authorization, ownership of the single serial
//! dispatch slot across the transport call, a durable completion acknowledgment
//! that must precede model visibility, and a conservative abandon transition.

mod transitions;

use crate::events::EventBus;
use crate::journal::{SqliteActionStore, is_marker};
use crate::rules;
use crate::{
    ControlState, HostConfiguration, HostHandle, Journal, fresh_action_id, lock_journal, now_ms,
    require_live,
};
use cardo_agent_contracts::*;
use serde_json::json;
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;
use uuid::Uuid;

/// How long a ready action waits for the single serial dispatch slot before the
/// host refuses rather than holding the caller's turn open indefinitely.
const SLOT_WAIT: Duration = Duration::from_secs(30);

/// The single capability-dispatch slot. It is acquired when an admitted action
/// is ready and released only by `complete` or `abandon`.
#[derive(Debug)]
struct SerialSlot {
    action_id: ActionId,
    opaque_token: String,
    consumed: bool,
}

#[derive(Default)]
pub(crate) struct SlotGate {
    held: Mutex<Option<SerialSlot>>,
    released: Condvar,
    /// Authorizations of `concurrent` capabilities (spec §3.3a): the same
    /// one-use state as the serial slot, kept per action with no shared slot
    /// and no acquire wait.
    concurrent: Mutex<HashMap<ActionId, SerialSlot>>,
}

impl SlotGate {
    // Only the delegated route uses this gate. The ordinary route takes no
    // slot across provider execution, because that would stall dispatch.
    pub(crate) fn holder(&self) -> Option<ActionId> {
        self.held
            .lock()
            .expect("slot mutex")
            .as_ref()
            .map(|slot| slot.action_id.clone())
    }

    fn release(&self) {
        *self.held.lock().expect("slot mutex") = None;
        self.released.notify_one();
    }

    fn authorize_concurrent(&self, action_id: &ActionId) -> String {
        let opaque_token = format!("dispatch:{}", Uuid::new_v4().simple());
        self.concurrent
            .lock()
            .expect("concurrent slot mutex")
            .insert(
                action_id.clone(),
                SerialSlot {
                    action_id: action_id.clone(),
                    opaque_token: opaque_token.clone(),
                    consumed: false,
                },
            );
        opaque_token
    }

    /// Checks that the caller still holds this action's authorization with
    /// the exact one-use token, in whichever mode it was issued.
    fn check(
        &self,
        authorization: &DispatchAuthorization,
        expect_consumed: bool,
    ) -> Result<(), Refusal> {
        if let Some(slot) = self
            .concurrent
            .lock()
            .expect("concurrent slot mutex")
            .get(&authorization.action_id)
        {
            return verify(slot, authorization, expect_consumed);
        }
        let held = self.held.lock().expect("slot mutex");
        let Some(slot) = held.as_ref() else {
            return Err(refusal(
                "no_dispatch_slot",
                "this action does not hold the serial dispatch slot",
            ));
        };
        if slot.action_id != authorization.action_id {
            return Err(refusal(
                "no_dispatch_slot",
                "the serial dispatch slot belongs to another action",
            ));
        }
        verify(slot, authorization, expect_consumed)
    }

    /// Spends the one-use token; false when it is not this authorization's
    /// unspent token.
    fn spend(&self, authorization: &DispatchAuthorization) -> bool {
        let unspent = |slot: &mut SerialSlot| {
            if slot.action_id == authorization.action_id
                && slot.opaque_token == authorization.opaque_token
                && !slot.consumed
            {
                slot.consumed = true;
                true
            } else {
                false
            }
        };
        if let Some(slot) = self
            .concurrent
            .lock()
            .expect("concurrent slot mutex")
            .get_mut(&authorization.action_id)
        {
            return unspent(slot);
        }
        self.held
            .lock()
            .expect("slot mutex")
            .as_mut()
            .is_some_and(unspent)
    }

    /// Releases whatever authorization this action holds, in either mode.
    fn release_action(&self, action_id: &ActionId) {
        if self
            .concurrent
            .lock()
            .expect("concurrent slot mutex")
            .remove(action_id)
            .is_some()
        {
            return;
        }
        if self.holder().as_ref() == Some(action_id) {
            self.release();
        }
    }
}

fn verify(
    slot: &SerialSlot,
    authorization: &DispatchAuthorization,
    expect_consumed: bool,
) -> Result<(), Refusal> {
    if slot.opaque_token != authorization.opaque_token {
        return Err(refusal(
            "unknown_dispatch_token",
            "the dispatch token does not match this action's authorization",
        ));
    }
    if slot.consumed != expect_consumed {
        return Err(refusal(
            if expect_consumed {
                "dispatch_token_unspent"
            } else {
                "dispatch_token_spent"
            },
            "the one-use dispatch authorization is not in the expected state",
        ));
    }
    Ok(())
}

/// Everything one workspace shares across every dispatch route: the run
/// directory whose journal is authoritative for it, its fences, its active turn
/// and actor instance, its single serial dispatch slot (which only delegated
/// calls of serial capabilities take), and its single host event sequence.
///
/// A workspace has at most one active turn and one serial capability dispatch,
/// whatever the route, and one host sequence orders its proposals, provider
/// results and model events. Both hosts are therefore
/// built from one of these rather than each constructing its own. The run root
/// lives here too, so a route joined to a workspace cannot address a different
/// action journal: there is no parameter with which to say so.
#[derive(Clone)]
pub struct WorkspaceControl {
    pub(crate) run_root: PathBuf,
    /// The workspace's one journal: one connection to each file, so a store
    /// replacement is seen by every route at once.
    pub(crate) journal: Journal,
    pub(crate) state: Arc<ControlState>,
    pub(crate) slot: Arc<SlotGate>,
    pub(crate) events: Arc<Mutex<EventBus>>,
}

impl WorkspaceControl {
    /// Opens the workspace's journal under `run_root/host/`. Never fails: a
    /// journal that cannot be opened is set aside (cardo-agent v1 §3.5).
    pub fn new(run_root: impl AsRef<Path>, configuration: HostConfiguration) -> Self {
        let initial_turn = configuration.turn_id.clone();
        let journal = SqliteActionStore::open(run_root.as_ref());
        let events = EventBus::starting_at(journal.next_event_sequence());
        Self {
            run_root: run_root.as_ref().to_path_buf(),
            journal: Arc::new(Mutex::new(journal)),
            events: Arc::new(Mutex::new(events)),
            state: Arc::new(ControlState {
                workspace_id: configuration.workspace_id,
                actor_instance_id: Mutex::new(configuration.actor_instance_id),
                turn_id: Mutex::new(configuration.turn_id),
                turn_queue: Mutex::new(
                    initial_turn
                        .map(|turn_id| {
                            VecDeque::from([TurnReceipt {
                                turn_id,
                                state: TurnState::Running,
                            }])
                        })
                        .unwrap_or_default(),
                ),
                provider: Mutex::new(configuration.provider),
                co_providers: Mutex::new(Vec::new()),
                steering: AtomicU64::new(0),
                stopped: AtomicBool::new(false),
                accepted_controls: AtomicU64::new(0),
                terminal_turns: Mutex::new(Vec::new()),
            }),
            slot: Arc::new(SlotGate::default()),
        }
    }

    /// The one action journal this workspace's routes append to.
    pub fn run_root(&self) -> &Path {
        &self.run_root
    }
}

/// Authorizes and records calls that the caller makes itself. The cycle is the
/// [`DelegatedExecution`] trait.
pub struct DelegatedExecutionHost {
    run_root: PathBuf,
    catalog: Arc<dyn CapabilityCatalog>,
    admission: Arc<dyn Admission>,
    projector: Arc<dyn ResultProjector>,
    reconciler: Mutex<Option<Box<dyn CapabilityProvider + Send>>>,
    journal: Journal,
    events: Arc<Mutex<EventBus>>,
    state: Arc<ControlState>,
    slot: Arc<SlotGate>,
}

impl DelegatedExecutionHost {
    /// A delegated host on a workspace of its own, for a product with no
    /// [`HostExecutor`](crate::HostExecutor). With one, use
    /// [`HostExecutor::configured_mcp_host`](crate::HostExecutor::configured_mcp_host).
    pub fn open(
        run_root: impl AsRef<Path>,
        configuration: HostConfiguration,
        catalog: Arc<dyn CapabilityCatalog>,
        admission: Arc<dyn Admission>,
        projector: Arc<dyn ResultProjector>,
        reconciler: Option<Box<dyn CapabilityProvider + Send>>,
    ) -> HostResult<Self> {
        Self::open_in(
            WorkspaceControl::new(run_root, configuration),
            catalog,
            admission,
            projector,
            reconciler,
        )
    }

    /// A delegated host joined to an existing workspace, so its fences,
    /// active turn, actor instance and dispatch slot are the same ones the
    /// ordinary executor observes. Both constructors share this body, so the
    /// two cannot drift apart.
    pub fn open_in(
        workspace: WorkspaceControl,
        catalog: Arc<dyn CapabilityCatalog>,
        admission: Arc<dyn Admission>,
        projector: Arc<dyn ResultProjector>,
        reconciler: Option<Box<dyn CapabilityProvider + Send>>,
    ) -> HostResult<Self> {
        Ok(Self {
            run_root: workspace.run_root,
            catalog,
            admission,
            projector,
            reconciler: Mutex::new(reconciler),
            journal: workspace.journal,
            events: workspace.events,
            state: workspace.state,
            slot: workspace.slot,
        })
    }

    /// A handle to this workspace's controls.
    pub fn handle(&self) -> HostHandle {
        HostHandle {
            journal: self.journal.clone(),
            state: self.state.clone(),
        }
    }

    fn journal(&self) -> MutexGuard<'_, SqliteActionStore> {
        lock_journal(&self.journal)
    }

    /// The run directory whose action journal this host appends to.
    pub fn run_root(&self) -> &Path {
        &self.run_root
    }

    /// The action holding the single serial dispatch slot, if any. Deferred
    /// actions and those of concurrent capabilities never hold it.
    pub fn slot_holder(&self) -> Option<ActionId> {
        self.slot.holder()
    }

    /// The live record; a retired action is unknown (`None`).
    pub fn inspect(&self, action_id: &ActionId) -> HostResult<Option<ActionRecord>> {
        self.journal().inspect(action_id)
    }

    /// The record's transition log, oldest first.
    pub fn history(&self, action_id: &ActionId) -> HostResult<Vec<ActionTransition>> {
        self.journal().history(action_id)
    }

    /// Every record that is not `Refused` or `Delivered`.
    pub fn pending(&self) -> HostResult<Vec<ActionRecord>> {
        self.journal().list_pending()
    }

    /// Settles the dispatches a stopped host left unresolved, without
    /// replaying them. An `OutcomeKnown` record is left as it is;
    /// [`HostExecutor::reopen`](crate::HostExecutor::reopen) settles that too.
    pub fn reopen(&self) -> HostResult<Vec<ActionRecord>> {
        self.journal().reopen()
    }

    /// Current generation to capture when constructing a resident proposal.
    pub fn steering(&self) -> SteeringGeneration {
        SteeringGeneration(self.state.steering.load(Ordering::Acquire))
    }

    /// Changes the durable decision of a deferred action; the waiting call then
    /// re-enters admission through `readmit`.
    pub fn resume_deferred(
        &self,
        action_id: &ActionId,
        expected_record_version: u64,
        decision: Decision,
    ) -> HostResult<ActionRecord> {
        let mut record = self.require(action_id)?;
        if record.status != ActionStatus::Deferred
            || record.record_version != expected_record_version
        {
            return Err(HostError::new(
                "stale_action_record",
                "deferred action/version no longer current",
            ));
        }
        record.decision = Some(decision);
        record.deferred_owner = Some(RESUMED_OWNER.into());
        self.transition(record, ActionStatus::Deferred)
    }

    /// Asks the reconciler whether an uncertain effect happened.
    /// `effect_confirmed` moves the action to `OutcomeKnown`, with no
    /// projection; any other answer leaves it `OutcomeUncertain`.
    pub fn reconcile(&self, action_id: &ActionId) -> HostResult<ActionRecord> {
        let mut record = self.require(action_id)?;
        if record.status != ActionStatus::OutcomeUncertain {
            return Err(HostError::new(
                "not_uncertain",
                "only uncertain outcomes reconcile",
            ));
        }
        let mut guard = self.reconciler.lock().expect("reconciler mutex");
        let reconciler = guard.as_mut().ok_or_else(|| {
            HostError::new(
                "reconciliation_unavailable",
                "no provider receipt lookup is configured for this route",
            )
        })?;
        let reconciliation = reconciler.reconcile(
            action_id,
            record
                .provider_outcome
                .as_ref()
                .and_then(|outcome| outcome.receipt.clone()),
        )?;
        drop(guard);
        record.reconciliation = Some(reconciliation.clone());
        if reconciliation.disposition == "effect_confirmed" {
            let outcome = reconciliation
                .evidence
                .as_ref()
                .and_then(|value| value.get("outcome"))
                .cloned()
                .ok_or_else(|| {
                    HostError::new(
                        "reconciliation_evidence",
                        "confirmed effect omitted outcome",
                    )
                })?;
            record.provider_outcome =
                Some(serde_json::from_value(outcome).map_err(|error| {
                    HostError::new("reconciliation_evidence", error.to_string())
                })?);
            let descriptor = self
                .catalog
                .get(&record.original_proposal.capability)?
                .ok_or_else(|| HostError::new("capability_missing", "reconciled capability"))?;
            crate::record_effect_fact(&mut record.facts, descriptor.effect_kind);
            return self.transition(record, ActionStatus::OutcomeKnown);
        }
        self.transition(record, ActionStatus::OutcomeUncertain)
    }

    // --- internals ---

    fn require(&self, action_id: &ActionId) -> HostResult<ActionRecord> {
        let found = require_live(&self.journal(), action_id);
        if found.is_err() {
            self.release_if_lost(action_id);
        }
        found
    }

    /// An action whose record is no longer in the journal (its file was
    /// replaced after a store error) can never complete. Its dispatch slot
    /// is freed so the next action proceeds (spec §3.2).
    fn release_if_lost(&self, action_id: &ActionId) {
        if matches!(self.journal().inspect(action_id), Ok(None)) {
            self.slot.release_action(action_id);
        }
    }

    fn transition(
        &self,
        mut record: ActionRecord,
        status: ActionStatus,
    ) -> HostResult<ActionRecord> {
        record.record_version += 1;
        record.updated_at_ms = now_ms();
        record.status = status;
        let action_id = record.action_id.clone();
        let mut journal = self.journal();
        let record = match journal.append(record) {
            Ok(record) => record,
            Err(error) => {
                drop(journal);
                self.release_if_lost(&action_id);
                return Err(error);
            }
        };
        let mut events = self.events.lock().expect("events mutex");
        let event = events.next_action_event(record.action_id.clone(), record.status);
        events.publish_durable(&mut journal, event)?;
        Ok(record)
    }

    fn refuse(&self, mut record: ActionRecord, error: HostError) -> HostResult<AdmissionOutcome> {
        let refusal = Refusal {
            code: error.code,
            message: error.message,
            owning_task: None,
        };
        record.decision = Some(Decision::Refuse {
            refusal: refusal.clone(),
        });
        let record = self.transition(record, ActionStatus::Refused)?;
        Ok(AdmissionOutcome::Refused {
            action_id: Some(record.action_id),
            refusal,
        })
    }

    /// Rules 1-7 followed, when the decision proceeds, by acquisition of the
    /// serial slot and a durable `DispatchPrepared`.
    fn decide(
        &self,
        mut record: ActionRecord,
        resumed_decision: Option<Decision>,
    ) -> HostResult<AdmissionOutcome> {
        let proposal = record.original_proposal.clone();
        let descriptor = match rules::resolve_checks(
            self.catalog.as_ref(),
            &self.state,
            &proposal,
            &mut record,
            false,
        ) {
            Ok(descriptor) => descriptor,
            Err(error) => return self.refuse(record, error),
        };
        let decision = match resumed_decision {
            Some(decision) => {
                record
                    .rule_observations
                    .push(rules::rule(5, "product_rule", "host_resume"));
                decision
            }
            None => match self.admission.decide(
                &proposal,
                &descriptor,
                SteeringGeneration(
                    self.state
                        .steering
                        .load(std::sync::atomic::Ordering::Acquire),
                ),
            ) {
                Ok(decision) => {
                    record.rule_observations.push(rules::rule(
                        5,
                        "product_rule",
                        rules::decision_name(&decision),
                    ));
                    decision
                }
                Err(error) => {
                    return self.refuse(record, HostError::new("rule_error", error.message));
                }
            },
        };
        record.decision = Some(decision.clone());
        match decision {
            Decision::Refuse { refusal } => {
                self.refuse(record, HostError::new(refusal.code, refusal.message))
            }
            Decision::Defer { reason } => {
                record.deferred_owner = Some(DEFERRED_OWNER.into());
                record.decision = Some(Decision::Defer { reason });
                let record = self.transition(record, ActionStatus::Deferred)?;
                Ok(AdmissionOutcome::Deferred {
                    action_id: record.action_id,
                    record_version: record.record_version,
                })
            }
            Decision::Proceed {
                final_input,
                intervention,
            } => {
                if let Some(intervention) = intervention {
                    record.rule_observations.push(rules::rule(
                        5,
                        &intervention.source,
                        &intervention.reason,
                    ));
                }
                if let Err(error) = crate::schema::validate_closed(
                    &descriptor.input_schema,
                    &final_input,
                    descriptor.max_input_bytes,
                ) {
                    return self.refuse(record, error);
                }
                record.rule_observations.push(rules::rule(
                    6,
                    "transformed_closed_schema",
                    "proceed",
                ));
                let final_proposal = Proposal {
                    input: final_input.clone(),
                    ..proposal.clone()
                };
                if let Err(error) = rules::resolve_checks(
                    self.catalog.as_ref(),
                    &self.state,
                    &final_proposal,
                    &mut record,
                    true,
                ) {
                    return self.refuse(record, error);
                }
                // The slot is taken only now: a refused or deferred action never
                // holds it. A concurrent capability takes no shared slot.
                let opaque_token = match descriptor.delegated_dispatch {
                    DelegatedDispatch::Serial => match self.acquire_slot(&record.action_id) {
                        Ok(token) => token,
                        Err(error) => return self.refuse(record, error),
                    },
                    DelegatedDispatch::Concurrent => {
                        self.slot.authorize_concurrent(&record.action_id)
                    }
                };
                let action_id = record.action_id.clone();
                record.final_request = Some(BoundRequest {
                    action_id: record.action_id.clone(),
                    proposal,
                    final_input,
                    provider: descriptor.provider.clone(),
                });
                record.facts.accepted = true;
                match self.transition(record, ActionStatus::DispatchPrepared) {
                    Ok(record) => {
                        // `consume` reads the input back from the journal, so
                        // an input the journal did not keep is refused here.
                        if let Some(refused) = self.refuse_unkept_input(&action_id)? {
                            return Ok(refused);
                        }
                        Ok(AdmissionOutcome::Authorized {
                            authorization: DispatchAuthorization {
                                action_id: record.action_id,
                                opaque_token,
                                record_version: record.record_version,
                                provider: descriptor.provider,
                            },
                        })
                    }
                    Err(error) => {
                        // Nothing executed, because nothing may execute before
                        // DispatchPrepared commits.
                        self.slot.release_action(&action_id);
                        Err(error)
                    }
                }
            }
        }
    }

    fn refuse_unkept_input(&self, action_id: &ActionId) -> HostResult<Option<AdmissionOutcome>> {
        let stored = self.require(action_id)?;
        let stored = self.journal().for_use(stored);
        let kept = stored
            .final_request
            .as_ref()
            .is_some_and(|request| !is_marker(&stored, &request.final_input));
        if kept {
            return Ok(None);
        }
        let refused = self.refuse(stored, rules::input_not_kept())?;
        self.slot.release_action(action_id);
        Ok(Some(refused))
    }

    fn acquire_slot(&self, action_id: &ActionId) -> HostResult<String> {
        let mut held = self.slot.held.lock().expect("slot mutex");
        let deadline = std::time::Instant::now() + SLOT_WAIT;
        while held.is_some() {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return Err(HostError::new(
                    "serial_dispatch_busy",
                    "the single capability dispatch slot did not free in time",
                ));
            }
            let (next, _) = self
                .slot
                .released
                .wait_timeout(held, remaining)
                .expect("slot condvar");
            held = next;
        }
        let opaque_token = format!("dispatch:{}", Uuid::new_v4().simple());
        *held = Some(SerialSlot {
            action_id: action_id.clone(),
            opaque_token: opaque_token.clone(),
            consumed: false,
        });
        Ok(opaque_token)
    }
}

impl DelegatedExecutionHost {
    /// `admit`, recording the caller's correlation in the same transaction
    /// as the `Proposed` append (spec §3.2).
    pub fn admit_correlated(
        &self,
        proposal: Proposal,
        correlation: Option<Correlation>,
    ) -> HostResult<AdmissionOutcome> {
        let timestamp = now_ms();
        let record = ActionRecord {
            action_id: fresh_action_id()?,
            record_version: 1,
            sequence: 0,
            created_at_ms: timestamp,
            updated_at_ms: timestamp,
            status: ActionStatus::Proposed,
            original_proposal: proposal,
            decision: None,
            rule_observations: Vec::new(),
            final_request: None,
            provider_outcome: None,
            reconciliation: None,
            delivered_projection: None,
            delivery_attempts: Vec::new(),
            cancellation_observations: Vec::new(),
            deferred_owner: None,
            facts: ActionFacts::default(),
            payload_facts: Vec::new(),
            correlation,
            outcome_sequence: None,
        };
        let mut journal = self.journal();
        let record = journal.append(record)?;
        let mut events = self.events.lock().expect("events mutex");
        let event = events.next_action_event(record.action_id.clone(), record.status);
        events.publish_durable(&mut journal, event)?;
        drop(events);
        drop(journal);
        self.decide(record, None)
    }
}

const DEFERRED_OWNER: &str = "host";
const RESUMED_OWNER: &str = "host_resumed";

fn refusal(code: impl Into<String>, message: impl Into<String>) -> Refusal {
    Refusal {
        code: code.into(),
        message: message.into(),
        owning_task: None,
    }
}

#[cfg(test)]
mod tests;

/// One workspace, two routes. The single active turn and the single serial
/// capability dispatch belong to the workspace, so these prove
/// the two routes observe one set of fences and one slot rather than each being
/// correct alone.
#[cfg(test)]
mod shared_workspace_tests;
