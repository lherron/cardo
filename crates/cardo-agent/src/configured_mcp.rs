//! Host side of the delegated configured-MCP execution cycle (contract section 8).
//!
//! The runtime adapter keeps Codex's own configured transport call. This host
//! keeps everything that makes that call accountable: durable admission under
//! the same rule order as the in-process route, host-owned deferral, a one-use
//! dispatch authorization, ownership of the single serial dispatch slot across
//! the transport call, a durable completion acknowledgment that must precede
//! model visibility, and a conservative abandon transition.

use crate::events::EventBus;
use crate::journal::SqliteActionStore;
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
/// host refuses rather than holding a Codex turn open indefinitely.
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
    // R5 executor boundary: the ordinary dispatch path no longer takes a
    // slot lease across provider execution (that lease was the dispatch
    // stall). The gate remains the configured-MCP one-use authorization
    // mechanism below; its holder/release discipline is unchanged.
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
/// and actor instance, its single serial dispatch slot, and its single host
/// event sequence.
///
/// Contract section 7 scopes "at most one active turn and one serial capability
/// dispatch" to the workspace, not to a route, and orders proposals, provider
/// results and model events by one host sequence. Both hosts are therefore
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
    /// A configured-MCP host that owns a fresh workspace. Used by the
    /// configured-only driver, where no ordinary executor exists.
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

    /// A configured-MCP host joined to an existing workspace, so its fences,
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

    pub fn handle(&self) -> HostHandle {
        HostHandle {
            journal: self.journal.clone(),
            state: self.state.clone(),
        }
    }

    fn journal(&self) -> MutexGuard<'_, SqliteActionStore> {
        lock_journal(&self.journal)
    }

    pub fn run_root(&self) -> &Path {
        &self.run_root
    }

    /// True while an admitted action owns the single dispatch slot. A deferred
    /// action never appears here.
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

    pub fn pending(&self) -> HostResult<Vec<ActionRecord>> {
        self.journal().list_pending()
    }

    /// Applies the durable restart rule to unresolved dispatches without
    /// replaying their provider operation.
    pub fn reopen(&self) -> HostResult<Vec<ActionRecord>> {
        self.journal().reopen()
    }

    /// Current generation to capture when constructing a resident proposal.
    pub fn steering(&self) -> SteeringGeneration {
        SteeringGeneration(self.state.steering.load(Ordering::Acquire))
    }

    /// Contract section 8 step 2. Changes the durable decision of a deferred
    /// action; the waiting call then re-enters admission through `readmit`.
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

    /// Reconciles an uncertain action against the provider's own receipt.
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
                    Ok(record) => Ok(AdmissionOutcome::Authorized {
                        authorization: DispatchAuthorization {
                            action_id: record.action_id,
                            opaque_token,
                            record_version: record.record_version,
                            provider: descriptor.provider,
                        },
                    }),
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

impl DelegatedExecution for DelegatedExecutionHost {
    fn admit(&self, proposal: Proposal) -> HostResult<AdmissionOutcome> {
        self.admit_correlated(proposal, None)
    }

    fn readmit(
        &self,
        action_id: &ActionId,
        expected_record_version: u64,
    ) -> HostResult<AdmissionOutcome> {
        let record = self.require(action_id)?;
        if record.status != ActionStatus::Deferred
            || record.record_version != expected_record_version
        {
            return Err(HostError::new(
                "stale_action_record",
                "deferred action/version no longer current",
            ));
        }
        if record.deferred_owner.as_deref() != Some(RESUMED_OWNER) {
            return Err(HostError::new(
                "deferred_not_resumed",
                "only HostControl resume_deferred may release a deferred action",
            ));
        }
        let decision = record.decision.clone().ok_or_else(|| {
            HostError::new("deferred_not_resumed", "resume recorded no new decision")
        })?;
        self.decide(record, Some(decision))
    }

    fn consume(&self, authorization: &DispatchAuthorization) -> HostResult<ConsumeOutcome> {
        if let Err(refusal) = self.slot.check(authorization, false) {
            return Ok(ConsumeOutcome::Refused { refusal });
        }
        let mut record = self.require(&authorization.action_id)?;
        if record.status != ActionStatus::DispatchPrepared
            || record.record_version != authorization.record_version
        {
            return self.refuse_dispatch(
                record,
                refusal(
                    "stale_action_record",
                    "the authorized record version is no longer current",
                ),
            );
        }
        let bound = record.final_request.clone().ok_or_else(|| {
            HostError::new("missing_final_request", "prepared dispatch has no request")
        })?;
        let final_proposal = Proposal {
            input: bound.final_input.clone(),
            ..bound.proposal.clone()
        };
        // Rule 7 once more, at the last point before the transport call.
        if let Err(error) = rules::resolve_checks(
            self.catalog.as_ref(),
            &self.state,
            &final_proposal,
            &mut record,
            true,
        ) {
            return self.refuse_dispatch(record, refusal(error.code, error.message));
        }
        if bound.provider != authorization.provider
            || !self.state.binding_is_current(&bound.provider)
        {
            return self.refuse_dispatch(
                record,
                refusal(
                    "stale_provider_binding",
                    "the authorized provider generation is not current",
                ),
            );
        }
        // Spending the token and marking Running happen together, so a second
        // consume of the same authorization can never reach a provider.
        if !self.slot.spend(authorization) {
            return Ok(ConsumeOutcome::Refused {
                refusal: refusal(
                    "dispatch_token_spent",
                    "the one-use dispatch authorization was already spent",
                ),
            });
        }
        self.transition(record, ActionStatus::Running)?;
        Ok(ConsumeOutcome::Ready {
            final_input: bound.final_input,
        })
    }

    fn complete(
        &self,
        authorization: &DispatchAuthorization,
        outcome: DelegatedCallOutcome,
    ) -> HostResult<JournalAck> {
        if let Err(refusal) = self.slot.check(authorization, true) {
            return Err(HostError::new(refusal.code, refusal.message));
        }
        let mut record = self.require(&authorization.action_id)?;
        if record.status != ActionStatus::Running {
            return Err(HostError::new(
                "not_running",
                "only a consumed dispatch completes",
            ));
        }
        let descriptor = self
            .catalog
            .get(&record.original_proposal.capability)?
            .ok_or_else(|| {
                HostError::new(
                    "unknown_capability",
                    &record.original_proposal.capability.name,
                )
            })?;
        let (provider_outcome, status) = match outcome {
            DelegatedCallOutcome::Completed { value, is_error } => {
                let effect_observed = !is_error
                    && matches!(
                        descriptor.effect_kind,
                        EffectKind::NativeMutation
                            | EffectKind::NativeSave
                            | EffectKind::ExternalEffect
                    );
                (
                    ProviderOutcome {
                        value,
                        receipt: None,
                        effect_observed,
                    },
                    ActionStatus::OutcomeKnown,
                )
            }
            // The transport failed after the one-use token was spent, so the
            // provider may or may not have acted. That is uncertainty, not a
            // known failure, and it never becomes a model-visible success.
            DelegatedCallOutcome::TransportFailed { code, message } => (
                ProviderOutcome {
                    value: json!({"status":"failed", "code":code, "message":message}),
                    receipt: None,
                    effect_observed: false,
                },
                ActionStatus::OutcomeUncertain,
            ),
        };
        if provider_outcome.effect_observed {
            crate::record_effect_fact(&mut record.facts, descriptor.effect_kind);
        }
        record.provider_outcome = Some(provider_outcome.clone());
        let projection = if status == ActionStatus::OutcomeUncertain {
            record.reconciliation = Some(Reconciliation {
                disposition: "required_after_transport_failure".into(),
                evidence: None,
            });
            DeliveredProjection {
                value: json!({"status":"uncertain", "code":"outcome_uncertain",
                              "action_id":record.action_id.as_str()}),
                capture_id: None,
                truncated: false,
            }
        } else if descriptor.provider != authorization.provider
            || !self.state.binding_is_current(&descriptor.provider)
            || rules::check_fence(&self.state, &record.original_proposal.caller).is_err()
        {
            DeliveredProjection {
                value: json!({"status":"suppressed", "code":"retired_binding_after_effect"}),
                capture_id: None,
                truncated: false,
            }
        } else if let Err(error) = crate::schema::validate_closed(
            &descriptor.output_schema,
            &provider_outcome.value,
            descriptor.max_output_bytes,
        ) {
            DeliveredProjection {
                value: json!({"status":if provider_outcome.effect_observed && serde_json::to_vec(&provider_outcome.value).map(|bytes| bytes.len() as u64 > CAPTURE_LIMIT).unwrap_or(true) { "effect_known_capture_omitted" } else if provider_outcome.effect_observed { "effect_known_output_invalid" } else { "refused" }, "code":error.code, "message":error.message}),
                capture_id: None,
                truncated: false,
            }
        } else {
            self.projector
                .project(provider_outcome, descriptor.max_output_bytes)?
        };
        // The outcome and the bounded projection become durable together, so
        // there is never a persisted outcome without the projection the ack
        // names.
        record.delivered_projection = Some(projection.clone());
        let record = self.transition(record, status)?;
        let outcome_sequence = record.sequence;
        let record = if status == ActionStatus::OutcomeUncertain {
            record
        } else {
            self.transition(record, ActionStatus::DeliveryPending)?
        };
        // The durable acknowledgment releases the slot; only now may the
        // adapter expose the projection to the model.
        self.slot.release_action(&authorization.action_id);
        Ok(JournalAck {
            action_id: record.action_id,
            outcome_sequence,
            projection,
        })
    }

    fn delivered(&self, action_id: &ActionId, outcome_sequence: u64) -> HostResult<ActionRecord> {
        let mut record = self.require(action_id)?;
        if record.status != ActionStatus::DeliveryPending {
            return Err(HostError::new(
                "not_delivery_pending",
                "only an acknowledged outcome can be delivered",
            ));
        }
        if record.outcome_sequence != Some(outcome_sequence) {
            return Err(HostError::new(
                "stale_outcome_sequence",
                "the acknowledged outcome sequence is not this action's",
            ));
        }
        record.delivery_attempts.push(DeliveryAttempt {
            attempt: record.delivery_attempts.len() as u8 + 1,
            timestamp_ms: now_ms(),
            scheduled_delay_ms: None,
            error: None,
        });
        record.facts.delivered = true;
        self.transition(record, ActionStatus::Delivered)
    }

    fn abandon(&self, action_id: &ActionId, reason: AbandonReason) -> HostResult<ActionRecord> {
        let mut record = self.require(action_id)?;
        match reason {
            AbandonReason::NotDispatched => {
                if matches!(
                    record.status,
                    ActionStatus::Refused
                        | ActionStatus::Delivered
                        | ActionStatus::OutcomeUncertain
                ) {
                    return Ok(record);
                }
                if record.status == ActionStatus::Running {
                    return Err(HostError::new(
                        "dispatch_already_consumed",
                        "a consumed dispatch cannot be abandoned as undispatched",
                    ));
                }
                record.decision = Some(Decision::Refuse {
                    refusal: refusal(
                        "abandoned_before_dispatch",
                        "the delegated call was abandoned before it crossed consume",
                    ),
                });
                let record = self.transition(record, ActionStatus::Refused)?;
                self.slot.release_action(action_id);
                Ok(record)
            }
            AbandonReason::DispatchUncertain => {
                if record.status != ActionStatus::Running {
                    return Err(HostError::new(
                        "not_running",
                        "only a consumed dispatch becomes uncertain",
                    ));
                }
                record.reconciliation = Some(Reconciliation {
                    disposition: "required_after_unacknowledged_dispatch".into(),
                    evidence: None,
                });
                record.delivered_projection = Some(DeliveredProjection {
                    value: json!({"status":"uncertain", "code":"outcome_uncertain",
                                  "action_id":record.action_id.as_str()}),
                    capture_id: None,
                    truncated: false,
                });
                let record = self.transition(record, ActionStatus::OutcomeUncertain)?;
                self.slot.release_action(action_id);
                Ok(record)
            }
        }
    }
}

impl DelegatedExecutionHost {
    fn refuse_dispatch(
        &self,
        mut record: ActionRecord,
        refusal: Refusal,
    ) -> HostResult<ConsumeOutcome> {
        record.decision = Some(Decision::Refuse {
            refusal: refusal.clone(),
        });
        // A refused consume performs no MCP and frees the slot immediately.
        let action_id = record.action_id.clone();
        self.transition(record, ActionStatus::Refused)?;
        self.slot.release_action(&action_id);
        Ok(ConsumeOutcome::Refused { refusal })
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
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use std::sync::atomic::Ordering;

    pub(super) struct Catalog(pub(super) CapabilityDescriptor);
    impl CapabilityCatalog for Catalog {
        fn list(&self) -> HostResult<Vec<CapabilityDescriptor>> {
            Ok(vec![self.0.clone()])
        }
        fn get(&self, id: &CapabilityId) -> HostResult<Option<CapabilityDescriptor>> {
            Ok((&self.0.id == id).then(|| self.0.clone()))
        }
    }

    pub(super) enum Rule {
        Proceed,
        Transform,
        Refuse,
        Defer,
    }
    pub(super) struct Policy(pub(super) Rule);
    impl Admission for Policy {
        fn decide(
            &self,
            proposal: &Proposal,
            _: &CapabilityDescriptor,
            _: SteeringGeneration,
        ) -> HostResult<Decision> {
            Ok(match self.0 {
                Rule::Proceed => Decision::Proceed {
                    final_input: proposal.input.clone(),
                    intervention: None,
                },
                Rule::Transform => {
                    let mut final_input = proposal.input.clone();
                    final_input["name"] = json!("transformed");
                    Decision::Proceed {
                        final_input,
                        intervention: Some(Intervention {
                            source: "test_policy".into(),
                            reason: "canonical note name".into(),
                        }),
                    }
                }
                Rule::Refuse => Decision::Refuse {
                    refusal: Refusal {
                        code: "product_refusal".into(),
                        message: "policy refused".into(),
                        owning_task: None,
                    },
                },
                Rule::Defer => Decision::Defer {
                    reason: "review".into(),
                },
            })
        }
    }

    pub(super) struct Projector;
    impl ResultProjector for Projector {
        fn project(&self, outcome: ProviderOutcome, _: u64) -> HostResult<DeliveredProjection> {
            Ok(DeliveredProjection {
                value: outcome.value,
                capture_id: None,
                truncated: false,
            })
        }
    }

    /// Stands in for the provider's own durable receipt store during
    /// reconciliation. It never executes on this route.
    pub(super) struct ReceiptLookup {
        pub(super) confirmed: bool,
    }
    impl CapabilityProvider for ReceiptLookup {
        fn execute(&self, _: BoundRequest) -> HostResult<ProviderOutcome> {
            panic!("the configured route never calls execute on the host provider");
        }
        fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
            Ok(CancelReceipt {
                requested: true,
                cleanup_proven: false,
            })
        }
        fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
            Ok(if self.confirmed {
                Reconciliation {
                    disposition: "effect_confirmed".into(),
                    evidence: Some(json!({"outcome":{
                        "value":{"name":"note"}, "receipt":{"generation":1}, "effect_observed":true
                    }})),
                }
            } else {
                Reconciliation {
                    disposition: "uncertain_no_receipt".into(),
                    evidence: None,
                }
            })
        }
    }

    pub(super) fn descriptor() -> CapabilityDescriptor {
        CapabilityDescriptor {
            id: CapabilityId {
                name: "scratch.write_note".into(),
                version: 1,
            },
            namespace: None,
            title: "configured scratch write".into(),
            input_schema: json!({"type":"object","properties":{"name":{"type":"string"}},
                                 "required":["name"],"additionalProperties":false}),
            output_schema: json!({"type":"object","properties":{"name":{"type":"string"}},
                                  "required":["name"],"additionalProperties":false}),
            target_kind: TargetKind::External,
            effect_kind: EffectKind::ExternalEffect,
            provider: ProviderBinding {
                provider_id: "scratch".into(),
                generation: 1,
            },
            cancellation: Cancellation::Cooperative,
            reconciliation: ReconciliationKind::ReceiptLookup,
            max_input_bytes: INLINE_PAYLOAD_LIMIT,
            max_output_bytes: INLINE_PAYLOAD_LIMIT,
            delegated_dispatch: DelegatedDispatch::Serial,
        }
    }

    pub(super) fn proposal() -> Proposal {
        Proposal {
            caller: CallerContext {
                workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
                caller_id: CallerId::parse("caller:resident:actor:a").unwrap(),
                actor_id: Some(ActorId::parse("actor:test").unwrap()),
                actor_instance_id: Some(ActorInstanceId::parse("actor-instance:test").unwrap()),
                assignment_id: Some(AssignmentId::parse("assignment:test").unwrap()),
                turn_id: Some(TurnId::parse("turn:test").unwrap()),
                call_id: Some(CallId::parse("call:test").unwrap()),
                steering_generation: SteeringGeneration(0),
            },
            capability: descriptor().id,
            target: CommandTarget::External {
                provider_id: "scratch".into(),
                locator: "note".into(),
                observed_generation: None,
            },
            input: json!({"name":"note"}),
        }
    }

    pub(super) fn workspace_root(label: &str) -> PathBuf {
        let path =
            std::env::temp_dir().join(format!("arris-configured-{label}-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        path
    }

    fn host(label: &str, rule: Rule, confirmed: bool) -> (DelegatedExecutionHost, PathBuf) {
        let path = workspace_root(label);
        let descriptor = descriptor();
        let host = DelegatedExecutionHost::open(
            &path,
            HostConfiguration {
                workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
                actor_instance_id: Some(ActorInstanceId::parse("actor-instance:test").unwrap()),
                turn_id: Some(TurnId::parse("turn:test").unwrap()),
                provider: descriptor.provider.clone(),
            },
            Arc::new(Catalog(descriptor)),
            Arc::new(Policy(rule)),
            Arc::new(Projector),
            Some(Box::new(ReceiptLookup { confirmed })),
        )
        .unwrap();
        (host, path)
    }

    fn statuses(host: &DelegatedExecutionHost, action_id: &ActionId) -> Vec<ActionStatus> {
        host.history(action_id)
            .unwrap()
            .iter()
            .map(|record| record.status)
            .collect()
    }

    #[test]
    fn a_refused_admission_takes_no_slot_and_prepares_no_dispatch() {
        let (host, path) = host("refuse", Rule::Refuse, false);
        let outcome = host.admit(proposal()).unwrap();
        let AdmissionOutcome::Refused { action_id, refusal } = outcome else {
            panic!("expected a refusal");
        };
        assert_eq!(refusal.code, "product_refusal");
        let action_id = action_id.expect("a refusal after allocation names its action");
        assert_eq!(host.slot_holder(), None);
        let record = host.inspect(&action_id).unwrap().unwrap();
        assert_eq!(record.status, ActionStatus::Refused);
        assert!(
            record.final_request.is_none(),
            "a refusal must never record a dispatched request"
        );
        assert!(!record.facts.accepted);
        assert_eq!(
            statuses(&host, &action_id),
            vec![ActionStatus::Proposed, ActionStatus::Refused]
        );
        std::fs::remove_dir_all(path).unwrap();
    }

    // cardo-agent v1 §3.4/§3.5: a retired configured action is unknown, like
    // one that never existed; there are no tombstones.
    #[test]
    fn a_retired_configured_action_is_unknown() {
        let (host, path) = host("retired-unknown", Rule::Refuse, false);
        let AdmissionOutcome::Refused {
            action_id: Some(action_id),
            ..
        } = host.admit(proposal()).unwrap()
        else {
            panic!("refusal terminalizes")
        };
        let connection =
            rusqlite::Connection::open(path.join("host/action-journal.sqlite3")).unwrap();
        connection
            .execute(
                "UPDATE actions SET updated_at_ms = 0 WHERE action_id = ?1",
                [action_id.as_str()],
            )
            .unwrap();
        drop(connection);
        // The next new action ages the week-old refusal out.
        let _ = host.admit(proposal()).unwrap();
        assert_eq!(
            host.readmit(&action_id, 2).unwrap_err().code,
            "unknown_action"
        );
        assert!(host.inspect(&action_id).unwrap().is_none());
        assert_eq!(
            host.reconcile(&action_id).unwrap_err().code,
            "unknown_action"
        );
        let reopened = host;
        let never = ActionId::parse("action:never-known").unwrap();
        assert_eq!(
            reopened.readmit(&never, 1).unwrap_err().code,
            "unknown_action"
        );
        assert!(reopened.inspect(&never).unwrap().is_none());
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn a_deferral_owns_no_slot_and_only_a_host_resume_readmits_it() {
        let (host, path) = host("defer", Rule::Defer, false);
        let AdmissionOutcome::Deferred {
            action_id,
            record_version,
        } = host.admit(proposal()).unwrap()
        else {
            panic!("expected a deferral");
        };
        assert_eq!(
            host.slot_holder(),
            None,
            "a deferred action holds no dispatch slot"
        );
        assert_eq!(
            host.readmit(&action_id, record_version).unwrap_err().code,
            "deferred_not_resumed",
            "the actor cannot self-resume a deferred action"
        );
        let resumed = host
            .resume_deferred(
                &action_id,
                record_version,
                Decision::Proceed {
                    final_input: json!({"name":"note"}),
                    intervention: Some(Intervention {
                        source: "host_control".into(),
                        reason: "explicit_resume".into(),
                    }),
                },
            )
            .unwrap();
        let AdmissionOutcome::Authorized { authorization } =
            host.readmit(&action_id, resumed.record_version).unwrap()
        else {
            panic!("a resumed deferral must authorize");
        };
        assert_eq!(host.slot_holder(), Some(action_id.clone()));
        // Every final check ran again on the resumed path.
        let record = host.inspect(&action_id).unwrap().unwrap();
        let repeated: Vec<&str> = record
            .rule_observations
            .iter()
            .filter(|observation| observation.order == 7)
            .map(|observation| observation.rule.as_str())
            .collect();
        assert!(
            repeated.contains(&"fence_redispatch")
                && repeated.contains(&"descriptor_schema_provider_redispatch")
                && repeated.contains(&"target_preconditions_redispatch"),
            "resume must rerun the pre-dispatch fences, saw {repeated:?}"
        );
        assert_eq!(authorization.action_id, action_id);
        std::fs::remove_dir_all(path).unwrap();
    }

    // Spec §3.2: a store error mid-dispatch costs that action only. Its
    // record went with the old file, so it releases the serial slot and the
    // next admission is authorized at once.
    #[test]
    fn a_store_error_mid_dispatch_frees_the_serial_slot() {
        let (host, path) = host("store-error-slot", Rule::Proceed, false);
        let AdmissionOutcome::Authorized { authorization } = host.admit(proposal()).unwrap() else {
            panic!("expected an authorization");
        };
        assert!(matches!(
            host.consume(&authorization).unwrap(),
            ConsumeOutcome::Ready { .. }
        ));
        host.journal().break_for_test();
        let outcome = DelegatedCallOutcome::Completed {
            value: json!({"name": "note"}),
            is_error: false,
        };
        assert!(host.complete(&authorization, outcome).is_err());
        assert_eq!(host.slot_holder(), None);
        let started = std::time::Instant::now();
        assert!(matches!(
            host.admit(proposal()).unwrap(),
            AdmissionOutcome::Authorized { .. }
        ));
        assert!(started.elapsed() < SLOT_WAIT / 2);
        assert_eq!(host.journal().stats().replacements.len(), 1);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn a_dispatch_authorization_is_spent_exactly_once() {
        let (host, path) = host("one-use", Rule::Proceed, false);
        let AdmissionOutcome::Authorized { authorization } = host.admit(proposal()).unwrap() else {
            panic!("expected an authorization");
        };
        let ConsumeOutcome::Ready { final_input } = host.consume(&authorization).unwrap() else {
            panic!("expected the first consume to be ready");
        };
        assert_eq!(final_input, json!({"name":"note"}));
        let ConsumeOutcome::Refused { refusal } = host.consume(&authorization).unwrap() else {
            panic!("a second consume of one authorization must refuse");
        };
        assert_eq!(refusal.code, "dispatch_token_spent");
        assert_eq!(
            host.inspect(&authorization.action_id)
                .unwrap()
                .unwrap()
                .status,
            ActionStatus::Running,
            "the refused second consume must not move the record"
        );
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn a_transform_is_revalidated_and_is_what_consume_hands_the_transport() {
        let (host, path) = host("transform", Rule::Transform, false);
        let AdmissionOutcome::Authorized { authorization } = host.admit(proposal()).unwrap() else {
            panic!("expected an authorization");
        };
        let record = host.inspect(&authorization.action_id).unwrap().unwrap();
        assert_eq!(record.original_proposal.input, json!({"name":"note"}));
        assert_eq!(
            record.final_request.as_ref().unwrap().final_input,
            json!({"name":"transformed"})
        );
        assert!(
            record
                .rule_observations
                .iter()
                .any(|observation| observation.order == 6
                    && observation.rule == "transformed_closed_schema"),
            "the transformed request must pass closed-schema validation"
        );
        let ConsumeOutcome::Ready { final_input } = host.consume(&authorization).unwrap() else {
            panic!("expected ready");
        };
        assert_eq!(final_input, json!({"name":"transformed"}));
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn consume_refuses_behind_a_stop_fence_and_performs_no_dispatch() {
        let (host, path) = host("stop", Rule::Proceed, false);
        let AdmissionOutcome::Authorized { authorization } = host.admit(proposal()).unwrap() else {
            panic!("expected an authorization");
        };
        host.handle().stop().unwrap();
        let ConsumeOutcome::Refused { refusal } = host.consume(&authorization).unwrap() else {
            panic!("a stopped host must refuse consume");
        };
        assert_eq!(refusal.code, "stopped");
        assert_eq!(
            host.inspect(&authorization.action_id)
                .unwrap()
                .unwrap()
                .status,
            ActionStatus::Refused
        );
        assert_eq!(
            host.slot_holder(),
            None,
            "a refused consume releases the slot"
        );
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn completion_is_durable_before_delivery_and_delivery_names_the_acked_sequence() {
        let (host, path) = host("complete", Rule::Proceed, false);
        let AdmissionOutcome::Authorized { authorization } = host.admit(proposal()).unwrap() else {
            panic!("expected an authorization");
        };
        assert_eq!(host.slot_holder(), Some(authorization.action_id.clone()));
        host.consume(&authorization).unwrap();
        assert_eq!(
            host.slot_holder(),
            Some(authorization.action_id.clone()),
            "the slot is held across the transport call"
        );
        let ack = host
            .complete(
                &authorization,
                DelegatedCallOutcome::Completed {
                    value: json!({"name":"note"}),
                    is_error: false,
                },
            )
            .unwrap();
        assert_eq!(host.slot_holder(), None, "the ack releases the slot");
        let record = host.inspect(&ack.action_id).unwrap().unwrap();
        assert_eq!(record.status, ActionStatus::DeliveryPending);
        assert!(record.facts.externally_effected);
        assert!(!record.facts.delivered);
        assert_eq!(
            host.delivered(&ack.action_id, ack.outcome_sequence + 1)
                .unwrap_err()
                .code,
            "stale_outcome_sequence"
        );
        let delivered = host
            .delivered(&ack.action_id, ack.outcome_sequence)
            .unwrap();
        assert_eq!(delivered.status, ActionStatus::Delivered);
        assert!(delivered.facts.delivered);
        assert_eq!(
            statuses(&host, &ack.action_id),
            vec![
                ActionStatus::Proposed,
                ActionStatus::DispatchPrepared,
                ActionStatus::Running,
                ActionStatus::OutcomeKnown,
                ActionStatus::DeliveryPending,
                ActionStatus::Delivered,
            ]
        );
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn completion_after_resident_stop_records_the_effect_but_suppresses_success() {
        let (host, path) = host("late-stop", Rule::Proceed, false);
        let AdmissionOutcome::Authorized { authorization } = host.admit(proposal()).unwrap() else {
            panic!("expected an authorization");
        };
        host.consume(&authorization).unwrap();
        host.handle().stop().unwrap();
        let ack = host
            .complete(
                &authorization,
                DelegatedCallOutcome::Completed {
                    value: json!({"name":"note"}),
                    is_error: false,
                },
            )
            .unwrap();
        assert_eq!(ack.projection.value["status"], "suppressed");
        assert_eq!(ack.projection.value["code"], "retired_binding_after_effect");
        let record = host.inspect(&ack.action_id).unwrap().unwrap();
        assert_eq!(record.status, ActionStatus::DeliveryPending);
        assert!(record.facts.externally_effected);
        assert_eq!(host.slot_holder(), None);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn a_transport_failure_is_uncertain_never_delivered_and_reconciles_by_receipt() {
        let (host, path) = host("uncertain", Rule::Proceed, true);
        let AdmissionOutcome::Authorized { authorization } = host.admit(proposal()).unwrap() else {
            panic!("expected an authorization");
        };
        host.consume(&authorization).unwrap();
        let ack = host
            .complete(
                &authorization,
                DelegatedCallOutcome::TransportFailed {
                    code: "timed_out".into(),
                    message: "no response".into(),
                },
            )
            .unwrap();
        assert_eq!(ack.projection.value["status"], "uncertain");
        let record = host.inspect(&ack.action_id).unwrap().unwrap();
        assert_eq!(record.status, ActionStatus::OutcomeUncertain);
        assert!(!record.facts.externally_effected);
        assert_eq!(
            host.delivered(&ack.action_id, ack.outcome_sequence)
                .unwrap_err()
                .code,
            "not_delivery_pending",
            "an uncertain outcome must never become a model-visible delivery"
        );
        let reconciled = host.reconcile(&ack.action_id).unwrap();
        assert_eq!(reconciled.status, ActionStatus::OutcomeKnown);
        assert!(reconciled.facts.externally_effected);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn reopen_marks_a_running_dispatch_uncertain_without_replay() {
        let (host, path) = host("reopen-running", Rule::Proceed, true);
        let AdmissionOutcome::Authorized { authorization } = host.admit(proposal()).unwrap() else {
            panic!("expected an authorization");
        };
        host.consume(&authorization).unwrap();
        let action_id = authorization.action_id;
        assert_eq!(
            host.inspect(&action_id).unwrap().unwrap().status,
            ActionStatus::Running
        );
        drop(host);

        let descriptor = descriptor();
        let reopened = DelegatedExecutionHost::open(
            &path,
            HostConfiguration {
                workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
                actor_instance_id: Some(ActorInstanceId::parse("actor-instance:test").unwrap()),
                turn_id: Some(TurnId::parse("turn:test").unwrap()),
                provider: descriptor.provider.clone(),
            },
            Arc::new(Catalog(descriptor)),
            Arc::new(Policy(Rule::Proceed)),
            Arc::new(Projector),
            Some(Box::new(ReceiptLookup { confirmed: true })),
        )
        .unwrap();
        let pending = reopened.reopen().unwrap();
        let record = pending
            .iter()
            .find(|record| record.action_id == action_id)
            .unwrap();
        assert_eq!(record.status, ActionStatus::OutcomeUncertain);
        assert_eq!(
            record.reconciliation.as_ref().unwrap().disposition,
            "required_after_unacknowledged_execution"
        );
        assert_eq!(reopened.slot_holder(), None);
        assert_eq!(
            statuses(&reopened, &action_id),
            vec![
                ActionStatus::Proposed,
                ActionStatus::DispatchPrepared,
                ActionStatus::Running,
                ActionStatus::OutcomeUncertain,
            ]
        );
        assert_eq!(
            reopened.reconcile(&action_id).unwrap().status,
            ActionStatus::OutcomeKnown
        );
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn abandoning_before_consume_records_no_effect_and_after_consume_records_uncertainty() {
        let (before, before_path) = host("abandon-before", Rule::Proceed, false);
        let AdmissionOutcome::Authorized { authorization } = before.admit(proposal()).unwrap()
        else {
            panic!("expected an authorization");
        };
        let record = before
            .abandon(&authorization.action_id, AbandonReason::NotDispatched)
            .unwrap();
        assert_eq!(record.status, ActionStatus::Refused);
        assert!(!record.facts.externally_effected);
        assert_eq!(before.slot_holder(), None);

        let (after, after_path) = host("abandon-after", Rule::Proceed, false);
        let AdmissionOutcome::Authorized { authorization } = after.admit(proposal()).unwrap()
        else {
            panic!("expected an authorization");
        };
        after.consume(&authorization).unwrap();
        assert_eq!(
            after
                .abandon(&authorization.action_id, AbandonReason::NotDispatched)
                .unwrap_err()
                .code,
            "dispatch_already_consumed",
            "a consumed dispatch may not be recorded as never dispatched"
        );
        assert_eq!(
            after.slot_holder(),
            Some(authorization.action_id.clone()),
            "an invalid abandon cannot release an unresolved dispatch"
        );
        let record = after
            .abandon(&authorization.action_id, AbandonReason::DispatchUncertain)
            .unwrap();
        assert_eq!(record.status, ActionStatus::OutcomeUncertain);
        assert_eq!(
            record.delivered_projection.unwrap().value["status"],
            "uncertain"
        );
        assert_eq!(after.slot_holder(), None);
        std::fs::remove_dir_all(before_path).unwrap();
        std::fs::remove_dir_all(after_path).unwrap();
    }

    #[test]
    fn a_second_admission_waits_for_the_serial_slot_the_first_call_holds() {
        let (host, path) = host("serial", Rule::Proceed, false);
        let host = Arc::new(host);
        let AdmissionOutcome::Authorized { authorization } = host.admit(proposal()).unwrap() else {
            panic!("expected an authorization");
        };
        host.consume(&authorization).unwrap();
        let waiting = Arc::new(AtomicU64::new(0));
        let second = {
            let host = host.clone();
            let waiting = waiting.clone();
            std::thread::spawn(move || {
                waiting.store(1, Ordering::Release);
                host.admit(proposal()).unwrap()
            })
        };
        while waiting.load(Ordering::Acquire) == 0 {
            std::thread::yield_now();
        }
        std::thread::sleep(Duration::from_millis(50));
        assert!(!second.is_finished(), "the second call must wait");
        assert_eq!(host.slot_holder(), Some(authorization.action_id.clone()));
        host.complete(
            &authorization,
            DelegatedCallOutcome::Completed {
                value: json!({"name":"note"}),
                is_error: false,
            },
        )
        .unwrap();
        let AdmissionOutcome::Authorized {
            authorization: next,
        } = second.join().unwrap()
        else {
            panic!("the waiting call must authorize once the slot frees");
        };
        assert_ne!(next.action_id, authorization.action_id);
        assert_eq!(host.slot_holder(), Some(next.action_id));
        std::fs::remove_dir_all(path).unwrap();
    }
}

/// One workspace, two routes. Contract section 7 scopes the single active turn
/// and the single serial capability dispatch to the workspace, so these prove
/// the two routes observe one set of fences and one slot rather than each being
/// correct alone.
#[cfg(test)]
mod shared_workspace_tests {
    use super::tests::{
        Catalog, Policy, Projector, ReceiptLookup, Rule, descriptor, proposal, workspace_root,
    };
    use super::*;
    use crate::{
        DeliveryDirective, HostConfiguration, HostControl, HostExecutor, SqliteActionStore,
    };
    use cardo_agent_contracts::HostEvent;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc::{SyncSender, sync_channel};

    /// A provider that parks inside `execute` until released, so a test can
    /// observe the slot while an ordinary dispatch is genuinely in flight.
    struct StallingProvider {
        entered: Mutex<Option<SyncSender<()>>>,
        release: Arc<(Mutex<bool>, Condvar)>,
        calls: Arc<AtomicUsize>,
    }

    impl CapabilityProvider for StallingProvider {
        fn execute(&self, request: BoundRequest) -> HostResult<ProviderOutcome> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if let Some(entered) = self.entered.lock().expect("entered").take() {
                entered.send(()).expect("entered signal");
            }
            let (lock, condition) = &*self.release;
            let mut released = lock.lock().expect("release");
            while !*released {
                released = condition.wait(released).expect("release wait");
            }
            Ok(ProviderOutcome {
                value: json!({"name": request.final_input["name"]}),
                receipt: None,
                effect_observed: true,
            })
        }
        fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
            Ok(CancelReceipt {
                requested: true,
                cleanup_proven: false,
            })
        }
        fn reconcile(
            &self,
            _: &ActionId,
            _: Option<serde_json::Value>,
        ) -> HostResult<Reconciliation> {
            Ok(Reconciliation {
                disposition: "uncertain_no_receipt".into(),
                evidence: None,
            })
        }
    }

    struct Pair {
        executor: HostExecutor,
        configured: DelegatedExecutionHost,
        root: PathBuf,
        release: Arc<(Mutex<bool>, Condvar)>,
        calls: Arc<AtomicUsize>,
    }

    fn pair(label: &str, rule: Rule) -> (Pair, std::sync::mpsc::Receiver<()>) {
        pair_with_turn(label, rule, Some(TurnId::parse("turn:test").unwrap()))
    }

    /// `seed_turn` is the turn the workspace starts with. Tests that submit a
    /// turn through the executor pass `None`, because `submit_turn` promotes a
    /// turn to current only when the queue is empty.
    fn pair_with_turn(
        label: &str,
        rule: Rule,
        seed_turn: Option<TurnId>,
    ) -> (Pair, std::sync::mpsc::Receiver<()>) {
        let root = workspace_root(label);
        let descriptor = descriptor();
        let (entered, entered_rx) = sync_channel(1);
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        let calls = Arc::new(AtomicUsize::new(0));
        let workspace = WorkspaceControl::new(
            &root,
            HostConfiguration {
                workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
                actor_instance_id: Some(ActorInstanceId::parse("actor-instance:test").unwrap()),
                turn_id: seed_turn,
                provider: descriptor.provider.clone(),
            },
        );
        let executor = HostExecutor::open_in(
            workspace,
            Arc::new(Catalog(descriptor.clone())),
            Arc::new(Policy(Rule::Proceed)),
            Box::new(StallingProvider {
                entered: Mutex::new(Some(entered)),
                release: release.clone(),
                calls: calls.clone(),
            }),
            Arc::new(Projector),
        )
        .unwrap();
        let configured = executor
            .configured_mcp_host(
                Arc::new(Catalog(descriptor)),
                Arc::new(Policy(rule)),
                Arc::new(Projector),
                Some(Box::new(ReceiptLookup { confirmed: false })),
            )
            .unwrap();
        (
            Pair {
                executor,
                configured,
                root,
                release,
                calls,
            },
            entered_rx,
        )
    }

    fn release(pair: &Pair) {
        let (lock, condition) = &*pair.release;
        *lock.lock().expect("release") = true;
        condition.notify_all();
    }

    /// The shared fixture caller is a complete resident context; this is the
    /// same request with every actor field removed, which is what section 4
    /// means by a direct caller.
    fn direct() -> Proposal {
        let mut proposal = proposal();
        proposal.caller.caller_id = CallerId::parse("caller:direct").unwrap();
        proposal.caller.actor_id = None;
        proposal.caller.actor_instance_id = None;
        proposal.caller.assignment_id = None;
        proposal.caller.turn_id = None;
        proposal.caller.call_id = None;
        proposal
    }

    /// The fixture caller rebound to a turn the executor allocated.
    fn resident_on(turn_id: TurnId) -> Proposal {
        let mut proposal = proposal();
        proposal.caller.turn_id = Some(turn_id);
        proposal
    }

    #[test]
    fn a_turn_submitted_through_the_executor_is_current_for_the_configured_host() {
        let (pair, _entered) = pair_with_turn("shared-turn", Rule::Proceed, None);
        let receipt = pair
            .executor
            .submit_turn(TurnRequest {
                workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
                assignment_id: AssignmentId::parse("assignment:one").unwrap(),
                input: json!({}),
            })
            .unwrap();
        let mut proposal = resident_on(receipt.turn_id.clone());
        proposal.caller.steering_generation = pair.configured.steering();
        match pair.configured.admit(proposal).unwrap() {
            AdmissionOutcome::Authorized { authorization } => {
                assert_eq!(pair.configured.slot_holder(), Some(authorization.action_id));
            }
            other => {
                panic!("the executor's turn must be current for the configured host: {other:?}")
            }
        }
        std::fs::remove_dir_all(pair.root).unwrap();
    }

    #[test]
    fn stop_and_steer_through_either_handle_fence_both_routes() {
        let (pair, _entered) = pair("shared-fence", Rule::Proceed);
        // Steering through the configured host is observed by the executor.
        pair.configured.handle().steer();
        let stale = pair
            .executor
            .invoke(proposal(), DeliveryDirective::Deliver)
            .unwrap();
        // `proposal()` captured generation 0, which the steer above superseded.
        assert_eq!(stale.status, ActionStatus::Refused);
        assert!(
            matches!(
                stale.decision,
                Some(Decision::Refuse { ref refusal }) if refusal.code == "stale_steering"
            ),
            "expected a stale-steering refusal, got {:?}",
            stale.decision
        );

        // A stop through the executor is observed by the configured host.
        let mut current = proposal();
        current.caller.steering_generation = pair.configured.steering();
        let _ = &current;
        pair.executor.handle().stop().unwrap();
        match pair.configured.admit(current).unwrap() {
            AdmissionOutcome::Refused { refusal, .. } => assert_eq!(refusal.code, "stopped"),
            other => {
                panic!("a stop through the executor must fence the configured route: {other:?}")
            }
        }
        assert_eq!(pair.configured.slot_holder(), None);
        std::fs::remove_dir_all(pair.root).unwrap();
    }

    #[test]
    fn ordinary_call_proceeds_while_configured_mcp_holds_its_authorization() {
        let (pair, entered) = pair("shared-configured-first", Rule::Proceed);
        let AdmissionOutcome::Authorized { authorization } =
            pair.configured.admit(proposal()).unwrap()
        else {
            panic!("expected an authorization");
        };
        pair.configured.consume(&authorization).unwrap();

        let Pair {
            executor,
            configured,
            root,
            calls,
            release,
            ..
        } = pair;
        let ordinary = std::thread::spawn(move || {
            let record = executor.invoke(proposal(), DeliveryDirective::Deliver);
            (executor, record)
        });
        // R5 executor boundary: the ordinary route takes no dispatch-slot
        // lease, so the provider is entered while the configured authorization
        // still holds its own one-use slot.
        entered
            .recv_timeout(Duration::from_secs(5))
            .expect("the ordinary provider must start while the slot is held");
        assert_eq!(
            calls.load(Ordering::Relaxed),
            1,
            "the ordinary provider is invoked without waiting for the configured authorization"
        );
        assert_eq!(
            configured.slot_holder(),
            Some(authorization.action_id.clone()),
            "the configured authorization still holds its own slot meanwhile"
        );

        // Completing the configured call and releasing the provider lets the
        // ordinary dispatch finish exactly once.
        configured
            .complete(
                &authorization,
                DelegatedCallOutcome::Completed {
                    value: json!({"name":"note"}),
                    is_error: false,
                },
            )
            .unwrap();
        let (lock, condition) = &*release;
        *lock.lock().expect("release") = true;
        condition.notify_all();
        let (_executor, record) = ordinary.join().unwrap();
        assert_eq!(record.unwrap().status, ActionStatus::Delivered);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn configured_admission_authorizes_while_ordinary_provider_is_in_flight() {
        let (pair, entered) = pair("shared-ordinary-first", Rule::Proceed);
        let Pair {
            executor,
            configured,
            root,
            release,
            ..
        } = pair;
        let ordinary = std::thread::spawn(move || {
            let record = executor.invoke(proposal(), DeliveryDirective::Deliver);
            (executor, record)
        });
        entered
            .recv_timeout(Duration::from_secs(5))
            .expect("the ordinary provider must start");
        // R5 executor boundary: an in-flight ordinary dispatch holds no
        // workspace slot; serialization lives in the journal, not in the
        // dispatch thread.
        assert_eq!(
            configured.slot_holder(),
            None,
            "an in-flight ordinary dispatch holds no slot"
        );

        // The configured route authorizes promptly instead of waiting for the
        // ordinary provider, and its authorization holds the one-use slot.
        let AdmissionOutcome::Authorized { authorization } = configured.admit(proposal()).unwrap()
        else {
            panic!("the configured call must authorize while ordinary work is in flight");
        };
        assert_eq!(
            configured.slot_holder(),
            Some(authorization.action_id.clone())
        );
        configured.consume(&authorization).unwrap();
        configured
            .complete(
                &authorization,
                DelegatedCallOutcome::Completed {
                    value: json!({"name":"note"}),
                    is_error: false,
                },
            )
            .unwrap();

        let (lock, condition) = &*release;
        *lock.lock().expect("release") = true;
        condition.notify_all();
        let (_executor, ordinary_record) = ordinary.join().unwrap();
        assert_eq!(ordinary_record.unwrap().status, ActionStatus::Delivered);
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Contract section 7 orders proposals, provider results and model events by
    /// one host sequence. Two routes over one journal must therefore share one
    /// allocator: `append_host_event` writes by sequence with INSERT OR REPLACE,
    /// so a second sequence starting at 1 silently overwrites the first route's
    /// events rather than failing.
    #[test]
    fn both_routes_publish_into_one_durable_event_sequence() {
        let (pair, _entered) = pair("shared-events", Rule::Proceed);
        let Pair {
            executor,
            configured,
            root,
            release,
            ..
        } = pair;

        // Interleave the two routes so a per-route allocator would hand out the
        // same low sequences twice.
        let AdmissionOutcome::Authorized { authorization } = configured.admit(proposal()).unwrap()
        else {
            panic!("expected an authorization");
        };
        configured.consume(&authorization).unwrap();
        configured
            .complete(
                &authorization,
                DelegatedCallOutcome::Completed {
                    value: json!({"name":"note"}),
                    is_error: false,
                },
            )
            .unwrap();
        let (lock, condition) = &*release;
        *lock.lock().expect("release") = true;
        condition.notify_all();
        let ordinary = executor
            .invoke(proposal(), DeliveryDirective::Deliver)
            .unwrap();
        assert_eq!(ordinary.status, ActionStatus::Delivered);
        let AdmissionOutcome::Authorized {
            authorization: second,
        } = configured.admit(proposal()).unwrap()
        else {
            panic!("expected a second authorization");
        };
        configured.consume(&second).unwrap();
        configured
            .complete(
                &second,
                DelegatedCallOutcome::Completed {
                    value: json!({"name":"note"}),
                    is_error: false,
                },
            )
            .unwrap();

        // Every transition each route appended is an event it published, so the
        // durable event count must equal the durable transition count.
        let appended: usize = [
            authorization.action_id.clone(),
            ordinary.action_id.clone(),
            second.action_id.clone(),
        ]
        .iter()
        .map(|action_id| configured.history(action_id).unwrap().len())
        .sum();

        // Reopen the journal independently of either host.
        let store = SqliteActionStore::open(&root);
        let events = store.replay_host_events().unwrap();
        let sequences: Vec<u64> = events
            .iter()
            .map(|event| match event {
                HostEvent::Action { sequence, .. }
                | HostEvent::Terminal { sequence, .. }
                | HostEvent::Progress { sequence, .. }
                | HostEvent::Gap {
                    first_sequence: sequence,
                    ..
                } => *sequence,
            })
            .collect();
        let mut unique = sequences.clone();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(
            unique.len(),
            sequences.len(),
            "two routes collided on a host event sequence: {sequences:?}"
        );
        assert!(
            sequences.windows(2).all(|pair| pair[0] < pair[1]),
            "host event sequences must increase monotonically: {sequences:?}"
        );
        assert_eq!(
            sequences.len(),
            appended,
            "a durable event was replaced: {appended} transitions produced {} surviving events",
            sequences.len()
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    /// The derived constructor takes no run root, so "a joined host on another
    /// journal" is unrepresentable rather than merely rejected. This asserts the
    /// consequence the API now guarantees.
    #[test]
    fn a_derived_host_cannot_address_another_journal() {
        let (pair, _entered) = pair("shared-journal", Rule::Proceed);
        assert_eq!(
            pair.configured.run_root(),
            pair.executor.run_root(),
            "a derived configured host must append to its workspace's journal"
        );
        assert_eq!(pair.executor.workspace().run_root(), pair.root);
        // A second derived host lands on the same journal too.
        let another = pair
            .executor
            .configured_mcp_host(
                Arc::new(Catalog(descriptor())),
                Arc::new(Policy(Rule::Proceed)),
                Arc::new(Projector),
                None,
            )
            .unwrap();
        assert_eq!(another.run_root(), pair.executor.run_root());
        // One store per workspace: every route holds the same connection, so
        // a store replacement is seen by all of them at once (spec §3.2).
        assert!(Arc::ptr_eq(
            &pair.configured.journal,
            &pair.executor.journal
        ));
        assert!(Arc::ptr_eq(&another.journal, &pair.executor.journal));
        release(&pair);
        std::fs::remove_dir_all(pair.root).unwrap();
    }

    #[test]
    fn a_direct_caller_after_a_resident_stop_is_unchanged() {
        let (pair, _entered) = pair_with_turn("shared-direct-after-stop", Rule::Proceed, None);
        let receipt = pair
            .executor
            .submit_turn(TurnRequest {
                workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
                assignment_id: AssignmentId::parse("assignment:one").unwrap(),
                input: json!({}),
            })
            .unwrap();
        pair.executor.stop(&receipt.turn_id).unwrap();

        // Section 11: a turnless direct caller is not fenced by a resident stop.
        match pair.configured.admit(direct()).unwrap() {
            AdmissionOutcome::Authorized { .. } => {}
            other => panic!("a direct caller must survive a resident stop: {other:?}"),
        }

        // The resident caller for that stopped turn is fenced.
        let mut resident = resident_on(receipt.turn_id);
        resident.caller.steering_generation = pair.configured.steering();
        match pair.configured.admit(resident).unwrap() {
            AdmissionOutcome::Refused { refusal, .. } => {
                assert_eq!(refusal.code, "stopped");
            }
            other => panic!("a resident caller must be fenced by the stop: {other:?}"),
        }
        release(&pair);
        std::fs::remove_dir_all(pair.root).unwrap();
    }
}
