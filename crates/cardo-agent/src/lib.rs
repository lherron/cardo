//! Neutral capability admission, durable execution, delivery, and controls.

mod configured_mcp;
mod events;
mod journal;
mod rules;
mod schema;
pub mod wire;

pub use configured_mcp::{DelegatedExecutionHost, WorkspaceControl};
pub use events::{EventBus, EventSubscription};
pub use journal::SqliteActionStore;

use cardo_agent_contracts::*;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TryRecvError, TrySendError, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostFoundationStatus {
    pub service_boundary: &'static str,
    pub actor_state: &'static str,
    pub serial_dispatch: bool,
    pub implementation: &'static str,
    pub command_capacity: usize,
    pub subscriber_capacity: usize,
    pub action_capacity: u64,
}

pub fn foundation_status() -> HostFoundationStatus {
    HostFoundationStatus {
        service_boundary: "arris-agent-host",
        actor_state: "optional",
        serial_dispatch: true,
        implementation: "host-capability-execution-v1",
        command_capacity: HOST_COMMAND_CAPACITY,
        subscriber_capacity: SUBSCRIBER_EVENT_CAPACITY,
        action_capacity: ACTION_RETENTION_LIMIT,
    }
}

#[derive(Debug, Clone)]
pub struct HostConfiguration {
    pub workspace_id: WorkspaceId,
    pub actor_instance_id: Option<ActorInstanceId>,
    pub turn_id: Option<TurnId>,
    pub provider: ProviderBinding,
}

#[derive(Debug)]
struct ControlState {
    workspace_id: WorkspaceId,
    actor_instance_id: Mutex<Option<ActorInstanceId>>,
    turn_id: Mutex<Option<TurnId>>,
    turn_queue: Mutex<VecDeque<TurnReceipt>>,
    terminal_turns: Mutex<Vec<TurnReceipt>>,
    provider: Mutex<ProviderBinding>,
    /// Bindings of routes composed BESIDE the primary provider.
    ///
    /// The primary binding tracks the primary provider's generation -- for the
    /// Arris route, the kernel epoch. A host-owned route composed next to it
    /// never depended on that epoch, so letting the primary binding decide its
    /// currency would retire a working route the moment the kernel restarted.
    /// Each co-composed route answers for its own binding instead.
    co_providers: Mutex<Vec<ProviderBinding>>,
    steering: AtomicU64,
    stopped: AtomicBool,
    accepted_controls: AtomicU64,
}

impl ControlState {
    /// Whether a descriptor's binding is one this workspace currently executes.
    pub(crate) fn binding_is_current(&self, binding: &ProviderBinding) -> bool {
        *self.provider.lock().expect("provider mutex") == *binding
            || self
                .co_providers
                .lock()
                .expect("co-provider mutex")
                .contains(binding)
    }
}

#[derive(Clone)]
pub struct HostHandle {
    run_root: PathBuf,
    state: Arc<ControlState>,
}

impl HostHandle {
    pub fn inspect_action(&self, action_id: &ActionId) -> HostResult<Option<ActionRecord>> {
        self.state.accepted_controls.fetch_add(1, Ordering::Relaxed);
        let journal = SqliteActionStore::open(&self.run_root)?;
        if let Some(record) = journal.inspect(action_id)? {
            return Ok(Some(record));
        }
        if let Some(retired) = journal.retired(action_id)? {
            return Err(retired_terminal_error(action_id, retired.status));
        }
        Ok(None)
    }

    /// Read the compact durable fact for a terminal action that was retired.
    pub fn inspect_retired_action(
        &self,
        action_id: &ActionId,
    ) -> HostResult<Option<RetiredActionRecord>> {
        self.state.accepted_controls.fetch_add(1, Ordering::Relaxed);
        SqliteActionStore::open(&self.run_root)?.retired(action_id)
    }

    pub fn inspect_pending(&self) -> HostResult<Vec<ActionRecord>> {
        self.state.accepted_controls.fetch_add(1, Ordering::Relaxed);
        SqliteActionStore::open(&self.run_root)?.list_pending()
    }

    pub fn stop(&self) -> HostResult<()> {
        self.state.stopped.store(true, Ordering::Release);
        self.state.steering.fetch_add(1, Ordering::AcqRel);
        self.state.accepted_controls.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    pub fn steer(&self) -> SteeringGeneration {
        self.state.accepted_controls.fetch_add(1, Ordering::Relaxed);
        SteeringGeneration(self.state.steering.fetch_add(1, Ordering::AcqRel) + 1)
    }

    pub fn resume_admission(&self) {
        self.state.stopped.store(false, Ordering::Release);
    }

    pub fn retire_instance(&self, replacement: Option<ActorInstanceId>) {
        *self
            .state
            .actor_instance_id
            .lock()
            .expect("actor instance mutex") = replacement;
        self.state.steering.fetch_add(1, Ordering::AcqRel);
    }

    pub fn replace_provider_binding(&self, binding: ProviderBinding) {
        *self.state.provider.lock().expect("provider mutex") = binding;
    }

    pub fn accepted_control_count(&self) -> u64 {
        self.state.accepted_controls.load(Ordering::Relaxed)
    }

    /// Snapshot the generation a newly-starting caller must capture. Existing
    /// proposals retain their older value and remain fenced after stop/steer.
    pub fn current_steering_generation(&self) -> SteeringGeneration {
        SteeringGeneration(self.state.steering.load(Ordering::Acquire))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryDirective {
    Deliver,
    Fail(String),
    CrashAfterProvider,
    /// Leave a projected outcome `DeliveryPending` with no delivery attempt:
    /// the declared recipient acknowledges receipt later (`delivered`, spec
    /// §3.4). The effect wire uses this.
    Await,
}

/// Contract 6.1 keeps committed, saved, and externally effected as separate
/// facts; the descriptor declares which one an effect establishes.
pub(crate) fn record_effect_fact(facts: &mut ActionFacts, effect_kind: EffectKind) {
    match effect_kind {
        EffectKind::NativeMutation => facts.committed = true,
        EffectKind::NativeSave => facts.saved = true,
        EffectKind::ExternalEffect => facts.externally_effected = true,
        EffectKind::Read => {}
    }
}

/// The projection for an `OutcomeKnown` record whose provider bytes were
/// omitted over the capture limit: the effect is known, its output is not.
fn capture_omitted_projection() -> DeliveredProjection {
    DeliveredProjection {
        value: json!({"status":"effect_known_capture_omitted", "code":"capture_omitted",
                      "message":"the provider output exceeded the capture limit and was not retained"}),
        capture_id: None,
        truncated: false,
    }
}

/// The executor boundary (R5): provider execution never occupies the dispatch
/// thread. `invoke` runs the full admission-to-resolution pipeline on its
/// calling thread, while `start_host_service` runs each queued command on its
/// own worker thread. Independent providers therefore execute concurrently;
/// the journal mutex serializes every durable append, the per-action version
/// chain keeps each lifecycle ordered, and control paths (stop/steer/inspect)
/// never wait for a provider. Every method takes `&self` so no caller holds
/// an exclusive borrow across provider work.
pub struct HostExecutor {
    catalog: Arc<dyn CapabilityCatalog>,
    admission: Arc<dyn Admission>,
    provider: Arc<dyn CapabilityProvider>,
    projector: Arc<dyn ResultProjector>,
    journal: Mutex<SqliteActionStore>,
    state: Arc<ControlState>,
    slot: Arc<configured_mcp::SlotGate>,
    events: Arc<Mutex<EventBus>>,
}

impl HostExecutor {
    /// An executor that owns a fresh workspace.
    pub fn open(
        run_root: impl AsRef<Path>,
        configuration: HostConfiguration,
        catalog: Arc<dyn CapabilityCatalog>,
        admission: Arc<dyn Admission>,
        provider: Box<dyn CapabilityProvider>,
        projector: Arc<dyn ResultProjector>,
    ) -> HostResult<Self> {
        Self::open_in(
            WorkspaceControl::new(run_root, configuration),
            catalog,
            admission,
            provider,
            projector,
        )
    }

    /// An executor joined to an existing workspace. Shares the same body as
    /// `open`, so the two constructions cannot drift.
    pub fn open_in(
        workspace: WorkspaceControl,
        catalog: Arc<dyn CapabilityCatalog>,
        admission: Arc<dyn Admission>,
        provider: Box<dyn CapabilityProvider>,
        projector: Arc<dyn ResultProjector>,
    ) -> HostResult<Self> {
        let journal = SqliteActionStore::open(&workspace.run_root)?;
        Ok(Self {
            catalog,
            admission,
            provider: provider.into(),
            projector,
            journal: Mutex::new(journal),
            state: workspace.state,
            slot: workspace.slot,
            events: workspace.events,
        })
    }

    /// Registers a route composed beside the primary provider, so its
    /// descriptors are admitted and its results delivered under their own
    /// binding rather than the primary one's generation.
    ///
    /// Composition-time only: it names what this workspace executes, and grants
    /// no authority a descriptor does not already carry.
    pub fn register_co_provider(&self, binding: ProviderBinding) {
        let mut co_providers = self.state.co_providers.lock().expect("co-provider mutex");
        if !co_providers.contains(&binding) {
            co_providers.push(binding);
        }
    }

    /// The workspace this executor belongs to, for joining another route to it.
    pub fn workspace(&self) -> WorkspaceControl {
        WorkspaceControl {
            run_root: self.run_root(),
            state: self.state.clone(),
            slot: self.slot.clone(),
            events: self.events.clone(),
        }
    }

    /// The run directory whose action journal this executor appends to.
    pub fn run_root(&self) -> PathBuf {
        self.journal
            .lock()
            .expect("journal mutex")
            .path()
            .parent()
            .and_then(Path::parent)
            .unwrap_or(Path::new("."))
            .to_path_buf()
    }

    /// A configured-MCP host on this executor's workspace: one set of fences,
    /// one active turn, one serial dispatch slot across both routes.
    /// There is deliberately no run-root parameter: a derived host appends to
    /// this workspace's journal or it does not exist.
    pub fn configured_mcp_host(
        &self,
        catalog: Arc<dyn CapabilityCatalog>,
        admission: Arc<dyn Admission>,
        projector: Arc<dyn ResultProjector>,
        reconciler: Option<Box<dyn CapabilityProvider + Send>>,
    ) -> HostResult<DelegatedExecutionHost> {
        DelegatedExecutionHost::open_in(self.workspace(), catalog, admission, projector, reconciler)
    }

    pub fn handle(&self) -> HostHandle {
        let run_root = self
            .journal
            .lock()
            .expect("journal mutex")
            .path()
            .parent()
            .and_then(Path::parent)
            .unwrap_or(Path::new("."))
            .to_path_buf();
        HostHandle {
            run_root,
            state: self.state.clone(),
        }
    }

    /// Read the latest journal entry for one action. The journal mutex
    /// serializes this with concurrent appends; it never blocks on a provider.
    pub fn inspect_ledger(&self, action_id: &ActionId) -> HostResult<Option<ActionRecord>> {
        let journal = self.journal.lock().expect("journal mutex");
        if let Some(record) = journal.inspect(action_id)? {
            return Ok(Some(record));
        }
        if let Some(retired) = journal.retired(action_id)? {
            return Err(retired_terminal_error(action_id, retired.status));
        }
        Ok(None)
    }

    /// Read a compact retired-terminal record without making it live again.
    pub fn inspect_retired_action(
        &self,
        action_id: &ActionId,
    ) -> HostResult<Option<RetiredActionRecord>> {
        self.journal
            .lock()
            .expect("journal mutex")
            .retired(action_id)
    }

    /// Read one action's durable history, oldest first.
    pub fn ledger_history(&self, action_id: &ActionId) -> HostResult<Vec<ActionRecord>> {
        self.journal
            .lock()
            .expect("journal mutex")
            .history(action_id)
    }

    /// The journal's storage pragmas, for evidence that the installed surface
    /// keeps WAL journaling and full synchronous durability.
    pub fn ledger_pragmas(&self) -> HostResult<(String, u32)> {
        self.journal.lock().expect("journal mutex").pragmas()
    }
    /// The workspace's single host-event sequence. Every route publishes
    /// through this one bus, so durable sequences cannot collide in the shared
    /// journal.
    pub fn events(&self) -> Arc<Mutex<EventBus>> {
        self.events.clone()
    }

    pub fn invoke(
        &self,
        proposal: Proposal,
        delivery: DeliveryDirective,
    ) -> HostResult<ActionRecord> {
        self.invoke_correlated(proposal, None, delivery)
    }

    /// `invoke`, recording the caller's correlation in the same transaction
    /// as the `Proposed` append. A correlation another live action holds
    /// refuses `correlation_conflict` before anything is admitted.
    pub fn invoke_correlated(
        &self,
        proposal: Proposal,
        correlation: Option<Correlation>,
        delivery: DeliveryDirective,
    ) -> HostResult<ActionRecord> {
        let action_id = fresh_action_id()?;
        let timestamp = now_ms();
        let record = ActionRecord {
            action_id,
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
        let record = self.persist(record)?;
        self.decide_and_dispatch(record, None, delivery)
    }

    pub fn resume_deferred_with(
        &self,
        action_id: &ActionId,
        expected_record_version: u64,
        decision: Decision,
        delivery: DeliveryDirective,
    ) -> HostResult<ActionRecord> {
        let record = self
            .journal
            .lock()
            .expect("journal mutex")
            .inspect(action_id)?
            .ok_or_else(|| HostError::new("unknown_action", action_id.as_str()))?;
        if record.status != ActionStatus::Deferred
            || record.record_version != expected_record_version
        {
            return Err(HostError::new(
                "stale_action_record",
                "deferred action/version no longer current",
            ));
        }
        self.decide_and_dispatch(record, Some(decision), delivery)
    }

    pub fn retry_delivery_with(
        &self,
        action_id: &ActionId,
        delivery: DeliveryDirective,
    ) -> HostResult<ActionRecord> {
        match delivery {
            DeliveryDirective::Deliver => self.retry_delivery_cycle(action_id, |_| Ok(())),
            DeliveryDirective::Fail(message) => self.retry_delivery_cycle(action_id, |_| {
                Err(HostError::new("delivery_failed", message.clone()))
            }),
            DeliveryDirective::CrashAfterProvider | DeliveryDirective::Await => {
                Err(HostError::new(
                    "invalid_delivery_directive",
                    "redelivery needs a delivery outcome",
                ))
            }
        }
    }

    pub fn retry_delivery_cycle<F>(
        &self,
        action_id: &ActionId,
        mut deliver: F,
    ) -> HostResult<ActionRecord>
    where
        F: FnMut(&DeliveredProjection) -> HostResult<()>,
    {
        let journal = self.journal.lock().expect("journal mutex");
        let mut record = require_live(&journal, action_id)?;
        drop(journal);
        if record.status != ActionStatus::DeliveryPending {
            return Err(HostError::new(
                "not_delivery_pending",
                "delivery retry cannot re-enter dispatch",
            ));
        }
        let projection = record.delivered_projection.clone().ok_or_else(|| {
            HostError::new(
                "missing_projection",
                "delivery pending record has no projection",
            )
        })?;
        for (index, delay_ms) in DELIVERY_RETRY_DELAYS_MS.into_iter().enumerate() {
            thread::sleep(Duration::from_millis(delay_ms));
            let error = deliver(&projection).err().map(|error| error.message);
            record.delivery_attempts.push(DeliveryAttempt {
                attempt: record.delivery_attempts.len() as u8 + 1,
                timestamp_ms: now_ms(),
                scheduled_delay_ms: Some(delay_ms),
                error: error.clone(),
            });
            if error.is_none() {
                record.facts.delivered = true;
                return self.transition(record, ActionStatus::Delivered);
            }
            record = self.transition(record, ActionStatus::DeliveryPending)?;
            if index == DELIVERY_RETRY_DELAYS_MS.len() - 1 {
                return Ok(record);
            }
        }
        Ok(record)
    }

    pub fn reconcile_uncertain(&self, action_id: &ActionId) -> HostResult<ActionRecord> {
        let journal = self.journal.lock().expect("journal mutex");
        let mut record = require_live(&journal, action_id)?;
        drop(journal);
        if record.status != ActionStatus::OutcomeUncertain {
            return Err(HostError::new(
                "not_uncertain",
                "only uncertain outcomes reconcile",
            ));
        }
        let reconciliation = self.provider.reconcile(
            action_id,
            record
                .provider_outcome
                .as_ref()
                .and_then(|outcome| outcome.receipt.clone()),
        )?;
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
            // A confirmed effect establishes the fact its descriptor
            // declares, exactly as ordinary execution does (spec §3.5, F8).
            record_effect_fact(&mut record.facts, descriptor.effect_kind);
            record = self.transition(record, ActionStatus::OutcomeKnown)?;
            let outcome = record.provider_outcome.clone().ok_or_else(|| {
                HostError::new(
                    "reconciliation_evidence",
                    "confirmed effect omitted outcome",
                )
            })?;
            record.delivered_projection = Some(
                self.projector
                    .project(outcome, descriptor.max_output_bytes)?,
            );
            record = self.transition(record, ActionStatus::DeliveryPending)?;
        } else {
            // The reconciliation attempt itself is durable evidence. Keep the
            // action uncertain and require an explicit later retry/abandon
            // decision; reopening must not erase that provider answer.
            record = self.transition(record, ActionStatus::OutcomeUncertain)?;
        }
        Ok(record)
    }

    fn decide_and_dispatch(
        &self,
        mut record: ActionRecord,
        resumed_decision: Option<Decision>,
        delivery: DeliveryDirective,
    ) -> HostResult<ActionRecord> {
        let proposal = record.original_proposal.clone();
        let descriptor = match self.resolve_checks(&proposal, &mut record, false) {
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
                SteeringGeneration(self.state.steering.load(Ordering::Acquire)),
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
                record.deferred_owner = Some("host".into());
                record.decision = Some(Decision::Defer { reason });
                self.transition(record, ActionStatus::Deferred)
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
                let decision_status = record.status;
                record = self.transition(record, decision_status)?;
                if let Err(error) = schema::validate_closed(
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
                if let Err(error) = self.resolve_checks(&final_proposal, &mut record, true) {
                    return self.refuse(record, error);
                }
                let bound = BoundRequest {
                    action_id: record.action_id.clone(),
                    proposal: proposal.clone(),
                    final_input,
                    provider: descriptor.provider.clone(),
                };
                record.final_request = Some(bound.clone());
                record.facts.accepted = true;
                record = self.transition(record, ActionStatus::DispatchPrepared)?;
                // R5 executor boundary: no dispatch-slot lease is held across
                // the provider call. Serialization lives in the durable
                // per-action version chain and the journal mutex, not in
                // occupying the dispatch thread: independent providers run on
                // their own worker while this pipeline records Running before
                // the call and the outcome after it. The configured-MCP
                // one-use authorization discipline keeps its own slot checks.
                record = self.transition(record, ActionStatus::Running)?;
                // A provider panic is caught inside the pipeline, where the
                // ActionId and record exist: after durable Running the action
                // is terminalized live as OutcomeUncertain and the terminal
                // record resolves the waiter. Failed is never claimed when an
                // effect may have occurred, and reconcile_uncertain stays
                // eligible. The worker survives; anything outside provider
                // execution is caught per command by the worker loop instead.
                let outcome = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    self.provider.execute(bound)
                })) {
                    Ok(Ok(outcome)) => outcome,
                    Ok(Err(error)) => ProviderOutcome {
                        value: json!({"status":"failed", "code":error.code, "message":error.message}),
                        receipt: None,
                        effect_observed: false,
                    },
                    Err(_) => {
                        record = self.transition(record, ActionStatus::OutcomeUncertain)?;
                        return Ok(record);
                    }
                };
                if delivery == DeliveryDirective::CrashAfterProvider {
                    return Err(HostError::new(
                        "injected_crash_window",
                        record.action_id.as_str(),
                    ));
                }
                // Contract 6.1 keeps committed, saved, and externally effected
                // as separate facts. The descriptor already declares which one
                // an observed effect establishes, so the host reads it there
                // rather than assuming every effect is external.
                if outcome.effect_observed {
                    record_effect_fact(&mut record.facts, descriptor.effect_kind);
                }
                record.provider_outcome = Some(outcome.clone());
                record = self.transition(record, ActionStatus::OutcomeKnown)?;
                let (projection, output_invalid) =
                    self.project_known(&proposal, &descriptor, outcome);
                record.delivered_projection = Some(projection);
                record = self.transition(record, ActionStatus::DeliveryPending)?;
                if output_invalid {
                    return self.attempt_delivery(
                        record,
                        DeliveryDirective::Fail(
                            "provider output failed descriptor validation".into(),
                        ),
                        false,
                    );
                }
                self.attempt_delivery(record, delivery, false)
            }
        }
    }

    /// The ordinary projection of a known outcome: suppressed when the
    /// binding or a resident caller's steering retired during the effect,
    /// a durable status when the output fails its descriptor, otherwise the
    /// projector's. The flag is true for the descriptor-validation case,
    /// whose delivery attempt is recorded as failed.
    fn project_known(
        &self,
        proposal: &Proposal,
        descriptor: &CapabilityDescriptor,
        outcome: ProviderOutcome,
    ) -> (DeliveredProjection, bool) {
        let binding_still_current = self.state.binding_is_current(&descriptor.provider);
        let generation_still_current = proposal.caller.steering_generation
            == SteeringGeneration(self.state.steering.load(Ordering::Acquire));
        let resident_binding_retired = proposal.caller.has_complete_resident_context()
            && (self.state.stopped.load(Ordering::Acquire) || !generation_still_current);
        if !binding_still_current || resident_binding_retired {
            return (
                DeliveredProjection {
                    value: json!({"status":"suppressed", "code":"retired_binding_after_effect"}),
                    capture_id: None,
                    truncated: false,
                },
                false,
            );
        }
        if let Err(error) = schema::validate_closed(
            &descriptor.output_schema,
            &outcome.value,
            descriptor.max_output_bytes,
        ) {
            let capture_omitted = serde_json::to_vec(&outcome.value)
                .map(|bytes| bytes.len() as u64 > CAPTURE_LIMIT)
                .unwrap_or(true);
            let durable_status = if outcome.effect_observed && capture_omitted {
                "effect_known_capture_omitted"
            } else if outcome.effect_observed {
                "effect_known_output_invalid"
            } else {
                "delivery_failed"
            };
            return (
                DeliveredProjection {
                    value: json!({"status":durable_status, "code":error.code, "message":error.message}),
                    capture_id: None,
                    truncated: false,
                },
                true,
            );
        }
        let projection = match self.projector.project(outcome, descriptor.max_output_bytes) {
            Ok(projection) => projection,
            Err(error) => DeliveredProjection {
                value: json!({"status":"delivery_failed", "code":error.code, "message":error.message}),
                capture_id: None,
                truncated: false,
            },
        };
        (projection, false)
    }

    /// Spec §3.5 on store reopen: the journal applies every disposition that
    /// needs no projector (`Proposed`/`DispatchPrepared` → `Refused`,
    /// `Running` → `OutcomeUncertain`), then each `OutcomeKnown` record keeps
    /// its known effect and moves to `DeliveryPending` with its projection
    /// rebuilt from the original provider bytes (inline, or rehydrated from
    /// its capture). An omitted output gets the capture-omitted projection;
    /// a storage marker is never projected as provider output. Returns every
    /// non-terminal record afterwards.
    pub fn reopen(&self) -> HostResult<Vec<ActionRecord>> {
        let pending = self.journal.lock().expect("journal mutex").reopen()?;
        for record in pending
            .into_iter()
            .filter(|record| record.status == ActionStatus::OutcomeKnown)
        {
            self.rebuild_known(record)?;
        }
        self.journal.lock().expect("journal mutex").list_pending()
    }

    fn rebuild_known(&self, mut record: ActionRecord) -> HostResult<ActionRecord> {
        let original = self
            .journal
            .lock()
            .expect("journal mutex")
            .rehydrate_provider_output(&record)?;
        let descriptor = self.catalog.get(&record.original_proposal.capability)?;
        let projection = match (original, descriptor, record.provider_outcome.clone()) {
            (Some(value), Some(descriptor), Some(outcome)) => {
                let outcome = ProviderOutcome { value, ..outcome };
                self.project_known(&record.original_proposal, &descriptor, outcome)
                    .0
            }
            (None, _, _) => capture_omitted_projection(),
            (Some(_), None, _) | (Some(_), _, None) => DeliveredProjection {
                value: json!({"status":"delivery_failed", "code":"capability_missing",
                              "message":"the capability is no longer in the catalog"}),
                capture_id: None,
                truncated: false,
            },
        };
        record.delivered_projection = Some(projection);
        self.transition(record, ActionStatus::DeliveryPending)
    }

    /// Reopen, then reconcile each `OutcomeUncertain` record whose descriptor
    /// declares a reconciliation, once, before new proposals are served
    /// (spec §3.5). A record that does not confirm stays uncertain as
    /// durable evidence. Returns every non-terminal record afterwards.
    pub fn recover(&self) -> HostResult<Vec<ActionRecord>> {
        for record in self.reopen()? {
            if record.status == ActionStatus::OutcomeUncertain && self.reconcilable(&record)? {
                self.reconcile_uncertain(&record.action_id)?;
            }
        }
        self.journal.lock().expect("journal mutex").list_pending()
    }

    /// Whether a record's descriptor declares a reconciliation other than
    /// `None`; only those are handed to the provider's receipt lookup.
    pub fn reconcilable(&self, record: &ActionRecord) -> HostResult<bool> {
        Ok(self
            .catalog
            .get(&record.original_proposal.capability)?
            .is_some_and(|descriptor| descriptor.reconciliation != ReconciliationKind::None))
    }

    /// The live record a caller correlation names, if any (spec §3.2).
    pub fn lookup_correlation(
        &self,
        correlation: &Correlation,
    ) -> HostResult<Option<ActionRecord>> {
        let journal = self.journal.lock().expect("journal mutex");
        match journal.lookup_correlation(correlation)? {
            Some(action_id) => journal.inspect(&action_id),
            None => Ok(None),
        }
    }

    /// Every non-terminal record: exactly the journal's pending list.
    pub fn unresolved(&self) -> HostResult<Vec<ActionRecord>> {
        self.journal.lock().expect("journal mutex").list_pending()
    }

    fn resolve_checks(
        &self,
        proposal: &Proposal,
        record: &mut ActionRecord,
        redispatch: bool,
    ) -> HostResult<CapabilityDescriptor> {
        rules::resolve_checks(
            self.catalog.as_ref(),
            &self.state,
            proposal,
            record,
            redispatch,
        )
    }

    fn refuse(&self, mut record: ActionRecord, error: HostError) -> HostResult<ActionRecord> {
        record.decision = Some(Decision::Refuse {
            refusal: Refusal {
                code: error.code,
                message: error.message,
                owning_task: None,
            },
        });
        self.transition(record, ActionStatus::Refused)
    }

    fn attempt_delivery(
        &self,
        mut record: ActionRecord,
        delivery: DeliveryDirective,
        retry: bool,
    ) -> HostResult<ActionRecord> {
        let attempt = record.delivery_attempts.len() as u8 + 1;
        let scheduled_delay_ms = if retry {
            let retry_index = record
                .delivery_attempts
                .iter()
                .filter(|attempt| attempt.scheduled_delay_ms.is_some())
                .count()
                .min(7);
            Some(DELIVERY_RETRY_DELAYS_MS[retry_index])
        } else {
            None
        };
        match delivery {
            DeliveryDirective::Deliver => {
                record.delivery_attempts.push(DeliveryAttempt {
                    attempt,
                    timestamp_ms: now_ms(),
                    scheduled_delay_ms,
                    error: None,
                });
                record.facts.delivered = true;
                self.transition(record, ActionStatus::Delivered)
            }
            DeliveryDirective::Fail(error) => {
                record.delivery_attempts.push(DeliveryAttempt {
                    attempt,
                    timestamp_ms: now_ms(),
                    scheduled_delay_ms,
                    error: Some(error),
                });
                self.transition(record, ActionStatus::DeliveryPending)
            }
            DeliveryDirective::CrashAfterProvider => Err(HostError::new(
                "invalid_delivery_directive",
                "crash injection is only valid after provider execution",
            )),
            DeliveryDirective::Await => Ok(record),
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
        self.persist(record)
    }

    fn persist(&self, record: ActionRecord) -> HostResult<ActionRecord> {
        // Lock order is journal-then-events everywhere; no path locks
        // events-then-journal, so concurrent pipelines cannot deadlock.
        let mut journal = self.journal.lock().expect("journal mutex");
        let record = journal.append(record)?;
        let mut events = self.events.lock().expect("events mutex");
        let event = events.next_action_event(record.action_id.clone(), record.status);
        events.publish_durable(&mut journal, event)?;
        Ok(record)
    }

    fn require_turn(&self, turn_id: &TurnId) -> HostResult<()> {
        if self.state.turn_id.lock().expect("turn mutex").as_ref() == Some(turn_id) {
            Ok(())
        } else {
            Err(HostError::new("stale_turn", "turn is not active"))
        }
    }
}

impl HostControl for HostExecutor {
    fn submit_turn(&self, request: TurnRequest) -> HostResult<TurnReceipt> {
        if request.workspace_id != self.state.workspace_id {
            return Err(HostError::new(
                "wrong_workspace",
                "turn workspace is outside host scope",
            ));
        }
        let mut queue = self.state.turn_queue.lock().expect("turn queue mutex");
        if queue.len() >= HOST_COMMAND_CAPACITY {
            return Err(HostError::new(
                "command_capacity",
                "host turn queue capacity 64 reached",
            ));
        }
        let turn_id = fresh_turn_id()?;
        let state = if queue.is_empty() {
            *self.state.turn_id.lock().expect("turn mutex") = Some(turn_id.clone());
            TurnState::Running
        } else {
            TurnState::Queued
        };
        let receipt = TurnReceipt { turn_id, state };
        queue.push_back(receipt.clone());
        Ok(receipt)
    }
    fn transition_turn(&self, turn_id: &TurnId, state: TurnState) -> HostResult<TurnReceipt> {
        let mut queue = self.state.turn_queue.lock().expect("turn queue mutex");
        let current = queue
            .front()
            .ok_or_else(|| HostError::new("stale_turn", "turn is not active"))?;
        if &current.turn_id != turn_id {
            return Err(HostError::new(
                "turn_not_active",
                "only the active FIFO head may transition",
            ));
        }

        let allowed = matches!(
            (current.state, state),
            (TurnState::Running, TurnState::Waiting)
                | (TurnState::Waiting, TurnState::Running)
                | (
                    TurnState::Running | TurnState::Waiting | TurnState::Interrupted,
                    TurnState::Interrupted | TurnState::Finished | TurnState::Failed
                )
        );
        if !allowed {
            return Err(HostError::new(
                "invalid_turn_transition",
                format!(
                    "cannot transition turn from {:?} to {state:?}",
                    current.state
                ),
            ));
        }

        let receipt = TurnReceipt {
            turn_id: turn_id.clone(),
            state,
        };
        if matches!(
            state,
            TurnState::Interrupted | TurnState::Finished | TurnState::Failed
        ) {
            queue.pop_front();
            if let Some(next) = queue.front_mut() {
                next.state = TurnState::Running;
                *self.state.turn_id.lock().expect("turn mutex") = Some(next.turn_id.clone());
            } else {
                *self.state.turn_id.lock().expect("turn mutex") = None;
            }
            self.state
                .terminal_turns
                .lock()
                .expect("terminal turn mutex")
                .push(receipt.clone());
        } else if let Some(active) = queue.front_mut() {
            *active = receipt.clone();
        }
        Ok(receipt)
    }
    fn steer(&self, turn_id: &TurnId, _input: Value) -> HostResult<SteeringGeneration> {
        self.require_turn(turn_id)?;
        Ok(self.handle().steer())
    }
    fn stop(&self, turn_id: &TurnId) -> HostResult<TurnReceipt> {
        self.require_turn(turn_id)?;
        self.handle().stop()?;
        if let Some(front) = self
            .state
            .turn_queue
            .lock()
            .expect("turn queue mutex")
            .front_mut()
        {
            front.state = TurnState::Interrupted;
        }
        Ok(TurnReceipt {
            turn_id: turn_id.clone(),
            state: TurnState::Interrupted,
        })
    }
    fn inspect(&self, turn_id: &TurnId) -> HostResult<TurnReceipt> {
        self.state.accepted_controls.fetch_add(1, Ordering::Relaxed);
        if let Some(receipt) = self
            .state
            .turn_queue
            .lock()
            .expect("turn queue mutex")
            .iter()
            .find(|receipt| &receipt.turn_id == turn_id)
            .cloned()
        {
            return Ok(receipt);
        }
        self.state
            .terminal_turns
            .lock()
            .expect("terminal turn mutex")
            .iter()
            .find(|receipt| &receipt.turn_id == turn_id)
            .cloned()
            .ok_or_else(|| HostError::new("stale_turn", "turn is unknown"))
    }
    fn resume_deferred(
        &self,
        action_id: &ActionId,
        expected_record_version: u64,
    ) -> HostResult<ActionRecord> {
        let record = self
            .journal
            .lock()
            .expect("journal mutex")
            .inspect(action_id)?
            .ok_or_else(|| HostError::new("unknown_action", action_id.as_str()))?;
        self.resume_deferred_with(
            action_id,
            expected_record_version,
            Decision::Proceed {
                final_input: record.original_proposal.input,
                intervention: Some(Intervention {
                    source: "host_control".into(),
                    reason: "explicit_resume".into(),
                }),
            },
            DeliveryDirective::Deliver,
        )
    }
    fn retry_delivery(&self, action_id: &ActionId) -> HostResult<ActionRecord> {
        self.retry_delivery_with(action_id, DeliveryDirective::Deliver)
    }
}

struct InvocationCommand {
    proposal: Proposal,
    correlation: Option<Correlation>,
    delivery: DeliveryDirective,
    response: SyncSender<HostResult<ActionRecord>>,
    /// Admission belongs to the accepted command, not the client receiver.
    /// This permit moves from the queue to the in-flight worker record and is
    /// dropped only after that command reaches a terminal service outcome.
    permit: Permit,
}

/// Fixed worker-pool size for the staged dispatch service (Astra R5 ruling).
/// The pool is a fixed nonzero set owned by the service: one held provider
/// can occupy at most one worker while the rest keep independent work and
/// controls moving. Provider-specific serialization stays inside providers;
/// there is no global dispatch lock. W is documented against K below and
/// enforced by the const assertion.
pub const HOST_SERVICE_WORKERS: usize = 8;
const _: () = assert!(
    HOST_SERVICE_WORKERS >= 1 && HOST_SERVICE_WORKERS <= HOST_COMMAND_CAPACITY,
    "the host worker pool must be a fixed nonzero set within command capacity"
);

/// Admission permits for the staged dispatch service (Astra R5 ruling).
/// HOST_COMMAND_CAPACITY bounds total accepted nonterminal commands, queued
/// plus active: `try_invoke` takes one permit without blocking and refuses
/// `command_capacity` when none remain, even after workers drain the queue.
/// The accepted command owns its permit until the service records or produces
/// its terminal outcome, independently of whether any waiter remains. Exactly
/// one release happens per terminal service outcome, so a later submit succeeds.
#[derive(Debug)]
struct PermitPool {
    available: Mutex<usize>,
}

impl PermitPool {
    fn new() -> Self {
        Self {
            available: Mutex::new(HOST_COMMAND_CAPACITY),
        }
    }

    fn try_acquire(self: &Arc<Self>) -> Option<Permit> {
        let mut available = self
            .available
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if *available == 0 {
            None
        } else {
            *available -= 1;
            Some(Permit {
                pool: Arc::clone(self),
            })
        }
    }

    fn release(&self) {
        let mut available = self
            .available
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        *available = (*available + 1).min(HOST_COMMAND_CAPACITY);
    }
}

/// One held admission permit; released back to the pool exactly once when its
/// accepted command reaches a terminal service outcome.
#[derive(Debug)]
struct Permit {
    pool: Arc<PermitPool>,
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.pool.release();
    }
}

pub struct HostClient {
    service: Arc<HostService>,
}

impl Clone for HostClient {
    fn clone(&self) -> Self {
        self.service.clients.fetch_add(1, Ordering::Relaxed);
        Self {
            service: Arc::clone(&self.service),
        }
    }
}

impl Drop for HostClient {
    fn drop(&mut self) {
        if self.service.clients.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.service.shutdown();
        }
    }
}

/// Service-owned state is deliberately separate from `HostClient`: the worker
/// and supervisor closures clone only the fields they need, never this `Arc`,
/// so last-client shutdown can join every owned thread without a cycle.
struct HostService {
    sender: Mutex<Option<SyncSender<InvocationCommand>>>,
    executor: Arc<HostExecutor>,
    handle: HostHandle,
    permits: Arc<PermitPool>,
    shutting_down: Arc<AtomicBool>,
    clients: AtomicUsize,
    worker_spawns: Arc<AtomicUsize>,
    supervisor: Mutex<Option<thread::JoinHandle<()>>>,
}

impl HostService {
    fn shutdown(&self) {
        if self.shutting_down.swap(true, Ordering::AcqRel) {
            return;
        }
        debug_assert!(
            self.worker_spawns.load(Ordering::Relaxed) >= HOST_SERVICE_WORKERS,
            "a running service owns its fixed worker set"
        );
        // Closing the sole service-owned sender makes queue receive failure an
        // expected teardown signal. Workers drain already accepted commands
        // first, then exit; the supervisor joins them instead of replacing.
        self.sender.lock().expect("service sender mutex").take();
        if let Some(supervisor) = self
            .supervisor
            .lock()
            .expect("service supervisor mutex")
            .take()
        {
            let _ = supervisor.join();
        }
    }
}
#[derive(Debug)]
pub struct QueuedInvocation {
    receiver: Receiver<HostResult<ActionRecord>>,
}

impl QueuedInvocation {
    pub fn wait(self) -> HostResult<ActionRecord> {
        self.receiver
            .recv()
            .map_err(|_| HostError::new("host_closed", "executor stopped"))?
    }
}

impl HostClient {
    pub fn handle(&self) -> HostHandle {
        self.service.handle.clone()
    }
    /// The executor this service runs, for journal reads, recovery and
    /// reconciliation beside the pool.
    pub fn executor(&self) -> &HostExecutor {
        &self.service.executor
    }
    pub fn try_invoke(
        &self,
        proposal: Proposal,
        delivery: DeliveryDirective,
    ) -> HostResult<QueuedInvocation> {
        self.try_invoke_correlated(proposal, None, delivery)
    }
    pub fn try_invoke_correlated(
        &self,
        proposal: Proposal,
        correlation: Option<Correlation>,
        delivery: DeliveryDirective,
    ) -> HostResult<QueuedInvocation> {
        let sender = self
            .service
            .sender
            .lock()
            .expect("service sender mutex")
            .as_ref()
            .cloned()
            .ok_or_else(|| HostError::new("host_closed", "executor stopped"))?;
        let permit = self.service.permits.try_acquire().ok_or_else(|| {
            HostError::new(
                "command_capacity",
                format!(
                    "host command capacity {} reached (queued and active)",
                    HOST_COMMAND_CAPACITY
                ),
            )
        })?;
        let (response, receiver) = sync_channel(1);
        match sender.try_send(InvocationCommand {
            proposal,
            correlation,
            delivery,
            response,
            permit,
        }) {
            Ok(()) => Ok(QueuedInvocation { receiver }),
            Err(TrySendError::Full(_)) => Err(HostError::new(
                "command_capacity",
                format!(
                    "host command capacity {} reached (queued and active)",
                    HOST_COMMAND_CAPACITY
                ),
            )),
            Err(TrySendError::Disconnected(_)) => {
                Err(HostError::new("host_closed", "executor stopped"))
            }
        }
    }
}

/// In-flight waiter for one pool worker, so an unexpected worker loss still
/// resolves its accepted waiter honestly. The worker registers its response
/// sender before running the pipeline and clears it after; only the
/// supervisor touches an entry whose worker has exited.
struct InflightCommand {
    response: SyncSender<HostResult<ActionRecord>>,
    /// Kept with the accepted command through worker-loss resolution. The
    /// supervisor dropping this record after an honest loss result is the
    /// same single permit release as normal worker terminalization.
    permit: Permit,
}

type InflightMap = HashMap<usize, InflightCommand>;

struct WorkerSlot {
    death: Option<Receiver<()>>,
    join: Option<thread::JoinHandle<()>>,
}

/// Run one pool worker: pull commands in shared-queue (FIFO) order and run
/// the full `invoke` pipeline per command. The worker loop outlives any
/// single command failure: provider panics are terminalized inside the
/// pipeline, and anything outside provider execution resolves the waiter
/// with an explicit worker error here. The `_death` sender is held for the
/// thread's whole life so its disconnect proves worker exit to the
/// supervisor. Poisoned locks are recovered rather than observed: a poisoned
/// lock means a previous holder already resolved its waiter, so reusing the
/// lock keeps later work moving instead of cascading the failure.
/// Test-only fault injection for the worker-loss supervisor path. Never set
/// outside tests; a panic here escapes the per-command catch and kills the
/// worker thread outright, which is exactly the unexpected loss the
/// supervisor must resolve honestly. Compiled out of non-test builds.
///
/// Armed with the run root of the one service under test: only that
/// service's worker takes the injected loss. A bare flag let any concurrently
/// running test's worker consume it, losing a command there and leaving the
/// arming test's command delivered.
#[cfg(test)]
pub(crate) static ABANDON_ACCEPTED_COMMAND: Mutex<Option<PathBuf>> = Mutex::new(None);
#[cfg(test)]
pub(crate) static ABANDON_TEST_LOCK: Mutex<()> = Mutex::new(());
#[cfg(test)]
pub(crate) static ABANDON_READY: Mutex<Option<SyncSender<()>>> = Mutex::new(None);
#[cfg(test)]
pub(crate) static ABANDON_RELEASE: Mutex<Option<Receiver<()>>> = Mutex::new(None);

fn spawn_service_worker(
    id: usize,
    queue: Arc<Mutex<Receiver<InvocationCommand>>>,
    executor: Arc<HostExecutor>,
    inflight: Arc<Mutex<InflightMap>>,
    worker_spawns: Arc<AtomicUsize>,
) -> WorkerSlot {
    let (death_tx, death_rx) = mpsc::channel::<()>();
    worker_spawns.fetch_add(1, Ordering::Relaxed);
    let join = thread::Builder::new()
        .name(format!("arris-host-worker-{id}"))
        .spawn(move || {
            let _death = death_tx;
            loop {
                let command = match queue
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .recv()
                {
                    Ok(command) => command,
                    // Every client is gone: orderly teardown, not a loss.
                    Err(_) => break,
                };
                let InvocationCommand {
                    proposal,
                    correlation,
                    delivery,
                    response,
                    permit,
                } = command;
                inflight
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .insert(id, InflightCommand { response, permit });
                #[cfg(test)]
                if ABANDON_ACCEPTED_COMMAND
                    .lock()
                    .expect("abandon target mutex")
                    .take_if(|root| *root == executor.run_root())
                    .is_some()
                {
                    if let Some(ready) = ABANDON_READY
                        .lock()
                        .expect("abandon ready mutex")
                        .take()
                    {
                        let _ = ready.send(());
                    }
                    if let Some(release) = ABANDON_RELEASE
                        .lock()
                        .expect("abandon release mutex")
                        .take()
                    {
                        let _ = release.recv();
                    }
                    panic!("injected worker loss with an accepted waiter");
                }
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    executor.invoke_correlated(proposal, correlation, delivery)
                }))
                .unwrap_or_else(|_| {
                    Err(HostError::new(
                        "worker_failed",
                        "the host worker failed outside provider execution; durable state is unchanged",
                    ))
                });
                let completed = inflight
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .remove(&id);
                if let Some(completed) = completed {
                    let InflightCommand { response, permit } = completed;
                    // A receiver may have disconnected, but that cannot
                    // cancel accepted work or return its capacity early.
                    // The command-owned permit drops after this
                    // terminal result has been produced either way.
                    let _ = response.send(result);
                    drop(permit);
                }
            }
        })
        .expect("host service worker spawns");
    WorkerSlot {
        death: Some(death_rx),
        join: Some(join),
    }
}

fn supervise_workers(
    mut workers: Vec<WorkerSlot>,
    queue: Arc<Mutex<Receiver<InvocationCommand>>>,
    executor: Arc<HostExecutor>,
    inflight: Arc<Mutex<InflightMap>>,
    worker_spawns: Arc<AtomicUsize>,
    shutting_down: Arc<AtomicBool>,
) {
    loop {
        let mut live_workers = 0;
        for (id, worker) in workers.iter_mut().enumerate() {
            let Some(death) = worker.death.as_ref() else {
                continue;
            };
            match death.try_recv() {
                Err(TryRecvError::Empty) => live_workers += 1,
                Err(TryRecvError::Disconnected) => {
                    let join = worker.join.take().expect("live worker join handle");
                    worker.death.take();
                    match join.join() {
                        Ok(()) if shutting_down.load(Ordering::Acquire) => {
                            // The last client deliberately closed the sole
                            // sender. A clean worker exit after draining is
                            // orderly teardown, never a replacement trigger.
                        }
                        outcome => {
                            // A panic is loss even if shutdown began between
                            // dequeue and join. A clean exit while live is
                            // unreachable because the service still owns its
                            // sender, but is treated equally honestly should
                            // that invariant ever fail.
                            let detail = if outcome.is_err() {
                                "the host worker panicked before completing its command"
                            } else {
                                "the host worker exited while service admission remained live"
                            };
                            if let Some(lost) = inflight
                                .lock()
                                .unwrap_or_else(|poison| poison.into_inner())
                                .remove(&id)
                            {
                                let InflightCommand { response, permit } = lost;
                                let _ =
                                    response.try_send(Err(HostError::new("worker_lost", detail)));
                                drop(permit);
                            }
                            if !shutting_down.load(Ordering::Acquire) {
                                *worker = spawn_service_worker(
                                    id,
                                    Arc::clone(&queue),
                                    Arc::clone(&executor),
                                    Arc::clone(&inflight),
                                    Arc::clone(&worker_spawns),
                                );
                                live_workers += 1;
                            }
                        }
                    }
                }
                Ok(()) => unreachable!("worker death channel carries no messages"),
            }
        }
        if live_workers == 0 {
            return;
        }
        thread::sleep(Duration::from_millis(25));
    }
}

/// Start the staged dispatch service: a fixed pool of HOST_SERVICE_WORKERS
/// workers (W <= K, asserted at compile time) pulls commands from one shared
/// bounded queue in FIFO admission order and runs the full `invoke` pipeline
/// per command. No command creates a worker thread. Admission is bounded by
/// permits, not by queue drain speed: HOST_COMMAND_CAPACITY covers queued
/// plus active accepted commands, so a held provider occupies at most one
/// worker while other workers keep independent dispatches and controls
/// moving, and every durable transition still passes through the journal
/// mutex in append order with its per-action version chain intact.
///
/// A service-owned supervisor joins every fixed worker. Unexpected live loss
/// resolves the affected accepted command honestly and replaces that slot;
/// orderly last-client shutdown closes admission, drains accepted work, then
/// joins without replacement.
pub fn start_host_service(executor: HostExecutor) -> HostClient {
    let handle = executor.handle();
    let shared = Arc::new(executor);
    let permits = Arc::new(PermitPool::new());
    let (sender, receiver) = sync_channel::<InvocationCommand>(HOST_COMMAND_CAPACITY);
    let queue = Arc::new(Mutex::new(receiver));
    let inflight = Arc::new(Mutex::new(HashMap::new()));
    let shutting_down = Arc::new(AtomicBool::new(false));
    let worker_spawns = Arc::new(AtomicUsize::new(0));
    let mut workers = Vec::with_capacity(HOST_SERVICE_WORKERS);
    for id in 0..HOST_SERVICE_WORKERS {
        workers.push(spawn_service_worker(
            id,
            Arc::clone(&queue),
            Arc::clone(&shared),
            Arc::clone(&inflight),
            Arc::clone(&worker_spawns),
        ));
    }
    let supervisor = thread::Builder::new()
        .name("arris-host-supervisor".into())
        .spawn({
            let queue = Arc::clone(&queue);
            let shared = Arc::clone(&shared);
            let inflight = Arc::clone(&inflight);
            let worker_spawns = Arc::clone(&worker_spawns);
            let shutting_down = Arc::clone(&shutting_down);
            move || {
                supervise_workers(
                    workers,
                    queue,
                    shared,
                    inflight,
                    worker_spawns,
                    shutting_down,
                );
            }
        })
        .expect("host service supervisor spawns");
    let service = Arc::new(HostService {
        sender: Mutex::new(Some(sender)),
        executor: shared,
        handle,
        permits,
        shutting_down,
        clients: AtomicUsize::new(1),
        worker_spawns,
        supervisor: Mutex::new(Some(supervisor)),
    });
    HostClient { service }
}

pub fn validate_tool_arguments(descriptor: &CapabilityDescriptor, input: &Value) -> HostResult<()> {
    schema::validate_closed(&descriptor.input_schema, input, descriptor.max_input_bytes)
}

pub fn tool_projection(descriptor: &CapabilityDescriptor) -> HostResult<Value> {
    serde_json::to_value(descriptor)
        .map_err(|error| HostError::new("tool_projection", error.to_string()))
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis() as u64
}

pub(crate) fn require_live(
    journal: &SqliteActionStore,
    action_id: &ActionId,
) -> HostResult<ActionRecord> {
    if let Some(record) = journal.inspect(action_id)? {
        return Ok(record);
    }
    if let Some(retired) = journal.retired(action_id)? {
        return Err(retired_terminal_error(action_id, retired.status));
    }
    Err(HostError::new("unknown_action", action_id.as_str()))
}

pub(crate) fn retired_terminal_error(action_id: &ActionId, status: ActionStatus) -> HostError {
    HostError::new(
        "retired_terminal",
        format!(
            "{} is a retained terminal tombstone ({status:?}); no provider re-entry is permitted",
            action_id.as_str(),
        ),
    )
}

pub(crate) fn fresh_action_id() -> HostResult<ActionId> {
    ActionId::parse(format!("action:{}", Uuid::new_v4().simple()))
        .map_err(|error| HostError::new("identity", error.to_string()))
}
fn fresh_turn_id() -> HostResult<TurnId> {
    TurnId::parse(format!("turn:{}", Uuid::new_v4().simple()))
        .map_err(|error| HostError::new("identity", error.to_string()))
}
#[cfg(test)]
mod tests;
