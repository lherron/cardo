//! Neutral capability admission, durable execution, delivery, and controls.

mod configured_mcp;
mod events;
mod journal;
mod rules;
mod schema;

pub use configured_mcp::{ConfiguredMcpHost, WorkspaceControl};
pub use events::{EventBus, EventSubscription};
pub use journal::SqliteActionStore;

use arris_agent_contracts::*;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};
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
        SqliteActionStore::open(&self.run_root)?.inspect(action_id)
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
}

pub struct HostExecutor {
    catalog: Arc<dyn CapabilityCatalog>,
    admission: Arc<dyn Admission>,
    provider: Box<dyn CapabilityProvider>,
    projector: Arc<dyn ResultProjector>,
    journal: SqliteActionStore,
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
            provider,
            projector,
            journal,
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
    ) -> HostResult<ConfiguredMcpHost> {
        ConfiguredMcpHost::open_in(self.workspace(), catalog, admission, projector, reconciler)
    }

    pub fn handle(&self) -> HostHandle {
        let run_root = self
            .journal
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

    pub fn journal(&self) -> &SqliteActionStore {
        &self.journal
    }
    /// The workspace's single host-event sequence. Every route publishes
    /// through this one bus, so durable sequences cannot collide in the shared
    /// journal.
    pub fn events(&self) -> Arc<Mutex<EventBus>> {
        self.events.clone()
    }

    pub fn invoke(
        &mut self,
        proposal: Proposal,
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
        };
        let record = self.persist(record)?;
        self.decide_and_dispatch(record, None, delivery)
    }

    pub fn resume_deferred_with(
        &mut self,
        action_id: &ActionId,
        expected_record_version: u64,
        decision: Decision,
        delivery: DeliveryDirective,
    ) -> HostResult<ActionRecord> {
        let record = self
            .journal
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
        &mut self,
        action_id: &ActionId,
        delivery: DeliveryDirective,
    ) -> HostResult<ActionRecord> {
        match delivery {
            DeliveryDirective::Deliver => self.retry_delivery_cycle(action_id, |_| Ok(())),
            DeliveryDirective::Fail(message) => self.retry_delivery_cycle(action_id, |_| {
                Err(HostError::new("delivery_failed", message.clone()))
            }),
            DeliveryDirective::CrashAfterProvider => Err(HostError::new(
                "invalid_delivery_directive",
                "crash injection cannot be used for redelivery",
            )),
        }
    }

    pub fn retry_delivery_cycle<F>(
        &mut self,
        action_id: &ActionId,
        mut deliver: F,
    ) -> HostResult<ActionRecord>
    where
        F: FnMut(&DeliveredProjection) -> HostResult<()>,
    {
        let mut record = self
            .journal
            .inspect(action_id)?
            .ok_or_else(|| HostError::new("unknown_action", action_id.as_str()))?;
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

    pub fn reconcile_uncertain(&mut self, action_id: &ActionId) -> HostResult<ActionRecord> {
        let mut record = self
            .journal
            .inspect(action_id)?
            .ok_or_else(|| HostError::new("unknown_action", action_id.as_str()))?;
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
            record.facts.externally_effected = true;
            record = self.transition(record, ActionStatus::OutcomeKnown)?;
            let descriptor = self
                .catalog
                .get(&record.original_proposal.capability)?
                .ok_or_else(|| HostError::new("capability_missing", "reconciled capability"))?;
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
        &mut self,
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
                // Contract section 7: one serial capability dispatch per
                // workspace, whichever route the call arrived on. The lease is
                // held across the provider call and every path out of it, and
                // released when this scope ends — by which point the action is
                // durably resolved.
                let _lease = match self.slot.lease(&record.action_id) {
                    Ok(lease) => lease,
                    Err(error) => return self.refuse(record, error),
                };
                record = self.transition(record, ActionStatus::Running)?;
                let outcome = match self.provider.execute(bound) {
                    Ok(outcome) => outcome,
                    Err(error) => ProviderOutcome {
                        value: json!({"status":"failed", "code":error.code, "message":error.message}),
                        receipt: None,
                        effect_observed: false,
                    },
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
                    match descriptor.effect_kind {
                        EffectKind::NativeMutation => record.facts.committed = true,
                        EffectKind::NativeSave => record.facts.saved = true,
                        EffectKind::ExternalEffect => record.facts.externally_effected = true,
                        EffectKind::Read => {}
                    }
                }
                record.provider_outcome = Some(outcome.clone());
                record = self.transition(record, ActionStatus::OutcomeKnown)?;
                let binding_still_current = self.state.binding_is_current(&descriptor.provider);
                let generation_still_current = proposal.caller.steering_generation
                    == SteeringGeneration(self.state.steering.load(Ordering::Acquire));
                let resident_binding_retired = proposal.caller.has_complete_resident_context()
                    && (self.state.stopped.load(Ordering::Acquire) || !generation_still_current);
                if !binding_still_current || resident_binding_retired {
                    record.delivered_projection = Some(DeliveredProjection {
                        value: json!({"status":"suppressed", "code":"retired_binding_after_effect"}),
                        capture_id: None,
                        truncated: false,
                    });
                    record = self.transition(record, ActionStatus::DeliveryPending)?;
                    return self.attempt_delivery(record, delivery, false);
                }
                if let Err(error) = schema::validate_closed(
                    &descriptor.output_schema,
                    &outcome.value,
                    descriptor.max_output_bytes,
                ) {
                    record.delivered_projection = Some(DeliveredProjection {
                        value: json!({"status":"delivery_failed", "code":error.code, "message":error.message}),
                        capture_id: None,
                        truncated: false,
                    });
                    record = self.transition(record, ActionStatus::DeliveryPending)?;
                    return self.attempt_delivery(
                        record,
                        DeliveryDirective::Fail(
                            "provider output failed descriptor validation".into(),
                        ),
                        false,
                    );
                }
                let projection = match self.projector.project(outcome, descriptor.max_output_bytes)
                {
                    Ok(projection) => projection,
                    Err(error) => DeliveredProjection {
                        value: json!({"status":"delivery_failed", "code":error.code, "message":error.message}),
                        capture_id: None,
                        truncated: false,
                    },
                };
                record.delivered_projection = Some(projection);
                record = self.transition(record, ActionStatus::DeliveryPending)?;
                self.attempt_delivery(record, delivery, false)
            }
        }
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

    fn refuse(&mut self, mut record: ActionRecord, error: HostError) -> HostResult<ActionRecord> {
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
        &mut self,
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
        }
    }

    fn transition(
        &mut self,
        mut record: ActionRecord,
        status: ActionStatus,
    ) -> HostResult<ActionRecord> {
        record.record_version += 1;
        record.updated_at_ms = now_ms();
        record.status = status;
        self.persist(record)
    }

    fn persist(&mut self, record: ActionRecord) -> HostResult<ActionRecord> {
        let record = self.journal.append(record)?;
        let mut events = self.events.lock().expect("events mutex");
        let event = events.next_action_event(record.action_id.clone(), record.status);
        events.publish_durable(&mut self.journal, event)?;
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
    fn submit_turn(&mut self, request: TurnRequest) -> HostResult<TurnReceipt> {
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
    fn transition_turn(&mut self, turn_id: &TurnId, state: TurnState) -> HostResult<TurnReceipt> {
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
    fn steer(&mut self, turn_id: &TurnId, _input: Value) -> HostResult<SteeringGeneration> {
        self.require_turn(turn_id)?;
        Ok(self.handle().steer())
    }
    fn stop(&mut self, turn_id: &TurnId) -> HostResult<TurnReceipt> {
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
        &mut self,
        action_id: &ActionId,
        expected_record_version: u64,
    ) -> HostResult<ActionRecord> {
        let record = self
            .journal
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
    fn retry_delivery(&mut self, action_id: &ActionId) -> HostResult<ActionRecord> {
        self.retry_delivery_with(action_id, DeliveryDirective::Deliver)
    }
}

struct InvocationCommand {
    proposal: Proposal,
    delivery: DeliveryDirective,
    response: SyncSender<HostResult<ActionRecord>>,
}

#[derive(Clone)]
pub struct HostClient {
    sender: SyncSender<InvocationCommand>,
    handle: HostHandle,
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
        self.handle.clone()
    }
    pub fn try_invoke(
        &self,
        proposal: Proposal,
        delivery: DeliveryDirective,
    ) -> HostResult<QueuedInvocation> {
        let (response, receiver) = sync_channel(1);
        match self.sender.try_send(InvocationCommand {
            proposal,
            delivery,
            response,
        }) {
            Ok(()) => Ok(QueuedInvocation { receiver }),
            Err(TrySendError::Full(_)) => Err(HostError::new(
                "command_capacity",
                "host command queue capacity 64 reached",
            )),
            Err(TrySendError::Disconnected(_)) => {
                Err(HostError::new("host_closed", "executor stopped"))
            }
        }
    }
}

pub fn start_host_service(mut executor: HostExecutor) -> HostClient {
    let handle = executor.handle();
    let (sender, receiver) = sync_channel::<InvocationCommand>(HOST_COMMAND_CAPACITY);
    thread::spawn(move || {
        while let Ok(command) = receiver.recv() {
            let result = executor.invoke(command.proposal, command.delivery);
            let _ = command.response.send(result);
        }
    });
    HostClient { sender, handle }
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
