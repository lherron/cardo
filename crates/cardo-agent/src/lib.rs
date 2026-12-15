//! Neutral capability admission, durable execution, delivery, and controls.

mod action;
mod configured_mcp;
mod events;
mod journal;
mod rules;
mod schema;
mod service;

#[cfg(test)]
pub(crate) use service::{
    ABANDON_ACCEPTED_COMMAND, ABANDON_READY, ABANDON_RELEASE, ABANDON_TEST_LOCK,
};
pub use service::{HOST_SERVICE_WORKERS, HostClient, QueuedInvocation, start_host_service};
pub mod wire;

pub use configured_mcp::{DelegatedExecutionHost, WorkspaceControl};
pub use events::{EventBus, EventSubscription};
pub use journal::SqliteActionStore;
pub use wire::{EffectLogSink, configure_effect_log_sink};

use cardo_agent_contracts::*;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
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
}

pub fn foundation_status() -> HostFoundationStatus {
    HostFoundationStatus {
        service_boundary: "arris-agent-host",
        actor_state: "optional",
        serial_dispatch: true,
        implementation: "host-capability-execution-v1",
        command_capacity: HOST_COMMAND_CAPACITY,
        subscriber_capacity: SUBSCRIBER_EVENT_CAPACITY,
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

/// One workspace's journal, shared by every route and handle on it.
pub(crate) type Journal = Arc<Mutex<SqliteActionStore>>;

/// The journal lock. A panic while it was held leaves the store usable:
/// every write is one transaction, so there is no half-applied state.
pub(crate) fn lock_journal(journal: &Journal) -> MutexGuard<'_, SqliteActionStore> {
    journal.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Clone)]
pub struct HostHandle {
    journal: Journal,
    state: Arc<ControlState>,
}

impl HostHandle {
    pub fn inspect_action(&self, action_id: &ActionId) -> HostResult<Option<ActionRecord>> {
        self.state.accepted_controls.fetch_add(1, Ordering::Relaxed);
        lock_journal(&self.journal).inspect(action_id)
    }

    pub fn inspect_pending(&self) -> HostResult<Vec<ActionRecord>> {
        self.state.accepted_controls.fetch_add(1, Ordering::Relaxed);
        lock_journal(&self.journal).list_pending()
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
    journal: Journal,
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
        Ok(Self {
            catalog,
            admission,
            provider: provider.into(),
            projector,
            journal: workspace.journal,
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
            journal: self.journal.clone(),
            state: self.state.clone(),
            slot: self.slot.clone(),
            events: self.events.clone(),
        }
    }

    /// The run directory whose action journal this executor appends to.
    pub fn run_root(&self) -> PathBuf {
        self.journal().run_root()
    }

    fn journal(&self) -> MutexGuard<'_, SqliteActionStore> {
        lock_journal(&self.journal)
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
        HostHandle {
            journal: self.journal.clone(),
            state: self.state.clone(),
        }
    }

    /// Read the latest journal entry for one action. The journal mutex
    /// serializes this with concurrent appends; it never blocks on a provider.
    /// A retired action is unknown (`None`).
    pub fn inspect_ledger(&self, action_id: &ActionId) -> HostResult<Option<ActionRecord>> {
        self.journal().inspect(action_id)
    }

    /// One action's transition log, oldest first: version, status, sequence
    /// and time of each step.
    pub fn ledger_history(&self, action_id: &ActionId) -> HostResult<Vec<ActionTransition>> {
        self.journal().history(action_id)
    }

    /// The journal's storage pragmas, for evidence that the installed surface
    /// keeps WAL journaling and full synchronous durability.
    pub fn ledger_pragmas(&self) -> HostResult<(String, u32)> {
        self.journal().pragmas()
    }

    /// Who is using the journal, whose records are being evicted, and
    /// whether the store has been replaced (spec §3.6).
    pub fn journal_stats(&self) -> JournalStats {
        self.journal().stats()
    }
    /// The workspace's single host-event sequence. Every route publishes
    /// through this one bus, so durable sequences cannot collide in the shared
    /// journal.
    pub fn events(&self) -> Arc<Mutex<EventBus>> {
        self.events.clone()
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
            .journal()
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
    journal
        .inspect(action_id)?
        .ok_or_else(|| HostError::new("unknown_action", action_id.as_str()))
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

/// Removes a test's scratch directory. On Windows the journal's SQLite
/// handle stays open until the test's host drops at the end of its scope,
/// and an open file cannot be deleted, so there removal is best effort;
/// the directories are uniquely named, so a leftover never collides.
#[cfg(test)]
pub(crate) fn remove_scratch_dir(path: impl AsRef<Path>) {
    let removed = std::fs::remove_dir_all(path);
    #[cfg(unix)]
    removed.unwrap();
    #[cfg(windows)]
    drop(removed);
}
