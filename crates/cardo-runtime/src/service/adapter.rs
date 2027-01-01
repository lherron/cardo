//! The [`DispatchAdapter`] a composition supplies to run operations, with the
//! off-owner work it starts, the reports it returns and the registry changes it
//! takes part in.

use super::{
    AdapterChange, AdapterSnapshot, CommandId, CommandOutcome, DispatchFailure, ExecutionCancel,
    GraphSnapshot, KernelCommand, OwnerWaker, RuntimeConfig, ShutdownPolicy, TargetFence,
    dispatch_failure,
};
use crate::keys::IdempotencyKey;
use crossbeam_channel::Sender;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;
use uuid::Uuid;

/// One piece of off-owner work, minted by the adapter that starts it.
pub type WorkId = Uuid;
/// Work an adapter wants done off the owner thread before a command can finish.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkRequest {
    /// The id its completion must carry.
    pub work_id: WorkId,
    /// The command waiting for it.
    pub command_id: CommandId,
    /// What the work is, in names the adapter chooses.
    pub kind: String,
    /// The work's input, in a shape that depends on `kind`.
    pub input: Value,
    /// The fence the work was started under, for an adapter that records one.
    /// `CoreAdapter` leaves it `None`.
    pub fence: Option<TargetFence>,
}
/// The result of off-owner work, sent back to the owner.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkCompletion {
    /// The work that finished.
    pub work_id: WorkId,
    /// The command waiting for it. A completion for a command that has ended is
    /// dropped.
    pub command_id: CommandId,
    /// What the work produced, or why it failed.
    pub result: Result<Value, DispatchFailure>,
}
/// Why work could not be started or stopped.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutorFailure {
    /// A stable code for programs to match on.
    pub code: String,
    /// The reason, for a person to read.
    pub message: String,
}
/// Runs an adapter's work off the owner thread. Both methods are called on the
/// owner thread, so neither may block.
pub trait WorkExecutor: Send + Sync + 'static {
    /// Starts `work` and returns. Its result goes to `completion` later. An
    /// error here settles the command [`CommandOutcome::Unavailable`].
    fn start(
        &self,
        work: WorkRequest,
        completion: Sender<WorkCompletion>,
    ) -> Result<(), ExecutorFailure>;
    /// Asks for this work to stop. The owner ignores any result it still sends.
    fn cancel(&self, work_id: WorkId) -> Result<ExecutionCancel, ExecutorFailure>;
}
/// Whether a dispatch finished.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum AdapterDisposition {
    /// The command ended with this outcome.
    Complete(CommandOutcome),
    /// The command waits for this work.
    Pending(WorkRequest),
}
/// What a shutdown policy did about saving.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ShutdownPersistence {
    /// Nothing was saved.
    NotSaved,
    /// `revision` was written to `destination`.
    Saved {
        /// The path written to.
        destination: String,
        /// The graph revision that was saved.
        revision: u64,
    },
}
/// What one adapter call produced.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdapterDispatchReport {
    /// Whether the command ended or waits for work.
    pub disposition: AdapterDisposition,
    /// The changes the call made, in the order to publish them. They are
    /// published before the reply.
    pub changes: Vec<AdapterChange>,
    /// Required when a shutdown policy succeeds: without it the shutdown is
    /// settled `Uncertain` and does not proceed. Ignored for any other call.
    pub shutdown_persistence: Option<ShutdownPersistence>,
}
/// What one poll found.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdapterPollReport {
    /// The changes to publish, in order.
    pub changes: Vec<AdapterChange>,
}
/// What cancelling pending work did to its command.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum AdapterCancelDisposition {
    /// The work was abandoned. The command ends with
    /// [`DispatchAdapter::cancelled_command_outcome`].
    Suppressed,
    /// The command ends with `outcome`, which the adapter had already
    /// determined.
    AlreadyTerminal {
        /// How the command ended.
        outcome: CommandOutcome,
    },
}
/// What [`DispatchAdapter::cancel_work`] did.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdapterCancelReport {
    /// How the cancelled command ends.
    pub disposition: AdapterCancelDisposition,
    /// The changes the cancel made, in the order to publish them.
    pub changes: Vec<AdapterChange>,
}
/// One provider's activation, prepared and published through every active owner
/// of a `cardo_app::App`.
#[derive(Clone)]
pub struct RegistryUpdate {
    /// The registry command that asked for the change. The changes it publishes
    /// carry this cause.
    pub cause: CommandId,
    /// The registry that will be served once the change is published.
    pub registry: cardo_core::Registry,
    /// The provider being enabled, reloaded or disabled.
    pub provider: String,
    /// Makes the provider's new worker. `None` when it has none, or when the
    /// adapter's own configuration supplies it.
    pub worker: Option<crate::core_adapter::WorkerFactory>,
    /// Whether the provider is served afterwards. `false` for a disable.
    pub enabled: bool,
    /// Whether this replaces a provider that was already enabled. Its feeds'
    /// source processes are then restarted.
    pub reload: bool,
    /// When preparation must have finished. A later one is undone and refused
    /// `owner_timeout`.
    pub deadline: std::time::Instant,
    /// Set when the caller gives up. An owner that holds a prepared change then
    /// aborts it and resumes.
    pub abandoned: Arc<std::sync::atomic::AtomicBool>,
}
/// One step of changing the registry in every owner of a kernel together. From
/// `Prepare` until `Release` or `Abort`, an owner holds every other message.
#[derive(Clone)]
pub enum RegistryPhase {
    /// Start the new worker, prepare migrations and validate the graphs
    /// against the new registry. Nothing is published yet.
    Prepare(Arc<RegistryUpdate>),
    /// Confirm that no graph moved since `Prepare`.
    Check,
    /// Commit the prepared migrations. After this the change cannot be undone.
    Commit,
    /// Serve the new registry and worker, and report the changes.
    Publish,
    /// End a published change; held messages are then handled.
    Release,
    /// Drop a prepared change; held messages are then handled.
    Abort,
}

/// What the owner thread runs: the state, and how operations read and change
/// it.
///
/// [`configure`](Self::configure) and
/// [`interrupt_handle`](Self::interrupt_handle) run before the owner thread
/// starts. Every later call is made on that thread, one at a time, so an
/// adapter needs no locks for its own state.
/// [`CoreAdapter`](crate::core_adapter::CoreAdapter) is the implementation for
/// cardo graphs.
pub trait DispatchAdapter: Send + 'static {
    /// Takes one step of a registry change shared by several owners. The
    /// default refuses `invalid_input`.
    fn registry_phase(
        &mut self,
        _phase: RegistryPhase,
    ) -> Result<Vec<AdapterChange>, DispatchFailure> {
        Err(dispatch_failure(
            "invalid_input",
            "adapter has no App registry composition",
        ))
    }

    /// Whether this command publishes a result settlement event. Candidate
    /// previews can answer without adding anything to the event stream.
    fn emits_settlement(&self, _command: &KernelCommand) -> bool {
        true
    }

    /// Whether the effect this adapter advertises for the command's
    /// operation is `read`. The owner asks once, at admission, and keeps the
    /// answer until the command settles: a successful read's settlement
    /// omits its `value` (wire v3 §11). The default reads the registry only.
    fn reads(&mut self, command: &KernelCommand) -> bool {
        self.inspect_registry()
            .ok()
            .flatten()
            .is_some_and(|registry| {
                registry
                    .operations()
                    .get(&command.operation)
                    .is_some_and(|entry| {
                        entry.declaration.effect == cardo_core::registry::OperationEffect::Read
                    })
            })
    }

    /// Whether this admitted command may answer after later wire requests.
    fn holds(&self, _command: &KernelCommand) -> bool {
        false
    }
    /// Called once with the owner's configuration, before any dispatch.
    fn configure(&mut self, _config: &RuntimeConfig) {}
    /// Installed once before the owner loop starts. Signal after publishing
    /// asynchronous work for `poll_changes`; wake hints may coalesce.
    fn set_owner_waker(&mut self, _waker: OwnerWaker) {}
    /// The next time `poll_changes` needs to run even without a wake hint.
    /// Adapters without notifications still use the configured idle tick.
    fn next_deadline(&self) -> Option<std::time::Instant> {
        None
    }
    /// The key `command` carries when its operation declares idempotency
    /// (`docs/cardo-wire-v3.md` §16); the owner claims it before dispatch.
    fn idempotency(&self, _command: &KernelCommand) -> Option<IdempotencyKey> {
        None
    }
    /// The outcome of a command whose pending work was suppressed by a cancel.
    fn cancelled_command_outcome(&self) -> CommandOutcome {
        CommandOutcome::Unavailable {
            failure: dispatch_failure("cancelled", "work was suppressed by cancellation"),
        }
    }
    /// Starts the work a dispatch left pending. The default hands it to the
    /// owner's [`WorkExecutor`].
    fn start_work(
        &mut self,
        work: WorkRequest,
        completion: Sender<WorkCompletion>,
        executor: &dyn WorkExecutor,
    ) -> Result<(), ExecutorFailure> {
        executor.start(work, completion)
    }
    /// Optional out-of-band interruption for a blocking worker call.
    fn interrupt_handle(&self) -> Option<Arc<dyn Fn(CommandId) -> bool + Send + Sync>> {
        None
    }
    /// The owner's count of live-class subscribers, whenever it changes
    /// (docs/cardo-subscriptions-v1.md §7).
    fn live_subscribers(&mut self, _count: usize) {}
    /// Applies `policy` before a shutdown begins. A success must carry
    /// `shutdown_persistence`; a refusal leaves the owner running.
    fn apply_shutdown_policy(
        &mut self,
        command_id: CommandId,
        policy: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure>;
    /// Runs a command that has no fence. An error refuses it.
    fn dispatch(
        &mut self,
        command_id: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure>;
    /// Runs a command that has a fence. The owner has already checked the
    /// fence's `host_incarnation`; the adapter checks the rest.
    fn dispatch_guarded(
        &mut self,
        command_id: CommandId,
        fence: TargetFence,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure>;
    /// Continues a command whose work finished. An error settles it
    /// [`CommandOutcome::Uncertain`].
    fn complete_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure>;
    /// Abandons pending work. An error settles the cancel request `Uncertain`
    /// and leaves the command pending.
    fn cancel_work(&mut self, work_id: WorkId) -> Result<AdapterCancelReport, DispatchFailure>;
    /// Collects changes that no command made. Runs after a wake, at
    /// [`next_deadline`](Self::next_deadline) and at least once per idle
    /// interval. An error is ignored.
    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure>;
    /// Read-only catalogue inspection for wire admission. It is not a
    /// command: no id, settlement, cursor movement or event. An adapter
    /// without this opening keeps the wire's registry.discover fallback.
    fn inspect_discovery(&mut self) -> Result<Option<Value>, DispatchFailure> {
        Ok(None)
    }
    /// The exact immutable current registry, without a command or settlement.
    /// Adapters without a registry keep the default absence.
    fn inspect_registry(
        &mut self,
    ) -> Result<Option<Arc<cardo_core::RegistrySnapshot>>, DispatchFailure> {
        Ok(None)
    }
    /// Check whether current results still hold, and return the resulting
    /// changes. Runs before a snapshot or a ring cursor is read.
    fn before_snapshot(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        Ok(Vec::new())
    }
    /// Like [`before_snapshot`](Self::before_snapshot), for a caller that
    /// reads only `graph`. The default reduces every graph's observations.
    fn before_graph_snapshot(
        &mut self,
        _graph: &str,
    ) -> Result<Vec<AdapterChange>, DispatchFailure> {
        self.before_snapshot()
    }
    /// Flush owner-side changes after every dispatch and completed work, even
    /// if the dispatch refused or its handler panicked.
    fn after_dispatch(&mut self) -> Vec<AdapterChange> {
        Vec::new()
    }
    /// Reads the adapter's present state for a snapshot or a new subscription.
    fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure>;
    /// [`snapshot`](Self::snapshot) for a caller that drops every graph's
    /// nodes, such as `resync {nodes: false}`. The default reads them anyway;
    /// an adapter that can leave them out saves that work.
    fn snapshot_without_nodes(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        self.snapshot()
    }
    /// One graph for a reader that wants some of its nodes, such as
    /// `graph.query`. The default takes it from [`snapshot`](Self::snapshot),
    /// which serialises every node of every graph on the owner. An adapter that
    /// wraps another and changes its snapshot makes the same change here.
    fn graph_snapshot(&mut self, graph: &str) -> Result<GraphSnapshot, DispatchFailure> {
        let mut snapshot = self.snapshot()?;
        Ok(GraphSnapshot {
            readback: snapshot.graphs.remove(graph),
            nodes: None,
            registry_generation: snapshot.registry_generation,
        })
    }
    /// Releases the adapter's resources after the participant has stopped, and
    /// returns the last changes to publish.
    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure>;
}
