//! Binds core graphs and operations to the owner thread that
//! [`crate::service`] runs. [`CoreAdapter`] holds the open graphs, the registry
//! and the providers' workers. Worker calls run off the owner thread.

pub mod batch;
mod derived_reports;
pub mod discovery;
mod dispatch;
mod graph_files;
mod graph_targets;
mod ingest;
pub mod migrations;
mod node_verbs;
mod owner;
mod refusals;
pub mod resources;
mod sourced;
const SUBSCRIPTIONS_STATUS: &str = "subscriptions.status";
#[cfg(feature = "store")]
mod subscriptions;
mod work;

use crate::ingest::Bindings;
use crate::lane::{QUEUED_WORK_KIND, WriteLanes};
pub use crate::operation::OperationBinding;
use crate::operation::OperationBindings;
use crate::service::*;
use cardo_core::graph::{Graph, HistoryPolicy, Origin, Rules, Stage};
use cardo_core::graph_data::Node;
use cardo_core::persist::{self, FileStore, Format};
use cardo_core::{Context, Fence, ProviderDeclarations, Refusal, Registry, Target, Violation};
use cardo_execution::source::SourceProcess;
use cardo_execution::worker::{WorkerAbort, WorkerBackend, WorkerConfiguration, WorkerRuntime};
use crossbeam_channel::{Receiver, Sender};
pub(crate) use node_verbs::is_verb as is_node_verb;
pub(crate) use refusals::{OUTPUT_VIOLATIONS, input_refused};
pub use refusals::{activation_rooted, output_refused, refuse_built_in_names, refused};
use refusals::{
    argument_refused, failure, handler_failure, invalid_handler_output, rooted, stale, stale_at,
    violation_json,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
pub use sourced::WorkerSource;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

/// One replaceable, bounded extension call. The process backend kills a timed
/// out child; the owner discards its staged candidate on every error.
pub trait WorkerCall: Send {
    /// Tells the worker its owner's name and how to announce changes. Called
    /// before the first registry snapshot, only on an owner that
    /// [`CoreAdapter::owner_name`] named.
    fn owner_context(&mut self, _name: &str, _announcer: Announcer) {}

    /// Install this call's immutable registry generation. Module processes
    /// send it once per generation, never as part of each operation's input.
    fn registry(
        &mut self,
        _snapshot: Arc<cardo_core::RegistrySnapshot>,
        _timeout: Duration,
    ) -> Result<(), DispatchFailure> {
        Ok(())
    }

    /// Runs `operation` on `input` and answers its result or refusal. The call
    /// is bounded by `timeout`.
    fn call(
        &mut self,
        operation: &str,
        input: Value,
        timeout: Duration,
    ) -> Result<Value, DispatchFailure>;
    /// A serial process with its own queue can receive calls at owner
    /// admission, before any thread scheduling or lock wait.
    fn queued_calls(&self) -> Option<QueuedCalls> {
        None
    }

    /// Makes independent workers for calls that need not wait for the serial
    /// one. It is captured when the worker starts, so dispatch takes no lock
    /// on the serial worker.
    fn fork_factory(&self) -> Option<CallFactory> {
        None
    }
    /// [`fork_factory`](Self::fork_factory) with the command's id, which a
    /// worker overrides to attribute its events. The default ignores the id.
    fn contextual_fork_factory(&self) -> Option<ContextualCallFactory> {
        self.fork_factory().map(|factory| {
            Arc::new(move |op: &str, caller: &Value, _command| factory(op, caller))
                as ContextualCallFactory
        })
    }
    /// Independent work supplies a cancellation signal before its thread starts.
    fn call_cancel(&self) -> Option<CallCancel> {
        None
    }
    /// Ends the worker. Called off the owner thread, after any call in
    /// progress, when the worker is replaced, its provider is disabled or the
    /// owner stops.
    fn shutdown(&mut self);
    /// Rewrites one node's payload from schema version `from` to the next.
    /// `None` when the worker has no such migration. It is internal: discovery
    /// doesn't list it and the wire can't call it.
    fn migrate(
        &mut self,
        _type_name: &str,
        _from: u64,
        _payload: Value,
        _timeout: Duration,
    ) -> Option<Result<Value, DispatchFailure>> {
        None
    }

    /// A handle that kills a call in progress from another thread. `None` when
    /// the worker can't be killed.
    fn abort_handle(&self) -> Option<WorkerAbort> {
        None
    }
    /// Called on the call's thread once its completion has been handed to
    /// the owner. A request the owner receives after this sees the call's
    /// outcome applied first, which is how a module's unload drains.
    fn finished(&mut self) {}
}

/// A change the kernel announces on the owner's event stream from outside a
/// command: a module's hot reload, a program's warm restart
/// (`docs/cardo-lattice-v1.md` §3.6) or a tracked call's progress (§3.10). The
/// owner emits each on its next poll, which the announcement wakes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Announcement {
    /// `registry.reloaded`.
    RegistryReloaded,
    /// `call.started`: a tracked call was admitted.
    CallStarted,
    /// `call.progress`: a tracked call reported progress.
    CallProgress,
    /// `call.ended`: a tracked call finished, failed or was cancelled.
    CallEnded,
    /// `program.restarted`.
    ProgramRestarted,
}

/// Sends [`Announcement`]s to one owner; clones share the owner.
#[derive(Clone)]
pub struct Announcer {
    sender: Sender<(Announcement, Value)>,
    waker: Arc<Mutex<Option<OwnerWaker>>>,
}

impl Announcer {
    /// Emits `kind` with `detail` on the owner's kernel lane. `detail`'s
    /// `generation`, when it is a number, is the event's registry generation.
    pub fn announce(&self, kind: Announcement, detail: Value) {
        if self.sender.send((kind, detail)).is_ok()
            && let Some(waker) = &*self.waker.lock().unwrap_or_else(|p| p.into_inner())
        {
            waker.wake();
        }
    }
}

impl<T: WorkerBackend> WorkerCall for T {
    fn call(
        &mut self,
        operation: &str,
        input: Value,
        timeout: Duration,
    ) -> Result<Value, DispatchFailure> {
        self.call_bounded(operation, input, timeout)
            .map_err(|e| DispatchFailure {
                code: e.code,
                message: e.message,
                details: e.details,
            })
    }
    fn shutdown(&mut self) {
        WorkerBackend::shutdown(self);
    }
    fn abort_handle(&self) -> Option<WorkerAbort> {
        WorkerBackend::abort_pid(self).map(|pid| WorkerAbort { pid })
    }
}

/// What a Rust handler answers.
pub struct OperationResult<E> {
    /// The result, checked against the operation's output schema.
    pub value: Value,
    /// The edits to commit; `None` proposes nothing. A read operation that
    /// proposes edits refuses.
    pub edits: Option<Vec<E>>,
}

impl<E> OperationResult<E> {
    /// A result that proposes no edits.
    pub fn read(value: Value) -> Self {
        Self { value, edits: None }
    }
    /// A result with the edits to commit.
    pub fn write(value: Value, edits: Vec<E>) -> Self {
        Self {
            value,
            edits: Some(edits),
        }
    }
}

/// The [`DispatchAdapter`] for core graphs: one owner's open graphs, registry
/// and workers. A product supplies its rules `D` and a strict decoder for the
/// edits workers propose. No domain vocabulary is compiled into this crate.
pub struct CoreAdapter<D: Rules + Send + 'static>
where
    D::Edit: Send,
{
    graphs: BTreeMap<String, Graph<D>>,
    /// Each open graph's persistence mode, saved baseline and owned locks.
    backings: BTreeMap<String, graph_files::Backing>,
    graphs_directory: Option<PathBuf>,
    graph_locks: Option<PathBuf>,
    derived: Option<Box<dyn crate::derived::DerivedWork<D>>>,
    provider_reads: Option<
        Arc<
            dyn Fn(Arc<cardo_core::RegistrySnapshot>) -> crate::derived::ProviderReads
                + Send
                + Sync,
        >,
    >,
    registry: Registry,
    owner_name: Option<String>,
    pending_programs: Option<Arc<dyn Fn() -> BTreeSet<String> + Send + Sync>>,
    registry_coordinator:
        Option<Arc<dyn Fn(KernelCommand) -> Result<Value, DispatchFailure> + Send + Sync>>,
    registry_prepared: Option<(
        Arc<RegistryUpdate>,
        Option<WorkerInstance>,
        Vec<(String, Stage<D::Edit>)>,
        Vec<AdapterChange>,
        BTreeMap<String, cardo_core::WholeGraphFence>,
    )>,
    migrations: BTreeMap<(String, Option<u64>), migrations::Migration>,
    rules: Arc<dyn Fn() -> D + Send + Sync>,
    decode_edits: Arc<dyn Fn(Value) -> Result<Vec<D::Edit>, Refusal> + Send + Sync>,
    bindings: OperationBindings<Graph<D>, Context, OperationResult<D::Edit>, Refusal>,
    worker_configs: BTreeMap<String, WorkerConfiguration>,
    in_process: BTreeMap<String, WorkerFactory>,
    /// Workers found at run time by provider (`sourced.rs`).
    worker_source: Option<WorkerSource>,
    sourced_app_edits: bool,
    graph_validator: Option<cardo_core::graph::GraphValidator>,
    registry_changed: Option<Arc<dyn Fn(&str, bool, u64) + Send + Sync>>,
    call_workers: BTreeMap<String, WorkerInstance>,
    /// Providers whose worker came from the source.
    sourced: BTreeSet<String>,
    workers: BTreeMap<String, WorkerInstance>,
    source_workers: BTreeMap<String, WorkerConfiguration>,
    sources: BTreeMap<crate::ingest::BindingKey, SourceBinding>,
    timeout: Duration,
    format: Option<Format>,
    active_call: Arc<Mutex<BTreeMap<CommandId, (WorkerAbort, Arc<AtomicBool>)>>>,
    pending: BTreeMap<WorkId, Pending<D::Edit>>,
    call_cancels: Arc<Mutex<BTreeMap<CommandId, CallCancel>>>,
    lanes: WriteLanes<LaneWork>,
    completion: Option<Sender<WorkCompletion>>,
    ingest: Bindings,
    /// What each graph's ingested nodes are stamped with, by graph.
    ingest_indexes: BTreeMap<String, ingest::Index>,
    ingest_runs: (Sender<ingest::RunResult>, Receiver<ingest::RunResult>),
    /// Parked ingest commits, by their lane work id.
    ingest_turns: BTreeSet<WorkId>,
    /// Ingest commits the lane was handed to; the next poll commits each
    /// and releases its lane.
    ingest_holding: Vec<(String, ingest::RunResult)>,
    /// The event ring bound the runtime was composed with (`docs/cardo-wire-v3.md` §11).
    ring: discovery::RingBound,
    /// The ledger sources discovery declares (`docs/cardo-wire-v3.md` §13).
    ledger_sources: crate::ledger::LedgerSources,
    /// `resource.attach` answers, by attachable node type (`docs/cardo-wire-v3.md` §29).
    attachers: BTreeMap<String, resources::Attacher>,
    /// The cursored subscriptions discovery lists and
    /// `subscriptions.status` reports (subscriptions spec §7).
    #[cfg(feature = "store")]
    subscriptions: Option<cardo_store::subscribe::SubscriptionRegistry>,
    /// The owner's live-class subscriber count.
    live_subscribers: usize,
    /// The runtime's wall clock, which `live_until` is compared with
    /// (projections v1 §4).
    clock: crate::clock::Clock,
    /// Graphs only ingest may write (projections v1 §5).
    ingest_only: BTreeSet<String>,
    /// Each graph's last `bootstrapping` flag (projections v1 §5), so a
    /// change of it is an event.
    flags: BTreeMap<String, bool>,
    /// The deadline of one `graph.batch`, in seconds (lattice §5.7).
    batch_seconds: u64,
    batch_cache: bool,
    batch_connections: Vec<std::sync::Weak<Mutex<Option<Box<dyn std::any::Any + Send>>>>>,
    /// What [`Announcer`]s send, emitted at the next poll.
    announced: (
        Sender<(Announcement, Value)>,
        Receiver<(Announcement, Value)>,
    ),
    waker: Arc<Mutex<Option<OwnerWaker>>>,
}

/// What waits in a graph's write lane: a command, or an ingest run's
/// commit (ingest spec §3.4: only the commit enters the lane).
enum LaneWork {
    Command(Option<TargetFence>, KernelCommand),
    Ingest(ingest::RunResult),
    /// A sourced handler's proposal (`sourced.rs`).
    Proposal(sourced::Proposal),
}

struct SourceBinding {
    provider: String,
    process: SourceProcess,
}

/// Makes an in-process worker (projections v1 §1).
pub type WorkerFactory = Arc<dyn Fn() -> Box<dyn WorkerCall> + Send + Sync>;

/// Makes an independent worker for one call, given its operation and caller.
/// `None` selects the provider's serial worker.
pub type CallFactory =
    Arc<dyn Fn(&str, &Value) -> Result<Option<Box<dyn WorkerCall>>, DispatchFailure> + Send + Sync>;

/// A [`CallFactory`] that also receives the id of the command it serves.
pub type ContextualCallFactory = Arc<
    dyn Fn(&str, &Value, CommandId) -> Result<Option<Box<dyn WorkerCall>>, DispatchFailure>
        + Send
        + Sync,
>;

/// Queues one call: its operation, input, timeout and completion.
pub type QueuedCalls = Arc<dyn Fn(String, Value, Duration, CallCompletion) + Send + Sync>;
/// Takes a queued call's answer, once.
pub type CallCompletion = Box<dyn FnOnce(Result<Value, DispatchFailure>) + Send>;

/// Cancels one independent call and answers the refusal its command settles
/// with.
pub type CallCancel = Arc<dyn Fn() -> DispatchFailure + Send + Sync>;

struct WorkerInstance {
    fork: Option<ContextualCallFactory>,
    queue: Option<QueuedCalls>,
    call: Arc<Mutex<Box<dyn WorkerCall>>>,
    /// `None` for an in-process worker, which no one can kill.
    abort: Option<WorkerAbort>,
}

#[derive(Clone)]
struct StageCheck {
    provider: String,
    check: String,
    value: Value,
    path: String,
    by_type: bool,
    named: bool,
}

enum Pending<E> {
    Registry {
        command: KernelCommand,
    },
    Operation {
        graph_id: String,
        target: Target,
        operation: String,
        generation: u64,
        output: cardo_core::Schema,
        read_fence: Option<cardo_core::WholeGraphFence>,
        /// The command's cause, for the commit after the worker answers.
        cause: Option<Value>,
    },
    Check {
        graph_id: String,
        stage: Stage<E>,
        checks: Vec<StageCheck>,
        violations: Vec<Value>,
        index: usize,
        value: Option<Value>,
        dry_run: bool,
        preview: Option<batch::Preview<E>>,
    },
    /// A queued batch waiting on one call's worker (`batch.rs`).
    Batch {
        run: Box<batch::BatchRun<E>>,
        output: cardo_core::Schema,
    },
    /// A sourced handler's call, which holds no lane (`sourced.rs`).
    Sourced(sourced::Sourced),
}

impl<E> Pending<E> {
    /// The graph whose write lane the pending work holds; a sourced call
    /// holds none (its commit takes the lane itself).
    fn graph_id(&self) -> Option<&str> {
        match self {
            Pending::Operation { graph_id, .. } | Pending::Check { graph_id, .. } => Some(graph_id),
            Pending::Batch { run, .. } => Some(run.graph_id()),
            Pending::Sourced(_) | Pending::Registry { .. } => None,
        }
    }
}

/// The most ids one `ids.provision` reserves; a larger count is refused
/// rather than allocated.
pub const MAX_PROVISION: usize = 10_000;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProposedBatch {
    fence: Fence,
    generation: u64,
    edits: Value,
    value: Value,
}
#[derive(Serialize)]
struct Snapshot<'a> {
    fence: cardo_core::WholeGraphFence,
    generation: u64,
    nodes: Vec<&'a Node>,
    /// The committed owner graph's history at `fence` (wire v3 §6.1).
    history: HistoryReadback,
}

impl<D: Rules + Send + 'static> CoreAdapter<D>
where
    D::Edit: Send,
{
    /// An adapter with no graphs and only cardo's base declarations. `rules`
    /// makes the validation each graph uses, `decode_edits` reads the edits a
    /// worker proposes, and `timeout` bounds each worker call.
    pub fn new(
        rules: impl Fn() -> D + Send + Sync + 'static,
        decode_edits: impl Fn(Value) -> Result<Vec<D::Edit>, Refusal> + Send + Sync + 'static,
        timeout: Duration,
    ) -> Self {
        Self {
            graphs: BTreeMap::new(),
            backings: BTreeMap::new(),
            graphs_directory: None,
            graph_locks: None,
            derived: None,
            provider_reads: None,
            migrations: BTreeMap::new(),
            owner_name: None,
            registry_coordinator: None,
            pending_programs: None,
            registry_prepared: None,
            registry: Registry::with_base(vec![discovery::base_declarations(
                ingest::cursor_declarations(),
            )])
            .expect("the base declarations compose"),
            rules: Arc::new(rules),
            decode_edits: Arc::new(decode_edits),
            bindings: OperationBindings::default(),
            workers: BTreeMap::new(),
            worker_configs: BTreeMap::new(),
            in_process: BTreeMap::new(),
            worker_source: None,
            sourced_app_edits: true,
            graph_validator: None,
            registry_changed: None,
            call_workers: BTreeMap::new(),
            sourced: BTreeSet::new(),
            source_workers: BTreeMap::new(),
            sources: BTreeMap::new(),
            timeout,
            format: None,
            active_call: Arc::new(Mutex::new(BTreeMap::new())),
            pending: BTreeMap::new(),
            call_cancels: Arc::default(),
            lanes: WriteLanes::default(),
            completion: None,
            ingest: Bindings::default(),
            ingest_runs: crossbeam_channel::unbounded(),
            ingest_turns: BTreeSet::new(),
            ingest_indexes: BTreeMap::new(),
            ingest_holding: Vec::new(),
            ring: discovery::RingBound {
                events: 0,
                bytes: 0,
            },
            attachers: BTreeMap::new(),
            ledger_sources: Default::default(),
            #[cfg(feature = "store")]
            subscriptions: None,
            live_subscribers: 0,
            clock: crate::clock::system(),
            ingest_only: BTreeSet::new(),
            flags: BTreeMap::new(),
            batch_seconds: batch::DEFAULT_SECONDS,
            batch_cache: true,
            batch_connections: Vec::new(),
            announced: crossbeam_channel::unbounded(),
            waker: Arc::default(),
        }
    }
    /// A sender of [`Announcement`]s to this owner, for the kernel to keep.
    pub fn announcer(&self) -> Announcer {
        Announcer {
            sender: self.announced.0.clone(),
            waker: self.waker.clone(),
        }
    }
    /// The wall clock ingest compares `live_until` with (projections v1
    /// §4); the system clock by default.
    pub fn with_clock(mut self, clock: crate::clock::Clock) -> Self {
        self.clock = clock;
        self
    }
    /// The saved-file format. Without one, reading saved content, per-commit
    /// persistence and saving refuse `format_required`.
    pub fn with_format(mut self, format: Format) -> Self {
        self.format = Some(format);
        self
    }

    /// Bind a Rust handler to an operation. A second handler for the same
    /// operation refuses `duplicate_operation`.
    pub fn bind(
        &mut self,
        binding: OperationBinding<Graph<D>, Context, OperationResult<D::Edit>, Refusal>,
    ) -> Result<(), DispatchFailure> {
        self.bindings
            .bind(binding)
            .map_err(|duplicate| failure("duplicate_operation", &duplicate.0))
    }
    /// Compose the `resource.attach` answer for nodes of `type_name`, a type
    /// some provider declares `attachable` (`docs/cardo-wire-v3.md` §29).
    pub fn attacher(
        &mut self,
        type_name: impl Into<String>,
        attacher: impl Fn(&Node, &str) -> Result<resources::Attachment, DispatchFailure>
        + Send
        + Sync
        + 'static,
    ) {
        self.attachers
            .insert(type_name.into(), std::sync::Arc::new(attacher));
    }
    /// Register a provider's request worker configuration. The process is
    /// created on enable and replaced when that provider reloads.
    pub fn worker(&mut self, provider: impl Into<String>, config: WorkerConfiguration) {
        let provider = provider.into();
        self.in_process.remove(&provider);
        self.worker_configs.insert(provider, config);
    }
    /// Register a provider whose calls a Rust [`WorkerCall`] answers in this
    /// process (projections v1 §1), with [`worker`](Self::worker)'s
    /// lifecycle: `factory` makes it on enable and again on reload. Calls
    /// run off the owner thread, and a panic in one ends the process. cardo
    /// can't kill a thread, so the worker honours the `timeout` it is passed
    /// and answers `worker_timeout` itself; a call that overruns is awaited,
    /// and `ingest.status` shows it running.
    pub fn in_process_worker(
        &mut self,
        provider: impl Into<String>,
        factory: impl Fn() -> Box<dyn WorkerCall> + Send + Sync + 'static,
    ) {
        let provider = provider.into();
        self.worker_configs.remove(&provider);
        self.in_process.insert(provider, Arc::new(factory));
    }
    /// Serve one operation with its own worker, apart from its provider's. Its
    /// calls are served like a [`WorkerSource`]'s.
    pub fn call_worker(&mut self, operation: String, call: Box<dyn WorkerCall>) {
        self.call_workers.insert(
            operation,
            WorkerInstance {
                fork: call.contextual_fork_factory(),
                queue: call.queued_calls(),
                abort: call.abort_handle(),
                call: Arc::new(Mutex::new(call)),
            },
        );
    }

    /// Whether a module's proposals may use the product's edit decoder; true by
    /// default. A kernel with only the core decoder turns this off, so an
    /// unknown edit kind in a module's proposal is refused as such.
    pub fn with_sourced_app_edits(mut self, enabled: bool) -> Self {
        self.sourced_app_edits = enabled;
        self
    }

    /// Workers for providers enabled at run time, asked for by provider
    /// name at `registry.enable` and `registry.reload` when no configured
    /// or in-process worker serves it. Such calls hold no lane and propose
    /// core or product edits under recorded reads (`sourced.rs`).
    pub fn worker_source(&mut self, source: WorkerSource) {
        self.worker_source = Some(source);
    }
    /// Call `changed` on the owner thread after this adapter enables, reloads
    /// or disables a provider, with the provider, whether it is enabled, and
    /// the new generation. Not called when [`app_registry`](Self::app_registry)
    /// moved those operations to a coordinator.
    pub fn registry_changed(&mut self, changed: Arc<dyn Fn(&str, bool, u64) + Send + Sync>) {
        self.registry_changed = Some(changed);
    }
    /// Whole-graph rules added to every graph, open now or later. Each graph
    /// enforces them on loads and stages.
    pub fn graph_validator(&mut self, validator: cardo_core::graph::GraphValidator) {
        for graph in self.graphs.values_mut() {
            graph.set_validator(Some(validator.clone()));
        }
        self.graph_validator = Some(validator);
    }
    /// The name later passed to workers' [`WorkerCall::owner_context`].
    pub fn owner_name(&mut self, name: &str) {
        self.owner_name = Some(name.into());
    }
    /// A copy of the current registry.
    pub fn registry_catalog(&self) -> Registry {
        self.registry.clone()
    }
    /// Start from a kernel's shared `registry`, and send each `registry.enable`,
    /// `registry.reload` and `registry.disable` to `coordinator`, which runs on
    /// its own thread.
    pub fn app_registry(
        &mut self,
        registry: Registry,
        coordinator: Arc<dyn Fn(KernelCommand) -> Result<Value, DispatchFailure> + Send + Sync>,
    ) {
        self.registry = registry;
        self.registry_coordinator = Some(coordinator);
    }
    /// Names the operations whose programs have yet to publish their
    /// declarations. A call to one refuses `program_unavailable`.
    pub fn pending_programs(&mut self, pending: Arc<dyn Fn() -> BTreeSet<String> + Send + Sync>) {
        self.pending_programs = Some(pending);
    }

    /// Start a worker for each provider in `endpoints` and give it the current
    /// registry. Their calls are served like a [`WorkerSource`]'s.
    pub fn app_endpoints(
        &mut self,
        endpoints: &BTreeMap<String, WorkerFactory>,
    ) -> Result<(), DispatchFailure> {
        for (provider, factory) in endpoints {
            let mut call = factory();
            if let Some(name) = &self.owner_name {
                call.owner_context(name, self.announcer());
            }
            call.registry(self.registry.snapshot(), self.timeout)?;
            self.sourced.insert(provider.clone());
            self.workers.insert(
                provider.clone(),
                WorkerInstance {
                    fork: call.contextual_fork_factory(),
                    queue: call.queued_calls(),
                    abort: call.abort_handle(),
                    call: Arc::new(Mutex::new(call)),
                },
            );
        }
        Ok(())
    }
    /// Starts a worker for each provider with operations this owner has no
    /// local handler for. A single-owner kernel must serve its whole registry,
    /// so a provider without a worker refuses. A routed kernel's owners serve
    /// different parts of the shared registry (lattice §9.2.2): an
    /// operation with no local handler and no worker is unserved on that
    /// owner, and a call to it refuses `worker_unknown`.
    pub fn ready_app_workers(&mut self, routed: bool) -> Result<(), DispatchFailure> {
        let providers: BTreeSet<_> = self
            .registry
            .snapshot()
            .operations()
            .iter()
            .filter(|(name, entry)| {
                entry.provider != "cardo"
                    && self.bindings.get(name).is_none()
                    && !self.call_workers.contains_key(*name)
                    && !(self.derived.is_some() && entry.provider == "job")
            })
            .map(|(_, entry)| entry.provider.clone())
            .collect();
        for provider in providers {
            if self.workers.contains_key(&provider) {
                continue;
            }
            match self.start_worker(&provider)? {
                Some(worker) => {
                    self.workers.insert(provider, worker);
                }
                None if routed => {}
                None => return Err(failure("worker_configuration_missing", &provider)),
            }
        }
        self.publish_registry();
        Ok(())
    }
    /// The process configuration that `provider`'s declared ingest sources run
    /// under (ingest spec §5).
    pub fn source_worker(&mut self, provider: impl Into<String>, config: WorkerConfiguration) {
        self.source_workers.insert(provider.into(), config);
    }
    /// Declares `sources` in discovery (`docs/cardo-wire-v3.md` §13). Hand the same value
    /// to the wire server, which serves them.
    pub fn ledger_sources(&mut self, sources: crate::ledger::LedgerSources) {
        self.ledger_sources = sources;
    }
    /// Installs this owner's derived-work service. Panics if it has one.
    pub fn derived(&mut self, service: impl crate::derived::DerivedWork<D> + 'static) {
        assert!(self.derived.is_none(), "one derived service per owner");
        self.derived = Some(Box::new(service));
    }

    /// Tells the derived-work service the kernel's module directories.
    pub fn derived_directories(&mut self, directories: &[PathBuf]) {
        if let Some(service) = &mut self.derived {
            service.directories(directories);
        }
    }

    /// How derived work reads from providers: `reads` makes the capability for
    /// one registry snapshot.
    pub fn provider_reads(
        &mut self,
        reads: Arc<
            dyn Fn(Arc<cardo_core::RegistrySnapshot>) -> crate::derived::ProviderReads
                + Send
                + Sync,
        >,
    ) {
        self.provider_reads = Some(reads);
    }

    fn wire_discovery(&self, protocol3: bool) -> Value {
        let mut discovery = self.discovery();
        if protocol3 {
            discovery::protocol3(
                &mut discovery,
                &self.registry.snapshot(),
                self.batch_seconds(),
            );
            discovery["graphs"] = json!(self.graphs.keys().collect::<Vec<_>>());
            discovery["feeds"] = self.app_feed_declarations();
            if let Some(pending) = &self.pending_programs {
                discovery["__pending_programs"] = json!(pending());
            }
        }
        discovery
    }

    /// Lists `registry`'s cursored subscriptions in discovery and answers
    /// `subscriptions.status` from it (subscriptions spec §7). The product
    /// passes the same registry to `subscribe_*` and `watch_cursors`.
    #[cfg(feature = "store")]
    pub fn subscriptions(&mut self, registry: cardo_store::subscribe::SubscriptionRegistry) {
        self.subscriptions = Some(registry);
    }
    /// `registry.discover`'s result (`docs/cardo-wire-v3.md` §4 and §13), with `sources`,
    /// and `subscriptions` when a registry is composed (subscriptions §7).
    pub fn discovery(&self) -> Value {
        let mut discovery = discovery::project_with(
            &self.registry.snapshot(),
            self.ring,
            #[cfg(feature = "store")]
            self.subscriptions.is_some(),
            #[cfg(not(feature = "store"))]
            false,
        );
        discovery["sources"] = self.ledger_sources.discovery(&discovery["ring"]);
        #[cfg(feature = "store")]
        if let Some(registry) = &self.subscriptions {
            discovery["subscriptions"] = subscriptions::discovery(registry, self.live_subscribers);
        }
        discovery
    }
    /// The same declarations supply agent tool names and input schemas, in
    /// the `{name, provider, input, output}` shape the agent crates read.
    /// The generic `node.*` verbs are included, so generated tools can write
    /// any `edits: generic` type (`docs/cardo-wire-v3.md` §14).
    pub fn agent_tools(&self) -> Value {
        let mut tools = discovery::tools(node_verbs::VERBS);
        tools.extend(
            self.registry
                .snapshot()
                .operations()
                .iter()
                .map(|(name, entry)| {
                    json!({
                        "name": name, "provider": entry.provider, "input": entry.declaration.input,
                        "output": entry.declaration.output
                    })
                }),
        );
        Value::Array(tools)
    }

    fn context(&self) -> Context {
        self.registry.context()
    }
}
