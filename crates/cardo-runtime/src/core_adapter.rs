//! Core graphs and operation bindings on the existing service owner.
//! Extension calls leave the owner through a per-graph write lane.

pub mod batch;
pub mod discovery;
mod graph_files;
mod ingest;
pub mod migrations;
mod node_verbs;
pub mod resources;
mod sourced;
mod subscriptions;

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
    fn owner_context(&mut self, _name: &str, _announcer: Announcer) {}

    /// Install this call's immutable registry generation. Directory processes
    /// send it once per generation, never as part of each operation's input.
    fn registry(
        &mut self,
        _snapshot: Arc<cardo_core::RegistrySnapshot>,
        _timeout: Duration,
    ) -> Result<(), DispatchFailure> {
        Ok(())
    }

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

    /// Captured without taking the serial worker lock at dispatch time.
    fn fork_factory(&self) -> Option<CallFactory> {
        None
    }
    /// Existing factories ignore owner-event attribution unless they opt in.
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
    fn shutdown(&mut self);
    /// Pure internal rewrite, absent from operation discovery and wire dispatch.
    fn migrate(
        &mut self,
        _type_name: &str,
        _from: u64,
        _payload: Value,
        _timeout: Duration,
    ) -> Option<Result<Value, DispatchFailure>> {
        None
    }

    fn abort_handle(&self) -> Option<WorkerAbort> {
        None
    }
    /// Called on the call's thread once its completion has been handed to
    /// the owner. A request the owner receives after this sees the call's
    /// outcome applied first, which is how a directory's unload drains
    /// (cardo-app `dir.rs`).
    fn finished(&mut self) {}
}

/// A change the app announces on the owner's event stream from outside a
/// command: a directory's hot reload and a program's warm restart (design
/// `cardo-lattice-v1.md` §3.6). The owner emits each on its next poll, which
/// the announcement wakes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Announcement {
    /// `registry.reloaded`.
    RegistryReloaded,
    CallStarted,
    CallProgress,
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

pub struct OperationResult<E> {
    pub value: Value,
    pub edits: Option<Vec<E>>,
}

impl<E> OperationResult<E> {
    pub fn read(value: Value) -> Self {
        Self { value, edits: None }
    }
    pub fn write(value: Value, edits: Vec<E>) -> Self {
        Self {
            value,
            edits: Some(edits),
        }
    }
}

/// Product composition supplies its domain and a strict decoder for worker
/// proposed edits. No domain vocabulary is compiled into this crate.
pub struct CoreAdapter<D: Rules + Send + 'static>
where
    D::Edit: Send,
{
    graphs: BTreeMap<String, Graph<D>>,
    /// Each open graph's persistence mode, saved baseline and owned locks.
    backings: BTreeMap<String, graph_files::Backing>,
    graphs_directory: Option<PathBuf>,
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
    subscriptions: Option<cardo_store::subscribe::SubscriptionRegistry>,
    /// The owner's live-class subscriber count.
    live_subscribers: usize,
    /// The runtime's wall clock, which `live_until` is compared with
    /// (projections v1 §4).
    clock: crate::clock::Clock,
    /// Graphs only ingest may write (projections v1 §5).
    ingest_only: BTreeSet<String>,
    /// Each graph's last `bootstrapping` flag (§5, R2), for R3's events.
    flags: BTreeMap<String, bool>,
    /// The deadline of one `graph.batch`, in seconds (design §5.7).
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

/// Makes an in-process worker (projections v1 §1, B1).
pub type WorkerFactory = Arc<dyn Fn() -> Box<dyn WorkerCall> + Send + Sync>;

/// Makes an independent worker for one operation, or selects the serial worker.
pub type CallFactory =
    Arc<dyn Fn(&str, &Value) -> Result<Option<Box<dyn WorkerCall>>, DispatchFailure> + Send + Sync>;

pub type ContextualCallFactory = Arc<
    dyn Fn(&str, &Value, CommandId) -> Result<Option<Box<dyn WorkerCall>>, DispatchFailure>
        + Send
        + Sync,
>;

pub type QueuedCalls = Arc<dyn Fn(String, Value, Duration, CallCompletion) + Send + Sync>;
pub type CallCompletion = Box<dyn FnOnce(Result<Value, DispatchFailure>) + Send>;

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
struct OpenArgs {
    #[serde(rename = "document_id")]
    graph_id: String,
    #[serde(default)]
    history: Option<HistoryPolicy>,
    #[serde(default)]
    source: Option<PathBuf>,
    durability: Durability,
    /// Admits only observation types (semantics §2.12, ingest spec §2.2).
    #[serde(default)]
    rebuildable: bool,
    /// Only ingest runs may commit to it (projections v1 §5); requires
    /// `rebuildable`.
    #[serde(default)]
    ingest_only: bool,
    /// Replace the open graph of this id at this state (wire v3 §8.1.4).
    #[serde(default)]
    replace: Option<Expected>,
    /// With `replace`: unsaved explicit-save changes may be dropped.
    #[serde(default)]
    discard: bool,
}
/// A lifecycle guard: the state a close or replacement expects (§8.1.3).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Expected {
    session: String,
    revision: u64,
}
#[derive(Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
enum Durability {
    ExplicitSave {
        #[serde(default)]
        path: Option<PathBuf>,
    },
    PerCommit {
        path: PathBuf,
    },
    /// Never persisted; admits rebuildable inline content or opens empty.
    None,
}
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
    pub fn new(
        rules: impl Fn() -> D + Send + Sync + 'static,
        decode_edits: impl Fn(Value) -> Result<Vec<D::Edit>, Refusal> + Send + Sync + 'static,
        timeout: Duration,
    ) -> Self {
        Self {
            graphs: BTreeMap::new(),
            backings: BTreeMap::new(),
            graphs_directory: None,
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
            ingest_holding: Vec::new(),
            ring: discovery::RingBound {
                events: 0,
                bytes: 0,
            },
            attachers: BTreeMap::new(),
            ledger_sources: Default::default(),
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
    /// A sender of [`Announcement`]s to this owner, for the app to keep.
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
    pub fn with_format(mut self, format: Format) -> Self {
        self.format = Some(format);
        self
    }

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
    /// process (projections v1 §1, B1), with [`worker`](Self::worker)'s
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
    /// An independent operation, using sourced snapshot and result semantics.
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

    /// Whether directory proposals may use the supplied app edit decoder.
    /// Hosts with only the generic core decoder disable this to retain the
    /// directory unknown-kind refusal.
    pub fn with_sourced_app_edits(mut self, enabled: bool) -> Self {
        self.sourced_app_edits = enabled;
        self
    }

    /// Workers for providers enabled at run time, asked for by provider
    /// name at `registry.enable` and `registry.reload` when no configured
    /// or in-process worker serves it. Such calls hold no lane and propose
    /// core or app edits under recorded reads (`sourced.rs`).
    pub fn worker_source(&mut self, source: WorkerSource) {
        self.worker_source = Some(source);
    }
    /// Publish companion state only after a registry mutation succeeds, in
    /// the owner lane. The boolean is false for disable.
    pub fn registry_changed(&mut self, changed: Arc<dyn Fn(&str, bool, u64) + Send + Sync>) {
        self.registry_changed = Some(changed);
    }
    /// Graph-owned whole-graph rules, enforced by Graph on loads and stages.
    pub fn graph_validator(&mut self, validator: cardo_core::graph::GraphValidator) {
        for graph in self.graphs.values_mut() {
            graph.set_validator(Some(validator.clone()));
        }
        self.graph_validator = Some(validator);
    }
    fn start_worker(&mut self, provider: &str) -> Result<Option<WorkerInstance>, DispatchFailure> {
        self.sourced.remove(provider);
        if let Some(factory) = self.in_process.get(provider) {
            return Ok(Some(WorkerInstance {
                fork: None,
                queue: None,
                call: Arc::new(Mutex::new(factory())),
                abort: None,
            }));
        }
        let Some(config) = self.worker_configs.get(provider) else {
            let Some(call) = self
                .worker_source
                .as_ref()
                .and_then(|source| source(provider))
            else {
                return Ok(None);
            };
            self.sourced.insert(provider.into());
            return Ok(Some(WorkerInstance {
                fork: call.contextual_fork_factory(),
                queue: call.queued_calls(),
                abort: call.abort_handle(),
                call: Arc::new(Mutex::new(call)),
            }));
        };
        let (worker, _) = WorkerRuntime::start(config, &[]).map_err(|error| DispatchFailure {
            code: error.code,
            message: error.message,
            details: error.details,
        })?;
        Ok(Some(WorkerInstance {
            fork: None,
            queue: None,
            abort: Some(worker.abort_handle()),
            call: Arc::new(Mutex::new(Box::new(worker))),
        }))
    }
    fn retire_worker(worker: WorkerInstance) {
        // A call may hold the lock. Kill it now so the owner never waits for
        // the old generation, then reap on a separate thread after it exits.
        // An in-process call can't be killed; its thread waits it out.
        if let Some(abort) = &worker.abort {
            let _ = abort.kill();
        }
        thread::Builder::new()
            .name("cardo-worker-retire".into())
            .spawn(move || {
                worker.call.lock().expect("worker lock").shutdown();
            })
            .expect("spawn a worker retire thread");
    }
    pub fn owner_name(&mut self, name: &str) {
        self.owner_name = Some(name.into());
    }
    pub fn registry_catalog(&self) -> Registry {
        self.registry.clone()
    }
    pub fn app_registry(
        &mut self,
        registry: Registry,
        coordinator: Arc<dyn Fn(KernelCommand) -> Result<Value, DispatchFailure> + Send + Sync>,
    ) {
        self.registry = registry;
        self.registry_coordinator = Some(coordinator);
    }
    /// Process-only admission state for configured operations whose
    /// programs have yet to publish their declarations.
    pub fn pending_programs(&mut self, pending: Arc<dyn Fn() -> BTreeSet<String> + Send + Sync>) {
        self.pending_programs = Some(pending);
    }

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
    /// local handler for. A single-owner App must serve its whole registry,
    /// so a provider without a worker refuses. A routed App's owners serve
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
    /// Product-supplied process environment used by declared source entries.
    pub fn source_worker(&mut self, provider: impl Into<String>, config: WorkerConfiguration) {
        self.source_workers.insert(provider.into(), config);
    }
    /// Declares `sources` in discovery (`docs/cardo-wire-v3.md` §13). Hand the same value
    /// to the wire server, which serves them.
    pub fn ledger_sources(&mut self, sources: crate::ledger::LedgerSources) {
        self.ledger_sources = sources;
    }
    /// Installs one derived-work service on this owner.
    pub fn derived(&mut self, service: impl crate::derived::DerivedWork<D> + 'static) {
        assert!(self.derived.is_none(), "one derived service per owner");
        self.derived = Some(Box::new(service));
    }

    /// Final app directories, also used by provider reloads.
    pub fn derived_directories(&mut self, directories: &[PathBuf]) {
        if let Some(service) = &mut self.derived {
            service.directories(directories);
        }
    }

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
    fn derived_frame(&self) -> Option<crate::derived::OwnerFrameGuard> {
        let service = self.derived.as_ref()?;
        let registry = self.registry.snapshot();
        let reads = self
            .provider_reads
            .as_ref()
            .map(|factory| factory(registry.clone()))
            .unwrap_or_default();
        service.enter_frame(crate::derived::OwnerFrame {
            registry,
            fences: self
                .graphs
                .iter()
                .map(|(id, graph)| (id.clone(), graph.fence()))
                .collect(),
            reads,
        })
    }

    /// All graph-changing paths (including worker and ingest commits) pass
    /// their changes here before the owner publishes them. Replacements
    /// made by future load/reload operations use GraphReplaced too.
    fn derived_changes(&mut self, changes: &mut Vec<AdapterChange>) -> Option<Value> {
        let _frame = self.derived_frame();
        let service = self.derived.as_mut()?;
        let mut scheduled = None;
        let mut jobs = Vec::new();
        for change in changes.iter_mut() {
            let (reason, schedule) = match change.kind {
                ChangeKind::Receipt | ChangeKind::AuthoredCommitted => ("revision_changed", true),
                ChangeKind::GraphOpened => ("graph_opened", false),
                ChangeKind::GraphClosed => ("graph_closed", false),
                ChangeKind::GraphReplaced => ("graph_replaced", false),
                ChangeKind::RegistryChanged => ("registry_changed", false),
                _ => continue,
            };
            let id = change
                .graph
                .as_ref()
                .map(|g| g.graph_id.as_str())
                .or(change.graph_id.as_deref());
            let graph = id.and_then(|id| self.graphs.get(id));
            let (answer, emitted) =
                service.changed(id, graph, &self.registry.snapshot(), reason, schedule);
            if schedule {
                if let Some(answer) = &answer
                    && let Some(detail) = change.detail.as_mut().and_then(Value::as_object_mut)
                {
                    detail.insert("scheduled".into(), answer.clone());
                }
                scheduled = answer;
            }
            jobs.extend(emitted);
        }
        changes.extend(jobs);
        scheduled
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

    fn derived_report(&mut self, report: &mut AdapterDispatchReport) {
        // A commit may have moved the graph since dispatch entry. Completion
        // publication must observe the post-commit scope through the whole report.
        let _frame = self.derived_frame();
        self.project_persistence(&mut report.changes);
        self.invalidate_batch_changes(&report.changes);
        if let Some(scheduled) = self.derived_changes(&mut report.changes)
            && let AdapterDisposition::Complete(CommandOutcome::Succeeded { value }) =
                &mut report.disposition
            && let Some(value) = value.as_object_mut()
        {
            value.insert("scheduled".into(), scheduled);
        }
        if let Some(service) = &mut self.derived {
            report.changes.extend(service.poll());
        }
    }

    /// Lists `registry`'s cursored subscriptions in discovery and answers
    /// `subscriptions.status` from it (subscriptions spec §7). The product
    /// passes the same registry to `subscribe_*` and `watch_cursors`.
    pub fn subscriptions(&mut self, registry: cardo_store::subscribe::SubscriptionRegistry) {
        self.subscriptions = Some(registry);
    }
    /// `registry.discover`'s result (`docs/cardo-wire-v3.md` §4 and §13), with `sources`,
    /// and `subscriptions` when a registry is composed (subscriptions §7).
    pub fn discovery(&self) -> Value {
        let mut discovery = discovery::project_with(
            &self.registry.snapshot(),
            self.ring,
            self.subscriptions.is_some(),
        );
        discovery["sources"] = self.ledger_sources.discovery(&discovery["ring"]);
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

    fn readback(graph: &Graph<D>) -> GraphReadback {
        crate::perf::span("owner.readback", || {
            Self::readback_inner(graph, ReadbackExtent::Full, None)
        })
    }
    fn readback_inner(
        graph: &Graph<D>,
        extent: ReadbackExtent,
        detail: Option<&Value>,
    ) -> GraphReadback {
        let authored = match extent {
            ReadbackExtent::Full => {
                let nodes: Vec<&Node> = graph
                    .graph_data()
                    .nodes()
                    .values()
                    .map(AsRef::as_ref)
                    .collect();
                json!({"nodes": nodes})
            }
            ReadbackExtent::Changed => {
                let ids: BTreeSet<&str> = detail
                    .into_iter()
                    .flat_map(|receipt| {
                        ["created", "touched"]
                            .into_iter()
                            .filter_map(|key| receipt.get(key).and_then(Value::as_array))
                            .flatten()
                            .filter_map(Value::as_str)
                    })
                    .collect();
                let changed: Vec<&Node> = ids
                    .into_iter()
                    .filter_map(|id| graph.graph_data().nodes().get(id).map(AsRef::as_ref))
                    .collect();
                json!({"changed": changed})
            }
        };
        GraphReadback {
            extent,
            graph_id: graph.graph_id().into(),
            session_token: graph.session().into(),
            revision: graph.revision(),
            authored: Ok(authored),
            current: true,
            persistence: None,
            history: Some(HistoryReadback::of(graph)),
        }
    }
    fn change(
        kind: ChangeKind,
        graph: Option<&Graph<D>>,
        detail: Option<Value>,
        generation: Option<u64>,
    ) -> AdapterChange {
        AdapterChange {
            kind,
            graph: graph.map(|graph| {
                let extent = match kind {
                    ChangeKind::Receipt
                    | ChangeKind::GraphClosed
                    | ChangeKind::IngestSource
                    | ChangeKind::PersistenceChanged => ReadbackExtent::Changed,
                    _ => ReadbackExtent::Full,
                };
                let receipt = (kind == ChangeKind::Receipt)
                    .then_some(detail.as_ref())
                    .flatten();
                let mut readback = crate::perf::span("owner.readback", || {
                    Self::readback_inner(graph, extent, receipt)
                });
                // A closed graph has no current history to observe (§6.1).
                if kind == ChangeKind::GraphClosed {
                    readback.history = None;
                }
                readback
            }),
            registry_generation: generation,
            job: None,
            detail,
            graph_id: None,
        }
    }
    fn graph(&self, id: &str) -> Result<&Graph<D>, DispatchFailure> {
        self.graphs
            .get(id)
            .ok_or_else(|| failure("document_unknown", id))
    }
    fn check_target(&self, id: &str, target: &Target) -> Result<(), DispatchFailure> {
        if let Target::Fence(Fence::NodeScoped(_)) = target {
            return self
                .graph(id)?
                .check_target(target)
                .map(|_| ())
                .map_err(refused);
        }
        let current = self.graph(id)?.fence();
        if let Target::Fence(Fence::WholeGraph(expected)) = target {
            if expected.graph_id != current.graph_id {
                return Err(failure("document_id_mismatch", id));
            }
            if expected.session != current.session {
                return Err(stale(
                    "stale_session",
                    id,
                    "session",
                    format!("the document's session is {}", current.session),
                    json!(current.session),
                ));
            }
            if expected.revision != current.revision {
                return Err(stale(
                    "stale_revision",
                    id,
                    "revision",
                    format!(
                        "the fence names revision {}; the document is at {}",
                        expected.revision, current.revision
                    ),
                    json!(current.revision),
                ));
            }
        }
        Ok(())
    }
    fn target(
        fence: Option<&TargetFence>,
        arguments: &mut Value,
    ) -> Result<(String, Target), DispatchFailure> {
        if let Some(fence) = fence {
            let id = fence
                .graph_id
                .clone()
                .ok_or_else(|| failure("document_id_required", "guarded command"))?;
            let session = fence
                .session_token
                .clone()
                .ok_or_else(|| failure("session_required", "guarded command"))?;
            if let Some(reads) = &fence.reads {
                if fence.expected_revision.is_some() {
                    return Err(failure(
                        "invalid_target",
                        "a node-scoped fence has reads, not a revision",
                    ));
                }
                if arguments
                    .get("document_id")
                    .is_some_and(|v| v.as_str() != Some(&id))
                {
                    return Err(failure(
                        "cross_document_batch",
                        "argument and fence document differ",
                    ));
                }
                if let Some(map) = arguments.as_object_mut() {
                    map.remove("document_id");
                }
                return Ok((
                    id.clone(),
                    Target::Fence(Fence::NodeScoped(cardo_core::NodeScopedFence {
                        graph_id: id,
                        session,
                        reads: reads.clone(),
                    })),
                ));
            }
            let revision = fence
                .expected_revision
                .ok_or_else(|| failure("revision_required", "guarded command"))?;
            if arguments
                .get("document_id")
                .is_some_and(|v| v.as_str() != Some(&id))
            {
                return Err(failure(
                    "cross_document_batch",
                    "argument and fence document differ",
                ));
            }
            if let Some(map) = arguments.as_object_mut() {
                map.remove("document_id");
            }
            return Ok((
                id.clone(),
                Target::Fence(Fence::WholeGraph(cardo_core::WholeGraphFence {
                    graph_id: id,
                    session,
                    revision,
                })),
            ));
        }
        let map = arguments
            .as_object_mut()
            .ok_or_else(|| failure("invalid_input", "arguments must be an object"))?;
        let id = map
            .remove("document_id")
            .and_then(|v| v.as_str().map(str::to_owned))
            .ok_or_else(|| failure("document_id_required", "current target needs document_id"))?;
        let target = map
            .remove("target")
            .ok_or_else(|| failure("target_required", "current must be explicit"))?;
        if target != Value::String("current".into()) {
            return Err(failure("invalid_target", "use a guarded fence or current"));
        }
        Ok((id, Target::Current))
    }
    fn publish_registry(&self) {
        let registry = self.registry.snapshot();
        for instance in self.workers.values() {
            let call = instance.call.clone();
            let registry = registry.clone();
            let timeout = self.timeout;
            thread::spawn(move || {
                let _ = call
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .registry(registry, timeout);
            });
        }
    }

    fn context(&self) -> Context {
        self.registry.context()
    }
    fn worker_request(
        &mut self,
        command_id: CommandId,
        provider: &str,
        operation: &str,
        input: Value,
        pending: Pending<D::Edit>,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        if !self.workers.contains_key(provider) && !self.call_workers.contains_key(operation) {
            return Err(failure("worker_unknown", provider));
        }
        let work = WorkRequest {
            work_id: uuid::Uuid::new_v4(),
            command_id,
            kind: "core.worker".into(),
            input: json!({"provider": provider, "operation": operation, "input": input}),
            fence: None,
        };
        self.pending.insert(work.work_id, pending);
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Pending(work),
            changes: vec![],
            shutdown_persistence: None,
        })
    }
    #[allow(clippy::too_many_arguments)]
    fn check_request(
        &mut self,
        command_id: CommandId,
        graph_id: String,
        stage: Stage<D::Edit>,
        checks: Vec<StageCheck>,
        violations: Vec<Value>,
        index: usize,
        value: Option<Value>,
        dry_run: bool,
        preview: Option<batch::Preview<D::Edit>>,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let check = &checks[index];
        let provider = check.provider.clone();
        let input = if check.by_type {
            json!({"document_id": graph_id, "generation": stage.generation(), "node":check.value})
        } else {
            json!({"generation":stage.generation(),"check":check.check,"value":check.value})
        };
        let operation = if check.by_type {
            "validate"
        } else {
            "checks.run"
        };
        self.worker_request(
            command_id,
            &provider,
            operation,
            input,
            Pending::Check {
                graph_id,
                stage,
                checks,
                violations,
                index,
                value,
                dry_run,
                preview,
            },
        )
    }
    fn commit_stage(
        &mut self,
        command_id: CommandId,
        id: &str,
        stage: Stage<D::Edit>,
        value: Option<Value>,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.finish_stage(command_id, id, stage, value, false, None)
    }
    fn finish_stage(
        &mut self,
        command_id: CommandId,
        id: &str,
        mut stage: Stage<D::Edit>,
        value: Option<Value>,
        dry_run: bool,
        preview: Option<batch::Preview<D::Edit>>,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        if !dry_run {
            self.invalidate_batch_prefixes(Some(id));
        }
        let registry = self.registry.snapshot();
        let mut checks: Vec<StageCheck> = stage
            .extension_checks()
            .iter()
            .filter_map(|id| {
                stage.candidate().get(id).map(|node| StageCheck {
                    provider: node.provider.clone(),
                    check: node.type_name.clone(),
                    value: json!(node.as_ref()),
                    path: id.clone(),
                    by_type: true,
                    named: registry
                        .checks()
                        .get(&node.type_name)
                        .is_some_and(|c| c.provider == node.provider),
                })
            })
            .collect();
        checks.extend(stage.prepared_checks().iter().map(|c| StageCheck {
            provider: c.provider.clone(),
            check: c.check.clone(),
            value: c.value.clone(),
            path: c.path.clone(),
            by_type: false,
            named: true,
        }));
        for check in &checks {
            if check.named
                && (!registry.providers().contains_key(&check.provider)
                    || registry
                        .checks()
                        .get(&check.check)
                        .is_none_or(|c| c.provider != check.provider))
            {
                return Err(DispatchFailure {
                    code: "check_missing".into(),
                    message: format!(
                        "provider {:?} does not declare check {:?}",
                        check.provider, check.check
                    ),
                    details: json!({"provider":check.provider,"check":check.check,"violations":[{
                        "path":check.path,"rule":"check_missing","message":format!("provider {:?} does not declare check {:?}",check.provider,check.check),
                        "fix":"load the provider declaring the check, or correct the prepared check"}]}),
                });
            }
        }
        if !checks.is_empty() {
            return self.check_request(
                command_id,
                id.into(),
                stage,
                checks,
                vec![],
                0,
                value,
                dry_run,
                preview,
            );
        }
        stage.extension_checks_passed();
        if dry_run {
            let candidate = stage.candidate();
            let changes = candidate.changes();
            let nodes = |ids: &std::collections::BTreeSet<String>| -> Vec<Value> {
                ids.iter()
                    .filter_map(|id| candidate.get(id))
                    .map(|node| json!(node))
                    .collect()
            };
            let mut value = value.unwrap_or_else(|| json!({}));
            value["changed"] = json!({"created": nodes(&changes.created),
                "changed": nodes(&changes.changed), "deleted": changes.deleted});
            self.keep_batch_preview(preview);
            return Ok(AdapterDispatchReport {
                disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded { value }),
                changes: vec![],
                shutdown_persistence: None,
            });
        }
        let context = self.context();
        let graph = self.graphs.get_mut(id).expect("checked document");
        if let Some(fence) = stage.no_edit_batch_fence() {
            graph
                .check_target(&Target::Fence(Fence::WholeGraph(fence)))
                .map_err(refused)?;
            if stage.generation() != context.generation() {
                return Err(failure(
                    "registry_generation_moved",
                    "provider generation changed during operation",
                ));
            }
            return Ok(AdapterDispatchReport {
                disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                    value: value.unwrap_or_else(|| json!({})),
                }),
                changes: vec![],
                shutdown_persistence: None,
            });
        }
        let stage = rebase_guarded(graph, stage, &context)?;
        let receipt =
            crate::perf::span("commit", || graph.commit(stage, &context)).map_err(refused)?;
        let receipt_value = json!(receipt);
        let change = Self::change(
            ChangeKind::Receipt,
            Some(self.graph(id)?),
            Some(receipt_value.clone()),
            None,
        );
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: value.unwrap_or(receipt_value),
            }),
            changes: vec![change],
            shutdown_persistence: None,
        })
    }
    #[allow(clippy::too_many_arguments)]
    fn stage_edits(
        &mut self,
        command_id: CommandId,
        id: &str,
        target: Target,
        edits: Vec<D::Edit>,
        operation: &str,
        cause: Option<Value>,
        value: Value,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let context = self.context();
        let origin = Origin::new(operation, "runtime").with_cause(cause);
        let graph = self.graph(id)?;
        // Rules run on the candidate inside the panic boundary (guard.rs).
        let stage =
            crate::guard::guarded(operation, || graph.stage(&target, edits, origin, &context))
                .map_err(|panic| panic.refusal(operation, crate::guard::graph_call_effect()))?
                .map_err(refused)?;
        self.commit_stage(command_id, id, stage, Some(value))
    }
    /// Only ingest writes an `ingest_only` graph (projections v1 §5).
    fn writable(&self, id: &str) -> Result<(), DispatchFailure> {
        if self.ingest_only.contains(id) {
            return Err(failure(
                "projection_read_only",
                &format!("{id} is ingest_only: only its ingest bindings write it"),
            ));
        }
        Ok(())
    }
    fn release_lane(&mut self, id: &str) {
        if let Some(resume) = self.lanes.release(id) {
            self.resume_lane(id, resume);
        }
    }
    /// Hand the lane on: resume a parked command through the owner, or keep
    /// the lane for a parked ingest commit, which the next poll makes.
    fn resume_lane(&mut self, id: &str, resume: WorkCompletion) {
        if self.ingest_turns.remove(&resume.work_id) {
            if let Some(parked) = self.lanes.take(&resume.work_id)
                && let LaneWork::Ingest(run) = parked.command
            {
                self.ingest_holding.push((id.into(), run));
                self.ingest.waker().notify_owner();
            }
        } else if let Some(sender) = &self.completion {
            let _ = sender.send(resume);
        }
    }
    fn complete_core_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        if let Some(parked) = self.lanes.take(&completion.work_id) {
            return match parked.command {
                LaneWork::Command(fence, command) => {
                    self.dispatch_inner(completion.command_id, fence, command)
                }
                LaneWork::Proposal(proposal) => {
                    self.commit_proposal(completion.command_id, proposal)
                }
                LaneWork::Ingest(_) => Err(failure(
                    "unexpected_work",
                    "an ingest commit is not resumed",
                )),
            };
        }
        let pending = self
            .pending
            .remove(&completion.work_id)
            .ok_or_else(|| failure("unexpected_work", "work is no longer pending"))?;
        match pending {
            Pending::Registry { .. } => Ok(AdapterDispatchReport {
                disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                    value: completion.result?,
                }),
                changes: Vec::new(),
                shutdown_persistence: None,
            }),
            Pending::Batch { run, output } => self.complete_batch_worker(completion, run, output),
            Pending::Sourced(sourced) => {
                self.complete_sourced(completion.command_id, sourced, completion.result)
            }
            Pending::Operation {
                graph_id,
                target,
                operation,
                generation,
                output,
                read_fence,
                cause,
                ..
            } => {
                if generation != self.registry.generation() {
                    return Err(failure(
                        "registry_generation_moved",
                        "provider generation changed during operation",
                    ));
                }
                let write = read_fence.is_none();
                let reply = completion.result.map_err(|f| handler_failure(f, write))?;
                let proposed: ProposedBatch = serde_json::from_value(reply)
                    .map_err(|e| failure("worker_result_invalid", &e.to_string()))?;
                output
                    .check(&proposed.value, "output")
                    .map_err(|v| invalid_handler_output(v, write))?;
                if proposed.generation != generation {
                    return Err(failure(
                        "registry_generation_moved",
                        "worker proposal generation differs",
                    ));
                }
                let proposal_target = Target::Fence(proposed.fence);
                if matches!(target, Target::Fence(_)) && proposal_target != target {
                    return Err(failure("stale_target", "worker proposal fence differs"));
                }
                self.check_target(&graph_id, &proposal_target)?;
                if let Some(fence) = read_fence {
                    if !proposed.edits.as_array().is_some_and(Vec::is_empty) {
                        return Err(failure(
                            "invalid_input",
                            "a read operation cannot propose edits",
                        ));
                    }
                    return Ok(AdapterDispatchReport {
                        disposition: AdapterDisposition::Complete(CommandOutcome::Read {
                            value: proposed.value,
                            fence,
                        }),
                        changes: vec![],
                        shutdown_persistence: None,
                    });
                }
                let wire_edits = proposed.edits.clone();
                let edits = (self.decode_edits)(proposed.edits)
                    .map_err(|error| rooted(refused(error), &wire_edits))?;
                self.stage_edits(
                    completion.command_id,
                    &graph_id,
                    proposal_target,
                    edits,
                    &operation,
                    cause,
                    proposed.value,
                )
                .map_err(|failure| rooted(failure, &wire_edits))
            }
            Pending::Check {
                graph_id,
                mut stage,
                checks,
                mut violations,
                index,
                value,
                dry_run,
                preview,
            } => {
                if stage.generation() != self.registry.generation() {
                    return Err(failure(
                        "registry_generation_moved",
                        "provider generation changed during operation",
                    ));
                }
                let reply = completion.result?;
                let check = &checks[index];
                if check.named {
                    #[derive(Deserialize)]
                    #[serde(deny_unknown_fields)]
                    struct CheckViolation {
                        path: String,
                        rule: String,
                        message: String,
                        fix: String,
                    }
                    #[derive(Deserialize)]
                    #[serde(deny_unknown_fields)]
                    struct Answer {
                        violations: Vec<CheckViolation>,
                    }
                    let answer: Answer = serde_json::from_value(reply)
                        .map_err(|e| failure("worker_result_invalid", &e.to_string()))?;
                    for v in answer.violations {
                        let path = match (check.path.is_empty(), v.path.is_empty()) {
                            (true, _) => v.path,
                            (_, true) => check.path.clone(),
                            _ => format!("{}.{}", check.path, v.path),
                        };
                        violations.push(
                            json!({"path":path,"rule":v.rule,"message":v.message,"fix":v.fix}),
                        );
                    }
                } else {
                    #[derive(Deserialize)]
                    #[serde(deny_unknown_fields)]
                    struct Check {
                        valid: bool,
                    }
                    let answer: Check = serde_json::from_value(reply)
                        .map_err(|e| failure("worker_result_invalid", &e.to_string()))?;
                    if !answer.valid {
                        return Err(failure("extension_validation_refused", &check.path));
                    }
                }
                if index + 1 < checks.len() {
                    return self.check_request(
                        completion.command_id,
                        graph_id,
                        stage,
                        checks,
                        violations,
                        index + 1,
                        value,
                        dry_run,
                        preview,
                    );
                }
                if !violations.is_empty() {
                    return Err(DispatchFailure {
                        code: "extension_validation_refused".into(),
                        message: "the stage failed its checks".into(),
                        details: json!({"violations":violations}),
                    });
                }
                stage.extension_checks_passed();
                self.finish_stage(
                    completion.command_id,
                    &graph_id,
                    stage,
                    value,
                    dry_run,
                    preview,
                )
            }
        }
    }
    fn dispatch_inner(
        &mut self,
        command_id: CommandId,
        fence: Option<TargetFence>,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let _frame = self.derived_frame();
        // Waking, detaching and reading status never write, so they do not
        // wait for the lane.
        // A sourced handler's call takes no lane; its commit does.
        let laneless = matches!(
            command.operation.as_str(),
            "ingest.wake" | "ingest.detach" | "ingest.status"
        ) || self.sourced_operation(&command.operation);
        let graph_id = fence
            .as_ref()
            .and_then(|f| f.graph_id.clone())
            .or_else(|| {
                command
                    .arguments
                    .get("document_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .filter(|_| !laneless);
        if let Some(id) = graph_id.as_ref()
            && self.lanes.blocks(id, command_id)
        {
            let work = self
                .lanes
                .park(id, command_id, LaneWork::Command(fence, command));
            return Ok(AdapterDispatchReport {
                disposition: AdapterDisposition::Pending(work),
                changes: vec![],
                shutdown_persistence: None,
            });
        }
        let mut result = self.dispatch_command(command_id, fence, command);
        if let Ok(report) = &mut result {
            self.derived_report(report);
        }
        if let Some(id) = graph_id {
            match &result {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Pending(_),
                    ..
                }) => {
                    self.lanes.hold(&id, command_id);
                }
                _ if self.lanes.holder(&id) == Some(command_id) => self.release_lane(&id),
                _ => {}
            }
        }
        result
    }
    fn dispatch_command(
        &mut self,
        command_id: CommandId,
        fence: Option<TargetFence>,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        if self.registry_coordinator.is_some()
            && matches!(
                command.operation.as_str(),
                "registry.enable" | "registry.reload" | "registry.disable"
            )
        {
            if fence.is_some() {
                return Err(failure("invalid_target", "registry change is not guarded"));
            }
            let work = WorkRequest {
                work_id: uuid::Uuid::new_v4(),
                command_id,
                kind: "app.registry".into(),
                input: Value::Null,
                fence: None,
            };
            let mut command = command;
            command.cause = Some(json!(command_id));
            self.pending
                .insert(work.work_id, Pending::Registry { command });
            return Ok(AdapterDispatchReport {
                disposition: AdapterDisposition::Pending(work),
                changes: Vec::new(),
                shutdown_persistence: None,
            });
        }
        if let Some(pending) = &self.pending_programs
            && !self
                .registry
                .snapshot()
                .operations()
                .contains_key(&command.operation)
            && pending().contains(&command.operation)
        {
            return Err(crate::wire3::program_unavailable());
        }
        let KernelCommand {
            provider_directory,
            connection,
            caller,
            operation,
            mut arguments,
            persistence: _,
            cause,
        } = command;
        if provider_directory.is_some()
            && !matches!(operation.as_str(), "registry.enable" | "registry.reload")
        {
            return Err(failure(
                "invalid_input",
                "provider directory is only accepted for registry activation",
            ));
        }
        if matches!(
            operation.as_str(),
            "registry.reload" | "registry.enable" | "registry.disable"
        ) {
            self.invalidate_batch_prefixes(None);
        } else if operation != batch::OPERATION {
            // A handler can reserve ids even when its write later refuses.
            // Drop previews before any independent graph command can touch
            // that allocator, without depending on a receipt or revision.
            let id = fence
                .as_ref()
                .and_then(|f| f.graph_id.as_deref())
                .or_else(|| arguments["document_id"].as_str());
            if let Some(id) = id {
                self.invalidate_batch_prefixes(Some(id));
            }
        }
        let mut changes = Vec::new();
        let value = match operation.as_str() {
            "document.open" => {
                if fence.is_some() {
                    return Err(failure("invalid_target", "open is not guarded"));
                }
                // Keep the native JSON value out of typed argument conversion.
                // Presence includes null, which must reach the codec and refuse.
                let initial = arguments
                    .as_object_mut()
                    .and_then(|args| args.remove("initial"));
                let args: OpenArgs = serde_json::from_value(arguments)
                    .map_err(|e| failure("invalid_input", &e.to_string()))?;
                if args.discard && args.replace.is_none() {
                    return Err(failure(
                        "invalid_argument",
                        "discard applies only to a replacement; send replace with it",
                    ));
                }
                if args.source.is_some() && initial.is_some() {
                    return Err(failure(
                        "invalid_argument",
                        "source and initial are mutually exclusive",
                    ));
                }
                // A replacement is admitted against the open graph's state
                // before any incoming file is read (wire v3 §8.1.4).
                match &args.replace {
                    Some(guard) => {
                        self.admit_lifecycle(&args.graph_id, guard, "replace", args.discard)?
                    }
                    None if self.graphs.contains_key(&args.graph_id) => {
                        return Err(failure("document_open", "already open"));
                    }
                    None => {}
                }
                if args.ingest_only && !args.rebuildable {
                    return Err(failure(
                        "not_rebuildable",
                        "ingest_only requires rebuildable: true",
                    ));
                }
                if matches!(args.durability, Durability::None) {
                    if !args.rebuildable {
                        return Err(failure(
                            "not_rebuildable",
                            "durability none requires rebuildable: true",
                        ));
                    }
                    if args.source.is_some() {
                        return Err(failure(
                            "invalid_argument",
                            "a durability none document takes no file source",
                        ));
                    }
                }
                // The candidate's locks, reusing the replaced graph's own
                // handles. Every refusal below drops only what it took.
                let held = match &args.replace {
                    Some(_) => self
                        .backings
                        .get(&args.graph_id)
                        .map(|backing| backing.locks.clone())
                        .unwrap_or_default(),
                    None => graph_files::Locks::new(),
                };
                let (locks, managed) = self.lock_graph_files(&args, &held)?;
                drop(held);
                let policy = args.history.unwrap_or(HistoryPolicy::Full);
                let mut migration_stage = None;
                // What a source held before migrations, as its saved baseline.
                let mut source_content = None;
                let mut graph = if args.source.is_some() || initial.is_some() {
                    let format = self
                        .format
                        .as_ref()
                        .ok_or_else(|| failure("format_required", "open native document"))?;
                    let graph_data = if let Some(initial) = initial {
                        let bytes =
                            serde_json::to_vec(&initial).expect("native initial content is JSON");
                        persist::decode(&bytes, format)
                    } else {
                        persist::load(args.source.as_ref().expect("native source"), format)
                    }
                    .map_err(refused)?;
                    if graph_data.graph_id() != args.graph_id {
                        return Err(failure(
                            "document_id_mismatch",
                            "native document and open argument differ",
                        ));
                    }
                    if let Some(source) = &args.source {
                        source_content = Some((graph_files::normalize(source), graph_data.clone()));
                    }
                    let (graph, stage) =
                        self.open_saved_graph(graph_data, policy, args.rebuildable)?;
                    migration_stage = stage;
                    graph
                } else if args.rebuildable {
                    Graph::create_rebuildable((self.rules)(), &args.graph_id, policy)
                } else {
                    Graph::create((self.rules)(), &args.graph_id, policy)
                };
                graph.set_validator(self.graph_validator.clone());
                let mode = match &args.durability {
                    Durability::ExplicitSave { path } => {
                        let destination = path
                            .clone()
                            .or_else(|| args.source.clone())
                            .map(graph_files::Destination::new);
                        // Only a source read at the destination itself is a
                        // confirmed save there (wire v3 §8.1.1).
                        // A graph with no source has lost nothing until it is
                        // first edited; one read from elsewhere is unsaved here.
                        let pristine = (args.source.is_none()).then(|| graph.graph_data().clone());
                        let baseline = match (&destination, source_content) {
                            (Some(destination), Some((source, content)))
                                if destination.identity == source =>
                            {
                                Some(content)
                            }
                            _ => None,
                        };
                        graph_files::Mode::ExplicitSave {
                            destination,
                            baseline,
                            pristine,
                        }
                    }
                    Durability::PerCommit { path } => {
                        let format = self
                            .format
                            .clone()
                            .ok_or_else(|| failure("format_required", "per-commit document"))?;
                        // The store writes the file whose lock the graph owns.
                        let identity = graph_files::normalize(path);
                        graph.set_store(Some(Box::new(FileStore::new(identity, format))));
                        graph_files::Mode::PerCommit { path: path.clone() }
                    }
                    Durability::None => graph_files::Mode::None,
                };
                let receipt = match migration_stage {
                    Some(stage) => Some(graph.commit(stage, &self.context()).map_err(refused)?),
                    None => None,
                };
                let value = json!(graph.fence());
                let graph_id = args.graph_id.clone();
                let replaced = args.replace.is_some();
                if replaced {
                    // One replacement transition retires the old session's
                    // state; no close is published.
                    self.retire_graph(&graph_id);
                    changes.push(Self::change(
                        ChangeKind::GraphReplaced,
                        Some(&graph),
                        None,
                        None,
                    ));
                }
                if let Some(receipt) = receipt {
                    changes.push(Self::change(
                        ChangeKind::Receipt,
                        Some(&graph),
                        Some(json!(receipt)),
                        None,
                    ));
                }
                if !replaced {
                    changes.push(Self::change(
                        ChangeKind::GraphOpened,
                        Some(&graph),
                        None,
                        None,
                    ));
                }
                if args.ingest_only {
                    self.ingest_only.insert(graph_id.clone());
                }
                self.backings.insert(
                    graph_id.clone(),
                    graph_files::Backing {
                        mode,
                        locks,
                        managed,
                    },
                );
                self.graphs.insert(graph_id.clone(), graph);
                self.update_bootstrapping(&graph_id, &mut changes);
                value
            }
            "document.close" => {
                if fence.is_some() {
                    return Err(failure("invalid_target", "close is not guarded"));
                }
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Close {
                    #[serde(rename = "document_id")]
                    graph_id: String,
                    #[serde(default)]
                    expected: Option<Expected>,
                    #[serde(default)]
                    discard: bool,
                }
                let args: Close = serde_json::from_value(arguments)
                    .map_err(|e| failure("invalid_input", &e.to_string()))?;
                // Without expected, close stays unconditional (§8.1.3).
                if let Some(guard) = &args.expected {
                    self.admit_lifecycle(&args.graph_id, guard, "expected", args.discard)?;
                }
                let graph = self
                    .retire_graph(&args.graph_id)
                    .ok_or_else(|| failure("document_unknown", &args.graph_id))?;
                changes.push(Self::change(
                    ChangeKind::GraphClosed,
                    Some(&graph),
                    None,
                    None,
                ));
                json!({"document_id": args.graph_id})
            }
            "registry.enable" | "registry.reload" => {
                if fence.is_some() {
                    return Err(failure("invalid_target", "registry change is not guarded"));
                }
                let declarations = ProviderDeclarations::from_json(&arguments).map_err(refused)?;
                let provider = declarations.provider.clone();
                let unbound = declarations.operations.iter().any(|operation| {
                    if self.derived.is_some()
                        && provider == "job"
                        && matches!(
                            operation.name.as_str(),
                            "job.start" | "job.status" | "job.result" | "job.cancel"
                        )
                    {
                        return false;
                    }
                    self.bindings
                        .get(&operation.name)
                        .is_none_or(|binding| binding.provider != provider)
                        && !self.call_workers.contains_key(&operation.name)
                });
                // Start before publishing the new generation. A failed start
                // leaves the old declarations and worker intact.
                let mut proposed = self.registry.clone();
                let snapshot = if operation == "registry.enable" {
                    proposed.enable_with_directory(declarations, provider_directory)
                } else {
                    proposed.reload_with_directory(declarations, provider_directory)
                }
                .map_err(|error| activation_rooted(refused(error), &arguments))?;
                let was_sourced = self.sourced.contains(&provider);
                let replacement = self.start_worker(&provider)?;
                if unbound && replacement.is_none() {
                    if was_sourced {
                        self.sourced.insert(provider.clone());
                    }
                    return Err(failure("worker_configuration_missing", &provider));
                }
                let migrated = if operation == "registry.reload" {
                    match self.prepare_migrations(
                        &proposed.context(),
                        Some(provider.as_str()),
                        replacement.as_ref(),
                    ) {
                        Ok(prepared) => prepared,
                        Err(error) => {
                            if was_sourced {
                                self.sourced.insert(provider.clone());
                            } else {
                                self.sourced.remove(&provider);
                            }
                            return Err(error);
                        }
                    }
                } else {
                    Vec::new()
                };
                self.commit_migrations(migrated, &proposed.context(), &mut changes)?;
                self.registry = proposed;
                if let Some(changed) = &self.registry_changed {
                    changed(&provider, true, snapshot.generation());
                }
                if let Some(replacement) = replacement
                    && let Some(old) = self.workers.insert(provider.clone(), replacement)
                {
                    Self::retire_worker(old);
                }
                self.publish_registry();
                changes.push(Self::change(
                    ChangeKind::RegistryChanged,
                    None,
                    None,
                    Some(snapshot.generation()),
                ));
                self.wake_ingest(
                    (operation == "registry.reload").then_some(provider.as_str()),
                    &mut changes,
                );
                let ids: Vec<String> = self.graphs.keys().cloned().collect();
                for id in ids {
                    self.update_bootstrapping(&id, &mut changes);
                }
                json!({"generation": snapshot.generation()})
            }
            "ingest.attach" | "ingest.detach" | "ingest.wake" | "ingest.status" => {
                if fence.is_some() {
                    return Err(failure("invalid_target", "ingest operations take no fence"));
                }
                self.dispatch_ingest(&operation, arguments, &mut changes)?
            }
            "registry.disable" => {
                if fence.is_some() {
                    return Err(failure("invalid_target", "registry change is not guarded"));
                }
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Disable {
                    provider: String,
                }
                let args: Disable = serde_json::from_value(arguments)
                    .map_err(|e| failure("invalid_input", &e.to_string()))?;
                let snapshot = self.registry.disable(&args.provider).map_err(refused)?;
                if let Some(changed) = &self.registry_changed {
                    changed(&args.provider, false, snapshot.generation());
                }
                self.sourced.remove(&args.provider);
                if let Some(old) = self.workers.remove(&args.provider) {
                    Self::retire_worker(old);
                }
                self.stop_provider_sources(&args.provider);
                self.publish_registry();
                changes.push(Self::change(
                    ChangeKind::RegistryChanged,
                    None,
                    None,
                    Some(snapshot.generation()),
                ));
                self.wake_ingest(None, &mut changes);
                json!({"generation": snapshot.generation()})
            }
            discovery::RESOURCE_ATTACH if discovery::attaches(&self.registry.snapshot()) => {
                if fence.is_some() {
                    return Err(failure("invalid_target", "resource.attach takes no fence"));
                }
                let id = arguments
                    .as_object_mut()
                    .and_then(|map| map.remove("document_id"))
                    .and_then(|v| v.as_str().map(str::to_owned))
                    .ok_or_else(|| failure("invalid_input", "resource.attach needs document_id"))?;
                let graph_data = self.graph(&id)?.graph_data();
                resources::attach(graph_data, &self.context(), &self.attachers, arguments)?
            }
            subscriptions::STATUS if self.subscriptions.is_some() => {
                if fence.is_some() {
                    return Err(failure(
                        "invalid_target",
                        "subscriptions.status takes no fence",
                    ));
                }
                let registry = self.subscriptions.as_ref().expect("matched above");
                subscriptions::status(registry, arguments)?
            }
            "job.start" | "job.status" | "job.result" | "job.cancel" if self.derived.is_some() => {
                let registry = self.registry.snapshot();
                let entry = registry.require_operation(&operation).map_err(refused)?;
                let graph_id = if operation == "job.start" {
                    let (id, target) = Self::target(fence.as_ref(), &mut arguments)?;
                    self.check_target(&id, &target)?;
                    Some(id)
                } else {
                    if fence.is_some() {
                        return Err(failure("invalid_target", "job read/cancel takes no fence"));
                    }
                    None
                };
                entry
                    .declaration
                    .input
                    .check(&arguments, "input")
                    .map_err(|v| input_refused(&v, "input."))?;
                let graph = graph_id.as_ref().and_then(|id| self.graphs.get(id));
                let (value, emitted) = self
                    .derived
                    .as_mut()
                    .expect("matched")
                    .dispatch(&operation, arguments, graph, &registry)?;
                changes.extend(emitted);
                value
            }
            "registry.discover" => {
                // `{"protocol": 3}` is protocol 3's wire asking for the card's
                // inputs as well (wire v3 §4): the guides and the open graphs.
                let protocol3 = arguments == json!({"protocol": 3});
                if fence.is_some() || (arguments != json!({}) && !protocol3) {
                    return Err(failure(
                        "invalid_input",
                        "discovery takes no arguments or fence",
                    ));
                }
                self.wire_discovery(protocol3)
            }
            batch::OPERATION => {
                return self
                    .dispatch_batch(command_id, fence, arguments, cause, caller, connection);
            }
            "document.save" => {
                if let Some(fence) = fence.as_ref() {
                    if fence.reads.is_some() {
                        return Err(failure(
                            "invalid_target",
                            "save requires a whole-graph fence",
                        ));
                    }
                    // Validate observed state in the owner lane before any
                    // destination effects. Keep the save arguments intact.
                    let (id, target) = Self::target(Some(fence), &mut arguments.clone())?;
                    self.check_target(&id, &target)?;
                }
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Save {
                    #[serde(rename = "document_id")]
                    graph_id: String,
                    #[serde(default)]
                    path: Option<PathBuf>,
                    /// Write a copy; the graph's persistence is unchanged.
                    #[serde(default)]
                    copy: bool,
                }
                let args: Save = serde_json::from_value(arguments)
                    .map_err(|e| failure("invalid_input", &e.to_string()))?;
                let id = args.graph_id;
                let Some(graph_files::Backing {
                    mode: graph_files::Mode::ExplicitSave { destination, .. },
                    ..
                }) = self.backings.get(&id)
                else {
                    return Err(failure("save_mode", "document is not explicit-save"));
                };
                let format = self
                    .format
                    .as_ref()
                    .ok_or_else(|| failure("format_required", "save"))?;
                if args.copy && args.path.is_none() {
                    return Err(argument_refused(
                        "path",
                        "a copy names its destination path",
                        "send path, the file the copy is written to",
                    ));
                }
                let target = graph_files::Destination::new(
                    args.path
                        .or_else(|| destination.as_ref().map(|d| d.given.clone()))
                        .ok_or_else(|| failure("save_path_required", "no save path"))?,
                );
                if args.copy
                    && destination
                        .as_ref()
                        .is_some_and(|d| d.identity == target.identity)
                {
                    return Err(argument_refused(
                        "path",
                        "a copy cannot be written to the graph's own active destination",
                        "use a plain save to write the graph's active destination",
                    ));
                }
                // A destination directory that does not exist cannot be
                // written; the writer would refuse before writing anything.
                if target
                    .identity
                    .parent()
                    .is_some_and(|parent| !parent.is_dir())
                {
                    return Err(refused(Refusal::Persistence {
                        rule: "store_write_failed",
                        message: format!(
                            "{}: the destination directory does not exist",
                            target.given.display()
                        ),
                    }));
                }
                let backing = self.backings.get_mut(&id).expect("matched above");
                // The destination is owned before anything is written; the
                // old handles stay held until the save is acknowledged.
                let handle =
                    graph_files::acquire(&backing.locks, &target.identity, &target.given, false)?;
                let graph = self
                    .graphs
                    .get(&id)
                    .ok_or_else(|| failure("document_unknown", &id))?;
                // Written at its identity, the file whose sidecar is held: a
                // symlink's target, never the link entry itself.
                match persist::save_staged(graph.graph_data(), &target.identity, format) {
                    // A copy's lock covers its write only (§8.1.2.1).
                    Ok(()) if args.copy => drop(handle),
                    Ok(()) => {
                        let mut locks = graph_files::Locks::new();
                        if let Some(managed) = &backing.managed
                            && let Some(kept) = backing.locks.get(managed)
                        {
                            locks.insert(managed.clone(), kept.clone());
                        }
                        locks.insert(target.identity.clone(), handle);
                        // Obsolete source and destination locks drop here.
                        backing.locks = locks;
                        backing.mode = graph_files::Mode::ExplicitSave {
                            destination: Some(target.clone()),
                            baseline: Some(graph.graph_data().clone()),
                            pristine: None,
                        };
                        changes.push(Self::change(
                            ChangeKind::PersistenceChanged,
                            Some(graph),
                            None,
                            None,
                        ));
                    }
                    Err(persist::SaveFailure {
                        refusal,
                        after_rename,
                    }) => {
                        let mut failure = refused(refusal);
                        if after_rename {
                            // The destination may hold the new bytes: nothing
                            // is confirmed and no save-as lock is let go.
                            failure.details["effect"] = json!("unknown");
                            failure.details["persistence_uncertain"] = json!(true);
                            if !args.copy {
                                backing.locks.entry(target.identity).or_insert(handle);
                            }
                        }
                        return Err(failure);
                    }
                }
                json!({"document_id": id, "path": target.given})
            }
            _ => {
                // Name the operation before reading a target, so an unknown
                // name refuses as unknown rather than as a missing graph.
                let built_in = matches!(
                    operation.as_str(),
                    "ids.provision" | "document.undo" | "document.redo"
                ) || node_verbs::is_verb(&operation);
                if !built_in {
                    self.context()
                        .registry()
                        .require_operation(&operation)
                        .map_err(refused)?;
                    if self.sourced_operation(&operation) {
                        return self.dispatch_sourced(
                            command_id,
                            &operation,
                            connection.as_ref().is_some_and(|c| c.protocol3),
                            fence.as_ref(),
                            arguments,
                            cause,
                            caller,
                        );
                    }
                }
                let (id, target) = if connection.as_ref().is_some_and(|c| c.input_target_current) {
                    let id = arguments
                        .as_object_mut()
                        .and_then(|map| map.remove("document_id"))
                        .and_then(|id| id.as_str().map(str::to_owned))
                        .ok_or_else(|| {
                            failure("document_id_required", "current target needs document_id")
                        })?;
                    (id, Target::Current)
                } else {
                    Self::target(fence.as_ref(), &mut arguments)?
                };
                self.check_target(&id, &target)?;
                // Everything but provisioning ids and a read-only operation
                // writes the graph.
                let reads = operation == "ids.provision"
                    || self
                        .context()
                        .registry()
                        .operations()
                        .get(&operation)
                        .is_some_and(|entry| !entry.declaration.effect.is_write());
                if !reads {
                    self.writable(&id)?;
                }
                if operation == "ids.provision" {
                    #[derive(Deserialize)]
                    #[serde(deny_unknown_fields)]
                    struct Provision {
                        count: usize,
                        #[serde(default)]
                        prefix: Option<String>,
                    }
                    let args: Provision = serde_json::from_value(arguments)
                        .map_err(|e| failure("invalid_input", &e.to_string()))?;
                    if args.count > MAX_PROVISION {
                        return Err(failure(
                            "invalid_input",
                            &format!("count is at most {MAX_PROVISION}"),
                        ));
                    }
                    let ids = self
                        .graphs
                        .get_mut(&id)
                        .expect("checked document")
                        .provision(args.count, args.prefix.as_deref());
                    json!({"ids": ids})
                } else if node_verbs::is_verb(&operation) {
                    let context = self.context();
                    let doc = self.graph(&id)?;
                    let edits =
                        node_verbs::edits(&operation, arguments, doc.graph_data(), &context)?;
                    let stage = crate::guard::guarded(&operation, || {
                        doc.stage_core(
                            &target,
                            edits,
                            Origin::new(&operation, "runtime").with_cause(cause),
                            &context,
                        )
                    })
                    .map_err(|panic| panic.refusal(&operation, crate::guard::graph_call_effect()))?
                    .map_err(refused)?;
                    return self.commit_stage(command_id, &id, stage, None);
                } else if operation == "document.undo" || operation == "document.redo" {
                    if matches!(target, Target::Fence(Fence::NodeScoped(_))) {
                        return Err(failure(
                            "invalid_argument",
                            "undo and redo restore the whole document; use a whole_document fence",
                        ));
                    }
                    if arguments != json!({}) {
                        return Err(failure("invalid_input", "unknown history arguments"));
                    }
                    let context = self.context();
                    let doc = self.graphs.get_mut(&id).expect("checked document");
                    let mut receipt = if operation == "document.undo" {
                        doc.undo(&target, "runtime", &context)
                    } else {
                        doc.redo(&target, "runtime", &context)
                    }
                    .map_err(refused)?;
                    // The undo command's own cause (`docs/cardo-wire-v3.md` §18).
                    receipt.cause = cause;
                    changes.push(Self::change(
                        ChangeKind::Receipt,
                        Some(doc),
                        Some(json!(receipt)),
                        None,
                    ));
                    json!(receipt)
                } else {
                    let mut context = self.context();
                    context.caller = caller;
                    let entry = context
                        .registry()
                        .require_operation(&operation)
                        .map_err(refused)?;
                    let provider = entry.provider.clone();
                    if !entry.declaration.kind.is_command() {
                        return Err(failure(
                            "invalid_argument",
                            "an ingest operation runs through ingest.attach, not as a command",
                        ));
                    }
                    entry
                        .declaration
                        .input
                        .check(&arguments, "input")
                        .map_err(|v| input_refused(&v, "input."))?;
                    if let Some(binding) = self.bindings.get(&operation) {
                        if binding.provider != provider {
                            return Err(failure("provider_mismatch", &operation));
                        }
                        let graph = self
                            .graphs
                            .get_mut(&id)
                            .ok_or_else(|| failure("document_not_open", &id))?;
                        let wire_edits = arguments.get("edits").cloned().unwrap_or_default();
                        // The handler reads the committed graph and returns
                        // edits; a panic in it stages nothing (guard.rs).
                        let result = crate::guard::guarded(&operation, || {
                            (binding.handler)(graph, &context, arguments)
                        })
                        .map_err(|panic| {
                            handler_failure(
                                panic.refusal(&operation, crate::guard::graph_call_effect()),
                                entry.declaration.effect.is_write(),
                            )
                        })?
                        .map_err(|error| rooted(refused(error), &wire_edits))?;
                        entry
                            .declaration
                            .output
                            .check(&result.value, "output")
                            .map_err(|v| {
                                invalid_handler_output(v, entry.declaration.effect.is_write())
                            })?;
                        if !entry.declaration.effect.is_write() {
                            if result.edits.is_some() {
                                return Err(failure(
                                    "invalid_input",
                                    "a read operation cannot propose edits",
                                ));
                            }
                            return Ok(AdapterDispatchReport {
                                disposition: AdapterDisposition::Complete(CommandOutcome::Read {
                                    value: result.value,
                                    fence: graph.fence(),
                                }),
                                changes: vec![],
                                shutdown_persistence: None,
                            });
                        }
                        if let Some(edits) = result.edits {
                            return self
                                .stage_edits(
                                    command_id,
                                    &id,
                                    target,
                                    edits,
                                    &operation,
                                    cause,
                                    result.value,
                                )
                                .map_err(|failure| rooted(failure, &wire_edits));
                        }
                        result.value
                    } else {
                        // A worker reads a whole snapshot, so read
                        // predicates are not its complete premise (ingest
                        // spec §3.4 excepts ingest calls only).
                        if matches!(target, Target::Fence(Fence::NodeScoped(_))) {
                            return Err(failure(
                                "invalid_argument",
                                "a provider operation takes a whole_document fence",
                            ));
                        }
                        let doc = self.graph(&id)?;
                        let snapshot = Snapshot {
                            fence: doc.fence(),
                            generation: context.generation(),
                            nodes: doc
                                .graph_data()
                                .nodes()
                                .values()
                                .map(AsRef::as_ref)
                                .collect(),
                            history: HistoryReadback::of(doc),
                        };
                        return self.worker_request(
                            command_id,
                            &provider,
                            &operation,
                            json!({"snapshot": snapshot, "arguments": arguments}),
                            Pending::Operation {
                                graph_id: id,
                                target,
                                operation: operation.clone(),
                                generation: context.generation(),
                                output: entry.declaration.output.clone(),
                                read_fence: (!entry.declaration.effect.is_write())
                                    .then(|| doc.fence()),
                                cause,
                            },
                        );
                    }
                }
            }
        };
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded { value }),
            changes,
            shutdown_persistence: None,
        })
    }
}

impl<D: Rules + Send + 'static> DispatchAdapter for CoreAdapter<D>
where
    D::Edit: Send,
{
    fn configure(&mut self, config: &RuntimeConfig) {
        self.ring = discovery::RingBound {
            events: config.ring_events,
            bytes: config.ring_bytes,
        };
    }
    fn set_owner_waker(&mut self, waker: OwnerWaker) {
        *self.waker.lock().unwrap_or_else(|p| p.into_inner()) = Some(waker.clone());
        self.ingest.set_owner_waker(waker.clone());
        if let Some(service) = &mut self.derived {
            service.set_owner_waker(waker);
        }
    }
    fn next_deadline(&self) -> Option<std::time::Instant> {
        self.ingest.next_deadline(
            std::time::Instant::now(),
            crate::clock::millis((self.clock)()),
        )
    }
    fn live_subscribers(&mut self, count: usize) {
        self.live_subscribers = count;
    }
    fn emits_settlement(&self, command: &KernelCommand) -> bool {
        !(command.operation == batch::OPERATION && command.arguments["dry_run"] == true)
    }
    /// The effect discovery advertises: the registry's declaration, else
    /// the built-in's (`ingest.status` and the other base reads).
    fn reads(&mut self, command: &KernelCommand) -> bool {
        self.registry
            .snapshot()
            .operations()
            .get(&command.operation)
            .map(|entry| entry.declaration.effect)
            .or_else(|| discovery::built_in_effect(&command.operation))
            == Some(cardo_core::registry::OperationEffect::Read)
    }
    fn holds(&self, command: &KernelCommand) -> bool {
        self.registry
            .snapshot()
            .operations()
            .get(&command.operation)
            .is_some_and(|entry| {
                entry.declaration.holds
                    && !(entry.declaration.long && crate::redproof::broken("long_serial"))
            })
    }
    fn registry_phase(
        &mut self,
        phase: RegistryPhase,
    ) -> Result<Vec<AdapterChange>, DispatchFailure> {
        match phase {
            RegistryPhase::Prepare(update) => {
                if self.registry_prepared.is_some() {
                    return Err(failure("invalid_input", "activation already prepared"));
                }
                let mut replacement = update
                    .worker
                    .as_ref()
                    .map(|factory| {
                        let mut call = factory();
                        if let Some(name) = &self.owner_name {
                            call.owner_context(name, self.announcer());
                        }
                        call.registry(update.registry.snapshot(), self.timeout)?;
                        Ok(WorkerInstance {
                            fork: call.contextual_fork_factory(),
                            queue: call.queued_calls(),
                            abort: call.abort_handle(),
                            call: Arc::new(Mutex::new(call)),
                        })
                    })
                    .transpose()?;
                if update.enabled && update.worker.is_none() {
                    // Reuse the owner's configured native/backend opening. Staging
                    // must not change its serving sourced/native classification.
                    let sourced = self.sourced.contains(&update.provider);
                    let started = self.start_worker(&update.provider);
                    if sourced {
                        self.sourced.insert(update.provider.clone());
                    } else {
                        self.sourced.remove(&update.provider);
                    }
                    replacement = started?;
                }
                let prepared = if update.enabled {
                    self.prepare_migrations(
                        &update.registry.context(),
                        Some(&update.provider),
                        replacement.as_ref(),
                    )?
                } else {
                    Vec::new()
                };
                if update.enabled {
                    for (id, graph) in &self.graphs {
                        if prepared.iter().any(|(prepared_id, _)| prepared_id == id) {
                            continue;
                        }
                        crate::guard::guarded("registry.preflight", || {
                            graph.validate_current(&update.registry.context())
                        })
                        .map_err(|panic| {
                            panic.refusal("registry.preflight", crate::guard::Effect::None)
                        })?
                        .map_err(|error| {
                            let mut failure = refused(error);
                            failure.details["graph"] = json!(id);
                            failure
                        })?;
                    }
                }
                self.registry_prepared = Some((
                    update,
                    replacement,
                    prepared,
                    Vec::new(),
                    self.graphs
                        .iter()
                        .map(|(id, graph)| (id.clone(), graph.fence()))
                        .collect(),
                ));
                Ok(Vec::new())
            }
            RegistryPhase::Check => {
                let (_, _, _, _, fences) = self
                    .registry_prepared
                    .as_ref()
                    .ok_or_else(|| failure("invalid_input", "activation not prepared"))?;
                if *fences
                    != self
                        .graphs
                        .iter()
                        .map(|(id, graph)| (id.clone(), graph.fence()))
                        .collect()
                {
                    return Err(failure(
                        "invalid_input",
                        "owner graph scope moved during registry preparation",
                    ));
                }
                Ok(Vec::new())
            }
            RegistryPhase::Commit => {
                let (update, replacement, prepared, mut changes, fences) = self
                    .registry_prepared
                    .take()
                    .ok_or_else(|| failure("invalid_input", "activation not prepared"))?;
                self.commit_migrations(prepared, &update.registry.context(), &mut changes)?;
                self.registry_prepared = Some((update, replacement, Vec::new(), changes, fences));
                Ok(Vec::new())
            }
            RegistryPhase::Publish => {
                let (update, replacement, _, mut changes, _) = self
                    .registry_prepared
                    .take()
                    .ok_or_else(|| failure("invalid_input", "activation not prepared"))?;
                self.registry = update.registry.clone();
                self.invalidate_batch_prefixes(None);
                if update.enabled {
                    if let Some(worker) = replacement {
                        if update.worker.is_some() {
                            self.sourced.insert(update.provider.clone());
                        } else {
                            self.sourced.remove(&update.provider);
                        }
                        if let Some(old) = self.workers.insert(update.provider.clone(), worker) {
                            Self::retire_worker(old);
                        }
                    }
                } else {
                    self.sourced.remove(&update.provider);
                    if let Some(old) = self.workers.remove(&update.provider) {
                        Self::retire_worker(old);
                    }
                    self.stop_provider_sources(&update.provider);
                }
                // Every worker the owner holds sees the new generation, as on the
                // non-App registry paths: an in-process worker reads module data
                // when its registry moves (lattice §3.5.1, `data/`).
                self.publish_registry();
                changes.push(Self::change(
                    ChangeKind::RegistryChanged,
                    None,
                    None,
                    Some(self.registry.generation()),
                ));
                self.wake_ingest(
                    update.reload.then_some(update.provider.as_str()),
                    &mut changes,
                );
                let _frame = self.derived_frame();
                self.derived_changes(&mut changes);
                Ok(changes)
            }
            RegistryPhase::Release => Ok(Vec::new()),
            RegistryPhase::Abort => {
                self.registry_prepared = None;
                Ok(Vec::new())
            }
        }
    }
    fn idempotency(&self, command: &KernelCommand) -> Option<IdempotencyKey> {
        let snapshot = self.registry.snapshot();
        let declared = snapshot
            .operations()
            .get(&command.operation)?
            .declaration
            .idempotency
            .as_ref()?;
        Some(IdempotencyKey {
            scope: command.operation.clone(),
            key: command.arguments.get(&declared.field)?.as_str()?.to_owned(),
            horizon: Duration::from_secs(declared.horizon_s),
        })
    }
    fn cancelled_command_outcome(&self) -> CommandOutcome {
        CommandOutcome::Refused {
            failure: failure("cancelled", "worker call cancelled"),
        }
    }
    fn start_work(
        &mut self,
        work: WorkRequest,
        completion: Sender<WorkCompletion>,
        _: &dyn WorkExecutor,
    ) -> Result<(), ExecutorFailure> {
        self.completion = Some(completion.clone());
        if work.kind == "app.registry" {
            let coordinator = self.registry_coordinator.clone().expect("App coordinator");
            let command = match self.pending.get(&work.work_id) {
                Some(Pending::Registry { command }) => command.clone(),
                _ => unreachable!("pending App registry command"),
            };
            thread::Builder::new()
                .name("cardo-registry-call".into())
                .spawn(move || {
                    let result = coordinator(command);
                    let _ = completion.send(WorkCompletion {
                        command_id: work.command_id,
                        work_id: work.work_id,
                        result,
                    });
                })
                .map_err(|e| ExecutorFailure {
                    code: "worker_start_failed".into(),
                    message: e.to_string(),
                })?;
            return Ok(());
        }
        if work.kind == QUEUED_WORK_KIND {
            return Ok(());
        }
        let provider = work.input["provider"].as_str().expect("internal provider");
        let operation = work.input["operation"]
            .as_str()
            .expect("internal operation")
            .to_owned();
        let input = work.input["input"].clone();
        let instance = self
            .call_workers
            .get(&operation)
            .or_else(|| self.workers.get(provider))
            .expect("checked worker");
        // A batch's call is bounded by what is left of its deadline too.
        let timeout = work.input["timeout_ms"]
            .as_u64()
            .map_or(self.timeout, Duration::from_millis);
        if let Some(queue) = &instance.queue {
            queue(
                operation,
                input,
                timeout,
                Box::new(move |result| {
                    let _ = completion.send(WorkCompletion {
                        work_id: work.work_id,
                        command_id: work.command_id,
                        result,
                    });
                }),
            );
            return Ok(());
        }
        let worker = instance.call.clone();
        let independent = instance
            .fork
            .as_ref()
            .map(|fork| fork(&operation, &work.input["caller"], work.command_id))
            .transpose();
        let independent = match independent {
            Ok(value) => value.flatten(),
            Err(error) => {
                self.pending.remove(&work.work_id);
                return Err(ExecutorFailure {
                    code: error.code,
                    message: error.message,
                });
            }
        };

        let call_cancels = self.call_cancels.clone();
        let worker = independent.map_or(worker, |call| {
            if let Some(cancel) = call.call_cancel() {
                call_cancels
                    .lock()
                    .expect("call cancels")
                    .insert(work.command_id, cancel);
            }
            Arc::new(Mutex::new(call))
        });
        let registry = self.registry.snapshot();
        let active = self.active_call.clone();
        // Its command waits on this thread's completion, so a panic here
        // ends the process rather than leave the command pending forever.
        let call = thread::Builder::new().name("cardo-worker-call".into());
        call.spawn(move || {
            fatal_on_panic("a worker call", || {
                let mut worker = worker.lock().expect("worker lock");
                let cancelled = Arc::new(AtomicBool::new(false));
                if let Some(abort) = worker.abort_handle() {
                    active
                        .lock()
                        .expect("active call lock")
                        .insert(work.command_id, (abort, cancelled.clone()));
                }
                let started = std::time::Instant::now();
                let mut result = worker.registry(registry, timeout).and_then(|()| {
                    let left = timeout.saturating_sub(started.elapsed());
                    if left.is_zero() {
                        Err(failure(
                            "call_timeout",
                            "registry update exhausted the provider call deadline",
                        ))
                    } else {
                        worker.call(&operation, input, left)
                    }
                });
                if cancelled.load(Ordering::SeqCst) {
                    result = Err(failure("cancelled", "worker call cancelled"));
                }
                active
                    .lock()
                    .expect("active call lock")
                    .remove(&work.command_id);
                let _ = completion.send(WorkCompletion {
                    work_id: work.work_id,
                    command_id: work.command_id,
                    result,
                });
                worker.finished();
            })
        })
        .expect("spawn a worker call thread");
        Ok(())
    }
    fn interrupt_handle(&self) -> Option<Arc<dyn Fn(CommandId) -> bool + Send + Sync>> {
        let active = self.active_call.clone();
        Some(Arc::new(move |id| {
            let active = active.lock().expect("active call lock");
            if let Some((abort, cancelled)) = active.get(&id) {
                cancelled.store(true, Ordering::SeqCst);
                let _ = abort.kill();
                return true;
            }
            false
        }))
    }
    fn apply_shutdown_policy(
        &mut self,
        _: CommandId,
        _: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: json!({}),
            }),
            changes: vec![],
            shutdown_persistence: Some(ShutdownPersistence::NotSaved),
        })
    }
    fn dispatch(
        &mut self,
        id: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.dispatch_inner(id, None, command)
    }
    fn dispatch_guarded(
        &mut self,
        id: CommandId,
        fence: TargetFence,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.dispatch_inner(id, Some(fence), command)
    }
    fn complete_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let _frame = self.derived_frame();
        self.call_cancels
            .lock()
            .expect("call cancels")
            .remove(&completion.command_id);
        // A parked command resumes through dispatch, which owns its lane.
        let lane = if self.lanes.is_parked(&completion.work_id) {
            None
        } else {
            match self.pending.get(&completion.work_id) {
                Some(pending) => pending.graph_id().map(str::to_owned),
                None => return Err(failure("unexpected_work", "work is no longer pending")),
            }
        };
        let mut result = self.complete_core_work(completion);
        if let Ok(report) = &mut result {
            self.derived_report(report);
        }
        if let Some(id) = lane
            && !matches!(
                result,
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Pending(_),
                    ..
                })
            )
        {
            self.release_lane(&id);
        }
        Ok(match result {
            Ok(report) => report,
            Err(failure) => AdapterDispatchReport {
                disposition: AdapterDisposition::Complete(CommandOutcome::Refused { failure }),
                changes: vec![],
                shutdown_persistence: None,
            },
        })
    }
    fn cancel_work(&mut self, work_id: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
        if let Some((parked, resume)) = self.lanes.cancel(&work_id) {
            if let Some(resume) = resume {
                self.resume_lane(&parked.graph_id, resume);
            }
        } else if let Some(pending) = self.pending.remove(&work_id) {
            if let Pending::Sourced(sourced) = &pending {
                if let Some(cancel) = self
                    .call_cancels
                    .lock()
                    .expect("call cancels")
                    .remove(&sourced.command_id)
                {
                    return Ok(AdapterCancelReport {
                        disposition: AdapterCancelDisposition::AlreadyTerminal {
                            outcome: CommandOutcome::Refused { failure: cancel() },
                        },
                        changes: vec![],
                    });
                }
                let active = self.active_call.lock().expect("active call lock");
                if let Some((abort, cancelled)) = active.get(&sourced.command_id) {
                    cancelled.store(true, Ordering::SeqCst);
                    let _ = abort.kill();
                }
                return Ok(AdapterCancelReport {
                    disposition: AdapterCancelDisposition::Suppressed,
                    changes: vec![],
                });
            }
            let id = pending.graph_id().unwrap_or_default().to_owned();
            if let Some(command_id) = self.lanes.holder(&id).as_ref()
                && let Some((abort, cancelled)) = self
                    .active_call
                    .lock()
                    .expect("active call lock")
                    .get(command_id)
            {
                cancelled.store(true, Ordering::SeqCst);
                let _ = abort.kill();
            }
            self.release_lane(&id);
        }
        Ok(AdapterCancelReport {
            disposition: AdapterCancelDisposition::Suppressed,
            changes: vec![],
        })
    }
    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
        let _frame = self.derived_frame();
        let mut changes = self.poll_ingest();
        while let Ok((kind, detail)) = self.announced.1.try_recv() {
            let kind = match kind {
                Announcement::RegistryReloaded => ChangeKind::RegistryReloaded,
                Announcement::CallStarted => ChangeKind::CallStarted,
                Announcement::CallProgress => ChangeKind::CallProgress,
                Announcement::CallEnded => ChangeKind::CallEnded,
                Announcement::ProgramRestarted => ChangeKind::ProgramRestarted,
            };
            let generation = detail["generation"].as_u64();
            changes.push(Self::change(kind, None, Some(detail), generation));
        }
        let _current_frame = self.derived_frame();
        self.derived_changes(&mut changes);
        if let Some(service) = &mut self.derived {
            changes.extend(service.poll());
        }
        self.project_persistence(&mut changes);
        self.invalidate_batch_changes(&changes);
        Ok(AdapterPollReport { changes })
    }
    fn inspect_registry(
        &mut self,
    ) -> Result<Option<Arc<cardo_core::RegistrySnapshot>>, DispatchFailure> {
        Ok(Some(self.registry.snapshot()))
    }

    fn inspect_discovery(&mut self) -> Result<Option<Value>, DispatchFailure> {
        let mut metadata = self.wire_discovery(true);
        metadata["unavailable"] = self.unavailable();
        metadata["graphs_directory"] = json!(self.graphs_directory);
        Ok(Some(metadata))
    }

    fn before_snapshot(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        let _frame = self.derived_frame();
        if let Some(service) = &mut self.derived {
            service.observe(crate::derived::Which::All)
        } else {
            Ok(Vec::new())
        }
    }
    fn before_graph_snapshot(
        &mut self,
        graph: &str,
    ) -> Result<Vec<AdapterChange>, DispatchFailure> {
        let _frame = self.derived_frame();
        if let Some(service) = &mut self.derived {
            service.observe(crate::derived::Which::Graph(graph.into()))
        } else {
            Ok(Vec::new())
        }
    }
    fn after_dispatch(&mut self) -> Vec<AdapterChange> {
        self.derived
            .as_mut()
            .map_or_else(Vec::new, |service| service.drain_changes())
    }
    fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        // A snapshot's readback also names the declared node types and
        // hierarchies, which `document.query` checks `type` against and
        // reports `links` for (`docs/cardo-wire-v3.md` §10). Change readbacks omit them.
        let registry = self.registry.snapshot();
        let node_types: Vec<_> = registry.node_types().keys().collect();
        let hierarchies: Vec<_> = registry.hierarchies().keys().collect();
        Ok(AdapterSnapshot {
            graphs: self
                .graphs
                .iter()
                .map(|(id, doc)| {
                    let mut readback = Self::readback(doc);
                    if let Ok(Value::Object(authored)) = &mut readback.authored {
                        authored.insert("node_types".into(), json!(node_types));
                        authored.insert("hierarchies".into(), json!(hierarchies));
                        // `resync` and `document.query` carry it (§5, R2).
                        if let Some(flag) = self.bootstrapping(id) {
                            authored.insert("bootstrapping".into(), json!(flag));
                        }
                    }
                    readback.persistence = self.persistence(id);
                    (id.clone(), readback)
                })
                .collect(),
            registry_generation: self.registry.generation(),
            jobs: self
                .derived
                .as_ref()
                .map_or_else(Vec::new, |service| service.snapshot()),
        })
    }
    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        if let Some(service) = &mut self.derived {
            service.shutdown();
        }
        self.sources.clear();
        for (_, worker) in std::mem::take(&mut self.workers) {
            Self::retire_worker(worker);
        }
        Ok(vec![])
    }
}

fn failure(code: &str, message: &str) -> DispatchFailure {
    DispatchFailure {
        code: code.into(),
        message: message.into(),
        details: json!({}),
    }
}
/// Schema evidence kept in process until the protocol writer renders it.
/// Protocol 2 removes this private field and retains its legacy empty details.
pub(crate) const OUTPUT_VIOLATIONS: &str = "__cardo_output_violations";

// Only failures at the handler boundary imply an untracked service effect.
// Ordinary returned refusals retain managed-store accounting and release keys.
fn handler_failure(mut failure: DispatchFailure, write: bool) -> DispatchFailure {
    if write
        && ((failure.code == "handler_panicked" && failure.details["panic"].is_object())
            || (failure.code == "handler_failed" && failure.details["traceback"].is_string())
            || (failure.code == "extension_callback_failed"
                && failure.details["traceback"].is_string()))
    {
        failure.details["effect"] = json!("unknown");
    }
    failure
}

fn invalid_handler_output(violations: Vec<Violation>, write: bool) -> DispatchFailure {
    let mut failure = output_refused(violations);
    if write {
        failure.details["effect"] = json!("unknown");
    }
    failure
}

/// An invalid handler result, retaining the legacy message for protocol 2.
pub fn output_refused(violations: Vec<Violation>) -> DispatchFailure {
    let listed: Vec<_> = violations
        .iter()
        .map(|v| {
            violation_json(
                &v.path,
                &format!("schema/{}", v.rule),
                &v.message,
                v.fix.as_ref(),
            )
        })
        .collect();
    DispatchFailure {
        details: json!({OUTPUT_VIOLATIONS: listed}),
        ..failure("output_schema", &format!("{violations:?}"))
    }
}

/// A stale whole-graph fence: the code and message as v1 had them, and
/// one violation at the fence field with the current value to use.
fn stale(code: &str, id: &str, field: &str, message: String, current: Value) -> DispatchFailure {
    stale_at(code, id, &format!("target.fence.{field}"), message, current)
}

fn stale_at(code: &str, id: &str, path: &str, message: String, current: Value) -> DispatchFailure {
    let path = path.to_owned();
    let violation = violation_json(&path, code, &message, Some(&json!({"use": current})));
    DispatchFailure {
        details: json!({"violations": [violation]}),
        ..failure(code, id)
    }
}

/// `invalid_argument` at one argument, with the fix to send instead.
fn argument_refused(path: &str, message: &str, fix: &str) -> DispatchFailure {
    DispatchFailure {
        details: json!({"fix": fix, "violations": [violation_json(path, "invalid_argument", message, Some(&json!(fix)))]}),
        ..failure("invalid_argument", message)
    }
}

/// Arguments that fail an operation's input schema: the message as v1 had
/// it, and each violation at its path in the request's args, which the
/// schema was checked under `prefix` (`docs/cardo-wire-v3.md` §15).
pub(crate) fn input_refused(violations: &[Violation], prefix: &str) -> DispatchFailure {
    let listed = violations.iter().map(|v| {
        let path = match v.path.strip_prefix(prefix) {
            Some(path) => path,
            None if v.path == prefix.trim_end_matches('.') => "",
            None => &v.path,
        };
        let rule = format!("schema/{}", v.rule);
        violation_json(path, &rule, &v.message, v.fix.as_ref())
    });
    DispatchFailure {
        details: json!({"violations": listed.collect::<Vec<_>>()}),
        ..failure("input_schema", &format!("{violations:?}"))
    }
}

/// A node-scoped stage's rebase re-runs the rules on live state; it runs
/// inside the panic boundary (guard.rs), before commit changes anything.
fn rebase_guarded<D: Rules>(
    graph: &Graph<D>,
    stage: Stage<D::Edit>,
    context: &Context,
) -> Result<Stage<D::Edit>, DispatchFailure> {
    let operation = stage.origin().operation.clone();
    crate::guard::guarded(&operation, || graph.rebase_for_commit(stage, context))
        .map_err(|panic| panic.refusal(&operation, crate::guard::graph_call_effect()))?
        .map_err(refused)
}

/// A core refusal on the wire: its code and message as before, and its
/// violations in `details.violations` (`docs/cardo-wire-v3.md` §15). A rule raised with a
/// bare string is one violation at path "". An invalid candidate's evidence
/// (`Refusal::with_details`) is the rest of `details` (lattice A.r23).
pub fn refused(error: Refusal) -> DispatchFailure {
    let whole = |rule: &str, message: &str| vec![violation_json("", rule, message, None)];
    let listed = |violations: &[Violation], prefix: &str| {
        violations
            .iter()
            .map(|v| {
                let rule = format!("{prefix}{}", v.rule);
                violation_json(&v.path, &rule, &v.message, v.fix.as_ref())
            })
            .collect::<Vec<_>>()
    };
    let (code, violations) = match &error {
        Refusal::Guard { rule, message } | Refusal::Persistence { rule, message } => {
            (*rule, whole(rule, message))
        }
        Refusal::InvalidCandidate {
            rule,
            message,
            violations,
            ..
        } if violations.is_empty() => (rule.as_str(), whole(rule, message)),
        Refusal::InvalidCandidate {
            rule, violations, ..
        } => (rule.as_str(), listed(violations, "")),
        Refusal::UnknownDeclaration { .. } => (
            "unknown_declaration",
            whole("unknown_declaration", &error.to_string()),
        ),
        Refusal::ActivationRefused { violations, .. } => {
            ("activation_refused", listed(violations, ""))
        }
        Refusal::SchemaRefused { violations } => ("schema_refused", listed(violations, "schema/")),
    };
    let mut details = match &error {
        Refusal::InvalidCandidate {
            details: Some(evidence),
            ..
        } => evidence.as_object().clone(),
        _ => serde_json::Map::new(),
    };
    details.insert("violations".into(), Value::Array(violations));
    DispatchFailure {
        code: code.into(),
        message: error.to_string(),
        details: Value::Object(details),
    }
}

fn violation_json(path: &str, rule: &str, message: &str, fix: Option<&Value>) -> Value {
    let mut violation = json!({"path": path, "rule": rule, "message": message});
    if let Some(fix) = fix {
        violation["fix"] = fix.clone();
    }
    violation
}

/// A refusal of a write, with its schema violations' paths re-rooted from
/// the node they name (`a.title`) to the edit that wrote it
/// (`edits[0].payload.title`), relative to the request's args.
fn rooted(mut failure: DispatchFailure, edits: &Value) -> DispatchFailure {
    if failure.code != "schema_refused" {
        return failure;
    }
    let edits = edits.as_array().map(Vec::as_slice).unwrap_or_default();
    if let Some(violations) = failure.details["violations"].as_array_mut() {
        for violation in violations {
            let Some(path) = violation["path"].as_str() else {
                continue;
            };
            let split = path.find(['.', '[']).unwrap_or(path.len());
            let (node, rest) = path.split_at(split);
            let Some((index, edit)) = edits
                .iter()
                .enumerate()
                .find(|(_, edit)| edit.get("id").and_then(Value::as_str) == Some(node))
            else {
                continue;
            };
            let layer = ["payload", "set"]
                .into_iter()
                .find(|layer| edit.get(layer).is_some_and(Value::is_object))
                .map_or(String::new(), |layer| format!(".{layer}"));
            violation["path"] = json!(format!("edits[{index}]{layer}{rest}"));
        }
    }
    failure
}

/// A refused activation, with each declaration path re-rooted from the
/// registry's `node_type:name` to the request's `node_types[i]`.
pub fn activation_rooted(mut failure: DispatchFailure, declarations: &Value) -> DispatchFailure {
    if failure.code != "activation_refused" {
        return failure;
    }
    if let Some(violations) = failure.details["violations"].as_array_mut() {
        for violation in violations {
            let Some(path) = violation["path"].as_str() else {
                continue;
            };
            let Some((family, named)) = path.split_once(':') else {
                continue;
            };
            let key = match family {
                "hierarchy" => "hierarchies".to_string(),
                "node_family" => "node_families".to_string(),
                family => format!("{family}s"),
            };
            let Some(entries) = declarations.get(&key).and_then(Value::as_array) else {
                continue;
            };
            let found = entries.iter().enumerate().find_map(|(index, entry)| {
                let name = entry.get("name").and_then(Value::as_str)?;
                let rest = named.strip_prefix(name)?;
                (rest.is_empty() || rest.starts_with(['.', '['])).then_some((index, rest))
            });
            if let Some((index, rest)) = found {
                violation["path"] = json!(format!("{key}[{index}]{rest}"));
            }
        }
    }
    failure
}
