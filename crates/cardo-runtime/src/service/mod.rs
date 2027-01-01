//! The owner: one thread that admits requests, runs them through an adapter
//! and publishes their changes in order, and the clients and subscriptions
//! that talk to it. [`RuntimeOwner::start`] starts one.

mod adapter;
mod change;
mod client;
mod commands;
mod config;
mod lifecycle;
mod observations;
mod participant;
mod readback;
mod reply;
mod request;
pub use adapter::*;
pub use change::*;
pub(crate) use client::LiveSubscription;
pub use client::{KernelClient, ReplyWaiter, RuntimeOwner, Subscription};
pub use config::*;
use observations::QueryNodes;
pub(crate) use observations::authored_nodes;
pub use participant::*;
pub use readback::*;
pub use reply::*;
pub use request::*;

use crossbeam_channel::{Receiver, Sender, TrySendError};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use uuid::Uuid;

pub use crate::keys::IdempotencyKey;
use crate::keys::{Claim, Keys};

/// A coalescing hint that adapter work is ready. Publish the work before
/// waking; a full queue already guarantees the owner will poll the adapter.
#[derive(Clone, Debug)]
pub struct OwnerWaker {
    sender: Sender<()>,
}
impl OwnerWaker {
    /// Asks the owner to poll its adapter soon. Never blocks, and wakes sent
    /// before the poll coalesce.
    pub fn wake(&self) {
        let _ = self.sender.try_send(());
    }
}

/// A command's `args.document_id`, when it is a string.
fn addressed_graph(command: &KernelCommand) -> Option<String> {
    command
        .arguments
        .get("document_id")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

/// Why the owner ended a subscription: `Lagged` when a change did not fit
/// its queue, `Closed` when the owner stopped. It is kept beside the queue,
/// so a full queue cannot lose it; the subscriber reads it last.
type EndSlot = Arc<OnceLock<Observation>>;

/// The exit status of a process whose runtime owner panicked: Rust's
/// own status for a panic that unwinds out of `main`.
pub const OWNER_PANIC_EXIT: i32 = 101;

/// Runs `body`, ending the process if it panics. The owner thread runs
/// under this, and so does every thread whose death would leave a
/// caller waiting on it forever: a dead owner behind a live server
/// looks healthy to its supervisor, so the process ends instead, with
/// [`OWNER_PANIC_EXIT`] and the reason on stderr after the panic hook's
/// own report.
pub(crate) fn fatal_on_panic<T>(thread: &str, body: impl FnOnce() -> T) -> T {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(body)) {
        Ok(value) => value,
        Err(payload) => {
            let reason = payload
                .downcast_ref::<&str>()
                .map(|reason| reason.to_string())
                .or_else(|| payload.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "a panic without a message".into());
            eprintln!("cardo-runtime: {thread} panicked: {reason}; ending the process");
            std::process::exit(OWNER_PANIC_EXIT)
        }
    }
}

struct Capacity {
    used: std::sync::atomic::AtomicUsize,
    limit: usize,
}
impl Capacity {
    fn new(limit: usize) -> Self {
        Self {
            used: std::sync::atomic::AtomicUsize::new(0),
            limit,
        }
    }
    fn acquire(self: &Arc<Self>) -> Option<Permit> {
        self.acquire_weight(1)
    }
    fn acquire_weight(self: &Arc<Self>, weight: usize) -> Option<Permit> {
        let mut current = self.used.load(std::sync::atomic::Ordering::Acquire);
        loop {
            if weight > self.limit.saturating_sub(current) {
                return None;
            }
            match self.used.compare_exchange_weak(
                current,
                current + weight,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            ) {
                Ok(_) => return Some(Permit(self.clone(), weight)),
                Err(next) => current = next,
            }
        }
    }
}
struct Permit(Arc<Capacity>, usize);
impl Drop for Permit {
    fn drop(&mut self) {
        self.0
            .used
            .fetch_sub(self.1, std::sync::atomic::Ordering::AcqRel);
    }
}
/// A new subscription as the owner hands it to its client.
type SubscribeParts = (
    Initial,
    ServiceSeq,
    Receiver<QueuedObservation>,
    EndSlot,
    SubscriptionRegistration,
);
/// What a new subscription starts from.
enum Initial {
    None,
    Whole(ServiceSnapshot),
    Graph(GraphSnapshot),
}
enum SubscribeSnapshot {
    Full,
    None,
    Query(String),
}
/// What a snapshot read covers, and so what the adapter checks before it.
enum SnapshotRead {
    /// Every graph, after the adapter checked that current results hold.
    Whole,
    /// `Whole`, for a caller that drops the graphs' nodes.
    WithoutNodes,
    /// Every graph, with no check.
    Unprepared,
}
struct SubscriptionRegistration {
    id: Uuid,
    closed: Sender<Uuid>,
}
impl Drop for SubscriptionRegistration {
    fn drop(&mut self) {
        let _ = self.closed.send(self.id);
    }
}
/// The replayed lines and subscription, or the ring's `(oldest, newest)`.
type ResumeParts = Result<(Vec<RingLine>, SubscribeParts), (ServiceSeq, ServiceSeq)>;
enum OwnerMessage {
    RegistryPhase {
        phase: RegistryPhase,
        response: Sender<Result<(), DispatchFailure>>,
    },
    Request {
        client: ClientId,
        role: ClientRole,
        request: Request,
        permit: Permit,
        response: Sender<Result<SubmissionReceipt, AdmissionRefusal>>,
    },
    Subscribe {
        snapshot: SubscribeSnapshot,
        response: Sender<Result<SubscribeParts, AdmissionRefusal>>,
    },
    Resume {
        after: ServiceSeq,
        graphs: Option<BTreeSet<String>>,
        snapshot: SubscribeSnapshot,
        response: Sender<Result<ResumeParts, AdmissionRefusal>>,
    },
    Snapshot {
        observation: SnapshotRead,
        response: Sender<Result<ServiceSnapshot, DispatchFailure>>,
    },
    /// One graph, after the adapter's check for it when `check` is set.
    GraphSnapshot {
        graph: String,
        check: bool,
        response: Sender<Result<(GraphSnapshot, ServiceSeq), DispatchFailure>>,
    },
    Registry {
        response: Sender<Result<Option<Arc<cardo_core::RegistrySnapshot>>, DispatchFailure>>,
    },
    Discovery {
        response: Sender<Result<Option<serde_json::Value>, DispatchFailure>>,
    },
    #[cfg(test)]
    TestSubscriberCount { response: Sender<usize> },
    #[cfg(test)]
    TestLanes { response: Sender<Vec<String>> },
}
/// One ring lane (`docs/cardo-wire-v3.md` §11): its lines oldest first, bounded by
/// `config.ring_events` and `config.ring_bytes`, and its floor, the
/// cursor of the newest line it evicted. Every line after the floor is
/// retained.
#[derive(Default)]
struct Lane {
    lines: VecDeque<RingLine>,
    bytes: usize,
    floor: ServiceSeq,
}
impl Lane {
    fn push(&mut self, line: RingLine, config: &RuntimeConfig) {
        self.bytes += line.line.len();
        self.lines.push_back(line);
        while self.lines.len() > config.ring_events || self.bytes > config.ring_bytes {
            let Some(evicted) = self.lines.pop_front() else {
                break;
            };
            self.bytes -= evicted.line.len();
            self.floor = evicted.cursor;
        }
    }
}
struct LiveCommand {
    emits_settlement: bool,
    client: ClientId,
    admitted: ServiceSeq,
    reply: Sender<CorrelatedReply>,
    // Keeping this value in the live record makes admission command-owned:
    // waiter disconnect never returns capacity before terminalization.
    _permit: Permit,
    pending: Option<WorkId>,
    kind: LiveKind,
    /// The graph the command addressed, which its settlement carries
    /// (`docs/cardo-wire-v3.md` §11).
    graph: Option<String>,
    /// The idempotency key the command holds (`docs/cardo-wire-v3.md` §16).
    key: Option<IdempotencyKey>,
    receipt: Option<Value>,
    store_writes: cardo_store::managed::CallWrites,
    read: bool,
}
#[derive(Clone, Copy)]
enum LiveKind {
    Command,
    Cancel,
    Lifecycle,
}
struct Tombstone {
    command_id: CommandId,
    client: ClientId,
    terminal: ServiceSeq,
}
struct Subscriber {
    sender: Sender<QueuedObservation>,
    bytes: Arc<Capacity>,
    end: EndSlot,
    query_graph: Option<String>,
}
/// Opaque subscription envelope returned by [`Subscription::receiver`].
/// Complete it with [`Subscription::complete_recv`]. Its byte permit is
/// refunded on completion, failed send, or envelope/queue destruction.
pub struct QueuedObservation {
    observation: Observation,
    previous: Option<Arc<BTreeMap<String, Value>>>,
    _permit: Permit,
}
struct PendingLifecycle {
    command_id: CommandId,
    request: LifecycleRequest,
    settled: Vec<CommandId>,
    cancelled: Vec<CommandId>,
    saved: bool,
}
struct PendingShutdownPolicy {
    command_id: CommandId,
}
struct OwnerLoop<A: DispatchAdapter> {
    adapter: A,
    executor: Arc<dyn WorkExecutor>,
    lifecycle: Option<Box<dyn LifecycleParticipant>>,
    config: RuntimeConfig,
    input: Receiver<OwnerMessage>,
    work_tx: Sender<WorkCompletion>,
    work_rx: Receiver<WorkCompletion>,
    lifecycle_tx: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
    lifecycle_rx: Receiver<Result<LifecycleCompletion, LifecycleFailure>>,
    wake_rx: Receiver<()>,
    // Keep the select branch connected even when an adapter ignores its waker.
    _wake_tx: Sender<()>,
    live: HashMap<CommandId, LiveCommand>,
    active_clients: Arc<Mutex<HashMap<CommandId, ClientId>>>,
    tombstones: VecDeque<Tombstone>,
    subscribers: HashMap<Uuid, Subscriber>,
    subscriber_closed: (Sender<Uuid>, Receiver<Uuid>),
    query_nodes: HashMap<String, QueryNodes>,
    seq: ServiceSeq,
    /// The ring (`docs/cardo-wire-v3.md` §11): lines with no open graph's lane.
    kernel_lane: Lane,
    /// One lane per open graph, from its `document.opened` line to
    /// its `document.closed` line.
    lanes: HashMap<String, Lane>,
    /// The cursor of the newest retired lane's last line (0: none yet).
    retired_through: ServiceSeq,
    /// Idempotency keys for this incarnation (`docs/cardo-wire-v3.md` §16).
    keys: Keys,
    incarnation: u64,
    availability: Availability,
    pending_lifecycle: Option<PendingLifecycle>,
    pending_shutdown_policy: Option<PendingShutdownPolicy>,
    shutdown: Option<ShutdownReport>,
    registry_held: bool,
    registry_cause: Option<CommandId>,
    held_attempt: Option<Arc<std::sync::atomic::AtomicBool>>,
    deferred: VecDeque<OwnerMessage>,
}
impl<A: DispatchAdapter> OwnerLoop<A> {
    fn new(
        mut adapter: A,
        executor: Arc<dyn WorkExecutor>,
        lifecycle: Box<dyn LifecycleParticipant>,
        config: RuntimeConfig,
        input: Receiver<OwnerMessage>,
        active_clients: Arc<Mutex<HashMap<CommandId, ClientId>>>,
        incarnation: u64,
    ) -> Self {
        let (work_tx, work_rx) = crossbeam_channel::unbounded();
        let (lifecycle_tx, lifecycle_rx) = crossbeam_channel::unbounded();
        let (wake_tx, wake_rx) = crossbeam_channel::bounded(1);
        adapter.set_owner_waker(OwnerWaker {
            sender: wake_tx.clone(),
        });
        Self {
            adapter,
            executor,
            lifecycle: Some(lifecycle),
            config,
            input,
            work_tx,
            work_rx,
            lifecycle_tx,
            lifecycle_rx,
            wake_rx,
            _wake_tx: wake_tx,
            live: HashMap::new(),
            active_clients,
            tombstones: VecDeque::new(),
            subscribers: HashMap::new(),
            subscriber_closed: crossbeam_channel::unbounded(),
            query_nodes: HashMap::new(),
            seq: 0,
            kernel_lane: Lane::default(),
            lanes: HashMap::new(),
            retired_through: 0,
            keys: Keys::default(),
            incarnation,
            availability: Availability::Running,
            pending_lifecycle: None,
            pending_shutdown_policy: None,
            shutdown: None,
            registry_held: false,
            registry_cause: None,
            held_attempt: None,
            deferred: VecDeque::new(),
        }
    }
    fn run(mut self) -> Result<ShutdownReport, OwnerFailure> {
        let result = self.run_inner();
        // A request that queued behind a dying owner must not park its
        // admission ack forever: after terminal shutdown (or owner loss)
        // no owner remains to admit it, so answer owner-gone instead of
        // leaving the waiter blocked. This runs before `self` drops the
        // input receiver; anything arriving after the drop already fails
        // fast with a disconnected queue.
        while let Ok(message) = self.input.try_recv() {
            match message {
                OwnerMessage::RegistryPhase { response, .. } => {
                    let _ = response.send(Err(dispatch_failure(
                        "owner_unavailable",
                        "runtime owner stopped",
                    )));
                }
                OwnerMessage::Request { response, .. } => {
                    let _ =
                        response.send(Err(refusal("owner_unavailable", "runtime owner stopped")));
                }
                OwnerMessage::Subscribe { response, .. } => {
                    let _ =
                        response.send(Err(refusal("owner_unavailable", "runtime owner stopped")));
                }
                OwnerMessage::Resume { response, .. } => {
                    let _ =
                        response.send(Err(refusal("owner_unavailable", "runtime owner stopped")));
                }
                OwnerMessage::Registry { response } => {
                    let _ = response.send(Err(dispatch_failure(
                        "owner_unavailable",
                        "runtime owner stopped",
                    )));
                }
                OwnerMessage::Discovery { response } => {
                    let _ = response.send(Err(dispatch_failure(
                        "owner_unavailable",
                        "runtime owner stopped",
                    )));
                }
                OwnerMessage::GraphSnapshot { response, .. } => {
                    let _ = response.send(Err(dispatch_failure(
                        "owner_unavailable",
                        "runtime owner stopped",
                    )));
                }
                OwnerMessage::Snapshot { response, .. } => {
                    let _ = response.send(Err(dispatch_failure(
                        "owner_unavailable",
                        "runtime owner stopped",
                    )));
                }
                #[cfg(test)]
                OwnerMessage::TestSubscriberCount { response } => {
                    let _ = response.send(usize::MAX);
                }
                #[cfg(test)]
                OwnerMessage::TestLanes { response } => {
                    let _ = response.send(Vec::new());
                }
            }
        }
        result
    }
    fn run_inner(&mut self) -> Result<ShutdownReport, OwnerFailure> {
        let interval = Duration::from_millis(self.config.control_poll_millis.max(1));
        let mut polled = Instant::now();
        loop {
            if self.registry_held {
                if self
                    .held_attempt
                    .as_ref()
                    .is_some_and(|attempt| attempt.load(std::sync::atomic::Ordering::SeqCst))
                {
                    let _ = self.adapter.registry_phase(RegistryPhase::Abort);
                    self.registry_held = false;
                    self.held_attempt = None;
                    continue;
                }
                match self.input.recv_timeout(Duration::from_millis(10)) {
                    Ok(message @ OwnerMessage::RegistryPhase { .. }) => self.handle(message),
                    Ok(message) => self.deferred.push_back(message),
                    Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
                        self.force_owner_loss()?
                    }
                    Err(crossbeam_channel::RecvTimeoutError::Timeout) => {}
                }
                continue;
            }
            if let Some(message) = self.deferred.pop_front() {
                self.handle(message);
                continue;
            }
            self.drain_work();
            self.drain_lifecycle()?;
            if self.shutdown.is_some() {
                return Ok(self.shutdown.take().expect("shutdown report"));
            }
            let deadline = self
                .adapter
                .next_deadline()
                .map_or(polled + interval, |at| at.min(polled + interval));
            let timeout = deadline.saturating_duration_since(Instant::now());
            let mut poll = false;
            crossbeam_channel::select! {
                recv(self.input) -> message => match message {
                    Ok(message) => self.handle(message),
                    Err(_) => self.force_owner_loss()?,
                },
                recv(self.work_rx) -> completion => {
                    if let Ok(completion) = completion {
                        self.complete_work(completion);
                    }
                },
                recv(self.lifecycle_rx) -> result => {
                    if let Ok(result) = result {
                        self.complete_lifecycle(result)?;
                    }
                },
                recv(self.wake_rx) -> _ => poll = true,
                recv(self.subscriber_closed.1) -> closed => {
                    if let Ok(id) = closed {
                        self.remove_subscriber(id);
                    }
                },
                default(timeout) => poll = true,
            }
            if self.shutdown.is_some() {
                continue;
            }
            // Requests and completions must not starve adapter work or a
            // deadline. Re-read it after handling work that may schedule one.
            let now = Instant::now();
            if poll
                || now.duration_since(polled) >= interval
                || self
                    .adapter
                    .next_deadline()
                    .is_some_and(|at| at <= Instant::now())
            {
                self.poll();
                polled = Instant::now();
            }
        }
    }
    fn handle(&mut self, message: OwnerMessage) {
        while let Ok(id) = self.subscriber_closed.1.try_recv() {
            self.remove_subscriber(id);
        }
        match message {
            OwnerMessage::RegistryPhase { phase, response } => {
                let preparation = if let RegistryPhase::Prepare(update) = &phase {
                    Some(update.clone())
                } else {
                    None
                };
                if let Some(update) = &preparation {
                    if update.abandoned.load(std::sync::atomic::Ordering::SeqCst)
                        || Instant::now() >= update.deadline
                    {
                        let _ = response.send(Err(dispatch_failure(
                            "owner_timeout",
                            "owner registry preflight deadline elapsed",
                        )));
                        return;
                    }
                    self.registry_held = true;
                    self.registry_cause = Some(update.cause);
                    self.held_attempt = Some(update.abandoned.clone());
                }
                let release = matches!(phase, RegistryPhase::Release | RegistryPhase::Abort);
                let mut result = self.adapter.registry_phase(phase);
                if preparation.as_ref().is_some_and(|update| {
                    update.abandoned.load(std::sync::atomic::Ordering::SeqCst)
                        || Instant::now() >= update.deadline
                }) {
                    let _ = self.adapter.registry_phase(RegistryPhase::Abort);
                    self.registry_held = false;
                    result = Err(dispatch_failure(
                        "owner_timeout",
                        "owner registry preflight deadline elapsed",
                    ));
                }
                let result = result.map(|changes| {
                    self.capture_all(changes, self.registry_cause);
                });
                if release {
                    self.registry_cause = None;
                    self.registry_held = false;
                    self.held_attempt = None;
                }
                let _ = response.send(result);
            }
            OwnerMessage::Request {
                client,
                role,
                request,
                permit,
                response,
            } => {
                // A worker call whose completion was sent before this
                // request was is applied first (`WorkerCall::finished`).
                self.drain_work();
                match self.admit(client, &request, permit) {
                    Ok(receipt) => {
                        let command_id = receipt.command_id;
                        // The caller can now cancel a blocking worker call.
                        let _ = response.send(Ok(receipt));
                        self.process_admitted(command_id, client, role, request);
                    }
                    Err(error) => {
                        let _ = response.send(Err(error));
                    }
                }
            }
            OwnerMessage::Subscribe { snapshot, response } => {
                let _ = response.send(self.subscribe(snapshot));
            }
            OwnerMessage::Resume {
                after,
                graphs,
                snapshot,
                response,
            } => {
                let _ = response.send(self.resume(after, graphs.as_ref(), snapshot));
            }
            OwnerMessage::Registry { response } => {
                let _ = response.send(self.adapter.inspect_registry());
            }
            OwnerMessage::Discovery { response } => {
                let _ = response.send(self.adapter.inspect_discovery());
            }
            OwnerMessage::Snapshot {
                response,
                observation,
            } => {
                let result = match observation {
                    SnapshotRead::Whole => self.snapshot(),
                    SnapshotRead::WithoutNodes => self.snapshot_without_nodes(),
                    SnapshotRead::Unprepared => self.snapshot_prepared(),
                };
                let _ = response.send(result);
            }
            OwnerMessage::GraphSnapshot {
                graph,
                check,
                response,
            } => {
                let _ = response.send(self.graph_snapshot(&graph, check));
            }
            #[cfg(test)]
            OwnerMessage::TestSubscriberCount { response } => {
                let _ = response.send(self.subscribers.len());
            }
            #[cfg(test)]
            OwnerMessage::TestLanes { response } => {
                let mut ids: Vec<String> = self.lanes.keys().cloned().collect();
                ids.sort();
                let _ = response.send(ids);
            }
        }
    }
    fn next_seq(&mut self) -> ServiceSeq {
        self.seq = self.seq.saturating_add(1);
        self.seq
    }
}
/// A full input queue is back-pressure, as it is for `request`; only a
/// disconnected queue means the owner stopped.
fn queue_refusal<T>(error: TrySendError<T>) -> AdmissionRefusal {
    match error {
        TrySendError::Full(_) => {
            refusal("command_capacity", "runtime owner admission queue is full")
        }
        TrySendError::Disconnected(_) => refusal("owner_unavailable", "runtime owner stopped"),
    }
}
fn refusal(code: &str, message: &str) -> AdmissionRefusal {
    AdmissionRefusal {
        code: code.into(),
        message: message.into(),
    }
}
fn dispatch_failure(code: &str, message: &str) -> DispatchFailure {
    DispatchFailure {
        code: code.into(),
        message: message.into(),
        details: json!({}),
    }
}
fn lifecycle_failure(failure: LifecycleFailure) -> LifecycleOutcome {
    if failure.uncertain {
        LifecycleOutcome::Uncertain {
            failure: dispatch_failure(&failure.code, &failure.message),
        }
    } else {
        LifecycleOutcome::Unavailable {
            failure: dispatch_failure(&failure.code, &failure.message),
        }
    }
}

#[cfg(test)]
mod tests;
