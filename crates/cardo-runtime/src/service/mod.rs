//! Single-owner service orchestration: admission, clients, subscriptions,
//! ordered publication, and shutdown. Public contracts live in `contracts`;
//! private client and owner state stay together here.

mod contracts;
pub use contracts::*;

use crossbeam_channel::{Receiver, Sender, TrySendError};
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap, VecDeque};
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
pub struct ReplyWaiter {
    receiver: Receiver<CorrelatedReply>,
}
impl ReplyWaiter {
    pub(crate) fn into_receiver(self) -> Receiver<CorrelatedReply> {
        self.receiver
    }
    pub fn recv(self) -> Result<CorrelatedReply, crossbeam_channel::RecvError> {
        self.receiver.recv()
    }
}
/// Set by the owner when a subscriber's queue overflows: the last seq
/// it was sent and the seq that did not fit.
type LagSlot = Arc<OnceLock<(ServiceSeq, ServiceSeq)>>;
/// A bounded change stream of the **live** class
/// (`cardo_store::SubscriptionClass::Live`, docs/cardo-subscriptions-v1.md
/// §7). Its loss rule: on overflow the owner drops the subscriber; the
/// queued changes still arrive, then exactly one `Lagged`, then the
/// subscription ends. Recover by subscribing again, which returns a
/// snapshot and cursor atomically. Nothing durable backs it: a consumer
/// that must see every event uses a cursored subscription
/// (`cardo_store::subscribe`) instead.
pub struct Subscription {
    initial: ServiceSnapshot,
    cursor: ServiceSeq,
    receiver: Receiver<QueuedObservation>,
    lag: LagSlot,
    lag_reported: bool,
    client: KernelClient,
    id: Uuid,
}
impl Subscription {
    #[cfg(test)]
    pub(crate) fn try_recv_now(&mut self) -> Option<Observation> {
        let observation = match self.receiver.try_recv() {
            Ok(queued) => queued.observation,
            Err(crossbeam_channel::TryRecvError::Disconnected) => return self.lagged(),
            Err(crossbeam_channel::TryRecvError::Empty) => return None,
        };
        self.note(&observation);
        Some(observation)
    }
    pub fn initial(&self) -> &ServiceSnapshot {
        &self.initial
    }
    pub fn cursor(&self) -> ServiceSeq {
        self.cursor
    }
    /// The bounded queue for a caller's crossbeam select.
    ///
    /// Pass every receive result (including disconnection) to
    /// [`Self::complete_recv`] to update the cursor and report the final lag.
    /// Borrow this receiver rather than cloning it: a clone can retain queued
    /// byte permits after the subscription is dropped, and competing readers
    /// split the stream. Do not retain received envelopes without completing
    /// them; their byte permits remain reserved until completion or drop.
    ///
    /// ```no_run
    /// # use cardo_runtime::service::{Subscription, Observation};
    /// # use crossbeam_channel::Receiver;
    /// # use std::time::Instant;
    /// fn wait(mut subscription: Subscription, wake: Receiver<()>, deadline: Instant) {
    ///     let deadline = crossbeam_channel::at(deadline);
    ///     loop {
    ///         let received = crossbeam_channel::select! {
    ///             recv(subscription.receiver()) -> received => received,
    ///             recv(wake) -> _ => break,
    ///             recv(deadline) -> _ => break,
    ///         };
    ///         match subscription.complete_recv(received) {
    ///             Some(Observation::Change(_change)) => { /* observe change */ }
    ///             Some(Observation::Lagged { .. }) => break, // subscribe again
    ///             Some(Observation::Closed { .. }) | None => break,
    ///         }
    ///     }
    /// }
    /// ```
    pub fn receiver(&self) -> &Receiver<QueuedObservation> {
        &self.receiver
    }
    /// Completes a receive from [`Self::receiver`]. Queued changes arrive
    /// before exactly one `Lagged`; subsequent disconnections return `None`.
    /// Normal owner closure preserves the queued `Closed` observation.
    pub fn complete_recv(
        &mut self,
        received: Result<QueuedObservation, crossbeam_channel::RecvError>,
    ) -> Option<Observation> {
        let Ok(queued) = received else {
            return self.lagged();
        };
        let observation = queued.observation;
        self.note(&observation);
        Some(observation)
    }
    pub fn recv(&mut self) -> Option<Observation> {
        let received = self.receiver.recv();
        self.complete_recv(received)
    }
    pub fn recv_timeout(
        &mut self,
        timeout: std::time::Duration,
    ) -> Result<Observation, crossbeam_channel::RecvTimeoutError> {
        let received = match self.receiver.recv_timeout(timeout) {
            Ok(queued) => Ok(queued),
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
                Err(crossbeam_channel::RecvError)
            }
            Err(timeout) => return Err(timeout),
        };
        self.complete_recv(received)
            .ok_or(crossbeam_channel::RecvTimeoutError::Disconnected)
    }
    /// A plain snapshot of the current graphs and cursor. It does not
    /// re-arm a lagged subscription: that one has ended, and the caller
    /// subscribes again.
    pub fn resync(&mut self) -> Result<ServiceSnapshot, DispatchFailure> {
        let snapshot = self.client.snapshot()?;
        self.cursor = snapshot.cursor;
        Ok(snapshot)
    }
    /// The one `Lagged` a drained, overflowed subscription reports.
    fn lagged(&mut self) -> Option<Observation> {
        let &(after, newest) = self.lag.get()?;
        if std::mem::replace(&mut self.lag_reported, true) {
            return None;
        }
        Some(Observation::Lagged { after, newest })
    }
    fn note(&mut self, observation: &Observation) {
        if let Observation::Change(change) = observation {
            self.cursor = change.seq;
        }
    }
}
impl Drop for Subscription {
    fn drop(&mut self) {
        let _ = self
            .client
            .sender
            .try_send(OwnerMessage::Unsubscribe { id: self.id });
    }
}
#[derive(Clone)]
pub struct KernelClient {
    sender: Sender<OwnerMessage>,
    client_id: ClientId,
    role: ClientRole,
    capacity: Arc<Capacity>,
    interrupt: Option<Arc<dyn Fn(CommandId) -> bool + Send + Sync>>,
    active_clients: Arc<Mutex<HashMap<CommandId, ClientId>>>,
    incarnation: u64,
}
impl KernelClient {
    /// This process's `host_incarnation` (wire v2 §3.5): minted once at
    /// [`RuntimeOwner::start`], constant for the owner's life.
    pub fn host_incarnation(&self) -> u64 {
        self.incarnation
    }
    pub fn request(&self, mut request: Request) -> Result<SubmissionReceipt, AdmissionRefusal> {
        let permit = self.capacity.acquire().ok_or_else(|| {
            refusal(
                "command_capacity",
                "all command admission slots are occupied",
            )
        })?;
        if let Request::Cancel(cancel) = &mut request {
            let owns_target = self.role == ClientRole::Owner
                || self
                    .active_clients
                    .lock()
                    .expect("active clients lock")
                    .get(&cancel.target_command_id)
                    == Some(&self.client_id);
            cancel.preempted = owns_target
                && self
                    .interrupt
                    .as_ref()
                    .is_some_and(|interrupt| interrupt(cancel.target_command_id));
        }
        // An S3 perform's row is the cause of a command sent without one
        // (wire v2 §12 D2.5).
        if let Request::Command(
            CommandRequest::Unguarded(command) | CommandRequest::Guarded { command, .. },
        ) = &mut request
            && command.cause.is_none()
        {
            command.cause = cardo_store::subscribe::current_cause();
        }
        let (response, received) = crossbeam_channel::bounded(1);
        match self.sender.try_send(OwnerMessage::Request {
            client: self.client_id,
            role: self.role,
            request,
            permit,
            response,
        }) {
            Ok(()) => received
                .recv()
                .map_err(|_| refusal("owner_unavailable", "runtime owner stopped"))?,
            Err(TrySendError::Full(OwnerMessage::Request { permit, .. }))
            | Err(TrySendError::Disconnected(OwnerMessage::Request { permit, .. })) => {
                drop(permit);
                Err(refusal(
                    "command_capacity",
                    "runtime owner admission queue is full or closed",
                ))
            }
            Err(_) => Err(refusal("owner_unavailable", "runtime owner stopped")),
        }
    }
    pub fn cancel(
        &self,
        target_command_id: CommandId,
    ) -> Result<SubmissionReceipt, AdmissionRefusal> {
        self.request(Request::Cancel(CancelRequest::new(target_command_id)))
    }
    /// A live-class subscription: the snapshot, its cursor and a bounded
    /// change queue, taken atomically. It may lag and end; see
    /// [`Subscription`] for the loss rule.
    pub fn subscribe(&self) -> Result<Subscription, AdmissionRefusal> {
        let (response, received) = crossbeam_channel::bounded(1);
        self.sender
            .try_send(OwnerMessage::Subscribe { response })
            .map_err(queue_refusal)?;
        let parts = received
            .recv()
            .map_err(|_| refusal("owner_unavailable", "runtime owner stopped"))??;
        Ok(self.subscription(parts))
    }
    /// Live class, like [`subscribe`](Self::subscribe): the ring is
    /// bounded, so a resume can answer `Lagged`, and the subscription it
    /// returns has [`Subscription`]'s loss rule.
    ///
    /// Resumes after `after` (wire v2 §3.2): the ring's lines with a
    /// greater cursor plus a live subscription, or `Lagged` when the ring
    /// no longer holds every line after `after` (or `after` is ahead of
    /// the newest seq). With `documents`, only the kernel lane and those
    /// graphs' lanes are consulted (§3.6), so another graph's
    /// traffic cannot make it lag; the lines are the consulted lanes'
    /// and the caller still filters them by graph.
    pub fn resume(
        &self,
        after: ServiceSeq,
        graphs: Option<BTreeSet<String>>,
    ) -> Result<Resumed, AdmissionRefusal> {
        let (response, received) = crossbeam_channel::bounded(1);
        self.sender
            .try_send(OwnerMessage::Resume {
                after,
                graphs,
                response,
            })
            .map_err(queue_refusal)?;
        Ok(
            match received
                .recv()
                .map_err(|_| refusal("owner_unavailable", "runtime owner stopped"))??
            {
                Ok((lines, parts)) => Resumed::Replay {
                    lines,
                    subscription: self.subscription(parts),
                },
                Err((oldest, newest)) => Resumed::Lagged {
                    after,
                    oldest,
                    newest,
                },
            },
        )
    }
    fn subscription(&self, (initial, cursor, receiver, lag, id): SubscribeParts) -> Subscription {
        Subscription {
            initial,
            cursor,
            receiver,
            lag,
            lag_reported: false,
            client: self.clone(),
            id,
        }
    }
    /// The adapter's catalogue without admitting a command or emitting a
    /// settlement. None means the adapter uses the wire's legacy fallback.
    pub fn inspect_discovery(&self) -> Result<Option<serde_json::Value>, DispatchFailure> {
        let (response, received) = crossbeam_channel::bounded(1);
        self.sender
            .send(OwnerMessage::Discovery { response })
            .map_err(|_| dispatch_failure("owner_unavailable", "runtime owner stopped"))?;
        received
            .recv()
            .map_err(|_| dispatch_failure("owner_unavailable", "runtime owner stopped"))?
    }
    /// Capture the adapter's immutable current registry at this inspection's
    /// position in the owner loop. No command admission or settlement occurs.
    pub fn abort_registry(&self) {
        let (response, _) = crossbeam_channel::bounded(1);
        let _ = self.sender.try_send(OwnerMessage::RegistryPhase {
            phase: RegistryPhase::Abort,
            response,
        });
    }
    pub fn registry_phase(&self, phase: RegistryPhase) -> Result<(), DispatchFailure> {
        let (response, reply) = crossbeam_channel::bounded(1);
        let deadline = if let RegistryPhase::Prepare(update) = &phase {
            Some((update.deadline, update.abandoned.clone()))
        } else {
            None
        };
        self.sender
            .send(OwnerMessage::RegistryPhase { phase, response })
            .map_err(|_| dispatch_failure("owner_unavailable", "owner stopped"))?;
        if let Some((deadline, abandoned)) = deadline {
            match reply.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(result) => result,
                Err(_) => {
                    abandoned.store(true, std::sync::atomic::Ordering::SeqCst);
                    Err(dispatch_failure(
                        "invalid_input",
                        "owner registry preflight deadline elapsed",
                    ))
                }
            }
        } else {
            reply.recv().map_err(|_| {
                dispatch_failure("owner_unavailable", "owner stopped during activation")
            })?
        }
    }

    pub fn inspect_registry(
        &self,
    ) -> Result<Option<Arc<cardo_core::RegistrySnapshot>>, DispatchFailure> {
        let (response, received) = crossbeam_channel::bounded(1);
        self.sender
            .send(OwnerMessage::Registry { response })
            .map_err(|_| dispatch_failure("owner_unavailable", "runtime owner stopped"))?;
        received
            .recv()
            .map_err(|_| dispatch_failure("owner_unavailable", "runtime owner stopped"))?
    }
    pub(crate) fn snapshot_for_graph(
        &self,
        graph: Option<&str>,
    ) -> Result<ServiceSnapshot, DispatchFailure> {
        let (response, received) = crossbeam_channel::bounded(1);
        self.sender
            .send(OwnerMessage::Snapshot {
                response,
                observation: graph.map(|graph| Some(graph.into())),
            })
            .map_err(|_| dispatch_failure("owner_unavailable", "runtime owner stopped"))?;
        received
            .recv()
            .map_err(|_| dispatch_failure("owner_unavailable", "runtime owner stopped"))?
    }
    pub fn snapshot(&self) -> Result<ServiceSnapshot, DispatchFailure> {
        let (response, received) = crossbeam_channel::bounded(1);
        self.sender
            .send(OwnerMessage::Snapshot {
                response,
                observation: Some(None),
            })
            .map_err(|_| dispatch_failure("owner_unavailable", "runtime owner stopped"))?;
        received
            .recv()
            .map_err(|_| dispatch_failure("owner_unavailable", "runtime owner stopped"))?
    }
}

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

/// A `host_incarnation` that differs from every earlier process of the
/// same kernel (wire v2 §3.5): wall-clock microseconds at start, below
/// 2^53 so a client reading JSON numbers as doubles holds it exactly.
fn mint_incarnation() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(1, |since| since.as_micros() as u64)
}

pub struct RuntimeOwner {
    client: KernelClient,
    join: Mutex<Option<JoinHandle<Result<ShutdownReport, OwnerFailure>>>>,
}
impl RuntimeOwner {
    pub fn start<A: DispatchAdapter>(
        adapter: A,
        executor: Arc<dyn WorkExecutor>,
        lifecycle: Box<dyn LifecycleParticipant>,
        config: RuntimeConfig,
    ) -> Self {
        Self::start_with_keys(adapter, executor, lifecycle, config, Keys::default())
    }
    /// Starts an owner sharing the app's durable key table.
    pub fn start_with_keys<A: DispatchAdapter>(
        mut adapter: A,
        executor: Arc<dyn WorkExecutor>,
        lifecycle: Box<dyn LifecycleParticipant>,
        config: RuntimeConfig,
        keys: Keys,
    ) -> Self {
        adapter.configure(&config);
        let interrupt = adapter.interrupt_handle();
        let active_clients = Arc::new(Mutex::new(HashMap::new()));
        let capacity = Arc::new(Capacity::new(config.command_capacity));
        let (sender, receiver) = crossbeam_channel::bounded(config.command_capacity.max(1));
        let incarnation = mint_incarnation();
        let owner_client = KernelClient {
            sender: sender.clone(),
            client_id: Uuid::new_v4(),
            role: ClientRole::Owner,
            capacity: capacity.clone(),
            interrupt: interrupt.clone(),
            active_clients: active_clients.clone(),
            incarnation,
        };
        let join = thread::Builder::new()
            .name("cardo-owner".into())
            .spawn(move || {
                fatal_on_panic("the runtime owner", || {
                    let mut owner = OwnerLoop::new(
                        adapter,
                        executor,
                        lifecycle,
                        config,
                        receiver,
                        active_clients,
                        incarnation,
                    );
                    owner.keys = keys;
                    owner.run()
                })
            })
            .expect("spawn the runtime owner thread");
        Self {
            client: owner_client,
            join: Mutex::new(Some(join)),
        }
    }
    pub fn client(&self, role: ClientRole) -> KernelClient {
        KernelClient {
            sender: self.client.sender.clone(),
            client_id: Uuid::new_v4(),
            role,
            capacity: self.client.capacity.clone(),
            interrupt: self.client.interrupt.clone(),
            active_clients: self.client.active_clients.clone(),
            incarnation: self.client.incarnation,
        }
    }
    pub fn request_actor_reset(&self) -> Result<SubmissionReceipt, AdmissionRefusal> {
        self.client.request(Request::ActorReset)
    }
    pub fn request_shutdown(
        &self,
        request: ShutdownRequest,
    ) -> Result<SubmissionReceipt, AdmissionRefusal> {
        self.client.request(Request::Shutdown(request))
    }
    /// The ids of the ring's graph lanes, sorted (wire v2 §3.6).
    #[cfg(test)]
    pub(crate) fn test_lanes(&self) -> Vec<String> {
        let (tx, rx) = crossbeam_channel::bounded(1);
        let _ = self
            .client
            .sender
            .send(OwnerMessage::TestLanes { response: tx });
        rx.recv().unwrap_or_default()
    }
    #[cfg(test)]
    pub(crate) fn test_subscriber_count(&self) -> usize {
        let (tx, rx) = crossbeam_channel::bounded(1);
        let _ = self
            .client
            .sender
            .send(OwnerMessage::TestSubscriberCount { response: tx });
        rx.recv().unwrap_or(usize::MAX)
    }
    pub fn join(self) -> Result<ShutdownReport, OwnerFailure> {
        let RuntimeOwner { client, join } = self;
        if let Some(handle) = join.into_inner().map_err(|_| OwnerFailure {
            message: "join ownership poisoned".into(),
        })? {
            // Deliberate shutdown terminalizes before joining; a dropped
            // caller never becomes an owner-loss shortcut. The admission
            // wait below is bounded by thread completion: a Discard that
            // queues behind an already-exiting owner is answered by the
            // exit drain when it wins the race, and once the thread is
            // observably finished any still unanswered admission is
            // orphaned for good, so stop waiting and join the report
            // instead of parking the admission ack forever.
            if let Some(permit) = client.capacity.acquire() {
                let (response, received) = crossbeam_channel::bounded(1);
                if client
                    .sender
                    .try_send(OwnerMessage::Request {
                        client: client.client_id,
                        role: client.role,
                        request: Request::Shutdown(ShutdownRequest {
                            policy: ShutdownPolicy::Discard,
                        }),
                        permit,
                        response,
                    })
                    .is_ok()
                {
                    loop {
                        match received.recv_timeout(Duration::from_millis(5)) {
                            Ok(Ok(receipt)) => {
                                let _ = receipt.reply.recv();
                                break;
                            }
                            Ok(Err(_)) | Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
                                break;
                            }
                            Err(crossbeam_channel::RecvTimeoutError::Timeout) => {
                                if handle.is_finished() {
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            handle.join().map_err(|_| OwnerFailure {
                message: "runtime owner panicked".into(),
            })?
        } else {
            Err(OwnerFailure {
                message: "runtime owner already joined".into(),
            })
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
    ServiceSnapshot,
    ServiceSeq,
    Receiver<QueuedObservation>,
    LagSlot,
    Uuid,
);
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
        response: Sender<Result<SubscribeParts, AdmissionRefusal>>,
    },
    Resume {
        after: ServiceSeq,
        graphs: Option<BTreeSet<String>>,
        response: Sender<Result<ResumeParts, AdmissionRefusal>>,
    },
    Snapshot {
        observation: Option<Option<String>>,
        response: Sender<Result<ServiceSnapshot, DispatchFailure>>,
    },
    Registry {
        response: Sender<Result<Option<Arc<cardo_core::RegistrySnapshot>>, DispatchFailure>>,
    },
    Discovery {
        response: Sender<Result<Option<serde_json::Value>, DispatchFailure>>,
    },
    Unsubscribe {
        id: Uuid,
    },
    #[cfg(test)]
    TestSubscriberCount {
        response: Sender<usize>,
    },
    #[cfg(test)]
    TestLanes {
        response: Sender<Vec<String>>,
    },
}
/// One ring lane (wire v2 §3.6): its lines oldest first, bounded by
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
    /// (wire v2 §3.6 L1).
    graph: Option<String>,
    /// The idempotency key the command holds (wire v2 §10).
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
    lag: LagSlot,
}
/// Opaque subscription envelope returned by [`Subscription::receiver`].
/// Complete it with [`Subscription::complete_recv`]. Its byte permit is
/// refunded on completion, failed send, or envelope/queue destruction.
pub struct QueuedObservation {
    observation: Observation,
    _permit: Option<Permit>,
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
    seq: ServiceSeq,
    /// The ring (wire v2 §3.6): lines with no open graph's lane.
    kernel_lane: Lane,
    /// One lane per open graph, from its `document.opened` line to
    /// its `document.closed` line.
    lanes: HashMap<String, Lane>,
    /// The cursor of the newest retired lane's last line (0: none yet).
    retired_through: ServiceSeq,
    /// Idempotency keys for this incarnation (wire v2 §10, I4).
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
                OwnerMessage::Subscribe { response } => {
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
                OwnerMessage::Snapshot { response, .. } => {
                    let _ = response.send(Err(dispatch_failure(
                        "owner_unavailable",
                        "runtime owner stopped",
                    )));
                }
                OwnerMessage::Unsubscribe { .. } => {}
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
                            "invalid_input",
                            "abandoned registry preflight",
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
                        "invalid_input",
                        "abandoned registry preflight",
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
            OwnerMessage::Subscribe { response } => {
                let _ = response.send(self.subscribe());
            }
            OwnerMessage::Resume {
                after,
                graphs,
                response,
            } => {
                let _ = response.send(self.resume(after, graphs.as_ref()));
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
                    Some(None) => self.snapshot(),
                    Some(Some(graph)) => {
                        self.adapter
                            .before_graph_snapshot(&graph)
                            .and_then(|changes| {
                                self.capture_all(changes, None);
                                self.snapshot_prepared()
                            })
                    }
                    None => self.snapshot_prepared(),
                };
                let _ = response.send(result);
            }
            OwnerMessage::Unsubscribe { id } => {
                if self.subscribers.remove(&id).is_some() {
                    self.subscribers_changed();
                }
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
    fn admit(
        &mut self,
        client: ClientId,
        request: &Request,
        permit: Permit,
    ) -> Result<SubmissionReceipt, AdmissionRefusal> {
        if self.availability != Availability::Running {
            return Err(refusal("unavailable", "runtime admission is closed"));
        }
        let command_id = Uuid::new_v4();
        let admitted = self.next_seq();
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        let graph = match request {
            Request::Command(CommandRequest::Guarded { fence, command }) => {
                fence.graph_id.clone().or_else(|| addressed_graph(command))
            }
            Request::Command(CommandRequest::Unguarded(command)) => addressed_graph(command),
            _ => None,
        };
        let kind = match request {
            Request::Command(_) => LiveKind::Command,
            Request::Cancel(_) => LiveKind::Cancel,
            Request::ActorReset | Request::Shutdown(_) => LiveKind::Lifecycle,
        };
        self.live.insert(
            command_id,
            LiveCommand {
                emits_settlement: match request {
                    Request::Command(
                        CommandRequest::Guarded { command, .. }
                        | CommandRequest::Unguarded(command),
                    ) => self.adapter.emits_settlement(command),
                    _ => true,
                },
                client,
                admitted,
                reply: reply_tx,
                _permit: permit,
                pending: None,
                kind,
                graph,
                key: None,
                receipt: None,
                store_writes: Default::default(),
                read: false,
            },
        );
        self.active_clients
            .lock()
            .expect("active clients lock")
            .insert(command_id, client);
        let holds = match request {
            Request::Command(
                CommandRequest::Guarded { command, .. } | CommandRequest::Unguarded(command),
            ) => self.adapter.holds(command),
            _ => false,
        };
        let receipt = SubmissionReceipt {
            holds,
            command_id,
            reply: ReplyWaiter { receiver: reply_rx },
        };
        Ok(receipt)
    }
    fn process_admitted(
        &mut self,
        command_id: CommandId,
        client: ClientId,
        role: ClientRole,
        request: Request,
    ) {
        match request {
            Request::Command(command) => self.dispatch(command_id, command),
            Request::Cancel(cancel) => self.cancel(command_id, client, role, cancel),
            Request::ActorReset => {
                if role != ClientRole::Owner {
                    self.terminalize(
                        command_id,
                        RequestOutcome::Lifecycle(LifecycleOutcome::Refused {
                            failure: dispatch_failure("unauthorized", "only owner may reset"),
                        }),
                    );
                } else {
                    self.begin_lifecycle(command_id, LifecycleRequest::ResetActor);
                }
            }
            Request::Shutdown(request) => {
                if role != ClientRole::Owner {
                    self.terminalize(
                        command_id,
                        RequestOutcome::Lifecycle(LifecycleOutcome::Refused {
                            failure: dispatch_failure("unauthorized", "only owner may shutdown"),
                        }),
                    );
                } else {
                    self.begin_shutdown(command_id, request);
                }
            }
        }
    }
    fn dispatch(&mut self, id: CommandId, request: CommandRequest) {
        if !self.claim(id, &request) {
            return;
        }
        let command = match &request {
            CommandRequest::Unguarded(command) | CommandRequest::Guarded { command, .. } => command,
        };
        if let Some(live) = self.live.get_mut(&id) {
            // Pin the declared effect to this dispatch, including work that
            // settles asynchronously after the registry has moved.
            live.read = self
                .adapter
                .inspect_registry()
                .ok()
                .flatten()
                .is_some_and(|registry| {
                    registry
                        .operations()
                        .get(&command.operation)
                        .is_some_and(|entry| {
                            entry.declaration.effect == cardo_core::registry::OperationEffect::Read
                        })
                });
            cardo_store::managed::enter_call(&live.store_writes);
        }
        let result = match request {
            CommandRequest::Unguarded(command) => self.adapter.dispatch(id, command),
            CommandRequest::Guarded { fence, command } => {
                if fence.host_incarnation != self.incarnation {
                    Err(dispatch_failure(
                        "host_incarnation_conflict",
                        "guard belongs to a prior host incarnation",
                    ))
                } else {
                    self.adapter.dispatch_guarded(id, fence, command)
                }
            }
        };
        let finalized = self.adapter.after_dispatch();
        self.capture_all(finalized, Some(id));
        match result {
            Ok(report) => {
                self.capture_all(report.changes, Some(id));
                match report.disposition {
                    AdapterDisposition::Complete(outcome) => {
                        self.terminalize(id, RequestOutcome::Command(outcome))
                    }
                    AdapterDisposition::Pending(work) => {
                        if let Some(live) = self.live.get_mut(&id) {
                            live.pending = Some(work.work_id);
                        }
                        if let Err(error) = self.adapter.start_work(
                            work,
                            self.work_tx.clone(),
                            self.executor.as_ref(),
                        ) {
                            self.terminalize(
                                id,
                                RequestOutcome::Command(CommandOutcome::Unavailable {
                                    failure: dispatch_failure(&error.code, &error.message),
                                }),
                            );
                        }
                    }
                }
            }
            Err(failure) => {
                self.terminalize(
                    id,
                    RequestOutcome::Command(CommandOutcome::Refused { failure }),
                );
            }
        }
    }
    /// Claims the command's idempotency key ahead of every other check
    /// (wire v2 §10, I3). False when the claim answered the command.
    fn claim(&mut self, id: CommandId, request: &CommandRequest) -> bool {
        let command = match request {
            CommandRequest::Unguarded(command) | CommandRequest::Guarded { command, .. } => command,
        };
        let Some(key) = self.adapter.idempotency(command) else {
            return true;
        };
        let refused = |code: &str, message: &str| CommandOutcome::Refused {
            failure: DispatchFailure {
                code: code.into(),
                message: message.into(),
                details: json!({"operation": key.scope, "key": key.key}),
            },
        };
        let answer = match self.keys.claim(&key, id, Instant::now()) {
            Claim::Perform => {
                if let Some(live) = self.live.get_mut(&id) {
                    live.key = Some(key);
                }
                return true;
            }
            Claim::Done(outcome) => outcome,
            Claim::InFlight => refused(
                "idempotency_in_flight",
                "a live command holds this idempotency key",
            ),
            Claim::Uncertain => refused(
                "idempotency_uncertain",
                "this idempotency key's call has an unknown outcome",
            ),
        };
        self.terminalize(id, RequestOutcome::Command(answer));
        false
    }
    fn cancel(
        &mut self,
        cancel_id: CommandId,
        client: ClientId,
        role: ClientRole,
        request: CancelRequest,
    ) {
        let target = request.target_command_id;
        let Some(target_live) = self.live.get(&target) else {
            let outcome = self
                .tombstones
                .iter()
                .find(|t| t.client == client && t.command_id == target)
                .map(|t| {
                    if request.preempted {
                        CancelOutcome::Suppressed {
                            command_id: target,
                            execution: ExecutionCancel::Requested,
                        }
                    } else {
                        CancelOutcome::AlreadyTerminal {
                            command_id: target,
                            terminal_seq: t.terminal,
                        }
                    }
                })
                .unwrap_or(CancelOutcome::UnknownOrExpired { command_id: target });
            self.terminalize(cancel_id, RequestOutcome::Cancel(outcome));
            return;
        };
        if target_live.client != client && role != ClientRole::Owner {
            self.terminalize(
                cancel_id,
                RequestOutcome::Cancel(CancelOutcome::Refused {
                    command_id: target,
                    failure: dispatch_failure(
                        "unauthorized",
                        "only origin client or owner may cancel",
                    ),
                }),
            );
            return;
        }
        if !matches!(target_live.kind, LiveKind::Command) {
            self.terminalize(
                cancel_id,
                RequestOutcome::Cancel(CancelOutcome::Refused {
                    command_id: target,
                    failure: dispatch_failure(
                        "target_not_cancellable",
                        "only ordinary commands are cancellation targets",
                    ),
                }),
            );
            return;
        }
        let work = target_live.pending;
        match work {
            Some(work_id) => match self.adapter.cancel_work(work_id) {
                Ok(report) => {
                    self.capture_all(report.changes, Some(cancel_id));
                    match report.disposition {
                        AdapterCancelDisposition::Suppressed => {
                            let execution = self
                                .executor
                                .cancel(work_id)
                                .unwrap_or_else(|error| ExecutionCancel::Failed { failure: error });
                            self.terminalize(
                                target,
                                RequestOutcome::Command(self.adapter.cancelled_command_outcome()),
                            );
                            self.terminalize(
                                cancel_id,
                                RequestOutcome::Cancel(CancelOutcome::Suppressed {
                                    command_id: target,
                                    execution,
                                }),
                            );
                        }
                        AdapterCancelDisposition::AlreadyTerminal { outcome } => {
                            self.terminalize(target, RequestOutcome::Command(outcome));
                            self.terminalize(
                                cancel_id,
                                RequestOutcome::Cancel(CancelOutcome::AlreadyTerminal {
                                    command_id: target,
                                    terminal_seq: self.seq,
                                }),
                            );
                        }
                    }
                }
                Err(failure) => self.terminalize(
                    cancel_id,
                    RequestOutcome::Cancel(CancelOutcome::Uncertain { failure }),
                ),
            },
            None => self.terminalize(
                cancel_id,
                RequestOutcome::Cancel(CancelOutcome::Refused {
                    command_id: target,
                    failure: dispatch_failure(
                        "target_not_cancellable",
                        "target is not pending external work",
                    ),
                }),
            ),
        }
    }
    fn begin_lifecycle(&mut self, id: CommandId, request: LifecycleRequest) {
        if self.pending_lifecycle.is_some() {
            self.terminalize(
                id,
                RequestOutcome::Lifecycle(LifecycleOutcome::Refused {
                    failure: dispatch_failure(
                        "lifecycle_busy",
                        "another lifecycle request is active",
                    ),
                }),
            );
            return;
        }
        let result = self
            .lifecycle
            .as_mut()
            .expect("lifecycle available")
            .request(request.clone(), self.lifecycle_tx.clone());
        match result {
            Ok(()) => {
                self.pending_lifecycle = Some(PendingLifecycle {
                    command_id: id,
                    request,
                    settled: vec![],
                    cancelled: vec![],
                    saved: false,
                })
            }
            Err(failure) => {
                self.terminalize(id, RequestOutcome::Lifecycle(lifecycle_failure(failure)))
            }
        }
    }
    fn begin_shutdown(&mut self, id: CommandId, request: ShutdownRequest) {
        let policy = request.policy;
        match self.adapter.apply_shutdown_policy(id, policy) {
            Ok(report) => {
                self.capture_all(report.changes, Some(id));
                match report.disposition {
                    AdapterDisposition::Complete(outcome) => {
                        self.finish_shutdown_policy(id, outcome, report.shutdown_persistence)
                    }
                    AdapterDisposition::Pending(work) => {
                        if let Some(live) = self.live.get_mut(&id) {
                            live.pending = Some(work.work_id);
                        }
                        self.pending_shutdown_policy =
                            Some(PendingShutdownPolicy { command_id: id });
                        if let Err(error) = self.executor.start(work, self.work_tx.clone()) {
                            self.pending_shutdown_policy = None;
                            self.terminalize(
                                id,
                                RequestOutcome::Lifecycle(LifecycleOutcome::Unavailable {
                                    failure: dispatch_failure(&error.code, &error.message),
                                }),
                            );
                        }
                    }
                }
            }
            Err(failure) => self.terminalize(
                id,
                RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain { failure }),
            ),
        }
    }
    fn finish_shutdown_policy(
        &mut self,
        id: CommandId,
        outcome: CommandOutcome,
        attestation: Option<ShutdownPersistence>,
    ) {
        match outcome {
            CommandOutcome::Succeeded { .. } | CommandOutcome::Read { .. } => match attestation {
                Some(ShutdownPersistence::Saved { .. }) => self.proceed_shutdown(id, true),
                Some(ShutdownPersistence::NotSaved) => self.proceed_shutdown(id, false),
                None => self.terminalize(
                    id,
                    RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain {
                        failure: dispatch_failure(
                            "shutdown_unattested",
                            "successful shutdown policy carried no persistence attestation",
                        ),
                    }),
                ),
            },
            CommandOutcome::Refused { failure } => self.terminalize(
                id,
                RequestOutcome::Lifecycle(LifecycleOutcome::Refused { failure }),
            ),
            CommandOutcome::Unavailable { failure } => self.terminalize(
                id,
                RequestOutcome::Lifecycle(LifecycleOutcome::Unavailable { failure }),
            ),
            CommandOutcome::Uncertain { failure } => self.terminalize(
                id,
                RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain { failure }),
            ),
        }
    }
    fn proceed_shutdown(&mut self, id: CommandId, saved: bool) {
        self.availability = Availability::Closing;
        self.capture(
            AdapterChange {
                kind: ChangeKind::AvailabilityChanged,
                graph: None,
                detail: None,
                graph_id: None,
                registry_generation: None,
                job: None,
            },
            Some(id),
        );
        if let Some(pending) = self.pending_lifecycle.take() {
            self.terminalize(
                pending.command_id,
                RequestOutcome::Lifecycle(LifecycleOutcome::Unavailable {
                    failure: dispatch_failure(
                        "shutdown_cancelled",
                        "shutdown superseded the active lifecycle request",
                    ),
                }),
            );
        }
        let ids: Vec<_> = self
            .live
            .keys()
            .copied()
            .filter(|other| *other != id)
            .collect();
        let mut settled = vec![];
        let mut cancelled = vec![];
        for other in ids {
            if let Some(live) = self.live.get(&other)
                && let Some(work) = live.pending
            {
                let _ = self.adapter.cancel_work(work);
                let _ = self.executor.cancel(work);
            }
            let kind = self
                .live
                .get(&other)
                .map(|live| live.kind)
                .expect("live command");
            match kind {
                LiveKind::Command => {
                    cancelled.push(other);
                    self.terminalize(
                        other,
                        RequestOutcome::Command(CommandOutcome::Unavailable {
                            failure: dispatch_failure(
                                "shutdown_cancelled",
                                "accepted command cancelled by shutdown",
                            ),
                        }),
                    );
                }
                LiveKind::Cancel => {
                    settled.push(other);
                    self.terminalize(
                        other,
                        RequestOutcome::Cancel(CancelOutcome::Uncertain {
                            failure: dispatch_failure(
                                "shutdown_cancelled",
                                "cancellation control interrupted by shutdown",
                            ),
                        }),
                    );
                }
                LiveKind::Lifecycle => {
                    settled.push(other);
                    self.terminalize(
                        other,
                        RequestOutcome::Lifecycle(LifecycleOutcome::Unavailable {
                            failure: dispatch_failure(
                                "shutdown_cancelled",
                                "lifecycle control interrupted by shutdown",
                            ),
                        }),
                    );
                }
            }
        }
        let result = self
            .lifecycle
            .as_mut()
            .expect("lifecycle available")
            .request(
                LifecycleRequest::Stop {
                    reason: CloseReason::Graceful,
                },
                self.lifecycle_tx.clone(),
            );
        match result {
            Ok(()) => {
                self.pending_lifecycle = Some(PendingLifecycle {
                    command_id: id,
                    request: LifecycleRequest::Stop {
                        reason: CloseReason::Graceful,
                    },
                    settled,
                    cancelled,
                    saved,
                })
            }
            Err(failure) => {
                self.terminalize(id, RequestOutcome::Lifecycle(lifecycle_failure(failure)))
            }
        }
    }
    fn drain_work(&mut self) {
        while let Ok(completion) = self.work_rx.try_recv() {
            self.complete_work(completion);
        }
    }
    fn complete_work(&mut self, completion: WorkCompletion) {
        let command_id = completion.command_id;
        if !self.live.contains_key(&command_id) {
            return;
        }
        cardo_store::managed::enter_call(&self.live[&command_id].store_writes);
        let result = self.adapter.complete_work(completion);
        let finalized = self.adapter.after_dispatch();
        self.capture_all(finalized, Some(command_id));
        match result {
            Ok(report) => {
                self.capture_all(report.changes, Some(command_id));
                if self
                    .pending_shutdown_policy
                    .as_ref()
                    .is_some_and(|policy| policy.command_id == command_id)
                {
                    self.pending_shutdown_policy = None;
                    match report.disposition {
                        AdapterDisposition::Complete(outcome) => self.finish_shutdown_policy(
                            command_id,
                            outcome,
                            report.shutdown_persistence,
                        ),
                        AdapterDisposition::Pending(_) => self.terminalize(
                            command_id,
                            RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain {
                                failure: dispatch_failure(
                                    "shutdown_policy_pending_twice",
                                    "shutdown policy completion remained pending",
                                ),
                            }),
                        ),
                    }
                    return;
                }
                match report.disposition {
                    AdapterDisposition::Complete(outcome) => {
                        self.terminalize(command_id, RequestOutcome::Command(outcome))
                    }
                    AdapterDisposition::Pending(work) => {
                        if let Some(live) = self.live.get_mut(&command_id) {
                            live.pending = Some(work.work_id);
                        }
                        if let Err(error) = self.adapter.start_work(
                            work,
                            self.work_tx.clone(),
                            self.executor.as_ref(),
                        ) {
                            self.terminalize(
                                command_id,
                                RequestOutcome::Command(CommandOutcome::Unavailable {
                                    failure: dispatch_failure(&error.code, &error.message),
                                }),
                            );
                        }
                    }
                }
            }
            Err(failure) => {
                if self
                    .pending_shutdown_policy
                    .as_ref()
                    .is_some_and(|policy| policy.command_id == command_id)
                {
                    self.pending_shutdown_policy = None;
                    self.terminalize(
                        command_id,
                        RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain { failure }),
                    );
                } else {
                    self.terminalize(
                        command_id,
                        RequestOutcome::Command(CommandOutcome::Uncertain { failure }),
                    );
                }
            }
        }
    }
    fn drain_lifecycle(&mut self) -> Result<(), OwnerFailure> {
        while let Ok(result) = self.lifecycle_rx.try_recv() {
            self.complete_lifecycle(result)?;
        }
        Ok(())
    }
    fn complete_lifecycle(
        &mut self,
        result: Result<LifecycleCompletion, LifecycleFailure>,
    ) -> Result<(), OwnerFailure> {
        let Some(pending) = self.pending_lifecycle.take() else {
            return Ok(());
        };
        match (pending.request, result) {
            (LifecycleRequest::ResetActor, Ok(LifecycleCompletion::Reset(report))) => {
                self.capture(
                    AdapterChange {
                        kind: ChangeKind::ActorReset,
                        graph: None,
                        detail: None,
                        graph_id: None,
                        registry_generation: None,
                        job: None,
                    },
                    Some(pending.command_id),
                );
                self.terminalize(
                    pending.command_id,
                    RequestOutcome::Lifecycle(LifecycleOutcome::Reset(report)),
                );
            }
            (LifecycleRequest::Stop { .. }, Ok(LifecycleCompletion::Stopped(stopped))) => {
                let changes = self.adapter.shutdown().map_err(|error| OwnerFailure {
                    message: error.message,
                })?;
                self.capture_all(changes, Some(pending.command_id));
                let lifecycle = self.lifecycle.take().expect("lifecycle available");
                lifecycle.join().map_err(|error| OwnerFailure {
                    message: error.message,
                })?;
                let mut settled = pending.settled;
                settled.extend(stopped.settled);
                let mut cancelled = pending.cancelled;
                cancelled.extend(stopped.cancelled);
                let report = ShutdownReport {
                    settled,
                    cancelled,
                    uncertain: stopped.uncertain,
                    saved: pending.saved,
                    resident_stopped: true,
                    adapter_stopped: true,
                };
                self.terminalize(
                    pending.command_id,
                    RequestOutcome::Lifecycle(LifecycleOutcome::Shutdown(report.clone())),
                );
                self.broadcast_closed(CloseReason::Graceful);
                self.shutdown = Some(report);
            }
            (_, Err(failure)) => self.terminalize(
                pending.command_id,
                RequestOutcome::Lifecycle(lifecycle_failure(failure)),
            ),
            (_, Ok(_)) => self.terminalize(
                pending.command_id,
                RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain {
                    failure: dispatch_failure(
                        "lifecycle_protocol",
                        "participant returned mismatched lifecycle completion",
                    ),
                }),
            ),
        }
        Ok(())
    }
    fn poll(&mut self) {
        if let Ok(report) = self.adapter.poll_changes() {
            self.capture_all(report.changes, None);
        }
    }
    fn subscribe(&mut self) -> Result<SubscribeParts, AdmissionRefusal> {
        self.prepare_snapshot()
            .map_err(|e| refusal(&e.code, &e.message))?;
        self.subscribe_prepared()
    }
    fn subscribe_prepared(&mut self) -> Result<SubscribeParts, AdmissionRefusal> {
        if self.availability == Availability::Unavailable {
            return Err(refusal("unavailable", "runtime owner unavailable"));
        }
        let snapshot = self
            .snapshot_prepared()
            .map_err(|error| refusal(&error.code, &error.message))?;
        let (sender, receiver) =
            crossbeam_channel::bounded(self.config.subscription_capacity.max(1));
        let id = Uuid::new_v4();
        let lag = LagSlot::default();
        self.subscribers.insert(
            id,
            Subscriber {
                sender,
                bytes: Arc::new(Capacity::new(self.config.subscription_bytes)),
                lag: lag.clone(),
            },
        );
        self.subscribers_changed();
        Ok((snapshot.clone(), snapshot.cursor, receiver, lag, id))
    }
    /// The ring read and the subscription happen in this one owner turn,
    /// so the first live change is the first seq after the newest. It
    /// consults the kernel lane and the lanes `documents` names (every
    /// lane without it); a named id with no lane, or no filter, also
    /// consults `retired_through` (wire v2 §3.6 L3).
    fn resume(
        &mut self,
        after: ServiceSeq,
        graphs: Option<&BTreeSet<String>>,
    ) -> Result<ResumeParts, AdmissionRefusal> {
        self.prepare_snapshot()
            .map_err(|e| refusal(&e.code, &e.message))?;
        let newest = self.seq;
        let mut lanes = vec![&self.kernel_lane];
        let mut floor = 0;
        match graphs {
            None => {
                lanes.extend(self.lanes.values());
                floor = self.retired_through;
            }
            Some(ids) => {
                for id in ids {
                    match self.lanes.get(id) {
                        Some(lane) => lanes.push(lane),
                        None => floor = self.retired_through,
                    }
                }
            }
        }
        let floor = lanes
            .iter()
            .map(|lane| lane.floor)
            .fold(floor, ServiceSeq::max);
        let consulted = || lanes.iter().flat_map(|lane| lane.lines.iter());
        if after > newest || after < floor {
            let oldest = consulted()
                .map(|line| line.cursor)
                .filter(|cursor| *cursor > floor)
                .min()
                .unwrap_or(newest);
            return Ok(Err((oldest, newest)));
        }
        let mut lines: Vec<RingLine> = consulted()
            .filter(|line| line.cursor > after)
            .cloned()
            .collect();
        lines.sort_by_key(|line| line.cursor);
        Ok(Ok((lines, self.subscribe_prepared()?)))
    }
    /// Files the change's line in its graph's lane, or the kernel
    /// lane when that graph has none (wire v2 §3.6 L1, L2).
    fn retain(&mut self, change: &ServiceChange) -> usize {
        let Some(body) = event_body(change) else {
            return usize::MAX;
        };
        let Some(line) = serialize_event(&body) else {
            return usize::MAX;
        };
        let graph = body.get("document_id").and_then(Value::as_str);
        self.retain_line(change, graph, line)
    }
    fn retain_line(&mut self, change: &ServiceChange, graph: Option<&str>, line: String) -> usize {
        let line = RingLine {
            cursor: change.seq,
            line: line.into(),
        };
        let bytes = line.line.len();
        let Some(id) = graph else {
            self.kernel_lane.push(line, &self.config);
            return bytes;
        };
        if change.change.kind == ChangeKind::GraphOpened {
            let floor = self.retired_through;
            self.lanes.entry(id.to_owned()).or_insert_with(|| Lane {
                floor,
                ..Lane::default()
            });
        }
        let Some(lane) = self.lanes.get_mut(id) else {
            self.kernel_lane.push(line, &self.config);
            return bytes;
        };
        lane.push(line, &self.config);
        if change.change.kind == ChangeKind::GraphClosed {
            self.lanes.remove(id);
            self.retired_through = change.seq;
        }
        bytes
    }
    fn prepare_snapshot(&mut self) -> Result<(), DispatchFailure> {
        let changes = self.adapter.before_snapshot()?;
        self.capture_all(changes, None);
        Ok(())
    }
    fn snapshot(&mut self) -> Result<ServiceSnapshot, DispatchFailure> {
        self.prepare_snapshot()?;
        self.snapshot_prepared()
    }
    fn snapshot_prepared(&mut self) -> Result<ServiceSnapshot, DispatchFailure> {
        let snapshot = self.adapter.snapshot()?;
        Ok(ServiceSnapshot {
            cursor: self.seq,
            host_incarnation: self.incarnation,
            availability: self.availability,
            graphs: snapshot.graphs,
            registry_generation: snapshot.registry_generation,
            jobs: snapshot.jobs,
        })
    }
    fn capture_all(&mut self, changes: Vec<AdapterChange>, cause: Option<CommandId>) {
        for mut change in changes {
            let attributed = change
                .detail
                .as_mut()
                .and_then(serde_json::Value::as_object_mut)
                .and_then(|detail| detail.remove("__cardo_call_cause"))
                .and_then(|value| serde_json::from_value(value).ok());
            self.capture(change, attributed.or(cause));
        }
    }
    fn capture(&mut self, change: AdapterChange, cause: Option<CommandId>) {
        crate::perf::span("owner.capture", || self.capture_inner(change, cause));
    }
    fn capture_inner(&mut self, change: AdapterChange, cause: Option<CommandId>) {
        if change.kind == ChangeKind::Receipt
            && let Some(live) = cause.and_then(|id| self.live.get_mut(&id))
        {
            live.receipt = change.detail.clone();
        }
        let captured = ServiceChange {
            seq: self.next_seq(),
            cause,
            host_incarnation: self.incarnation,
            change,
        };
        let bytes = self.retain(&captured);
        self.fanout(captured, bytes);
    }
    fn capture_settlement(
        &mut self,
        cause: CommandId,
        graph: Option<String>,
        outcome: &mut RequestOutcome,
    ) {
        crate::perf::span("owner.capture", || {
            let mut captured = ServiceChange {
                seq: self.seq.saturating_add(1),
                cause: Some(cause),
                host_incarnation: self.incarnation,
                change: AdapterChange {
                    kind: ChangeKind::ResultSettled,
                    graph: None,
                    registry_generation: None,
                    job: None,
                    detail: Some(Value::Null),
                    graph_id: graph,
                },
            };
            let Some(line) =
                serialize_settlement(&mut captured, outcome, !self.subscribers.is_empty())
            else {
                return;
            };
            self.seq = captured.seq;
            let bytes = self.retain_line(&captured, captured.change.graph_id.as_deref(), line);
            self.fanout(captured, bytes);
        });
    }
    fn fanout(&mut self, captured: ServiceChange, bytes: usize) {
        // An overflowed subscriber is dropped at once: its receiver
        // drains what was queued, then reports one Lagged and ends.
        let fanout = crate::perf::Timer::start();
        let subscribers = self.subscribers.len();
        let captured = Arc::new(captured);
        self.subscribers.retain(|_, subscriber| {
            let Some(permit) = subscriber.bytes.acquire_weight(bytes) else {
                let _ = subscriber
                    .lag
                    .set((captured.seq.saturating_sub(1), captured.seq));
                return false;
            };
            match subscriber.sender.try_send(QueuedObservation {
                observation: Observation::Change(Arc::clone(&captured)),
                _permit: Some(permit),
            }) {
                Ok(()) => true,
                Err(TrySendError::Full(_)) => {
                    let _ = subscriber
                        .lag
                        .set((captured.seq.saturating_sub(1), captured.seq));
                    false
                }
                Err(TrySendError::Disconnected(_)) => false,
            }
        });
        if self.subscribers.len() != subscribers {
            self.subscribers_changed();
        }
        crate::perf::record_measurement("owner.fanout", fanout.elapsed());
    }
    fn subscribers_changed(&mut self) {
        self.adapter.live_subscribers(self.subscribers.len());
    }
    fn terminalize(&mut self, id: CommandId, mut outcome: RequestOutcome) {
        if let Some(live) = self.live.remove(&id) {
            if let RequestOutcome::Command(
                CommandOutcome::Refused { failure } | CommandOutcome::Unavailable { failure },
            ) = &mut outcome
            {
                if live.store_writes.wrote() {
                    failure.details["effect"] = json!("unknown");
                }
                if live.read && failure.details["effect"] == "unknown" {
                    failure.details["effect"] = json!("none");
                    // A tracked read may have run. Its old fix describes
                    // replay of a write whose effect is unknown.
                    if failure.details["call"].is_string()
                        && matches!(failure.code.as_str(), "call_cancelled" | "call_timeout")
                        && let Some(violations) = failure.details["violations"].as_array_mut()
                    {
                        for violation in violations.iter_mut().filter(|v| v["rule"] == failure.code)
                        {
                            violation["fix"] = json!("the read can be repeated");
                        }
                    }
                }
            }
            if let (Some(key), RequestOutcome::Command(command)) = (&live.key, &outcome) {
                self.keys.settle(key, id, command, Instant::now());
            }
            self.active_clients
                .lock()
                .expect("active clients lock")
                .remove(&id);
            if live.emits_settlement {
                self.capture_settlement(id, live.graph, &mut outcome);
            }
            let terminal = self.next_seq();
            let is_command = matches!(outcome, RequestOutcome::Command(_));
            let _ = live.reply.send(CorrelatedReply {
                client_id: live.client,
                command_id: id,
                admitted_seq: live.admitted,
                terminal_seq: terminal,
                outcome,
                receipt: live.receipt,
            });
            if is_command {
                self.tombstones.push_back(Tombstone {
                    command_id: id,
                    client: live.client,
                    terminal,
                });
                while self.tombstones.len() > self.config.terminal_tombstone_capacity.get() {
                    self.tombstones.pop_front();
                }
            }
        }
    }
    fn broadcast_closed(&mut self, reason: CloseReason) {
        for sub in self.subscribers.values() {
            let _ = sub.sender.try_send(QueuedObservation {
                observation: Observation::Closed { reason },
                _permit: None,
            });
        }
        self.subscribers.clear();
        self.subscribers_changed();
    }
    fn force_owner_loss(&mut self) -> Result<(), OwnerFailure> {
        self.availability = Availability::Unavailable;
        let ids: Vec<_> = self.live.keys().copied().collect();
        for id in ids {
            let kind = self
                .live
                .get(&id)
                .map(|live| live.kind)
                .expect("live command");
            let failure = dispatch_failure("owner_lost", "runtime owner input was disconnected");
            match kind {
                LiveKind::Command => self.terminalize(
                    id,
                    RequestOutcome::Command(CommandOutcome::Uncertain { failure }),
                ),
                LiveKind::Cancel => self.terminalize(
                    id,
                    RequestOutcome::Cancel(CancelOutcome::Uncertain { failure }),
                ),
                LiveKind::Lifecycle => self.terminalize(
                    id,
                    RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain { failure }),
                ),
            }
        }
        if let Some(mut lifecycle) = self.lifecycle.take() {
            let _ = lifecycle.request(
                LifecycleRequest::Stop {
                    reason: CloseReason::OwnerLost,
                },
                self.lifecycle_tx.clone(),
            );
            let _ = self.adapter.shutdown();
            let _ = lifecycle.join();
        }
        self.broadcast_closed(CloseReason::OwnerLost);
        Err(OwnerFailure {
            message: "all runtime clients disconnected without orderly shutdown".into(),
        })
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
