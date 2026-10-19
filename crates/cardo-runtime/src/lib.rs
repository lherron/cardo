//! Product-neutral, single-owner application runtime.
//!
//! The service owns admission and ordered publication; [`core_adapter`] binds
//! core documents and operations to that existing owner thread.

pub mod clock;
pub mod core_adapter;
pub mod ingest;
mod keys;
pub mod lane;
pub mod ledger;
pub mod operation;
mod query;
mod redproof;
pub mod wire;

pub mod service {
    use crossbeam_channel::{Receiver, Sender, TrySendError};
    use serde::{Deserialize, Serialize};
    use serde_json::{Value, json};
    use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
    use std::num::NonZeroUsize;
    use std::sync::{Arc, Mutex, OnceLock};
    use std::thread::{self, JoinHandle};
    use std::time::{Duration, Instant};
    use uuid::Uuid;

    pub use crate::keys::IdempotencyKey;
    use crate::keys::{Claim, Keys};

    pub type ClientId = Uuid;
    pub type CommandId = Uuid;
    pub type WorkId = Uuid;
    pub type ServiceSeq = u64;
    pub type RegistryGeneration = u64;
    pub type ParticipantGeneration = u64;

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum ClientRole {
        Gui,
        Codex,
        Tui,
        External,
        Owner,
    }
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Availability {
        Running,
        Closing,
        Unavailable,
    }
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum CloseReason {
        Graceful,
        OwnerLost,
        Forced,
    }

    /// The default event ring bound (wire v2 §3.1).
    pub const DEFAULT_RING_EVENTS: usize = 4096;
    pub const DEFAULT_RING_BYTES: usize = 32 * 1024 * 1024;

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct RuntimeConfig {
        pub command_capacity: usize,
        pub subscription_capacity: usize,
        pub terminal_tombstone_capacity: NonZeroUsize,
        pub control_poll_millis: u64,
        /// The event ring bound (wire v2 §3.1): the most event lines kept,
        /// and the most serialised bytes across them.
        pub ring_events: usize,
        pub ring_bytes: usize,
    }
    /// One retained event line: its cursor and the serialised
    /// `{"event": …}` line exactly as a live subscriber receives it.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct RingLine {
        pub cursor: ServiceSeq,
        pub line: Arc<str>,
    }
    /// The answer to [`KernelClient::resume`].
    pub enum Resumed {
        /// Every retained line after the cursor, then a live subscription
        /// taken atomically with that read: no line is missed or repeated.
        Replay {
            lines: Vec<RingLine>,
            subscription: Subscription,
        },
        /// The cursor is older than the ring retains, or newer than the
        /// newest seq; nothing was subscribed.
        Lagged {
            after: ServiceSeq,
            oldest: ServiceSeq,
            newest: ServiceSeq,
        },
    }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct AdmissionRefusal {
        pub code: String,
        pub message: String,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct DispatchFailure {
        pub code: String,
        pub message: String,
        pub details: Value,
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub enum PersistenceIntent {
        Save { destination: String },
        SaveAs { destination: String },
        Copy { destination: String },
        Load { source: String },
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct KernelCommand {
        pub operation: String,
        pub arguments: Value,
        pub persistence: Option<PersistenceIntent>,
        /// Why, in the product's words (wire v2 §12): an opaque JSON object
        /// every receipt the command produces carries.
        #[serde(default)]
        pub cause: Option<Value>,
    }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct TargetFence {
        pub document_id: Option<String>,
        pub session_token: Option<String>,
        pub expected_revision: Option<u64>,
        pub host_incarnation: u64,
        /// A node-scoped fence's read predicates (semantics §4.1). When
        /// present, `expected_revision` is absent.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub reads: Option<Vec<cardo_core::ReadPredicate>>,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub enum CommandRequest {
        Unguarded(KernelCommand),
        Guarded {
            fence: TargetFence,
            command: KernelCommand,
        },
    }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct CancelRequest {
        pub target_command_id: CommandId,
        #[serde(skip)]
        preempted: bool,
    }
    impl CancelRequest {
        pub fn new(target_command_id: CommandId) -> Self {
            Self {
                target_command_id,
                preempted: false,
            }
        }
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub enum Request {
        Command(CommandRequest),
        Cancel(CancelRequest),
        ActorReset,
        Shutdown(ShutdownRequest),
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub enum CommandOutcome {
        Succeeded { value: Value },
        Refused { failure: DispatchFailure },
        Uncertain { failure: DispatchFailure },
        Unavailable { failure: DispatchFailure },
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub enum ExecutionCancel {
        Requested,
        Unsupported,
        Failed { failure: ExecutorFailure },
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub enum CancelOutcome {
        Suppressed {
            command_id: CommandId,
            execution: ExecutionCancel,
        },
        AlreadyTerminal {
            command_id: CommandId,
            terminal_seq: ServiceSeq,
        },
        UnknownOrExpired {
            command_id: CommandId,
        },
        Refused {
            command_id: CommandId,
            failure: DispatchFailure,
        },
        Uncertain {
            failure: DispatchFailure,
        },
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub enum LifecycleOutcome {
        Reset(ActorResetReport),
        Shutdown(ShutdownReport),
        Refused { failure: DispatchFailure },
        Uncertain { failure: DispatchFailure },
        Unavailable { failure: DispatchFailure },
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub enum RequestOutcome {
        Command(CommandOutcome),
        Cancel(CancelOutcome),
        Lifecycle(LifecycleOutcome),
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct CorrelatedReply {
        pub client_id: ClientId,
        pub command_id: CommandId,
        pub admitted_seq: ServiceSeq,
        pub terminal_seq: ServiceSeq,
        pub outcome: RequestOutcome,
    }

    pub struct SubmissionReceipt {
        pub command_id: CommandId,
        pub reply: ReplyWaiter,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct DocumentReadback {
        pub document_id: String,
        pub session_token: String,
        pub revision: u64,
        pub authored: Result<Value, DispatchFailure>,
        pub current: bool,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct PersistenceReadback {
        pub active_destination: Option<String>,
        pub saved_authored: Option<Value>,
        pub saved_revision: Option<u64>,
        pub current_authored: Result<Value, DispatchFailure>,
        pub dirty: bool,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct JobReadback {
        pub job_id: String,
        pub document_id: String,
        pub session_token: String,
        pub revision: u64,
        pub epoch: u64,
        pub state: String,
        pub current: bool,
    }
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum ChangeKind {
        DocumentReplaced,
        AuthoredCommitted,
        PersistenceChanged,
        RegistryChanged,
        JobChanged,
        CurrentnessChanged,
        AvailabilityChanged,
        ActorReset,
        DocumentOpened,
        DocumentClosed,
        Receipt,
        ResultSettled,
        /// An ingest run settled (ingest spec §7); `detail` carries
        /// `{document_id, binding, result, receipt_id?, edits, cursor_changed, error?}`.
        IngestSettled,
        /// A binding's source process restarted or broke protocol (ingest
        /// spec §5, §7). Reserved for the source supervisor.
        IngestSource,
        /// A rebuildable document's `bootstrapping` flag changed
        /// (projections v1 §5, R3); `detail` carries `{document_id,
        /// bootstrapping}`.
        DocumentBootstrapping,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct AdapterChange {
        pub kind: ChangeKind,
        pub document: Option<DocumentReadback>,
        pub persistence: Option<PersistenceReadback>,
        pub registry_generation: Option<RegistryGeneration>,
        pub job: Option<JobReadback>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub detail: Option<Value>,
        /// The document a change without a readback concerns: a
        /// `result.settled`'s command's document (wire v2 §3.6 L1).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub document_id: Option<String>,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct ServiceChange {
        pub seq: ServiceSeq,
        pub cause: Option<CommandId>,
        pub host_incarnation: u64,
        pub change: AdapterChange,
    }
    /// A change's wire event body (wire v1 §9): the dotted kind, `cursor`,
    /// `cause`, `host_incarnation` and the `document_id` it concerns. `None`
    /// when the change does not serialise.
    pub fn event_body(change: &ServiceChange) -> Option<Value> {
        let mut body = serde_json::to_value(&change.change).ok()?;
        let map = body.as_object_mut()?;
        let kind = map
            .get("kind")
            .and_then(Value::as_str)
            .unwrap_or("")
            .chars()
            .enumerate()
            .fold(String::new(), |mut name, (index, character)| {
                if index > 0 && character.is_uppercase() {
                    name.push('.');
                }
                name.extend(character.to_lowercase());
                name
            });
        map.insert("kind".into(), json!(kind));
        map.insert("cursor".into(), json!(change.seq));
        map.insert("cause".into(), json!(change.cause));
        map.insert("host_incarnation".into(), json!(change.host_incarnation));
        if let Some(id) = change
            .change
            .document
            .as_ref()
            .map(|document| &document.document_id)
        {
            map.insert("document_id".into(), json!(id));
        } else if let Some(id) = change
            .change
            .detail
            .as_ref()
            .and_then(|detail| detail.get("document_id"))
        {
            map.insert("document_id".into(), id.clone());
        }
        Some(body)
    }
    /// A command's `args.document_id`, when it is a string.
    fn addressed_document(command: &KernelCommand) -> Option<String> {
        command
            .arguments
            .get("document_id")
            .and_then(Value::as_str)
            .map(str::to_owned)
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct AdapterSnapshot {
        pub documents: BTreeMap<String, DocumentReadback>,
        pub persistence: Option<PersistenceReadback>,
        pub registry_generation: RegistryGeneration,
        pub jobs: Vec<JobReadback>,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct ServiceSnapshot {
        pub cursor: ServiceSeq,
        pub host_incarnation: u64,
        pub availability: Availability,
        pub documents: BTreeMap<String, DocumentReadback>,
        pub persistence: Option<PersistenceReadback>,
        pub registry_generation: RegistryGeneration,
        pub jobs: Vec<JobReadback>,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct WorkRequest {
        pub work_id: WorkId,
        pub command_id: CommandId,
        pub kind: String,
        pub input: Value,
        pub fence: Option<TargetFence>,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct WorkCompletion {
        pub work_id: WorkId,
        pub command_id: CommandId,
        pub result: Result<Value, DispatchFailure>,
    }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct ExecutorFailure {
        pub code: String,
        pub message: String,
    }
    pub trait WorkExecutor: Send + Sync + 'static {
        fn start(
            &self,
            work: WorkRequest,
            completion: Sender<WorkCompletion>,
        ) -> Result<(), ExecutorFailure>;
        fn cancel(&self, work_id: WorkId) -> Result<ExecutionCancel, ExecutorFailure>;
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub enum AdapterDisposition {
        Complete(CommandOutcome),
        Pending(WorkRequest),
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub enum ShutdownPersistence {
        NotSaved,
        Saved { destination: String, revision: u64 },
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct AdapterDispatchReport {
        pub disposition: AdapterDisposition,
        pub changes: Vec<AdapterChange>,
        pub shutdown_persistence: Option<ShutdownPersistence>,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct AdapterPollReport {
        pub changes: Vec<AdapterChange>,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub enum AdapterCancelDisposition {
        Suppressed,
        AlreadyTerminal { outcome: CommandOutcome },
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct AdapterCancelReport {
        pub disposition: AdapterCancelDisposition,
        pub changes: Vec<AdapterChange>,
    }
    pub trait DispatchAdapter: Send + 'static {
        /// Called once with the owner's configuration, before any dispatch.
        fn configure(&mut self, _config: &RuntimeConfig) {}
        /// The key `command` carries when its operation declares idempotency
        /// (wire v2 §10, I3); the owner claims it before dispatch.
        fn idempotency(&self, _command: &KernelCommand) -> Option<IdempotencyKey> {
            None
        }
        fn cancelled_command_outcome(&self) -> CommandOutcome {
            CommandOutcome::Unavailable {
                failure: dispatch_failure("cancelled", "work was suppressed by cancellation"),
            }
        }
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
        fn apply_shutdown_policy(
            &mut self,
            command_id: CommandId,
            policy: ShutdownPolicy,
        ) -> Result<AdapterDispatchReport, DispatchFailure>;
        fn dispatch(
            &mut self,
            command_id: CommandId,
            command: KernelCommand,
        ) -> Result<AdapterDispatchReport, DispatchFailure>;
        fn dispatch_guarded(
            &mut self,
            command_id: CommandId,
            fence: TargetFence,
            command: KernelCommand,
        ) -> Result<AdapterDispatchReport, DispatchFailure>;
        fn complete_work(
            &mut self,
            completion: WorkCompletion,
        ) -> Result<AdapterDispatchReport, DispatchFailure>;
        fn cancel_work(&mut self, work_id: WorkId) -> Result<AdapterCancelReport, DispatchFailure>;
        fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure>;
        fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure>;
        fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure>;
    }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub enum LifecycleRequest {
        ResetActor,
        Stop { reason: CloseReason },
    }
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum LifecyclePhase {
        Reset,
        Stop,
    }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct LifecycleFailure {
        pub phase: LifecyclePhase,
        pub code: String,
        pub message: String,
        pub uncertain: bool,
    }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct ActorResetReport {
        pub retired_generation: ParticipantGeneration,
        pub active_generation: ParticipantGeneration,
        pub settled: Vec<CommandId>,
        pub cancelled: Vec<CommandId>,
        pub uncertain: Vec<CommandId>,
    }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct ParticipantStopped {
        pub retired_generation: ParticipantGeneration,
        pub settled: Vec<CommandId>,
        pub cancelled: Vec<CommandId>,
        pub uncertain: Vec<CommandId>,
    }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub enum LifecycleCompletion {
        Reset(ActorResetReport),
        Stopped(ParticipantStopped),
    }
    pub trait LifecycleParticipant: Send + 'static {
        fn request(
            &mut self,
            request: LifecycleRequest,
            completion: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
        ) -> Result<(), LifecycleFailure>;
        fn join(self: Box<Self>) -> Result<(), LifecycleFailure>;
    }

    pub struct ReplyWaiter {
        receiver: Receiver<CorrelatedReply>,
    }
    impl ReplyWaiter {
        pub fn recv(self) -> Result<CorrelatedReply, crossbeam_channel::RecvError> {
            self.receiver.recv()
        }
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub enum Observation {
        Change(ServiceChange),
        Lagged {
            after: ServiceSeq,
            newest: ServiceSeq,
        },
        Closed {
            reason: CloseReason,
        },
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
        receiver: Receiver<Observation>,
        lag: LagSlot,
        lag_reported: bool,
        client: KernelClient,
        id: Uuid,
    }
    impl Subscription {
        #[cfg(test)]
        pub(crate) fn try_recv_now(&mut self) -> Option<Observation> {
            let observation = match self.receiver.try_recv() {
                Ok(observation) => observation,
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
        pub fn recv(&mut self) -> Option<Observation> {
            let Ok(observation) = self.receiver.recv() else {
                return self.lagged();
            };
            self.note(&observation);
            Some(observation)
        }
        pub fn recv_timeout(
            &mut self,
            timeout: std::time::Duration,
        ) -> Result<Observation, crossbeam_channel::RecvTimeoutError> {
            let observation = match self.receiver.recv_timeout(timeout) {
                Ok(observation) => observation,
                Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
                    return self
                        .lagged()
                        .ok_or(crossbeam_channel::RecvTimeoutError::Disconnected);
                }
                Err(timeout) => return Err(timeout),
            };
            self.note(&observation);
            Ok(observation)
        }
        /// A plain snapshot of the current documents and cursor. It does not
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
                .map_err(|_| refusal("owner_unavailable", "runtime owner stopped"))?;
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
        /// documents' lanes are consulted (§3.6), so another document's
        /// traffic cannot make it lag; the lines are the consulted lanes'
        /// and the caller still filters them by document.
        pub fn resume(
            &self,
            after: ServiceSeq,
            documents: Option<BTreeSet<String>>,
        ) -> Result<Resumed, AdmissionRefusal> {
            let (response, received) = crossbeam_channel::bounded(1);
            self.sender
                .try_send(OwnerMessage::Resume {
                    after,
                    documents,
                    response,
                })
                .map_err(|_| refusal("owner_unavailable", "runtime owner stopped"))?;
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
        fn subscription(
            &self,
            (initial, cursor, receiver, lag, id): SubscribeParts,
        ) -> Subscription {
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
        pub fn snapshot(&self) -> Result<ServiceSnapshot, DispatchFailure> {
            let (response, received) = crossbeam_channel::bounded(1);
            self.sender
                .send(OwnerMessage::Snapshot { response })
                .map_err(|_| dispatch_failure("owner_unavailable", "runtime owner stopped"))?;
            received
                .recv()
                .map_err(|_| dispatch_failure("owner_unavailable", "runtime owner stopped"))?
        }
    }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub enum ShutdownPolicy {
        RequireClean,
        SaveTo(String),
        Discard,
    }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct ShutdownRequest {
        pub policy: ShutdownPolicy,
    }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct ShutdownReport {
        pub settled: Vec<CommandId>,
        pub cancelled: Vec<CommandId>,
        pub uncertain: Vec<CommandId>,
        pub saved: bool,
        pub resident_stopped: bool,
        pub adapter_stopped: bool,
    }
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct OwnerFailure {
        pub message: String,
    }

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
            mut adapter: A,
            executor: Arc<dyn WorkExecutor>,
            lifecycle: Box<dyn LifecycleParticipant>,
            config: RuntimeConfig,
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
                        OwnerLoop::new(
                            adapter,
                            executor,
                            lifecycle,
                            config,
                            receiver,
                            active_clients,
                            incarnation,
                        )
                        .run()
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
        /// The ids of the ring's document lanes, sorted (wire v2 §3.6).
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
                                Ok(Err(_))
                                | Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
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
            let mut current = self.used.load(std::sync::atomic::Ordering::Acquire);
            loop {
                if current >= self.limit {
                    return None;
                }
                match self.used.compare_exchange_weak(
                    current,
                    current + 1,
                    std::sync::atomic::Ordering::AcqRel,
                    std::sync::atomic::Ordering::Acquire,
                ) {
                    Ok(_) => return Some(Permit(self.clone())),
                    Err(next) => current = next,
                }
            }
        }
    }
    struct Permit(Arc<Capacity>);
    impl Drop for Permit {
        fn drop(&mut self) {
            self.0
                .used
                .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        }
    }
    /// A new subscription as the owner hands it to its client.
    type SubscribeParts = (
        ServiceSnapshot,
        ServiceSeq,
        Receiver<Observation>,
        LagSlot,
        Uuid,
    );
    /// The replayed lines and subscription, or the ring's `(oldest, newest)`.
    type ResumeParts = Result<(Vec<RingLine>, SubscribeParts), (ServiceSeq, ServiceSeq)>;
    enum OwnerMessage {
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
            documents: Option<BTreeSet<String>>,
            response: Sender<Result<ResumeParts, AdmissionRefusal>>,
        },
        Snapshot {
            response: Sender<Result<ServiceSnapshot, DispatchFailure>>,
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
        client: ClientId,
        admitted: ServiceSeq,
        reply: Sender<CorrelatedReply>,
        // Keeping this value in the live record makes admission command-owned:
        // waiter disconnect never returns capacity before terminalization.
        _permit: Permit,
        pending: Option<WorkId>,
        kind: LiveKind,
        /// The document the command addressed, which its settlement carries
        /// (wire v2 §3.6 L1).
        document: Option<String>,
        /// The idempotency key the command holds (wire v2 §10).
        key: Option<IdempotencyKey>,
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
        sender: Sender<Observation>,
        lag: LagSlot,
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
        live: HashMap<CommandId, LiveCommand>,
        active_clients: Arc<Mutex<HashMap<CommandId, ClientId>>>,
        tombstones: VecDeque<Tombstone>,
        subscribers: HashMap<Uuid, Subscriber>,
        seq: ServiceSeq,
        /// The ring (wire v2 §3.6): lines with no open document's lane.
        kernel_lane: Lane,
        /// One lane per open document, from its `document.opened` line to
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
    }
    impl<A: DispatchAdapter> OwnerLoop<A> {
        fn new(
            adapter: A,
            executor: Arc<dyn WorkExecutor>,
            lifecycle: Box<dyn LifecycleParticipant>,
            config: RuntimeConfig,
            input: Receiver<OwnerMessage>,
            active_clients: Arc<Mutex<HashMap<CommandId, ClientId>>>,
            incarnation: u64,
        ) -> Self {
            let (work_tx, work_rx) = crossbeam_channel::unbounded();
            let (lifecycle_tx, lifecycle_rx) = crossbeam_channel::unbounded();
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
                    OwnerMessage::Request { response, .. } => {
                        let _ = response
                            .send(Err(refusal("owner_unavailable", "runtime owner stopped")));
                    }
                    OwnerMessage::Subscribe { response } => {
                        let _ = response
                            .send(Err(refusal("owner_unavailable", "runtime owner stopped")));
                    }
                    OwnerMessage::Resume { response, .. } => {
                        let _ = response
                            .send(Err(refusal("owner_unavailable", "runtime owner stopped")));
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
            let mut polled = std::time::Instant::now();
            loop {
                self.drain_work();
                self.drain_lifecycle()?;
                if self.shutdown.is_some() {
                    return Ok(self.shutdown.take().expect("shutdown report"));
                }
                match self.input.recv_timeout(interval) {
                    // Continuous traffic still polls the adapter once per
                    // interval, so adapter-driven work (ingest runs) cannot
                    // starve behind requests.
                    Ok(message) => {
                        self.handle(message);
                        if polled.elapsed() >= interval {
                            polled = std::time::Instant::now();
                            self.poll();
                        }
                    }
                    Err(crossbeam_channel::RecvTimeoutError::Timeout) => {
                        polled = std::time::Instant::now();
                        self.poll();
                    }
                    Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
                        self.force_owner_loss()?
                    }
                }
            }
        }
        fn handle(&mut self, message: OwnerMessage) {
            match message {
                OwnerMessage::Request {
                    client,
                    role,
                    request,
                    permit,
                    response,
                } => {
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
                    documents,
                    response,
                } => {
                    let _ = response.send(self.resume(after, documents.as_ref()));
                }
                OwnerMessage::Snapshot { response } => {
                    let _ = response.send(self.snapshot());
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
            let document = match request {
                Request::Command(CommandRequest::Guarded { fence, command }) => fence
                    .document_id
                    .clone()
                    .or_else(|| addressed_document(command)),
                Request::Command(CommandRequest::Unguarded(command)) => addressed_document(command),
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
                    client,
                    admitted,
                    reply: reply_tx,
                    _permit: permit,
                    pending: None,
                    kind,
                    document,
                    key: None,
                },
            );
            self.active_clients
                .lock()
                .expect("active clients lock")
                .insert(command_id, client);
            let receipt = SubmissionReceipt {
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
                                failure: dispatch_failure(
                                    "unauthorized",
                                    "only owner may shutdown",
                                ),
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
                Err(failure) => self.terminalize(
                    id,
                    RequestOutcome::Command(CommandOutcome::Refused { failure }),
                ),
            }
        }
        /// Claims the command's idempotency key ahead of every other check
        /// (wire v2 §10, I3). False when the claim answered the command.
        fn claim(&mut self, id: CommandId, request: &CommandRequest) -> bool {
            let command = match request {
                CommandRequest::Unguarded(command) | CommandRequest::Guarded { command, .. } => {
                    command
                }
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
                                let execution =
                                    self.executor.cancel(work_id).unwrap_or_else(|error| {
                                        ExecutionCancel::Failed { failure: error }
                                    });
                                self.terminalize(
                                    target,
                                    RequestOutcome::Command(
                                        self.adapter.cancelled_command_outcome(),
                                    ),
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
                CommandOutcome::Succeeded { .. } => match attestation {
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
                    document: None,
                    detail: None,
                    document_id: None,
                    persistence: None,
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
                let command_id = completion.command_id;
                if !self.live.contains_key(&command_id) {
                    continue;
                }
                match self.adapter.complete_work(completion) {
                    Ok(report) => {
                        self.capture_all(report.changes, Some(command_id));
                        if self
                            .pending_shutdown_policy
                            .as_ref()
                            .is_some_and(|policy| policy.command_id == command_id)
                        {
                            self.pending_shutdown_policy = None;
                            match report.disposition {
                                AdapterDisposition::Complete(outcome) => self
                                    .finish_shutdown_policy(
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
                            continue;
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
        }
        fn drain_lifecycle(&mut self) -> Result<(), OwnerFailure> {
            while let Ok(result) = self.lifecycle_rx.try_recv() {
                let Some(pending) = self.pending_lifecycle.take() else {
                    continue;
                };
                match (pending.request, result) {
                    (LifecycleRequest::ResetActor, Ok(LifecycleCompletion::Reset(report))) => {
                        self.capture(
                            AdapterChange {
                                kind: ChangeKind::ActorReset,
                                document: None,
                                detail: None,
                                document_id: None,
                                persistence: None,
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
            }
            Ok(())
        }
        fn poll(&mut self) {
            if let Ok(report) = self.adapter.poll_changes() {
                self.capture_all(report.changes, None);
            }
        }
        fn subscribe(&mut self) -> Result<SubscribeParts, AdmissionRefusal> {
            if self.availability == Availability::Unavailable {
                return Err(refusal("unavailable", "runtime owner unavailable"));
            }
            let snapshot = self
                .snapshot()
                .map_err(|error| refusal(&error.code, &error.message))?;
            let (sender, receiver) =
                crossbeam_channel::bounded(self.config.subscription_capacity.max(1));
            let id = Uuid::new_v4();
            let lag = LagSlot::default();
            self.subscribers.insert(
                id,
                Subscriber {
                    sender,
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
            documents: Option<&BTreeSet<String>>,
        ) -> Result<ResumeParts, AdmissionRefusal> {
            let newest = self.seq;
            let mut lanes = vec![&self.kernel_lane];
            let mut floor = 0;
            match documents {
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
            Ok(Ok((lines, self.subscribe()?)))
        }
        /// Files the change's line in its document's lane, or the kernel
        /// lane when that document has none (wire v2 §3.6 L1, L2).
        fn retain(&mut self, change: &ServiceChange) {
            let Some(body) = event_body(change) else {
                return;
            };
            let document = body
                .get("document_id")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let line = RingLine {
                cursor: change.seq,
                line: json!({ "event": body }).to_string().into(),
            };
            let Some(id) = document else {
                self.kernel_lane.push(line, &self.config);
                return;
            };
            if change.change.kind == ChangeKind::DocumentOpened {
                let floor = self.retired_through;
                self.lanes.entry(id.clone()).or_insert_with(|| Lane {
                    floor,
                    ..Lane::default()
                });
            }
            let Some(lane) = self.lanes.get_mut(&id) else {
                self.kernel_lane.push(line, &self.config);
                return;
            };
            lane.push(line, &self.config);
            if change.change.kind == ChangeKind::DocumentClosed {
                self.lanes.remove(&id);
                self.retired_through = change.seq;
            }
        }
        fn snapshot(&mut self) -> Result<ServiceSnapshot, DispatchFailure> {
            let snapshot = self.adapter.snapshot()?;
            Ok(ServiceSnapshot {
                cursor: self.seq,
                host_incarnation: self.incarnation,
                availability: self.availability,
                documents: snapshot.documents,
                persistence: snapshot.persistence,
                registry_generation: snapshot.registry_generation,
                jobs: snapshot.jobs,
            })
        }
        fn capture_all(&mut self, changes: Vec<AdapterChange>, cause: Option<CommandId>) {
            for change in changes {
                self.capture(change, cause);
            }
        }
        fn capture(&mut self, change: AdapterChange, cause: Option<CommandId>) {
            let captured = ServiceChange {
                seq: self.next_seq(),
                cause,
                host_incarnation: self.incarnation,
                change,
            };
            self.retain(&captured);
            // An overflowed subscriber is dropped at once: its receiver
            // drains what was queued, then reports one Lagged and ends.
            let subscribers = self.subscribers.len();
            self.subscribers.retain(|_, subscriber| {
                match subscriber
                    .sender
                    .try_send(Observation::Change(captured.clone()))
                {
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
        }
        fn subscribers_changed(&mut self) {
            self.adapter.live_subscribers(self.subscribers.len());
        }
        fn terminalize(&mut self, id: CommandId, outcome: RequestOutcome) {
            if let Some(live) = self.live.remove(&id) {
                if let (Some(key), RequestOutcome::Command(command)) = (&live.key, &outcome) {
                    self.keys.settle(key, id, command, Instant::now());
                }
                self.active_clients
                    .lock()
                    .expect("active clients lock")
                    .remove(&id);
                if let Ok(detail) = serde_json::to_value(&outcome) {
                    self.capture(
                        AdapterChange {
                            kind: ChangeKind::ResultSettled,
                            document: None,
                            persistence: None,
                            registry_generation: None,
                            job: None,
                            detail: Some(detail),
                            document_id: live.document.clone(),
                        },
                        Some(id),
                    );
                }
                let terminal = self.next_seq();
                let is_command = matches!(outcome, RequestOutcome::Command(_));
                let _ = live.reply.send(CorrelatedReply {
                    client_id: live.client,
                    command_id: id,
                    admitted_seq: live.admitted,
                    terminal_seq: terminal,
                    outcome,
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
                let _ = sub.sender.try_send(Observation::Closed { reason });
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
                let failure =
                    dispatch_failure("owner_lost", "runtime owner input was disconnected");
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
    mod tests {
        use super::*;
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Default)]
        struct Adapter {
            changes: Vec<AdapterChange>,
        }
        impl DispatchAdapter for Adapter {
            fn apply_shutdown_policy(
                &mut self,
                _: CommandId,
                _: ShutdownPolicy,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: json!(null),
                    }),
                    changes: vec![],
                    shutdown_persistence: Some(ShutdownPersistence::NotSaved),
                })
            }
            fn dispatch(
                &mut self,
                _: CommandId,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: command.arguments,
                    }),
                    changes: std::mem::take(&mut self.changes),
                    shutdown_persistence: None,
                })
            }
            fn dispatch_guarded(
                &mut self,
                id: CommandId,
                _: TargetFence,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                self.dispatch(id, command)
            }
            fn complete_work(
                &mut self,
                completion: WorkCompletion,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(match completion.result {
                        Ok(value) => CommandOutcome::Succeeded { value },
                        Err(failure) => CommandOutcome::Unavailable { failure },
                    }),
                    changes: vec![],
                    shutdown_persistence: None,
                })
            }
            fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
                Ok(AdapterCancelReport {
                    disposition: AdapterCancelDisposition::Suppressed,
                    changes: vec![],
                })
            }
            fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
                Ok(AdapterPollReport { changes: vec![] })
            }
            fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
                Ok(AdapterSnapshot {
                    documents: BTreeMap::new(),
                    persistence: None,
                    registry_generation: 0,
                    jobs: vec![],
                })
            }
            fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
                Ok(vec![])
            }
        }
        struct Executor;
        impl WorkExecutor for Executor {
            fn start(
                &self,
                work: WorkRequest,
                sender: Sender<WorkCompletion>,
            ) -> Result<(), ExecutorFailure> {
                sender
                    .send(WorkCompletion {
                        work_id: work.work_id,
                        command_id: work.command_id,
                        result: Ok(json!("done")),
                    })
                    .unwrap();
                Ok(())
            }
            fn cancel(&self, _: WorkId) -> Result<ExecutionCancel, ExecutorFailure> {
                Ok(ExecutionCancel::Requested)
            }
        }
        struct Lifecycle(Arc<AtomicUsize>);
        impl LifecycleParticipant for Lifecycle {
            fn request(
                &mut self,
                request: LifecycleRequest,
                sender: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
            ) -> Result<(), LifecycleFailure> {
                let n = self.0.fetch_add(1, Ordering::SeqCst);
                let completion = match request {
                    LifecycleRequest::ResetActor => LifecycleCompletion::Reset(ActorResetReport {
                        retired_generation: n as u64,
                        active_generation: n as u64 + 1,
                        settled: vec![],
                        cancelled: vec![],
                        uncertain: vec![],
                    }),
                    LifecycleRequest::Stop { .. } => {
                        LifecycleCompletion::Stopped(ParticipantStopped {
                            retired_generation: n as u64,
                            settled: vec![],
                            cancelled: vec![],
                            uncertain: vec![],
                        })
                    }
                };
                sender.send(Ok(completion)).unwrap();
                Ok(())
            }
            fn join(self: Box<Self>) -> Result<(), LifecycleFailure> {
                Ok(())
            }
        }
        fn runtime(capacity: usize) -> RuntimeOwner {
            RuntimeOwner::start(
                Adapter::default(),
                Arc::new(Executor),
                Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
                RuntimeConfig {
                    command_capacity: capacity,
                    subscription_capacity: 1,
                    terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
                    control_poll_millis: 1,
                    ring_events: DEFAULT_RING_EVENTS,
                    ring_bytes: DEFAULT_RING_BYTES,
                },
            )
        }
        fn command() -> Request {
            Request::Command(CommandRequest::Unguarded(KernelCommand {
                operation: "test".into(),
                arguments: json!({"ok":true}),
                persistence: None,
                cause: None,
            }))
        }
        fn operation(name: &str) -> Request {
            Request::Command(CommandRequest::Unguarded(KernelCommand {
                operation: name.into(),
                arguments: json!({"operation":name}),
                persistence: None,
                cause: None,
            }))
        }
        fn change() -> AdapterChange {
            AdapterChange {
                kind: ChangeKind::AuthoredCommitted,
                document: None,
                detail: None,
                document_id: None,
                persistence: None,
                registry_generation: None,
                job: None,
            }
        }
        #[derive(Default)]
        struct ScriptAdapter;
        impl DispatchAdapter for ScriptAdapter {
            fn apply_shutdown_policy(
                &mut self,
                _: CommandId,
                _: ShutdownPolicy,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: json!(null),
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
                let document = command
                    .arguments
                    .get("document_id")
                    .map(|id| json!({ "document_id": id }));
                let disposition = if command.operation == "pending" {
                    AdapterDisposition::Pending(WorkRequest {
                        work_id: Uuid::new_v4(),
                        command_id: id,
                        kind: "held".into(),
                        input: command.arguments,
                        fence: None,
                    })
                } else {
                    AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: command.arguments,
                    })
                };
                Ok(AdapterDispatchReport {
                    disposition,
                    changes: match command.operation.as_str() {
                        "change" | "open" | "close" => {
                            let kind = match command.operation.as_str() {
                                "open" => ChangeKind::DocumentOpened,
                                "close" => ChangeKind::DocumentClosed,
                                _ => ChangeKind::AuthoredCommitted,
                            };
                            vec![AdapterChange {
                                kind,
                                detail: document,
                                ..change()
                            }]
                        }
                        _ => vec![],
                    },
                    shutdown_persistence: None,
                })
            }
            fn dispatch_guarded(
                &mut self,
                id: CommandId,
                _: TargetFence,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                self.dispatch(id, command)
            }
            fn complete_work(
                &mut self,
                completion: WorkCompletion,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: completion.result.unwrap_or(json!(null)),
                    }),
                    changes: vec![],
                    shutdown_persistence: None,
                })
            }
            fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
                Ok(AdapterCancelReport {
                    disposition: AdapterCancelDisposition::Suppressed,
                    changes: vec![],
                })
            }
            fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
                Ok(AdapterPollReport { changes: vec![] })
            }
            fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
                Ok(AdapterSnapshot {
                    documents: BTreeMap::new(),
                    persistence: None,
                    registry_generation: 0,
                    jobs: vec![],
                })
            }
            fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
                Ok(vec![])
            }
        }
        struct HoldExecutor;
        impl WorkExecutor for HoldExecutor {
            fn start(
                &self,
                _: WorkRequest,
                _: Sender<WorkCompletion>,
            ) -> Result<(), ExecutorFailure> {
                Ok(())
            }
            fn cancel(&self, _: WorkId) -> Result<ExecutionCancel, ExecutorFailure> {
                Ok(ExecutionCancel::Requested)
            }
        }
        struct QuietLifecycle;
        impl LifecycleParticipant for QuietLifecycle {
            fn request(
                &mut self,
                _: LifecycleRequest,
                _: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
            ) -> Result<(), LifecycleFailure> {
                Ok(())
            }
            fn join(self: Box<Self>) -> Result<(), LifecycleFailure> {
                Ok(())
            }
        }
        fn scripted(capacity: usize, subscription_capacity: usize) -> RuntimeOwner {
            RuntimeOwner::start(
                ScriptAdapter,
                Arc::new(HoldExecutor),
                Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
                RuntimeConfig {
                    command_capacity: capacity,
                    subscription_capacity,
                    terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
                    control_poll_millis: 1,
                    ring_events: DEFAULT_RING_EVENTS,
                    ring_bytes: DEFAULT_RING_BYTES,
                },
            )
        }
        #[test]
        fn correlated_reply_follows_admission() {
            let owner = runtime(2);
            let receipt = owner
                .client(ClientRole::External)
                .request(command())
                .unwrap();
            let reply = receipt.reply.recv().unwrap();
            assert!(matches!(
                reply.outcome,
                RequestOutcome::Command(CommandOutcome::Succeeded { .. })
            ));
            assert!(reply.admitted_seq < reply.terminal_seq);
        }
        #[test]
        fn capacity_permit_releases_only_at_terminal_record_drop() {
            let capacity = Arc::new(Capacity::new(1));
            let permit = capacity.acquire().expect("first command admitted");
            assert!(capacity.acquire().is_none(), "second command is refused");
            drop(permit);
            assert!(
                capacity.acquire().is_some(),
                "terminal disposal frees capacity"
            );
        }
        #[test]
        fn subscription_has_snapshot_and_resync() {
            let owner = runtime(2);
            let mut sub = owner.client(ClientRole::Tui).subscribe().unwrap();
            assert_eq!(sub.cursor(), sub.initial().cursor);
            assert_eq!(sub.resync().unwrap().cursor, sub.cursor());
            let shutdown = owner
                .request_shutdown(ShutdownRequest {
                    policy: ShutdownPolicy::Discard,
                })
                .unwrap();
            assert!(matches!(
                shutdown.reply.recv().unwrap().outcome,
                RequestOutcome::Lifecycle(LifecycleOutcome::Shutdown(_))
            ));
        }
        #[test]
        fn shutdown_terminalizes_each_accepted_pending_command() {
            let owner = scripted(3, 1);
            let client = owner.client(ClientRole::External);
            let first = client.request(operation("pending")).unwrap();
            let second = client.request(operation("pending")).unwrap();
            let shutdown = owner
                .request_shutdown(ShutdownRequest {
                    policy: ShutdownPolicy::Discard,
                })
                .unwrap();
            for receipt in [first, second] {
                assert!(matches!(
                    receipt.reply.recv().unwrap().outcome,
                    RequestOutcome::Command(CommandOutcome::Unavailable { .. })
                ));
            }
            let reply = shutdown.reply.recv().unwrap();
            assert!(
                matches!(reply.outcome, RequestOutcome::Lifecycle(LifecycleOutcome::Shutdown(ShutdownReport { cancelled, .. })) if cancelled.len() == 2)
            );
        }
        #[test]
        fn an_overflowed_subscription_ends_with_one_lag_and_resubscribes() {
            let owner = scripted(8, 1);
            let client = owner.client(ClientRole::External);
            let mut sub = client.subscribe().unwrap();
            for _ in 0..3 {
                let receipt = client.request(operation("change")).unwrap();
                let _ = receipt.reply.recv().unwrap();
            }
            // The owner dropped the overflowed subscriber at once: nothing
            // lingers, and no later change is needed to deliver the lag.
            assert_eq!(owner.test_subscriber_count(), 0);
            assert!(matches!(sub.recv(), Some(Observation::Change(_))));
            assert!(matches!(sub.recv(), Some(Observation::Lagged { .. })));
            assert!(sub.recv().is_none());
            // resync is a plain snapshot; it does not re-arm the subscription.
            assert_eq!(sub.resync().unwrap().availability, Availability::Running);
            let receipt = client.request(operation("change")).unwrap();
            let _ = receipt.reply.recv().unwrap();
            assert!(sub.recv().is_none());
            // Recovery is a new subscription: snapshot and cursor together.
            let mut again = client.subscribe().unwrap();
            assert_eq!(again.cursor(), again.initial().cursor);
            let receipt = client.request(operation("change")).unwrap();
            let _ = receipt.reply.recv().unwrap();
            assert!(
                matches!(again.recv(), Some(Observation::Change(change)) if change.seq > again.initial().cursor)
            );
        }
        fn ringed(ring_events: usize, ring_bytes: usize) -> RuntimeOwner {
            RuntimeOwner::start(
                ScriptAdapter,
                Arc::new(HoldExecutor),
                Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
                RuntimeConfig {
                    command_capacity: 4,
                    subscription_capacity: 64,
                    terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
                    control_poll_millis: 1,
                    ring_events,
                    ring_bytes,
                },
            )
        }
        /// One request of a plain operation captures exactly one change, its
        /// ResultSettled, and consumes one more seq for the terminal reply.
        fn settle(client: &KernelClient) -> CorrelatedReply {
            client
                .request(operation("test"))
                .unwrap()
                .reply
                .recv()
                .unwrap()
        }
        fn replayed(resumed: Resumed) -> (Vec<RingLine>, Subscription) {
            match resumed {
                Resumed::Replay {
                    lines,
                    subscription,
                } => (lines, subscription),
                Resumed::Lagged { oldest, newest, .. } => {
                    panic!("expected a replay, got lag ({oldest}..={newest})")
                }
            }
        }
        #[test]
        fn the_ring_evicts_by_count_and_an_evicted_cursor_lags() {
            let owner = ringed(8, usize::MAX);
            let client = owner.client(ClientRole::External);
            let replies: Vec<_> = (0..8).map(|_| settle(&client)).collect();
            let (lines, _) = replayed(client.resume(0, None).unwrap());
            assert_eq!(lines.len(), 8, "eight captures fit an eight-line ring");
            // Each settled line precedes its terminal seq; cursors are not dense.
            for (line, reply) in lines.iter().zip(&replies) {
                assert!(reply.admitted_seq < line.cursor && line.cursor < reply.terminal_seq);
            }
            settle(&client);
            match client.resume(0, None).unwrap() {
                Resumed::Lagged {
                    after,
                    oldest,
                    newest,
                } => {
                    assert_eq!(after, 0);
                    assert_eq!(oldest, lines[1].cursor, "the first line was evicted");
                    assert_eq!(newest, client.snapshot().unwrap().cursor);
                }
                Resumed::Replay { .. } => panic!("the ninth capture evicts the first line"),
            }
            // The evicted line's own cursor is still a valid resume point.
            let (kept, _) = replayed(client.resume(lines[0].cursor, None).unwrap());
            assert_eq!(kept.len(), 8);
            assert_eq!(kept[..7], lines[1..]);
        }
        #[test]
        fn the_ring_evicts_by_bytes() {
            let probe = ringed(8, usize::MAX);
            let client = probe.client(ClientRole::External);
            settle(&client);
            let (lines, _) = replayed(client.resume(0, None).unwrap());
            let budget = lines[0].line.len();
            let owner = ringed(8, budget);
            let client = owner.client(ClientRole::External);
            settle(&client);
            let (first, _) = replayed(client.resume(0, None).unwrap());
            assert_eq!(first.len(), 1, "one line fits a one-line budget");
            settle(&client);
            assert!(matches!(
                client.resume(0, None).unwrap(),
                Resumed::Lagged { .. }
            ));
            let (second, _) = replayed(client.resume(first[0].cursor, None).unwrap());
            assert_eq!(second.len(), 1);
            assert!(second[0].cursor > first[0].cursor);
        }
        /// A command addressed to `document`: `open`, `close` and `change`
        /// capture a line for it, any other operation only its settlement.
        fn addressed(client: &KernelClient, operation: &str, document: &str) -> CorrelatedReply {
            client
                .request(Request::Command(CommandRequest::Unguarded(KernelCommand {
                    operation: operation.into(),
                    arguments: json!({ "document_id": document }),
                    persistence: None,
                    cause: None,
                })))
                .unwrap()
                .reply
                .recv()
                .unwrap()
        }
        fn only(ids: &[&str]) -> Option<BTreeSet<String>> {
            Some(ids.iter().map(|id| id.to_string()).collect())
        }
        fn described(lines: &[RingLine]) -> Vec<(String, String)> {
            lines
                .iter()
                .map(|line| {
                    let body: Value = serde_json::from_str(&line.line).unwrap();
                    let event = &body["event"];
                    (
                        event["document_id"].as_str().unwrap_or("").to_string(),
                        event["kind"].as_str().unwrap().to_string(),
                    )
                })
                .collect()
        }
        #[test]
        fn a_chatty_document_cannot_push_another_documents_cursor_off_the_ring() {
            let owner = ringed(4, usize::MAX);
            let client = owner.client(ClientRole::External);
            addressed(&client, "open", "A");
            addressed(&client, "open", "B");
            addressed(&client, "change", "A");
            let c = client.snapshot().unwrap().cursor;
            // Each command to B captures a line and a settlement, ten times
            // B's bound of four.
            for _ in 0..20 {
                addressed(&client, "change", "B");
            }
            addressed(&client, "change", "A");
            let (lines, _) = replayed(client.resume(c, only(&["A"])).unwrap());
            assert_eq!(
                described(&lines),
                [("A", "authored.committed"), ("A", "result.settled")]
                    .map(|(id, kind)| (id.to_string(), kind.to_string())),
                "A's lines after c, nothing of B, no gap"
            );
            // B's settlements are B's: B's own lane passed c.
            assert!(matches!(
                client.resume(c, only(&["B"])).unwrap(),
                Resumed::Lagged { .. }
            ));
            // A subscriber with no filter asked for B too.
            assert!(matches!(
                client.resume(c, None).unwrap(),
                Resumed::Lagged { .. }
            ));
        }
        #[test]
        fn only_an_open_creates_a_lane_and_a_close_retires_it() {
            let owner = ringed(4, usize::MAX);
            let client = owner.client(ClientRole::External);
            addressed(&client, "open", "A");
            addressed(&client, "open", "B");
            addressed(&client, "change", "A");
            // Commands addressed to ids that were never opened create no lane;
            // their settlements carry the id and fall in the kernel lane.
            let before = client.snapshot().unwrap().cursor;
            for index in 0..20 {
                addressed(&client, "change", &format!("never-{index}"));
            }
            assert_eq!(owner.test_lanes(), ["A", "B"]);
            // Each command consumes four seqs: admitted, line, settlement, terminal.
            let last = client.snapshot().unwrap().cursor - 4;
            let (kernel, _) = replayed(client.resume(last, only(&[])).unwrap());
            assert_eq!(
                described(&kernel),
                [
                    ("never-19", "authored.committed"),
                    ("never-19", "result.settled")
                ]
                .map(|(id, kind)| (id.to_string(), kind.to_string()))
            );
            assert!(
                matches!(
                    client.resume(before, only(&["A"])).unwrap(),
                    Resumed::Lagged { .. }
                ),
                "the kernel lane every resume consults passed `before`"
            );
            let c = client.snapshot().unwrap().cursor;
            // B closes: its lane goes, the close's settlement is the kernel
            // lane's, and A still resumes.
            addressed(&client, "close", "B");
            assert_eq!(owner.test_lanes(), ["A"]);
            addressed(&client, "change", "A");
            // The owner hands back the consulted lanes' lines; the wire's
            // filter then drops B's settlement from the kernel lane.
            let (lines, _) = replayed(client.resume(c, only(&["A"])).unwrap());
            assert_eq!(
                described(&lines),
                [
                    ("B", "result.settled"),
                    ("A", "authored.committed"),
                    ("A", "result.settled"),
                ]
                .map(|(id, kind)| (id.to_string(), kind.to_string()))
            );
            // A cursor before the close lags when it names B or no document.
            for documents in [only(&["B"]), None] {
                assert!(matches!(
                    client.resume(c, documents).unwrap(),
                    Resumed::Lagged { .. }
                ));
            }
            // B reopens past its bound: A is untouched.
            addressed(&client, "open", "B");
            for _ in 0..10 {
                addressed(&client, "change", "B");
            }
            assert_eq!(owner.test_lanes(), ["A", "B"]);
            assert_eq!(replayed(client.resume(c, only(&["A"])).unwrap()).0.len(), 3);
        }
        #[test]
        fn a_resume_replays_then_goes_live_with_no_gap() {
            let owner = ringed(64, usize::MAX);
            let client = owner.client(ClientRole::External);
            let start = client.snapshot().unwrap().cursor;
            for _ in 0..3 {
                settle(&client);
            }
            let (lines, mut live) = replayed(client.resume(start, None).unwrap());
            assert_eq!(lines.len(), 3);
            assert!(lines.windows(2).all(|pair| pair[0].cursor < pair[1].cursor));
            let newest = live.cursor();
            assert!(lines[2].cursor <= newest);
            // A replayed line is the live line: same serialisation.
            let body: Value = serde_json::from_str(&lines[0].line).unwrap();
            assert_eq!(body["event"]["kind"], "result.settled");
            assert_eq!(body["event"]["cursor"], lines[0].cursor);
            settle(&client);
            let Some(Observation::Change(change)) = live.recv() else {
                panic!("the next change arrives live");
            };
            assert!(change.seq > newest);
            assert_eq!(
                json!({ "event": event_body(&change).unwrap() }).to_string(),
                client.resume(change.seq - 1, None).map(replayed).unwrap().0[0]
                    .line
                    .as_ref()
            );
            // after == newest replays nothing; after > newest lags.
            let newest = client.snapshot().unwrap().cursor;
            assert!(replayed(client.resume(newest, None).unwrap()).0.is_empty());
            assert!(matches!(
                client.resume(newest + 1, None).unwrap(),
                Resumed::Lagged { .. }
            ));
        }
        #[test]
        fn tombstones_are_origin_scoped_and_guarded_fences_refuse() {
            let owner = runtime(5);
            let origin = owner.client(ClientRole::External);
            let foreign = owner.client(ClientRole::External);
            let receipt = origin.request(command()).unwrap();
            let id = receipt.command_id;
            let _ = receipt.reply.recv().unwrap();
            let foreign_cancel = foreign.cancel(id).unwrap().reply.recv().unwrap();
            assert!(matches!(
                foreign_cancel.outcome,
                RequestOutcome::Cancel(CancelOutcome::UnknownOrExpired { .. })
            ));
            let origin_cancel = origin.cancel(id).unwrap().reply.recv().unwrap();
            assert!(matches!(
                origin_cancel.outcome,
                RequestOutcome::Cancel(CancelOutcome::AlreadyTerminal { .. })
            ));
            let stale = origin
                .request(Request::Command(CommandRequest::Guarded {
                    fence: TargetFence {
                        document_id: None,
                        session_token: None,
                        expected_revision: None,
                        host_incarnation: 2,
                        reads: None,
                    },
                    command: KernelCommand {
                        operation: "test".into(),
                        arguments: json!({}),
                        persistence: None,
                        cause: None,
                    },
                }))
                .unwrap()
                .reply
                .recv()
                .unwrap();
            assert!(
                matches!(stale.outcome, RequestOutcome::Command(CommandOutcome::Refused { failure }) if failure.code == "host_incarnation_conflict")
            );
        }
        #[test]
        fn owner_loss_keeps_control_and_command_reply_algebra() {
            let (command, reset) = {
                let owner = RuntimeOwner::start(
                    ScriptAdapter,
                    Arc::new(HoldExecutor),
                    Box::new(QuietLifecycle),
                    RuntimeConfig {
                        command_capacity: 3,
                        subscription_capacity: 1,
                        terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
                        control_poll_millis: 1,
                        ring_events: DEFAULT_RING_EVENTS,
                        ring_bytes: DEFAULT_RING_BYTES,
                    },
                );
                let command = owner
                    .client(ClientRole::External)
                    .request(operation("pending"))
                    .unwrap();
                let reset = owner.request_actor_reset().unwrap();
                (command, reset)
            };
            assert!(
                matches!(command.reply.recv().unwrap().outcome, RequestOutcome::Command(CommandOutcome::Uncertain { failure }) if failure.code == "owner_lost")
            );
            assert!(
                matches!(reset.reply.recv().unwrap().outcome, RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain { failure }) if failure.code == "owner_lost")
            );
        }
        #[test]
        fn public_capacity_cancel_and_reset_paths_remain_live() {
            let owner = scripted(2, 1);
            let client = owner.client(ClientRole::External);
            let pending = client.request(operation("pending")).unwrap();
            let cancelled = client.cancel(pending.command_id).unwrap();
            assert!(matches!(
                pending.reply.recv().unwrap().outcome,
                RequestOutcome::Command(CommandOutcome::Unavailable { .. })
            ));
            assert!(matches!(
                cancelled.reply.recv().unwrap().outcome,
                RequestOutcome::Cancel(CancelOutcome::Suppressed { .. })
            ));
            let owner = runtime(3);
            assert!(matches!(
                owner
                    .request_actor_reset()
                    .unwrap()
                    .reply
                    .recv()
                    .unwrap()
                    .outcome,
                RequestOutcome::Lifecycle(LifecycleOutcome::Reset(_))
            ));
            assert!(matches!(
                owner
                    .client(ClientRole::External)
                    .request(command())
                    .unwrap()
                    .reply
                    .recv()
                    .unwrap()
                    .outcome,
                RequestOutcome::Command(CommandOutcome::Succeeded { .. })
            ));
        }
        #[test]
        fn terminal_tombstone_window_evicts_oldest_and_dropped_subscriber_never_blocks() {
            let owner = runtime(6);
            let client = owner.client(ClientRole::External);
            let first = client.request(command()).unwrap();
            let first_id = first.command_id;
            let _ = first.reply.recv().unwrap();
            let second = client.request(command()).unwrap();
            let _ = second.reply.recv().unwrap();
            let third = client.request(command()).unwrap();
            let third_id = third.command_id;
            let _ = third.reply.recv().unwrap();
            assert!(matches!(
                client
                    .cancel(first_id)
                    .unwrap()
                    .reply
                    .recv()
                    .unwrap()
                    .outcome,
                RequestOutcome::Cancel(CancelOutcome::UnknownOrExpired { .. })
            ));
            assert!(matches!(
                client
                    .cancel(third_id)
                    .unwrap()
                    .reply
                    .recv()
                    .unwrap()
                    .outcome,
                RequestOutcome::Cancel(CancelOutcome::AlreadyTerminal { .. })
            ));
            let dropped = client.subscribe().unwrap();
            drop(dropped);
            assert!(matches!(
                client
                    .request(command())
                    .unwrap()
                    .reply
                    .recv()
                    .unwrap()
                    .outcome,
                RequestOutcome::Command(CommandOutcome::Succeeded { .. })
            ));
        }
        struct PollingAdapter(bool);
        impl DispatchAdapter for PollingAdapter {
            fn apply_shutdown_policy(
                &mut self,
                _: CommandId,
                _: ShutdownPolicy,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: json!(null),
                    }),
                    changes: vec![],
                    shutdown_persistence: None,
                })
            }
            fn dispatch(
                &mut self,
                _: CommandId,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: command.arguments,
                    }),
                    changes: vec![],
                    shutdown_persistence: None,
                })
            }
            fn dispatch_guarded(
                &mut self,
                id: CommandId,
                _: TargetFence,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                self.dispatch(id, command)
            }
            fn complete_work(
                &mut self,
                completion: WorkCompletion,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: completion.result.unwrap_or(json!(null)),
                    }),
                    changes: vec![],
                    shutdown_persistence: None,
                })
            }
            fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
                Ok(AdapterCancelReport {
                    disposition: AdapterCancelDisposition::Suppressed,
                    changes: vec![],
                })
            }
            fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
                if self.0 {
                    Ok(AdapterPollReport { changes: vec![] })
                } else {
                    self.0 = true;
                    Ok(AdapterPollReport {
                        changes: vec![AdapterChange {
                            kind: ChangeKind::JobChanged,
                            document: None,
                            detail: None,
                            document_id: None,
                            persistence: None,
                            registry_generation: Some(9),
                            job: None,
                        }],
                    })
                }
            }
            fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
                Ok(AdapterSnapshot {
                    documents: BTreeMap::new(),
                    persistence: None,
                    registry_generation: 0,
                    jobs: vec![],
                })
            }
            fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
                Ok(vec![])
            }
        }
        #[test]
        fn poll_driven_changes_are_captured_without_a_command_cause() {
            let owner = RuntimeOwner::start(
                PollingAdapter(false),
                Arc::new(HoldExecutor),
                Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
                RuntimeConfig {
                    command_capacity: 2,
                    subscription_capacity: 2,
                    terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
                    control_poll_millis: 1,
                    ring_events: DEFAULT_RING_EVENTS,
                    ring_bytes: DEFAULT_RING_BYTES,
                },
            );
            let mut sub = owner.client(ClientRole::Tui).subscribe().unwrap();
            assert!(matches!(
                sub.recv(),
                Some(Observation::Change(ServiceChange {
                    cause: None,
                    change: AdapterChange {
                        kind: ChangeKind::JobChanged,
                        ..
                    },
                    ..
                }))
            ));
        }
        struct PolicyAdapter {
            seen: Arc<Mutex<Vec<(CommandId, ShutdownPolicy)>>>,
            final_calls: Arc<AtomicUsize>,
            result: Result<AdapterDisposition, DispatchFailure>,
        }
        impl DispatchAdapter for PolicyAdapter {
            fn apply_shutdown_policy(
                &mut self,
                id: CommandId,
                policy: ShutdownPolicy,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                self.seen.lock().unwrap().push((id, policy));
                self.result
                    .clone()
                    .map(|disposition| AdapterDispatchReport {
                        disposition,
                        changes: vec![change()],
                        shutdown_persistence: Some(ShutdownPersistence::NotSaved),
                    })
            }
            fn dispatch(
                &mut self,
                _: CommandId,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: command.arguments,
                    }),
                    changes: vec![],
                    shutdown_persistence: None,
                })
            }
            fn dispatch_guarded(
                &mut self,
                id: CommandId,
                _: TargetFence,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                self.dispatch(id, command)
            }
            fn complete_work(
                &mut self,
                completion: WorkCompletion,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: completion.result.unwrap_or(json!(null)),
                    }),
                    changes: vec![],
                    shutdown_persistence: None,
                })
            }
            fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
                Ok(AdapterCancelReport {
                    disposition: AdapterCancelDisposition::Suppressed,
                    changes: vec![],
                })
            }
            fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
                Ok(AdapterPollReport { changes: vec![] })
            }
            fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
                Ok(AdapterSnapshot {
                    documents: BTreeMap::new(),
                    persistence: None,
                    registry_generation: 0,
                    jobs: vec![],
                })
            }
            fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
                self.final_calls.fetch_add(1, Ordering::SeqCst);
                Ok(vec![])
            }
        }
        fn policy_owner(
            result: Result<AdapterDisposition, DispatchFailure>,
        ) -> (
            RuntimeOwner,
            Arc<Mutex<Vec<(CommandId, ShutdownPolicy)>>>,
            Arc<AtomicUsize>,
        ) {
            let seen = Arc::new(Mutex::new(vec![]));
            let final_calls = Arc::new(AtomicUsize::new(0));
            let owner = RuntimeOwner::start(
                PolicyAdapter {
                    seen: seen.clone(),
                    final_calls: final_calls.clone(),
                    result,
                },
                Arc::new(Executor),
                Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
                RuntimeConfig {
                    command_capacity: 4,
                    subscription_capacity: 2,
                    terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
                    control_poll_millis: 1,
                    ring_events: DEFAULT_RING_EVENTS,
                    ring_bytes: DEFAULT_RING_BYTES,
                },
            );
            (owner, seen, final_calls)
        }
        #[test]
        fn immediate_policies_delegate_once_under_admitted_shutdown_identity() {
            for policy in [
                ShutdownPolicy::RequireClean,
                ShutdownPolicy::SaveTo("x".into()),
                ShutdownPolicy::Discard,
            ] {
                let (owner, seen, final_calls) = policy_owner(Ok(AdapterDisposition::Complete(
                    CommandOutcome::Succeeded { value: json!(null) },
                )));
                let receipt = owner
                    .request_shutdown(ShutdownRequest {
                        policy: policy.clone(),
                    })
                    .unwrap();
                let id = receipt.command_id;
                assert!(matches!(
                    receipt.reply.recv().unwrap().outcome,
                    RequestOutcome::Lifecycle(LifecycleOutcome::Shutdown(_))
                ));
                assert_eq!(&*seen.lock().unwrap(), &vec![(id, policy)]);
                assert_eq!(final_calls.load(Ordering::SeqCst), 1);
            }
        }
        #[test]
        fn policy_failure_preserves_live_owner_without_final_shutdown() {
            let (owner, seen, final_calls) =
                policy_owner(Ok(AdapterDisposition::Complete(CommandOutcome::Refused {
                    failure: dispatch_failure("refused", "no"),
                })));
            let receipt = owner
                .request_shutdown(ShutdownRequest {
                    policy: ShutdownPolicy::Discard,
                })
                .unwrap();
            assert!(matches!(
                receipt.reply.recv().unwrap().outcome,
                RequestOutcome::Lifecycle(LifecycleOutcome::Refused { .. })
            ));
            assert_eq!(seen.lock().unwrap().len(), 1);
            assert_eq!(final_calls.load(Ordering::SeqCst), 0);
            assert!(matches!(
                owner
                    .client(ClientRole::External)
                    .request(command())
                    .unwrap()
                    .reply
                    .recv()
                    .unwrap()
                    .outcome,
                RequestOutcome::Command(CommandOutcome::Succeeded { .. })
            ));
            let (owner, seen, final_calls) =
                policy_owner(Err(dispatch_failure("lost", "ambiguous")));
            let receipt = owner
                .request_shutdown(ShutdownRequest {
                    policy: ShutdownPolicy::Discard,
                })
                .unwrap();
            assert!(matches!(
                receipt.reply.recv().unwrap().outcome,
                RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain { .. })
            ));
            assert_eq!(seen.lock().unwrap().len(), 1);
            assert_eq!(final_calls.load(Ordering::SeqCst), 0);
            assert!(matches!(
                owner
                    .client(ClientRole::External)
                    .request(command())
                    .unwrap()
                    .reply
                    .recv()
                    .unwrap()
                    .outcome,
                RequestOutcome::Command(CommandOutcome::Succeeded { .. })
            ));
        }
        struct PendingPolicyAdapter(Arc<AtomicUsize>);
        impl DispatchAdapter for PendingPolicyAdapter {
            fn apply_shutdown_policy(
                &mut self,
                id: CommandId,
                _: ShutdownPolicy,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Pending(WorkRequest {
                        work_id: Uuid::new_v4(),
                        command_id: id,
                        kind: "policy".into(),
                        input: json!({}),
                        fence: None,
                    }),
                    changes: vec![change()],
                    shutdown_persistence: None,
                })
            }
            fn dispatch(
                &mut self,
                _: CommandId,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: command.arguments,
                    }),
                    changes: vec![],
                    shutdown_persistence: None,
                })
            }
            fn dispatch_guarded(
                &mut self,
                id: CommandId,
                _: TargetFence,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                self.dispatch(id, command)
            }
            fn complete_work(
                &mut self,
                _: WorkCompletion,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: json!("policy"),
                    }),
                    changes: vec![change()],
                    shutdown_persistence: None,
                })
            }
            fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
                Ok(AdapterCancelReport {
                    disposition: AdapterCancelDisposition::Suppressed,
                    changes: vec![],
                })
            }
            fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
                Ok(AdapterPollReport { changes: vec![] })
            }
            fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
                Ok(AdapterSnapshot {
                    documents: BTreeMap::new(),
                    persistence: None,
                    registry_generation: 0,
                    jobs: vec![],
                })
            }
            fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
                Ok(vec![])
            }
        }
        #[test]
        fn pending_policy_uses_shutdown_identity_and_is_not_cancellable() {
            let calls = Arc::new(AtomicUsize::new(0));
            let owner = RuntimeOwner::start(
                PendingPolicyAdapter(calls.clone()),
                Arc::new(HoldExecutor),
                Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
                RuntimeConfig {
                    command_capacity: 3,
                    subscription_capacity: 2,
                    terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
                    control_poll_millis: 1,
                    ring_events: DEFAULT_RING_EVENTS,
                    ring_bytes: DEFAULT_RING_BYTES,
                },
            );
            let receipt = owner
                .request_shutdown(ShutdownRequest {
                    policy: ShutdownPolicy::Discard,
                })
                .unwrap();
            let cancellation = owner
                .client(ClientRole::Owner)
                .cancel(receipt.command_id)
                .unwrap()
                .reply
                .recv()
                .unwrap();
            assert!(
                matches!(cancellation.outcome, RequestOutcome::Cancel(CancelOutcome::Refused { failure, .. }) if failure.code == "target_not_cancellable")
            );
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
        struct CountingLifecycle {
            requests: Arc<Mutex<Vec<LifecycleRequest>>>,
            stops: Arc<AtomicUsize>,
        }
        impl LifecycleParticipant for CountingLifecycle {
            fn request(
                &mut self,
                request: LifecycleRequest,
                sender: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
            ) -> Result<(), LifecycleFailure> {
                if matches!(request, LifecycleRequest::Stop { .. }) {
                    self.stops.fetch_add(1, Ordering::SeqCst);
                }
                let completion = match &request {
                    LifecycleRequest::ResetActor => LifecycleCompletion::Reset(ActorResetReport {
                        retired_generation: 0,
                        active_generation: 1,
                        settled: vec![],
                        cancelled: vec![],
                        uncertain: vec![],
                    }),
                    LifecycleRequest::Stop { .. } => {
                        LifecycleCompletion::Stopped(ParticipantStopped {
                            retired_generation: 0,
                            settled: vec![],
                            cancelled: vec![],
                            uncertain: vec![],
                        })
                    }
                };
                self.requests.lock().unwrap().push(request);
                sender.send(Ok(completion)).unwrap();
                Ok(())
            }
            fn join(self: Box<Self>) -> Result<(), LifecycleFailure> {
                Ok(())
            }
        }
        struct ManualExecutor {
            tx: crossbeam_channel::Sender<(WorkRequest, Sender<WorkCompletion>)>,
            fail_start: bool,
        }
        impl WorkExecutor for ManualExecutor {
            fn start(
                &self,
                work: WorkRequest,
                completion: Sender<WorkCompletion>,
            ) -> Result<(), ExecutorFailure> {
                if self.fail_start {
                    return Err(ExecutorFailure {
                        code: "executor_start_failed".into(),
                        message: "executor refused to start".into(),
                    });
                }
                let _ = self.tx.send((work, completion));
                Ok(())
            }
            fn cancel(&self, _: WorkId) -> Result<ExecutionCancel, ExecutorFailure> {
                Ok(ExecutionCancel::Requested)
            }
        }
        struct FailingExecutor;
        impl WorkExecutor for FailingExecutor {
            fn start(
                &self,
                _: WorkRequest,
                _: Sender<WorkCompletion>,
            ) -> Result<(), ExecutorFailure> {
                Err(ExecutorFailure {
                    code: "executor_start_failed".into(),
                    message: "known pre-start failure".into(),
                })
            }
            fn cancel(&self, _: WorkId) -> Result<ExecutionCancel, ExecutorFailure> {
                Ok(ExecutionCancel::Requested)
            }
        }
        fn wait_subscriber_count(owner: &RuntimeOwner, expected: usize) {
            let start = std::time::Instant::now();
            while owner.test_subscriber_count() != expected {
                assert!(
                    start.elapsed() < std::time::Duration::from_secs(2),
                    "subscriber count did not reach {expected}"
                );
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        }
        fn drain_subscription(sub: &mut Subscription) -> (Vec<ServiceChange>, bool) {
            let mut changes = vec![];
            let mut closed = false;
            let start = std::time::Instant::now();
            while start.elapsed() < std::time::Duration::from_secs(2) {
                match sub.try_recv_now() {
                    Some(Observation::Change(change)) => changes.push(change),
                    Some(Observation::Closed { .. }) => {
                        closed = true;
                        break;
                    }
                    Some(Observation::Lagged { .. }) => {}
                    None => {
                        if closed {
                            break;
                        }
                        std::thread::sleep(std::time::Duration::from_millis(5));
                        if start.elapsed() >= std::time::Duration::from_millis(400)
                            && !changes.is_empty()
                        {
                            break;
                        }
                    }
                }
            }
            (changes, closed)
        }
        struct SuccessPendingAdapter {
            seen: Arc<Mutex<Vec<(CommandId, ShutdownPolicy)>>>,
            policy_calls: Arc<AtomicUsize>,
            final_calls: Arc<AtomicUsize>,
        }
        impl DispatchAdapter for SuccessPendingAdapter {
            fn apply_shutdown_policy(
                &mut self,
                id: CommandId,
                policy: ShutdownPolicy,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                self.policy_calls.fetch_add(1, Ordering::SeqCst);
                self.seen.lock().unwrap().push((id, policy));
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Pending(WorkRequest {
                        work_id: Uuid::new_v4(),
                        command_id: id,
                        kind: "policy".into(),
                        input: json!({}),
                        fence: None,
                    }),
                    changes: vec![change()],
                    shutdown_persistence: None,
                })
            }
            fn dispatch(
                &mut self,
                id: CommandId,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                if command.operation == "hold" {
                    Ok(AdapterDispatchReport {
                        disposition: AdapterDisposition::Pending(WorkRequest {
                            work_id: Uuid::new_v4(),
                            command_id: id,
                            kind: "held".into(),
                            input: command.arguments,
                            fence: None,
                        }),
                        changes: vec![],
                        shutdown_persistence: None,
                    })
                } else {
                    Ok(AdapterDispatchReport {
                        disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                            value: command.arguments,
                        }),
                        changes: vec![],
                        shutdown_persistence: None,
                    })
                }
            }
            fn dispatch_guarded(
                &mut self,
                id: CommandId,
                _: TargetFence,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                self.dispatch(id, command)
            }
            fn complete_work(
                &mut self,
                completion: WorkCompletion,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: completion.result.unwrap_or(json!(null)),
                    }),
                    changes: vec![change()],
                    shutdown_persistence: Some(ShutdownPersistence::NotSaved),
                })
            }
            fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
                Ok(AdapterCancelReport {
                    disposition: AdapterCancelDisposition::Suppressed,
                    changes: vec![],
                })
            }
            fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
                Ok(AdapterPollReport { changes: vec![] })
            }
            fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
                Ok(AdapterSnapshot {
                    documents: BTreeMap::new(),
                    persistence: None,
                    registry_generation: 0,
                    jobs: vec![],
                })
            }
            fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
                self.final_calls.fetch_add(1, Ordering::SeqCst);
                Ok(vec![])
            }
        }
        #[test]
        fn pending_policy_success_sequences_caused_changes_then_single_teardown() {
            let seen = Arc::new(Mutex::new(vec![]));
            let policy_calls = Arc::new(AtomicUsize::new(0));
            let final_calls = Arc::new(AtomicUsize::new(0));
            let lifecycle_requests = Arc::new(Mutex::new(vec![]));
            let stops = Arc::new(AtomicUsize::new(0));
            let (manual_tx, manual_rx) =
                crossbeam_channel::unbounded::<(WorkRequest, Sender<WorkCompletion>)>();
            let owner = RuntimeOwner::start(
                SuccessPendingAdapter {
                    seen: seen.clone(),
                    policy_calls: policy_calls.clone(),
                    final_calls: final_calls.clone(),
                },
                Arc::new(ManualExecutor {
                    tx: manual_tx,
                    fail_start: false,
                }),
                Box::new(CountingLifecycle {
                    requests: lifecycle_requests.clone(),
                    stops: stops.clone(),
                }),
                RuntimeConfig {
                    command_capacity: 3,
                    subscription_capacity: 8,
                    terminal_tombstone_capacity: NonZeroUsize::new(4).unwrap(),
                    control_poll_millis: 1,
                    ring_events: DEFAULT_RING_EVENTS,
                    ring_bytes: DEFAULT_RING_BYTES,
                },
            );
            let mut sub = owner.client(ClientRole::Tui).subscribe().unwrap();
            let receipt = owner
                .request_shutdown(ShutdownRequest {
                    policy: ShutdownPolicy::Discard,
                })
                .unwrap();
            let shutdown_id = receipt.command_id;
            assert_eq!(policy_calls.load(Ordering::SeqCst), 1);
            assert_eq!(
                &*seen.lock().unwrap(),
                &vec![(shutdown_id, ShutdownPolicy::Discard)]
            );
            let cancellation = owner
                .client(ClientRole::Owner)
                .cancel(shutdown_id)
                .unwrap()
                .reply
                .recv()
                .unwrap();
            assert!(
                matches!(cancellation.outcome, RequestOutcome::Cancel(CancelOutcome::Refused { failure, .. }) if failure.code == "target_not_cancellable")
            );
            let client = owner.client(ClientRole::External);
            let hold1 = client.request(operation("hold")).unwrap();
            let hold2 = client.request(operation("hold")).unwrap();
            let full = client.request(operation("hold"));
            assert!(
                matches!(&full, Err(refusal) if refusal.code == "command_capacity"),
                "pending shutdown plus two holds must exhaust capacity 3"
            );
            let mut shutdown_sender = None;
            let start = std::time::Instant::now();
            while shutdown_sender.is_none() {
                assert!(
                    start.elapsed() < std::time::Duration::from_secs(2),
                    "shutdown work was not started"
                );
                match manual_rx.recv_timeout(std::time::Duration::from_millis(50)) {
                    Ok((work, sender)) => {
                        if work.command_id == shutdown_id {
                            shutdown_sender = Some((work, sender));
                        }
                    }
                    Err(_) => {}
                }
            }
            let (work, sender) = shutdown_sender.unwrap();
            sender
                .send(WorkCompletion {
                    work_id: work.work_id,
                    command_id: shutdown_id,
                    result: Ok(json!("saved")),
                })
                .unwrap();
            let reply = receipt.reply.recv().unwrap();
            let (admitted, terminal) = (reply.admitted_seq, reply.terminal_seq);
            assert!(matches!(
                reply.outcome,
                RequestOutcome::Lifecycle(LifecycleOutcome::Shutdown(_))
            ));
            assert!(admitted < terminal);
            for receipt in [hold1, hold2] {
                assert!(matches!(
                    receipt.reply.recv().unwrap().outcome,
                    RequestOutcome::Command(CommandOutcome::Unavailable { .. })
                ));
            }
            let (changes, closed) = drain_subscription(&mut sub);
            let caused: Vec<_> = changes
                .iter()
                .filter(|change| change.cause == Some(shutdown_id))
                .collect();
            assert!(
                caused.len() >= 2,
                "expected apply plus completion policy changes with shutdown cause"
            );
            for change in &caused {
                assert!(
                    admitted < change.seq && change.seq <= terminal,
                    "caused change must precede lifecycle reply"
                );
            }
            assert!(closed, "successful shutdown must broadcast Closed");
            assert_eq!(stops.load(Ordering::SeqCst), 1);
            assert_eq!(
                lifecycle_requests.lock().unwrap().len(),
                1,
                "exactly one participant request (Stop)"
            );
            assert_eq!(final_calls.load(Ordering::SeqCst), 1);
            assert_eq!(
                policy_calls.load(Ordering::SeqCst),
                1,
                "policy must not be reapplied by final teardown"
            );
        }
        struct SimplePendingAdapter {
            seen: Arc<Mutex<Vec<(CommandId, ShutdownPolicy)>>>,
            policy_calls: Arc<AtomicUsize>,
            final_calls: Arc<AtomicUsize>,
        }
        impl DispatchAdapter for SimplePendingAdapter {
            fn apply_shutdown_policy(
                &mut self,
                id: CommandId,
                policy: ShutdownPolicy,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                self.policy_calls.fetch_add(1, Ordering::SeqCst);
                self.seen.lock().unwrap().push((id, policy));
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Pending(WorkRequest {
                        work_id: Uuid::new_v4(),
                        command_id: id,
                        kind: "policy".into(),
                        input: json!({}),
                        fence: None,
                    }),
                    changes: vec![change()],
                    shutdown_persistence: None,
                })
            }
            fn dispatch(
                &mut self,
                _: CommandId,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: command.arguments,
                    }),
                    changes: vec![],
                    shutdown_persistence: None,
                })
            }
            fn dispatch_guarded(
                &mut self,
                id: CommandId,
                _: TargetFence,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                self.dispatch(id, command)
            }
            fn complete_work(
                &mut self,
                completion: WorkCompletion,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: completion.result.unwrap_or(json!(null)),
                    }),
                    changes: vec![change()],
                    shutdown_persistence: None,
                })
            }
            fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
                Ok(AdapterCancelReport {
                    disposition: AdapterCancelDisposition::Suppressed,
                    changes: vec![],
                })
            }
            fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
                Ok(AdapterPollReport { changes: vec![] })
            }
            fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
                Ok(AdapterSnapshot {
                    documents: BTreeMap::new(),
                    persistence: None,
                    registry_generation: 0,
                    jobs: vec![],
                })
            }
            fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
                self.final_calls.fetch_add(1, Ordering::SeqCst);
                Ok(vec![])
            }
        }
        #[test]
        fn pending_policy_executor_start_failure_is_unavailable_without_teardown() {
            let seen = Arc::new(Mutex::new(vec![]));
            let policy_calls = Arc::new(AtomicUsize::new(0));
            let final_calls = Arc::new(AtomicUsize::new(0));
            let stops = Arc::new(AtomicUsize::new(0));
            let owner = RuntimeOwner::start(
                SimplePendingAdapter {
                    seen: seen.clone(),
                    policy_calls: policy_calls.clone(),
                    final_calls: final_calls.clone(),
                },
                Arc::new(FailingExecutor),
                Box::new(CountingLifecycle {
                    requests: Arc::new(Mutex::new(vec![])),
                    stops: stops.clone(),
                }),
                RuntimeConfig {
                    command_capacity: 3,
                    subscription_capacity: 2,
                    terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
                    control_poll_millis: 1,
                    ring_events: DEFAULT_RING_EVENTS,
                    ring_bytes: DEFAULT_RING_BYTES,
                },
            );
            let receipt = owner
                .request_shutdown(ShutdownRequest {
                    policy: ShutdownPolicy::Discard,
                })
                .unwrap();
            let reply = receipt.reply.recv().unwrap();
            assert!(matches!(
                reply.outcome,
                RequestOutcome::Lifecycle(LifecycleOutcome::Unavailable { .. })
            ));
            assert_eq!(policy_calls.load(Ordering::SeqCst), 1);
            assert_eq!(stops.load(Ordering::SeqCst), 0);
            assert_eq!(final_calls.load(Ordering::SeqCst), 0);
            assert_eq!(
                owner
                    .client(ClientRole::External)
                    .snapshot()
                    .unwrap()
                    .availability,
                Availability::Running
            );
            assert!(matches!(
                owner
                    .client(ClientRole::External)
                    .request(command())
                    .unwrap()
                    .reply
                    .recv()
                    .unwrap()
                    .outcome,
                RequestOutcome::Command(CommandOutcome::Succeeded { .. })
            ));
        }
        struct AmbiguousCompleteAdapter {
            policy_calls: Arc<AtomicUsize>,
            final_calls: Arc<AtomicUsize>,
            mode: &'static str,
        }
        impl DispatchAdapter for AmbiguousCompleteAdapter {
            fn apply_shutdown_policy(
                &mut self,
                id: CommandId,
                _: ShutdownPolicy,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                self.policy_calls.fetch_add(1, Ordering::SeqCst);
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Pending(WorkRequest {
                        work_id: Uuid::new_v4(),
                        command_id: id,
                        kind: "policy".into(),
                        input: json!({}),
                        fence: None,
                    }),
                    changes: vec![change()],
                    shutdown_persistence: None,
                })
            }
            fn dispatch(
                &mut self,
                _: CommandId,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: command.arguments,
                    }),
                    changes: vec![],
                    shutdown_persistence: None,
                })
            }
            fn dispatch_guarded(
                &mut self,
                id: CommandId,
                _: TargetFence,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                self.dispatch(id, command)
            }
            fn complete_work(
                &mut self,
                _: WorkCompletion,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                if self.mode == "error" {
                    Err(dispatch_failure("ambiguous", "completion lost"))
                } else {
                    Ok(AdapterDispatchReport {
                        disposition: AdapterDisposition::Pending(WorkRequest {
                            work_id: Uuid::new_v4(),
                            command_id: Uuid::new_v4(),
                            kind: "again".into(),
                            input: json!({}),
                            fence: None,
                        }),
                        changes: vec![],
                        shutdown_persistence: None,
                    })
                }
            }
            fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
                Ok(AdapterCancelReport {
                    disposition: AdapterCancelDisposition::Suppressed,
                    changes: vec![],
                })
            }
            fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
                Ok(AdapterPollReport { changes: vec![] })
            }
            fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
                Ok(AdapterSnapshot {
                    documents: BTreeMap::new(),
                    persistence: None,
                    registry_generation: 0,
                    jobs: vec![],
                })
            }
            fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
                self.final_calls.fetch_add(1, Ordering::SeqCst);
                Ok(vec![])
            }
        }
        #[test]
        fn pending_policy_adapter_error_is_uncertain_without_teardown() {
            let policy_calls = Arc::new(AtomicUsize::new(0));
            let final_calls = Arc::new(AtomicUsize::new(0));
            let stops = Arc::new(AtomicUsize::new(0));
            let (manual_tx, manual_rx) =
                crossbeam_channel::unbounded::<(WorkRequest, Sender<WorkCompletion>)>();
            let owner = RuntimeOwner::start(
                AmbiguousCompleteAdapter {
                    policy_calls: policy_calls.clone(),
                    final_calls: final_calls.clone(),
                    mode: "error",
                },
                Arc::new(ManualExecutor {
                    tx: manual_tx,
                    fail_start: false,
                }),
                Box::new(CountingLifecycle {
                    requests: Arc::new(Mutex::new(vec![])),
                    stops: stops.clone(),
                }),
                RuntimeConfig {
                    command_capacity: 3,
                    subscription_capacity: 2,
                    terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
                    control_poll_millis: 1,
                    ring_events: DEFAULT_RING_EVENTS,
                    ring_bytes: DEFAULT_RING_BYTES,
                },
            );
            let receipt = owner
                .request_shutdown(ShutdownRequest {
                    policy: ShutdownPolicy::Discard,
                })
                .unwrap();
            let shutdown_id = receipt.command_id;
            let (work, sender) = manual_rx
                .recv_timeout(std::time::Duration::from_secs(2))
                .expect("pending policy work must start");
            assert_eq!(work.command_id, shutdown_id);
            sender
                .send(WorkCompletion {
                    work_id: work.work_id,
                    command_id: shutdown_id,
                    result: Ok(json!("done")),
                })
                .unwrap();
            let reply = receipt.reply.recv().unwrap();
            assert!(
                matches!(
                    reply.outcome,
                    RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain { .. })
                ),
                "post-accept adapter ambiguity must be Uncertain, not fabricated success"
            );
            assert_eq!(stops.load(Ordering::SeqCst), 0);
            assert_eq!(final_calls.load(Ordering::SeqCst), 0);
            assert_eq!(
                owner
                    .client(ClientRole::External)
                    .snapshot()
                    .unwrap()
                    .availability,
                Availability::Running
            );
            assert!(matches!(
                owner
                    .client(ClientRole::External)
                    .request(command())
                    .unwrap()
                    .reply
                    .recv()
                    .unwrap()
                    .outcome,
                RequestOutcome::Command(CommandOutcome::Succeeded { .. })
            ));
        }
        #[test]
        fn pending_policy_second_pending_is_uncertain_without_teardown() {
            let policy_calls = Arc::new(AtomicUsize::new(0));
            let final_calls = Arc::new(AtomicUsize::new(0));
            let stops = Arc::new(AtomicUsize::new(0));
            let (manual_tx, manual_rx) =
                crossbeam_channel::unbounded::<(WorkRequest, Sender<WorkCompletion>)>();
            let owner = RuntimeOwner::start(
                AmbiguousCompleteAdapter {
                    policy_calls: policy_calls.clone(),
                    final_calls: final_calls.clone(),
                    mode: "pending",
                },
                Arc::new(ManualExecutor {
                    tx: manual_tx,
                    fail_start: false,
                }),
                Box::new(CountingLifecycle {
                    requests: Arc::new(Mutex::new(vec![])),
                    stops: stops.clone(),
                }),
                RuntimeConfig {
                    command_capacity: 3,
                    subscription_capacity: 2,
                    terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
                    control_poll_millis: 1,
                    ring_events: DEFAULT_RING_EVENTS,
                    ring_bytes: DEFAULT_RING_BYTES,
                },
            );
            let receipt = owner
                .request_shutdown(ShutdownRequest {
                    policy: ShutdownPolicy::Discard,
                })
                .unwrap();
            let shutdown_id = receipt.command_id;
            let (work, sender) = manual_rx
                .recv_timeout(std::time::Duration::from_secs(2))
                .expect("pending policy work must start");
            assert_eq!(work.command_id, shutdown_id);
            sender
                .send(WorkCompletion {
                    work_id: work.work_id,
                    command_id: shutdown_id,
                    result: Ok(json!("done")),
                })
                .unwrap();
            let reply = receipt.reply.recv().unwrap();
            assert!(matches!(
                reply.outcome,
                RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain { failure })
                if failure.code == "shutdown_policy_pending_twice"
            ));
            assert_eq!(stops.load(Ordering::SeqCst), 0);
            assert_eq!(final_calls.load(Ordering::SeqCst), 0);
            assert_eq!(
                owner
                    .client(ClientRole::External)
                    .snapshot()
                    .unwrap()
                    .availability,
                Availability::Running
            );
        }
        #[test]
        fn immediate_complete_unavailable_and_uncertain_are_truthful_without_teardown() {
            for (outcome, expected) in [
                (
                    CommandOutcome::Unavailable {
                        failure: dispatch_failure("busy", "not ready"),
                    },
                    "Unavailable",
                ),
                (
                    CommandOutcome::Uncertain {
                        failure: dispatch_failure("lost", "ambiguous"),
                    },
                    "Uncertain",
                ),
            ] {
                let (owner, seen, final_calls) =
                    policy_owner(Ok(AdapterDisposition::Complete(outcome)));
                let receipt = owner
                    .request_shutdown(ShutdownRequest {
                        policy: ShutdownPolicy::Discard,
                    })
                    .unwrap();
                let reply = receipt.reply.recv().unwrap();
                assert!(
                    matches!(&reply.outcome, RequestOutcome::Lifecycle(outcome)
                        if format!("{outcome:?}").contains(expected)),
                    "expected immediate {expected}"
                );
                assert_eq!(seen.lock().unwrap().len(), 1);
                assert_eq!(final_calls.load(Ordering::SeqCst), 0);
                assert_eq!(
                    owner
                        .client(ClientRole::External)
                        .snapshot()
                        .unwrap()
                        .availability,
                    Availability::Running,
                    "failed policy must leave availability truthful"
                );
                assert!(matches!(
                    owner
                        .client(ClientRole::External)
                        .request(command())
                        .unwrap()
                        .reply
                        .recv()
                        .unwrap()
                        .outcome,
                    RequestOutcome::Command(CommandOutcome::Succeeded { .. })
                ));
            }
        }
        struct AttestingAdapter {
            attestation: Option<ShutdownPersistence>,
            final_calls: Arc<AtomicUsize>,
        }
        impl DispatchAdapter for AttestingAdapter {
            fn apply_shutdown_policy(
                &mut self,
                _: CommandId,
                _: ShutdownPolicy,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: json!(null),
                    }),
                    changes: vec![change()],
                    shutdown_persistence: self.attestation.clone(),
                })
            }
            fn dispatch(
                &mut self,
                _: CommandId,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: command.arguments,
                    }),
                    changes: vec![],
                    shutdown_persistence: None,
                })
            }
            fn dispatch_guarded(
                &mut self,
                id: CommandId,
                _: TargetFence,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                self.dispatch(id, command)
            }
            fn complete_work(
                &mut self,
                completion: WorkCompletion,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: completion.result.unwrap_or(json!(null)),
                    }),
                    changes: vec![],
                    shutdown_persistence: None,
                })
            }
            fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
                Ok(AdapterCancelReport {
                    disposition: AdapterCancelDisposition::Suppressed,
                    changes: vec![],
                })
            }
            fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
                Ok(AdapterPollReport { changes: vec![] })
            }
            fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
                Ok(AdapterSnapshot {
                    documents: BTreeMap::new(),
                    persistence: None,
                    registry_generation: 0,
                    jobs: vec![],
                })
            }
            fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
                self.final_calls.fetch_add(1, Ordering::SeqCst);
                Ok(vec![])
            }
        }
        fn attesting_owner(
            attestation: Option<ShutdownPersistence>,
        ) -> (RuntimeOwner, Arc<AtomicUsize>, Arc<AtomicUsize>) {
            let final_calls = Arc::new(AtomicUsize::new(0));
            let stops = Arc::new(AtomicUsize::new(0));
            let owner = RuntimeOwner::start(
                AttestingAdapter {
                    attestation,
                    final_calls: final_calls.clone(),
                },
                Arc::new(Executor),
                Box::new(CountingLifecycle {
                    requests: Arc::new(Mutex::new(vec![])),
                    stops: stops.clone(),
                }),
                RuntimeConfig {
                    command_capacity: 3,
                    subscription_capacity: 2,
                    terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
                    control_poll_millis: 1,
                    ring_events: DEFAULT_RING_EVENTS,
                    ring_bytes: DEFAULT_RING_BYTES,
                },
            );
            (owner, final_calls, stops)
        }
        #[test]
        fn shutdown_saved_attestation_derives_saved_flag() {
            let (owner, final_calls, stops) = attesting_owner(Some(ShutdownPersistence::Saved {
                destination: "workspace.cardo.json".into(),
                revision: 7,
            }));
            let reply = owner
                .request_shutdown(ShutdownRequest {
                    policy: ShutdownPolicy::SaveTo("workspace.cardo.json".into()),
                })
                .unwrap()
                .reply
                .recv()
                .unwrap();
            assert!(
                matches!(&reply.outcome, RequestOutcome::Lifecycle(LifecycleOutcome::Shutdown(report)) if report.saved),
                "Saved attestation must derive saved=true"
            );
            assert_eq!(stops.load(Ordering::SeqCst), 1);
            assert_eq!(final_calls.load(Ordering::SeqCst), 1);
            let (owner, final_calls, stops) = attesting_owner(Some(ShutdownPersistence::NotSaved));
            let reply = owner
                .request_shutdown(ShutdownRequest {
                    policy: ShutdownPolicy::Discard,
                })
                .unwrap()
                .reply
                .recv()
                .unwrap();
            assert!(
                matches!(&reply.outcome, RequestOutcome::Lifecycle(LifecycleOutcome::Shutdown(report)) if !report.saved),
                "NotSaved attestation must derive saved=false"
            );
            assert_eq!(stops.load(Ordering::SeqCst), 1);
            assert_eq!(final_calls.load(Ordering::SeqCst), 1);
        }
        #[test]
        fn shutdown_success_without_attestation_is_uncertain() {
            let (owner, final_calls, stops) = attesting_owner(None);
            let reply = owner
                .request_shutdown(ShutdownRequest {
                    policy: ShutdownPolicy::Discard,
                })
                .unwrap()
                .reply
                .recv()
                .unwrap();
            assert!(
                matches!(
                    &reply.outcome,
                    RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain { failure })
                    if failure.code == "shutdown_unattested"
                ),
                "apparent success without attestation must be Uncertain"
            );
            assert_eq!(stops.load(Ordering::SeqCst), 0);
            assert_eq!(final_calls.load(Ordering::SeqCst), 0);
            assert_eq!(
                owner
                    .client(ClientRole::External)
                    .snapshot()
                    .unwrap()
                    .availability,
                Availability::Running
            );
            assert!(matches!(
                owner
                    .client(ClientRole::External)
                    .request(command())
                    .unwrap()
                    .reply
                    .recv()
                    .unwrap()
                    .outcome,
                RequestOutcome::Command(CommandOutcome::Succeeded { .. })
            ));
        }
        #[test]
        fn pending_terminal_saved_attestation_sets_saved_flag() {
            let (manual_tx, manual_rx) =
                crossbeam_channel::unbounded::<(WorkRequest, Sender<WorkCompletion>)>();
            let final_calls = Arc::new(AtomicUsize::new(0));
            let stops = Arc::new(AtomicUsize::new(0));
            let owner = RuntimeOwner::start(
                PendingSavedAdapter {
                    final_calls: final_calls.clone(),
                },
                Arc::new(ManualExecutor {
                    tx: manual_tx,
                    fail_start: false,
                }),
                Box::new(CountingLifecycle {
                    requests: Arc::new(Mutex::new(vec![])),
                    stops: stops.clone(),
                }),
                RuntimeConfig {
                    command_capacity: 3,
                    subscription_capacity: 2,
                    terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
                    control_poll_millis: 1,
                    ring_events: DEFAULT_RING_EVENTS,
                    ring_bytes: DEFAULT_RING_BYTES,
                },
            );
            let receipt = owner
                .request_shutdown(ShutdownRequest {
                    policy: ShutdownPolicy::SaveTo("workspace.cardo.json".into()),
                })
                .unwrap();
            let shutdown_id = receipt.command_id;
            let (work, sender) = manual_rx
                .recv_timeout(std::time::Duration::from_secs(2))
                .expect("pending policy work must start");
            assert_eq!(work.command_id, shutdown_id);
            sender
                .send(WorkCompletion {
                    work_id: work.work_id,
                    command_id: shutdown_id,
                    result: Ok(json!("saved")),
                })
                .unwrap();
            let reply = receipt.reply.recv().unwrap();
            assert!(
                matches!(&reply.outcome, RequestOutcome::Lifecycle(LifecycleOutcome::Shutdown(report)) if report.saved),
                "terminal Saved attestation must derive saved=true"
            );
            assert_eq!(stops.load(Ordering::SeqCst), 1);
            assert_eq!(final_calls.load(Ordering::SeqCst), 1);
        }
        struct PendingSavedAdapter {
            final_calls: Arc<AtomicUsize>,
        }
        impl DispatchAdapter for PendingSavedAdapter {
            fn apply_shutdown_policy(
                &mut self,
                id: CommandId,
                _: ShutdownPolicy,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Pending(WorkRequest {
                        work_id: Uuid::new_v4(),
                        command_id: id,
                        kind: "policy".into(),
                        input: json!({}),
                        fence: None,
                    }),
                    changes: vec![change()],
                    shutdown_persistence: None,
                })
            }
            fn dispatch(
                &mut self,
                _: CommandId,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: command.arguments,
                    }),
                    changes: vec![],
                    shutdown_persistence: None,
                })
            }
            fn dispatch_guarded(
                &mut self,
                id: CommandId,
                _: TargetFence,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                self.dispatch(id, command)
            }
            fn complete_work(
                &mut self,
                completion: WorkCompletion,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: completion.result.unwrap_or(json!(null)),
                    }),
                    changes: vec![change()],
                    shutdown_persistence: Some(ShutdownPersistence::Saved {
                        destination: "workspace.cardo.json".into(),
                        revision: 9,
                    }),
                })
            }
            fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
                Ok(AdapterCancelReport {
                    disposition: AdapterCancelDisposition::Suppressed,
                    changes: vec![],
                })
            }
            fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
                Ok(AdapterPollReport { changes: vec![] })
            }
            fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
                Ok(AdapterSnapshot {
                    documents: BTreeMap::new(),
                    persistence: None,
                    registry_generation: 0,
                    jobs: vec![],
                })
            }
            fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
                self.final_calls.fetch_add(1, Ordering::SeqCst);
                Ok(vec![])
            }
        }
        #[test]
        fn dropped_subscription_registry_removal_allows_later_work() {
            let owner = RuntimeOwner::start(
                ScriptAdapter,
                Arc::new(HoldExecutor),
                Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
                RuntimeConfig {
                    command_capacity: 4,
                    subscription_capacity: 4,
                    terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
                    control_poll_millis: 1,
                    ring_events: DEFAULT_RING_EVENTS,
                    ring_bytes: DEFAULT_RING_BYTES,
                },
            );
            assert_eq!(owner.test_subscriber_count(), 0);
            let client = owner.client(ClientRole::External);
            let dropped = client.subscribe().unwrap();
            assert_eq!(owner.test_subscriber_count(), 1);
            drop(dropped);
            wait_subscriber_count(&owner, 0);
            let mut live = client.subscribe().unwrap();
            assert_eq!(
                owner.test_subscriber_count(),
                1,
                "no retained dead entry may remain"
            );
            let receipt = client.request(operation("change")).unwrap();
            assert!(matches!(
                receipt.reply.recv().unwrap().outcome,
                RequestOutcome::Command(CommandOutcome::Succeeded { .. })
            ));
            let (changes, _) = drain_subscription(&mut live);
            assert!(
                changes
                    .iter()
                    .any(|change| change.cause == Some(receipt.command_id)),
                "later change must proceed with live subscription"
            );
            drop(live);
            wait_subscriber_count(&owner, 0);
            let mut again = client.subscribe().unwrap();
            assert_eq!(owner.test_subscriber_count(), 1);
            let receipt = client.request(operation("change")).unwrap();
            let _ = receipt.reply.recv().unwrap();
            let (changes, _) = drain_subscription(&mut again);
            assert!(!changes.is_empty(), "re-subscription must receive changes");
        }
        struct OrdinaryCauseAdapter;
        impl DispatchAdapter for OrdinaryCauseAdapter {
            fn apply_shutdown_policy(
                &mut self,
                _: CommandId,
                _: ShutdownPolicy,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: json!(null),
                    }),
                    changes: vec![],
                    shutdown_persistence: None,
                })
            }
            fn dispatch(
                &mut self,
                id: CommandId,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                if command.operation == "hold_cause" {
                    Ok(AdapterDispatchReport {
                        disposition: AdapterDisposition::Pending(WorkRequest {
                            work_id: Uuid::new_v4(),
                            command_id: id,
                            kind: "held".into(),
                            input: command.arguments,
                            fence: None,
                        }),
                        changes: vec![change()],
                        shutdown_persistence: None,
                    })
                } else {
                    Ok(AdapterDispatchReport {
                        disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                            value: command.arguments,
                        }),
                        changes: vec![],
                        shutdown_persistence: None,
                    })
                }
            }
            fn dispatch_guarded(
                &mut self,
                id: CommandId,
                _: TargetFence,
                command: KernelCommand,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                self.dispatch(id, command)
            }
            fn complete_work(
                &mut self,
                completion: WorkCompletion,
            ) -> Result<AdapterDispatchReport, DispatchFailure> {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                        value: completion.result.unwrap_or(json!(null)),
                    }),
                    changes: vec![change()],
                    shutdown_persistence: None,
                })
            }
            fn cancel_work(&mut self, _: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
                Ok(AdapterCancelReport {
                    disposition: AdapterCancelDisposition::Suppressed,
                    changes: vec![],
                })
            }
            fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
                Ok(AdapterPollReport { changes: vec![] })
            }
            fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
                Ok(AdapterSnapshot {
                    documents: BTreeMap::new(),
                    persistence: None,
                    registry_generation: 0,
                    jobs: vec![],
                })
            }
            fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
                Ok(vec![])
            }
        }
        #[test]
        fn ordinary_pending_completion_carries_cause_before_terminal_reply() {
            let (manual_tx, manual_rx) =
                crossbeam_channel::unbounded::<(WorkRequest, Sender<WorkCompletion>)>();
            let owner = RuntimeOwner::start(
                OrdinaryCauseAdapter,
                Arc::new(ManualExecutor {
                    tx: manual_tx,
                    fail_start: false,
                }),
                Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
                RuntimeConfig {
                    command_capacity: 3,
                    subscription_capacity: 8,
                    terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
                    control_poll_millis: 1,
                    ring_events: DEFAULT_RING_EVENTS,
                    ring_bytes: DEFAULT_RING_BYTES,
                },
            );
            let mut sub = owner.client(ClientRole::Tui).subscribe().unwrap();
            let receipt = owner
                .client(ClientRole::External)
                .request(operation("hold_cause"))
                .unwrap();
            let id = receipt.command_id;
            let (work, sender) = manual_rx
                .recv_timeout(std::time::Duration::from_secs(2))
                .expect("ordinary work must start");
            assert_eq!(work.command_id, id);
            sender
                .send(WorkCompletion {
                    work_id: work.work_id,
                    command_id: id,
                    result: Ok(json!("done")),
                })
                .unwrap();
            let reply = receipt.reply.recv().unwrap();
            assert!(matches!(
                reply.outcome,
                RequestOutcome::Command(CommandOutcome::Succeeded { .. })
            ));
            let (changes, _) = drain_subscription(&mut sub);
            let caused: Vec<_> = changes
                .iter()
                .filter(|change| change.cause == Some(id))
                .collect();
            assert!(
                caused.len() >= 2,
                "dispatch plus completion must both carry the originating command cause"
            );
            for change in &caused {
                assert!(reply.admitted_seq < change.seq && change.seq <= reply.terminal_seq);
            }
            let settled = caused
                .iter()
                .find(|change| change.change.kind == ChangeKind::ResultSettled)
                .expect("settled capture");
            assert_eq!(
                settled.change.detail,
                serde_json::to_value(&reply.outcome).ok()
            );
            assert!(settled.seq < reply.terminal_seq);
        }
    }
}
