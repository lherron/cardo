//! Public service data contracts and adapter/executor/lifecycle interfaces.
//! Re-exported by the service so callers use a single stable module path.

use super::{OwnerWaker, ReplyWaiter, Subscription, dispatch_failure};
use crate::keys::IdempotencyKey;
use crossbeam_channel::Sender;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use uuid::Uuid;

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

/// The default event ring bound (`docs/cardo-wire-v3.md` §11).
pub const DEFAULT_RING_EVENTS: usize = 4096;
pub const DEFAULT_RING_BYTES: usize = 32 * 1024 * 1024;
/// Maximum serialized payload bytes queued by one live subscriber.
pub const DEFAULT_SUBSCRIPTION_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeConfig {
    pub command_capacity: usize,
    pub subscription_capacity: usize,
    /// Serialized payload bytes queued per subscriber, in addition to the
    /// event count bound. Query queues charge attached old nodes as well as
    /// the event line. Exceeding either bound ends the live stream.
    pub subscription_bytes: usize,
    pub terminal_tombstone_capacity: NonZeroUsize,
    pub control_poll_millis: u64,
    /// The event ring bound (`docs/cardo-wire-v3.md` §11): the most event lines kept,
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
/// The answer to [`super::KernelClient::resume`].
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
/// Process-only connection state. The wire owns its lifetime; commands may
/// borrow it while executing. Its single opaque slot holds optional work
/// that an adapter may discard at any time. Nothing here is wire input.
#[derive(Clone, Default)]
pub struct ConnectionContext {
    /// Which wire owns this process-only connection (legacy calls default false).
    pub(crate) protocol3: bool,
    /// Module identity resolved by the serving wire for this request.
    pub module: Option<crate::wire3::ModuleIdentity>,
    /// Trusted current routing when args.target belongs to the operation.
    pub(crate) input_target_current: bool,
    pub(crate) state: Arc<std::sync::Mutex<Option<Box<dyn std::any::Any + Send>>>>,
}
impl std::fmt::Debug for ConnectionContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionContext").finish_non_exhaustive()
    }
}
impl PartialEq for ConnectionContext {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.state, &other.state)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct KernelCommand {
    /// Directory-loader context for this activation, never part of the wire.
    #[serde(skip)]
    pub provider_directory: Option<std::path::PathBuf>,
    /// Transport context, never accepted from or serialized onto the wire.
    #[serde(skip)]
    pub connection: Option<ConnectionContext>,
    /// Opaque per-call identity, admitted by a protocol 3 host or passed through.
    #[serde(default)]
    pub caller: Option<Value>,
    pub operation: String,
    pub arguments: Value,
    pub persistence: Option<PersistenceIntent>,
    /// Why, in the product's words (`docs/cardo-wire-v3.md` §18): an opaque JSON object
    /// every receipt the command produces carries.
    #[serde(default)]
    pub cause: Option<Value>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetFence {
    #[serde(rename = "document_id")]
    pub graph_id: Option<String>,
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
    pub(super) preempted: bool,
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
    /// A provider read's value and the exact snapshot it read. Wire v3 exposes
    /// the fence beside result; protocol 2 keeps its existing result shape.
    Read {
        value: Value,
        fence: cardo_core::WholeGraphFence,
    },
    Succeeded {
        value: Value,
    },
    Refused {
        failure: DispatchFailure,
    },
    Uncertain {
        failure: DispatchFailure,
    },
    Unavailable {
        failure: DispatchFailure,
    },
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
    /// The last receipt committed by this command, captured before reply
    /// publication. Independent of lossy live subscriptions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt: Option<Value>,
}

pub struct SubmissionReceipt {
    /// Captured from the current declaration at admission (`docs/cardo-wire-v3.md` §28).
    pub holds: bool,
    pub command_id: CommandId,
    pub reply: ReplyWaiter,
}
/// Whether authored contains the complete graph or a receipt delta.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadbackExtent {
    Full,
    Changed,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GraphReadback {
    pub extent: ReadbackExtent,
    #[serde(rename = "document_id")]
    pub graph_id: String,
    pub session_token: String,
    pub revision: u64,
    pub authored: Result<Value, DispatchFailure>,
    pub current: bool,
    /// The graph's persistence facts from its owner (wire v3 §8.1.1).
    /// Absent when the producer supplies none, as on a closed graph.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persistence: Option<PersistenceReadback>,
    /// The owner's retained undo/redo counts at this same session and
    /// revision (wire v3 §6.1). Absent when no owner observation exists,
    /// as on a closed graph; never a fabricated zero.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history: Option<HistoryReadback>,
}
/// A graph's undo and redo availability (wire v3 §6.1): counts of the
/// entries its history policy retains. It confers no right to undo.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryReadback {
    pub undo_depth: usize,
    pub redo_depth: usize,
}
impl HistoryReadback {
    /// The counts `graph` retains now.
    pub fn of<R: cardo_core::Rules>(graph: &cardo_core::Graph<R>) -> Self {
        Self {
            undo_depth: graph.undo_depth(),
            redo_depth: graph.redo_depth(),
        }
    }
}
/// One graph's persistence facts (wire v3 §8.1.1). The confirmed saved
/// baseline itself stays private owner state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum PersistenceReadback {
    /// `dirty` compares current authored content with the last confirmed
    /// saved content; `saved_revision` is the revision that save wrote.
    ExplicitSave {
        active_destination: Option<String>,
        saved_revision: Option<u64>,
        dirty: bool,
    },
    PerCommit {
        active_destination: String,
    },
    None,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobReadback {
    pub job_id: String,
    #[serde(rename = "document_id")]
    pub graph_id: String,
    pub session_token: String,
    pub revision: u64,
    pub epoch: u64,
    pub state: String,
    pub current: bool,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChangeKind {
    CallStarted,
    CallProgress,
    CallEnded,
    #[serde(rename = "DocumentReplaced")]
    GraphReplaced,
    AuthoredCommitted,
    PersistenceChanged,
    RegistryChanged,
    /// A directory's hot reload finished (design `cardo-lattice-v1.md`
    /// §3.6): `detail` carries `{directory, generation, cause, graphs_opened,
    /// graphs_closed}`. Announced by the app, never by a command.
    RegistryReloaded,
    /// A directory program restarted for a changed file (§3.6, the warm
    /// level): `detail` carries `{directory, program, pid?, generation}`.
    ProgramRestarted,
    JobChanged,
    CurrentnessChanged,
    AvailabilityChanged,
    ActorReset,
    #[serde(rename = "DocumentOpened")]
    GraphOpened,
    #[serde(rename = "DocumentClosed")]
    GraphClosed,
    Receipt,
    ResultSettled,
    /// An ingest run settled (ingest spec §7); `detail` carries
    /// `{document_id, binding, result, receipt_id?, edits, cursor_changed, quarantined?, cause?, error?}`.
    IngestSettled,
    /// A binding's source process restarted or broke protocol (ingest
    /// spec §5, §7). Reserved for the source supervisor.
    IngestSource,
    /// A rebuildable graph's `bootstrapping` flag changed
    /// (projections v1 §5, R3); `detail` carries `{document_id,
    /// bootstrapping}`.
    #[serde(rename = "DocumentBootstrapping")]
    GraphBootstrapping,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdapterChange {
    pub kind: ChangeKind,
    #[serde(rename = "document")]
    pub graph: Option<GraphReadback>,
    pub registry_generation: Option<RegistryGeneration>,
    pub job: Option<JobReadback>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<Value>,
    /// The graph a change without a readback concerns: a
    /// `result.settled`'s command's graph (`docs/cardo-wire-v3.md` §11).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(rename = "document_id")]
    pub graph_id: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ServiceChange {
    pub seq: ServiceSeq,
    pub cause: Option<CommandId>,
    pub host_incarnation: u64,
    pub change: AdapterChange,
}
/// A change's wire event body (`docs/cardo-wire-v3.md` §11): the dotted kind, `cursor`,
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
    if matches!(
        change.change.kind,
        ChangeKind::CallStarted | ChangeKind::CallProgress | ChangeKind::CallEnded
    ) && let Some(Value::Object(detail)) = map.remove("detail")
    {
        map.extend(detail);
    }
    map.insert("kind".into(), json!(kind));
    map.insert("cursor".into(), json!(change.seq));
    map.insert("cause".into(), json!(change.cause));
    map.insert("host_incarnation".into(), json!(change.host_incarnation));
    if let Some(id) = change.change.graph.as_ref().map(|graph| &graph.graph_id) {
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

pub(super) fn serialize_event(body: &Value) -> Option<String> {
    #[derive(Serialize)]
    struct Event<'a> {
        event: &'a Value,
    }
    serde_json::to_string(&Event { event: body }).ok()
}

/// Use the same serde field order and event shape as `event_body`. Move the
/// outcome's JSON payload through that envelope and back into the reply;
/// only a live subscriber needs its own copy of the settlement detail.
/// A successful command admitted as a `read` settles with its status and no
/// result: the detail omits `value` and keeps a read's fence (wire v3 §11).
pub(super) fn serialize_settlement(
    change: &mut ServiceChange,
    outcome: &mut RequestOutcome,
    read: bool,
    live: bool,
) -> Option<String> {
    let mut body = event_body(change)?;
    let omit = read
        && matches!(
            outcome,
            RequestOutcome::Command(CommandOutcome::Succeeded { .. } | CommandOutcome::Read { .. })
        );
    let payload = settlement_payload(outcome).map(|(path, value)| (path, value.take()));
    let detail = serde_json::to_value(&*outcome);
    let mut destination = settlement_payload(outcome).map(|(_, value)| value);
    body["detail"] = match detail {
        Ok(detail) => detail,
        Err(_) => {
            if let Some(((_, value), destination)) = payload.zip(destination) {
                *destination = value;
            }
            return None;
        }
    };
    let payload_slot = match payload {
        Some((path, value)) if omit => {
            let (member, field) = path.rsplit_once('/').expect("settlement payload path");
            body["detail"]
                .pointer_mut(member)
                .and_then(Value::as_object_mut)
                .expect("settlement outcome member")
                .remove(field);
            if let Some(destination) = destination.take() {
                *destination = value;
            }
            None
        }
        Some((path, value)) => {
            *body["detail"]
                .pointer_mut(path)
                .expect("settlement payload field") = value;
            Some(path)
        }
        None => None,
    };
    let line = serialize_event(&body);
    if live {
        change.change.detail = Some(body["detail"].clone());
    }
    if let Some((path, destination)) = payload_slot.zip(destination) {
        *destination = body["detail"]
            .pointer_mut(path)
            .expect("settlement payload field")
            .take();
    }
    line
}

fn settlement_payload(outcome: &mut RequestOutcome) -> Option<(&'static str, &mut Value)> {
    Some(match outcome {
        RequestOutcome::Command(CommandOutcome::Succeeded { value }) => {
            ("/Command/Succeeded/value", value)
        }
        RequestOutcome::Command(CommandOutcome::Read { value, .. }) => {
            ("/Command/Read/value", value)
        }
        RequestOutcome::Command(CommandOutcome::Refused { failure }) => {
            ("/Command/Refused/failure/details", &mut failure.details)
        }
        RequestOutcome::Command(CommandOutcome::Uncertain { failure }) => {
            ("/Command/Uncertain/failure/details", &mut failure.details)
        }
        RequestOutcome::Command(CommandOutcome::Unavailable { failure }) => {
            ("/Command/Unavailable/failure/details", &mut failure.details)
        }
        RequestOutcome::Lifecycle(LifecycleOutcome::Refused { failure }) => {
            ("/Lifecycle/Refused/failure/details", &mut failure.details)
        }
        RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain { failure }) => {
            ("/Lifecycle/Uncertain/failure/details", &mut failure.details)
        }
        RequestOutcome::Lifecycle(LifecycleOutcome::Unavailable { failure }) => (
            "/Lifecycle/Unavailable/failure/details",
            &mut failure.details,
        ),
        _ => return None,
    })
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdapterSnapshot {
    #[serde(rename = "documents")]
    pub graphs: BTreeMap<String, GraphReadback>,
    pub registry_generation: RegistryGeneration,
    pub jobs: Vec<JobReadback>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ServiceSnapshot {
    pub cursor: ServiceSeq,
    pub host_incarnation: u64,
    pub availability: Availability,
    #[serde(rename = "documents")]
    pub graphs: BTreeMap<String, GraphReadback>,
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
/// Internal App activation, serialized through each existing owner actor.
#[derive(Clone)]
pub struct RegistryUpdate {
    pub cause: CommandId,
    pub registry: cardo_core::Registry,
    pub provider: String,
    pub worker: Option<crate::core_adapter::WorkerFactory>,
    pub enabled: bool,
    pub reload: bool,
    pub deadline: std::time::Instant,
    pub abandoned: Arc<std::sync::atomic::AtomicBool>,
}
#[derive(Clone)]
pub enum RegistryPhase {
    Prepare(Arc<RegistryUpdate>),
    Check,
    Commit,
    Publish,
    Release,
    Abort,
}

pub trait DispatchAdapter: Send + 'static {
    fn registry_phase(
        &mut self,
        _phase: RegistryPhase,
    ) -> Result<Vec<AdapterChange>, DispatchFailure> {
        Err(DispatchFailure {
            code: "invalid_input".into(),
            message: "adapter has no App registry composition".into(),
            details: json!({}),
        })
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
    /// Reduce public-consumer observations before reading a snapshot or ring cursor.
    fn before_snapshot(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        Ok(Vec::new())
    }
    /// Flush owner-side changes even if a dispatch refused or its handler panicked.
    fn before_graph_snapshot(
        &mut self,
        _graph: &str,
    ) -> Result<Vec<AdapterChange>, DispatchFailure> {
        self.before_snapshot()
    }
    fn after_dispatch(&mut self) -> Vec<AdapterChange> {
        Vec::new()
    }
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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Observation {
    /// One immutable payload shared by all live subscribers. Cloning an
    /// observation never copies its graph readback. A Receipt carries only
    /// the surviving created/touched nodes (`extent: changed`); apply deleted
    /// ids before changed nodes to maintain state seeded from a Full read.
    Change(Arc<ServiceChange>),
    Lagged {
        after: ServiceSeq,
        newest: ServiceSeq,
    },
    Closed {
        reason: CloseReason,
    },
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
