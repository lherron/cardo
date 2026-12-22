//! The service's data types, and the adapter, executor and participant traits
//! a composition supplies. The service re-exports them, so callers use one
//! module path.

use super::{OwnerWaker, ReplyWaiter, Subscription, dispatch_failure};
use crate::keys::IdempotencyKey;
use crossbeam_channel::Sender;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use uuid::Uuid;

/// One [`KernelClient`](super::KernelClient), minted when the owner hands it
/// out. Its clones share the id.
pub type ClientId = Uuid;
/// One admitted request, minted by the owner. Cancel requests and lifecycle
/// requests have one too.
pub type CommandId = Uuid;
/// One piece of off-owner work, minted by the adapter that starts it.
pub type WorkId = Uuid;
/// A position in the owner's sequence: strictly increasing, starting at 1 and
/// not dense. Admissions, changes and replies each take one.
pub type ServiceSeq = u64;
/// The number of a registry snapshot. It increases when a provider is enabled,
/// reloaded or disabled.
pub type RegistryGeneration = u64;
/// Which incarnation of its resident work a [`LifecycleParticipant`] reports
/// on. The participant assigns it, and the runtime only carries it.
pub type ParticipantGeneration = u64;

/// Who holds a client. Only [`Owner`](ClientRole::Owner) has extra rights; the
/// runtime treats the other roles alike.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClientRole {
    /// A graphical user interface.
    Gui,
    /// An AI agent.
    #[serde(alias = "Codex")]
    Agent,
    /// A terminal user interface.
    Tui,
    /// Any other caller, such as a socket client.
    External,
    /// The process that runs the owner. It may reset the actor, shut the owner
    /// down and cancel any client's command.
    Owner,
}
impl ClientRole {
    /// The old name of [`Agent`](Self::Agent), usable as a value and in a
    /// pattern.
    #[allow(non_upper_case_globals)]
    pub const Codex: Self = Self::Agent;
}
/// Whether the owner admits requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Availability {
    /// Requests are admitted.
    Running,
    /// Shutdown has begun: new requests are refused, and existing work is being
    /// ended.
    Closing,
    /// The owner's input queue disconnected without a shutdown. Nothing is
    /// admitted or subscribed.
    Unavailable,
}
/// Why the owner closed its subscriptions or stopped its participant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CloseReason {
    /// An orderly shutdown.
    Graceful,
    /// Every client was dropped without a shutdown request.
    OwnerLost,
    /// A forced stop. The runtime never sends this reason itself.
    Forced,
}

/// The default bound on the event lines in one ring lane
/// (`docs/cardo-wire-v3.md` §11).
pub const DEFAULT_RING_EVENTS: usize = 4096;
/// The default bound on one ring lane's serialised bytes: 32 MiB.
pub const DEFAULT_RING_BYTES: usize = 32 * 1024 * 1024;
/// Maximum serialized payload bytes queued by one live subscriber.
pub const DEFAULT_SUBSCRIPTION_BYTES: usize = 32 * 1024 * 1024;

/// The owner's sizes and bounds, fixed when it starts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeConfig {
    /// The most commands admitted and not yet answered, and the length of the
    /// owner's input queue. At the bound a request is refused
    /// `command_capacity`.
    pub command_capacity: usize,
    /// The most changes queued per subscriber; 0 is treated as 1.
    pub subscription_capacity: usize,
    /// Serialized payload bytes queued per subscriber, in addition to the
    /// event count bound. Query queues charge attached old nodes as well as
    /// the event line. Exceeding either bound ends the live stream.
    pub subscription_bytes: usize,
    /// How many finished commands the owner remembers, so that a late cancel is
    /// answered [`CancelOutcome::AlreadyTerminal`].
    pub terminal_tombstone_capacity: NonZeroUsize,
    /// Milliseconds between polls of the adapter when no wake or adapter
    /// deadline comes first; 0 is treated as 1.
    pub control_poll_millis: u64,
    /// The most event lines kept in one lane of the event ring
    /// (`docs/cardo-wire-v3.md` §11). The oldest line is evicted at either bound.
    pub ring_events: usize,
    /// The most serialised bytes kept in one ring lane.
    pub ring_bytes: usize,
}
/// One retained event line: its cursor and the serialised
/// `{"event": …}` line exactly as a live subscriber receives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RingLine {
    /// The sequence number of the change this line describes.
    pub cursor: ServiceSeq,
    /// The serialised JSON, without a trailing newline.
    pub line: Arc<str>,
}
/// The answer to [`super::KernelClient::resume`].
pub enum Resumed {
    /// Every retained line after the cursor, then a live subscription
    /// taken atomically with that read: no line is missed or repeated.
    Replay {
        /// The retained lines after the cursor, oldest first.
        lines: Vec<RingLine>,
        /// The live changes that follow those lines.
        subscription: Subscription,
    },
    /// The cursor is older than the ring retains, or newer than the
    /// newest seq; nothing was subscribed.
    Lagged {
        /// The cursor the caller asked to resume after.
        after: ServiceSeq,
        /// The cursor of the oldest line the resume could still replay, or
        /// `newest` when there is none.
        oldest: ServiceSeq,
        /// The owner's newest sequence number.
        newest: ServiceSeq,
    },
}
/// Why the owner did not admit a request. No command exists, so nothing ran.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmissionRefusal {
    /// A stable code: `command_capacity`, `owner_unavailable` or `unavailable`.
    /// A subscribe or resume can also carry the adapter's own code.
    pub code: String,
    /// The reason, for a person to read.
    pub message: String,
}
/// Why an admitted request failed, in the shape a wire refusal carries.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DispatchFailure {
    /// A stable code for programs to match on.
    pub code: String,
    /// The reason, for a person to read.
    pub message: String,
    /// Structured facts about the failure. Its `effect` member, when present,
    /// is `none` or `unknown`: whether a repeat is known to be safe.
    pub details: Value,
}

/// A file action a command may carry for a custom adapter.
/// [`CoreAdapter`](crate::core_adapter::CoreAdapter) ignores it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PersistenceIntent {
    /// A save to `destination`.
    Save {
        /// The path to write to.
        destination: String,
    },
    /// A save-as to `destination`.
    SaveAs {
        /// The path to write to.
        destination: String,
    },
    /// A copy to `destination`.
    Copy {
        /// The path to write to.
        destination: String,
    },
    /// A load from `source`.
    Load {
        /// The path to read from.
        source: String,
    },
}
/// Process-only connection state. The wire owns its lifetime; commands may
/// borrow it while executing. Its single opaque slot holds optional work
/// that an adapter may discard at any time. Nothing here is wire input.
#[derive(Clone, Default)]
pub struct ConnectionContext {
    /// Whether the protocol 3 wire owns this connection. False for a call made
    /// in process.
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

/// One operation call, before the owner admits it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct KernelCommand {
    /// The module's directory, for a registry activation. Never part of the wire.
    #[serde(skip)]
    pub provider_directory: Option<std::path::PathBuf>,
    /// Transport context, never accepted from or serialized onto the wire.
    #[serde(skip)]
    pub connection: Option<ConnectionContext>,
    /// Opaque per-call caller identity, set by the kernel's admission hook on
    /// protocol 3 or passed through as sent.
    #[serde(default)]
    pub caller: Option<Value>,
    /// The operation's full name, such as `registry.discover`.
    pub operation: String,
    /// The operation's arguments as JSON.
    pub arguments: Value,
    /// A file action for a custom adapter. The wire never sets it.
    pub persistence: Option<PersistenceIntent>,
    /// Why, in the product's words (`docs/cardo-wire-v3.md` §18): an opaque JSON object
    /// every receipt the command produces carries.
    #[serde(default)]
    pub cause: Option<Value>,
}
/// What a guarded command expects of its graph. The adapter refuses the command
/// when it no longer holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetFence {
    /// The graph the command addresses. `CoreAdapter` refuses a fence without
    /// one.
    #[serde(rename = "document_id")]
    pub graph_id: Option<String>,
    /// The graph session the caller read. `CoreAdapter` refuses a fence without
    /// one.
    pub session_token: Option<String>,
    /// The revision a whole-graph fence expects. `None` for a node-scoped
    /// fence.
    pub expected_revision: Option<u64>,
    /// The owner incarnation the caller read. The owner refuses any other with
    /// `host_incarnation_conflict`.
    pub host_incarnation: u64,
    /// A node-scoped fence's read predicates
    /// (`docs/cardo-core-semantics-v1.md` §4.1). When
    /// present, `expected_revision` is absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reads: Option<Vec<cardo_core::ReadPredicate>>,
}
/// A command, with or without a fence.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum CommandRequest {
    /// A command sent without a fence.
    Unguarded(KernelCommand),
    /// A command that runs only while its fence holds.
    Guarded {
        /// What the caller expects of the graph.
        fence: TargetFence,
        /// The command to run.
        command: KernelCommand,
    },
}
/// A request to cancel another command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelRequest {
    /// The command to cancel.
    pub target_command_id: CommandId,
    #[serde(skip)]
    pub(super) preempted: bool,
}
impl CancelRequest {
    /// Asks to cancel `target_command_id`.
    pub fn new(target_command_id: CommandId) -> Self {
        Self {
            target_command_id,
            preempted: false,
        }
    }
}
/// Everything a client can ask of the owner.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Request {
    /// Run an operation.
    Command(CommandRequest),
    /// Cancel a command that is waiting for off-owner work.
    Cancel(CancelRequest),
    /// Replace the lifecycle participant's resident work. Only
    /// [`ClientRole::Owner`] may ask.
    ActorReset,
    /// Stop the owner. Only [`ClientRole::Owner`] may ask.
    Shutdown(ShutdownRequest),
}

/// How a command ended.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum CommandOutcome {
    /// A provider read's value and the exact snapshot it read. A wire reply
    /// carries the fence beside the result.
    Read {
        /// The operation's result.
        value: Value,
        /// The graph id, session and revision the value was read at.
        fence: cardo_core::WholeGraphFence,
    },
    /// The command succeeded.
    Succeeded {
        /// The operation's result.
        value: Value,
    },
    /// The adapter or an idempotency claim refused the command.
    Refused {
        /// Why. `details.effect` is `unknown` when a store write may have
        /// landed first.
        failure: DispatchFailure,
    },
    /// The owner cannot tell whether the command took effect. Read back before
    /// repeating it.
    Uncertain {
        /// Why the outcome is unknown.
        failure: DispatchFailure,
    },
    /// The command could not be carried through: its work did not start, or was
    /// cancelled or cut off by a shutdown.
    Unavailable {
        /// Why. `details.effect` is `unknown` when a store write may have
        /// landed first.
        failure: DispatchFailure,
    },
}
/// What became of the off-owner work itself when its command was cancelled.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ExecutionCancel {
    /// The work was told to stop. It may still be running.
    Requested,
    /// The executor cannot stop work. It runs on, and its result is ignored.
    Unsupported,
    /// The executor could not stop the work; `failure` says why.
    Failed {
        /// Why the executor could not stop it.
        failure: ExecutorFailure,
    },
}
/// How a cancel request ended.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum CancelOutcome {
    /// The target was cancelled, and a late result from its work is ignored.
    Suppressed {
        /// The cancelled command.
        command_id: CommandId,
        /// What became of the work it was waiting for.
        execution: ExecutionCancel,
    },
    /// The target had already ended.
    AlreadyTerminal {
        /// The target command.
        command_id: CommandId,
        /// The sequence number of the target's reply.
        terminal_seq: ServiceSeq,
    },
    /// No live command has this id, and the owner remembers no finished one
    /// from this client.
    UnknownOrExpired {
        /// The id that was asked for.
        command_id: CommandId,
    },
    /// The target is live but cannot be cancelled: it belongs to another
    /// client, is not an ordinary command, or is not waiting for work.
    Refused {
        /// The target command.
        command_id: CommandId,
        /// The code: `unauthorized` or `target_not_cancellable`.
        failure: DispatchFailure,
    },
    /// The adapter failed while cancelling, or the owner stopped first. The
    /// target may still take effect.
    Uncertain {
        /// Why the outcome is unknown.
        failure: DispatchFailure,
    },
}
/// How an actor reset or a shutdown ended.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum LifecycleOutcome {
    /// The participant replaced its resident work.
    Reset(ActorResetReport),
    /// The owner stopped.
    Shutdown(ShutdownReport),
    /// The request was not carried out: the caller is not the owner, another
    /// reset is active, or the adapter refused the shutdown policy. `failure`
    /// says which.
    Refused {
        /// Why it was refused.
        failure: DispatchFailure,
    },
    /// The request may have taken partial effect; `failure` says why.
    Uncertain {
        /// Why the outcome is unknown.
        failure: DispatchFailure,
    },
    /// The request could not be carried out, or a shutdown superseded it;
    /// `failure` says why.
    Unavailable {
        /// Why it could not be carried out.
        failure: DispatchFailure,
    },
}
/// How a request ended, by the kind of request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum RequestOutcome {
    /// The outcome of [`Request::Command`].
    Command(CommandOutcome),
    /// The outcome of [`Request::Cancel`].
    Cancel(CancelOutcome),
    /// The outcome of [`Request::ActorReset`] or [`Request::Shutdown`].
    Lifecycle(LifecycleOutcome),
}
/// The one final answer to an admitted request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CorrelatedReply {
    /// The client that sent the request.
    pub client_id: ClientId,
    /// The request this answers.
    pub command_id: CommandId,
    /// The sequence number the admission took.
    pub admitted_seq: ServiceSeq,
    /// The sequence number this reply took. It is greater than that of every
    /// change the request caused before its reply.
    pub terminal_seq: ServiceSeq,
    /// How the request ended.
    pub outcome: RequestOutcome,
    /// The last receipt committed by this command, captured before reply
    /// publication. Independent of lossy live subscriptions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt: Option<Value>,
}

/// Proof that the owner admitted a request, and the means to wait for its
/// answer.
pub struct SubmissionReceipt {
    /// Captured from the current declaration at admission (`docs/cardo-wire-v3.md` §28).
    pub holds: bool,
    /// The id to cancel the request by, and the `cause` of the changes it
    /// makes.
    pub command_id: CommandId,
    /// Receives the final answer.
    pub reply: ReplyWaiter,
}
/// Whether authored contains the complete graph or a receipt delta.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadbackExtent {
    /// Every node.
    Full,
    /// Only the nodes a receipt created or touched. Empty for a change that is
    /// not a receipt.
    Changed,
}
/// One graph as its owner read it, at one revision.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GraphReadback {
    /// Whether `authored` holds every node or only the changed ones.
    pub extent: ReadbackExtent,
    /// The graph's name.
    #[serde(rename = "document_id")]
    pub graph_id: String,
    /// The graph's session. Opening or loading a graph starts a new one.
    pub session_token: String,
    /// The graph's revision.
    pub revision: u64,
    /// The nodes: `{"nodes": […]}` for a full readback, `{"changed": […]}` for
    /// a delta. `Err` says why the graph can't be read.
    pub authored: Result<Value, DispatchFailure>,
    /// Whether this is the graph's present state. `CoreAdapter` always sets it.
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
    /// How many commits can be undone.
    pub undo_depth: usize,
    /// How many undone commits can be redone.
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
        /// The path a save writes to. `None` until the graph has one.
        active_destination: Option<String>,
        /// The revision last confirmed saved there. `None` when no save is
        /// confirmed.
        saved_revision: Option<u64>,
        /// Whether there is unsaved content. Before the first save, a graph
        /// opened without a source is compared with its content at open, and
        /// any other graph is dirty.
        dirty: bool,
    },
    /// Every commit is written before it is answered.
    PerCommit {
        /// The path commits are written to.
        active_destination: String,
    },
    /// The graph is not saved.
    None,
}
/// One derived-work job's row.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobReadback {
    /// The job's id.
    pub job_id: String,
    /// The graph the job was started from.
    #[serde(rename = "document_id")]
    pub graph_id: String,
    /// That graph's session when the job was started.
    pub session_token: String,
    /// That graph's revision when the job was started.
    pub revision: u64,
    /// The registry generation the job was started under.
    pub epoch: u64,
    /// `queued`, `running`, `succeeded`, `failed`, `canceled` or `obsolete`.
    pub state: String,
    /// Whether the job's result can be fetched as a current one. True exactly
    /// when `state` is `succeeded`.
    pub current: bool,
}
/// What an [`AdapterChange`] reports. The wire spells each kind in lower case
/// with dots, such as `result.settled`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChangeKind {
    /// A long operation's call started; `detail` carries `{call, op, caller}`.
    CallStarted,
    /// A long operation's call reported progress; `detail` carries `{call,
    /// value}`.
    CallProgress,
    /// A long operation's call ended; `detail` carries `{call, outcome}`.
    CallEnded,
    /// An open graph's content and session were replaced under the same name.
    #[serde(rename = "DocumentReplaced")]
    GraphReplaced,
    /// A graph's authored nodes were committed. `CoreAdapter` reports
    /// [`Receipt`](ChangeKind::Receipt) instead.
    AuthoredCommitted,
    /// An explicit save was confirmed; the readback carries the new persistence
    /// facts.
    PersistenceChanged,
    /// A provider was enabled, reloaded or disabled; `registry_generation` is
    /// the new generation.
    RegistryChanged,
    /// A module's hot reload finished (`docs/cardo-lattice-v1.md`
    /// §3.6): `detail` carries `{directory, generation, cause, graphs_opened,
    /// graphs_closed}`. Announced by the app, never by a command.
    RegistryReloaded,
    /// A module's program restarted for a changed file (§3.6, the warm
    /// level): `detail` carries `{directory, program, pid?, generation}`.
    ProgramRestarted,
    /// A derived-work job changed state; `job` is its row and `detail` its full
    /// status.
    JobChanged,
    /// Whether a result is current changed. Cardo's own adapters never report
    /// it.
    CurrentnessChanged,
    /// The owner began to shut down.
    AvailabilityChanged,
    /// The lifecycle participant replaced its resident work.
    ActorReset,
    /// A graph was opened.
    #[serde(rename = "DocumentOpened")]
    GraphOpened,
    /// A graph was closed.
    #[serde(rename = "DocumentClosed")]
    GraphClosed,
    /// A graph was committed; `detail` is the receipt.
    Receipt,
    /// A request ended; `detail` is its [`RequestOutcome`], without the `value`
    /// of a successful read. It precedes the reply.
    ResultSettled,
    /// An ingest run settled (`docs/cardo-ingest-v1.md` §7); `detail` carries
    /// `{document_id, binding, result, receipt_id?, edits, cursor_changed, quarantined?, cause?, error?}`.
    IngestSettled,
    /// A binding's source process restarted or broke protocol
    /// (`docs/cardo-ingest-v1.md` §5, §7). The source supervisor reports it.
    IngestSource,
    /// A rebuildable graph's `bootstrapping` flag changed
    /// (`docs/cardo-projections-v1.md` §5); `detail` carries `{document_id,
    /// bootstrapping}`.
    #[serde(rename = "DocumentBootstrapping")]
    GraphBootstrapping,
}
/// One change as an adapter reports it, before the owner gives it a sequence
/// number.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdapterChange {
    /// What changed.
    pub kind: ChangeKind,
    /// The graph after the change, when the change carries a readback.
    #[serde(rename = "document")]
    pub graph: Option<GraphReadback>,
    /// The registry generation the change reports, when it reports one.
    pub registry_generation: Option<RegistryGeneration>,
    /// The changed job, for [`ChangeKind::JobChanged`].
    pub job: Option<JobReadback>,
    /// Facts whose shape depends on `kind`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<Value>,
    /// The graph a change without a readback concerns, such as the graph a
    /// settled command addressed (`docs/cardo-wire-v3.md` §11).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde(rename = "document_id")]
    pub graph_id: Option<String>,
}
/// One change as subscribers receive it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ServiceChange {
    /// The change's cursor.
    pub seq: ServiceSeq,
    /// The request that caused the change. `None` when no request did, as for
    /// ingest or a background poll.
    pub cause: Option<CommandId>,
    /// The incarnation of the owner whose sequence `seq` belongs to.
    pub host_incarnation: u64,
    /// The change itself.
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

/// The adapter's present state, as [`DispatchAdapter::snapshot`] reads it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdapterSnapshot {
    /// Every open graph by name.
    #[serde(rename = "documents")]
    pub graphs: BTreeMap<String, GraphReadback>,
    /// The current registry generation.
    pub registry_generation: RegistryGeneration,
    /// Every derived-work job in the table.
    pub jobs: Vec<JobReadback>,
}
/// The owner's state at one point in its sequence.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ServiceSnapshot {
    /// The sequence number the state was read at. Every later change has a
    /// greater one.
    pub cursor: ServiceSeq,
    /// The incarnation of the owner that `cursor` belongs to.
    pub host_incarnation: u64,
    /// Whether the owner was admitting requests.
    pub availability: Availability,
    /// Every open graph by name.
    #[serde(rename = "documents")]
    pub graphs: BTreeMap<String, GraphReadback>,
    /// The current registry generation.
    pub registry_generation: RegistryGeneration,
    /// Every derived-work job in the table.
    pub jobs: Vec<JobReadback>,
}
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
    /// Releases the adapter's resources after the participant has stopped, and
    /// returns the last changes to publish.
    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure>;
}
/// What the owner asks of its [`LifecycleParticipant`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LifecycleRequest {
    /// Replace the resident work with a fresh incarnation and keep running.
    ResetActor,
    /// Stop for good, for `reason`.
    Stop {
        /// Why the owner is stopping.
        reason: CloseReason,
    },
}
/// Which request a participant failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LifecyclePhase {
    /// A [`LifecycleRequest::ResetActor`].
    Reset,
    /// A [`LifecycleRequest::Stop`].
    Stop,
}
/// Why a participant could not carry out a request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecycleFailure {
    /// The request that failed.
    pub phase: LifecyclePhase,
    /// A stable code for programs to match on.
    pub code: String,
    /// The reason, for a person to read.
    pub message: String,
    /// Whether the request may have taken partial effect. It then settles
    /// `Uncertain`, and otherwise `Unavailable`.
    pub uncertain: bool,
}
/// What an actor reset did, as the participant reports it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActorResetReport {
    /// The incarnation that ended.
    pub retired_generation: ParticipantGeneration,
    /// The incarnation that replaced it.
    pub active_generation: ParticipantGeneration,
    /// Commands the participant finished.
    pub settled: Vec<CommandId>,
    /// Commands the participant cancelled.
    pub cancelled: Vec<CommandId>,
    /// Commands whose effect the participant cannot tell.
    pub uncertain: Vec<CommandId>,
}
/// What a stop did, as the participant reports it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParticipantStopped {
    /// The incarnation that ended.
    pub retired_generation: ParticipantGeneration,
    /// Commands the participant finished.
    pub settled: Vec<CommandId>,
    /// Commands the participant cancelled.
    pub cancelled: Vec<CommandId>,
    /// Commands whose effect the participant cannot tell.
    pub uncertain: Vec<CommandId>,
}
/// The answer to a [`LifecycleRequest`]. It must match the request, or the
/// request settles `Uncertain`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LifecycleCompletion {
    /// Answers [`LifecycleRequest::ResetActor`].
    Reset(ActorResetReport),
    /// Answers [`LifecycleRequest::Stop`].
    Stopped(ParticipantStopped),
}
/// A product's resident work that runs beside the owner and must stop with it.
pub trait LifecycleParticipant: Send + 'static {
    /// Begins `request` and returns. The answer goes to `completion` later. An
    /// error here settles the request at once.
    fn request(
        &mut self,
        request: LifecycleRequest,
        completion: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
    ) -> Result<(), LifecycleFailure>;
    /// Waits for the participant's threads to end. Called once, after a stop.
    fn join(self: Box<Self>) -> Result<(), LifecycleFailure>;
}

/// One item a [`Subscription`] yields.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Observation {
    /// One immutable payload shared by all live subscribers. Cloning an
    /// observation never copies its graph readback. A Receipt carries only
    /// the surviving created/touched nodes (`extent: changed`); apply deleted
    /// ids before changed nodes to maintain state seeded from a Full read.
    Change(Arc<ServiceChange>),
    /// The subscriber fell behind and lost changes. The subscription ends here.
    Lagged {
        /// The last sequence number before the first lost change.
        after: ServiceSeq,
        /// The sequence number of the first change that did not fit.
        newest: ServiceSeq,
    },
    /// The owner closed the subscription.
    Closed {
        /// Why it closed.
        reason: CloseReason,
    },
}

/// What to do about unsaved content before stopping. The adapter applies it.
/// `CoreAdapter` never saves a graph itself, so it always answers
/// [`ShutdownPersistence::NotSaved`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShutdownPolicy {
    /// Refuse the shutdown while there is unsaved content. `CoreAdapter` refuses
    /// `unsaved_changes`, names each unsaved graph, and keeps running.
    RequireClean,
    /// Save to this one destination first, for an adapter that holds one thing to
    /// save. `CoreAdapter` always refuses it `invalid_input` and keeps running,
    /// because one path can't name a file for each open graph: save each graph
    /// with `graph.save`, then use [`RequireClean`](Self::RequireClean).
    SaveTo(String),
    /// Stop without saving.
    Discard,
}
/// A request to stop the owner.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShutdownRequest {
    /// What to do about unsaved content.
    pub policy: ShutdownPolicy,
}
/// What a completed shutdown did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShutdownReport {
    /// Cancel and lifecycle requests that the shutdown ended, then commands the
    /// participant finished.
    pub settled: Vec<CommandId>,
    /// Commands that the shutdown or the participant cancelled.
    pub cancelled: Vec<CommandId>,
    /// Commands whose effect the participant cannot tell.
    pub uncertain: Vec<CommandId>,
    /// Whether the shutdown policy saved.
    pub saved: bool,
    /// Whether the lifecycle participant stopped. Always true in a completed
    /// shutdown.
    pub resident_stopped: bool,
    /// Whether the adapter stopped. Always true in a completed shutdown.
    pub adapter_stopped: bool,
}
/// Why the owner thread ended without a completed shutdown.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerFailure {
    /// The reason, for a person to read.
    pub message: String,
}

/// The exit status of a process whose runtime owner panicked: Rust's
/// own status for a panic that unwinds out of `main`.
pub const OWNER_PANIC_EXIT: i32 = 101;
