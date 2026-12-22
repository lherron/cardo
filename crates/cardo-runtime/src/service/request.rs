//! What a client asks of the owner: who is asking, the command with its fence
//! and connection, and the cancel, reset and shutdown requests.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;
use uuid::Uuid;

/// One [`KernelClient`](super::KernelClient), minted when the owner hands it
/// out. Its clones share the id.
pub type ClientId = Uuid;
/// One admitted request, minted by the owner. Cancel requests and lifecycle
/// requests have one too.
pub type CommandId = Uuid;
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

/// What to do about unsaved content before stopping. The adapter applies it.
/// `CoreAdapter` never saves a graph itself, so it always answers
/// [`ShutdownPersistence::NotSaved`](super::ShutdownPersistence::NotSaved).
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
