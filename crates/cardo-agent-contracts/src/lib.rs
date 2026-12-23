//! The types and traits a product shares with `cardo-agent`, the host that
//! journals and fences the effects of an agent's tool calls.
//!
//! A tool call arrives as a [`Proposal`]. The host checks it, asks the
//! product's [`Admission`] for a [`Decision`], runs the effect, and keeps every
//! step in one [`ActionRecord`]. This crate only defines those values and the
//! traits a product implements. It runs nothing and stores nothing.
//!
//! Depend on it directly when you write a policy, a capability provider or a
//! client of the effect wire and do not need the host itself. To run a host,
//! use `cardo-agent`, which takes and returns these types.
//!
//! It names no agent runtime, user interface or provider implementation.
//! Section numbers written `§3.5` refer to `docs/cardo-agent-v1.md`.
//!
//! # Example
//!
//! A policy that refuses one input and lets every other call through:
//!
//! ```
//! use cardo_agent_contracts::*;
//!
//! struct NoSecrets;
//!
//! impl Admission for NoSecrets {
//!     fn decide(
//!         &self,
//!         proposal: &Proposal,
//!         _capability: &CapabilityDescriptor,
//!         _steering: SteeringGeneration,
//!     ) -> HostResult<Decision> {
//!         if proposal.input["name"] == "secrets" {
//!             return Ok(Decision::Refuse {
//!                 refusal: Refusal {
//!                     code: "name_reserved".into(),
//!                     message: "that note is reserved".into(),
//!                     owning_task: None,
//!                 },
//!             });
//!         }
//!         Ok(Decision::Proceed {
//!             final_input: proposal.input.clone(),
//!             intervention: None,
//!         })
//!     }
//! }
//!
//! // Hosts hold a policy as a shared trait object.
//! let policy: std::sync::Arc<dyn Admission> = std::sync::Arc::new(NoSecrets);
//! # let _ = policy;
//!
//! // Identities are checked for their prefix when parsed.
//! assert!(CallerId::parse("caller:cli").is_ok());
//! assert!(CallerId::parse("cli").is_err());
//! ```

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;

mod capability;
mod delegated;
mod journal;

// Products import the shared contracts directly from the crate root.
pub use capability::*;
pub use delegated::*;
pub use journal::*;

/// The most commands a host service holds at once, queued and running together.
/// It is also the most turns a workspace queues.
pub const HOST_COMMAND_CAPACITY: usize = 64;
/// The number of undelivered events one event subscription holds.
pub const SUBSCRIBER_EVENT_CAPACITY: usize = 1024;
/// The error from parsing an identity that lacks its prefix or has nothing
/// after it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidIdentity {
    expected_prefix: &'static str,
}

impl fmt::Display for InvalidIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "identity must be nonempty and start with {}",
            self.expected_prefix
        )
    }
}

impl std::error::Error for InvalidIdentity {}

macro_rules! identity {
    ($(#[$doc:meta])* $name:ident, $prefix:literal) => {
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            /// The prefix every value of this type starts with.
            pub const PREFIX: &'static str = $prefix;
            /// Checks the prefix and that something follows it.
            /// Deserializing does not make this check.
            pub fn parse(value: impl Into<String>) -> Result<Self, InvalidIdentity> {
                let value = value.into();
                if value.len() > Self::PREFIX.len() && value.starts_with(Self::PREFIX) {
                    Ok(Self(value))
                } else {
                    Err(InvalidIdentity {
                        expected_prefix: Self::PREFIX,
                    })
                }
            }
            /// The whole identity, prefix included.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
    };
}

identity!(
    /// The scope one host serves: one journal and one set of fences.
    WorkspaceId,
    "workspace:"
);
identity!(
    /// An agent identity that outlasts any one running instance of it.
    ActorId,
    "actor:"
);
identity!(
    /// One running instance of an actor. A workspace has at most one current.
    ActorInstanceId,
    "actor-instance:"
);
identity!(
    /// The piece of work a resident caller acts for.
    AssignmentId,
    "assignment:"
);
identity!(
    /// One turn of a resident agent.
    TurnId,
    "turn:"
);
identity!(
    /// Who made a proposal. The journal accounts for space per caller.
    CallerId,
    "caller:"
);
identity!(
    /// One proposed effect and its record. The host allocates it.
    ActionId,
    "action:"
);
identity!(
    /// The agent runtime's own id for a tool call.
    CallId,
    "call:"
);
identity!(
    /// A captured payload, named by the SHA-256 of its bytes.
    CaptureId,
    "capture:"
);

/// A workspace counter raised by every steer, stop and instance retirement. A
/// resident caller's proposal carries the value it captured, and is refused
/// once that value is no longer current.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SteeringGeneration(pub u64);

/// Who is calling. A direct caller sets only the workspace and caller ids. A
/// resident caller, an agent running under this workspace's turn and steering
/// fences, sets the actor, instance, assignment and turn as well. Anything
/// between is refused `partial_actor_context`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CallerContext {
    /// Must be the workspace the host serves.
    pub workspace_id: WorkspaceId,
    /// The caller the journal charges the record to.
    pub caller_id: CallerId,
    /// The resident agent.
    pub actor_id: Option<ActorId>,
    /// The running instance, which must be the workspace's current one.
    pub actor_instance_id: Option<ActorInstanceId>,
    /// The work the agent is doing. The host requires it but does not compare
    /// it.
    pub assignment_id: Option<AssignmentId>,
    /// The turn, which must be the workspace's active one.
    pub turn_id: Option<TurnId>,
    /// The runtime's id for this call, if it has one.
    pub call_id: Option<CallId>,
    /// The generation captured when the call began. Checked for resident
    /// callers only.
    pub steering_generation: SteeringGeneration,
}

impl CallerContext {
    /// Whether every resident field is absent, the call id included.
    pub fn is_direct(&self) -> bool {
        self.actor_id.is_none()
            && self.actor_instance_id.is_none()
            && self.assignment_id.is_none()
            && self.turn_id.is_none()
            && self.call_id.is_none()
    }
    /// Whether actor, instance, assignment and turn are all set. Only such a
    /// caller is checked against the resident fences.
    pub fn has_complete_resident_context(&self) -> bool {
        self.actor_id.is_some()
            && self.actor_instance_id.is_some()
            && self.assignment_id.is_some()
            && self.turn_id.is_some()
    }
}

/// A bounded view of application state, from [`AppContext::capture`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    /// What was observed.
    pub value: Value,
    /// The full value's capture, if one was kept.
    pub capture_id: Option<CaptureId>,
    /// Whether `value` is less than the whole.
    pub truncated: bool,
}

/// A bounded view of an application's state for a caller. The `cardo-agent`
/// host does not call it; it is a shared shape for products.
pub trait AppContext: Send + Sync {
    /// Observes the state, in at most `limit` bytes.
    fn capture(&self, caller: &CallerContext, limit: u64) -> HostResult<Observation>;
}

/// A request to queue a turn of a resident agent.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnRequest {
    /// Must be the workspace the host serves.
    pub workspace_id: WorkspaceId,
    /// The work the turn is for. The `cardo-agent` host does not keep it.
    pub assignment_id: AssignmentId,
    /// The turn's input. The `cardo-agent` host does not keep it.
    pub input: Value,
}

/// A turn and its state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnReceipt {
    /// The turn's id, allocated by the host.
    pub turn_id: TurnId,
    /// Its state when the receipt was made.
    pub state: TurnState,
}

/// Where a turn is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnState {
    /// Waiting for the turns before it.
    Queued,
    /// The active turn.
    Running,
    /// Active, and waiting on something.
    Waiting,
    /// Stopped early.
    Interrupted,
    /// Ended normally.
    Finished,
    /// Ended in failure.
    Failed,
}

/// Something that happened in a workspace. Sequences come from one counter per
/// workspace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event_kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum HostEvent {
    /// An action was written to the journal.
    Action {
        /// The event's sequence.
        sequence: u64,
        /// The action.
        action_id: ActionId,
        /// The status it was written with.
        status: ActionStatus,
    },
    /// A named one-off event that the embedding product publishes.
    Terminal {
        /// The event's sequence.
        sequence: u64,
        /// The product's name for it.
        name: String,
    },
    /// A progress note. It is not journaled, and a slow subscriber may miss
    /// some.
    Progress {
        /// The event's sequence.
        sequence: u64,
        /// The note.
        value: String,
    },
    /// Tells a subscriber which events it missed.
    Gap {
        /// The first missed sequence.
        first_sequence: u64,
        /// The last missed sequence.
        last_sequence: u64,
        /// The kind of event missed. Always `progress`.
        class: String,
    },
}

/// A refused or failed host call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostError {
    /// A stable, machine-readable code.
    pub code: String,
    /// An explanation for a person.
    pub message: String,
}

impl HostError {
    /// Builds an error from its code and message.
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
}

/// The result of a host call.
pub type HostResult<T> = Result<T, HostError>;

/// Control of a host's turns and parked actions. Every method takes `&self`, so
/// a slow provider never blocks a stop, a steer or an inspection.
pub trait HostControl {
    /// Queues a turn. It starts at once when no other is queued or active.
    fn submit_turn(&self, request: TurnRequest) -> HostResult<TurnReceipt>;
    /// Moves the active turn to a new state. Ending it starts the next queued
    /// turn.
    fn transition_turn(&self, turn_id: &TurnId, state: TurnState) -> HostResult<TurnReceipt>;
    /// Raises the steering generation, so resident calls that captured the old
    /// one are refused. The `cardo-agent` host does not read `input`.
    fn steer(&self, turn_id: &TurnId, input: Value) -> HostResult<SteeringGeneration>;
    /// Stops the active turn and refuses resident calls until admission is
    /// resumed. An effect already running is not interrupted.
    fn stop(&self, turn_id: &TurnId) -> HostResult<TurnReceipt>;
    /// The current state of a turn.
    fn inspect(&self, turn_id: &TurnId) -> HostResult<TurnReceipt>;
    /// Runs a deferred action with its original input, if its record is still
    /// at `expected_record_version`.
    fn resume_deferred(
        &self,
        action_id: &ActionId,
        expected_record_version: u64,
    ) -> HostResult<ActionRecord>;
    /// Retries delivery of a `DeliveryPending` action without running it again.
    /// The `cardo-agent` host only waits and marks it `Delivered`; use its
    /// `retry_delivery_cycle` to hand the result over.
    fn retry_delivery(&self, action_id: &ActionId) -> HostResult<ActionRecord>;
}
