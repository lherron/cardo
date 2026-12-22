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

/// A payload of at most this many bytes of JSON stays inside its record. It is
/// also the largest encoded host event the journal stores.
pub const INLINE_PAYLOAD_LIMIT: u64 = 64 * 1024;
/// The size, in bytes, that the action journal is kept near. Eviction starts at
/// 90% of it. It is not a bound on the file: in-flight records are never
/// evicted and nothing is refused for space.
pub const ACTION_JOURNAL_LIMIT: u64 = 1024 * 1024 * 1024;
/// The same limit for a journal that fell back to memory.
pub const MEMORY_JOURNAL_LIMIT: u64 = 64 * 1024 * 1024;
/// One eviction pass, which is one transaction, stops once it has freed this
/// many bytes.
pub const EVICTION_PASS_BYTES: u64 = 16 * 1024 * 1024;
/// A parked record (`Deferred`, `DeliveryPending` or `OutcomeUncertain`) is
/// evicted under pressure only after this long unchanged.
pub const PARKED_IDLE_MS: u64 = 60 * 60 * 1000;
/// A finished or `DeliveryPending` record is retired once this long has passed
/// since its last change. Retirement happens when a new action is recorded.
pub const ACTION_RETENTION_MS: u64 = 7 * 24 * 60 * 60 * 1000;
/// A correlation's `conversation`, `turn` and `call` are each at most this
/// many bytes.
pub const CORRELATION_PART_LIMIT: usize = 1024;
/// A payload over [`INLINE_PAYLOAD_LIMIT`] and up to this many bytes is moved
/// to a capture file. A larger one is omitted from the journal.
pub const CAPTURE_LIMIT: u64 = 1024 * 1024;
/// The total size of one workspace's capture files. A payload that would pass
/// it is omitted instead of captured.
pub const CAPTURE_TOTAL_LIMIT: u64 = 384 * 1024 * 1024;
/// The host-event journal keeps the events whose sequence is within this many
/// of the newest stored one.
pub const HOST_EVENT_RING: u64 = 50_000;
/// The most commands a host service holds at once, queued and running together.
/// It is also the most turns a workspace queues.
pub const HOST_COMMAND_CAPACITY: usize = 64;
/// The number of undelivered events one event subscription holds.
pub const SUBSCRIBER_EVENT_CAPACITY: usize = 1024;
/// The wait before each redelivery attempt. The length is the number of
/// attempts in one retry cycle.
pub const DELIVERY_RETRY_DELAYS_MS: [u64; 8] = [100, 200, 400, 800, 1600, 3200, 5000, 5000];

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

/// The name and version that identify a capability in a catalog.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapabilityId {
    /// The capability's name, such as `notes.write`.
    pub name: String,
    /// The version of the capability's contract. A catalog looks up the exact
    /// pair.
    pub version: u32,
}

/// Which provider implements a capability, and which generation of it. A
/// proposal is refused `stale_provider_binding` when its descriptor's binding
/// is not one the workspace currently runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderBinding {
    /// The provider's name.
    pub provider_id: String,
    /// Changes when the provider is replaced, so descriptors of the old one go
    /// stale.
    pub generation: u64,
}

/// Which kind of [`CommandTarget`] a capability accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetKind {
    /// A resource inside a running application.
    Application,
    /// Something a named provider reaches.
    External,
    /// The host's own workspace.
    Workspace,
}

/// What an effect of this capability does. It chooses which [`ActionFacts`]
/// member an observed effect sets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EffectKind {
    /// Changes nothing, so no fact is set.
    Read,
    /// Changes application state. Sets `committed`.
    NativeMutation,
    /// Saves application state. Sets `saved`.
    NativeSave,
    /// Acts outside the application. Sets `externally_effected`.
    ExternalEffect,
}

/// What a capability declares about cancelling a running call. The
/// `cardo-agent` host does not act on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Cancellation {
    /// A running call cannot be cancelled.
    Unsupported,
    /// A running call can be asked to stop.
    Cooperative,
}

/// How a provider can later find out whether an uncertain effect happened. The
/// host only distinguishes `None` from the others.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconciliationKind {
    /// It cannot. An uncertain action stays uncertain.
    None,
    /// By inspecting the state the effect would have left.
    InspectPostcondition,
    /// By looking up a receipt stored with the effect.
    ReceiptLookup,
}

/// Everything the host needs to know about one capability.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapabilityDescriptor {
    /// The name and version callers propose.
    pub id: CapabilityId,
    /// An optional grouping for display. The host does not read it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    /// A short name for people.
    pub title: String,
    /// The schema of the input: a closed subset of JSON Schema.
    pub input_schema: Value,
    /// The schema of the provider's output, in the same subset.
    pub output_schema: Value,
    /// The kind of target a proposal must name.
    pub target_kind: TargetKind,
    /// What the effect does.
    pub effect_kind: EffectKind,
    /// The provider that implements it.
    pub provider: ProviderBinding,
    /// Whether a running call can be cancelled.
    pub cancellation: Cancellation,
    /// Whether an uncertain effect can be looked up later.
    pub reconciliation: ReconciliationKind,
    /// The largest accepted input, in bytes of JSON.
    pub max_input_bytes: u64,
    /// The largest accepted output, in bytes of JSON. The projector is given it
    /// as its limit.
    pub max_output_bytes: u64,
    /// How the delegated route holds this capability's authorization (§3.3a).
    /// Serial is the default and is not serialized, so a descriptor that does
    /// not set the field has the same bytes as one that never knew of it.
    #[serde(default, skip_serializing_if = "DelegatedDispatch::is_serial")]
    pub delegated_dispatch: DelegatedDispatch,
}

/// How many delegated calls of a capability may hold an authorization at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DelegatedDispatch {
    /// One at a time across the workspace. An action waits a bounded time for
    /// the slot and is then refused.
    #[default]
    Serial,
    /// Any number. Each action keeps its own one-use authorization.
    Concurrent,
}

impl DelegatedDispatch {
    /// Whether this is the default, `Serial`.
    pub fn is_serial(&self) -> bool {
        *self == Self::Serial
    }
}

/// The caller's own key for one tool call, recorded by the host at admission
/// from values the product adapter supplies. It is never read back from the
/// agent provider. `turn` is absent when the caller has no turn id; the
/// journal keys that case with an empty turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Correlation {
    /// The conversation the call belongs to.
    pub conversation: String,
    /// The turn the call belongs to, if the caller has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<String>,
    /// The call's own id within that conversation and turn.
    pub call: String,
}

/// What a proposal acts on. Its kind must match the capability's
/// [`TargetKind`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CommandTarget {
    /// A resource in a running application. Both strings must be non-empty.
    Application {
        /// The resource's id.
        resource_id: String,
        /// Which running instance of the application is meant.
        instance_token: String,
        /// The revision the caller last saw. The provider checks it; the host
        /// does not.
        expected_revision: u64,
    },
    /// Something a provider reaches. The locator must be non-empty.
    External {
        /// Must be the provider in the capability's descriptor.
        provider_id: String,
        /// Where the target is, in the provider's own terms.
        locator: String,
        /// The generation the caller last saw. The provider checks it; the host
        /// does not.
        observed_generation: Option<u64>,
    },
    /// The host's workspace.
    Workspace {
        /// Must be the workspace the host serves.
        workspace_id: WorkspaceId,
    },
}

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

/// One requested effect, before anything has been decided.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Proposal {
    /// Who is asking.
    pub caller: CallerContext,
    /// The capability to run.
    pub capability: CapabilityId,
    /// What it acts on.
    pub target: CommandTarget,
    /// The arguments, checked against the capability's input schema.
    pub input: Value,
}

/// An admitted request, as a provider receives it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BoundRequest {
    /// The action this request belongs to. A provider can key its receipt by
    /// it.
    pub action_id: ActionId,
    /// The proposal as it was made.
    pub proposal: Proposal,
    /// The arguments to use. Admission may have changed them.
    pub final_input: Value,
    /// The binding from the capability's descriptor.
    pub provider: ProviderBinding,
}

/// A note that admission acted on a proposal. The host adds it to the record's
/// rule observations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Intervention {
    /// What intervened, such as a policy name.
    pub source: String,
    /// Why.
    pub reason: String,
}

/// What admission decides about a proposal.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Decision {
    /// Run it.
    Proceed {
        /// The arguments to run with. They are checked against the schema
        /// again.
        final_input: Value,
        /// Why admission stepped in, if it did.
        intervention: Option<Intervention>,
    },
    /// Do not run it.
    Refuse {
        /// The reason, recorded and returned to the caller.
        refusal: Refusal,
    },
    /// Hold it until someone resumes it.
    Defer {
        /// Why it waits.
        reason: String,
    },
}

/// Why something was refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Refusal {
    /// A stable, machine-readable code.
    pub code: String,
    /// An explanation for a person.
    pub message: String,
    /// A task that owns the refusal. The `cardo-agent` host records `None`
    /// here, whatever admission supplied.
    pub owning_task: Option<String>,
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

/// What a provider reports after running an effect.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderOutcome {
    /// The output, checked against the capability's output schema.
    pub value: Value,
    /// The provider's own evidence, handed back to it when reconciling.
    pub receipt: Option<Value>,
    /// Whether the effect happened. If so the host records the fact for the
    /// capability's [`EffectKind`].
    pub effect_observed: bool,
}

/// The bounded result the recipient sees, made from a [`ProviderOutcome`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveredProjection {
    /// The result to show.
    pub value: Value,
    /// The full value's capture, if the projector named one.
    pub capture_id: Option<CaptureId>,
    /// Whether the projector shortened the value.
    pub truncated: bool,
}

/// A provider's answer to a cancel request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CancelReceipt {
    /// Whether the provider passed the request on.
    pub requested: bool,
    /// Whether the provider knows nothing was left behind.
    pub cleanup_proven: bool,
}

/// What is known about an uncertain effect.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reconciliation {
    /// `effect_confirmed` means it happened and moves the action on. The action
    /// stays uncertain on any other value.
    pub disposition: String,
    /// Supporting data. For `effect_confirmed` it must hold a
    /// [`ProviderOutcome`] under the key `outcome`.
    pub evidence: Option<Value>,
}

/// One admission check an action passed, or one decision made about it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleObservation {
    /// The check's place in the fixed order, from 1 to 7.
    pub order: u8,
    /// The check's name, or the source of an [`Intervention`].
    pub rule: String,
    /// What came of it, such as `proceed`, or the intervention's reason.
    pub disposition: String,
}

/// One attempt to deliver a result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryAttempt {
    /// The attempt's number, from 1.
    pub attempt: u8,
    /// When it was made, in Unix milliseconds.
    pub timestamp_ms: u64,
    /// The wait before it, for an attempt made by a retry cycle.
    pub scheduled_delay_ms: Option<u64>,
    /// Why it failed. `None` means it succeeded.
    pub error: Option<String>,
}

/// What is established about an action. Each fact is separate and none implies
/// another.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct ActionFacts {
    /// The final request passed every check.
    pub accepted: bool,
    /// A `NativeMutation` effect was observed.
    pub committed: bool,
    /// A `NativeSave` effect was observed.
    pub saved: bool,
    /// An `ExternalEffect` effect was observed.
    pub externally_effected: bool,
    /// The result was delivered.
    pub delivered: bool,
}

/// The identity of one payload in a record: what it was and where its bytes
/// went. Every payload has one, including those kept inline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PayloadFact {
    /// Which payload, from a fixed set the host names (for example
    /// `provider_output`). It is never supplied by a caller.
    pub field: String,
    /// The SHA-256 of the payload's JSON, in hex.
    pub sha256: String,
    /// The size of that JSON.
    pub original_bytes: u64,
    /// `inline`, `captured` or `omitted`.
    pub disposition: String,
    /// The capture that holds the bytes, when captured.
    pub capture_id: Option<CaptureId>,
    /// Why the bytes were not kept, when omitted.
    pub omission_reason: Option<String>,
}

/// The durable record of one action. In a record read back from the journal, a
/// payload over [`INLINE_PAYLOAD_LIMIT`] is replaced by a small marker object.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActionRecord {
    /// The action's id.
    pub action_id: ActionId,
    /// Starts at 1 and rises by one with each write.
    pub record_version: u64,
    /// The journal sequence of the latest write.
    pub sequence: u64,
    /// When the action was proposed, in Unix milliseconds.
    pub created_at_ms: u64,
    /// When it last changed, in Unix milliseconds.
    pub updated_at_ms: u64,
    /// Where the action is in its life.
    pub status: ActionStatus,
    /// The proposal as it was made.
    pub original_proposal: Proposal,
    /// The latest decision. A failed check is recorded as a refusal.
    pub decision: Option<Decision>,
    /// The checks passed and decisions made, in order.
    pub rule_observations: Vec<RuleObservation>,
    /// The admitted request, once dispatch is prepared.
    pub final_request: Option<BoundRequest>,
    /// What the provider reported, once known.
    pub provider_outcome: Option<ProviderOutcome>,
    /// The latest finding about an uncertain effect.
    pub reconciliation: Option<Reconciliation>,
    /// The result prepared for the recipient. Its presence does not mean it was
    /// delivered; see `status`.
    pub delivered_projection: Option<DeliveredProjection>,
    /// Every delivery attempt, oldest first.
    pub delivery_attempts: Vec<DeliveryAttempt>,
    /// Cancel receipts. The `cardo-agent` host does not add any.
    pub cancellation_observations: Vec<CancelReceipt>,
    /// Who holds a deferred action, or held it before it moved on.
    pub deferred_owner: Option<String>,
    /// What is established about the effect.
    pub facts: ActionFacts,
    /// The identity of each payload.
    #[serde(default)]
    pub payload_facts: Vec<PayloadFact>,
    /// The caller's key for this call. It is not serialized when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation: Option<Correlation>,
    /// The journal sequence of this record's `OutcomeKnown` append, once it
    /// has passed that state: what `delivered` must be presented with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome_sequence: Option<u64>,
}

/// One step of a record's own transition log (`ledger_history`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActionTransition {
    /// The record version this step wrote.
    pub record_version: u64,
    /// The status it moved to.
    pub status: ActionStatus,
    /// Its journal sequence.
    pub sequence: u64,
    /// When it happened, in Unix milliseconds.
    pub at_ms: u64,
}

/// Where a journal keeps its records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JournalDurability {
    /// In a file.
    File,
    /// In memory, because no file could be created. Records are lost when the
    /// host stops.
    Memory,
}

/// A journal file set aside and replaced since the host started: at start
/// (unopenable, or not the current format) or after a store error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoreReplacement {
    /// `action` or `host_event`.
    pub journal: String,
    /// Why: `format_v<N>`, `open_failed: …`, or the store error's code and
    /// message.
    pub reason: String,
    /// When, in Unix milliseconds.
    pub at_ms: u64,
    /// Where the old file now is. `None` when there was no file, it could not
    /// be moved, or the store was already in memory.
    pub set_aside: Option<String>,
    /// Where the replacement keeps its records.
    pub durability: JournalDurability,
}

/// How much of the journal one group of records takes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupUsage {
    /// The number of records.
    pub count: u64,
    /// Their estimated size.
    pub bytes: u64,
}

/// Records removed since start: by reason, and by the group they were in.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvictionCounts {
    /// Retired by age.
    pub age: u64,
    /// Evicted to free space.
    pub pressure: u64,
    /// Were `Refused` or `Delivered`.
    pub finished: u64,
    /// Were `DeliveryPending`.
    pub delivery_pending: u64,
    /// Were `Deferred`.
    pub deferred: u64,
    /// Were `OutcomeUncertain`.
    pub outcome_uncertain: u64,
}

/// One caller's share of the journal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CallerJournalStats {
    /// The caller's id.
    pub caller: String,
    /// Its records in flight.
    pub in_flight: GroupUsage,
    /// Its parked records.
    pub parked: GroupUsage,
    /// Its finished records.
    pub finished: GroupUsage,
    /// Actions it proposed in about the last hour, including those evicted
    /// since the host started.
    pub actions_last_hour: u64,
    /// Its records evicted under pressure since the host started.
    pub evicted_under_pressure: u64,
    /// When that last happened, in Unix milliseconds.
    pub last_pressure_eviction_at_ms: Option<u64>,
    /// When its oldest remaining record was created, in Unix milliseconds.
    pub oldest_retained_at_ms: Option<u64>,
}

/// What the journal holds and has done since the host started:
/// `HostExecutor::journal_stats`, and `journal.stats` on the effect wire.
///
/// Records fall into three groups: in flight (`Proposed`, `DispatchPrepared`,
/// `Running`, `OutcomeKnown`), parked (`Deferred`, `DeliveryPending`,
/// `OutcomeUncertain`) and finished (`Refused`, `Delivered`). Sizes per group
/// are estimates from each row's contents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JournalStats {
    /// Where the action journal is.
    pub durability: JournalDurability,
    /// Where the host-event journal is.
    pub event_durability: JournalDurability,
    /// Every journal file replaced since the host started, oldest first.
    pub replacements: Vec<StoreReplacement>,
    /// The size eviction works against.
    pub cap_bytes: u64,
    /// Bytes of the action journal in use, not counting free pages or the
    /// write-ahead log.
    pub used_bytes: u64,
    /// The action journal file's size, or 0 in memory.
    pub file_bytes: u64,
    /// Its write-ahead log's size, or 0 in memory.
    pub wal_bytes: u64,
    /// Records in flight.
    pub in_flight: u64,
    /// Records parked.
    pub parked: u64,
    /// Records finished.
    pub finished: u64,
    /// How long ago the oldest finished record last changed.
    pub oldest_finished_age_ms: Option<u64>,
    /// Records removed since the host started.
    pub evictions: EvictionCounts,
    /// Records that recovery could not settle.
    pub recovery_failures: u64,
    /// Host events that could not be written.
    pub event_writes_dropped: u64,
    /// One entry per caller with records, recent actions or evictions.
    pub callers: Vec<CallerJournalStats>,
}

/// Where an action is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionStatus {
    /// Recorded, not yet decided.
    Proposed,
    /// Not run. Final.
    Refused,
    /// Waiting for someone to resume it.
    Deferred,
    /// Admitted, and not yet started.
    DispatchPrepared,
    /// Started. From here the effect may have happened.
    Running,
    /// The outcome is recorded and its result is being prepared.
    OutcomeKnown,
    /// The effect may or may not have happened.
    OutcomeUncertain,
    /// The result is ready and its delivery is not confirmed.
    DeliveryPending,
    /// The result was delivered. Final.
    Delivered,
}

impl ActionStatus {
    /// Whether the status is final: `Refused` or `Delivered`.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Refused | Self::Delivered)
    }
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

/// The capabilities a host offers. The product implements it.
pub trait CapabilityCatalog: Send + Sync {
    /// Every capability offered. The `cardo-agent` host does not call it.
    fn list(&self) -> HostResult<Vec<CapabilityDescriptor>>;
    /// One capability by exact name and version. `None` refuses the proposal
    /// `unknown_capability`. The host asks again at each check, so a changed
    /// descriptor takes effect at once.
    fn get(&self, id: &CapabilityId) -> HostResult<Option<CapabilityDescriptor>>;
}
/// A bounded view of an application's state for a caller. The `cardo-agent`
/// host does not call it; it is a shared shape for products.
pub trait AppContext: Send + Sync {
    /// Observes the state, in at most `limit` bytes.
    fn capture(&self, caller: &CallerContext, limit: u64) -> HostResult<Observation>;
}
/// The product's policy. The host asks it only about proposals that already
/// passed the caller, schema, provider and target checks.
pub trait Admission: Send + Sync {
    /// Decides one proposal. `steering` is the workspace's current generation.
    /// An error refuses the proposal `rule_error`.
    fn decide(
        &self,
        proposal: &Proposal,
        descriptor: &CapabilityDescriptor,
        steering: SteeringGeneration,
    ) -> HostResult<Decision>;
}
/// Runs effects. The product implements it.
///
/// The host calls it from several threads at once, so every method takes
/// `&self`; a provider that needs mutable state synchronizes it itself. The
/// host journals before and after each call and never during it.
pub trait CapabilityProvider: Send + Sync {
    /// Runs the effect. An error is recorded as a known outcome with no
    /// observed effect, so return one only when the effect did not happen. A
    /// panic leaves the action `OutcomeUncertain`.
    fn execute(&self, request: BoundRequest) -> HostResult<ProviderOutcome>;
    /// Asks a running effect to stop. The `cardo-agent` host does not call it.
    fn cancel(&self, action_id: &ActionId) -> HostResult<CancelReceipt>;
    /// Finds out whether an uncertain effect happened, without running it
    /// again. `receipt` is the one recorded with the outcome, if any. See
    /// [`Reconciliation`] for the answer's form.
    fn reconcile(&self, action_id: &ActionId, receipt: Option<Value>)
    -> HostResult<Reconciliation>;
}
/// Turns a provider's output into the bounded result a recipient sees.
pub trait ResultProjector: Send + Sync {
    /// Projects one outcome. `limit` is the capability's `max_output_bytes`;
    /// the host does not check the projection against it.
    fn project(&self, outcome: ProviderOutcome, limit: u64) -> HostResult<DeliveredProjection>;
}
/// Where action records are kept. `cardo-agent` implements it as
/// `SqliteActionStore`.
pub trait ActionStore {
    /// Writes the next version of a record and returns it with its sequence. A
    /// write that skips a version or makes a disallowed transition is refused
    /// `invalid_transition`.
    fn append(&mut self, record: ActionRecord) -> HostResult<ActionRecord>;
    /// The latest version of a record, or `None` if the store does not hold it.
    fn inspect(&self, action_id: &ActionId) -> HostResult<Option<ActionRecord>>;
    /// Every record that is not `Refused` or `Delivered`.
    fn list_pending(&self) -> HostResult<Vec<ActionRecord>>;
    /// Settles the records a stopped host left behind, and returns those still
    /// pending.
    fn reopen(&mut self) -> HostResult<Vec<ActionRecord>>;
}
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

// --- Delegated execution (`docs/cardo-agent-v1.md` §3.3) ---
//
// On this route the caller makes the transport call itself (for example, an
// agent runtime calling an MCP server it is configured with) while the host
// keeps durable admission, the one-use authorization, completion
// acknowledgment, and recovery authority. Nothing here names a runtime's own
// identities; the caller maps them onto the neutral `CallerContext`.

/// One-use permission to perform exactly one delegated transport call.
///
/// `opaque_token` is correctness state, not a credential: it authorizes no
/// second call and grants no authority the record does not already carry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DispatchAuthorization {
    /// The action it authorizes.
    pub action_id: ActionId,
    /// The one-use token. Pass it back unchanged.
    pub opaque_token: String,
    /// The record's version when authorized. It must still be current at
    /// `consume`.
    pub record_version: u64,
    /// The provider binding that was authorized.
    pub provider: ProviderBinding,
}

/// Result of section 8 step 1 (`admit`) and step 2 (`readmit`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AdmissionOutcome {
    /// No transport call may occur. `action_id` is absent only when the
    /// refusal happened before an action could be allocated.
    Refused {
        /// The refused action.
        action_id: Option<ActionId>,
        /// Why.
        refusal: Refusal,
    },
    /// Held by the host. It holds no authorization and runs nothing.
    Deferred {
        /// The deferred action.
        action_id: ActionId,
        /// The version to resume it at.
        record_version: u64,
    },
    /// The call may go ahead once `consume` returns `Ready`.
    /// `DispatchPrepared` is durable, and a serial capability's action holds
    /// the workspace's one dispatch slot.
    Authorized {
        /// What to present to `consume` and `complete`.
        authorization: DispatchAuthorization,
    },
}

/// Result of section 8 step 3 (`consume`) at the final pre-call point.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ConsumeOutcome {
    /// The transport call MUST NOT happen.
    Refused {
        /// Why.
        refusal: Refusal,
    },
    /// The exact arguments the transport call must send.
    Ready {
        /// The arguments, as admission left them.
        final_input: Value,
    },
}

/// What the delegated transport call observed, unprojected.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DelegatedCallOutcome {
    /// The call returned. The outcome is known.
    Completed {
        /// What it returned.
        value: Value,
        /// Whether the tool reported an error, in which case no effect is
        /// recorded.
        is_error: bool,
    },
    /// The call did not return an answer. The action becomes
    /// `OutcomeUncertain`.
    TransportFailed {
        /// The caller's code for the failure.
        code: String,
        /// An explanation for a person.
        message: String,
    },
}

/// Durable completion acknowledgment. Section 8 step 5: only after this may the
/// caller expose the projection; the raw provider result never substitutes for
/// a missing ack.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JournalAck {
    /// The action.
    pub action_id: ActionId,
    /// The journal sequence of the append that recorded the outcome. Pass it to
    /// `delivered`.
    pub outcome_sequence: u64,
    /// The result to show the recipient.
    pub projection: DeliveredProjection,
}

/// Section 8 step 6. `NotDispatched` is only for a call known not to have
/// crossed `consume`; anything else is conservatively uncertain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AbandonReason {
    /// The call was never made. The action is refused.
    NotDispatched,
    /// The call may have been made. The action becomes `OutcomeUncertain`.
    DispatchUncertain,
}

/// Execution where the caller makes the call and the host authorizes and
/// records it. The order is `admit`, `consume`, the call itself, `complete`,
/// then `delivered`.
pub trait DelegatedExecution: Send + Sync {
    /// Step 1. Records the action and runs the fixed checks. It then refuses,
    /// defers, or returns a one-use authorization. A serial capability first
    /// waits a bounded time for the workspace's dispatch slot.
    fn admit(&self, proposal: Proposal) -> HostResult<AdmissionOutcome>;
    /// Step 2. Re-enters admission for a deferred action after
    /// its durable decision was changed (in `cardo-agent`, by
    /// `DelegatedExecutionHost::resume_deferred`). Every check runs again
    /// against the current fences.
    fn readmit(
        &self,
        action_id: &ActionId,
        expected_record_version: u64,
    ) -> HostResult<AdmissionOutcome>;
    /// Step 3. Repeats the pre-dispatch checks, spends the one-use token,
    /// marks `Running`, and returns the final arguments.
    fn consume(&self, authorization: &DispatchAuthorization) -> HostResult<ConsumeOutcome>;
    /// Step 5. Persists the outcome and the bounded projection, then releases
    /// the authorization.
    fn complete(
        &self,
        authorization: &DispatchAuthorization,
        outcome: DelegatedCallOutcome,
    ) -> HostResult<JournalAck>;
    /// Step 5. Records that the recipient acknowledged the projection.
    fn delivered(&self, action_id: &ActionId, outcome_sequence: u64) -> HostResult<ActionRecord>;
    /// Step 6. Settles an action whose caller will not complete it, for
    /// example after a cancel or a disconnect, and releases its
    /// authorization.
    fn abandon(&self, action_id: &ActionId, reason: AbandonReason) -> HostResult<ActionRecord>;
}

#[cfg(test)]
mod tests {
    use super::*;

    // The serialized form is a contract; the Rust type name is not part of it.
    #[test]
    fn delegated_call_outcome_serde_form_is_pinned() {
        let completed = DelegatedCallOutcome::Completed {
            value: serde_json::json!({"ok": 1}),
            is_error: false,
        };
        let failed = DelegatedCallOutcome::TransportFailed {
            code: "closed".into(),
            message: "gone".into(),
        };
        assert_eq!(
            serde_json::to_string(&completed).unwrap(),
            r#"{"kind":"completed","value":{"ok":1},"is_error":false}"#
        );
        assert_eq!(
            serde_json::to_string(&failed).unwrap(),
            r#"{"kind":"transport_failed","code":"closed","message":"gone"}"#
        );
    }

    // cardo-agent v1 §3.2/§3.3a: the optional fields are absent from the
    // serialized form of every value that does not use them, so descriptors
    // and records without them keep their exact bytes.
    #[test]
    fn optional_fields_serialize_only_when_used() {
        let descriptor = serde_json::json!({
            "id": {"name": "t", "version": 1}, "title": "t", "input_schema": {}, "output_schema": {},
            "target_kind": "workspace", "effect_kind": "read",
            "provider": {"provider_id": "p", "generation": 1}, "cancellation": "unsupported",
            "reconciliation": "none", "max_input_bytes": 1, "max_output_bytes": 1
        });
        let parsed: CapabilityDescriptor = serde_json::from_value(descriptor.clone()).unwrap();
        assert_eq!(parsed.delegated_dispatch, DelegatedDispatch::Serial);
        assert_eq!(serde_json::to_value(&parsed).unwrap(), descriptor);
        let concurrent = CapabilityDescriptor {
            delegated_dispatch: DelegatedDispatch::Concurrent,
            ..parsed
        };
        assert_eq!(
            serde_json::to_value(&concurrent).unwrap()["delegated_dispatch"],
            "concurrent"
        );

        let correlation = Correlation {
            conversation: "c".into(),
            turn: None,
            call: "k".into(),
        };
        assert_eq!(
            serde_json::to_string(&correlation).unwrap(),
            r#"{"conversation":"c","call":"k"}"#
        );
    }
}
