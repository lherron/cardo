//! App-neutral values and interfaces for the resident-agent host.
//!
//! This crate deliberately exposes no Codex, Arris, GUI, rendering, or
//! provider-implementation types.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;

pub const INLINE_PAYLOAD_LIMIT: u64 = 64 * 1024;
/// Where eviction starts (at 90% of it), not a bound on the file: in-flight
/// records are never evicted and nothing is refused for space.
pub const ACTION_JOURNAL_LIMIT: u64 = 1024 * 1024 * 1024;
/// The same cap for a journal that fell back to memory.
pub const MEMORY_JOURNAL_LIMIT: u64 = 64 * 1024 * 1024;
/// What one eviction pass frees at most, in one transaction.
pub const EVICTION_PASS_BYTES: u64 = 16 * 1024 * 1024;
/// A parked record is evicted or aged only after this long unchanged.
pub const PARKED_IDLE_MS: u64 = 60 * 60 * 1000;
/// A finished or `DeliveryPending` record is retired this long after its
/// last change.
pub const ACTION_RETENTION_MS: u64 = 7 * 24 * 60 * 60 * 1000;
/// A correlation's `conversation`, `turn` and `call` are each at most this
/// many bytes.
pub const CORRELATION_PART_LIMIT: usize = 1024;
pub const CAPTURE_LIMIT: u64 = 1024 * 1024;
pub const CAPTURE_TOTAL_LIMIT: u64 = 384 * 1024 * 1024;
/// The host-event journal keeps the newest this many events.
pub const HOST_EVENT_RING: u64 = 50_000;
pub const HOST_COMMAND_CAPACITY: usize = 64;
pub const SUBSCRIBER_EVENT_CAPACITY: usize = 1024;
pub const DELIVERY_RETRY_DELAYS_MS: [u64; 8] = [100, 200, 400, 800, 1600, 3200, 5000, 5000];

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
    ($name:ident, $prefix:literal) => {
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            pub const PREFIX: &'static str = $prefix;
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
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
    };
}

identity!(WorkspaceId, "workspace:");
identity!(ActorId, "actor:");
identity!(ActorInstanceId, "actor-instance:");
identity!(AssignmentId, "assignment:");
identity!(TurnId, "turn:");
identity!(CallerId, "caller:");
identity!(ActionId, "action:");
identity!(CallId, "call:");
identity!(CaptureId, "capture:");

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SteeringGeneration(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapabilityId {
    pub name: String,
    pub version: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderBinding {
    pub provider_id: String,
    pub generation: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetKind {
    Application,
    External,
    Workspace,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EffectKind {
    Read,
    NativeMutation,
    NativeSave,
    ExternalEffect,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Cancellation {
    Unsupported,
    Cooperative,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconciliationKind {
    None,
    InspectPostcondition,
    ReceiptLookup,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapabilityDescriptor {
    pub id: CapabilityId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    pub title: String,
    pub input_schema: Value,
    pub output_schema: Value,
    pub target_kind: TargetKind,
    pub effect_kind: EffectKind,
    pub provider: ProviderBinding,
    pub cancellation: Cancellation,
    pub reconciliation: ReconciliationKind,
    pub max_input_bytes: u64,
    pub max_output_bytes: u64,
    /// How the delegated route holds this capability's authorization (§3.3a).
    /// Serial is the default and is never serialized, so descriptors written
    /// before the field existed keep their exact bytes.
    #[serde(default, skip_serializing_if = "DelegatedDispatch::is_serial")]
    pub delegated_dispatch: DelegatedDispatch,
}

/// `serial`: one host-wide delegated slot with a bounded acquire wait.
/// `concurrent`: one-use authorization state kept per action, no shared slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DelegatedDispatch {
    #[default]
    Serial,
    Concurrent,
}

impl DelegatedDispatch {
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
    pub conversation: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<String>,
    pub call: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CommandTarget {
    Application {
        resource_id: String,
        instance_token: String,
        expected_revision: u64,
    },
    External {
        provider_id: String,
        locator: String,
        observed_generation: Option<u64>,
    },
    Workspace {
        workspace_id: WorkspaceId,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CallerContext {
    pub workspace_id: WorkspaceId,
    pub caller_id: CallerId,
    pub actor_id: Option<ActorId>,
    pub actor_instance_id: Option<ActorInstanceId>,
    pub assignment_id: Option<AssignmentId>,
    pub turn_id: Option<TurnId>,
    pub call_id: Option<CallId>,
    pub steering_generation: SteeringGeneration,
}

impl CallerContext {
    pub fn is_direct(&self) -> bool {
        self.actor_id.is_none()
            && self.actor_instance_id.is_none()
            && self.assignment_id.is_none()
            && self.turn_id.is_none()
            && self.call_id.is_none()
    }
    pub fn has_complete_resident_context(&self) -> bool {
        self.actor_id.is_some()
            && self.actor_instance_id.is_some()
            && self.assignment_id.is_some()
            && self.turn_id.is_some()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Proposal {
    pub caller: CallerContext,
    pub capability: CapabilityId,
    pub target: CommandTarget,
    pub input: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BoundRequest {
    pub action_id: ActionId,
    pub proposal: Proposal,
    pub final_input: Value,
    pub provider: ProviderBinding,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Intervention {
    pub source: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Decision {
    Proceed {
        final_input: Value,
        intervention: Option<Intervention>,
    },
    Refuse {
        refusal: Refusal,
    },
    Defer {
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Refusal {
    pub code: String,
    pub message: String,
    pub owning_task: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    pub value: Value,
    pub capture_id: Option<CaptureId>,
    pub truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderOutcome {
    pub value: Value,
    pub receipt: Option<Value>,
    pub effect_observed: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveredProjection {
    pub value: Value,
    pub capture_id: Option<CaptureId>,
    pub truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CancelReceipt {
    pub requested: bool,
    pub cleanup_proven: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reconciliation {
    pub disposition: String,
    pub evidence: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleObservation {
    pub order: u8,
    pub rule: String,
    pub disposition: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryAttempt {
    pub attempt: u8,
    pub timestamp_ms: u64,
    pub scheduled_delay_ms: Option<u64>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct ActionFacts {
    pub accepted: bool,
    pub committed: bool,
    pub saved: bool,
    pub externally_effected: bool,
    pub delivered: bool,
}

/// The durable identity of a payload that is too large to keep inline.  The
/// action record always keeps this small fact, even when the original bytes
/// are captured or deliberately omitted.  `field` is a closed host-owned
/// name (for example `provider_output`), never a caller-supplied path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PayloadFact {
    pub field: String,
    pub sha256: String,
    pub original_bytes: u64,
    pub disposition: String,
    pub capture_id: Option<CaptureId>,
    pub omission_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActionRecord {
    pub action_id: ActionId,
    pub record_version: u64,
    pub sequence: u64,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub status: ActionStatus,
    pub original_proposal: Proposal,
    pub decision: Option<Decision>,
    pub rule_observations: Vec<RuleObservation>,
    pub final_request: Option<BoundRequest>,
    pub provider_outcome: Option<ProviderOutcome>,
    pub reconciliation: Option<Reconciliation>,
    pub delivered_projection: Option<DeliveredProjection>,
    pub delivery_attempts: Vec<DeliveryAttempt>,
    pub cancellation_observations: Vec<CancelReceipt>,
    pub deferred_owner: Option<String>,
    pub facts: ActionFacts,
    #[serde(default)]
    pub payload_facts: Vec<PayloadFact>,
    /// Absent on records without a caller correlation, so their bytes are
    /// unchanged.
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
    pub record_version: u64,
    pub status: ActionStatus,
    pub sequence: u64,
    pub at_ms: u64,
}

/// Where a journal keeps its records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JournalDurability {
    File,
    Memory,
}

/// A journal file set aside and replaced since the host started: at start
/// (unopenable, or not the current format) or after a store error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoreReplacement {
    /// `action` or `host_event`.
    pub journal: String,
    pub reason: String,
    pub at_ms: u64,
    /// Where the old file now is; `None` when it could not be moved or the
    /// store was already in memory.
    pub set_aside: Option<String>,
    pub durability: JournalDurability,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupUsage {
    pub count: u64,
    pub bytes: u64,
}

/// Records removed since start: by reason, and by the group they were in.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvictionCounts {
    pub age: u64,
    pub pressure: u64,
    pub finished: u64,
    pub delivery_pending: u64,
    pub deferred: u64,
    pub outcome_uncertain: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CallerJournalStats {
    pub caller: String,
    pub in_flight: GroupUsage,
    pub parked: GroupUsage,
    pub finished: GroupUsage,
    pub actions_last_hour: u64,
    pub evicted_under_pressure: u64,
    pub last_pressure_eviction_at_ms: Option<u64>,
    pub oldest_retained_at_ms: Option<u64>,
}

/// `HostExecutor::journal_stats` and `journal.stats` on the effect wire.
/// Record groups: in flight (`Proposed`, `DispatchPrepared`, `Running`,
/// `OutcomeKnown`), parked (`Deferred`, `DeliveryPending`,
/// `OutcomeUncertain`), finished (`Refused`, `Delivered`). Bytes are the
/// stored row's payload bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JournalStats {
    pub durability: JournalDurability,
    pub event_durability: JournalDurability,
    pub replacements: Vec<StoreReplacement>,
    pub cap_bytes: u64,
    pub used_bytes: u64,
    pub file_bytes: u64,
    pub wal_bytes: u64,
    pub in_flight: u64,
    pub parked: u64,
    pub finished: u64,
    pub oldest_finished_age_ms: Option<u64>,
    pub evictions: EvictionCounts,
    pub recovery_failures: u64,
    pub event_writes_dropped: u64,
    pub callers: Vec<CallerJournalStats>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionStatus {
    Proposed,
    Refused,
    Deferred,
    DispatchPrepared,
    Running,
    OutcomeKnown,
    OutcomeUncertain,
    DeliveryPending,
    Delivered,
}

impl ActionStatus {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Refused | Self::Delivered)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnRequest {
    pub workspace_id: WorkspaceId,
    pub assignment_id: AssignmentId,
    pub input: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnReceipt {
    pub turn_id: TurnId,
    pub state: TurnState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnState {
    Queued,
    Running,
    Waiting,
    Interrupted,
    Finished,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event_kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum HostEvent {
    Action {
        sequence: u64,
        action_id: ActionId,
        status: ActionStatus,
    },
    Terminal {
        sequence: u64,
        name: String,
    },
    Progress {
        sequence: u64,
        value: String,
    },
    Gap {
        first_sequence: u64,
        last_sequence: u64,
        class: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostError {
    pub code: String,
    pub message: String,
}

impl HostError {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
}

pub type HostResult<T> = Result<T, HostError>;

pub trait CapabilityCatalog: Send + Sync {
    fn list(&self) -> HostResult<Vec<CapabilityDescriptor>>;
    fn get(&self, id: &CapabilityId) -> HostResult<Option<CapabilityDescriptor>>;
}
pub trait AppContext: Send + Sync {
    fn capture(&self, caller: &CallerContext, limit: u64) -> HostResult<Observation>;
}
pub trait Admission: Send + Sync {
    fn decide(
        &self,
        proposal: &Proposal,
        descriptor: &CapabilityDescriptor,
        steering: SteeringGeneration,
    ) -> HostResult<Decision>;
}
/// A provider runs on the host's executor boundary: independent actions may
/// execute on different worker threads while the dispatch thread stays free
/// for admission, control, and completion. Every method therefore takes
/// `&self`; a provider that needs mutable state keeps it behind its own
/// interior synchronization. The host remains the single journal writer: it
/// records admission and resolution around the provider call, never inside it.
pub trait CapabilityProvider: Send + Sync {
    fn execute(&self, request: BoundRequest) -> HostResult<ProviderOutcome>;
    fn cancel(&self, action_id: &ActionId) -> HostResult<CancelReceipt>;
    fn reconcile(&self, action_id: &ActionId, receipt: Option<Value>)
    -> HostResult<Reconciliation>;
}
pub trait ResultProjector: Send + Sync {
    fn project(&self, outcome: ProviderOutcome, limit: u64) -> HostResult<DeliveredProjection>;
}
pub trait ActionStore {
    fn append(&mut self, record: ActionRecord) -> HostResult<ActionRecord>;
    fn inspect(&self, action_id: &ActionId) -> HostResult<Option<ActionRecord>>;
    fn list_pending(&self) -> HostResult<Vec<ActionRecord>>;
    fn reopen(&mut self) -> HostResult<Vec<ActionRecord>>;
}
/// Control operations take `&self` for the same executor-boundary reason as
/// the provider trait: a held provider must never block admission, steering,
/// inspection, or redelivery behind an exclusive borrow.
pub trait HostControl {
    fn submit_turn(&self, request: TurnRequest) -> HostResult<TurnReceipt>;
    fn transition_turn(&self, turn_id: &TurnId, state: TurnState) -> HostResult<TurnReceipt>;
    fn steer(&self, turn_id: &TurnId, input: Value) -> HostResult<SteeringGeneration>;
    fn stop(&self, turn_id: &TurnId) -> HostResult<TurnReceipt>;
    fn inspect(&self, turn_id: &TurnId) -> HostResult<TurnReceipt>;
    fn resume_deferred(
        &self,
        action_id: &ActionId,
        expected_record_version: u64,
    ) -> HostResult<ActionRecord>;
    fn retry_delivery(&self, action_id: &ActionId) -> HostResult<ActionRecord>;
}

// --- Delegated execution (contract section 8) ---
//
// Delegated execution is the single route where the runtime adapter keeps its
// own transport call (today, configured MCP) while the host keeps durable
// admission, the serial dispatch slot, completion acknowledgment, and recovery
// authority. Nothing here names a runtime protocol identity; the adapter maps
// its own thread/turn/call row onto the neutral `CallerContext`.

/// One-use permission to perform exactly one delegated transport call.
///
/// `opaque_token` is correctness state, not a credential: it authorizes no
/// second call and grants no authority the record does not already carry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DispatchAuthorization {
    pub action_id: ActionId,
    pub opaque_token: String,
    pub record_version: u64,
    pub provider: ProviderBinding,
}

/// Result of section 8 step 1 (`admit`) and step 2 (`readmit`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AdmissionOutcome {
    /// No transport call may occur. `action_id` is absent only when the
    /// refusal happened before an action could be allocated.
    Refused {
        action_id: Option<ActionId>,
        refusal: Refusal,
    },
    /// Host-owned deferral. It owns no dispatch slot and invokes no provider.
    Deferred {
        action_id: ActionId,
        record_version: u64,
    },
    /// The action holds the single serial dispatch slot and `DispatchPrepared`
    /// is durable.
    Authorized {
        authorization: DispatchAuthorization,
    },
}

/// Result of section 8 step 3 (`consume`) at the final pre-call point.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ConsumeOutcome {
    /// The transport call MUST NOT happen.
    Refused { refusal: Refusal },
    /// The exact arguments the transport call must send.
    Ready { final_input: Value },
}

/// What the delegated transport call observed, unprojected.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DelegatedCallOutcome {
    Completed { value: Value, is_error: bool },
    TransportFailed { code: String, message: String },
}

/// Durable completion acknowledgment. Section 8 step 5: only after this may the
/// adapter expose the projection; the raw provider result never substitutes for
/// a missing ack.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JournalAck {
    pub action_id: ActionId,
    pub outcome_sequence: u64,
    pub projection: DeliveredProjection,
}

/// Section 8 step 6. `NotDispatched` is only for a call known not to have
/// crossed `consume`; anything else is conservatively uncertain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AbandonReason {
    NotDispatched,
    DispatchUncertain,
}

pub trait DelegatedExecution: Send + Sync {
    /// Step 1. Allocates and persists the action, runs the fixed rule order,
    /// and either refuses, defers without a slot, or returns a one-use
    /// authorization holding the serial dispatch slot.
    fn admit(&self, proposal: Proposal) -> HostResult<AdmissionOutcome>;
    /// Step 2. Re-enters admission for a deferred action after
    /// `HostControl::resume_deferred` changed its durable decision; every final
    /// check runs again against freshly captured fences.
    fn readmit(
        &self,
        action_id: &ActionId,
        expected_record_version: u64,
    ) -> HostResult<AdmissionOutcome>;
    /// Step 3. Atomically spends the one-use token, repeats the pre-dispatch
    /// fences, marks `Running`, and returns the final arguments.
    fn consume(&self, authorization: &DispatchAuthorization) -> HostResult<ConsumeOutcome>;
    /// Step 5. Persists the outcome and the bounded projection, then releases
    /// the serial dispatch slot.
    fn complete(
        &self,
        authorization: &DispatchAuthorization,
        outcome: DelegatedCallOutcome,
    ) -> HostResult<JournalAck>;
    /// Step 5. Records that the projection entered the model continuation.
    fn delivered(&self, action_id: &ActionId, outcome_sequence: u64) -> HostResult<ActionRecord>;
    /// Step 6. Conservative release for cancel, disconnect, or a dropped guard.
    fn abandon(&self, action_id: &ActionId, reason: AbandonReason) -> HostResult<ActionRecord>;
}

#[cfg(test)]
mod tests {
    use super::*;

    // Pins the serialized form DelegatedCallOutcome had as ConfiguredCallOutcome
    // before the harvest rename (T-09923): the type name never reaches the wire.
    #[test]
    fn delegated_call_outcome_serde_form_is_unchanged_by_rename() {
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

    // cardo-agent v1 §3.2/§3.3a: the B1 fields are absent from the serialized
    // form of every value that does not use them, so descriptors and journal
    // records written before B1 keep their exact bytes.
    #[test]
    fn b1_fields_serialize_only_when_used() {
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
