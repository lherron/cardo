//! Action history, storage limits and journal accounting.

use crate::{
    ActionId, BoundRequest, CancelReceipt, CaptureId, Decision, DeliveredProjection, HostResult,
    Proposal, ProviderOutcome, Reconciliation,
};
use serde::{Deserialize, Serialize};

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

/// The wait before each redelivery attempt. The length is the number of
/// attempts in one retry cycle.
pub const DELIVERY_RETRY_DELAYS_MS: [u64; 8] = [100, 200, 400, 800, 1600, 3200, 5000, 5000];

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

/// One admission check an action passed, or one decision made about it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleObservation {
    /// The check's place in the fixed order, from 1 to 7.
    pub order: u8,
    /// The check's name, or the source of an [`crate::Intervention`].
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
