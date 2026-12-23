//! Delegated execution (§3.3). The caller maps its identities to `CallerContext`
//! and makes the transport call. The host owns admission, one-use authorization,
//! durable acknowledgment and recovery.

use crate::{
    ActionId, ActionRecord, DeliveredProjection, HostResult, Proposal, ProviderBinding, Refusal,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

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
