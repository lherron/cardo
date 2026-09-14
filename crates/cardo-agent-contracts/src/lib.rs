//! Domain-neutral values and interfaces for the resident-agent host.
//!
//! This crate deliberately exposes no Codex, Arris, GUI, rendering, or
//! provider-implementation types.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;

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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Decision {
    Proceed { final_input: Value },
    Refuse { refusal: Refusal },
    Defer { reason: String },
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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActionRecord {
    pub action_id: ActionId,
    pub record_version: u64,
    pub status: ActionStatus,
    pub original_proposal: Proposal,
    pub final_request: Option<BoundRequest>,
    pub provider_outcome: Option<ProviderOutcome>,
    pub delivered_projection: Option<DeliveredProjection>,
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
#[serde(deny_unknown_fields)]
pub struct HostError {
    pub code: String,
    pub message: String,
}

pub type HostResult<T> = Result<T, HostError>;

pub trait CapabilityCatalog {
    fn list(&self) -> HostResult<Vec<CapabilityDescriptor>>;
    fn get(&self, id: &CapabilityId) -> HostResult<Option<CapabilityDescriptor>>;
}

pub trait DomainContext {
    fn capture(&self, caller: &CallerContext, limit: u64) -> HostResult<Observation>;
}

pub trait Admission {
    fn decide(
        &self,
        proposal: &Proposal,
        descriptor: &CapabilityDescriptor,
        steering: SteeringGeneration,
    ) -> HostResult<Decision>;
}

pub trait CapabilityProvider {
    fn execute(&mut self, request: BoundRequest) -> HostResult<ProviderOutcome>;
    fn cancel(&mut self, action_id: &ActionId) -> HostResult<CancelReceipt>;
    fn reconcile(
        &mut self,
        action_id: &ActionId,
        receipt: Option<Value>,
    ) -> HostResult<Reconciliation>;
}

pub trait ResultProjector {
    fn project(&self, outcome: ProviderOutcome, limit: u64) -> HostResult<DeliveredProjection>;
}

pub trait ActionStore {
    fn append(&mut self, record: ActionRecord) -> HostResult<ActionRecord>;
    fn inspect(&self, action_id: &ActionId) -> HostResult<Option<ActionRecord>>;
    fn list_pending(&self) -> HostResult<Vec<ActionRecord>>;
    fn reopen(&mut self) -> HostResult<Vec<ActionRecord>>;
}

pub trait HostControl {
    fn submit_turn(&mut self, request: TurnRequest) -> HostResult<TurnReceipt>;
    fn steer(&mut self, turn_id: &TurnId, input: Value) -> HostResult<SteeringGeneration>;
    fn stop(&mut self, turn_id: &TurnId) -> HostResult<TurnReceipt>;
    fn inspect(&self, turn_id: &TurnId) -> HostResult<TurnReceipt>;
    fn resume_deferred(
        &mut self,
        action_id: &ActionId,
        expected_record_version: u64,
    ) -> HostResult<ActionRecord>;
    fn retry_delivery(&mut self, action_id: &ActionId) -> HostResult<ActionRecord>;
}

pub trait RuntimeAdapter {
    fn start(&mut self) -> HostResult<ActorInstanceId>;
    fn start_or_resume_turn(&mut self, request: TurnRequest) -> HostResult<TurnReceipt>;
    fn interrupt(&mut self, turn_id: &TurnId) -> HostResult<()>;
    fn compact(&mut self, turn_id: &TurnId) -> HostResult<CaptureId>;
    fn shutdown(&mut self) -> HostResult<()>;
}
