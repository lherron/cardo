//! Product contracts for describing, admitting and executing a capability.

use crate::{ActionId, CallerContext, CaptureId, HostResult, SteeringGeneration, WorkspaceId};
use serde::{Deserialize, Serialize};
use serde_json::Value;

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

/// What an effect of this capability does. It chooses which [`crate::ActionFacts`]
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

/// The capabilities a host offers. The product implements it.
pub trait CapabilityCatalog: Send + Sync {
    /// Every capability offered. The `cardo-agent` host does not call it.
    fn list(&self) -> HostResult<Vec<CapabilityDescriptor>>;
    /// One capability by exact name and version. `None` refuses the proposal
    /// `unknown_capability`. The host asks again at each check, so a changed
    /// descriptor takes effect at once.
    fn get(&self, id: &CapabilityId) -> HostResult<Option<CapabilityDescriptor>>;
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
    /// A task that owns the refusal, when admission names one. The host's own
    /// refusals have none.
    pub owning_task: Option<String>,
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
