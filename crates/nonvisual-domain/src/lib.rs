//! The neutral nonvisual domain: records, registry, codec, profile,
//! validators, provider backend, execution adapter and the domain-owned
//! operation binding contract (readiness amendment §3.2).
//!
//! A second consumer instantiates the shared neutral execution service.
//! Records stay opaque product values outside this crate; inside,
//! the closed codec admits them and the native providers compute over them.
//! Generations, scheduling, cancellation, late-result suppression and
//! retention are the shared service's; this crate owns the six-family
//! registry, the profile, the validators, the native backend and the
//! domain adapter.

pub mod binding;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use cardo_core::schema::{
    ArraySchema, EnumSchema, JsonSchema, NumberSchema, ObjectSchema, StringSchema,
};
use cardo_core::{
    CandidateState, CandidateView, ChangeSet, Context, DomainModel, EditContext,
    EditKindDeclaration, ErrorDeclaration, NamedSchema, NodeTypeDeclaration, OperationDeclaration,
    PortDeclaration, ProviderDeclarations, Refusal, Registry, Reparented, Schema,
};
use cardo_execution::error::ExecutionError;
use cardo_execution::identity::{ProjectionVocabulary, PublicIdentity};
use cardo_execution::service::ExecutionDomain;
use cardo_execution::worker::{ColdActivation, ReplacementReport, TransferBytes, WorkerBackend};
use serde_json::{Map, Value, json};

/// Closed record families. A record outside these is refused by the codec,
/// never repaired into one.
pub const RECORD_FAMILIES: &[&str] = &["metric", "ledger", "signal", "memo"];

/// One nonvisual record: a family plus an opaque JSON value.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct NonvisualRecord {
    pub id: String,
    pub family: String,
    pub value: Value,
}

/// Closed edit kinds over nonvisual state.
#[derive(Clone, Debug, PartialEq)]
pub enum NonvisualEdit {
    Upsert {
        id: String,
        family: String,
        value: Value,
    },
    Remove {
        id: String,
    },
}

/// Nonvisual authored state: records by id.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct NonvisualState {
    pub records: BTreeMap<String, NonvisualRecord>,
}

/// The core domain model. Records carry families the codec already closed;
/// the candidate validator refuses unknown families and unknown record ids
/// on remove.
#[derive(Clone, Debug, Default)]
pub struct NonvisualModel;

impl DomainModel for NonvisualModel {
    type Record = NonvisualRecord;
    type State = NonvisualState;
    type Edit = NonvisualEdit;

    fn record_fields() -> &'static [&'static str] {
        &["id", "family", "value"]
    }

    fn decode_record(fields: &Map<String, Value>) -> Result<Self::Record, Refusal> {
        decode_record(fields)
    }

    fn reparent(
        _state: &mut Self::State,
        _node_id: &str,
        _parent: Option<&str>,
        _next_revision: u64,
    ) -> Result<Reparented, Refusal> {
        Err(Refusal::invalid(
            "reparent_unsupported",
            "nonvisual records have no parent links",
        ))
    }

    fn node_families() -> &'static [&'static str] {
        RECORD_FAMILIES
    }

    fn decode_edit(kind: &str, wire: &Value) -> Result<Option<Self::Edit>, Refusal> {
        match kind {
            "nonvisual.upsert" => {
                let id = wire
                    .get("id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| Refusal::invalid("edit_rejected", "upsert needs a string id"))?;
                let family = wire.get("family").and_then(Value::as_str).ok_or_else(|| {
                    Refusal::invalid("edit_rejected", "upsert needs a string family")
                })?;
                if !RECORD_FAMILIES.contains(&family) {
                    return Err(Refusal::invalid(
                        "edit_rejected",
                        format!("unknown record family {family:?}"),
                    ));
                }
                Ok(Some(NonvisualEdit::Upsert {
                    id: id.into(),
                    family: family.into(),
                    value: wire.get("value").cloned().unwrap_or(Value::Null),
                }))
            }
            "nonvisual.remove" => {
                let id = wire
                    .get("id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| Refusal::invalid("edit_rejected", "remove needs a string id"))?;
                Ok(Some(NonvisualEdit::Remove { id: id.into() }))
            }
            _ => Ok(None),
        }
    }

    fn apply_edit(
        _registry: &Context,
        candidate: &mut CandidateState<Self>,
        edit: &Self::Edit,
        context: &mut EditContext,
    ) -> Result<(), Refusal> {
        match edit {
            NonvisualEdit::Upsert { id, family, value } => {
                candidate.domain.records.insert(
                    id.clone(),
                    NonvisualRecord {
                        id: id.clone(),
                        family: family.clone(),
                        value: value.clone(),
                    },
                );
                context.changes.touched("record", id.clone());
            }
            NonvisualEdit::Remove { id } => {
                candidate.domain.records.remove(id).ok_or_else(|| {
                    Refusal::invalid("edit_rejected", format!("unknown record {id:?}"))
                })?;
                context.changes.deleted("record", id.clone());
            }
        }
        Ok(())
    }

    fn validate_candidate(
        _registry: &Context,
        _view: CandidateView<'_, Self>,
        _changes: &ChangeSet,
    ) -> Result<(), Refusal> {
        Ok(())
    }
}
/// Closed codec: JSON record admission. Unknown families and missing ids are
/// refused, never repaired.
pub fn decode_record(fields: &Map<String, Value>) -> Result<NonvisualRecord, Refusal> {
    let id = fields
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| Refusal::invalid("edit_rejected", "record needs a string id"))?;
    let family = fields
        .get("family")
        .and_then(Value::as_str)
        .ok_or_else(|| Refusal::invalid("edit_rejected", "record needs a string family"))?;
    if !RECORD_FAMILIES.contains(&family) {
        return Err(Refusal::invalid(
            "edit_rejected",
            format!("unknown record family {family:?}"),
        ));
    }
    Ok(NonvisualRecord {
        id: id.into(),
        family: family.into(),
        value: fields.get("value").cloned().unwrap_or(Value::Null),
    })
}

pub fn encode_record(record: &NonvisualRecord) -> Value {
    json!({"id": record.id, "family": record.family, "value": record.value})
}

/// The product profile: which families one resident context serves, plus
/// resource roots the product composition supplies. The domain never reads
/// disk; loading a profile file is product composition.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct NonvisualProfile {
    pub name: String,
    pub families: Vec<String>,
    pub resource_roots: Vec<String>,
}

impl NonvisualProfile {
    pub fn default_profile() -> Self {
        NonvisualProfile {
            name: "nonvisual-default".into(),
            families: RECORD_FAMILIES
                .iter()
                .map(|family| family.to_string())
                .collect(),
            resource_roots: Vec::new(),
        }
    }

    pub fn validate(&self) -> Result<(), Refusal> {
        if self.name.is_empty() {
            return Err(Refusal::invalid("edit_rejected", "a profile needs a name"));
        }
        if self.families.is_empty() {
            return Err(Refusal::invalid(
                "edit_rejected",
                "a profile serves at least one family",
            ));
        }
        for family in &self.families {
            if !RECORD_FAMILIES.contains(&family.as_str()) {
                return Err(Refusal::invalid(
                    "edit_rejected",
                    format!("unknown record family {family:?}"),
                ));
            }
        }
        Ok(())
    }
}

/// A resource manifest entry: a named file the product composition makes
/// available to providers. Declared here, resolved by the product.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct NonvisualResource {
    pub name: String,
    pub path: String,
    pub sha256: Option<String>,
}

/// Validators over admitted values. Each returns the violation, never a
/// repair.
pub fn validate_record(value: &Value) -> Result<(), Refusal> {
    let fields = value
        .as_object()
        .ok_or_else(|| Refusal::invalid("edit_rejected", "a record is a JSON object"))?;
    decode_record(fields).map(|_| ())
}

pub fn validate_port(name: &str, value: &Value) -> Result<(), Refusal> {
    match name {
        // Canonical product ports (ruling C-24193(b)): record_id/family/value
        // supersede the older vocabulary for this product. The older names
        // stay accepted so existing compositions keep validating.
        "record_id" => {
            if value.is_string() {
                Ok(())
            } else {
                Err(Refusal::invalid(
                    "edit_rejected",
                    "the record_id port carries a string",
                ))
            }
        }
        "value" => Ok(()),
        "records" => {
            if value.is_array() {
                Ok(())
            } else {
                Err(Refusal::invalid(
                    "edit_rejected",
                    "the records port carries an array",
                ))
            }
        }
        "family" => {
            let family = value.as_str().ok_or_else(|| {
                Refusal::invalid("edit_rejected", "the family port carries a string")
            })?;
            if RECORD_FAMILIES.contains(&family) {
                Ok(())
            } else {
                Err(Refusal::invalid(
                    "edit_rejected",
                    format!("unknown record family {family:?}"),
                ))
            }
        }
        "count" => {
            if value.is_u64() {
                Ok(())
            } else {
                Err(Refusal::invalid(
                    "edit_rejected",
                    "the count port carries a u64",
                ))
            }
        }
        _ => Err(Refusal::invalid(
            "edit_rejected",
            format!("unknown port {name:?}"),
        )),
    }
}

pub fn validate_result(name: &str, value: &Value) -> Result<(), Refusal> {
    match name {
        "summary" => {
            if value.get("total").and_then(Value::as_u64).is_some()
                && value.get("by_family").and_then(Value::as_object).is_some()
            {
                Ok(())
            } else {
                Err(Refusal::invalid(
                    "edit_rejected",
                    "a summary carries a total and a by_family map",
                ))
            }
        }
        "projection" => {
            if value.is_array() {
                Ok(())
            } else {
                Err(Refusal::invalid(
                    "edit_rejected",
                    "a projection carries an array",
                ))
            }
        }
        "validation" => {
            if value.get("valid").and_then(Value::as_bool).is_some() {
                Ok(())
            } else {
                Err(Refusal::invalid(
                    "edit_rejected",
                    "a validation carries a valid flag",
                ))
            }
        }
        _ => Err(Refusal::invalid(
            "edit_rejected",
            format!("unknown result {name:?}"),
        )),
    }
}

pub fn validate_edit_kind(name: &str) -> Result<(), Refusal> {
    match name {
        "nonvisual.upsert" | "nonvisual.remove" => Ok(()),
        _ => Err(Refusal::invalid(
            "edit_rejected",
            format!("unknown edit kind {name:?}"),
        )),
    }
}

/// The nonvisual provider's declarations: one node type per record family,
/// its edit kinds, ports, errors, operations and its `result` family.
/// Record values are opaque, so they are declared `json`.
pub fn contribution() -> ProviderDeclarations {
    let object = |fields: Vec<(&'static str, Schema)>, required: &[&str]| {
        Schema::Object(ObjectSchema {
            fields: fields
                .into_iter()
                .map(|(name, schema)| (name.to_string(), schema))
                .collect(),
            required: required.iter().map(|name| name.to_string()).collect(),
        })
    };
    let json = || Schema::Json(JsonSchema::default());
    let id = || {
        Schema::String(StringSchema {
            nonblank: true,
            ..StringSchema::default()
        })
    };
    let family = || {
        Schema::Enum(EnumSchema {
            values: RECORD_FAMILIES.iter().map(|f| f.to_string()).collect(),
        })
    };
    let count = || {
        Schema::Integer(NumberSchema {
            minimum: Some(0.0),
            ..NumberSchema::default()
        })
    };
    let named = |name: &str, schema: Schema| NamedSchema {
        name: name.into(),
        schema,
    };
    let mut declarations = ProviderDeclarations::new("nonvisual", env!("CARGO_PKG_VERSION"));
    declarations.node_types = RECORD_FAMILIES
        .iter()
        .map(|name| NodeTypeDeclaration {
            name: (*name).into(),
            schema_version: 1,
            family: None,
            payload: object(vec![("value", json())], &[]),
            capabilities: Vec::new(),
            ports: BTreeMap::new(),
            parents: BTreeMap::new(),
            root: true,
        })
        .collect();
    declarations.edit_kinds = vec![
        EditKindDeclaration {
            name: "nonvisual.upsert".into(),
            schema: object(
                vec![("id", id()), ("family", family()), ("value", json())],
                &["id", "family"],
            ),
        },
        EditKindDeclaration {
            name: "nonvisual.remove".into(),
            schema: object(vec![("id", id())], &["id"]),
        },
    ];
    declarations.ports = [
        ("record_id", id()),
        ("value", json()),
        (
            "records",
            Schema::Array(ArraySchema {
                items: Box::new(json()),
                max_length: None,
            }),
        ),
        ("family", family()),
        ("count", count()),
    ]
    .into_iter()
    .map(|(name, schema)| PortDeclaration {
        name: name.into(),
        schema,
    })
    .collect();
    declarations.errors = [
        ("nonvisual.provider_failed", "a native provider call failed"),
        (
            "nonvisual.admission_failed",
            "a provider response missed its submit-time ports",
        ),
    ]
    .iter()
    .map(|(code, description)| ErrorDeclaration {
        code: (*code).into(),
        description: (*description).into(),
    })
    .collect();
    // Names come from the binding table so the two cannot drift. Its request
    // and result schemas are JSON Schema (with unions v1 cannot state); they
    // move onto the content model with operation binding (T-08885).
    declarations.operations = binding::table()
        .iter()
        .map(|binding| OperationDeclaration {
            name: binding.declaration.name.into(),
            input: json(),
            output: json(),
        })
        .collect();
    declarations.families.insert(
        "result".into(),
        vec![
            named(
                "summary",
                object(
                    vec![("total", count()), ("by_family", json())],
                    &["total", "by_family"],
                ),
            ),
            named(
                "projection",
                Schema::Array(ArraySchema {
                    items: Box::new(json()),
                    max_length: None,
                }),
            ),
            named(
                "validation",
                object(
                    vec![
                        ("valid", Schema::Boolean(Default::default())),
                        ("violations", json()),
                    ],
                    &["valid"],
                ),
            ),
        ],
    );
    declarations
}

/// A Registry with the nonvisual provider enabled.
pub fn registry() -> Result<Registry, Refusal> {
    let mut registry = Registry::new();
    registry.enable(contribution())?;
    Ok(registry)
}

/// The nonvisual record vocabulary for identity projection.
pub const NONVISUAL_VOCABULARY: ProjectionVocabulary = ProjectionVocabulary {
    direct_keys: &["record_id"],
    reader_key: "read_by",
    reader_ref_key: "read_by_ref",
    producer_key: "producer_record_id",
    producer_ref_key: "producer_ref",
    transport_key: "transport_id",
    member_key: "member_ref",
    identity_kind_key: "identity_kind",
    identity_kind_label: "nonvisual_member",
    identities_key: "nonvisual_member_identities",
    object_key: "record_id",
    reference_kind: "reference",
    reference_target_key: "target_record_id",
    result_kind: "result",
};

pub fn identity_entry(
    private_id: &str,
    transport_id: String,
    record_id: &str,
) -> (String, PublicIdentity) {
    (
        private_id.to_string(),
        PublicIdentity {
            evaluation_id: private_id.to_string(),
            transport_id,
            member: json!({"record_id": record_id}),
        },
    )
}

/// The submit-time bundle: which provider family runs and which ports the
/// response must carry. Admission is atomic: every expected port present or
/// the whole job fails.
#[derive(Debug, Clone)]
pub struct NonvisualSubmission {
    pub family: String,
    pub operation: String,
    pub expected_ports: Vec<String>,
}

/// The neutral provider backend: native six-family providers behind the
/// worker boundary. Real dispatch over real provider functions, a real
/// generation counter re-discovered on replace, honest pid-less abort.
pub struct NonvisualBackend {
    generation: Arc<AtomicU64>,
    local_generation: u64,
    calls: u64,
    last_transfer: TransferBytes,
}

impl NonvisualBackend {
    pub fn new(generation: Arc<AtomicU64>) -> Self {
        let local_generation = generation.load(Ordering::SeqCst);
        NonvisualBackend {
            generation,
            local_generation,
            calls: 0,
            last_transfer: TransferBytes::default(),
        }
    }

    /// The provider generation actually serving. The product reads this for
    /// submit-time bindings; replace bumps the shared counter.
    pub fn provider_generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    fn evaluate(&mut self, args: &Value) -> Result<Value, ExecutionError> {
        let operation = args
            .get("operation")
            .and_then(Value::as_str)
            .unwrap_or("nonvisual.summarize");
        let inputs = args
            .get("inputs")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        match operation {
            "nonvisual.summarize" => Ok(summarize(&inputs)),
            "nonvisual.project" => {
                let ports = args
                    .get("ports")
                    .and_then(Value::as_array)
                    .map(|ports| ports.iter().filter_map(Value::as_str).collect::<Vec<_>>())
                    .unwrap_or_default();
                project(&inputs, &ports)
            }
            "nonvisual.validate" => Ok(validate_inputs(&inputs)),
            _ => Err(ExecutionError::with_details(
                "nonvisual.provider_failed",
                format!("unknown nonvisual operation {operation:?}"),
                json!({"operation": operation}),
            )),
        }
    }
}

/// Real fold: counts records by family over admitted inputs.
fn summarize(inputs: &[Value]) -> Value {
    let mut by_family: BTreeMap<String, u64> = BTreeMap::new();
    for input in inputs {
        if let Some(family) = input.get("family").and_then(Value::as_str) {
            *by_family.entry(family.to_string()).or_default() += 1;
        }
    }
    let total: u64 = by_family.values().sum();
    json!({"summary": {"total": total, "by_family": by_family}})
}

/// Real projection: keeps exactly the listed ports on every input. An
/// unknown port is a provider failure, not a silent drop.
fn project(inputs: &[Value], ports: &[&str]) -> Result<Value, ExecutionError> {
    const KNOWN: &[&str] = &["record_id", "family", "value"];
    for port in ports {
        if !KNOWN.contains(port) {
            return Err(ExecutionError::with_details(
                "nonvisual.provider_failed",
                format!("unknown projection port {port:?}"),
                json!({"port": port, "known": KNOWN}),
            ));
        }
    }
    let projected: Vec<Value> = inputs
        .iter()
        .map(|input| {
            let mut kept = Map::new();
            for port in ports {
                if let Some(value) = input.get(*port) {
                    kept.insert((*port).into(), value.clone());
                }
            }
            Value::Object(kept)
        })
        .collect();
    Ok(json!({"projection": projected}))
}

/// Real validation: every input must be an admissible record.
fn validate_inputs(inputs: &[Value]) -> Value {
    let mut violations = Vec::new();
    for (index, input) in inputs.iter().enumerate() {
        let refused = match input.as_object() {
            Some(fields) => decode_record(fields).is_err(),
            None => true,
        };
        if refused {
            violations.push(json!({"index": index, "reason": "record_refused"}));
        }
    }
    json!({"validation": {"valid": violations.is_empty(), "violations": violations}})
}

impl WorkerBackend for NonvisualBackend {
    fn label(&self) -> &'static str {
        "nonvisual"
    }

    fn call(&mut self, op: &str, args: Value) -> Result<Value, ExecutionError> {
        self.calls += 1;
        let request_bytes = args.to_string().len();
        let answer = match op {
            "nonvisual.evaluate" => self.evaluate(&args),
            "nonvisual.describe" => Ok(json!({
                "label": "nonvisual",
                "provider_generation": self.provider_generation(),
                "families": RECORD_FAMILIES,
                "calls": self.calls,
            })),
            _ => Err(ExecutionError::with_details(
                "nonvisual.provider_failed",
                format!("the nonvisual backend serves no operation {op:?}"),
                json!({"op": op}),
            )),
        };
        let response_bytes = answer
            .as_ref()
            .map(|value| value.to_string().len())
            .unwrap_or(0);
        self.last_transfer = TransferBytes {
            request_bytes,
            response_bytes,
        };
        answer
    }

    fn abort_pid(&self) -> Option<u32> {
        // In-process providers cannot be killed from outside the call. The
        // late-result rule covers a cancelled execution honestly instead.
        None
    }

    fn replace(&mut self, _dirs: &[PathBuf]) -> Result<ReplacementReport, ExecutionError> {
        // Re-discovery: the provider set is re-registered and the generation
        // moves, so bindings submitted before this are no longer current.
        let before = self.provider_generation();
        let next = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        self.local_generation = next;
        Ok(ReplacementReport {
            registrations_dropped: 0,
            interpreter_process_restarted: false,
            state_before: json!({"provider_generation": before}),
            state_after: json!({"provider_generation": next}),
            elapsed_ns: 0,
        })
    }

    fn cold_activation(&self) -> ColdActivation {
        ColdActivation::default()
    }

    fn last_transfer(&self) -> TransferBytes {
        self.last_transfer
    }

    fn shutdown(&mut self) {}
}

/// The nonvisual domain adapter: one admitted request to a composed whole,
/// atomically admitted against the submit-time ports.
#[derive(Debug, Clone, Copy, Default)]
pub struct NonvisualDomain;

impl ExecutionDomain for NonvisualDomain {
    type Submission = NonvisualSubmission;

    fn execute(
        &self,
        backend: &mut dyn WorkerBackend,
        request: &Value,
        submission: &Self::Submission,
    ) -> Result<Value, ExecutionError> {
        let mut args = Map::new();
        args.insert("operation".into(), json!(submission.operation));
        args.insert("family".into(), json!(submission.family));
        if let Some(inputs) = request.get("inputs") {
            args.insert("inputs".into(), inputs.clone());
        }
        if let Some(ports) = request.get("ports") {
            args.insert("ports".into(), ports.clone());
        }
        let response = backend.call("nonvisual.evaluate", Value::Object(args))?;
        // Atomic admission: every submit-time port present or the job fails
        // whole. No partial publication.
        let mut missing = Vec::new();
        for port in &submission.expected_ports {
            if response.get(port).is_none() {
                missing.push(port.clone());
            }
        }
        if !missing.is_empty() {
            return Err(ExecutionError::with_details(
                "nonvisual.admission_failed",
                "the provider response missed submit-time ports",
                json!({"missing": missing, "expected": submission.expected_ports}),
            ));
        }
        let inputs = request
            .get("inputs")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        Ok(json!({"inputs": inputs, "response": response}))
    }
}

/// How long a nonvisual direct probe waits for one provider call before the
/// test treats the backend as wedged. Native calls are synchronous; the
/// bound guards the harness, not the product.
pub const DIRECT_CALL_TIMEOUT: Duration = Duration::from_secs(10);

/// Which record ids a projection response actually carries, for tests.
pub fn projected_ids(response: &Value) -> Vec<String> {
    response
        .get("projection")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.get("record_id"))
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use cardo_execution::identity::IdentityMap;
    use cardo_execution::job::{Currentness, ExecutionBinding, JobState};
    use cardo_execution::service::EvaluationService;
    use std::collections::BTreeMap;
    use std::time::Instant;

    fn binding(context: &str, revision: u64) -> ExecutionBinding {
        ExecutionBinding {
            fence: cardo_core::WholeDocumentFence {
                document_id: "nonvisual-doc".into(),
                session: "nonvisual-session".into(),
                revision,
            },
            registry_generation: 11,
            provider_id: "nonvisual".into(),
            provider_generation: 11,
            context_id: "nonvisual-default".into(),
            applicability: BTreeMap::new(),
            context: json!({"profile": context}),
        }
    }

    fn submit(
        service: &mut EvaluationService<NonvisualDomain>,
        context: &str,
        revision: u64,
        inputs: Vec<Value>,
        operation: &str,
        expected: Vec<String>,
    ) -> String {
        let request = json!({"inputs": inputs});
        service
            .submit(
                binding(context, revision),
                json!({"profile": context}),
                None,
                vec![json!({"record_id": "r-1"})],
                json!([]),
                None,
                request,
                NonvisualSubmission {
                    family: "metric".into(),
                    operation: operation.into(),
                    expected_ports: expected,
                },
                IdentityMap::new(
                    BTreeMap::from([identity_entry("private-1", "nv-symbol-v1-0".into(), "r-1")]),
                    NONVISUAL_VOCABULARY,
                ),
            )
            .expect("submit queues")
            .job_id
    }

    fn wait_terminal<D: cardo_execution::service::ExecutionDomain>(
        service: &EvaluationService<D>,
        job_id: &str,
    ) -> JobState {
        let deadline = Instant::now() + DIRECT_CALL_TIMEOUT;
        loop {
            let state = service
                .jobs()
                .get(job_id)
                .map(|job| job.state)
                .expect("job present");
            if state.terminal() && service.executing().as_deref() != Some(job_id) {
                std::thread::sleep(std::time::Duration::from_millis(10));
                return service
                    .jobs()
                    .get(job_id)
                    .map(|job| job.state)
                    .expect("job present");
            }
            assert!(
                Instant::now() < deadline,
                "job {job_id} never went terminal"
            );
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    }

    fn start_service() -> (EvaluationService<NonvisualDomain>, Arc<AtomicU64>) {
        let generation = Arc::new(AtomicU64::new(11));
        let maker = generation.clone();
        let mut service = EvaluationService::new(NonvisualDomain);
        service
            .ensure(
                &[],
                Arc::new(move |_| {
                    Ok((
                        Box::new(NonvisualBackend::new(maker.clone())) as Box<dyn WorkerBackend>,
                        json!({}),
                    ))
                }),
            )
            .expect("native backend starts");
        (service, generation)
    }

    #[test]
    fn registry_declares_every_family_and_stays_closed() {
        let registry = registry().expect("registry composes");
        let snapshot = registry.snapshot();
        assert_eq!(snapshot.generation(), 1);
        assert_eq!(snapshot.node_types().len(), RECORD_FAMILIES.len());
        assert!(snapshot.node_type("metric", 1).is_some());
        assert!(snapshot.require_node_type("page").is_err());
        assert!(snapshot.require_port("records").is_ok());
        assert!(snapshot.require_family_entry("result", "summary").is_ok());
        assert!(snapshot.require_error("nonvisual.provider_failed").is_ok());
        let operation = snapshot.require_operation("nonvisual.evaluate").unwrap();
        assert_eq!(operation.provider, "nonvisual");
        assert_eq!(snapshot.operations().len(), binding::table().len());
        // The declared edit schema admits what the codec admits and refuses
        // what it refuses.
        let upsert = &snapshot
            .require_edit_kind("nonvisual.upsert")
            .unwrap()
            .declaration
            .schema;
        let accepted = json!({"id": "r-1", "family": "metric", "value": {"n": 1}});
        assert!(upsert.check(&accepted, "edit").is_ok());
        assert!(NonvisualModel::decode_edit("nonvisual.upsert", &accepted).is_ok());
        let refused = json!({"id": "r-1", "family": "page"});
        assert_eq!(
            upsert.check(&refused, "edit").unwrap_err()[0].path,
            "edit.family"
        );
        assert!(NonvisualModel::decode_edit("nonvisual.upsert", &refused).is_err());
    }

    #[test]
    fn codec_round_trips_and_refuses_unknown_families() {
        let record = NonvisualRecord {
            id: "r-1".into(),
            family: "metric".into(),
            value: json!({"n": 1}),
        };
        let wire = encode_record(&record);
        let back = decode_record(wire.as_object().expect("object")).expect("round trip");
        assert_eq!(back, record);
        assert!(
            decode_record(
                json!({"id": "r-1", "family": "page", "value": 1})
                    .as_object()
                    .expect("object")
            )
            .is_err()
        );
        assert!(validate_record(&json!({"id": "r-1", "family": "metric"})).is_ok());
        assert!(validate_port("records", &json!([])).is_ok());
        assert!(validate_port("records", &json!({})).is_err());
        assert!(validate_result("summary", &json!({"total": 1, "by_family": {}})).is_ok());
        assert!(validate_edit_kind("nonvisual.remove").is_ok());
        assert!(validate_edit_kind("nonvisual.reparent").is_err());
        let profile = NonvisualProfile::default_profile();
        assert!(profile.validate().is_ok());
        assert!(
            NonvisualProfile {
                families: vec!["page".into()],
                ..profile
            }
            .validate()
            .is_err()
        );
    }

    #[test]
    fn model_stages_commits_and_undoes_through_the_core() {
        use cardo_core::{Document, StagedEdit};
        let context = registry().expect("registry composes").context();
        let mut document = Document::<NonvisualModel>::default();
        let staged = document
            .stage(
                &context,
                &[StagedEdit::Domain(NonvisualEdit::Upsert {
                    id: "r-1".into(),
                    family: "metric".into(),
                    value: json!({"n": 1}),
                })],
            )
            .expect("upsert stages");
        document.commit(staged);
        assert_eq!(document.revision(), 1);
        let staged = document
            .stage(
                &context,
                &[StagedEdit::Domain(NonvisualEdit::Remove {
                    id: "r-1".into(),
                })],
            )
            .expect("remove stages");
        document.commit(staged);
        assert_eq!(document.revision(), 2);
        // Undo is a new revision that restores the earlier state, not a
        // counter rollback: the record removed at revision 2 is back and
        // removable again.
        document.undo().expect("undo works");
        assert_eq!(document.revision(), 3);
        assert!(
            document
                .stage(
                    &context,
                    &[StagedEdit::Domain(NonvisualEdit::Remove {
                        id: "r-1".into()
                    })]
                )
                .is_ok()
        );
        assert!(
            document
                .stage(
                    &context,
                    &[StagedEdit::Domain(NonvisualEdit::Remove {
                        id: "missing".into()
                    })]
                )
                .is_err()
        );
    }

    #[test]
    fn summarize_computes_real_counts_over_admitted_inputs() {
        let (mut service, _) = start_service();
        let job = submit(
            &mut service,
            "a",
            1,
            vec![
                json!({"record_id": "r-1", "family": "metric"}),
                json!({"record_id": "r-2", "family": "metric"}),
                json!({"record_id": "r-3", "family": "memo"}),
            ],
            "nonvisual.summarize",
            vec!["summary".into()],
        );
        assert_eq!(wait_terminal(&service, &job), JobState::Succeeded);
        let jobs = service.jobs();
        let record = jobs.get(&job).expect("job kept");
        let summary = record
            .result
            .as_ref()
            .and_then(|result| result.pointer("/response/summary"))
            .expect("summary");
        assert_eq!(summary["total"], json!(3));
        assert_eq!(summary["by_family"]["metric"], json!(2));
    }

    #[test]
    fn admission_failure_fails_the_job_whole() {
        let (mut service, _) = start_service();
        // summarize never returns a projection port: atomic admission fails.
        let job = submit(
            &mut service,
            "a",
            1,
            vec![],
            "nonvisual.summarize",
            vec!["projection".into()],
        );
        assert_eq!(wait_terminal(&service, &job), JobState::Failed);
        let jobs = service.jobs();
        let record = jobs.get(&job).expect("job kept");
        assert!(record.result.is_none());
        assert_eq!(
            record.diagnostics[0]["code"],
            json!("nonvisual.admission_failed")
        );
    }

    #[test]
    fn distinct_contexts_keep_their_own_results() {
        let (mut service, _) = start_service();
        let left = submit(
            &mut service,
            "left",
            1,
            vec![],
            "nonvisual.summarize",
            vec!["summary".into()],
        );
        let right = submit(
            &mut service,
            "right",
            1,
            vec![],
            "nonvisual.summarize",
            vec!["summary".into()],
        );
        assert_eq!(wait_terminal(&service, &left), JobState::Succeeded);
        assert_eq!(wait_terminal(&service, &right), JobState::Succeeded);
        let jobs = service.jobs();
        assert!(!jobs.get(&left).expect("left").is_released());
        assert!(!jobs.get(&right).expect("right").is_released());
    }

    #[test]
    fn cancel_and_invalidate_behave_like_the_shared_authority() {
        let (mut service, _) = start_service();
        let job = submit(
            &mut service,
            "a",
            1,
            vec![],
            "nonvisual.summarize",
            vec!["summary".into()],
        );
        // Native calls complete immediately; cancelling afterwards is a
        // terminal no-op that stays honest about publishability.
        assert_eq!(wait_terminal(&service, &job), JobState::Succeeded);
        let report = service.cancel(&job).expect("cancel accepted");
        assert!(report.already_terminal);
        assert!(report.publishable);
        let kept = service.invalidate("revision_changed", json!({}), |_| true);
        assert!(kept.is_empty());
        let dropped = service.invalidate("revision_changed", json!({}), |_| false);
        assert_eq!(dropped.len(), 1);
        assert!(
            service.jobs().get(&job).expect("job").is_released()
                || service.jobs().get(&job).expect("job").state == JobState::Obsolete
        );
    }

    #[test]
    fn currentness_compares_the_whole_tuple() {
        let current = Currentness {
            fence: cardo_core::WholeDocumentFence {
                document_id: "nonvisual-doc".into(),
                session: "nonvisual-session".into(),
                revision: 1,
            },
            registry_generation: 11,
            provider_id: "nonvisual".into(),
            provider_generation: 11,
            context_id: "nonvisual-default".into(),
            applicability: BTreeMap::new(),
            context: json!({"profile": "a"}),
        };
        assert!(current.matches(&binding("a", 1)));
        assert!(!current.matches(&binding("b", 1)));
        assert!(!current.matches(&binding("a", 2)));
    }

    #[test]
    fn backend_replace_rediscovers_and_moves_the_generation() {
        let generation = Arc::new(AtomicU64::new(11));
        let mut backend = NonvisualBackend::new(generation.clone());
        assert_eq!(backend.provider_generation(), 11);
        let report = backend.replace(&[]).expect("replace works");
        assert_eq!(backend.provider_generation(), 12);
        assert_eq!(report.state_after["provider_generation"], json!(12));
        assert!(backend.abort_pid().is_none());
        assert_eq!(backend.label(), "nonvisual");
    }

    #[test]
    fn late_result_suppression_holds_for_native_calls() {
        use std::sync::Mutex;
        use std::sync::mpsc::channel;
        struct Gated {
            gate: Arc<Mutex<Option<std::sync::mpsc::Receiver<()>>>>,
            inner: NonvisualBackend,
        }
        impl WorkerBackend for Gated {
            fn label(&self) -> &'static str {
                "gated-nonvisual"
            }
            fn call(&mut self, op: &str, args: Value) -> Result<Value, ExecutionError> {
                if let Some(gate) = self.gate.lock().unwrap().take() {
                    let _ = gate.recv();
                }
                self.inner.call(op, args)
            }
            fn abort_pid(&self) -> Option<u32> {
                None
            }
            fn replace(&mut self, dirs: &[PathBuf]) -> Result<ReplacementReport, ExecutionError> {
                self.inner.replace(dirs)
            }
            fn cold_activation(&self) -> ColdActivation {
                ColdActivation::default()
            }
            fn shutdown(&mut self) {}
        }
        struct GatedDomain;
        impl ExecutionDomain for GatedDomain {
            type Submission = NonvisualSubmission;
            fn execute(
                &self,
                backend: &mut dyn WorkerBackend,
                request: &Value,
                submission: &Self::Submission,
            ) -> Result<Value, ExecutionError> {
                NonvisualDomain.execute(backend, request, submission)
            }
        }
        let (gate_tx, gate_rx) = channel::<()>();
        let slot = Arc::new(Mutex::new(Some(gate_rx)));
        let mut service = EvaluationService::new(GatedDomain);
        service
            .ensure(
                &[],
                Arc::new(move |_| {
                    Ok((
                        Box::new(Gated {
                            gate: slot.clone(),
                            inner: NonvisualBackend::new(Arc::new(AtomicU64::new(11))),
                        }) as Box<dyn WorkerBackend>,
                        json!({}),
                    ))
                }),
            )
            .expect("gated backend starts");
        let receipt = service
            .submit(
                binding("a", 1),
                json!({"profile": "a"}),
                None,
                vec![json!({"record_id": "r-1"})],
                json!([]),
                None,
                json!({"inputs": []}),
                NonvisualSubmission {
                    family: "metric".into(),
                    operation: "nonvisual.summarize".into(),
                    expected_ports: vec!["summary".into()],
                },
                IdentityMap::new(
                    BTreeMap::from([identity_entry("private-1", "nv-symbol-v1-0".into(), "r-1")]),
                    NONVISUAL_VOCABULARY,
                ),
            )
            .expect("submit queues");
        // Wait until the provider call is actually in flight and gated.
        let deadline = Instant::now() + DIRECT_CALL_TIMEOUT;
        loop {
            if service.executing().as_deref() == Some(receipt.job_id.as_str()) {
                break;
            }
            assert!(Instant::now() < deadline, "gated call never started");
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        let report = service.cancel(&receipt.job_id).expect("cancel accepted");
        assert!(!report.already_terminal);
        assert!(report.was_executing);
        assert!(!report.publishable);
        // Release the gate: the late answer arrives after cancel and must be
        // recorded as discarded, never published.
        drop(gate_tx);
        assert_eq!(wait_terminal(&service, &receipt.job_id), JobState::Canceled);
        let jobs = service.jobs();
        let record = jobs.get(&receipt.job_id).expect("job kept");
        assert!(record.result.is_none());
        let late = record.late_result.as_ref().expect("late result recorded");
        assert_eq!(late["discarded"], json!(true));
    }

    #[test]
    fn identity_projection_scrubs_private_ids() {
        let map = IdentityMap::new(
            BTreeMap::from([identity_entry("private-9", "nv-symbol-v1-3".into(), "r-9")]),
            NONVISUAL_VOCABULARY,
        );
        let projected = map.project_public(&json!({"read_by": "private-9"}));
        assert_eq!(projected["read_by_ref"], json!({"record_id": "r-9"}));
        assert_eq!(
            projected["nonvisual_member_identities"],
            json!([{"transport_id": "nv-symbol-v1-3", "member_ref": {"record_id": "r-9"}}]),
        );
    }
}
