//! A reference provider for a graph of plain records, with nothing to draw.
//!
//! A record is a node whose type is its family (`metric`, `ledger`, `signal`
//! or `memo`) and whose payload holds one value, any JSON. Five operations read,
//! write, count, import and export records. The `cardo-proof` crate serves them.
//!
//! You would not normally depend on this crate. Read it as a small example of
//! a provider written in Rust. A kernel takes four things from it:
//!
//! - [`contribution`] declares the types, edits and operations as data.
//! - [`decode_edits`] turns a wire batch into [`NonvisualEdit`]s.
//! - [`NonvisualRules`] applies those edits.
//! - [`bindings`] is the handlers behind the operations.
//!
//! The provider holds no state of its own. The graph holds the records, their
//! revision and history, and the runtime saves them.
//!
//! [`NonvisualExecution`] and [`NonvisualBackend`] are a second, separate
//! example: evaluating jobs through `cardo-execution` with an in-process
//! backend. The provider does not use them.
//!
//! # Example
//!
//! ```
//! use cardo_core::{Graph, HistoryPolicy, Origin, Refusal, Target};
//! use nonvisual_domain::{NonvisualRules, decode_edits, registry};
//! use serde_json::json;
//!
//! # fn main() -> Result<(), Refusal> {
//! let context = registry()?.context();
//! let mut graph = Graph::create(NonvisualRules, "records", HistoryPolicy::Full);
//! let origin = Origin::new("nonvisual.apply_batch", "example");
//!
//! let edits = decode_edits(json!([
//!     {"kind": "nonvisual.put", "id": "m1", "family": "metric", "value": 3}
//! ]))?;
//! let stage = graph.stage(&Target::Current, edits, origin.clone(), &context)?;
//! graph.commit(stage, &context)?;
//! assert_eq!(graph.graph_data().nodes()["m1"].payload, json!({"value": 3}));
//!
//! // A record never changes family.
//! let edits = decode_edits(json!([
//!     {"kind": "nonvisual.put", "id": "m1", "family": "memo", "value": 4}
//! ]))?;
//! assert!(graph.stage(&Target::Current, edits, origin, &context).is_err());
//! assert_eq!(graph.revision(), 1);
//! # Ok(())
//! # }
//! ```

mod execution;
mod provider;

pub use execution::{
    DIRECT_CALL_TIMEOUT, NONVISUAL_VOCABULARY, NonvisualBackend, NonvisualExecution,
    NonvisualSubmission, identity_entry, projected_ids,
};
pub use provider::{bindings, contribution, registry};

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use cardo_core::graph_data::Placements;
use cardo_core::graph_data::{Candidate, Node, NodeLayer};
use cardo_core::schema::{
    ArraySchema, EnumSchema, FileSchema, JsonSchema, MapSchema, NumberSchema, ObjectSchema,
    StringSchema,
};
use cardo_core::{
    Context, CoreEdit, EditKindDeclaration, ErrorDeclaration, Graph, GuideDeclaration, NamedSchema,
    NodeEdits, NodeTypeDeclaration, NodeTypeHints, OperationDeclaration, OperationEffect,
    OperationExample, OperationFences, OperationKind, PortDeclaration, ProviderDeclarations,
    Refusal, Registry, Rules, Schema, decode_batch, decode_core_edit,
};
use cardo_execution::error::ExecutionError;
use cardo_execution::identity::{ProjectionVocabulary, PublicIdentity};
use cardo_execution::service::ExecutionDomain;
use cardo_execution::worker::{ColdActivation, ReplacementReport, TransferBytes, WorkerBackend};
use cardo_runtime::core_adapter::OperationResult;
use cardo_runtime::operation::{GraphHandler, GraphView};
use serde::Deserialize;
use serde_json::{Map, Value, json};

/// The provider name of every nonvisual declaration.
pub const PROVIDER: &str = "nonvisual";

/// The record families. Each is a node type of the same name.
pub const RECORD_FAMILIES: &[&str] = &["metric", "ledger", "signal", "memo"];
/// The families a client may also write with the generic `node.*` operations.
/// The others refuse those with `edit_refused`, so one kernel shows both answers
/// (`docs/cardo-wire-v3.md` §14).
pub const GENERIC: &[&str] = &["metric", "ledger"];

/// One decoded edit of a `nonvisual.apply_batch` call. There are no other kinds.
#[derive(Clone, Debug, PartialEq)]
pub enum NonvisualEdit {
    /// `nonvisual.put`: replace a record's value, or create the record. A
    /// record never changes family.
    Put {
        /// The record's node id.
        id: String,
        /// One of [`RECORD_FAMILIES`].
        family: String,
        /// The new value. `None` leaves the record with no value.
        value: Option<Value>,
    },
    /// `nonvisual.remove`: delete a node.
    Remove {
        /// The node to delete.
        id: String,
    },
    /// `nonvisual.create`: create a node of any registered type, including
    /// another provider's.
    Create {
        /// The new node's id.
        id: String,
        /// The registered node type.
        type_name: String,
        /// The payload, as the type declares it.
        payload: Value,
    },
    /// `upsert`: create or replace the node that has a natural key. No record
    /// family has one, so this serves other providers' types
    /// (`docs/cardo-core-semantics-v1.md` §2.11).
    Upsert {
        /// The node type. It must declare a natural key.
        type_name: String,
        /// The natural key. Each field must have the same value in the payload
        /// or the domain attributes.
        key: Map<String, Value>,
        /// The whole new payload.
        payload: Value,
        /// The whole new domain attributes.
        domain: Value,
        /// The parent to link to, for each hierarchy named.
        hierarchies: Placements,
    },
    /// `remove_by_key`: delete the node that has a natural key, if there is one.
    RemoveByKey {
        /// The node type. It must declare a natural key.
        type_name: String,
        /// The natural key's fields and values.
        key: Map<String, Value>,
    },
}

/// The rules of a record graph: how each edit applies. It adds no whole-graph
/// check.
#[derive(Clone, Copy, Debug, Default)]
pub struct NonvisualRules;

impl Rules for NonvisualRules {
    type Edit = NonvisualEdit;

    fn apply(
        &self,
        candidate: &mut Candidate,
        edits: &[NonvisualEdit],
        context: &Context,
    ) -> Result<(), Refusal> {
        for (index, edit) in edits.iter().enumerate() {
            match edit {
                NonvisualEdit::Put { id, family, value } => {
                    let payload = value
                        .as_ref()
                        .map_or_else(|| json!({}), |value| json!({"value": value}));
                    match candidate.get(id) {
                        Some(node) if node.type_name != *family => {
                            return Err(Refusal::invalid_fix(
                                "family_changed",
                                &format!("edits[{index}].family"),
                                format!("{id} is a {}, not a {family}", node.type_name),
                                format!(
                                    "send family {} for {id}, or remove it and put a new record",
                                    node.type_name
                                ),
                            ));
                        }
                        Some(_) => {
                            candidate.replace_layer(id, NodeLayer::Payload, payload, context)?
                        }
                        None => candidate
                            .create(Node::new(id, family, 1, PROVIDER, payload).rooted(context))?,
                    }
                }
                NonvisualEdit::Remove { id } => {
                    candidate.delete(std::slice::from_ref(id), context)?
                }
                NonvisualEdit::Create {
                    id,
                    type_name,
                    payload,
                } => {
                    let entry = context.registry().require_node_type(type_name)?;
                    candidate.create(
                        Node::new(
                            id,
                            type_name,
                            entry.declaration.schema_version,
                            entry.provider.clone(),
                            payload.clone(),
                        )
                        .rooted(context),
                    )?;
                }
                NonvisualEdit::Upsert {
                    type_name,
                    key,
                    payload,
                    domain,
                    hierarchies,
                } => candidate
                    .upsert(
                        type_name,
                        key,
                        payload.clone(),
                        domain.clone(),
                        hierarchies,
                        context,
                    )
                    .map_err(|refusal| refusal.in_edit(index))?,
                NonvisualEdit::RemoveByKey { type_name, key } => {
                    candidate.remove_by_key(type_name, key, context)?
                }
            }
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PutWire {
    id: String,
    family: String,
    #[serde(default)]
    value: Option<Value>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoveWire {
    id: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateWire {
    id: String,
    #[serde(rename = "type")]
    type_name: String,
    payload: Value,
}

/// The declared edit-kind schemas, keyed by kind.
fn edit_kind_schemas() -> &'static BTreeMap<String, Schema> {
    static SCHEMAS: OnceLock<BTreeMap<String, Schema>> = OnceLock::new();
    SCHEMAS.get_or_init(|| {
        contribution()
            .edit_kinds
            .into_iter()
            .map(|kind| (kind.name, kind.schema))
            .collect()
    })
}

const KINDS_FIX: &str = "send kind as one of nonvisual.put, nonvisual.remove, nonvisual.create, \
                         upsert or remove_by_key";

/// Decode a wire batch `[{"kind": ..., ...}]`. Each edit is checked against
/// its declared schema. Unknown kinds and fields are refused.
pub fn decode_edits(wire: Value) -> Result<Vec<NonvisualEdit>, Refusal> {
    decode_batch(wire, decode_edit)
}

fn decode_edit(wire: Value, subject: &str) -> Result<NonvisualEdit, Refusal> {
    let Value::Object(mut fields) = wire else {
        return Err(Refusal::invalid_fix(
            "edit_rejected",
            subject,
            "an edit must be an object",
            "send each edit as an object with a kind, such as {\"kind\": \"nonvisual.put\", ...}",
        ));
    };
    let Some(Value::String(kind)) = fields.remove("kind") else {
        return Err(Refusal::invalid_fix(
            "edit_rejected",
            &format!("{subject}.kind"),
            "an edit needs a string kind",
            KINDS_FIX,
        ));
    };
    if let Some(core) = decode_core_edit(&kind, Value::Object(fields.clone())) {
        return match core? {
            CoreEdit::Upsert {
                type_name,
                key,
                payload,
                domain,
                hierarchies,
            } => Ok(NonvisualEdit::Upsert {
                type_name,
                key,
                payload,
                domain,
                hierarchies,
            }),
            CoreEdit::RemoveByKey { type_name, key } => {
                Ok(NonvisualEdit::RemoveByKey { type_name, key })
            }
            _ => unreachable!("decode_core_edit yields only wire kinds"),
        };
    }
    let schema = edit_kind_schemas().get(&kind).ok_or_else(|| {
        Refusal::invalid_fix(
            "edit_rejected",
            &format!("{subject}.kind"),
            format!("unknown edit kind {kind:?}"),
            KINDS_FIX,
        )
    })?;
    let body = Value::Object(fields);
    schema
        .check(&body, subject)
        .map_err(|violations| Refusal::SchemaRefused { violations })?;
    let malformed = |e: serde_json::Error| {
        Refusal::invalid_fix(
            "edit_rejected",
            subject,
            e.to_string(),
            "send the fields the edit kind's schema in registry.discover declares",
        )
    };
    Ok(match kind.as_str() {
        "nonvisual.put" => {
            let PutWire { id, family, value } = serde_json::from_value(body).map_err(malformed)?;
            NonvisualEdit::Put { id, family, value }
        }
        "nonvisual.remove" => {
            let RemoveWire { id } = serde_json::from_value(body).map_err(malformed)?;
            NonvisualEdit::Remove { id }
        }
        _ => {
            let CreateWire {
                id,
                type_name,
                payload,
            } = serde_json::from_value(body).map_err(malformed)?;
            NonvisualEdit::Create {
                id,
                type_name,
                payload,
            }
        }
    })
}

/// Settings a kernel could keep for this provider: a name, the families it
/// serves and where its resources are. The provider's operations do not read
/// it.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct NonvisualProfile {
    /// The profile's name, which must not be empty.
    pub name: String,
    /// The record families served: at least one, each in [`RECORD_FAMILIES`].
    pub families: Vec<String>,
    /// Paths to resources. Nothing here checks or opens them.
    pub resource_roots: Vec<String>,
}

impl NonvisualProfile {
    /// A profile named `nonvisual-default` with every family and no resources.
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

    /// Refuses an empty name, no families or an unknown family.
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

/// A named file a kernel could offer to providers. This crate only defines
/// the shape and never opens the file.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct NonvisualResource {
    /// The resource's name.
    pub name: String,
    /// Where the file is.
    pub path: String,
    /// The file's SHA-256, if known. Nothing here checks it.
    pub sha256: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use cardo_execution::identity::IdentityMap;
    use cardo_execution::job::{Currentness, ExecutionBinding, JobState};
    use cardo_execution::service::{EvaluationService, JobInput};
    use std::collections::BTreeMap;
    use std::time::Instant;

    fn binding(context: &str, revision: u64) -> ExecutionBinding {
        ExecutionBinding {
            fence: cardo_core::WholeGraphFence {
                graph_id: "nonvisual-doc".into(),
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
        service: &mut EvaluationService<NonvisualExecution>,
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
                JobInput {
                    worker: request,
                    private: NonvisualSubmission {
                        family: "metric".into(),
                        operation: operation.into(),
                        expected_ports: expected,
                    },
                },
            )
            .expect("submit queues")
            .job_id
    }

    fn wait_terminal<D: cardo_execution::service::ExecutionDomain>(
        service: &mut EvaluationService<D>,
        job_id: &str,
    ) -> JobState {
        let deadline = Instant::now() + DIRECT_CALL_TIMEOUT;
        loop {
            service.poll();
            let state = service
                .jobs()
                .get(job_id)
                .map(|job| job.state)
                .expect("job present");
            if state.terminal()
                && service
                    .jobs()
                    .get(job_id)
                    .expect("present")
                    .executor_retired
            {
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

    fn start_service() -> (EvaluationService<NonvisualExecution>, Arc<AtomicU64>) {
        let generation = Arc::new(AtomicU64::new(11));
        let maker = generation.clone();
        let mut service = EvaluationService::new(NonvisualExecution);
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
        let operation = snapshot.require_operation("nonvisual.apply_batch").unwrap();
        assert_eq!(operation.provider, "nonvisual");
        // Every declared operation has exactly one binding, and no more.
        let bound: Vec<String> = bindings().into_iter().map(|b| b.name).collect();
        let declared: Vec<String> = snapshot.operations().keys().cloned().collect();
        assert_eq!(bound.len(), declared.len());
        assert!(bound.iter().all(|name| declared.contains(name)));
        // Wire edits pass through their declared edit-kind schema.
        let put =
            json!([{"kind": "nonvisual.put", "id": "r-1", "family": "metric", "value": {"n": 1}}]);
        assert_eq!(
            decode_edits(put).unwrap(),
            vec![NonvisualEdit::Put {
                id: "r-1".into(),
                family: "metric".into(),
                value: Some(json!({"n": 1})),
            }]
        );
        for refused in [
            json!([{"kind": "nonvisual.put", "id": "r-1", "family": "page"}]),
            json!([{"kind": "nonvisual.put", "id": "r-1"}]),
            json!([{"kind": "nonvisual.remove", "id": "r-1", "family": "metric"}]),
            json!([{"kind": "nonvisual.reparent", "id": "r-1"}]),
            json!({"kind": "nonvisual.remove", "id": "r-1"}),
        ] {
            assert!(decode_edits(refused.clone()).is_err(), "{refused}");
        }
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
        assert_eq!(wait_terminal(&mut service, &job), JobState::Succeeded);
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
        assert_eq!(wait_terminal(&mut service, &job), JobState::Failed);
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
        assert_eq!(wait_terminal(&mut service, &left), JobState::Succeeded);
        assert_eq!(wait_terminal(&mut service, &right), JobState::Succeeded);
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
        assert_eq!(wait_terminal(&mut service, &job), JobState::Succeeded);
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
            fence: cardo_core::WholeGraphFence {
                graph_id: "nonvisual-doc".into(),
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
                NonvisualExecution.execute(backend, request, submission)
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
                JobInput {
                    worker: json!({"inputs": []}),
                    private: NonvisualSubmission {
                        family: "metric".into(),
                        operation: "nonvisual.summarize".into(),
                        expected_ports: vec!["summary".into()],
                    },
                },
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
        assert_eq!(
            wait_terminal(&mut service, &receipt.job_id),
            JobState::Canceled
        );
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
