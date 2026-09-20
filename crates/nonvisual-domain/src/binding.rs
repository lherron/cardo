//! Domain-owned operation binding contract (readiness amendment §3.2).
//!
//! `OperationBinding` is the sole callable product-logic seam: a closed
//! declaration (discovery/tool schema) plus the one handler function. The
//! handler receives a non-retainable [`ProductOperationCall`] minted by the
//! product's one `RuntimeOwner` immediately after the document/session/
//! revision fence check on its owner turn. Facets are least-authority: only
//! the facets named in `declaration.required_facets` are available, and the
//! `History` facet is additionally withheld from trial scopes.
//!
//! The product crate (`nonvisual-resident-product`) implements the facet
//! traits over its one `Document<NonvisualModel>`, codec, destination and
//! shared execution service. Shared core/execution/host code owns neither
//! product persistence nor a product operation switch.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::rc::Rc;

use arris_kernel_core::Refusal;
use serde_json::{Map, Value, json};

use crate::{NonvisualEdit, RECORD_FAMILIES};

/// Least-authority call-scoped capabilities (amendment §3.2 facet table).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Facet {
    Observation,
    Transaction,
    History,
    Evaluation,
    Persistence,
}

/// Bit set of facets. Binding declarations name exactly the facets their
/// handler may use; anything else is unavailable at runtime.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FacetSet(u8);

impl FacetSet {
    pub const NONE: FacetSet = FacetSet(0);
    fn bit(facet: Facet) -> u8 {
        match facet {
            Facet::Observation => 0b00001,
            Facet::Transaction => 0b00010,
            Facet::History => 0b00100,
            Facet::Evaluation => 0b01000,
            Facet::Persistence => 0b10000,
        }
    }
    pub fn of(facets: &[Facet]) -> FacetSet {
        let mut set = FacetSet::NONE;
        for facet in facets {
            set.0 |= FacetSet::bit(*facet);
        }
        set
    }
    pub fn contains(self, facet: Facet) -> bool {
        self.0 & FacetSet::bit(facet) != 0
    }
    pub fn names(self) -> Vec<&'static str> {
        let all = [
            Facet::Observation,
            Facet::Transaction,
            Facet::History,
            Facet::Evaluation,
            Facet::Persistence,
        ];
        all.iter()
            .filter(|facet| self.contains(**facet))
            .map(|facet| match facet {
                Facet::Observation => "observation",
                Facet::Transaction => "transaction",
                Facet::History => "history",
                Facet::Evaluation => "evaluation",
                Facet::Persistence => "persistence",
            })
            .collect()
    }
}

/// Whether the operation may change authored state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutability {
    ReadOnly,
    Mutating,
}

/// Discovery/tool schema plus the handler's authority envelope.
#[derive(Clone)]
pub struct ClosedOperationDeclaration {
    pub name: &'static str,
    pub request_schema: Value,
    pub success_result_schema: Value,
    /// Route refusal envelope name. Always the existing `Refusal` envelope
    /// serialized as `{code, message, owning_task?}`.
    pub refusal_envelope: &'static str,
    pub required_facets: FacetSet,
    pub mutability: Mutability,
}

/// One derived-result projection: the latest evaluation as it stands now.
/// The disposition is recomputed live at read time, so a later commit,
/// provider replacement, cancellation or late completion is reflected
/// truthfully and a noncurrent result is never published.
#[derive(Clone, Debug, PartialEq)]
pub struct DerivedResult {
    pub name: String,
    pub source_revision: u64,
    pub provider_generation: u64,
    pub disposition: String,
}

/// Immutable product snapshot for one call: the full Observation contract.
/// Sorted records plus family counts, resource root names and the live
/// derived-result projection over the owner's provider generation.
#[derive(Clone, Debug, PartialEq)]
pub struct SnapshotView {
    pub document_id: String,
    pub session_id: String,
    pub revision: u64,
    pub profile_name: String,
    pub records: Vec<RecordView>,
    pub record_counts_by_family: std::collections::BTreeMap<String, u64>,
    pub resource_root_names: Vec<String>,
    pub provider_generation: u64,
    pub derived_results: Vec<DerivedResult>,
    pub undo_depth: u64,
    pub redo_depth: u64,
}

/// One sorted authored record inside a snapshot.
#[derive(Clone, Debug, PartialEq)]
pub struct RecordView {
    pub id: String,
    pub family: String,
    pub value: Value,
}

/// Receipt for one atomic transaction/trial.
#[derive(Clone, Debug, PartialEq)]
pub struct TransactionReceipt {
    pub revision: u64,
    pub trial: bool,
    pub committed: bool,
    pub touched: Vec<String>,
    pub deleted: Vec<String>,
    pub undo_depth: u64,
    pub redo_depth: u64,
}

/// Receipt for one history transition.
#[derive(Clone, Debug, PartialEq)]
pub struct HistoryReceipt {
    pub revision: u64,
    pub direction: HistoryDirection,
    pub undo_depth: u64,
    pub redo_depth: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HistoryDirection {
    Undo,
    Redo,
}

/// Submit-time evaluation snapshot: immutable inputs plus the source binding.
#[derive(Clone, Debug, PartialEq)]
pub struct EvaluationSnapshot {
    pub source_revision: u64,
    pub provider_generation: u64,
    pub operation: String,
    pub ports: Vec<String>,
    pub inputs: Vec<Value>,
}

/// Declared result contract the provider response is admitted against.
#[derive(Clone, Debug, PartialEq)]
pub struct ResultContract {
    pub expected_ports: Vec<String>,
}

/// Terminal evaluation outcome. Only `Current` carries a publishable result;
/// every other outcome must be presented without one.
#[derive(Clone, Debug, PartialEq)]
pub enum EvaluationOutcome {
    Current { job_id: String, result: Value },
    Accepted { job_id: String },
    Obsolete { job_id: String },
    Cancelled { job_id: String },
    Failed { job_id: String, code: String, message: String },
}

/// Receipt for one persistence transition.
#[derive(Clone, Debug, PartialEq)]
pub struct PersistenceReceipt {
    pub revision: u64,
    pub checkpoint: String,
    pub destination: String,
}

pub trait ObservationFacet {
    fn snapshot(&self) -> SnapshotView;
}

pub trait TransactionFacet {
    fn apply_atomic(
        &mut self,
        edits: Vec<NonvisualEdit>,
        trial: bool,
    ) -> Result<TransactionReceipt, Refusal>;
}

pub trait HistoryFacet {
    fn undo(&mut self) -> Result<HistoryReceipt, Refusal>;
    fn redo(&mut self) -> Result<HistoryReceipt, Refusal>;
}

pub trait EvaluationFacet {
    fn submit_current(
        &mut self,
        snapshot: EvaluationSnapshot,
        contract: ResultContract,
    ) -> EvaluationOutcome;
}

pub trait PersistenceFacet {
    fn save(&mut self, destination: Option<PathBuf>) -> Result<PersistenceReceipt, Refusal>;
    fn load(&mut self, source: PathBuf) -> Result<(PersistenceReceipt, u64), Refusal>;
}

/// Owner-side state backing every facet. Implemented once, by the product
/// composition, over state that exists only on the owner turn — which is why
/// a call minted anywhere else cannot be backed.
pub trait OwnerScope:
    ObservationFacet + TransactionFacet + HistoryFacet + EvaluationFacet + PersistenceFacet
{
}

impl<T> OwnerScope for T where
    T: ObservationFacet + TransactionFacet + HistoryFacet + EvaluationFacet + PersistenceFacet
{
}

/// Three-field product wire fence (ruling C-24193(a)). The owner enriches it
/// with its own known host incarnation only when constructing the internal
/// shared fence; the wire never carries a fourth field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WireTarget {
    pub document_id: String,
    pub session_id: String,
    pub revision: u64,
}

/// Opaque, non-retainable operation scope. Non-`Clone` (orphan rule: only
/// this crate could implement it, and it does not), non-`Send`/non-`Sync`
/// (the `Rc` marker plus `&mut dyn` scope), borrowing owner-owned state for
/// `'call`. The handler cannot retain it past the call because the borrow
/// ends there — the compiler rejects any escape.
pub struct ProductOperationCall<'call> {
    scope: &'call mut dyn OwnerScope,
    allowed: FacetSet,
    trial: bool,
    _bound: Rc<()>,
}

impl<'call> ProductOperationCall<'call> {
    /// Mint one call scope. Private to this crate (§3.2: the call scope has
    /// no constructor): only [`OperationBinding::invoke`] builds one, and
    /// only the product's owner turn can supply the live `&mut` scope it
    /// needs. Handlers and external callers have no constructing path.
    pub(crate) fn mint(
        scope: &'call mut dyn OwnerScope,
        allowed: FacetSet,
        trial: bool,
    ) -> ProductOperationCall<'call> {
        ProductOperationCall {
            scope,
            allowed,
            trial,
            _bound: Rc::new(()),
        }
    }

    pub fn observation(&self) -> &dyn ObservationFacet {
        self.scope
    }

    fn grant(&self, facet: Facet) -> Result<(), Refusal> {
        if self.allowed.contains(facet) {
            Ok(())
        } else {
            Err(Refusal::invalid(
                "result_rejected",
                format!("facet {} not granted to this operation", facet_name(facet)),
            ))
        }
    }

    pub fn transaction(&mut self) -> Result<&mut dyn TransactionFacet, Refusal> {
        self.grant(Facet::Transaction)?;
        Ok(self.scope)
    }

    pub fn history(&mut self) -> Result<&mut dyn HistoryFacet, Refusal> {
        if self.trial {
            return Err(Refusal::invalid(
                "trial_history_unsupported",
                "history is absent from a trial scope",
            ));
        }
        self.grant(Facet::History)?;
        Ok(self.scope)
    }

    pub fn evaluation(&mut self) -> Result<&mut dyn EvaluationFacet, Refusal> {
        self.grant(Facet::Evaluation)?;
        Ok(self.scope)
    }

    pub fn persistence(&mut self) -> Result<&mut dyn PersistenceFacet, Refusal> {
        self.grant(Facet::Persistence)?;
        Ok(self.scope)
    }
}

fn facet_name(facet: Facet) -> &'static str {
    match facet {
        Facet::Observation => "observation",
        Facet::Transaction => "transaction",
        Facet::History => "history",
        Facet::Evaluation => "evaluation",
        Facet::Persistence => "persistence",
    }
}

/// Closed JSON request: the raw arguments object. Handlers validate it
/// against the declared request shape with `deny_unknown_fields`.
#[derive(Clone, Debug, PartialEq)]
pub struct ClosedJsonRequest(pub Value);

/// Handler outcome: a declared-schema success value, or a domain refusal
/// the route projects into the `Refusal` envelope.
pub type ProductOperationResult = Result<Value, Refusal>;

/// Sole callable product-logic implementation for one operation.
pub type OperationHandler =
    for<'call> fn(ProductOperationCall<'call>, ClosedJsonRequest) -> ProductOperationResult;

#[derive(Clone)]
pub struct OperationBinding {
    pub declaration: ClosedOperationDeclaration,
    pub handler: OperationHandler,
}

impl OperationBinding {
    /// Owner-dispatch entry: the product composition calls this after fence
    /// validation with its live owner scope. The call scope is minted here,
    /// inside domain-owned infrastructure, with exactly the declared facets;
    /// it is dropped before the reply. The handler stays the sole
    /// product-logic callable seam.
    pub fn invoke(
        &self,
        scope: &mut dyn OwnerScope,
        trial: bool,
        request: ClosedJsonRequest,
    ) -> ProductOperationResult {
        let call = ProductOperationCall::mint(scope, self.declaration.required_facets, trial);
        (self.handler)(call, request)
    }
}

/// Refusal building a composed table: duplicates, missing schemas.
#[derive(Clone, Debug, PartialEq)]
pub struct ComposeRefusal {
    pub code: String,
    pub message: String,
}

/// Compose the canonical seven domain bindings with zero or more product
/// startup contributions. Rejects duplicate operation names and bindings
/// whose declared schemas are absent (not objects). Handler presence is
/// structural in Rust; undeclared facet use is refused at runtime by the
/// call gate above and covered by tests.
pub fn compose_table(
    extra: Vec<OperationBinding>,
) -> Result<Vec<OperationBinding>, ComposeRefusal> {
    let mut table = table();
    for binding in extra {
        table.push(binding);
    }
    let mut seen = BTreeSet::new();
    for binding in &table {
        let name = binding.declaration.name;
        if !seen.insert(name) {
            return Err(ComposeRefusal {
                code: "duplicate_operation".into(),
                message: format!("duplicate operation binding {name:?}"),
            });
        }
        if !binding.declaration.request_schema.is_object()
            || !binding.declaration.success_result_schema.is_object()
        {
            return Err(ComposeRefusal {
                code: "absent_operation_schema".into(),
                message: format!("operation binding {name:?} needs declared schemas"),
            });
        }
        if binding.declaration.refusal_envelope != "Refusal" {
            return Err(ComposeRefusal {
                code: "absent_refusal_envelope".into(),
                message: format!("operation binding {name:?} needs the Refusal envelope"),
            });
        }
    }
    Ok(table)
}

fn closed_object(properties: Value, required: &[&str]) -> Value {
    json!({
        "type": "object",
        "properties": properties,
        "required": required,
        "additionalProperties": false,
    })
}

fn record_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "id": {"type": "string"},
            "family": {"type": "string", "enum": ["metric", "ledger", "signal", "memo"]},
            "value": {},
        },
        "required": ["id", "family", "value"],
        "additionalProperties": false,
    })
}

fn target_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "documentId": {"type": "string"},
            "sessionId": {"type": "string"},
            "revision": {"type": "integer"},
        },
        "required": ["documentId", "sessionId", "revision"],
        "additionalProperties": false,
    })
}

fn history_schema() -> Value {
    closed_object(
        json!({"undoDepth": {"type": "integer"}, "redoDepth": {"type": "integer"}}),
        &["undoDepth", "redoDepth"],
    )
}

fn string_array_schema() -> Value {
    json!({"type": "array", "items": {"type": "string"}})
}

fn changes_schema() -> Value {
    closed_object(
        json!({"touched": string_array_schema(), "deleted": string_array_schema()}),
        &["touched", "deleted"],
    )
}

fn upsert_edit_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "kind": {"type": "string", "enum": ["nonvisual.upsert"]},
            "id": {"type": "string", "minLength": 1},
            "family": {"type": "string", "enum": ["metric", "ledger", "signal", "memo"]},
            "value": {},
        },
        "required": ["kind", "id", "family", "value"],
        "additionalProperties": false,
    })
}

fn remove_edit_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "kind": {"type": "string", "enum": ["nonvisual.remove"]},
            "id": {"type": "string", "minLength": 1},
        },
        "required": ["kind", "id"],
        "additionalProperties": false,
    })
}

fn edits_schema() -> Value {
    json!({"type": "array", "items": {"oneOf": [upsert_edit_schema(), remove_edit_schema()]}})
}

fn ports_schema() -> Value {
    json!({
        "type": "array",
        "items": {"type": "string", "enum": ["record_id", "family", "value"]},
    })
}

fn derived_result_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "name": {"type": "string"},
            "sourceRevision": {"type": "integer"},
            "providerGeneration": {"type": "integer"},
            "disposition": {"type": "string"},
        },
        "required": ["name", "sourceRevision", "providerGeneration", "disposition"],
        "additionalProperties": false,
    })
}

fn evaluate_base_properties(disposition: &str) -> Value {
    json!({
        "jobId": {"type": "string"},
        "sourceRevision": {"type": "integer"},
        "providerGeneration": {"type": "integer"},
        "disposition": {"type": "string", "enum": [disposition]},
    })
}

/// The evaluation success envelope: `current` requires exactly one typed
/// result variant; every other disposition prohibits it.
fn evaluate_result_schema() -> Value {
    let summary = json!({
        "type": "object",
        "properties": {
            "kind": {"type": "string", "enum": ["summary"]},
            "total": {"type": "integer"},
            "byFamily": {"type": "object"},
        },
        "required": ["kind", "total", "byFamily"],
        "additionalProperties": false,
    });
    let projection = json!({
        "type": "object",
        "properties": {
            "kind": {"type": "string", "enum": ["projection"]},
            "records": {"type": "array"},
        },
        "required": ["kind", "records"],
        "additionalProperties": false,
    });
    let validation = json!({
        "type": "object",
        "properties": {
            "kind": {"type": "string", "enum": ["validation"]},
            "valid": {"type": "boolean"},
            "violations": {"type": "array"},
        },
        "required": ["kind", "valid", "violations"],
        "additionalProperties": false,
    });
    let current = json!({
        "type": "object",
        "properties": {
            "jobId": {"type": "string"},
            "sourceRevision": {"type": "integer"},
            "providerGeneration": {"type": "integer"},
            "disposition": {"type": "string", "enum": ["current"]},
            "result": {"oneOf": [summary, projection, validation]},
        },
        "required": ["jobId", "sourceRevision", "providerGeneration", "disposition", "result"],
        "additionalProperties": false,
    });
    let terminal = |disposition: &str| {
        let properties = evaluate_base_properties(disposition);
        json!({
            "type": "object",
            "properties": properties,
            "required": ["jobId", "sourceRevision", "providerGeneration", "disposition"],
            "additionalProperties": false,
        })
    };
    json!({"oneOf": [
        current,
        terminal("accepted"),
        terminal("obsolete"),
        terminal("cancelled"),
        terminal("failed"),
    ]})
}

/// The canonical seven domain-owned bindings (§3.1 closed vocabulary).
pub fn table() -> Vec<OperationBinding> {
    vec![
        OperationBinding {
            declaration: ClosedOperationDeclaration {
                name: "nonvisual.inspect",
                request_schema: closed_object(
                    json!({"target": target_schema()}),
                    &[],
                ),
                success_result_schema: closed_object(
                    json!({
                        "documentId": {"type": "string"},
                        "sessionId": {"type": "string"},
                        "revision": {"type": "integer"},
                        "records": {"type": "array", "items": record_schema()},
                        "profileName": {"type": "string"},
                        "derivedResults": {"type": "array", "items": derived_result_schema()},
                    }),
                    &[
                        "documentId",
                        "sessionId",
                        "revision",
                        "records",
                        "profileName",
                        "derivedResults",
                    ],
                ),
                refusal_envelope: "Refusal",
                required_facets: FacetSet::of(&[Facet::Observation]),
                mutability: Mutability::ReadOnly,
            },
            handler: handle_inspect,
        },
        OperationBinding {
            declaration: ClosedOperationDeclaration {
                name: "nonvisual.apply_batch",
                request_schema: closed_object(
                    json!({
                        "target": target_schema(),
                        "edits": edits_schema(),
                        "trial": {"type": "boolean"},
                    }),
                    &["target", "edits"],
                ),
                success_result_schema: closed_object(
                    json!({
                        "documentId": {"type": "string"},
                        "sessionId": {"type": "string"},
                        "revision": {"type": "integer"},
                        "trial": {"type": "boolean"},
                        "committed": {"type": "boolean"},
                        "changes": changes_schema(),
                        "history": history_schema(),
                    }),
                    &[
                        "documentId",
                        "sessionId",
                        "revision",
                        "trial",
                        "committed",
                        "changes",
                        "history",
                    ],
                ),
                refusal_envelope: "Refusal",
                required_facets: FacetSet::of(&[Facet::Observation, Facet::Transaction]),
                mutability: Mutability::Mutating,
            },
            handler: handle_apply_batch,
        },
        OperationBinding {
            declaration: ClosedOperationDeclaration {
                name: "nonvisual.evaluate",
                request_schema: closed_object(
                    json!({
                        "target": target_schema(),
                        "operation": {"type": "string", "enum": ["nonvisual.summarize", "nonvisual.project", "nonvisual.validate"]},
                        "ports": ports_schema(),
                    }),
                    &["target", "operation"],
                ),
                success_result_schema: evaluate_result_schema(),
                refusal_envelope: "Refusal",
                required_facets: FacetSet::of(&[Facet::Observation, Facet::Evaluation]),
                mutability: Mutability::ReadOnly,
            },
            handler: handle_evaluate,
        },
        OperationBinding {
            declaration: ClosedOperationDeclaration {
                name: "nonvisual.undo",
                request_schema: closed_object(json!({"target": target_schema()}), &["target"]),
                success_result_schema: closed_object(
                    json!({
                        "documentId": {"type": "string"},
                        "sessionId": {"type": "string"},
                        "revision": {"type": "integer"},
                        "direction": {"type": "string", "enum": ["undo"]},
                        "changes": changes_schema(),
                        "history": history_schema(),
                    }),
                    &[
                        "documentId",
                        "sessionId",
                        "revision",
                        "direction",
                        "changes",
                        "history",
                    ],
                ),
                refusal_envelope: "Refusal",
                required_facets: FacetSet::of(&[Facet::Observation, Facet::History]),
                mutability: Mutability::Mutating,
            },
            handler: handle_undo,
        },
        OperationBinding {
            declaration: ClosedOperationDeclaration {
                name: "nonvisual.redo",
                request_schema: closed_object(json!({"target": target_schema()}), &["target"]),
                success_result_schema: closed_object(
                    json!({
                        "documentId": {"type": "string"},
                        "sessionId": {"type": "string"},
                        "revision": {"type": "integer"},
                        "direction": {"type": "string", "enum": ["redo"]},
                        "changes": changes_schema(),
                        "history": history_schema(),
                    }),
                    &[
                        "documentId",
                        "sessionId",
                        "revision",
                        "direction",
                        "changes",
                        "history",
                    ],
                ),
                refusal_envelope: "Refusal",
                required_facets: FacetSet::of(&[Facet::Observation, Facet::History]),
                mutability: Mutability::Mutating,
            },
            handler: handle_redo,
        },
        OperationBinding {
            declaration: ClosedOperationDeclaration {
                name: "nonvisual.save",
                request_schema: closed_object(
                    json!({"target": target_schema(), "destination": {"type": "string"}}),
                    &["target"],
                ),
                success_result_schema: closed_object(
                    json!({
                        "documentId": {"type": "string"},
                        "sessionId": {"type": "string"},
                        "revision": {"type": "integer"},
                        "destination": {"type": "string"},
                        "checkpoint": {"type": "string"},
                        "saved": {"type": "boolean"},
                    }),
                    &[
                        "documentId",
                        "sessionId",
                        "revision",
                        "destination",
                        "checkpoint",
                        "saved",
                    ],
                ),
                refusal_envelope: "Refusal",
                required_facets: FacetSet::of(&[Facet::Observation, Facet::Persistence]),
                mutability: Mutability::Mutating,
            },
            handler: handle_save,
        },
        OperationBinding {
            declaration: ClosedOperationDeclaration {
                name: "nonvisual.load",
                request_schema: closed_object(
                    json!({"target": target_schema(), "source": {"type": "string"}}),
                    &["target", "source"],
                ),
                success_result_schema: closed_object(
                    json!({
                        "documentId": {"type": "string"},
                        "sessionId": {"type": "string"},
                        "revision": {"type": "integer"},
                        "source": {"type": "string"},
                        "checkpoint": {"type": "string"},
                        "records": {"type": "integer"},
                        "loaded": {"type": "boolean"},
                        "history": history_schema(),
                    }),
                    &[
                        "documentId",
                        "sessionId",
                        "revision",
                        "source",
                        "checkpoint",
                        "records",
                        "loaded",
                        "history",
                    ],
                ),
                refusal_envelope: "Refusal",
                required_facets: FacetSet::of(&[Facet::Observation, Facet::Persistence]),
                mutability: Mutability::Mutating,
            },
            handler: handle_load,
        },
    ]
}

// --- request validation -----------------------------------------------------

fn request_object(request: &ClosedJsonRequest) -> Result<&Map<String, Value>, Refusal> {
    request
        .0
        .as_object()
        .ok_or_else(|| Refusal::invalid("result_rejected", "request must be an object"))
}

fn reject_unknown(
    fields: &Map<String, Value>,
    allowed: &[&str],
    code: &str,
) -> Result<(), Refusal> {
    if let Some(key) = fields.keys().find(|key| !allowed.contains(&key.as_str())) {
        return Err(Refusal::invalid(
            code,
            format!("unknown field {key:?}"),
        ));
    }
    Ok(())
}

fn require_fields(fields: &Map<String, Value>, required: &[&str], code: &str) -> Result<(), Refusal> {
    for key in required {
        if !fields.contains_key(*key) {
            return Err(Refusal::invalid(code, format!("missing field {key:?}")));
        }
    }
    Ok(())
}

fn nonempty_string(fields: &Map<String, Value>, key: &str, code: &str) -> Result<String, Refusal> {
    fields
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| Refusal::invalid(code, format!("{key} must be a nonempty string")))
}

/// Shape-check the three-field wire target. Value attestation (stale_target)
/// is the owner's job before minting; handlers trust the attested scope.
pub fn check_wire_target(value: &Value) -> Result<WireTarget, Refusal> {
    let fields = value
        .as_object()
        .ok_or_else(|| Refusal::invalid("stale_target", "target fence is not an object"))?;
    reject_unknown(
        fields,
        &["documentId", "sessionId", "revision"],
        "stale_target",
    )?;
    require_fields(fields, &["documentId", "sessionId", "revision"], "stale_target")?;
    let revision = fields
        .get("revision")
        .and_then(Value::as_u64)
        .ok_or_else(|| Refusal::invalid("stale_target", "revision must be an integer"))?;
    Ok(WireTarget {
        document_id: nonempty_string(fields, "documentId", "stale_target")?,
        session_id: nonempty_string(fields, "sessionId", "stale_target")?,
        revision,
    })
}

/// Owner fence attestation: compare all three wire values against the live
/// triple immediately before dispatch. A mismatch returns `stale_target`
/// carrying the current three values and authorizes no mutation.
pub fn attest_fence(wire: &WireTarget, live: &WireTarget) -> Result<(), Refusal> {
    if wire != live {
        return Err(Refusal::invalid(
            "stale_target",
            format!(
                "stale target; current target is documentId {:?} sessionId {:?} revision {}",
                live.document_id, live.session_id, live.revision
            ),
        ));
    }
    Ok(())
}

fn snapshot_identity(snapshot: &SnapshotView) -> Value {
    json!({
        "documentId": snapshot.document_id,
        "sessionId": snapshot.session_id,
        "revision": snapshot.revision,
    })
}

fn snapshot_records(snapshot: &SnapshotView) -> Vec<Value> {
    let mut records: Vec<Value> = snapshot
        .records
        .iter()
        .map(|record| {
            json!({"id": record.id, "family": record.family, "value": record.value})
        })
        .collect();
    records.sort_by(|left, right| {
        left.get("id")
            .and_then(Value::as_str)
            .cmp(&right.get("id").and_then(Value::as_str))
    });
    records
}

// --- handlers ---------------------------------------------------------------

fn handle_inspect(
    call: ProductOperationCall,
    request: ClosedJsonRequest,
) -> ProductOperationResult {
    let fields = request_object(&request)?;
    reject_unknown(fields, &["target"], "result_rejected")?;
    if let Some(target) = fields.get("target") {
        check_wire_target(target)?;
    }
    let snapshot = call.observation().snapshot();
    let derived: Vec<Value> = snapshot
        .derived_results
        .iter()
        .map(|derived| {
            json!({
                "name": derived.name,
                "sourceRevision": derived.source_revision,
                "providerGeneration": derived.provider_generation,
                "disposition": derived.disposition,
            })
        })
        .collect();
    Ok(json!({
        "documentId": snapshot.document_id,
        "sessionId": snapshot.session_id,
        "revision": snapshot.revision,
        "records": snapshot_records(&snapshot),
        "profileName": snapshot.profile_name,
        "derivedResults": derived,
    }))
}

fn decode_batch_edit(raw: &Value) -> Result<(NonvisualEdit, String, Option<String>), Refusal> {
    let fields = raw
        .as_object()
        .ok_or_else(|| Refusal::invalid("edit_rejected", "an edit must be an object"))?;
    reject_unknown(fields, &["kind", "id", "family", "value"], "edit_rejected")?;
    require_fields(fields, &["kind", "id"], "edit_rejected")?;
    let kind = nonempty_string(fields, "kind", "edit_rejected")?;
    match kind.as_str() {
        "nonvisual.upsert" => {
            reject_unknown(
                fields,
                &["kind", "id", "family", "value"],
                "edit_rejected",
            )?;
            require_fields(
                fields,
                &["kind", "id", "family", "value"],
                "edit_rejected",
            )?;
            let id = nonempty_string(fields, "id", "edit_rejected")?;
            let family = nonempty_string(fields, "family", "edit_rejected")?;
            if !RECORD_FAMILIES.contains(&family.as_str()) {
                return Err(Refusal::invalid(
                    "edit_rejected",
                    format!("unknown record family {family:?}"),
                ));
            }
            let value = fields.get("value").cloned().unwrap_or(Value::Null);
            Ok((
                NonvisualEdit::Upsert {
                    id: id.clone(),
                    family,
                    value,
                },
                id,
                None,
            ))
        }
        "nonvisual.remove" => {
            reject_unknown(fields, &["kind", "id"], "edit_rejected")?;
            let id = nonempty_string(fields, "id", "edit_rejected")?;
            Ok((NonvisualEdit::Remove { id: id.clone() }, id.clone(), Some(id)))
        }
        _ => Err(Refusal::invalid(
            "edit_rejected",
            format!("unknown edit kind {kind:?}"),
        )),
    }
}

fn handle_apply_batch(
    mut call: ProductOperationCall,
    request: ClosedJsonRequest,
) -> ProductOperationResult {
    let fields = request_object(&request)?;
    reject_unknown(fields, &["target", "edits", "trial"], "edit_rejected")?;
    require_fields(fields, &["target", "edits"], "edit_rejected")?;
    check_wire_target(fields.get("target").unwrap_or(&Value::Null))?;
    let trial = match fields.get("trial") {
        None => false,
        Some(Value::Bool(trial)) => *trial,
        Some(_) => {
            return Err(Refusal::invalid(
                "edit_rejected",
                "trial must be a boolean",
            ));
        }
    };
    let edits = fields
        .get("edits")
        .and_then(Value::as_array)
        .ok_or_else(|| Refusal::invalid("edit_rejected", "edits must be an array"))?;
    let mut staged = Vec::with_capacity(edits.len());
    let mut touched = Vec::new();
    let mut deleted = Vec::new();
    for raw in edits {
        let (edit, id, removed) = decode_batch_edit(raw)?;
        if removed.is_some() {
            deleted.push(id);
        } else {
            touched.push(id);
        }
        staged.push(edit);
    }
    // Core/domain refusals already carry closed codes (edit_rejected for
    // unknown families, absent removals and failed staging); pass them
    // through rather than inventing an effect.
    let receipt = call.transaction()?.apply_atomic(staged, trial)?;
    let snapshot = call.observation().snapshot();
    let mut identity = snapshot_identity(&snapshot);
    identity["trial"] = json!(trial);
    identity["committed"] = json!(receipt.committed);
    identity["changes"] = json!({"touched": touched, "deleted": deleted});
    identity["history"] = snapshot_history(&snapshot);
    Ok(identity)
}

fn handle_evaluate(
    mut call: ProductOperationCall,
    request: ClosedJsonRequest,
) -> ProductOperationResult {
    let fields = request_object(&request)?;
    reject_unknown(fields, &["target", "operation", "ports"], "result_rejected")?;
    require_fields(fields, &["target", "operation"], "result_rejected")?;
    check_wire_target(fields.get("target").unwrap_or(&Value::Null))?;
    let operation = nonempty_string(fields, "operation", "result_rejected")?;
    if ![
        "nonvisual.summarize",
        "nonvisual.project",
        "nonvisual.validate",
    ]
    .contains(&operation.as_str())
    {
        return Err(Refusal::invalid(
            "result_rejected",
            format!("unknown evaluation operation {operation:?}"),
        ));
    }
    let ports = match fields.get("ports") {
        None => Vec::new(),
        Some(Value::Array(ports)) => {
            let mut checked = Vec::with_capacity(ports.len());
            for port in ports {
                let name = port
                    .as_str()
                    .ok_or_else(|| Refusal::invalid("result_rejected", "ports carry strings"))?;
                // Canonical product ports (ruling C-24193(b)).
                if !["record_id", "family", "value"].contains(&name) {
                    return Err(Refusal::invalid(
                        "result_rejected",
                        format!("unknown port {name:?}"),
                    ));
                }
                checked.push(name.to_owned());
            }
            checked
        }
        Some(_) => {
            return Err(Refusal::invalid(
                "result_rejected",
                "ports must be an array",
            ));
        }
    };
    let snapshot = call.observation().snapshot();
    let inputs: Vec<Value> = snapshot
        .records
        .iter()
        .map(|record| match operation.as_str() {
            "nonvisual.summarize" => {
                json!({"record_id": record.id, "family": record.family})
            }
            "nonvisual.project" => {
                json!({"record_id": record.id, "family": record.family, "value": record.value})
            }
            _ => json!({"id": record.id, "family": record.family, "value": record.value}),
        })
        .collect();
    let expected_ports = match operation.as_str() {
        "nonvisual.summarize" => vec!["summary".to_owned()],
        "nonvisual.project" => vec!["projection".to_owned()],
        _ => vec!["validation".to_owned()],
    };
    let outcome = call.evaluation()?.submit_current(
        EvaluationSnapshot {
            source_revision: snapshot.revision,
            provider_generation: snapshot.provider_generation,
            operation: operation.clone(),
            ports,
            inputs,
        },
        ResultContract { expected_ports },
    );
    // Provider failure is the declared `failed` disposition, never an
    // unrelated refusal: the envelope stays a success and carries no result.
    let value = match outcome {
        EvaluationOutcome::Current { job_id, result } => {
            let mut value = base_evaluation_value(
                &job_id,
                "current",
                snapshot.revision,
                snapshot.provider_generation,
            );
            value["result"] = result;
            value
        }
        EvaluationOutcome::Accepted { job_id } => base_evaluation_value(
            &job_id,
            "accepted",
            snapshot.revision,
            snapshot.provider_generation,
        ),
        EvaluationOutcome::Obsolete { job_id } => base_evaluation_value(
            &job_id,
            "obsolete",
            snapshot.revision,
            snapshot.provider_generation,
        ),
        EvaluationOutcome::Cancelled { job_id } => base_evaluation_value(
            &job_id,
            "cancelled",
            snapshot.revision,
            snapshot.provider_generation,
        ),
        EvaluationOutcome::Failed {
            job_id,
            code: _,
            message: _,
        } => base_evaluation_value(
            &job_id,
            "failed",
            snapshot.revision,
            snapshot.provider_generation,
        ),
    };
    Ok(value)
}

fn base_evaluation_value(
    job_id: &str,
    disposition: &str,
    source_revision: u64,
    provider_generation: u64,
) -> Value {
    json!({
        "jobId": job_id,
        "sourceRevision": source_revision,
        "providerGeneration": provider_generation,
        "disposition": disposition,
    })
}

fn handle_undo(
    mut call: ProductOperationCall,
    request: ClosedJsonRequest,
) -> ProductOperationResult {
    let fields = request_object(&request)?;
    reject_unknown(fields, &["target"], "result_rejected")?;
    require_fields(fields, &["target"], "result_rejected")?;
    check_wire_target(fields.get("target").unwrap_or(&Value::Null))?;
    call.history()?.undo().map_err(|_| {
        Refusal::invalid("empty_undo", "no committed transaction to undo")
    })?;
    let snapshot = call.observation().snapshot();
    let mut value = snapshot_identity(&snapshot);
    value["direction"] = json!("undo");
    value["changes"] = json!({"touched": [], "deleted": []});
    value["history"] = snapshot_history(&snapshot);
    Ok(value)
}

fn handle_redo(
    mut call: ProductOperationCall,
    request: ClosedJsonRequest,
) -> ProductOperationResult {
    let fields = request_object(&request)?;
    reject_unknown(fields, &["target"], "result_rejected")?;
    require_fields(fields, &["target"], "result_rejected")?;
    check_wire_target(fields.get("target").unwrap_or(&Value::Null))?;
    call.history()?.redo().map_err(|_| {
        Refusal::invalid("empty_redo", "no committed transaction to redo")
    })?;
    let snapshot = call.observation().snapshot();
    let mut value = snapshot_identity(&snapshot);
    value["direction"] = json!("redo");
    value["changes"] = json!({"touched": [], "deleted": []});
    value["history"] = snapshot_history(&snapshot);
    Ok(value)
}

fn handle_save(
    mut call: ProductOperationCall,
    request: ClosedJsonRequest,
) -> ProductOperationResult {
    let fields = request_object(&request)?;
    reject_unknown(fields, &["target", "destination"], "result_rejected")?;
    require_fields(fields, &["target"], "result_rejected")?;
    check_wire_target(fields.get("target").unwrap_or(&Value::Null))?;
    let destination = match fields.get("destination") {
        None => None,
        Some(Value::String(destination)) if !destination.is_empty() => {
            Some(PathBuf::from(destination))
        }
        Some(_) => {
            return Err(Refusal::invalid(
                "result_rejected",
                "destination must be a nonempty string",
            ));
        }
    };
    let receipt = call.persistence()?.save(destination)?;
    let snapshot = call.observation().snapshot();
    let destination = receipt.destination.clone();
    let mut value = snapshot_identity(&snapshot);
    value["destination"] = json!(destination);
    value["checkpoint"] = json!(receipt.checkpoint);
    value["saved"] = json!(true);
    Ok(value)
}

fn handle_load(
    mut call: ProductOperationCall,
    request: ClosedJsonRequest,
) -> ProductOperationResult {
    let fields = request_object(&request)?;
    reject_unknown(fields, &["target", "source"], "result_rejected")?;
    require_fields(fields, &["target", "source"], "result_rejected")?;
    check_wire_target(fields.get("target").unwrap_or(&Value::Null))?;
    let source = nonempty_string(fields, "source", "load_rejected")?;
    // Persistence refusals already carry load_rejected; a failed load leaves
    // live state, revision and checkpoint unchanged by facet contract.
    let (receipt, record_count) = call.persistence()?.load(PathBuf::from(&source))?;
    let snapshot = call.observation().snapshot();
    let history = snapshot_history(&snapshot);
    let mut value = snapshot_identity(&snapshot);
    value["source"] = json!(source);
    value["checkpoint"] = json!(receipt.checkpoint);
    value["records"] = json!(record_count);
    value["loaded"] = json!(true);
    value["history"] = history;
    Ok(value)
}

fn snapshot_history(snapshot: &SnapshotView) -> Value {
    json!({"undoDepth": snapshot.undo_depth, "redoDepth": snapshot.redo_depth})
}

// --- success-result schema validation ---------------------------------------

/// Minimal validator for the declared-schema subset above: object/array/
/// string/integer/boolean types, properties, required, additionalProperties,
/// enum, items, oneOf and minLength. A handler result that violates its
/// declared schema is a composition defect, refused before it reaches any
/// caller.
pub fn validate_result_against_schema(result: &Value, schema: &Value) -> Result<(), String> {
    check_node(result, schema, "$")
}

fn check_node(value: &Value, schema: &Value, path: &str) -> Result<(), String> {
    if let Some(options) = schema.get("oneOf").and_then(Value::as_array) {
        let mut matched = 0;
        let mut first_error = String::new();
        for option in options {
            match check_node(value, option, path) {
                Ok(()) => matched += 1,
                Err(error) => {
                    if first_error.is_empty() {
                        first_error = error;
                    }
                }
            }
        }
        if matched == 1 {
            return Ok(());
        }
        if matched > 1 {
            return Err(format!("{path} matches more than one declared variant"));
        }
        return Err(format!("{path} matches no declared variant: {first_error}"));
    }
    if let Some(expected) = schema.get("enum").and_then(Value::as_array) {
        if !expected.contains(value) {
            return Err(format!("{path} is not one of the declared values"));
        }
    }
    if let Some(minimum) = schema.get("minLength").and_then(Value::as_u64) {
        let length = value.as_str().map(str::len).unwrap_or(usize::MAX);
        if (length as u64) < minimum {
            return Err(format!("{path} is shorter than declared"));
        }
    }
    let Some(kind) = schema.get("type").and_then(Value::as_str) else {
        return Ok(());
    };
    match kind {
        "object" => {
            let fields = value
                .as_object()
                .ok_or_else(|| format!("{path} must be an object"))?;
            if schema.get("additionalProperties") == Some(&json!(false)) {
                let properties = schema
                    .get("properties")
                    .and_then(Value::as_object);
                if let Some(allowed) = properties {
                    for key in fields.keys() {
                        if !allowed.contains_key(key) {
                            return Err(format!("{path}.{key} is not declared"));
                        }
                    }
                }
            }
            if let Some(required) = schema.get("required").and_then(Value::as_array) {
                for key in required.iter().filter_map(Value::as_str) {
                    if !fields.contains_key(key) {
                        return Err(format!("{path} is missing {key:?}"));
                    }
                }
            }
            if let (Some(properties), Some(_)) = (
                schema.get("properties").and_then(Value::as_object),
                value.as_object(),
            ) {
                for (key, subschema) in properties {
                    if let Some(field) = fields.get(key) {
                        check_node(field, subschema, &format!("{path}.{key}"))?;
                    }
                }
            }
            Ok(())
        }
        "array" => {
            let items = value
                .as_array()
                .ok_or_else(|| format!("{path} must be an array"))?;
            if let Some(item_schema) = schema.get("items") {
                for (index, item) in items.iter().enumerate() {
                    check_node(item, item_schema, &format!("{path}[{index}]"))?;
                }
            }
            Ok(())
        }
        "string" => value
            .as_str()
            .map(|_| ())
            .ok_or_else(|| format!("{path} must be a string")),
        "integer" => value
            .as_u64()
            .map(|_| ())
            .ok_or_else(|| format!("{path} must be an integer")),
        "boolean" => value
            .as_bool()
            .map(|_| ())
            .ok_or_else(|| format!("{path} must be a boolean")),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    struct EmptyScope {
        snapshot: SnapshotView,
    }

    impl ObservationFacet for EmptyScope {
        fn snapshot(&self) -> SnapshotView {
            self.snapshot.clone()
        }
    }

    impl TransactionFacet for EmptyScope {
        fn apply_atomic(
            &mut self,
            _edits: Vec<NonvisualEdit>,
            _trial: bool,
        ) -> Result<TransactionReceipt, Refusal> {
            Err(Refusal::invalid("edit_rejected", "no state"))
        }
    }

    impl HistoryFacet for EmptyScope {
        fn undo(&mut self) -> Result<HistoryReceipt, Refusal> {
            Err(Refusal::invalid("empty_undo", "empty"))
        }
        fn redo(&mut self) -> Result<HistoryReceipt, Refusal> {
            Err(Refusal::invalid("empty_redo", "empty"))
        }
    }

    impl EvaluationFacet for EmptyScope {
        fn submit_current(
            &mut self,
            _snapshot: EvaluationSnapshot,
            _contract: ResultContract,
        ) -> EvaluationOutcome {
            EvaluationOutcome::Failed {
                job_id: "job-0".into(),
                code: "failed".into(),
                message: "no service".into(),
            }
        }
    }

    impl PersistenceFacet for EmptyScope {
        fn save(
            &mut self,
            _destination: Option<PathBuf>,
        ) -> Result<PersistenceReceipt, Refusal> {
            Err(Refusal::invalid("result_rejected", "no state"))
        }
        fn load(
            &mut self,
            _source: PathBuf,
        ) -> Result<(PersistenceReceipt, u64), Refusal> {
            Err(Refusal::invalid("load_rejected", "no state"))
        }
    }

    fn empty_snapshot() -> SnapshotView {
        SnapshotView {
            document_id: "nonvisual-document".into(),
            session_id: "nonvisual-session".into(),
            revision: 0,
            profile_name: "nonvisual-default".into(),
            records: vec![],
            record_counts_by_family: BTreeMap::new(),
            resource_root_names: vec![],
            provider_generation: 1,
            derived_results: vec![],
            undo_depth: 0,
            redo_depth: 0,
        }
    }

    #[test]
    fn seven_bindings_compose_with_closed_declarations() {
        let table = compose_table(vec![]).expect("canonical table composes");
        assert_eq!(table.len(), 7);
        for binding in &table {
            assert!(binding.declaration.request_schema.is_object());
            assert!(binding.declaration.success_result_schema.is_object());
            assert_eq!(binding.declaration.refusal_envelope, "Refusal");
            assert!(binding.declaration.required_facets.contains(Facet::Observation));
        }
    }

    #[test]
    fn duplicate_startup_binding_is_refused() {
        let table = table();
        let duplicate = OperationBinding {
            declaration: ClosedOperationDeclaration {
                name: table[0].declaration.name,
                request_schema: json!({"type": "object"}),
                success_result_schema: json!({"type": "object"}),
                refusal_envelope: "Refusal",
                required_facets: FacetSet::of(&[Facet::Observation]),
                mutability: Mutability::ReadOnly,
            },
            handler: handle_inspect,
        };
        let refused = match compose_table(vec![duplicate]) {
            Ok(_) => panic!("duplicate binding must be refused"),
            Err(refused) => refused,
        };
        assert_eq!(refused.code, "duplicate_operation");
    }

    #[test]
    fn history_is_withheld_from_trial_scopes() {
        let mut scope = EmptyScope {
            snapshot: empty_snapshot(),
        };
        let mut call = ProductOperationCall::mint(
            &mut scope,
            FacetSet::of(&[Facet::Observation, Facet::History]),
            true,
        );
        let refused = match call.history() {
            Ok(_) => panic!("trial history must be refused"),
            Err(refused) => refused,
        };
        assert!(format!("{refused:?}").contains("trial_history_unsupported"));
    }

    #[test]
    fn undeclared_facets_are_unavailable() {
        let mut scope = EmptyScope {
            snapshot: empty_snapshot(),
        };
        let mut call =
            ProductOperationCall::mint(&mut scope, FacetSet::of(&[Facet::Observation]), false);
        assert!(call.transaction().is_err());
        assert!(call.history().is_err());
        assert!(call.evaluation().is_err());
        assert!(call.persistence().is_err());
        assert_eq!(call.observation().snapshot().revision, 0);
    }

    #[test]
    fn inspect_reads_without_mutation() {
        let mut scope = EmptyScope {
            snapshot: empty_snapshot(),
        };
        let call = ProductOperationCall::mint(
            &mut scope,
            FacetSet::of(&[Facet::Observation]),
            false,
        );
        let result = handle_inspect(call, ClosedJsonRequest(json!({}))).expect("inspect reads");
        validate_result_against_schema(&result, &table()[0].declaration.success_result_schema)
            .expect("inspect result matches its schema");
        assert_eq!(result["records"], json!([]));
    }

    #[test]
    fn unknown_fields_and_bad_fences_are_refused() {
        let mut scope = EmptyScope {
            snapshot: empty_snapshot(),
        };
        let call = ProductOperationCall::mint(
            &mut scope,
            FacetSet::of(&[Facet::Observation]),
            false,
        );
        assert!(
            handle_inspect(call, ClosedJsonRequest(json!({"bogus": 1}))).is_err()
        );
        let mut scope = EmptyScope {
            snapshot: empty_snapshot(),
        };
        let call = ProductOperationCall::mint(
            &mut scope,
            FacetSet::of(&[Facet::Observation]),
            false,
        );
        assert!(
            handle_inspect(
                call,
                ClosedJsonRequest(json!({"target": {"documentId": "x"}})),
            )
            .is_err()
        );
    }

    #[test]
    fn provider_failure_is_the_failed_disposition() {
        struct FailedScope {
            snapshot: SnapshotView,
        }
        impl ObservationFacet for FailedScope {
            fn snapshot(&self) -> SnapshotView {
                self.snapshot.clone()
            }
        }
        impl TransactionFacet for FailedScope {
            fn apply_atomic(
                &mut self,
                _edits: Vec<NonvisualEdit>,
                _trial: bool,
            ) -> Result<TransactionReceipt, Refusal> {
                unreachable!()
            }
        }
        impl HistoryFacet for FailedScope {
            fn undo(&mut self) -> Result<HistoryReceipt, Refusal> {
                unreachable!()
            }
            fn redo(&mut self) -> Result<HistoryReceipt, Refusal> {
                unreachable!()
            }
        }
        impl EvaluationFacet for FailedScope {
            fn submit_current(
                &mut self,
                _snapshot: EvaluationSnapshot,
                _contract: ResultContract,
            ) -> EvaluationOutcome {
                EvaluationOutcome::Failed {
                    job_id: "job-9".into(),
                    code: "nonvisual.provider_failed".into(),
                    message: "the provider call failed".into(),
                }
            }
        }
        impl PersistenceFacet for FailedScope {
            fn save(
                &mut self,
                _destination: Option<PathBuf>,
            ) -> Result<PersistenceReceipt, Refusal> {
                unreachable!()
            }
            fn load(
                &mut self,
                _source: PathBuf,
            ) -> Result<(PersistenceReceipt, u64), Refusal> {
                unreachable!()
            }
        }
        let table = table();
        let evaluate = table
            .iter()
            .find(|binding| binding.declaration.name == "nonvisual.evaluate")
            .expect("declared");
        let mut scope = FailedScope {
            snapshot: empty_snapshot(),
        };
        let request = ClosedJsonRequest(json!({
            "target": {"documentId": "d", "sessionId": "s", "revision": 0},
            "operation": "nonvisual.summarize",
        }));
        let result = evaluate
            .invoke(&mut scope, false, request)
            .expect("failure is a success envelope");
        assert_eq!(result["disposition"], json!("failed"));
        assert!(result.get("result").is_none());
        assert!(result.get("code").is_none());
        assert!(result.get("message").is_none());
        validate_result_against_schema(&result, &evaluate.declaration.success_result_schema)
            .expect("failed envelope matches its schema");
        let mut invalid = result.clone();
        invalid["code"] = json!("nonvisual.provider_failed");
        assert!(
            validate_result_against_schema(
                &invalid,
                &evaluate.declaration.success_result_schema,
            )
            .is_err()
        );
    }

    #[test]
    fn validator_covers_one_of_and_min_length() {
        let schema = json!({"oneOf": [
            {"type": "object", "properties": {"a": {"type": "string", "minLength": 1}},
             "required": ["a"], "additionalProperties": false},
            {"type": "object", "properties": {"b": {"type": "integer"}},
             "required": ["b"], "additionalProperties": false},
        ]});
        assert!(validate_result_against_schema(&json!({"a": "x"}), &schema).is_ok());
        assert!(validate_result_against_schema(&json!({"a": ""}), &schema).is_err());
        assert!(validate_result_against_schema(&json!({"b": 1}), &schema).is_ok());
        assert!(validate_result_against_schema(&json!({"c": 1}), &schema).is_err());
    }

    #[test]
    fn inspect_projects_live_derived_results() {
        let mut snapshot = empty_snapshot();
        snapshot.derived_results = vec![DerivedResult {
            name: "nonvisual.summarize".into(),
            source_revision: 2,
            provider_generation: 1,
            disposition: "current".into(),
        }];
        let mut scope = EmptyScope { snapshot };
        let call = ProductOperationCall::mint(
            &mut scope,
            FacetSet::of(&[Facet::Observation]),
            false,
        );
        let result = handle_inspect(call, ClosedJsonRequest(json!({}))).expect("inspect reads");
        assert_eq!(
            result["derivedResults"],
            json!([{"name": "nonvisual.summarize", "sourceRevision": 2,
                    "providerGeneration": 1, "disposition": "current"}])
        );
        validate_result_against_schema(&result, &table()[0].declaration.success_result_schema)
            .expect("inspect with derived results matches schema");
    }

    #[test]
    fn fence_attestation_reports_current_triple() {
        let live = WireTarget {
            document_id: "d".into(),
            session_id: "s".into(),
            revision: 3,
        };
        let stale = WireTarget {
            revision: 2,
            ..live.clone()
        };
        assert!(attest_fence(&live, &live).is_ok());
        let refused = attest_fence(&stale, &live).expect_err("stale refused");
        assert!(format!("{refused:?}").contains("stale_target"));
    }
}
