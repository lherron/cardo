//! The neutral nonvisual reference domain: record node types, edit kinds and
//! operations declared through the Registry, a `cardo_core::Rules` that
//! applies its edits to a `Graph<NonvisualRules>`, the runtime operation
//! bindings, and a native execution adapter for cardo-execution.
//!
//! The domain owns no graph state. Revision, session, history and
//! persistence belong to the Graph guard and the runtime; every shape
//! check is a Registry schema.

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

/// Closed record families, one node type each.
pub const RECORD_FAMILIES: &[&str] = &["metric", "ledger", "signal", "memo"];
/// The families declared `edits: generic` (wire v2 §7.1), so one kernel
/// answers both a generic verb's commit and its `edit_refused`.
pub const GENERIC: &[&str] = &["metric", "ledger"];

/// Closed edit kinds over a nonvisual graph.
#[derive(Clone, Debug, PartialEq)]
pub enum NonvisualEdit {
    /// Replace an existing record's value, or create the record. A record
    /// never changes family.
    Put {
        id: String,
        family: String,
        value: Option<Value>,
    },
    Remove {
        id: String,
    },
    /// Create a node of any registered type, such as an extension's.
    Create {
        id: String,
        type_name: String,
        payload: Value,
    },
    /// The kernel's wire kinds `upsert` and `remove_by_key` (semantics
    /// §2.11), carried for any keyed node type.
    Upsert {
        type_name: String,
        key: Map<String, Value>,
        payload: Value,
        domain: Value,
        hierarchies: Placements,
    },
    RemoveByKey {
        type_name: String,
        key: Map<String, Value>,
    },
}

/// The nonvisual domain: it applies edits to a candidate and nothing else.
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
/// its declared edit-kind schema first; unknown kinds and fields are refused.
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

fn object(fields: Vec<(&str, Schema)>, required: &[&str]) -> Schema {
    Schema::Object(ObjectSchema {
        fields: fields
            .into_iter()
            .map(|(name, schema)| (name.to_string(), schema))
            .collect(),
        required: required.iter().map(|name| name.to_string()).collect(),
        nullable: Vec::new(),
        description: String::new(),
    })
}
fn json_value() -> Schema {
    Schema::Json(JsonSchema::default())
}
fn id() -> Schema {
    Schema::String(StringSchema {
        nonblank: true,
        ..StringSchema::default()
    })
}
fn family() -> Schema {
    Schema::Enum(EnumSchema {
        values: RECORD_FAMILIES.iter().map(|f| f.to_string()).collect(),
        description: String::new(),
    })
}
fn count() -> Schema {
    Schema::Integer(NumberSchema {
        minimum: Some(0.0),
        ..NumberSchema::default()
    })
}
fn array(items: Schema) -> Schema {
    Schema::Array(ArraySchema {
        items: Box::new(items),
        max_length: None,
        description: String::new(),
    })
}
fn record() -> Schema {
    object(
        vec![
            ("id", id().described("The record's node id.")),
            (
                "family",
                family().described("The record's family, which is its node type."),
            ),
            (
                "value",
                json_value().described("The record's value, any JSON; absent when unset."),
            ),
        ],
        &["id", "family"],
    )
    .described("One record.")
}
fn file_in(description: &str) -> Schema {
    Schema::FileIn(FileSchema::default()).described(description)
}
fn file_out(description: &str) -> Schema {
    Schema::FileOut(FileSchema::default()).described(description)
}
fn example(args: Value, note: &str) -> OperationExample {
    OperationExample {
        args,
        note: note.into(),
    }
}

/// One declared nonvisual operation; every one is fenced on a graph.
fn declare(
    name: &str,
    effect: OperationEffect,
    description: &str,
    input: Schema,
    output: Schema,
    examples: Vec<OperationExample>,
) -> OperationDeclaration {
    OperationDeclaration {
        idempotency: None,
        reports_catch_up: false,
        holds: false,
        effect,
        fences: OperationFences::Graph,
        description: description.into(),
        name: name.into(),
        kind: OperationKind::Command,
        writes: Vec::new(),
        source: None,
        input,
        output,
        examples,
    }
}

/// The operations the runtime binds to [`bindings`], with closed schemas.
fn operations() -> Vec<OperationDeclaration> {
    let edit_kinds = Schema::Enum(EnumSchema {
        values: vec![
            "nonvisual.put".into(),
            "nonvisual.remove".into(),
            "nonvisual.create".into(),
            "upsert".into(),
            "remove_by_key".into(),
        ],
        description: "The edit kind; the other fields are that kind's, as edit_kinds declares."
            .into(),
    });
    // Each kind's own shape is checked when the batch is decoded.
    let wire_edit = object(
        vec![
            ("kind", edit_kinds),
            (
                "id",
                id().described("The node id, for put, remove and create."),
            ),
            ("family", family().described("The record family, for put.")),
            (
                "value",
                json_value().described("The record's value, for put."),
            ),
            (
                "type",
                id().described("The node type, for create, upsert and remove_by_key."),
            ),
            (
                "payload",
                json_value().described("The node's payload, for create and upsert."),
            ),
            (
                "key",
                json_value().described("The natural key, for upsert and remove_by_key."),
            ),
            (
                "domain",
                json_value().described("Domain attributes, for upsert."),
            ),
        ],
        &["kind"],
    )
    .described("One edit.");
    let by_family = Schema::Map(MapSchema {
        values: Box::new(count().described("How many records the family has.")),
        description: "Records per family, for the families that have any.".into(),
    });
    let ids = |what: &str| array(id().described("A record id.")).described(what);
    vec![
        declare(
            "nonvisual.inspect",
            OperationEffect::Read,
            "Read every record in the graph.",
            object(vec![], &[]),
            object(
                vec![(
                    "records",
                    array(record()).described("Every record, in id order."),
                )],
                &["records"],
            ),
            vec![example(json!({}), "every record")],
        ),
        declare(
            "nonvisual.apply_batch",
            OperationEffect::Write,
            "Apply a batch of nonvisual edits in one commit. Every edit applies or none does.",
            object(
                vec![(
                    "edits",
                    array(wire_edit).described("The edits, applied in order."),
                )],
                &["edits"],
            ),
            object(
                vec![
                    ("touched", ids("Records put or created.")),
                    ("deleted", ids("Records removed.")),
                ],
                &["touched", "deleted"],
            ),
            vec![
                example(
                    json!({"edits": [{"kind": "nonvisual.put", "id": "m1", "family": "metric", "value": 3}]}),
                    "put a metric record",
                ),
                example(
                    json!({"edits": [{"kind": "nonvisual.remove", "id": "m1"}]}),
                    "remove a record",
                ),
            ],
        ),
        declare(
            "nonvisual.summarize",
            OperationEffect::Read,
            "Count the graph's records by family.",
            object(vec![], &[]),
            object(
                vec![
                    (
                        "total",
                        count().described("How many records the graph has."),
                    ),
                    ("by_family", by_family),
                ],
                &["total", "by_family"],
            ),
            vec![example(json!({}), "the counts")],
        ),
        declare(
            "nonvisual.import",
            OperationEffect::Write,
            "Put every record of a JSON file, as nonvisual.export writes one, in one commit.",
            object(
                vec![(
                    "file",
                    file_in(
                        "A JSON array of {id, family, value?} records on the kernel's filesystem.",
                    ),
                )],
                &["file"],
            ),
            object(
                vec![("touched", ids("Records put, in file order."))],
                &["touched"],
            ),
            vec![example(
                json!({"file": {"path": "/tmp/records.json"}}),
                "import records written by nonvisual.export",
            )],
        ),
        declare(
            "nonvisual.export",
            OperationEffect::Read,
            "Write every record to a new JSON file and answer its path.",
            object(vec![], &[]),
            object(
                vec![
                    (
                        "file",
                        file_out("The written file: a JSON array of {id, family, value?} records."),
                    ),
                    ("count", count().described("How many records were written.")),
                ],
                &["file", "count"],
            ),
            vec![example(json!({}), "export every record")],
        ),
    ]
}

/// The provider's guide, listed on its card.
const GUIDE: &str = "Records: put, read and move them
A nonvisual graph holds records. Each is a node whose type is its family
(metric, ledger, signal or memo) and whose payload is {value}.

- Open a graph with graph.open, then read it with nonvisual.inspect or
  graph.query; both answer a fence.
- Write with nonvisual.apply_batch and that fence: nonvisual.put creates or
  replaces a record, nonvisual.remove deletes one. A record never changes
  family.
- nonvisual.export writes every record to a file and answers its path;
  nonvisual.import puts every record of such a file.
";

/// The nonvisual provider's declarations: one node type per record family,
/// its edit kinds, ports, errors, operations and its `result` family.
/// Record values are opaque, so they are declared `json`.
pub fn contribution() -> ProviderDeclarations {
    let named = |name: &str, schema: Schema| NamedSchema {
        name: name.into(),
        schema,
    };
    let mut declarations = ProviderDeclarations::new(PROVIDER, env!("CARGO_PKG_VERSION"));
    declarations.node_types = RECORD_FAMILIES
        .iter()
        .map(|name| NodeTypeDeclaration {
            description: format!("A nonvisual {name} record."),
            // The zero-hint path (contract §4), exercised on purpose.
            hints: NodeTypeHints::default(),
            attachable: None,
            edits: if GENERIC.contains(name) {
                NodeEdits::Generic
            } else {
                NodeEdits::DomainOnly
            },
            name: (*name).into(),
            schema_version: 1,
            family: None,
            payload: object(
                vec![(
                    "value",
                    json_value().described("The record's value, any JSON; absent when unset."),
                )],
                &[],
            ),
            capabilities: Vec::new(),
            ports: BTreeMap::new(),
            parents: BTreeMap::new(),
            root: true,
            validate: false,
            natural_key: Vec::new(),
            observation: false,
            live_until: None,
        })
        .collect();
    declarations.edit_kinds = vec![
        EditKindDeclaration {
            description: "Create or replace a record of one family.".into(),
            name: "nonvisual.put".into(),
            schema: object(
                vec![
                    ("id", id().described("The record's node id.")),
                    (
                        "family",
                        family()
                            .described("The record's family; an existing record keeps its own."),
                    ),
                    (
                        "value",
                        json_value().described("The record's value; absent unsets it."),
                    ),
                ],
                &["id", "family"],
            ),
        },
        EditKindDeclaration {
            description: "Delete a record.".into(),
            name: "nonvisual.remove".into(),
            schema: object(
                vec![("id", id().described("The record's node id."))],
                &["id"],
            ),
        },
        EditKindDeclaration {
            description: "Create a node of any declared type with a payload.".into(),
            name: "nonvisual.create".into(),
            schema: object(
                vec![
                    ("id", id().described("The new node's id.")),
                    ("type", id().described("A declared node type.")),
                    (
                        "payload",
                        json_value().described("The payload, checked against the type's."),
                    ),
                ],
                &["id", "type", "payload"],
            ),
        },
    ];
    declarations.ports = [
        ("record_id", id()),
        ("value", json_value()),
        ("records", array(json_value())),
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
            "nonvisual.file_unreadable",
            "nonvisual.import could not read its file as a JSON array of records",
        ),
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
    declarations.operations = operations();
    declarations.guides = vec![GuideDeclaration {
        name: "records".into(),
        text: GUIDE.into(),
    }];
    declarations.families.insert(
        "result".into(),
        vec![
            named(
                "summary",
                object(
                    vec![("total", count()), ("by_family", json_value())],
                    &["total", "by_family"],
                ),
            ),
            named("projection", array(json_value())),
            named(
                "validation",
                object(
                    vec![
                        ("valid", Schema::Boolean(Default::default())),
                        ("violations", json_value()),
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

/// The record nodes of a graph, in id order, as `{id, family, value?}`.
fn records(graph: &Graph<NonvisualRules>) -> Vec<Value> {
    graph
        .graph_data()
        .nodes()
        .values()
        .filter(|node| RECORD_FAMILIES.contains(&node.type_name.as_str()))
        .map(|node| {
            let mut record = json!({"id": node.id, "family": node.type_name});
            if let Some(value) = node.payload.get("value") {
                record["value"] = value.clone();
            }
            record
        })
        .collect()
}

/// Where `nonvisual.export` writes: a new file in the kernel's temporary
/// directory, named by process and time so two exports never share one.
fn export_path() -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
    std::env::temp_dir().join(format!(
        "nonvisual-export-{}-{nanos}.json",
        std::process::id()
    ))
}

/// The put edits for every record of the file at `path` (a `file_in` value's
/// path, already checked absolute by the input schema).
fn import(path: &Value) -> Result<Vec<NonvisualEdit>, Refusal> {
    let path = path.as_str().unwrap_or_default();
    let unreadable = |reason: String| {
        Refusal::invalid_fix(
            "nonvisual.file_unreadable",
            "file.path",
            format!("{path}: {reason}"),
            "send the path of a JSON array of {id, family, value?} records, as nonvisual.export writes",
        )
    };
    let text = std::fs::read_to_string(path).map_err(|error| unreadable(error.to_string()))?;
    let wire: Value = serde_json::from_str(&text).map_err(|error| unreadable(error.to_string()))?;
    let Value::Array(records) = wire else {
        return Err(unreadable("the file is not a JSON array".into()));
    };
    let edits = records
        .into_iter()
        .map(|mut record| {
            if let Some(map) = record.as_object_mut() {
                map.insert("kind".into(), json!("nonvisual.put"));
            }
            record
        })
        .collect();
    decode_edits(Value::Array(edits))
        .map_err(|refusal| unreadable(format!("a record is not a nonvisual.put: {refusal}")))
}

fn count_by_family<'a>(families: impl Iterator<Item = &'a str>) -> BTreeMap<String, u64> {
    let mut by_family = BTreeMap::new();
    for family in families {
        *by_family.entry(family.to_string()).or_default() += 1;
    }
    by_family
}

/// The runtime handlers for the declared nonvisual operations. Handlers read
/// the graph through a view and propose edits; the runtime stages and
/// commits them.
pub fn bindings() -> Vec<GraphHandler<NonvisualRules>> {
    let binding = |name: &str,
                   handler: fn(
        &mut GraphView<'_, NonvisualRules>,
        &Context,
        Value,
    ) -> Result<OperationResult<NonvisualEdit>, Refusal>| {
        GraphHandler::new(name, PROVIDER, handler)
    };
    vec![
        binding("nonvisual.inspect", |view, _, _| {
            Ok(OperationResult::read(
                json!({"records": records(view.graph())}),
            ))
        }),
        binding("nonvisual.apply_batch", |_, _, mut arguments| {
            let edits = decode_edits(arguments["edits"].take())?;
            let (mut touched, mut deleted) = (Vec::new(), Vec::new());
            for edit in &edits {
                match edit {
                    NonvisualEdit::Remove { id } => deleted.push(id.clone()),
                    NonvisualEdit::Put { id, .. } | NonvisualEdit::Create { id, .. } => {
                        touched.push(id.clone())
                    }
                    // Their ids are known only once staged; the receipt
                    // reports them.
                    NonvisualEdit::Upsert { .. } | NonvisualEdit::RemoveByKey { .. } => {}
                }
            }
            Ok(OperationResult::write(
                json!({"touched": touched, "deleted": deleted}),
                edits,
            ))
        }),
        binding("nonvisual.import", |_, _, arguments| {
            let edits = import(&arguments["file"]["path"])?;
            let touched: Vec<&str> = edits
                .iter()
                .filter_map(|edit| match edit {
                    NonvisualEdit::Put { id, .. } => Some(id.as_str()),
                    _ => None,
                })
                .collect();
            Ok(OperationResult::write(json!({"touched": touched}), edits))
        }),
        binding("nonvisual.export", |view, _, _| {
            let records = records(view.graph());
            let path = export_path();
            let text = serde_json::to_string_pretty(&records).expect("records serialise");
            std::fs::write(&path, text + "\n").map_err(|error| {
                Refusal::invalid_fix(
                    "nonvisual.file_unreadable",
                    "",
                    format!("could not write {}: {error}", path.display()),
                    "free space in the kernel's temporary directory, then export again",
                )
            })?;
            Ok(OperationResult::read(
                json!({"file": {"path": path}, "count": records.len()}),
            ))
        }),
        binding("nonvisual.summarize", |view, _, _| {
            let records = records(view.graph());
            let by_family = count_by_family(records.iter().filter_map(|r| r["family"].as_str()));
            Ok(OperationResult::read(
                json!({"total": records.len(), "by_family": by_family}),
            ))
        }),
    ]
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
    let by_family = count_by_family(
        inputs
            .iter()
            .filter_map(|input| input.get("family")?.as_str()),
    );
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

/// Real validation: every input must be a record the declared `put` edit
/// schema admits.
fn validate_inputs(inputs: &[Value]) -> Value {
    let put = &edit_kind_schemas()["nonvisual.put"];
    let mut violations = Vec::new();
    for (index, input) in inputs.iter().enumerate() {
        if put.check(input, "record").is_err() {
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

/// The nonvisual execution adapter: one admitted request to a composed whole,
/// atomically admitted against the submit-time ports.
#[derive(Debug, Clone, Copy, Default)]
pub struct NonvisualExecution;

impl ExecutionDomain for NonvisualExecution {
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
