//! Provider declarations and graph operation bindings.

use super::*;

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
        errors: Vec::new(),
        replaces: Vec::new(),
        long: false,
        timeout: None,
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
        nullable_values: false,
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
/// and its edit kinds, ports, errors, operations, guide and `result` family.
/// A record's value may be any JSON, so it is declared `json`.
pub fn contribution() -> ProviderDeclarations {
    let named = |name: &str, schema: Schema| NamedSchema {
        name: name.into(),
        schema,
    };
    let mut declarations = ProviderDeclarations::new(PROVIDER, env!("CARGO_PKG_VERSION"));
    declarations.node_types = RECORD_FAMILIES
        .iter()
        .map(|name| NodeTypeDeclaration {
            metadata: None,
            description: format!("A nonvisual {name} record."),
            // Empty on purpose, so that clients are also tried on types
            // without presentation hints.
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
            "nonvisual.file_unwritable",
            "nonvisual.export could not write its file",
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

/// A new registry with only the nonvisual provider enabled.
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

pub(super) fn count_by_family<'a>(
    families: impl Iterator<Item = &'a str>,
) -> BTreeMap<String, u64> {
    let mut by_family = BTreeMap::new();
    for family in families {
        *by_family.entry(family.to_string()).or_default() += 1;
    }
    by_family
}

/// One handler for each declared operation. A handler reads the graph through
/// a view and proposes edits; the runtime stages and commits them.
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
                    "nonvisual.file_unwritable",
                    "",
                    format!("could not write {}: {error}", path.display()),
                    "make the kernel's temporary directory writable, with free space, then export again",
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
