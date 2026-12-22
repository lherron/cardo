//! Provider declaration schema and provider-local validation.

use super::*;

/// Everything one provider contributes. The JSON form is the extension wire;
/// unknown keys are refused.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderDeclarations {
    /// The provider's unique name.
    pub provider: String,
    /// The provider's own version label. It may not be blank and is not otherwise
    /// interpreted.
    pub version: String,
    /// Opaque product data, retained in this registry generation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Map<String, Value>>,
    /// The module that provides it (wire 3.11): its interface provider and
    /// its programs' providers name the same module. Absent for built-ins
    /// and providers compiled into a kernel.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub module: Option<String>,
    /// Named value checks the provider can run.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub checks: Vec<CheckDeclaration>,
    /// Node families: domain-attribute schemas shared by several types.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub node_families: Vec<NodeFamilyDeclaration>,
    /// Node types.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub node_types: Vec<NodeTypeDeclaration>,
    /// Hierarchies that nodes can be placed in.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hierarchies: Vec<HierarchyDeclaration>,
    /// Edit kinds the product's rules accept.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub edit_kinds: Vec<EditKindDeclaration>,
    /// Operations the provider answers.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub operations: Vec<OperationDeclaration>,
    /// Refusal codes the provider may return, with what each means.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<ErrorDeclaration>,
    /// Ports declared apart from any node type. A port reference uses the target type's
    /// own `ports`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ports: Vec<PortDeclaration>,
    /// Provider-meaning families keyed by family name (for example a
    /// product's routers or result kinds). The kernel only keeps them unique.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub families: BTreeMap<String, Vec<NamedSchema>>,
    /// Prose an operator reads by name (lattice §6.1): a directory's
    /// `guides/` files, or a provider's own.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub guides: Vec<GuideDeclaration>,
}

/// A named predicate over one JSON value that the provider implements.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckDeclaration {
    /// The check's name, unique across providers.
    pub name: String,
}

/// One guide: a name and its text. The card lists the name and first line.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuideDeclaration {
    /// The guide's name, unique across providers.
    pub name: String,
    /// The guide's whole text; blank text refuses the activation.
    pub text: String,
}

/// A declared call of an operation (lattice §6.1). `args` is checked against
/// the operation's input schema when the provider is enabled.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationExample {
    /// The call's arguments.
    pub args: Value,
    /// What the example shows; empty when not given.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub note: String,
}

/// A node family: the domain-attribute schema its node types share.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeFamilyDeclaration {
    /// The family's name, unique across providers.
    pub name: String,
    /// The object schema of the domain attributes.
    pub domain_attributes: Schema,
}

/// A node type: its schemas, where its nodes may sit and which edits it admits.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeTypeDeclaration {
    /// The type's name, unique across providers.
    pub name: String,
    /// Opaque product data; cardo only requires an object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Map<String, Value>>,
    /// The one schema version this snapshot interprets for the type.
    pub schema_version: u64,
    /// The node family whose domain-attribute schema applies, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub family: Option<String>,
    /// Must be an object schema.
    pub payload: Schema,
    /// Tags that a reference or a parent rule can target instead of the type's name.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<String>,
    /// Port name to result schema.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub ports: BTreeMap<String, Schema>,
    /// Hierarchy name to the allowed parents in it. A hierarchy absent here
    /// admits no parent for this type.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub parents: BTreeMap<String, Targets>,
    /// Whether the type may be a root in a hierarchy.
    #[serde(default)]
    pub root: bool,
    /// The providing extension declares a `validate` for this type, so a
    /// stage queues an extension check for each created or changed node.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub validate: bool,
    /// Payload or domain-attribute fields, in order, whose values identify a
    /// node of this type within a graph (spec §2.11). Each names a
    /// `string`, `integer`, `enum` or `boolean` field of exactly one layer.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub natural_key: Vec<String>,
    /// The type records a fact about an external system (spec §2.9). Only
    /// observation types may live in a rebuildable graph (§2.12).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub observation: bool,
    /// The domain attribute that ends an observation's membership of its
    /// live set (projections §4): an RFC 3339 time, or `null` for "live
    /// until removed". Ingest removes a node of this type once the time has
    /// passed, in the same commit as its upserts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_until: Option<String>,
    /// What a node of this type stands for, in prose; empty when not given.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// Advisory presentation hints (`docs/cardo-wire-v3.md` §4). Nothing in the kernel
    /// reads them; activation only checks the fields they name.
    #[serde(default, skip_serializing_if = "NodeTypeHints::is_empty")]
    pub hints: NodeTypeHints,
    /// Which edits may change a node of this type (`docs/cardo-wire-v3.md` §4): `generic`
    /// admits the kernel's `node.*` verbs (`docs/cardo-wire-v3.md` §14), which still commit
    /// through the rules' `validate`. Observation and `cardo.*` types may
    /// not declare it.
    #[serde(default, skip_serializing_if = "NodeEdits::is_domain_only")]
    pub edits: NodeEdits,
    /// A node of this type can be attached to (`docs/cardo-wire-v3.md` §29): the
    /// kernel answers `resource.attach` for it with a descriptor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attachable: Option<Attachable>,
}

/// How a host attaches to a node, and which payload fields invalidate an
/// issued descriptor when they change.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Attachable {
    /// How a host connects to the node.
    pub transport: AttachTransport,
    /// Declared payload fields, as dotted paths. A host asks for a new descriptor when
    /// one changes.
    #[serde(default)]
    pub fence: Vec<String>,
}

/// Closed. `canvas-stream` is reserved: it parses so activation can refuse it
/// as `transport_unsupported` until a kernel serves frames.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AttachTransport {
    /// Attach to a tmux window with a tmux client.
    TmuxAttach,
    /// A stream of rendered frames. Reserved: activation refuses it.
    CanvasStream,
}

/// A node type's presentation hints. Field names are dotted paths into the
/// payload, or `domain.<field>` for a family attribute.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeTypeHints {
    /// The field to show as the node's title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title_field: Option<String>,
    /// The fields to show in a summary, in order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub summary_fields: Vec<String>,
    /// The name of an icon, for the viewer to resolve.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub icon: Option<String>,
    /// The order in which to list nodes of this type.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort: Option<HintSort>,
}

impl NodeTypeHints {
    /// Whether no hint is given.
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
    /// Every field the hints name, with where it sits in `hints`
    /// (`summary_fields[1]`).
    pub fn located_fields(&self) -> impl Iterator<Item = (String, &String)> {
        let title = self.title_field.iter().map(|f| ("title_field".into(), f));
        let summary = self
            .summary_fields
            .iter()
            .enumerate()
            .map(|(index, f)| (format!("summary_fields[{index}]"), f));
        let sort = self
            .sort
            .iter()
            .map(|sort| ("sort.field".into(), &sort.field));
        title.chain(summary).chain(sort)
    }
}

/// The field and direction a viewer should sort by.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HintSort {
    /// The field to sort by.
    pub field: String,
    /// The direction to sort in.
    pub dir: SortDirection,
}

/// The direction of a sort hint.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SortDirection {
    /// Lowest first.
    Asc,
    /// Highest first.
    Desc,
}

/// Which edits may change a node of a type.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeEdits {
    /// Generic `node.*` operations are admitted, as well as the product's own edits.
    Generic,
    /// Generic `node.*` operations are refused.
    #[default]
    DomainOnly,
}

impl NodeEdits {
    /// Whether this is the default, `DomainOnly`.
    pub fn is_domain_only(&self) -> bool {
        *self == Self::DomainOnly
    }
}

/// Type names with this prefix belong to cardo itself. Only
/// [`Registry::enable_reserved`] may declare them.
pub const RESERVED_TYPE_PREFIX: &str = "cardo.";

/// The ingest runtime's cursor node type (ingest §3.2). It is the one
/// non-observation type a rebuildable graph admits.
pub const INGEST_CURSOR_TYPE: &str = "cardo.ingest_cursor";

/// What orders the children of one parent in an ordered hierarchy.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SortKey {
    /// The authored order key.
    Authored,
    /// One or more dotted domain-attribute paths, separated by commas. Siblings
    /// are compared by the values there, path by path, and then by id.
    Domain(String),
}

/// What deleting a parent does to its children in one hierarchy.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HierarchyOnDelete {
    /// Refuse the delete unless the same batch deletes or moves the children.
    #[default]
    Refuse,
    /// Delete the children too, at every depth.
    Cascade,
}

fn hierarchy_refuses(policy: &HierarchyOnDelete) -> bool {
    *policy == HierarchyOnDelete::Refuse
}

/// A named tree over a graph's nodes: each node has at most one parent in it.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HierarchyDeclaration {
    /// The hierarchy's name, unique across providers.
    pub name: String,
    /// Whether siblings have a declared order.
    #[serde(default)]
    pub ordered: bool,
    /// Required when ordered, refused when not.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort_key: Option<SortKey>,
    /// Deleting a parent refuses while children remain, unless cascading is declared.
    #[serde(default, skip_serializing_if = "hierarchy_refuses")]
    pub on_delete: HierarchyOnDelete,
}

/// One kind of edit the product's rules accept.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EditKindDeclaration {
    /// The edit kind's name, unique across providers.
    pub name: String,
    /// The shape of one edit of this kind.
    pub schema: Schema,
    /// What the edit does, in prose; empty when not given.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
}

/// One callable operation: its schemas, how it is addressed and how it runs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationDeclaration {
    /// Each call runs on its own, outside the write lane, bounded by `timeout`
    /// (lattice §3.10).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub long: bool,
    /// The bound on one long call, in seconds. Required, positive and finite when
    /// `long` is set; refused otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<f64>,
    /// The wire may answer this command after later requests (`docs/cardo-wire-v3.md` §28).
    #[serde(default)]
    pub holds: bool,
    /// The operation's name, unique across providers.
    pub name: String,
    /// For an ingest operation, the binding configuration's schema.
    pub input: Schema,
    /// The schema of the operation's result.
    pub output: Schema,
    /// Whether this is a command or an ingest operation.
    #[serde(default, skip_serializing_if = "OperationKind::is_command")]
    pub kind: OperationKind,
    /// An ingest operation's node types (ingest §3.1): its edits may
    /// only upsert or remove by key on these. Each has a natural key and a
    /// string `source` domain attribute, which the runtime stamps.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub writes: Vec<String>,
    /// Optional long-lived wake process for an ingest operation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<SourceDeclaration>,
    /// Whether the operation only reads (`docs/cardo-wire-v3.md` §4). Defaults to `write`,
    /// the conservative answer for a tool generator.
    #[serde(default, skip_serializing_if = "OperationEffect::is_write")]
    pub effect: OperationEffect,
    /// How the operation is addressed: `<mount>:<document_id>` or `<mount>`.
    #[serde(default, skip_serializing_if = "OperationFences::is_graph")]
    pub fences: OperationFences,
    /// What the operation does, in prose; empty when not given.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// The argument whose value keys a call for dedupe (`docs/cardo-wire-v3.md` §16).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency: Option<IdempotencyDeclaration>,
    /// An ingest operation whose every result carries `caught_up: bool`
    /// (projections §5). Only then does its graph have a
    /// `bootstrapping` flag; `more` keeps its scheduling meaning only.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub reports_catch_up: bool,
    /// Example calls, each checked against `input` when the provider is enabled.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub examples: Vec<OperationExample>,
    /// Retired names this operation succeeds (`docs/cardo-wire-v3.md` §4).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub replaces: Vec<String>,
    /// The refusal codes this operation may return (protocol 3.8).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<ErrorDeclaration>,
}

/// `field` names a top-level string input field; a settled key is kept for
/// `horizon_s` seconds (`docs/cardo-wire-v3.md` §16).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdempotencyDeclaration {
    /// The top-level string input field that holds the key.
    pub field: String,
    /// How long a settled key is remembered, in seconds; at least 1.
    #[serde(default = "IdempotencyDeclaration::default_horizon")]
    pub horizon_s: u64,
}

impl IdempotencyDeclaration {
    /// The horizon used when a declaration gives none: one hour, in seconds.
    pub const DEFAULT_HORIZON_S: u64 = 3600;

    /// Keys calls by `field`, with the default horizon.
    pub fn new(field: impl Into<String>) -> Self {
        Self {
            field: field.into(),
            horizon_s: Self::DEFAULT_HORIZON_S,
        }
    }

    fn default_horizon() -> u64 {
        Self::DEFAULT_HORIZON_S
    }
}

/// Whether an operation can change anything.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationEffect {
    /// The operation only reads.
    Read,
    /// The operation may change state.
    #[default]
    Write,
}

impl OperationEffect {
    /// Whether this is the default, `Write`.
    pub fn is_write(&self) -> bool {
        *self == Self::Write
    }
}

/// `document`: addressed to one graph (a write presents a fence on it, a
/// read names it in its arguments). `none`: addressed to the kernel alone; a
/// fence is refused.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationFences {
    /// Addressed to one graph.
    #[default]
    #[serde(rename = "document")]
    Graph,
    /// Addressed to the kernel; it takes no fence.
    None,
}

impl OperationFences {
    /// Whether this is the default, `Graph`.
    pub fn is_graph(&self) -> bool {
        *self == Self::Graph
    }
}

/// A long-lived process that tells an ingest operation when its source changed.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceDeclaration {
    /// The entry the host starts, under the process configuration it holds for the
    /// provider.
    pub entry: String,
}

/// A command runs on a snapshot; an ingest operation reads its source from a
/// cursor and never sees the graph (ingest §3.1).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationKind {
    /// Called by a client, with arguments, against the current state.
    #[default]
    Command,
    /// Run by the runtime for a feed, from the feed's stored cursor.
    Ingest,
}

impl OperationKind {
    /// Whether this is the default, `Command`.
    pub fn is_command(&self) -> bool {
        *self == Self::Command
    }
}

/// One refusal code and what it means.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErrorDeclaration {
    /// The code a refusal carries.
    pub code: String,
    /// When the code is returned and what it means.
    pub description: String,
}

/// A named output and the schema of its value.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortDeclaration {
    /// The port's name, unique across providers.
    pub name: String,
    /// The schema of the port's value.
    pub schema: Schema,
}

/// One entry in a family that a provider defines itself.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedSchema {
    /// The entry's name, unique within its family across providers.
    pub name: String,
    /// The entry's schema. What it describes is up to the provider.
    pub schema: Schema,
}

const BUILT_IN_FAMILIES: &[&str] = &[
    "node_family",
    "node_type",
    "hierarchy",
    "edit_kind",
    "operation",
    "error",
    "port",
];

impl ProviderDeclarations {
    /// Declarations that name a provider and declare nothing yet.
    pub fn new(provider: impl Into<String>, version: impl Into<String>) -> Self {
        Self {
            provider: provider.into(),
            version: version.into(),
            metadata: None,
            module: None,
            checks: Vec::new(),
            node_families: Vec::new(),
            node_types: Vec::new(),
            hierarchies: Vec::new(),
            edit_kinds: Vec::new(),
            operations: Vec::new(),
            errors: Vec::new(),
            ports: Vec::new(),
            families: BTreeMap::new(),
            guides: Vec::new(),
        }
    }

    /// Parses the extension wire form. Unknown keys and malformed schemas
    /// refuse the activation.
    pub fn from_json(wire: &Value) -> Result<Self, Refusal> {
        serde_json::from_value(wire.clone()).map_err(|error| Refusal::ActivationRefused {
            provider: wire
                .get("provider")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .into(),
            violations: vec![Violation::new("declarations", "wire", error.to_string())],
        })
    }

    /// The same JSON form that `from_json` reads.
    pub fn to_json(&self) -> Value {
        serde_json::to_value(self).expect("declarations serialise")
    }

    /// Checks this provider on its own, before composition.
    pub(super) fn check(&self) -> Vec<Violation> {
        let mut out = Vec::new();
        let blank = |path: &str, out: &mut Vec<Violation>| {
            out.push(violation(path, "blank_name", "the name is blank"))
        };
        if self.provider.trim().is_empty() {
            blank("provider", &mut out);
        }
        if self.version.trim().is_empty() {
            out.push(violation(
                "version",
                "blank_version",
                "the version is blank",
            ));
        }
        for family in &self.node_families {
            let path = format!("node_family:{}", family.name);
            if family.name.trim().is_empty() {
                blank(&path, &mut out);
            }
            object_schema(
                &family.domain_attributes,
                &format!("{path}.domain_attributes"),
                &mut out,
            );
        }
        let mut checks = BTreeSet::new();
        for check in &self.checks {
            if check.name.trim().is_empty() {
                blank("check", &mut out);
            }
            if !checks.insert(&check.name) {
                out.push(violation(
                    &format!("check:{}", check.name),
                    "collision",
                    "check is declared twice",
                ));
            }
        }
        for node_type in &self.node_types {
            let path = format!("node_type:{}", node_type.name);
            if node_type.name.trim().is_empty() {
                blank(&path, &mut out);
            }
            if node_type.schema_version == 0 {
                out.push(violation(
                    &path,
                    "schema_version",
                    "schema_version starts at 1",
                ));
            }
            object_schema(&node_type.payload, &format!("{path}.payload"), &mut out);
            if node_type.payload.holds_file(true) || node_type.payload.holds_file(false) {
                out.push(violation(
                    &format!("{path}.payload"),
                    "file_kind",
                    "a file kind belongs in an operation's input or output, not a node",
                ));
            }
            for capability in &node_type.capabilities {
                if capability.trim().is_empty() {
                    blank(&format!("{path}.capabilities"), &mut out);
                }
            }
            for (port, schema) in &node_type.ports {
                let port_path = format!("{path}.ports.{port}");
                if port.trim().is_empty() {
                    blank(&port_path, &mut out);
                }
                out.extend(schema.check_declaration(&port_path));
            }
            for (hierarchy, targets) in &node_type.parents {
                if targets
                    .types
                    .iter()
                    .chain(&targets.capabilities)
                    .any(|name| name.trim().is_empty())
                {
                    blank(&format!("{path}.parents.{hierarchy}"), &mut out);
                }
            }
        }
        for hierarchy in &self.hierarchies {
            let path = format!("hierarchy:{}", hierarchy.name);
            if hierarchy.name.trim().is_empty() {
                blank(&path, &mut out);
            }
            match (&hierarchy.sort_key, hierarchy.ordered) {
                (None, true) => out.push(violation(
                    &path,
                    "sort_key",
                    "an ordered hierarchy declares a sort key",
                )),
                (Some(_), false) => out.push(violation(
                    &path,
                    "sort_key",
                    "an unordered hierarchy has no sort key",
                )),
                (Some(SortKey::Domain(key)), true) if key.trim().is_empty() => {
                    out.push(violation(&path, "sort_key", "the domain sort key is blank"))
                }
                _ => {}
            }
        }
        let named = |family: &str, name: &str, schemas: &[&Schema], out: &mut Vec<Violation>| {
            let path = format!("{family}:{name}");
            if name.trim().is_empty() {
                blank(&path, out);
            }
            for schema in schemas {
                out.extend(schema.check_declaration(&path));
            }
        };
        for edit in &self.edit_kinds {
            named("edit_kind", &edit.name, &[&edit.schema], &mut out);
        }
        for operation in &self.operations {
            named(
                "operation",
                &operation.name,
                &[&operation.input, &operation.output],
                &mut out,
            );
            let path = format!("operation:{}", operation.name);
            if operation.input.holds_file(false) {
                out.push(violation(
                    &format!("{path}.input"),
                    "file_kind",
                    "file_out belongs in an operation's output",
                ));
            }
            if operation.output.holds_file(true) {
                out.push(violation(
                    &format!("{path}.output"),
                    "file_kind",
                    "file_in belongs in an operation's input",
                ));
            }
            for (index, example) in operation.examples.iter().enumerate() {
                let at = format!("{path}.examples[{index}].args");
                if let Err(refused) = operation.input.check(&example.args, &at) {
                    out.extend(refused.into_iter().map(|v| Violation {
                        rule: "example".into(),
                        message: format!("the example does not match the input: {}", v.message),
                        ..v
                    }));
                }
            }
        }
        for guide in &self.guides {
            let path = format!("guide:{}", guide.name);
            if guide.name.trim().is_empty() {
                blank(&path, &mut out);
            }
            if guide.text.trim().is_empty() {
                out.push(violation(&path, "blank_guide", "the guide's text is blank"));
            }
        }
        for error in &self.errors {
            named("error", &error.code, &[], &mut out);
        }
        for port in &self.ports {
            named("port", &port.name, &[&port.schema], &mut out);
        }
        for (family, entries) in &self.families {
            if family.trim().is_empty() {
                blank("families", &mut out);
            }
            if BUILT_IN_FAMILIES.contains(&family.as_str()) {
                out.push(violation(
                    &format!("families.{family}"),
                    "family_name",
                    "a provider family cannot shadow a built-in family",
                ));
            }
            for entry in entries {
                named(family, &entry.name, &[&entry.schema], &mut out);
            }
        }
        out
    }
}

/// The operations whose input has a field with no description (lattice
/// §6.1, rule `undescribed_argument`), one violation per field, at
/// `operations[i].input.<field>`. Protocol 3's `registry.enable` and
/// `registry.reload` refuse a provider with any.
pub fn undescribed_arguments(declarations: &ProviderDeclarations) -> Vec<Violation> {
    fn walk(schema: &Schema, path: &str, out: &mut Vec<Violation>) {
        match schema {
            Schema::Object(object) => {
                for (name, field) in &object.fields {
                    let at = format!("{path}.fields.{name}");
                    if field.description().trim().is_empty() {
                        out.push(
                            Violation::new(
                                &at,
                                "undescribed_argument",
                                format!("input field {name:?} has no description"),
                            )
                            .with_fix(Value::String(format!(
                                "give {name} a description: one sentence on what the value means"
                            ))),
                        );
                    }
                    walk(field, &at, out);
                }
            }
            Schema::Array(array) => walk(&array.items, &format!("{path}.items"), out),
            Schema::Map(map) => walk(&map.values, &format!("{path}.values"), out),
            _ => {}
        }
    }
    let mut out = Vec::new();
    for (index, operation) in declarations.operations.iter().enumerate() {
        let start = out.len();
        let prefix = format!("operations[{index}].");
        walk(&operation.input, &format!("{prefix}input"), &mut out);
        for violation in &mut out[start..] {
            let path = violation
                .path
                .strip_prefix(&prefix)
                .unwrap_or(&violation.path);
            violation.message = format!("{}: {path} has no description", operation.name);
        }
    }
    out
}

fn object_schema(schema: &Schema, path: &str, out: &mut Vec<Violation>) {
    if !matches!(schema, Schema::Object(_)) {
        out.push(violation(path, "kind", "must be an object schema"));
    }
    out.extend(schema.check_declaration(path));
}
