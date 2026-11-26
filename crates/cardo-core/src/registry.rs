//! The Registry (spec §3.1) and the Context (§3.2).
//!
//! The Registry is data: declarations and the provider that owns each one. It
//! runs nothing. Rust providers declare statically; extensions declare the same
//! [`ProviderDeclarations`] as JSON when activated. Every enable, reload or
//! disable composes all providers into a new immutable snapshot at a higher
//! generation. A refused change leaves the current snapshot untouched, so a
//! provider is never partly registered.

use crate::Refusal;
use crate::schema::{DeclaredReference, Schema, Targets, Violation};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Everything one provider contributes. The JSON form is the extension wire;
/// unknown keys are refused.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderDeclarations {
    pub provider: String,
    pub version: String,
    /// Opaque product data, retained in this registry generation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Map<String, Value>>,
    /// The module that provides it (wire 3.11): its interface provider and
    /// its programs' providers name the same module. Absent for built-ins
    /// and providers compiled into a kernel.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub module: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub checks: Vec<CheckDeclaration>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub node_families: Vec<NodeFamilyDeclaration>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub node_types: Vec<NodeTypeDeclaration>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hierarchies: Vec<HierarchyDeclaration>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub edit_kinds: Vec<EditKindDeclaration>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub operations: Vec<OperationDeclaration>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<ErrorDeclaration>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ports: Vec<PortDeclaration>,
    /// Provider-meaning families keyed by family name (for example a
    /// product's routers or result kinds). The kernel only keeps them unique.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub families: BTreeMap<String, Vec<NamedSchema>>,
    /// Prose an operator reads by name (design §6.1): a directory's
    /// `guides/` files, or a provider's own.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub guides: Vec<GuideDeclaration>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckDeclaration {
    pub name: String,
}

/// One guide: a name and its text. The card lists the name and first line.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuideDeclaration {
    pub name: String,
    pub text: String,
}

/// A declared call of an operation (design §6.1). `args` is checked against
/// the operation's input schema when the provider is enabled.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationExample {
    pub args: Value,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub note: String,
}

/// An app's node family: the domain-attribute schema its node types share.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeFamilyDeclaration {
    pub name: String,
    pub domain_attributes: Schema,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeTypeDeclaration {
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
    /// live set (projections v1 §4): an RFC 3339 time, or `null` for "live
    /// until removed". Ingest removes a node of this type once the time has
    /// passed, in the same commit as its upserts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_until: Option<String>,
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
    pub transport: AttachTransport,
    #[serde(default)]
    pub fence: Vec<String>,
}

/// Closed. `canvas-stream` is reserved: it parses so activation can refuse it
/// as `transport_unsupported` until a kernel serves frames.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AttachTransport {
    TmuxAttach,
    CanvasStream,
}

/// A node type's presentation hints. Field names are dotted paths into the
/// payload, or `domain.<field>` for a family attribute.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeTypeHints {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title_field: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub summary_fields: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub icon: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort: Option<HintSort>,
}

impl NodeTypeHints {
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

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HintSort {
    pub field: String,
    pub dir: SortDirection,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SortDirection {
    Asc,
    Desc,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeEdits {
    Generic,
    #[default]
    DomainOnly,
}

impl NodeEdits {
    pub fn is_domain_only(&self) -> bool {
        *self == Self::DomainOnly
    }
}

/// Type names with this prefix belong to cardo itself. Only
/// [`Registry::enable_reserved`] may declare them.
pub const RESERVED_TYPE_PREFIX: &str = "cardo.";

/// The ingest runtime's cursor node type (ingest spec §3.2). It is the one
/// non-observation type a rebuildable graph admits.
pub const INGEST_CURSOR_TYPE: &str = "cardo.ingest_cursor";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SortKey {
    /// The authored order key.
    Authored,
    /// A key the app declares and computes; the kernel does not interpret it.
    Domain(String),
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HierarchyOnDelete {
    #[default]
    Refuse,
    Cascade,
}

fn hierarchy_refuses(policy: &HierarchyOnDelete) -> bool {
    *policy == HierarchyOnDelete::Refuse
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HierarchyDeclaration {
    pub name: String,
    #[serde(default)]
    pub ordered: bool,
    /// Required when ordered, refused when not.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort_key: Option<SortKey>,
    /// Deleting a parent refuses while children remain, unless cascading is declared.
    #[serde(default, skip_serializing_if = "hierarchy_refuses")]
    pub on_delete: HierarchyOnDelete,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EditKindDeclaration {
    pub name: String,
    pub schema: Schema,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationDeclaration {
    /// Independent call with its own timeout, in seconds (lattice §3.10).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub long: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<f64>,
    /// The wire may answer this command after later requests (`docs/cardo-wire-v3.md` §28).
    #[serde(default)]
    pub holds: bool,
    pub name: String,
    /// For an ingest operation, the binding configuration's schema.
    pub input: Schema,
    pub output: Schema,
    #[serde(default, skip_serializing_if = "OperationKind::is_command")]
    pub kind: OperationKind,
    /// An ingest operation's node types (ingest spec §3.1): its edits may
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
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// The argument whose value keys a call for dedupe (`docs/cardo-wire-v3.md` §16).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency: Option<IdempotencyDeclaration>,
    /// An ingest operation whose every result carries `caught_up: bool`
    /// (projections v1 §5). Only then does its graph have a
    /// `bootstrapping` flag; `more` keeps its scheduling meaning only.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub reports_catch_up: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub examples: Vec<OperationExample>,
    /// Retired names this operation succeeds (lattice v1 §7).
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
    pub field: String,
    #[serde(default = "IdempotencyDeclaration::default_horizon")]
    pub horizon_s: u64,
}

impl IdempotencyDeclaration {
    pub const DEFAULT_HORIZON_S: u64 = 3600;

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

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationEffect {
    Read,
    #[default]
    Write,
}

impl OperationEffect {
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
    #[default]
    #[serde(rename = "document")]
    Graph,
    None,
}

impl OperationFences {
    pub fn is_graph(&self) -> bool {
        *self == Self::Graph
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceDeclaration {
    pub entry: String,
}

/// A command runs on a snapshot; an ingest operation reads its source from a
/// cursor and never sees the graph (ingest spec §3.1).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationKind {
    #[default]
    Command,
    Ingest,
}

impl OperationKind {
    pub fn is_command(&self) -> bool {
        *self == Self::Command
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErrorDeclaration {
    pub code: String,
    pub description: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortDeclaration {
    pub name: String,
    pub schema: Schema,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedSchema {
    pub name: String,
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

    pub fn to_json(&self) -> Value {
        serde_json::to_value(self).expect("declarations serialise")
    }

    /// Checks this provider on its own, before composition.
    fn check(&self) -> Vec<Violation> {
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

/// The operations whose input has a field with no description (design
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

fn violation(path: &str, rule: &'static str, message: impl Into<String>) -> Violation {
    Violation::new(path, rule, message)
}

fn object_schema(schema: &Schema, path: &str, out: &mut Vec<Violation>) {
    if !matches!(schema, Schema::Object(_)) {
        out.push(violation(path, "kind", "must be an object schema"));
    }
    out.extend(schema.check_declaration(path));
}

/// One declaration and the provider that owns it (its handler identity).
#[derive(Clone, Debug, PartialEq)]
pub struct Entry<T> {
    pub provider: String,
    pub declaration: T,
}

/// Which layer of a node a reference field lives in.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Layer {
    DomainAttributes,
    Payload,
}

/// An immutable composed Registry at one generation. Share it through `Arc`.
#[derive(Clone, Debug, Default)]
pub struct RegistrySnapshot {
    generation: u64,
    providers: BTreeMap<String, String>,
    provider_metadata: BTreeMap<String, Map<String, Value>>,
    provider_modules: BTreeMap<String, String>,
    provider_directories: BTreeMap<String, PathBuf>,
    checks: BTreeMap<String, Entry<CheckDeclaration>>,
    node_families: BTreeMap<String, Entry<NodeFamilyDeclaration>>,
    node_types: BTreeMap<String, Entry<NodeTypeDeclaration>>,
    hierarchies: BTreeMap<String, Entry<HierarchyDeclaration>>,
    edit_kinds: BTreeMap<String, Entry<EditKindDeclaration>>,
    operations: BTreeMap<String, Entry<OperationDeclaration>>,
    errors: BTreeMap<String, Entry<ErrorDeclaration>>,
    ports: BTreeMap<String, Entry<PortDeclaration>>,
    families: BTreeMap<String, BTreeMap<String, Entry<NamedSchema>>>,
    guides: BTreeMap<String, Entry<GuideDeclaration>>,
}

fn require<'a, T>(
    map: &'a BTreeMap<String, Entry<T>>,
    family: &'static str,
    name: &str,
) -> Result<&'a Entry<T>, Refusal> {
    map.get(name).ok_or_else(|| Refusal::UnknownDeclaration {
        family,
        name: name.into(),
    })
}

impl RegistrySnapshot {
    pub fn generation(&self) -> u64 {
        self.generation
    }
    /// Provider name to provider version.
    pub fn providers(&self) -> &BTreeMap<String, String> {
        &self.providers
    }
    /// Metadata keyed by the loaded provider's identity.
    pub fn provider_metadata(&self) -> &BTreeMap<String, Map<String, Value>> {
        &self.provider_metadata
    }
    /// The module each module-provided provider names, by provider.
    pub fn provider_modules(&self) -> &BTreeMap<String, String> {
        &self.provider_modules
    }
    /// The loader-admitted canonical directory for this exact provider identity.
    /// Static, absent and disabled providers have no directory origin. The path
    /// belongs to this immutable generation; it does not snapshot resource files.
    pub fn provider_directory(&self, provider: &str) -> Option<&Path> {
        self.provider_directories
            .get(provider)
            .map(PathBuf::as_path)
    }
    pub fn checks(&self) -> &BTreeMap<String, Entry<CheckDeclaration>> {
        &self.checks
    }
    /// The read-only Python registry projection, sent once per generation.
    pub fn to_json(&self) -> Value {
        let providers: Map<String, Value> = self.providers.iter().map(|(name, version)| {
            let types: Map<String, Value> = self.node_types.iter()
                .filter(|(_, entry)| &entry.provider == name)
                .map(|(name, entry)| {
                    let mut declaration = serde_json::to_value(&entry.declaration).expect("type declaration");
                    declaration["metadata"] = serde_json::json!(entry.declaration.metadata.clone().unwrap_or_default());
                    (name.clone(), declaration)
                })
                .collect();
            (name.clone(), serde_json::json!({"identity":name,"version":version,
                "metadata":self.provider_metadata.get(name).cloned().unwrap_or_default(),"types":types}))
        }).collect();
        serde_json::json!({"generation":self.generation,"providers":providers})
    }
    pub fn node_families(&self) -> &BTreeMap<String, Entry<NodeFamilyDeclaration>> {
        &self.node_families
    }
    pub fn node_types(&self) -> &BTreeMap<String, Entry<NodeTypeDeclaration>> {
        &self.node_types
    }
    pub fn hierarchies(&self) -> &BTreeMap<String, Entry<HierarchyDeclaration>> {
        &self.hierarchies
    }
    pub fn edit_kinds(&self) -> &BTreeMap<String, Entry<EditKindDeclaration>> {
        &self.edit_kinds
    }
    pub fn operations(&self) -> &BTreeMap<String, Entry<OperationDeclaration>> {
        &self.operations
    }
    pub fn errors(&self) -> &BTreeMap<String, Entry<ErrorDeclaration>> {
        &self.errors
    }
    pub fn ports(&self) -> &BTreeMap<String, Entry<PortDeclaration>> {
        &self.ports
    }
    pub fn families(&self) -> &BTreeMap<String, BTreeMap<String, Entry<NamedSchema>>> {
        &self.families
    }
    pub fn guides(&self) -> &BTreeMap<String, Entry<GuideDeclaration>> {
        &self.guides
    }

    /// The type only if this snapshot interprets exactly `schema_version`.
    /// `None` means a node of this type and version is unavailable content.
    pub fn node_type(
        &self,
        name: &str,
        schema_version: u64,
    ) -> Option<&Entry<NodeTypeDeclaration>> {
        self.node_types
            .get(name)
            .filter(|entry| entry.declaration.schema_version == schema_version)
    }

    pub fn require_node_type(&self, name: &str) -> Result<&Entry<NodeTypeDeclaration>, Refusal> {
        require(&self.node_types, "node_type", name)
    }
    pub fn require_hierarchy(&self, name: &str) -> Result<&Entry<HierarchyDeclaration>, Refusal> {
        require(&self.hierarchies, "hierarchy", name)
    }
    pub fn require_edit_kind(&self, name: &str) -> Result<&Entry<EditKindDeclaration>, Refusal> {
        require(&self.edit_kinds, "edit_kind", name)
    }
    pub fn require_operation(&self, name: &str) -> Result<&Entry<OperationDeclaration>, Refusal> {
        require(&self.operations, "operation", name)
    }
    pub fn require_error(&self, code: &str) -> Result<&Entry<ErrorDeclaration>, Refusal> {
        require(&self.errors, "error", code)
    }
    pub fn require_port(&self, name: &str) -> Result<&Entry<PortDeclaration>, Refusal> {
        require(&self.ports, "port", name)
    }
    pub fn require_family_entry(
        &self,
        family: &str,
        name: &str,
    ) -> Result<&Entry<NamedSchema>, Refusal> {
        self.families
            .get(family)
            .and_then(|entries| entries.get(name))
            .ok_or_else(|| Refusal::UnknownDeclaration {
                family: "family_entry",
                name: format!("{family}.{name}"),
            })
    }

    /// The domain-attribute schema of a node type, through its family.
    pub fn domain_attributes(&self, node_type: &str) -> Option<&Schema> {
        let family = self
            .node_types
            .get(node_type)?
            .declaration
            .family
            .as_ref()?;
        Some(
            &self
                .node_families
                .get(family)?
                .declaration
                .domain_attributes,
        )
    }

    /// Every declared reference field of a node type, in both layers.
    pub fn reference_fields(&self, node_type: &str) -> Option<Vec<(Layer, DeclaredReference<'_>)>> {
        let entry = self.node_types.get(node_type)?;
        let mut out = Vec::new();
        if let Some(schema) = self.domain_attributes(node_type) {
            out.extend(
                schema
                    .declared_references()
                    .into_iter()
                    .map(|field| (Layer::DomainAttributes, field)),
            );
        }
        out.extend(
            entry
                .declaration
                .payload
                .declared_references()
                .into_iter()
                .map(|field| (Layer::Payload, field)),
        );
        Some(out)
    }

    /// Checks one node's two schema-described layers. Refusals name
    /// `node_id.field`. An absent domain-attribute value checks as `{}`.
    pub fn check_node(
        &self,
        node_id: &str,
        type_name: &str,
        schema_version: u64,
        payload: &Value,
        domain_attributes: Option<&Value>,
    ) -> Result<(), Refusal> {
        let entry = self.node_type(type_name, schema_version).ok_or_else(|| {
            Refusal::UnknownDeclaration {
                family: "node_type",
                name: format!("{type_name}@{schema_version}"),
            }
        })?;
        let mut violations = Vec::new();
        if let Err(found) = entry.declaration.payload.check(payload, node_id) {
            violations.extend(found);
        }
        let empty = Value::Object(Map::new());
        match (self.domain_attributes(type_name), domain_attributes) {
            (Some(schema), value) => {
                if let Err(found) = schema.check(value.unwrap_or(&empty), node_id) {
                    violations.extend(found);
                }
            }
            (None, Some(value)) if value.as_object().is_none_or(|map| !map.is_empty()) => {
                violations.push(violation(
                    node_id,
                    "unknown_field",
                    format!("type {type_name:?} declares no domain attributes"),
                ));
            }
            (None, _) => {}
        }
        if violations.is_empty() {
            Ok(())
        } else {
            Err(Refusal::SchemaRefused { violations })
        }
    }

    fn compose<'a>(
        providers: impl IntoIterator<Item = &'a ProviderDeclarations>,
        generation: u64,
    ) -> Result<Self, Vec<Violation>> {
        let mut snapshot = Self {
            generation,
            ..Self::default()
        };
        let mut out = Vec::new();
        for declarations in providers {
            let provider = &declarations.provider;
            snapshot
                .providers
                .insert(provider.clone(), declarations.version.clone());
            let s = &mut snapshot;
            for item in &declarations.node_families {
                insert(
                    &mut s.node_families,
                    "node_family",
                    &item.name,
                    provider,
                    item,
                    &mut out,
                );
            }
            if let Some(metadata) = &declarations.metadata {
                s.provider_metadata
                    .insert(provider.clone(), metadata.clone());
            }
            if let Some(module) = &declarations.module {
                s.provider_modules.insert(provider.clone(), module.clone());
            }
            for item in &declarations.checks {
                insert(&mut s.checks, "check", &item.name, provider, item, &mut out);
            }
            for item in &declarations.node_types {
                insert(
                    &mut s.node_types,
                    "node_type",
                    &item.name,
                    provider,
                    item,
                    &mut out,
                );
            }
            for item in &declarations.hierarchies {
                insert(
                    &mut s.hierarchies,
                    "hierarchy",
                    &item.name,
                    provider,
                    item,
                    &mut out,
                );
            }
            for item in &declarations.edit_kinds {
                insert(
                    &mut s.edit_kinds,
                    "edit_kind",
                    &item.name,
                    provider,
                    item,
                    &mut out,
                );
            }
            for item in &declarations.operations {
                insert(
                    &mut s.operations,
                    "operation",
                    &item.name,
                    provider,
                    item,
                    &mut out,
                );
            }
            for item in &declarations.errors {
                insert(&mut s.errors, "error", &item.code, provider, item, &mut out);
            }
            for item in &declarations.guides {
                insert(&mut s.guides, "guide", &item.name, provider, item, &mut out);
            }
            for item in &declarations.ports {
                insert(&mut s.ports, "port", &item.name, provider, item, &mut out);
            }
            for (family, entries) in &declarations.families {
                let map = s.families.entry(family.clone()).or_default();
                for item in entries {
                    insert(map, family, &item.name, provider, item, &mut out);
                }
            }
        }
        let mut replacements = BTreeMap::new();
        for (name, entry) in &snapshot.operations {
            for old in &entry.declaration.replaces {
                let path = format!("operation:{name}.replaces");
                if old.trim().is_empty() || snapshot.operations.contains_key(old) {
                    out.push(violation(
                        &path,
                        "replacement_live",
                        format!(
                            "{old:?} must be a retired operation name, not a live or blank name"
                        ),
                    ));
                }
                if let Some(other) = replacements.insert(old, name) {
                    out.push(violation(
                        &path,
                        "replacement_duplicate",
                        format!("{old:?} is replaced by both {other:?} and {name:?}"),
                    ));
                }
            }
        }
        for (name, entry) in &snapshot.node_types {
            let path = format!("node_type:{name}");
            if let Some(family) = &entry.declaration.family
                && !snapshot.node_families.contains_key(family)
            {
                out.push(violation(
                    &format!("{path}.family"),
                    "unknown_node_family",
                    format!(
                        "provider {:?} names absent node family {family:?}",
                        entry.provider
                    ),
                ));
            }
            let natural_key = &entry.declaration.natural_key;
            for (index, field) in natural_key.iter().enumerate() {
                if natural_key[..index].contains(field) {
                    out.push(violation(
                        &format!("{path}.natural_key"),
                        "natural_key_field",
                        format!("key field {field:?} is repeated"),
                    ));
                    continue;
                }
                let payload = object_field(&entry.declaration.payload, field);
                let domain = snapshot
                    .domain_attributes(name)
                    .and_then(|schema| object_field(schema, field));
                let rule = match (payload, domain) {
                    (Some(_), Some(_)) => Some((
                        "natural_key_ambiguous",
                        "is a payload and a domain-attribute field",
                    )),
                    (None, None) => Some(("natural_key_field", "is not a declared field")),
                    (Some(schema), None) | (None, Some(schema)) if !key_kind(schema) => Some((
                        "natural_key_field",
                        "is not a string, integer, enum or boolean field",
                    )),
                    _ => None,
                };
                if let Some((rule, message)) = rule {
                    out.push(violation(
                        &format!("{path}.natural_key"),
                        rule,
                        format!("key field {field:?} {message}"),
                    ));
                }
            }
            if let Some(attribute) = &entry.declaration.live_until {
                let declared = snapshot
                    .domain_attributes(name)
                    .and_then(|schema| object_field(schema, attribute));
                let rule = if !entry.declaration.observation {
                    Some("only an observation type declares live_until".to_string())
                } else if !matches!(declared, Some(Schema::String(_))) {
                    Some(format!(
                        "live_until names {attribute:?}, which is not a string domain attribute"
                    ))
                } else {
                    None
                };
                if let Some(message) = rule {
                    out.push(violation(
                        &format!("{path}.live_until"),
                        "live_until_attribute",
                        message,
                    ));
                }
            }
            if entry.declaration.edits == NodeEdits::Generic
                && (entry.declaration.observation || name.starts_with(RESERVED_TYPE_PREFIX))
            {
                out.push(violation(
                    &format!("{path}.edits"),
                    "generic_edits_reserved",
                    format!("{name:?} is an observation or cardo type; its edits are domain_only"),
                ));
            }
            if let Some(attachable) = &entry.declaration.attachable {
                if attachable.transport != AttachTransport::TmuxAttach {
                    out.push(violation(
                        &format!("{path}.attachable.transport"),
                        "transport_unsupported",
                        "only tmux-attach is served in phase 3",
                    ));
                }
                for (index, field) in attachable.fence.iter().enumerate() {
                    if object_path(&entry.declaration.payload, field).is_none() {
                        out.push(violation(
                            &format!("{path}.attachable.fence[{index}]"),
                            "attach_fence_field",
                            format!("fence field {field:?} is not a declared payload field"),
                        ));
                    }
                }
            }
            for (at, field) in entry.declaration.hints.located_fields() {
                let declared = match field.strip_prefix("domain.") {
                    Some(path) => snapshot
                        .domain_attributes(name)
                        .and_then(|schema| object_path(schema, path)),
                    None => object_path(&entry.declaration.payload, field),
                };
                if declared.is_none() {
                    out.push(violation(
                        &format!("{path}.hints.{at}"),
                        "hint_field",
                        format!("hint field {field:?} is not a declared field"),
                    ));
                }
            }
            for hierarchy in entry.declaration.parents.keys() {
                if !snapshot.hierarchies.contains_key(hierarchy) {
                    out.push(violation(
                        &format!("{path}.parents.{hierarchy}"),
                        "unknown_hierarchy",
                        format!(
                            "provider {:?} names absent hierarchy {hierarchy:?}",
                            entry.provider
                        ),
                    ));
                }
            }
        }
        for (name, entry) in &snapshot.operations {
            snapshot.check_ingest_writes(name, &entry.declaration, &mut out);
            if entry.declaration.holds && !entry.declaration.kind.is_command() {
                out.push(violation(
                    &format!("operation:{name}.holds"),
                    "holds_kind",
                    "only a command operation may hold its answer",
                ));
            }
            let d = &entry.declaration;
            if d.long {
                if d.effect.is_write() && d.fences != OperationFences::None {
                    out.push(violation(&format!("operation:{name}"), "long_write", "a long operation must be a read or unfenced; call a short write through ctx.app"));
                }
                if !d.holds
                    || !d.timeout.is_some_and(|v| {
                        std::time::Duration::try_from_secs_f64(v).is_ok_and(|d| !d.is_zero())
                    })
                {
                    out.push(violation(&format!("operation:{name}"), "invalid_timeout", "a long operation requires holds: true and a positive finite timeout in seconds"));
                }
            } else if d.timeout.is_some() {
                out.push(violation(
                    &format!("operation:{name}.timeout"),
                    "invalid_timeout",
                    "timeout requires long: true",
                ));
            }
            check_idempotency(name, d, &mut out);
        }
        if out.is_empty() {
            Ok(snapshot)
        } else {
            Err(out)
        }
    }

    /// An ingest operation's `writes` name keyed types with a string `source`
    /// domain attribute; a command writes no declared set.
    fn check_ingest_writes(
        &self,
        name: &str,
        operation: &OperationDeclaration,
        out: &mut Vec<Violation>,
    ) {
        let path = format!("operation:{name}.writes");
        if operation.kind.is_command() {
            if operation.reports_catch_up {
                out.push(violation(
                    &format!("operation:{name}.reports_catch_up"),
                    "operation_reports_catch_up",
                    "only an ingest operation reports catch-up",
                ));
            }
            if operation.source.is_some() {
                out.push(violation(
                    &format!("operation:{name}.source"),
                    "operation_source",
                    "only an ingest operation declares a source",
                ));
            }
            if !operation.writes.is_empty() {
                out.push(violation(
                    &path,
                    "operation_writes",
                    "only an ingest operation declares the node types it writes",
                ));
            }
            return;
        }
        if operation
            .source
            .as_ref()
            .is_some_and(|source| source.entry.trim().is_empty())
        {
            out.push(violation(
                &format!("operation:{name}.source.entry"),
                "blank_name",
                "source entry is blank",
            ));
        }
        if operation.writes.is_empty() {
            out.push(violation(
                &path,
                "operation_writes",
                "an ingest operation declares the node types it writes",
            ));
        }
        for written in &operation.writes {
            let Some(node_type) = self.node_types.get(written) else {
                out.push(violation(
                    &path,
                    "unknown_node_type",
                    format!("{written:?} is not a declared node type"),
                ));
                continue;
            };
            if node_type.declaration.natural_key.is_empty() {
                out.push(violation(
                    &path,
                    "natural_key_required",
                    format!("{written:?} declares no natural key to upsert by"),
                ));
            }
            let source = self
                .domain_attributes(written)
                .and_then(|schema| object_field(schema, "source"));
            if !matches!(source, Some(Schema::String(_))) {
                out.push(violation(
                    &path,
                    "ingest_source_attribute",
                    format!(
                        "{written:?} declares no string `source` domain attribute for the \
                         runtime to stamp with the binding"
                    ),
                ));
            }
        }
    }
}

fn object_field<'a>(schema: &'a Schema, field: &str) -> Option<&'a Schema> {
    match schema {
        Schema::Object(object) => object.fields.get(field),
        _ => None,
    }
}

/// An idempotent operation keys calls by a top-level string input field;
/// ingest runs are not client calls (`docs/cardo-wire-v3.md` §16).
fn check_idempotency(name: &str, operation: &OperationDeclaration, out: &mut Vec<Violation>) {
    let Some(idempotency) = &operation.idempotency else {
        return;
    };
    let path = format!("operation:{name}.idempotency");
    if !operation.kind.is_command() {
        out.push(violation(
            &path,
            "idempotency_kind",
            "only a command operation declares idempotency",
        ));
    }
    if idempotency.field.contains('.')
        || !matches!(
            object_field(&operation.input, &idempotency.field),
            Some(Schema::String(_))
        )
    {
        out.push(violation(
            &format!("{path}.field"),
            "idempotency_field",
            format!(
                "key field {:?} is not a top-level string input field",
                idempotency.field
            ),
        ));
    }
    if idempotency.horizon_s == 0 {
        out.push(violation(
            &format!("{path}.horizon_s"),
            "idempotency_field",
            "horizon_s is at least 1",
        ));
    }
}

/// A dotted path through nested object schemas.
fn object_path<'a>(schema: &'a Schema, path: &str) -> Option<&'a Schema> {
    path.split('.')
        .try_fold(schema, |schema, field| object_field(schema, field))
}

fn key_kind(schema: &Schema) -> bool {
    matches!(
        schema,
        Schema::String(_) | Schema::Integer(_) | Schema::Enum(_) | Schema::Boolean(_)
    )
}

fn insert<T: Clone>(
    map: &mut BTreeMap<String, Entry<T>>,
    family: &str,
    name: &str,
    provider: &str,
    declaration: &T,
    out: &mut Vec<Violation>,
) {
    if let Some(existing) = map.get(name) {
        out.push(violation(
            &format!("{family}:{name}"),
            "collision",
            format!(
                "provider {provider:?} collides with provider {:?}",
                existing.provider
            ),
        ));
        return;
    }
    map.insert(
        name.into(),
        Entry {
            provider: provider.into(),
            declaration: declaration.clone(),
        },
    );
}

/// The set of active providers and the current composed snapshot.
#[derive(Clone, Debug, Default)]
pub struct Registry {
    providers: BTreeMap<String, ProviderDeclarations>,
    /// Providers composed into generation 0, such as the runtime's own
    /// `cardo.` types. They cannot be reloaded or disabled.
    base: BTreeSet<String>,
    current: Arc<RegistrySnapshot>,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    /// A registry whose generation 0 already holds `base`, which may declare
    /// reserved `cardo.` types. The first enable is still generation 1.
    pub fn with_base(base: Vec<ProviderDeclarations>) -> Result<Self, Refusal> {
        let mut registry = Self::default();
        for declarations in &base {
            let violations = declarations.check();
            if !violations.is_empty() {
                return Err(refused(&declarations.provider, violations));
            }
        }
        let snapshot = RegistrySnapshot::compose(&base, 0)
            .map_err(|violations| refused("base", violations))?;
        for declarations in base {
            registry.base.insert(declarations.provider.clone());
            registry
                .providers
                .insert(declarations.provider.clone(), declarations);
        }
        registry.install(snapshot);
        Ok(registry)
    }

    pub fn snapshot(&self) -> Arc<RegistrySnapshot> {
        self.current.clone()
    }

    pub fn generation(&self) -> u64 {
        self.current.generation
    }

    pub fn context(&self) -> Context {
        Context::new(self.current.clone())
    }

    /// Activates a provider that is not active yet. A provider may not
    /// declare a type under the reserved `cardo.` prefix.
    pub fn enable(
        &mut self,
        declarations: ProviderDeclarations,
    ) -> Result<Arc<RegistrySnapshot>, Refusal> {
        reserved_types(&declarations)?;
        self.enable_reserved(declarations)
    }

    /// Activates declarations and their host-supplied directory atomically.
    /// The host canonicalizes and checks the directory; core performs no IO.
    pub fn enable_with_directory(
        &mut self,
        declarations: ProviderDeclarations,
        directory: Option<PathBuf>,
    ) -> Result<Arc<RegistrySnapshot>, Refusal> {
        reserved_types(&declarations)?;
        self.enable_inner(declarations, directory)
    }

    /// `enable` for cardo's own runtime, which may declare `cardo.` types.
    /// Never reachable from a wire or extension declaration.
    pub fn enable_reserved(
        &mut self,
        declarations: ProviderDeclarations,
    ) -> Result<Arc<RegistrySnapshot>, Refusal> {
        self.enable_inner(declarations, None)
    }

    fn enable_inner(
        &mut self,
        declarations: ProviderDeclarations,
        directory: Option<PathBuf>,
    ) -> Result<Arc<RegistrySnapshot>, Refusal> {
        if self.providers.contains_key(&declarations.provider) {
            return Err(refused(
                &declarations.provider,
                vec![violation(
                    "provider",
                    "already_enabled",
                    "the provider is active; reload it instead",
                )],
            ));
        }
        self.activate(declarations, directory)
    }

    /// Replaces an active provider's declarations.
    pub fn reload(
        &mut self,
        declarations: ProviderDeclarations,
    ) -> Result<Arc<RegistrySnapshot>, Refusal> {
        self.reload_with_directory(declarations, None)
    }

    /// Replaces declarations and optionally their host-admitted directory.
    /// `None` preserves the active origin in the new generation.
    pub fn reload_with_directory(
        &mut self,
        declarations: ProviderDeclarations,
        directory: Option<PathBuf>,
    ) -> Result<Arc<RegistrySnapshot>, Refusal> {
        reserved_types(&declarations)?;
        if !self.providers.contains_key(&declarations.provider) {
            return Err(not_enabled(&declarations.provider));
        }
        self.unless_base(&declarations.provider)?;
        self.activate(declarations, directory)
    }

    /// Removes a provider. Refused if another provider depends on it.
    pub fn disable(&mut self, provider: &str) -> Result<Arc<RegistrySnapshot>, Refusal> {
        if !self.providers.contains_key(provider) {
            return Err(not_enabled(provider));
        }
        self.unless_base(provider)?;
        let remaining = self.providers.values().filter(|p| p.provider != provider);
        let mut snapshot = RegistrySnapshot::compose(remaining, self.generation() + 1)
            .map_err(|violations| refused(provider, violations))?;
        snapshot.provider_directories = self.current.provider_directories.clone();
        snapshot.provider_directories.remove(provider);
        self.providers.remove(provider);
        Ok(self.install(snapshot))
    }

    fn activate(
        &mut self,
        declarations: ProviderDeclarations,
        directory: Option<PathBuf>,
    ) -> Result<Arc<RegistrySnapshot>, Refusal> {
        let violations = declarations.check();
        if !violations.is_empty() {
            return Err(refused(&declarations.provider, violations));
        }
        // The activating provider composes last, so a collision names it.
        let others = self
            .providers
            .values()
            .filter(|p| p.provider != declarations.provider);
        let mut snapshot = RegistrySnapshot::compose(
            others.chain(std::iter::once(&declarations)),
            self.generation() + 1,
        )
        .map_err(|violations| refused(&declarations.provider, violations))?;
        snapshot.provider_directories = self.current.provider_directories.clone();
        if let Some(directory) = directory {
            snapshot
                .provider_directories
                .insert(declarations.provider.clone(), directory);
        }
        self.providers
            .insert(declarations.provider.clone(), declarations);
        Ok(self.install(snapshot))
    }

    fn unless_base(&self, provider: &str) -> Result<(), Refusal> {
        if self.base.contains(provider) {
            return Err(refused(
                provider,
                vec![violation(
                    "provider",
                    "reserved_provider",
                    "a base provider belongs to the runtime",
                )],
            ));
        }
        Ok(())
    }

    fn install(&mut self, snapshot: RegistrySnapshot) -> Arc<RegistrySnapshot> {
        self.current = Arc::new(snapshot);
        self.current.clone()
    }
}

fn refused(provider: &str, violations: Vec<Violation>) -> Refusal {
    Refusal::ActivationRefused {
        provider: provider.into(),
        violations,
    }
}

fn reserved_types(declarations: &ProviderDeclarations) -> Result<(), Refusal> {
    let violations: Vec<_> = declarations
        .node_types
        .iter()
        .filter(|node_type| node_type.name.starts_with(RESERVED_TYPE_PREFIX))
        .map(|node_type| {
            violation(
                &format!("node_type:{}", node_type.name),
                "reserved_name",
                format!("the {RESERVED_TYPE_PREFIX:?} type prefix belongs to cardo"),
            )
        })
        .collect();
    if violations.is_empty() {
        Ok(())
    } else {
        Err(refused(&declarations.provider, violations))
    }
}

fn not_enabled(provider: &str) -> Refusal {
    refused(
        provider,
        vec![violation(
            "provider",
            "not_enabled",
            "the provider is not active",
        )],
    )
}

/// The immutable Registry snapshot handed to every rules call (§3.2).
#[derive(Clone, Debug, Default)]
pub struct Context {
    /// Opaque identity admitted by the host for this call.
    pub caller: Option<Value>,
    snapshot: Arc<RegistrySnapshot>,
}

impl Context {
    pub fn new(snapshot: Arc<RegistrySnapshot>) -> Self {
        Self {
            snapshot,
            caller: None,
        }
    }
    pub fn generation(&self) -> u64 {
        self.snapshot.generation
    }
    pub fn registry(&self) -> &RegistrySnapshot {
        &self.snapshot
    }
    pub fn snapshot(&self) -> &Arc<RegistrySnapshot> {
        &self.snapshot
    }
}
