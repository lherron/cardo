//! Schema content model v1 (spec §3.3) and its checker.
//!
//! One representation: the same [`Schema`] value is built in Rust by a static
//! provider and parsed from JSON when a Python extension declares at activation.
//! Unknown keys are refused on the wire.
//!
//! `default` is declarative only. Discovery and clients may read it; the
//! checker never inserts it into a value and nothing in core fills one in.
//! A stored graph holds only what was authored.
//!
//! `null` is never a value. An absent object field means unset. The two
//! exceptions are opt-in: an object field named in `nullable` and an entry of
//! a map declared `nullable_values` may hold an explicit `null`.

mod references;
mod validation;

use regex::Regex;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// What a JSON value must look like. The wire form is an object tagged by `kind`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Schema {
    /// Any JSON number within the bounds.
    Number(NumberSchema),
    /// A JSON integer within the bounds; `1.0` is refused.
    Integer(NumberSchema),
    /// `true` or `false`.
    Boolean(BooleanSchema),
    /// A string, optionally nonblank, matching a pattern or bounded in length.
    String(StringSchema),
    /// One of a closed list of strings.
    Enum(EnumSchema),
    /// An object with a closed set of declared fields.
    Object(ObjectSchema),
    /// A list of values of one schema.
    Array(ArraySchema),
    /// The id of a node in the same graph, or a list of ids.
    Reference(ReferenceSchema),
    /// A reference to a node, or an inline value in its place.
    ReferenceOrLiteral(ReferenceOrLiteralSchema),
    /// A named port of a node in the same graph, or a list of them.
    PortReference(PortReferenceSchema),
    /// Any non-null value, unchecked: for values a provider keeps opaque.
    Json(JsonSchema),
    /// An object with any string keys and values of one schema.
    Map(MapSchema),
    /// A file an operation reads.
    FileIn(FileSchema),
    /// A file an operation produces.
    FileOut(FileSchema),
    /// The address of a node in another kernel: shape only, never a local reference.
    Address(AddressSchema),
}

/// Options of `address`. The optional type is discovery metadata: nothing checks
/// it against the other kernel.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AddressSchema {
    /// What the address points at, in prose; empty when not given.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// The node type a reader can expect there; `None` when not declared.
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    pub type_name: Option<String>,
}

/// Options of `number` and `integer`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NumberSchema {
    /// What the value means, in prose; empty when not given.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// The lowest value admitted; `None` for no lower bound.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minimum: Option<f64>,
    /// The highest value admitted; `None` for no upper bound.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maximum: Option<f64>,
    /// Refuse a value equal to `minimum`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub exclusive_minimum: bool,
    /// Refuse a value equal to `maximum`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub exclusive_maximum: bool,
    /// The value a reader may assume when the field is absent. The checker never fills
    /// it in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<f64>,
    /// A label for the unit, such as `px`. The checker does not use it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
}

/// Options of `boolean`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BooleanSchema {
    /// What the value means, in prose; empty when not given.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// The value a reader may assume when the field is absent. The checker never fills
    /// it in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<bool>,
}

/// Options of `string`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StringSchema {
    /// What the value means, in prose; empty when not given.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// Refuse a string that is empty or only whitespace.
    #[serde(default, skip_serializing_if = "is_false")]
    pub nonblank: bool,
    /// Unanchored, as in JSON Schema: anchor with `^…$` for a full match.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pattern: Option<Pattern>,
    /// Counted in characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_length: Option<u64>,
}

/// Options of `enum`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnumSchema {
    /// What the value means, in prose; empty when not given.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// The admitted strings: at least one, without repeats.
    pub values: Vec<String>,
}

/// A closed object: a field not declared here is refused.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectSchema {
    /// What the value means, in prose; empty when not given.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// Field name to the schema of its value.
    #[serde(default)]
    pub fields: BTreeMap<String, Schema>,
    /// Fields that must be present. Each must be declared in `fields`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required: Vec<String>,
    /// Fields that may hold an explicit `null`, stored as authored and
    /// distinct from absent.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nullable: Vec<String>,
}

/// Options of `array`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArraySchema {
    /// What the value means, in prose; empty when not given.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// The schema of every item.
    pub items: Box<Schema>,
    /// The most items admitted; `None` for no limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_length: Option<u64>,
}

/// Allowed targets: a node matches if its type is listed or it carries a
/// listed capability. Both empty admits any node.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Targets {
    /// Admitted node types, by name.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub types: Vec<String>,
    /// Admitted capabilities, by name.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<String>,
}

/// What deleting a referenced node does to the node that holds the reference.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnDelete {
    /// Refuse the delete, unless the holder is deleted in the same batch.
    #[default]
    Refuse,
    /// Remove the reference and keep the holder. A single reference that is an
    /// array item cannot be removed, so its target's delete is refused.
    Clear,
    /// Delete the holder too.
    Cascade,
}

/// Whether a reference field holds one reference or a list.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Cardinality {
    /// One reference.
    #[default]
    One,
    /// A list of references, possibly empty.
    List,
}

/// Wire value: an id string, or an array of id strings for `list`.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceSchema {
    /// What the value means, in prose; empty when not given.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// The nodes the reference may name.
    #[serde(default)]
    pub targets: Targets,
    /// What happens to the holder when the target is deleted.
    #[serde(default)]
    pub on_delete: OnDelete,
    /// Whether the value is one reference or a list.
    #[serde(default)]
    pub cardinality: Cardinality,
}

/// Wire value: `{"ref": id}` or `{"literal": value}`, exactly one key. The
/// reference's cardinality must be `one`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceOrLiteralSchema {
    /// What the value means, in prose; empty when not given.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// The rules for the `ref` form.
    pub reference: ReferenceSchema,
    /// The schema of the `literal` form's value.
    pub literal: Box<Schema>,
}

/// Wire value: `{"node": id, "port": name}`, or an array of them for `list`.
/// Whether the target type declares the port is a cross-node check.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortReferenceSchema {
    /// What the value means, in prose; empty when not given.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// The node the port belongs to. Cardinality and on-delete come from here too.
    pub reference: ReferenceSchema,
}

/// Options of `json`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JsonSchema {
    /// What the value means, in prose; empty when not given.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
}

/// An open map (lattice §6.1): string keys, values of one schema. Its values
/// may not hold references.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MapSchema {
    /// The schema of every value.
    pub values: Box<Schema>,
    /// What the value means, in prose; empty when not given.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// Whether an entry may hold an explicit `null`, stored as authored and
    /// distinct from an absent key (protocol 3.4). Every non-null entry still
    /// satisfies `values`; the map itself is never null.
    #[serde(default, skip_serializing_if = "is_false")]
    pub nullable_values: bool,
}

/// A file on the kernel's filesystem (lattice §5.5): the value is
/// `{"path": <absolute>}`. `file_in` belongs in an operation's input,
/// `file_out` in its output. There is no bytes form.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileSchema {
    /// What the value means, in prose; empty when not given.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
}

/// A compiled string pattern that serialises as its source.
#[derive(Clone, Debug)]
pub struct Pattern(Regex);

impl Pattern {
    /// Compiles `source`, or returns the syntax error.
    pub fn new(source: &str) -> Result<Self, regex::Error> {
        Regex::new(source).map(Self)
    }
    /// The pattern as it was written.
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl PartialEq for Pattern {
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Serialize for Pattern {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for Pattern {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let source = String::deserialize(deserializer)?;
        Pattern::new(&source).map_err(serde::de::Error::custom)
    }
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// One refused field, named by its full path (`node_id.field.sub[2]`), or one
/// refused declaration, named by its declaration path. `fix` is advisory
/// (`docs/cardo-wire-v3.md` §15): `{"expected": ...}` or `{"use": ...}` where it is known.
#[derive(Clone, Eq, PartialEq)]
pub struct Violation {
    /// Where the problem is: a value's path or a declaration's; empty for the whole
    /// request.
    pub path: String,
    /// The code of the rule that failed, such as `required`.
    pub rule: String,
    /// What is wrong, in a sentence.
    pub message: String,
    /// What to send instead, when the rule knows.
    pub fix: Option<Value>,
}

impl Violation {
    /// A violation with no fix.
    pub fn new(path: &str, rule: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            rule: rule.into(),
            message: message.into(),
            fix: None,
        }
    }

    /// This violation with `fix` set.
    pub fn with_fix(mut self, fix: Value) -> Self {
        self.fix = Some(fix);
        self
    }
}

/// Omits `fix`, so a refusal message built from this form stays short.
impl fmt::Debug for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Violation")
            .field("path", &self.path)
            .field("rule", &self.rule)
            .field("message", &self.message)
            .finish()
    }
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {} ({})", self.path, self.message, self.rule)
    }
}

/// One step of a path into a JSON value.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PathSegment {
    /// The value of this object key.
    Key(String),
    /// The array item at this zero-based index.
    Index(usize),
}

/// Renders `node.a.b[2]`; an empty prefix renders `a.b[2]`.
pub fn render_path(prefix: &str, path: &[PathSegment]) -> String {
    let mut out = prefix.to_string();
    for segment in path {
        match segment {
            PathSegment::Key(key) => {
                if !out.is_empty() {
                    out.push('.');
                }
                out.push_str(key);
            }
            PathSegment::Index(index) => out.push_str(&format!("[{index}]")),
        }
    }
    out
}

/// Which schema kind holds a reference, and so what the value looks like.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReferenceKind {
    /// A `reference`: the id itself.
    Reference,
    /// A `reference_or_literal`: `{"ref": id}`.
    ReferenceOrLiteral,
    /// A `port_reference`: `{"node": id, "port": name}`.
    PortReference,
}

/// A declared step into a value: a named field, or every array item.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DeclaredStep {
    /// The object field of this name.
    Field(String),
    /// Every item of an array.
    Items,
}

/// A reference field as declared, independent of any value.
#[derive(Clone, Debug, PartialEq)]
pub struct DeclaredReference<'a> {
    /// Steps from the layer's root to the field. A `list` reference adds no step for
    /// its items.
    pub path: Vec<DeclaredStep>,
    /// The kind of field.
    pub kind: ReferenceKind,
    /// The declared targets, on-delete rule and cardinality.
    pub spec: &'a ReferenceSchema,
}

/// A reference a value actually holds. `path` locates the reference value
/// itself: the id string, the `{"ref"}` object, or the `{"node","port"}`
/// object, including the list index for a `list` reference.
#[derive(Clone, Debug, PartialEq)]
pub struct HeldReference<'a> {
    /// Steps from the layer's root to the reference.
    pub path: Vec<PathSegment>,
    /// The kind of field that holds it.
    pub kind: ReferenceKind,
    /// The declared targets, on-delete rule and cardinality.
    pub spec: &'a ReferenceSchema,
    /// The id of the node referred to.
    pub target: String,
    /// The port named, for a port reference; `None` otherwise.
    pub port: Option<String>,
}

impl Schema {
    /// An object schema with these fields, none of them required, and no description.
    pub fn object(fields: impl IntoIterator<Item = (&'static str, Schema)>) -> Self {
        Self::Object(ObjectSchema {
            fields: fields
                .into_iter()
                .map(|(name, schema)| (name.to_string(), schema))
                .collect(),
            required: Vec::new(),
            nullable: Vec::new(),
            description: String::new(),
        })
    }

    /// This node's description, `""` when it has none.
    pub fn description(&self) -> &str {
        match self {
            Self::Number(n) | Self::Integer(n) => &n.description,
            Self::Boolean(b) => &b.description,
            Self::String(s) => &s.description,
            Self::Enum(e) => &e.description,
            Self::Object(o) => &o.description,
            Self::Array(a) => &a.description,
            Self::Reference(r) => &r.description,
            Self::ReferenceOrLiteral(r) => &r.description,
            Self::PortReference(r) => &r.description,
            Self::Json(j) => &j.description,
            Self::Address(a) => &a.description,
            Self::Map(m) => &m.description,
            Self::FileIn(f) | Self::FileOut(f) => &f.description,
        }
    }

    /// This schema with `description` set.
    pub fn described(mut self, description: impl Into<String>) -> Self {
        let slot = match &mut self {
            Self::Number(n) | Self::Integer(n) => &mut n.description,
            Self::Boolean(b) => &mut b.description,
            Self::String(s) => &mut s.description,
            Self::Enum(e) => &mut e.description,
            Self::Object(o) => &mut o.description,
            Self::Array(a) => &mut a.description,
            Self::Reference(r) => &mut r.description,
            Self::ReferenceOrLiteral(r) => &mut r.description,
            Self::PortReference(r) => &mut r.description,
            Self::Json(j) => &mut j.description,
            Self::Address(a) => &mut a.description,
            Self::Map(m) => &mut m.description,
            Self::FileIn(f) | Self::FileOut(f) => &mut f.description,
        };
        *slot = description.into();
        self
    }

    /// Whether this schema holds a `file_in` (`input: true`) or a
    /// `file_out` node at any depth.
    pub fn holds_file(&self, input: bool) -> bool {
        match self {
            Self::FileIn(_) => input,
            Self::FileOut(_) => !input,
            Self::Object(o) => o.fields.values().any(|field| field.holds_file(input)),
            Self::Array(a) => a.items.holds_file(input),
            Self::Map(m) => m.values.holds_file(input),
            Self::ReferenceOrLiteral(r) => r.literal.holds_file(input),
            _ => false,
        }
    }

    /// The schema's `kind` tag on the wire, such as `number`.
    pub fn kind_name(&self) -> &'static str {
        match self {
            Self::Number(_) => "number",
            Self::Integer(_) => "integer",
            Self::Boolean(_) => "boolean",
            Self::String(_) => "string",
            Self::Enum(_) => "enum",
            Self::Object(_) => "object",
            Self::Array(_) => "array",
            Self::Reference(_) => "reference",
            Self::ReferenceOrLiteral(_) => "reference_or_literal",
            Self::PortReference(_) => "port_reference",
            Self::Json(_) => "json",
            Self::Map(_) => "map",
            Self::FileIn(_) => "file_in",
            Self::FileOut(_) => "file_out",
            Self::Address(_) => "address",
        }
    }
}
