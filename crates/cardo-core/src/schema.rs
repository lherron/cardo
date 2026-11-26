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

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Schema {
    Number(NumberSchema),
    Integer(NumberSchema),
    Boolean(BooleanSchema),
    String(StringSchema),
    Enum(EnumSchema),
    Object(ObjectSchema),
    Array(ArraySchema),
    Reference(ReferenceSchema),
    ReferenceOrLiteral(ReferenceOrLiteralSchema),
    PortReference(PortReferenceSchema),
    /// Any non-null value, unchecked: for values a provider keeps opaque.
    Json(JsonSchema),
    Map(MapSchema),
    FileIn(FileSchema),
    FileOut(FileSchema),
    /// A cross-app address: shape only, never a local reference.
    Address(AddressSchema),
}

/// The optional type is discovery metadata, not a foreign constraint.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AddressSchema {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    pub type_name: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NumberSchema {
    /// Prose for this node (design §6.1): what the value means.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minimum: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maximum: Option<f64>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub exclusive_minimum: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub exclusive_maximum: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BooleanSchema {
    /// Prose for this node (design §6.1): what the value means.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<bool>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StringSchema {
    /// Prose for this node (design §6.1): what the value means.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub nonblank: bool,
    /// Unanchored, as in JSON Schema: anchor with `^…$` for a full match.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pattern: Option<Pattern>,
    /// Counted in characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_length: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnumSchema {
    /// Prose for this node (design §6.1): what the value means.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    pub values: Vec<String>,
}

/// A closed object: a field not declared here is refused.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectSchema {
    /// Prose for this node (design §6.1): what the value means.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    #[serde(default)]
    pub fields: BTreeMap<String, Schema>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required: Vec<String>,
    /// Fields that may hold an explicit `null`, stored as authored and
    /// distinct from absent (D2.b).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nullable: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArraySchema {
    /// Prose for this node (design §6.1): what the value means.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    pub items: Box<Schema>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_length: Option<u64>,
}

/// Allowed targets: a node matches if its type is listed or it carries a
/// listed capability. Both empty admits any node.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Targets {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub types: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<String>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnDelete {
    #[default]
    Refuse,
    Clear,
    Cascade,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Cardinality {
    #[default]
    One,
    List,
}

/// Wire value: an id string, or an array of id strings for `list`.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceSchema {
    /// Prose for this node (design §6.1): what the value means.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    #[serde(default)]
    pub targets: Targets,
    #[serde(default)]
    pub on_delete: OnDelete,
    #[serde(default)]
    pub cardinality: Cardinality,
}

/// Wire value: `{"ref": id}` or `{"literal": value}`, exactly one key. The
/// reference's cardinality must be `one`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceOrLiteralSchema {
    /// Prose for this node (design §6.1): what the value means.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    pub reference: ReferenceSchema,
    pub literal: Box<Schema>,
}

/// Wire value: `{"node": id, "port": name}`, or an array of them for `list`.
/// Whether the target type declares the port is a cross-node check.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortReferenceSchema {
    /// Prose for this node (design §6.1): what the value means.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    pub reference: ReferenceSchema,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JsonSchema {
    /// Prose for this node (design §6.1): what the value means.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
}

/// An open map (design §6.1): string keys, values of one schema. Its values
/// may not hold references.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MapSchema {
    pub values: Box<Schema>,
    /// Prose for this node (design §6.1): what the value means.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// Whether an entry may hold an explicit `null`, stored as authored and
    /// distinct from an absent key (protocol 3.4). Every non-null entry still
    /// satisfies `values`; the map itself is never null.
    #[serde(default, skip_serializing_if = "is_false")]
    pub nullable_values: bool,
}

/// A file on the kernel's filesystem (design §5.5): the value is
/// `{"path": <absolute>}`. `file_in` belongs in an operation's input,
/// `file_out` in its output. There is no bytes form.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileSchema {
    /// Prose for this node (design §6.1): what the value means.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
}

/// A compiled string pattern that serialises as its source.
#[derive(Clone, Debug)]
pub struct Pattern(Regex);

impl Pattern {
    pub fn new(source: &str) -> Result<Self, regex::Error> {
        Regex::new(source).map(Self)
    }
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
    pub path: String,
    pub rule: String,
    pub message: String,
    pub fix: Option<Value>,
}

impl Violation {
    pub fn new(path: &str, rule: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            rule: rule.into(),
            message: message.into(),
            fix: None,
        }
    }

    pub fn with_fix(mut self, fix: Value) -> Self {
        self.fix = Some(fix);
        self
    }
}

/// Without `fix`, so a refusal message built from it reads as before.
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

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PathSegment {
    Key(String),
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReferenceKind {
    Reference,
    ReferenceOrLiteral,
    PortReference,
}

/// A declared step into a value: a named field, or every array item.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DeclaredStep {
    Field(String),
    Items,
}

/// A reference field as declared, independent of any value.
#[derive(Clone, Debug, PartialEq)]
pub struct DeclaredReference<'a> {
    pub path: Vec<DeclaredStep>,
    pub kind: ReferenceKind,
    pub spec: &'a ReferenceSchema,
}

/// A reference a value actually holds. `path` locates the reference value
/// itself: the id string, the `{"ref"}` object, or the `{"node","port"}`
/// object, including the list index for a `list` reference.
#[derive(Clone, Debug, PartialEq)]
pub struct HeldReference<'a> {
    pub path: Vec<PathSegment>,
    pub kind: ReferenceKind,
    pub spec: &'a ReferenceSchema,
    pub target: String,
    pub port: Option<String>,
}

impl Schema {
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
