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

    /// Checks the declaration itself; `path` names it in violations.
    pub fn check_declaration(&self, path: &str) -> Vec<Violation> {
        let mut out = Vec::new();
        self.declaration(path, &mut out);
        out
    }

    fn declaration(&self, path: &str, out: &mut Vec<Violation>) {
        match self {
            Self::Number(n) | Self::Integer(n) => {
                let integer = matches!(self, Self::Integer(_));
                if let (Some(min), Some(max)) = (n.minimum, n.maximum)
                    && (min > max || (min == max && (n.exclusive_minimum || n.exclusive_maximum)))
                {
                    out.push(Violation::new(path, "bounds", "the bounds admit no value"));
                }
                if n.exclusive_minimum && n.minimum.is_none() {
                    out.push(Violation::new(
                        path,
                        "bounds",
                        "exclusive_minimum needs a minimum",
                    ));
                }
                if n.exclusive_maximum && n.maximum.is_none() {
                    out.push(Violation::new(
                        path,
                        "bounds",
                        "exclusive_maximum needs a maximum",
                    ));
                }
                if let Some(default) = n.default {
                    let value = if integer && default.fract() == 0.0 {
                        Some(Value::from(default as i64))
                    } else {
                        serde_json::Number::from_f64(default).map(Value::Number)
                    };
                    let admitted = value.is_some_and(|value| {
                        let mut refused = Vec::new();
                        self.value(&value, &mut Vec::new(), "", &mut refused);
                        refused.is_empty()
                    });
                    if !admitted {
                        out.push(Violation::new(
                            path,
                            "default",
                            format!(
                                "the default is not an admitted {}",
                                if integer { "integer" } else { "number" }
                            ),
                        ));
                    }
                }
                if n.unit.as_deref().is_some_and(|unit| unit.trim().is_empty()) {
                    out.push(Violation::new(path, "unit", "the unit label is blank"));
                }
            }
            Self::Boolean(_) | Self::Json(_) | Self::FileIn(_) | Self::FileOut(_) => {}
            Self::Address(a) => {
                if a.type_name.as_ref().is_some_and(|t| t.trim().is_empty()) {
                    out.push(
                        Violation::new(path, "address_type", "address type is blank")
                            .with_fix(json!({"kind":"address"})),
                    );
                }
            }
            Self::Map(m) => {
                if m.values.may_hold_references() {
                    out.push(Violation::new(
                        path,
                        "map_reference",
                        "a map's values cannot hold references",
                    ));
                }
                m.values.declaration(&format!("{path}{{}}"), out);
            }
            Self::String(s) => {
                if s.max_length == Some(0) && s.nonblank {
                    out.push(Violation::new(
                        path,
                        "max_length",
                        "a nonblank string cannot have max_length 0",
                    ));
                }
            }
            Self::Enum(e) => {
                if e.values.is_empty() {
                    out.push(Violation::new(path, "enum", "an enum lists no values"));
                }
                let mut seen = BTreeSet::new();
                for value in &e.values {
                    if !seen.insert(value) {
                        out.push(Violation::new(
                            path,
                            "enum",
                            format!("value {value:?} is listed twice"),
                        ));
                    }
                }
            }
            Self::Object(o) => {
                let mut seen = BTreeSet::new();
                for name in &o.required {
                    if !seen.insert(name) {
                        out.push(Violation::new(
                            path,
                            "required",
                            format!("{name:?} is required twice"),
                        ));
                    }
                    match o.fields.get(name) {
                        None => out.push(Violation::new(
                            path,
                            "required",
                            format!("required field {name:?} is not declared"),
                        )),
                        Some(Self::Reference(r))
                            if r.cardinality == Cardinality::One
                                && r.on_delete == OnDelete::Clear =>
                        {
                            out.push(Violation::new(
                                &format!("{path}.{name}"),
                                "on_delete",
                                "a required single reference cannot be cleared",
                            ))
                        }
                        Some(_) => {}
                    }
                }
                let mut nullable = BTreeSet::new();
                for name in &o.nullable {
                    if !nullable.insert(name) {
                        out.push(Violation::new(
                            path,
                            "nullable",
                            format!("{name:?} is nullable twice"),
                        ));
                    }
                    if !o.fields.contains_key(name) {
                        out.push(Violation::new(
                            path,
                            "nullable",
                            format!("nullable field {name:?} is not declared"),
                        ));
                    }
                }
                for (name, field) in &o.fields {
                    if name.trim().is_empty() {
                        out.push(Violation::new(path, "field_name", "a field name is blank"));
                    }
                    field.declaration(&format!("{path}.{name}"), out);
                }
            }
            Self::Array(a) => a.items.declaration(&format!("{path}[]"), out),
            Self::Reference(r) => r.declaration(path, out),
            Self::ReferenceOrLiteral(r) => {
                r.reference.declaration(path, out);
                if r.reference.cardinality != Cardinality::One {
                    out.push(Violation::new(
                        path,
                        "cardinality",
                        "a reference-or-literal is a single value",
                    ));
                }
                r.literal.declaration(&format!("{path}.literal"), out);
            }
            Self::PortReference(r) => r.reference.declaration(path, out),
        }
    }

    /// The advisory fix for a value this schema refused: the declaration
    /// it expected (`docs/cardo-wire-v3.md` §15).
    fn expected(&self) -> Value {
        json!({"expected": self})
    }

    /// Checks `value` against this schema. `subject` prefixes every path,
    /// normally the node id, so a refusal reads `node_id.field`.
    pub fn check(&self, value: &Value, subject: &str) -> Result<(), Vec<Violation>> {
        let mut out = Vec::new();
        self.value(value, &mut Vec::new(), subject, &mut out);
        if out.is_empty() { Ok(()) } else { Err(out) }
    }

    fn value(
        &self,
        value: &Value,
        path: &mut Vec<PathSegment>,
        subject: &str,
        out: &mut Vec<Violation>,
    ) {
        let here = |path: &[PathSegment]| render_path(subject, path);
        let wrong_kind = |path: &[PathSegment], out: &mut Vec<Violation>, want: &str| {
            let message = if value.is_null() {
                "null is not a value; omit the field to unset it".to_string()
            } else {
                format!("expected {want}")
            };
            out.push(Violation::new(&here(path), "kind", message).with_fix(self.expected()));
        };
        match self {
            Self::Number(n) | Self::Integer(n) => {
                let integer = matches!(self, Self::Integer(_));
                let number = if integer {
                    (value.is_i64() || value.is_u64())
                        .then(|| value.as_f64())
                        .flatten()
                } else {
                    value.as_f64()
                };
                let Some(number) = number else {
                    return wrong_kind(path, out, if integer { "an integer" } else { "a number" });
                };
                if let Some(min) = n.minimum
                    && (number < min || (n.exclusive_minimum && number == min))
                {
                    let relation = if n.exclusive_minimum { ">" } else { ">=" };
                    out.push(Violation::new(
                        &here(path),
                        "minimum",
                        format!("{number} is not {relation} {min}"),
                    ));
                }
                if let Some(max) = n.maximum
                    && (number > max || (n.exclusive_maximum && number == max))
                {
                    let relation = if n.exclusive_maximum { "<" } else { "<=" };
                    out.push(Violation::new(
                        &here(path),
                        "maximum",
                        format!("{number} is not {relation} {max}"),
                    ));
                }
            }
            Self::Boolean(_) => {
                if !value.is_boolean() {
                    wrong_kind(path, out, "a boolean");
                }
            }
            Self::String(s) => {
                let Some(text) = value.as_str() else {
                    return wrong_kind(path, out, "a string");
                };
                if s.nonblank && text.trim().is_empty() {
                    out.push(Violation::new(
                        &here(path),
                        "nonblank",
                        "the string is blank",
                    ));
                }
                if let Some(max) = s.max_length
                    && text.chars().count() as u64 > max
                {
                    out.push(Violation::new(
                        &here(path),
                        "max_length",
                        format!("longer than {max} characters"),
                    ));
                }
                if let Some(pattern) = &s.pattern
                    && !pattern.0.is_match(text)
                {
                    out.push(Violation::new(
                        &here(path),
                        "pattern",
                        format!("does not match {:?}", pattern.as_str()),
                    ));
                }
            }
            Self::Enum(e) => {
                let Some(text) = value.as_str() else {
                    return wrong_kind(path, out, "an enum string");
                };
                if !e.values.iter().any(|allowed| allowed == text) {
                    out.push(
                        Violation::new(
                            &here(path),
                            "enum",
                            format!("{text:?} is not one of {:?}", e.values),
                        )
                        .with_fix(json!({"expected": e.values})),
                    );
                }
            }
            Self::Object(o) => {
                let Some(map) = value.as_object() else {
                    return wrong_kind(path, out, "an object");
                };
                for name in &o.required {
                    if !map.contains_key(name) {
                        path.push(PathSegment::Key(name.clone()));
                        let violation = Violation::new(&here(path), "required", "missing");
                        out.push(match o.fields.get(name) {
                            Some(schema) => violation.with_fix(schema.expected()),
                            None => violation,
                        });
                        path.pop();
                    }
                }
                for (name, child) in map {
                    if child.is_null() && o.nullable.contains(name) {
                        continue;
                    }
                    path.push(PathSegment::Key(name.clone()));
                    match o.fields.get(name) {
                        Some(schema) => schema.value(child, path, subject, out),
                        None => {
                            out.push(Violation::new(&here(path), "unknown_field", "not declared"))
                        }
                    }
                    path.pop();
                }
            }
            Self::Array(a) => {
                let Some(items) = value.as_array() else {
                    return wrong_kind(path, out, "an array");
                };
                if let Some(max) = a.max_length
                    && items.len() as u64 > max
                {
                    out.push(Violation::new(
                        &here(path),
                        "max_length",
                        format!("more than {max} items"),
                    ));
                }
                for (index, item) in items.iter().enumerate() {
                    path.push(PathSegment::Index(index));
                    a.items.value(item, path, subject, out);
                    path.pop();
                }
            }
            Self::Reference(r) => r.each(value, path, subject, out, |item, path, out| {
                if !item.as_str().is_some_and(|id| !id.trim().is_empty()) {
                    out.push(Violation::new(
                        &render_path(subject, path),
                        "reference",
                        "expected a node id",
                    ));
                }
            }),
            Self::ReferenceOrLiteral(r) => {
                let Some(map) = value.as_object().filter(|map| map.len() == 1) else {
                    out.push(Violation::new(
                        &here(path),
                        "reference_or_literal",
                        "expected {\"ref\": id} or {\"literal\": value}",
                    ));
                    return;
                };
                if let Some(id) = map.get("ref") {
                    if !id.as_str().is_some_and(|id| !id.trim().is_empty()) {
                        path.push(PathSegment::Key("ref".into()));
                        out.push(Violation::new(
                            &here(path),
                            "reference",
                            "expected a node id",
                        ));
                        path.pop();
                    }
                } else if let Some(literal) = map.get("literal") {
                    path.push(PathSegment::Key("literal".into()));
                    r.literal.value(literal, path, subject, out);
                    path.pop();
                } else {
                    out.push(Violation::new(
                        &here(path),
                        "reference_or_literal",
                        "expected {\"ref\": id} or {\"literal\": value}",
                    ));
                }
            }
            Self::PortReference(r) => {
                r.reference
                    .each(value, path, subject, out, |item, path, out| {
                        let valid = item.as_object().is_some_and(|map| {
                            map.len() == 2
                                && ["node", "port"].iter().all(|key| {
                                    map.get(*key)
                                        .and_then(Value::as_str)
                                        .is_some_and(|text| !text.trim().is_empty())
                                })
                        });
                        if !valid {
                            out.push(Violation::new(
                                &render_path(subject, path),
                                "port_reference",
                                "expected {\"node\": id, \"port\": name}",
                            ));
                        }
                    })
            }
            Self::Address(_) => {
                let valid = value.as_object().is_some_and(|m| {
                    ["mount", "graph", "id"].iter().all(|k| {
                        m.get(*k)
                            .and_then(Value::as_str)
                            .is_some_and(|s| !s.trim().is_empty())
                    }) && m.iter().all(|(k, v)| {
                        ["mount", "owner", "graph", "id"].contains(&k.as_str())
                            && v.as_str().is_some_and(|s| !s.trim().is_empty())
                    })
                });
                if !valid {
                    out.push(
                        Violation::new(
                            &here(path),
                            "address",
                            "expected {mount, owner?, graph, id} with nonblank strings",
                        )
                        .with_fix(json!({"mount":"app", "graph":"graph", "id":"node"})),
                    );
                }
            }
            Self::Json(_) => {
                if value.is_null() {
                    wrong_kind(path, out, "a value");
                }
            }
            Self::Map(m) => {
                let Some(map) = value.as_object() else {
                    return wrong_kind(path, out, "an object of string keys");
                };
                for (key, child) in map {
                    if child.is_null() && m.nullable_values {
                        continue;
                    }
                    path.push(PathSegment::Key(key.clone()));
                    m.values.value(child, path, subject, out);
                    path.pop();
                }
            }
            Self::FileIn(_) | Self::FileOut(_) => {
                let absolute = value.as_object().is_some_and(|map| {
                    map.len() == 1
                        && map
                            .get("path")
                            .and_then(Value::as_str)
                            .is_some_and(|path| path.starts_with('/'))
                });
                if !absolute {
                    out.push(
                        Violation::new(
                            &here(path),
                            "kind",
                            "expected {\"path\": <absolute path on the kernel's filesystem>}",
                        )
                        .with_fix(self.expected()),
                    );
                }
            }
        }
    }

    /// Every reference field this schema declares, at any depth.
    pub fn declared_references(&self) -> Vec<DeclaredReference<'_>> {
        let mut out = Vec::new();
        self.walk_declared(&mut Vec::new(), &mut out);
        out
    }

    fn walk_declared<'a>(
        &'a self,
        path: &mut Vec<DeclaredStep>,
        out: &mut Vec<DeclaredReference<'a>>,
    ) {
        let mut push = |kind, spec| {
            out.push(DeclaredReference {
                path: path.clone(),
                kind,
                spec,
            })
        };
        match self {
            Self::Reference(r) => push(ReferenceKind::Reference, r),
            Self::ReferenceOrLiteral(r) => push(ReferenceKind::ReferenceOrLiteral, &r.reference),
            Self::PortReference(r) => push(ReferenceKind::PortReference, &r.reference),
            Self::Object(o) => {
                for (name, field) in &o.fields {
                    path.push(DeclaredStep::Field(name.clone()));
                    field.walk_declared(path, out);
                    path.pop();
                }
            }
            Self::Array(a) => {
                path.push(DeclaredStep::Items);
                a.items.walk_declared(path, out);
                path.pop();
            }
            _ => {}
        }
    }

    /// Whether any value of this schema can hold a reference. Walks the
    /// declaration only; it allocates nothing.
    pub fn may_hold_references(&self) -> bool {
        match self {
            Self::Reference(_) | Self::ReferenceOrLiteral(_) | Self::PortReference(_) => true,
            Self::Object(o) => o.fields.values().any(Schema::may_hold_references),
            Self::Array(a) => a.items.may_hold_references(),
            _ => false,
        }
    }

    /// Every reference `value` holds. Assumes `value` passed [`Schema::check`];
    /// a malformed slot is skipped, never guessed at.
    pub fn held_references<'a>(&'a self, value: &Value) -> Vec<HeldReference<'a>> {
        let mut out = Vec::new();
        self.walk_held(value, &mut Vec::new(), &mut out);
        out
    }

    fn walk_held<'a>(
        &'a self,
        value: &Value,
        path: &mut Vec<PathSegment>,
        out: &mut Vec<HeldReference<'a>>,
    ) {
        match self {
            Self::Reference(r) => r.for_items(value, path, |item, path| {
                if let Some(id) = item.as_str() {
                    out.push(HeldReference {
                        path: path.to_vec(),
                        kind: ReferenceKind::Reference,
                        spec: r,
                        target: id.into(),
                        port: None,
                    });
                }
            }),
            Self::ReferenceOrLiteral(r) => {
                if let Some(id) = value.get("ref").and_then(Value::as_str) {
                    out.push(HeldReference {
                        path: path.clone(),
                        kind: ReferenceKind::ReferenceOrLiteral,
                        spec: &r.reference,
                        target: id.into(),
                        port: None,
                    });
                } else if let Some(literal) = value.get("literal") {
                    path.push(PathSegment::Key("literal".into()));
                    r.literal.walk_held(literal, path, out);
                    path.pop();
                }
            }
            Self::PortReference(r) => r.reference.for_items(value, path, |item, path| {
                if let (Some(node), Some(port)) = (
                    item.get("node").and_then(Value::as_str),
                    item.get("port").and_then(Value::as_str),
                ) {
                    out.push(HeldReference {
                        path: path.to_vec(),
                        kind: ReferenceKind::PortReference,
                        spec: &r.reference,
                        target: node.into(),
                        port: Some(port.into()),
                    });
                }
            }),
            Self::Object(o) => {
                let Some(map) = value.as_object() else { return };
                for (name, field) in &o.fields {
                    if !field.may_hold_references() {
                        continue;
                    }
                    if let Some(child) = map.get(name) {
                        path.push(PathSegment::Key(name.clone()));
                        field.walk_held(child, path, out);
                        path.pop();
                    }
                }
            }
            Self::Array(a) => {
                let Some(items) = value.as_array() else {
                    return;
                };
                if !a.items.may_hold_references() {
                    return;
                }
                for (index, item) in items.iter().enumerate() {
                    path.push(PathSegment::Index(index));
                    a.items.walk_held(item, path, out);
                    path.pop();
                }
            }
            _ => {}
        }
    }
}

impl Schema {
    /// Hands `slot` every place `value` holds a node id at a position this
    /// schema declares a reference: a `reference` value or list item, a
    /// `reference_or_literal`'s `ref`, a `port_reference`'s `node`, at any
    /// declared depth. The mutable sibling of [`Schema::held_references`];
    /// a slot need not hold an id yet (keyed upsert targets, T-12184).
    pub fn reference_slots_mut<E>(
        &self,
        value: &mut Value,
        slot: &mut impl FnMut(&mut Value, &[PathSegment]) -> Result<(), E>,
    ) -> Result<(), E> {
        self.walk_slots_mut(value, &mut Vec::new(), slot)
    }

    fn walk_slots_mut<E>(
        &self,
        value: &mut Value,
        path: &mut Vec<PathSegment>,
        slot: &mut impl FnMut(&mut Value, &[PathSegment]) -> Result<(), E>,
    ) -> Result<(), E> {
        match self {
            Self::Reference(r) => r.for_items_mut(value, path, &mut |item, path| slot(item, path)),
            Self::ReferenceOrLiteral(r) => {
                let Some(map) = value.as_object_mut() else {
                    return Ok(());
                };
                if let Some(id) = map.get_mut("ref") {
                    path.push(PathSegment::Key("ref".into()));
                    let outcome = slot(id, path);
                    path.pop();
                    outcome
                } else if let Some(literal) = map.get_mut("literal") {
                    path.push(PathSegment::Key("literal".into()));
                    let outcome = r.literal.walk_slots_mut(literal, path, slot);
                    path.pop();
                    outcome
                } else {
                    Ok(())
                }
            }
            Self::PortReference(r) => {
                r.reference
                    .for_items_mut(value, path, &mut |item, path| match item.get_mut("node") {
                        Some(node) => {
                            path.push(PathSegment::Key("node".into()));
                            let outcome = slot(node, path);
                            path.pop();
                            outcome
                        }
                        None => Ok(()),
                    })
            }
            Self::Object(o) => {
                let Some(map) = value.as_object_mut() else {
                    return Ok(());
                };
                for (name, field) in &o.fields {
                    if !field.may_hold_references() {
                        continue;
                    }
                    if let Some(child) = map.get_mut(name) {
                        path.push(PathSegment::Key(name.clone()));
                        let outcome = field.walk_slots_mut(child, path, slot);
                        path.pop();
                        outcome?;
                    }
                }
                Ok(())
            }
            Self::Array(a) => {
                if !a.items.may_hold_references() {
                    return Ok(());
                }
                let Some(items) = value.as_array_mut() else {
                    return Ok(());
                };
                for (index, item) in items.iter_mut().enumerate() {
                    path.push(PathSegment::Index(index));
                    let outcome = a.items.walk_slots_mut(item, path, slot);
                    path.pop();
                    outcome?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

impl ReferenceSchema {
    fn for_items_mut<E>(
        &self,
        value: &mut Value,
        path: &mut Vec<PathSegment>,
        item: &mut impl FnMut(&mut Value, &mut Vec<PathSegment>) -> Result<(), E>,
    ) -> Result<(), E> {
        match (self.cardinality, value.as_array_mut()) {
            (Cardinality::List, Some(items)) => {
                for (index, value) in items.iter_mut().enumerate() {
                    path.push(PathSegment::Index(index));
                    let outcome = item(value, path);
                    path.pop();
                    outcome?;
                }
                Ok(())
            }
            (Cardinality::List, None) => Ok(()),
            (Cardinality::One, _) => item(value, path),
        }
    }

    fn declaration(&self, path: &str, out: &mut Vec<Violation>) {
        for name in self.targets.types.iter().chain(&self.targets.capabilities) {
            if name.trim().is_empty() {
                out.push(Violation::new(path, "targets", "a target name is blank"));
            }
        }
    }

    /// Checks cardinality and hands each item, with its path, to `item`.
    fn each(
        &self,
        value: &Value,
        path: &mut Vec<PathSegment>,
        subject: &str,
        out: &mut Vec<Violation>,
        mut item: impl FnMut(&Value, &[PathSegment], &mut Vec<Violation>),
    ) {
        if self.cardinality == Cardinality::List && !value.is_array() {
            out.push(Violation::new(
                &render_path(subject, path),
                "cardinality",
                "expected a list of references",
            ));
            return;
        }
        self.for_items(value, path, |value, path| item(value, path, out));
    }

    fn for_items(
        &self,
        value: &Value,
        path: &mut Vec<PathSegment>,
        mut item: impl FnMut(&Value, &[PathSegment]),
    ) {
        match (self.cardinality, value.as_array()) {
            (Cardinality::List, Some(items)) => {
                for (index, value) in items.iter().enumerate() {
                    path.push(PathSegment::Index(index));
                    item(value, path);
                    path.pop();
                }
            }
            (Cardinality::List, None) => {}
            (Cardinality::One, _) => item(value, path),
        }
    }
}
