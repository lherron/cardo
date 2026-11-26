//! Validate declarations and JSON values against a schema.

use super::*;

impl Schema {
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
}

impl ReferenceSchema {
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
}
