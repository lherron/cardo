use cardo_agent_contracts::{HostError, HostResult};
use serde_json::Value;
use std::collections::BTreeSet;

pub fn validate_closed(schema: &Value, value: &Value, max_bytes: u64) -> HostResult<()> {
    let size = serde_json::to_vec(value)
        .map_err(|error| HostError::new("invalid_input", error.to_string()))?
        .len() as u64;
    if size > max_bytes {
        return Err(HostError::new(
            "input_too_large",
            format!("{size} bytes exceeds {max_bytes}"),
        ));
    }
    validate_node(schema, value, "$")
}

/// How an object schema treats keys that `properties` does not name.
enum ExtraKeys<'a> {
    /// `additionalProperties: false`; an unnamed key is refused.
    Refused,
    /// `additionalProperties: true`; a named map field admits any value.
    AnyValue,
    /// `additionalProperties: {schema}`; unnamed values validate against it.
    Validated(&'a Value),
}

fn validate_node(schema: &Value, value: &Value, path: &str) -> HostResult<()> {
    if let Some(options) = schema.get("oneOf").and_then(Value::as_array) {
        if schema.as_object().is_some_and(|fields| fields.len() != 1) {
            return Err(HostError::new(
                "invalid_schema",
                format!("{path}: oneOf siblings are unsupported"),
            ));
        }
        let mut matches = 0;
        let mut first_error = None;
        for option in options {
            match validate_node(option, value, path) {
                Ok(()) => matches += 1,
                Err(error) if first_error.is_none() => first_error = Some(error),
                Err(_) => {}
            }
        }
        return match matches {
            1 => Ok(()),
            0 => Err(first_error.unwrap_or_else(|| {
                HostError::new(
                    "input_variant",
                    format!("{path}: matches no declared variant"),
                )
            })),
            _ => Err(HostError::new(
                "input_variant",
                format!("{path}: matches more than one declared variant"),
            )),
        };
    }
    if let Some(allowed) = schema.get("enum").and_then(Value::as_array)
        && !allowed.contains(value)
    {
        return Err(HostError::new(
            "input_enum",
            format!("{path}: value is not in the declared enum"),
        ));
    }
    if let Some(minimum) = schema.get("minLength").and_then(Value::as_u64) {
        let length = value
            .as_str()
            .ok_or_else(|| mismatch(path, "string"))?
            .len() as u64;
        if length < minimum {
            return Err(HostError::new(
                "input_length",
                format!("{path}: string is shorter than {minimum}"),
            ));
        }
    }
    // `{}` is the one deliberate any-JSON leaf in the closed domain schema
    // (the value carried by an upsert edit). A non-empty typeless schema is
    // malformed and remains fail-closed.
    let kind = match schema.get("type").and_then(Value::as_str) {
        Some(kind) => kind,
        None if schema.as_object().is_some_and(|fields| fields.is_empty()) => "any",
        None => {
            return Err(HostError::new(
                "invalid_schema",
                format!("{path}: missing type"),
            ));
        }
    };
    match kind {
        "object" => {
            let object = value.as_object().ok_or_else(|| mismatch(path, "object"))?;
            let properties = schema
                .get("properties")
                .and_then(Value::as_object)
                .ok_or_else(|| {
                    HostError::new("invalid_schema", format!("{path}: missing properties"))
                })?;
            let extra_keys = match schema.get("additionalProperties") {
                Some(Value::Bool(false)) => ExtraKeys::Refused,
                Some(Value::Bool(true)) => ExtraKeys::AnyValue,
                Some(nested @ Value::Object(_)) => ExtraKeys::Validated(nested),
                _ => {
                    return Err(HostError::new(
                        "invalid_schema",
                        format!("{path}: schema must be closed"),
                    ));
                }
            };
            let required: BTreeSet<&str> = schema
                .get("required")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            if matches!(extra_keys, ExtraKeys::Refused) {
                for key in object.keys() {
                    if !properties.contains_key(key) {
                        return Err(HostError::new(
                            "unknown_input_field",
                            format!("{path}.{key}"),
                        ));
                    }
                }
            }
            for key in required {
                if !object.contains_key(key) {
                    return Err(HostError::new(
                        "missing_input_field",
                        format!("{path}.{key}"),
                    ));
                }
            }
            for (key, nested) in object {
                match properties.get(key) {
                    Some(declared) => validate_node(declared, nested, &format!("{path}.{key}"))?,
                    None => match extra_keys {
                        ExtraKeys::Refused => unreachable!("unnamed keys were already refused"),
                        ExtraKeys::AnyValue => {}
                        ExtraKeys::Validated(declared) => {
                            validate_node(declared, nested, &format!("{path}.{key}"))?
                        }
                    },
                }
            }
            Ok(())
        }
        "array" => {
            let items = value.as_array().ok_or_else(|| mismatch(path, "array"))?;
            let declared = schema.get("items").ok_or_else(|| {
                HostError::new("invalid_schema", format!("{path}: missing items"))
            })?;
            if let Some(limit) = schema.get("maxItems").and_then(Value::as_u64)
                && items.len() as u64 > limit
            {
                return Err(HostError::new(
                    "array_too_long",
                    format!("{path}: {} items exceeds {limit}", items.len()),
                ));
            }
            for (index, item) in items.iter().enumerate() {
                validate_node(declared, item, &format!("{path}[{index}]"))?;
            }
            Ok(())
        }
        "string" if value.is_string() => Ok(()),
        "integer" if value.as_i64().is_some() || value.as_u64().is_some() => Ok(()),
        "boolean" if value.is_boolean() => Ok(()),
        "null" if value.is_null() => Ok(()),
        "any" => Ok(()),
        "string" | "integer" | "boolean" | "null" => Err(mismatch(path, kind)),
        other => Err(HostError::new(
            "invalid_schema",
            format!("{path}: unsupported type {other}"),
        )),
    }
}

fn mismatch(path: &str, expected: &str) -> HostError {
    HostError::new("input_type", format!("{path}: expected {expected}"))
}

#[cfg(test)]
mod tests {
    use super::validate_closed;
    use serde_json::json;

    #[test]
    fn closed_unions_enums_lengths_and_any_json_leaves_are_validated() {
        let schema = json!({
            "type": "object",
            "properties": {"edit": {"oneOf": [
                {"type": "object", "properties": {
                    "kind": {"type": "string", "enum": ["upsert"]},
                    "id": {"type": "string", "minLength": 1},
                    "value": {}
                }, "required": ["kind", "id", "value"], "additionalProperties": false},
                {"type": "object", "properties": {
                    "kind": {"type": "string", "enum": ["remove"]},
                    "id": {"type": "string", "minLength": 1}
                }, "required": ["kind", "id"], "additionalProperties": false}
            ]}},
            "required": ["edit"],
            "additionalProperties": false
        });
        validate_closed(
            &schema,
            &json!({"edit": {"kind":"upsert", "id":"e2e", "value":{"nested":1}}}),
            4096,
        )
        .expect("closed upsert arm is accepted");
        assert_eq!(
            validate_closed(
                &schema,
                &json!({"edit": {"kind":"upsert", "id":"", "value":1}}),
                4096
            )
            .expect_err("min length still enforced")
            .code,
            "input_length"
        );
        assert_eq!(
            validate_closed(
                &schema,
                &json!({"edit": {"kind":"remove", "id":"e2e", "value":1}}),
                4096
            )
            .expect_err("enum distinguishes closed union arms")
            .code,
            "input_enum"
        );
        assert_eq!(
            validate_closed(
                &schema,
                &json!({"edit": {"kind":"upsert", "id":"e2e", "value":1, "extra":true}}),
                4096
            )
            .expect_err("recursive object closure is retained")
            .code,
            "unknown_input_field"
        );
        let overlapping = json!({"oneOf": [
            {"type":"object", "properties":{"id":{"type":"string"}}, "required":["id"], "additionalProperties":false},
            {"type":"object", "properties":{"id":{"type":"string"}}, "required":["id"], "additionalProperties":false}
        ]});
        assert_eq!(
            validate_closed(&overlapping, &json!({"id":"e2e"}), 4096)
                .expect_err("oneOf cardinality is exact")
                .code,
            "input_variant"
        );
        assert_eq!(
            validate_closed(&json!({"required": ["id"]}), &json!({"id":"e2e"}), 4096)
                .expect_err("a non-empty typeless schema fails closed")
                .code,
            "invalid_schema"
        );
        assert_eq!(
            validate_closed(&json!({"type":"object", "oneOf": []}), &json!({}), 4096)
                .expect_err("oneOf siblings are not silently ignored")
                .code,
            "invalid_schema"
        );
    }
}
