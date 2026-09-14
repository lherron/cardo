use arris_agent_contracts::{HostError, HostResult};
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

fn validate_node(schema: &Value, value: &Value, path: &str) -> HostResult<()> {
    let kind = schema
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| HostError::new("invalid_schema", format!("{path}: missing type")))?;
    match kind {
        "object" => {
            let object = value.as_object().ok_or_else(|| mismatch(path, "object"))?;
            let properties = schema
                .get("properties")
                .and_then(Value::as_object)
                .ok_or_else(|| {
                    HostError::new("invalid_schema", format!("{path}: missing properties"))
                })?;
            if schema.get("additionalProperties") != Some(&Value::Bool(false)) {
                return Err(HostError::new(
                    "invalid_schema",
                    format!("{path}: schema must be closed"),
                ));
            }
            let required: BTreeSet<&str> = schema
                .get("required")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            for key in object.keys() {
                if !properties.contains_key(key) {
                    return Err(HostError::new(
                        "unknown_input_field",
                        format!("{path}.{key}"),
                    ));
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
                validate_node(&properties[key], nested, &format!("{path}.{key}"))?;
            }
            Ok(())
        }
        "string" if value.is_string() => Ok(()),
        "integer" if value.as_i64().is_some() || value.as_u64().is_some() => Ok(()),
        "boolean" if value.is_boolean() => Ok(()),
        "null" if value.is_null() => Ok(()),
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
