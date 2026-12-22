//! CoreAdapter refusal shaping and diagnostic paths.

use super::*;

pub(super) fn failure(code: &str, message: &str) -> DispatchFailure {
    DispatchFailure {
        code: code.into(),
        message: message.into(),
        details: json!({}),
    }
}
/// Schema evidence kept in process until the protocol writer renders it.
/// Protocol 2 removes this private field and answers empty details.
pub(crate) const OUTPUT_VIOLATIONS: &str = "__cardo_output_violations";

// Only failures at the handler boundary imply an untracked service effect.
// Ordinary returned refusals retain managed-store accounting and release keys.
pub(super) fn handler_failure(mut failure: DispatchFailure, write: bool) -> DispatchFailure {
    if write
        && ((failure.code == "handler_panicked" && failure.details["panic"].is_object())
            || (failure.code == "handler_failed" && failure.details["traceback"].is_string())
            || (failure.code == "extension_callback_failed"
                && failure.details["traceback"].is_string()))
    {
        failure.details["effect"] = json!("unknown");
    }
    failure
}

pub(super) fn invalid_handler_output(violations: Vec<Violation>, write: bool) -> DispatchFailure {
    let mut failure = output_refused(violations);
    if write {
        failure.details["effect"] = json!("unknown");
    }
    failure
}

/// The `output_schema` refusal for a handler result that fails its operation's
/// output schema. Protocol 2 omits the violations.
pub fn output_refused(violations: Vec<Violation>) -> DispatchFailure {
    let listed: Vec<_> = violations
        .iter()
        .map(|v| {
            violation_json(
                &v.path,
                &format!("schema/{}", v.rule),
                &v.message,
                v.fix.as_ref(),
            )
        })
        .collect();
    DispatchFailure {
        details: json!({OUTPUT_VIOLATIONS: listed}),
        ..failure("output_schema", &format!("{violations:?}"))
    }
}

/// A stale whole-graph fence: its code and message, and one violation at the
/// fence field with the current value to use.
pub(super) fn stale(
    code: &str,
    id: &str,
    field: &str,
    message: String,
    current: Value,
) -> DispatchFailure {
    stale_at(code, id, &format!("target.fence.{field}"), message, current)
}

pub(super) fn stale_at(
    code: &str,
    id: &str,
    path: &str,
    message: String,
    current: Value,
) -> DispatchFailure {
    let path = path.to_owned();
    let violation = violation_json(&path, code, &message, Some(&json!({"use": current})));
    DispatchFailure {
        details: json!({"violations": [violation]}),
        ..failure(code, id)
    }
}

/// Refuses a provider that declares an operation under a built-in's name, in
/// protocol 3's words or the owner's own (wire v3 §4). Every activation runs
/// it before the registry changes.
pub fn refuse_built_in_names(
    declarations: &cardo_core::ProviderDeclarations,
) -> Result<(), DispatchFailure> {
    let violations: Vec<Value> = declarations
        .operations
        .iter()
        .enumerate()
        .filter(|(_, operation)| {
            operation.name == "owner.list"
                || super::discovery::built_in_effect(&operation.name).is_some()
        })
        .map(|(index, operation)| {
            violation_json(
                &format!("operations[{index}].name"),
                "duplicate_operation",
                &format!("{} is a built-in operation", operation.name),
                Some(&json!("give the operation a name of the provider's own")),
            )
        })
        .collect();
    if violations.is_empty() {
        return Ok(());
    }
    Err(DispatchFailure {
        details: json!({"provider": declarations.provider, "violations": violations}),
        ..failure(
            "activation_refused",
            &format!(
                "provider {:?} declares an operation under a built-in's name",
                declarations.provider
            ),
        )
    })
}

/// `invalid_argument` at one argument, with the fix to send instead.
pub(super) fn argument_refused(path: &str, message: &str, fix: &str) -> DispatchFailure {
    DispatchFailure {
        details: json!({"fix": fix, "violations": [violation_json(path, "invalid_argument", message, Some(&json!(fix)))]}),
        ..failure("invalid_argument", message)
    }
}

/// Arguments that fail an operation's input schema: a message, and each
/// violation at its path in the request's args, which the schema was checked
/// under `prefix` (`docs/cardo-wire-v3.md` §15).
pub(crate) fn input_refused(violations: &[Violation], prefix: &str) -> DispatchFailure {
    let listed = violations.iter().map(|v| {
        let path = match v.path.strip_prefix(prefix) {
            Some(path) => path,
            None if v.path == prefix.trim_end_matches('.') => "",
            None => &v.path,
        };
        let rule = format!("schema/{}", v.rule);
        violation_json(path, &rule, &v.message, v.fix.as_ref())
    });
    DispatchFailure {
        details: json!({"violations": listed.collect::<Vec<_>>()}),
        ..failure("input_schema", &format!("{violations:?}"))
    }
}

/// A core refusal on the wire: its code and message, and its
/// violations in `details.violations` (`docs/cardo-wire-v3.md` §15). A rule raised with a
/// bare string is one violation at path "". An invalid candidate's evidence
/// (`Refusal::with_details`) is the rest of `details`.
pub fn refused(error: Refusal) -> DispatchFailure {
    let whole = |rule: &str, message: &str| vec![violation_json("", rule, message, None)];
    let listed = |violations: &[Violation], prefix: &str| {
        violations
            .iter()
            .map(|v| {
                let rule = format!("{prefix}{}", v.rule);
                violation_json(&v.path, &rule, &v.message, v.fix.as_ref())
            })
            .collect::<Vec<_>>()
    };
    if let Refusal::Persistence { rule, message } = &error
        && *rule == cardo_core::persist::STORE_WRITE_UNCERTAIN
    {
        return write_uncertain(message);
    }
    let (code, violations) = match &error {
        Refusal::Guard { rule, message } | Refusal::Persistence { rule, message } => {
            (*rule, whole(rule, message))
        }
        Refusal::InvalidCandidate {
            rule,
            message,
            violations,
            ..
        } if violations.is_empty() => (rule.as_str(), whole(rule, message)),
        Refusal::InvalidCandidate {
            rule, violations, ..
        } => (rule.as_str(), listed(violations, "")),
        Refusal::UnknownDeclaration { .. } => (
            "unknown_declaration",
            whole("unknown_declaration", &error.to_string()),
        ),
        Refusal::ActivationRefused { violations, .. } => {
            ("activation_refused", listed(violations, ""))
        }
        Refusal::SchemaRefused { violations } => ("schema_refused", listed(violations, "schema/")),
    };
    let mut details = match &error {
        Refusal::InvalidCandidate {
            details: Some(evidence),
            ..
        } => evidence.as_object().clone(),
        _ => serde_json::Map::new(),
    };
    details.insert("violations".into(), Value::Array(violations));
    DispatchFailure {
        code: code.into(),
        message: error.to_string(),
        details: Value::Object(details),
    }
}

/// A durable write that failed after its rename (semantics §8.1): the file may
/// already hold the refused state, so the caller must look before it retries.
fn write_uncertain(message: &str) -> DispatchFailure {
    let code = "store_write_failed";
    let fix = json!(
        "read the graph after the kernel next starts, or the saved file now, before repeating \
         the write; it may already be on disk"
    );
    DispatchFailure {
        details: json!({
            "effect": "unknown", "persistence_uncertain": true,
            "violations": [violation_json("", code, message, Some(&fix))]
        }),
        ..failure(code, &format!("{code}: {message}"))
    }
}

pub(super) fn violation_json(path: &str, rule: &str, message: &str, fix: Option<&Value>) -> Value {
    let mut violation = json!({"path": path, "rule": rule, "message": message});
    if let Some(fix) = fix {
        violation["fix"] = fix.clone();
    }
    violation
}

/// A refusal of a write, with its schema violations' paths re-rooted from
/// the node they name (`a.title`) to the edit that wrote it
/// (`edits[0].payload.title`), relative to the request's args.
pub(super) fn rooted(mut failure: DispatchFailure, edits: &Value) -> DispatchFailure {
    if failure.code != "schema_refused" {
        return failure;
    }
    let edits = edits.as_array().map(Vec::as_slice).unwrap_or_default();
    if let Some(violations) = failure.details["violations"].as_array_mut() {
        for violation in violations {
            let Some(path) = violation["path"].as_str() else {
                continue;
            };
            let split = path.find(['.', '[']).unwrap_or(path.len());
            let (node, rest) = path.split_at(split);
            let Some((index, edit)) = edits
                .iter()
                .enumerate()
                .find(|(_, edit)| edit.get("id").and_then(Value::as_str) == Some(node))
            else {
                continue;
            };
            let layer = ["payload", "set"]
                .into_iter()
                .find(|layer| edit.get(layer).is_some_and(Value::is_object))
                .map_or(String::new(), |layer| format!(".{layer}"));
            violation["path"] = json!(format!("edits[{index}]{layer}{rest}"));
        }
    }
    failure
}

/// A refused activation, with each declaration path re-rooted from the
/// registry's `node_type:name` to the request's `node_types[i]`.
pub fn activation_rooted(mut failure: DispatchFailure, declarations: &Value) -> DispatchFailure {
    if failure.code != "activation_refused" {
        return failure;
    }
    if let Some(violations) = failure.details["violations"].as_array_mut() {
        for violation in violations {
            let Some(path) = violation["path"].as_str() else {
                continue;
            };
            let Some((family, named)) = path.split_once(':') else {
                continue;
            };
            let key = match family {
                "hierarchy" => "hierarchies".to_string(),
                "node_family" => "node_families".to_string(),
                family => format!("{family}s"),
            };
            let Some(entries) = declarations.get(&key).and_then(Value::as_array) else {
                continue;
            };
            let found = entries.iter().enumerate().find_map(|(index, entry)| {
                let name = entry.get("name").and_then(Value::as_str)?;
                let rest = named.strip_prefix(name)?;
                (rest.is_empty() || rest.starts_with(['.', '['])).then_some((index, rest))
            });
            if let Some((index, rest)) = found {
                violation["path"] = json!(format!("{key}[{index}]{rest}"));
            }
        }
    }
    failure
}
