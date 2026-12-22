//! Interface files and command bindings (design `cardo-lattice-v1.md`
//! §3.5.1): operations a module defines as data in `interfaces/*.json`,
//! and the `implements` object of its `app.json` that binds one to a
//! command.
//!
//! Everything here is read and checked the same way for a live load, a
//! hot reload and the offline `cardo check`. Kernel variables resolve at
//! load: they are fixed for the kernel's life, and `{module}` is the
//! module's own directory.

mod binding;

use binding::bind;

use super::{valid_name, violation};
use crate::authoring::{self, COMMAND_FIELDS, DEFINITION_FIELDS};
use cardo_core::{OperationDeclaration, OperationFences, Schema};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

/// The kernel variables a module's bindings may name.
#[derive(Clone, Default)]
pub(crate) struct Vars {
    pub(crate) values: BTreeMap<String, String>,
    /// An offline check: a variable that is not supplied is listed, not
    /// refused, and the executable is not resolved.
    pub(crate) offline: bool,
}

/// A module's definitions and bindings, read and checked.
#[derive(Clone, Default)]
pub(crate) struct Interfaces {
    /// Each definition as the owner's operation declaration, by name.
    pub(crate) definitions: BTreeMap<String, Value>,
    pub(crate) program_deadlines: BTreeMap<String, Option<Duration>>,
    pub(crate) bindings: BTreeMap<String, Arc<Binding>>,
    /// Variables an offline check found and could not resolve.
    pub(crate) unresolved: BTreeSet<String>,
}

impl Interfaces {
    /// The declarations the command bindings implement, as the registry
    /// takes them: a long definition's `timeout` is its binding's.
    pub(crate) fn bound_operations(&self) -> Vec<Value> {
        self.bindings
            .iter()
            .filter_map(|(name, binding)| {
                let mut op = self.definitions.get(name)?.clone();
                if op["long"] == true {
                    op["timeout"] = json!(binding.timeout.as_secs_f64());
                }
                Some(op)
            })
            .collect()
    }

    /// One `operation_unimplemented` per definition that neither a binding
    /// nor a handler (`handled`) implements, and one `duplicate_operation`
    /// per operation both implement.
    pub(crate) fn unimplemented(&self, handled: &[Value], has_programs: bool) -> Vec<Value> {
        let handled: BTreeSet<&str> = handled.iter().filter_map(|o| o["name"].as_str()).collect();
        let mut bad = Vec::new();
        for name in self.definitions.keys() {
            let bound =
                self.bindings.contains_key(name) || self.program_deadlines.contains_key(name);
            let by_handler = handled.contains(name.as_str());
            if bound && by_handler {
                bad.push(violation(
                    &format!("module.json.implements.{name}"),
                    "duplicate_operation",
                    &format!(
                        "{name} is implemented twice: by a manifest binding and by a Python handler"
                    ),
                    "keep one: remove the binding from implements, or the @operation handler",
                ));
            } else if !bound && !by_handler && !has_programs {
                bad.push(violation(
                    &format!("interfaces/{}", interface_file(name)),
                    "operation_unimplemented",
                    &format!("{name} is defined, and nothing in this module implements it"),
                    &format!(
                        "bind it to a command in module.json's implements, write an @operation(\"{name}\") handler, or remove the definition"
                    ),
                ));
            }
        }
        bad
    }
}

fn interface_file(operation: &str) -> String {
    format!("{}.json", operation.split('.').next().unwrap_or(""))
}

/// How a command call runs.
pub(crate) struct Binding {
    pub(crate) argv: Vec<Element>,
    /// A boolean field and the flag it emits when true.
    pub(crate) flags: Vec<(String, String)>,
    /// A scalar field and the flag that precedes its value when present.
    pub(crate) options: Vec<(String, String)>,
    pub(crate) stdin_args: bool,
    pub(crate) ok_exit: Vec<i32>,
    pub(crate) refuse_exit: Vec<i32>,
    pub(crate) timeout: Duration,
    pub(crate) cwd: PathBuf,
    pub(crate) env: BTreeMap<String, String>,
    /// The refusal codes the definition lists.
    pub(crate) errors: BTreeSet<String>,
    /// Whether the operation reads, and has an idempotency key: what its
    /// refusals tell the caller to do next.
    pub(crate) terms: crate::calls::Terms,
}

/// One argv element: literal text, or one input field's value.
pub(crate) enum Element {
    Text(String),
    Field(String),
}

impl Binding {
    /// The argv for one call's arguments.
    pub(crate) fn argv(&self, arguments: &Value) -> Vec<String> {
        let mut argv: Vec<String> = self
            .argv
            .iter()
            .map(|element| match element {
                Element::Text(text) => text.clone(),
                Element::Field(field) => scalar(&arguments[field]),
            })
            .collect();
        for (field, flag) in &self.flags {
            if arguments[field] == true {
                argv.push(flag.clone());
            }
        }
        for (field, flag) in &self.options {
            match arguments.get(field) {
                None | Some(Value::Null) => {}
                Some(value) => {
                    argv.push(flag.clone());
                    argv.push(scalar(value));
                }
            }
        }
        argv
    }
}

fn scalar(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// Interface names a module may not define: `cardo`, the first name part
/// of every operation the base provider or the kernel host serves, and the
/// names the CLI routes to its own handlers.
pub(crate) fn reserved() -> BTreeSet<String> {
    let mut names: BTreeSet<String> = crate::RESERVED_NAMES
        .iter()
        .map(|n| (*n).to_owned())
        .collect();
    names.insert("cardo".into());
    names.extend(cardo_runtime::wire3::built_in_interfaces());
    names.extend(
        crate::kernel::kernel_operation_names()
            .into_iter()
            .filter_map(|n| n.split('.').next().map(str::to_owned)),
    );
    names
}

type Push<'a> = dyn FnMut(&str, &str, String, &str) + 'a;

/// Reads `interfaces/*.json` and `implements` for module `name` at `dir`.
/// `own_app` is the kernel's name when this is one of its own modules.
pub(crate) fn read(
    dir: &Path,
    name: &str,
    own_app: Option<&str>,
    implements: Option<&Value>,
    vars: &Vars,
    push: &mut Push<'_>,
    reserved: &BTreeSet<String>,
) -> Interfaces {
    let mut out = Interfaces::default();
    // What each interface file defined, and the definitions it refused, so
    // a binding that names neither says what the file did define.
    let mut files: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut refused: BTreeSet<String> = BTreeSet::new();
    for file in super::sorted_files(&dir.join("interfaces"), "json") {
        let stem = file
            .file_stem()
            .unwrap_or_default()
            .to_string_lossy()
            .to_string();
        let at = format!("interfaces/{stem}.json");
        if !valid_name(&stem) {
            push(
                &at,
                "name_invalid",
                format!("{stem:?} is not an interface name"),
                "name the file with lowercase letters, digits, '-' and '_', starting with a letter",
            );
            continue;
        }
        if reserved.contains(&stem) {
            push(
                &at,
                "name_reserved",
                format!(
                    "{stem:?} is reserved: cardo, its kernel or its CLI already answers that name"
                ),
                "name the interface something of the module's own",
            );
            continue;
        }
        if own_app.is_none() && stem != name {
            push(
                &at,
                "foreign_prefix",
                format!(
                    "a module defines only its own interface, {name:?}, and this file defines {stem:?}"
                ),
                &format!(
                    "rename the file interfaces/{name}.json; only a kernel's own modules may define other interfaces"
                ),
            );
            continue;
        }
        let parsed: Value = match std::fs::read(&file)
            .map_err(|e| e.to_string())
            .and_then(|b| serde_json::from_slice(&b).map_err(|e| e.to_string()))
        {
            Ok(value) => value,
            Err(error) => {
                push(
                    &at,
                    "interface_invalid",
                    format!("{at}: {error}"),
                    "make the file one JSON object: {\"operations\": {...}}",
                );
                continue;
            }
        };
        let Some(object) = parsed.as_object() else {
            push(
                &at,
                "interface_invalid",
                format!("{at} is not an object"),
                "make the file one JSON object: {\"operations\": {...}}",
            );
            continue;
        };
        for key in object.keys().filter(|k| *k != "operations") {
            push(
                &format!("{at}.{key}"),
                "unknown_field",
                format!("an interface file has no field {key:?}"),
                "an interface file takes only operations",
            );
        }
        let Some(operations) = object.get("operations").and_then(Value::as_object) else {
            push(
                &format!("{at}.operations"),
                "interface_invalid",
                "operations is missing or not an object".into(),
                "write {\"operations\": {\"<name>\": {...}}}",
            );
            continue;
        };
        for (key, definition) in operations {
            let full = format!("{stem}.{key}");
            let at = format!("{at}.operations.{key}");
            if key.is_empty() || !key.split('.').all(valid_name) {
                push(
                    &at,
                    "name_invalid",
                    format!("{key:?} is not an operation name"),
                    "name it with lowercase letters, digits, '-' and '_', starting with a letter",
                );
                continue;
            }
            if definition["input"]["fields"].get("graph").is_some() {
                push(
                    &format!("{at}.input.fields.graph"),
                    "graph_parameter",
                    format!(
                        "{full} takes an input named graph, which the wire reads as the graph a request addresses, so no call could pass it"
                    ),
                    "rename the field; an operation on a graph leaves it out and sets fences: graph",
                );
                refused.insert(full.clone());
                files.entry(stem.clone()).or_default().push(full);
                continue;
            }
            match declaration(&full, definition) {
                Ok(op) => {
                    out.definitions.insert(full.clone(), op);
                }
                Err((rule, message, fix)) => {
                    push(&at, &rule, message, &fix);
                    refused.insert(full.clone());
                }
            }
            files.entry(stem.clone()).or_default().push(full);
        }
    }
    match implements {
        None => {}
        Some(Value::Object(implements)) => {
            for (operation, entry) in implements {
                let at = format!("module.json.implements.{operation}");
                if let Some(settings) = entry.get("program") {
                    let deadline = settings.get("deadline_ms").and_then(Value::as_u64);
                    let valid = entry.as_object().is_some_and(|fields| fields.len() == 1)
                        && settings.as_object().is_some_and(|fields| {
                            fields.is_empty()
                                || fields.len() == 1
                                    && deadline.is_some_and(|ms| (1..=30_000).contains(&ms))
                        })
                        && out
                            .definitions
                            .get(operation)
                            .is_none_or(|op| op["long"] != true);
                    if valid && operation.split_once('.').is_some() {
                        out.program_deadlines
                            .insert(operation.clone(), deadline.map(Duration::from_millis));
                    } else {
                        push(
                            &at,
                            "invalid_field",
                            "invalid program settings".into(),
                            "use a short operation and program: {deadline_ms: 1..30000}",
                        );
                    }
                    continue;
                }
                let Some(definition) = out.definitions.get(operation) else {
                    // Its definition was refused above; that is the one to fix.
                    if refused.contains(operation) {
                        continue;
                    }
                    let file = interface_file(operation);
                    let stem = file.trim_end_matches(".json");
                    let short = operation.split_once('.').map_or("", |(_, rest)| rest);
                    let (message, fix) = match files.get(stem) {
                        Some(defined) => (
                            format!(
                                "implements names {operation}, and interfaces/{file} defines {}",
                                defined.join(", ")
                            ),
                            format!(
                                "key the definition {short:?} under operations: the file's name, {stem}, is its prefix"
                            ),
                        ),
                        None => (
                            format!(
                                "implements names {operation}, which no interface file of this module defines"
                            ),
                            format!(
                                "define it in interfaces/{file} as {{\"operations\": {{{short:?}: {{...}}}}}}, or remove it from implements"
                            ),
                        ),
                    };
                    push(&at, "command_template_invalid", message, &fix);
                    continue;
                };
                if let Some(binding) = bind(
                    dir,
                    &at,
                    operation,
                    definition,
                    entry,
                    vars,
                    push,
                    &mut out.unresolved,
                ) {
                    out.bindings.insert(operation.clone(), Arc::new(binding));
                }
            }
        }
        Some(_) => push(
            "module.json.implements",
            "invalid_field",
            "implements is not an object".into(),
            "write implements as {\"<operation>\": {\"command\": {...}}}",
        ),
    }
    out
}

/// The fix for a definition that is not one: a whole minimal definition.
const SKELETON: &str = "write {\"input\": {\"kind\": \"object\", \"fields\": {\"name\": {\"kind\": \"string\"}}, \"required\": [\"name\"]}, \"output\": {\"kind\": \"object\", \"fields\": {\"greeting\": {\"kind\": \"string\"}}}}, with \"fences\": \"none\" for an unfenced operation (cardo help modules)";

/// One definition as the owner's declaration: the fields
/// `OperationDeclaration` takes, minus `name`, plus `errors`.
fn declaration(full: &str, definition: &Value) -> Result<Value, (String, String, String)> {
    let Some(fields) = definition.as_object() else {
        return Err((
            "interface_invalid".into(),
            "a definition is an object".into(),
            SKELETON.into(),
        ));
    };
    if fields.contains_key("name") {
        return Err((
            "unknown_field".into(),
            format!("a definition takes no name: its key is the name, so this one is {full}"),
            "remove name".into(),
        ));
    }
    let unknown: Vec<&str> = fields
        .keys()
        .map(String::as_str)
        .filter(|key| authoring::find(DEFINITION_FIELDS, key).is_none())
        .collect();
    if !unknown.is_empty() {
        return Err((
            "unknown_field".into(),
            format!(
                "{full}: a definition has no field {}; it takes {}",
                unknown.join(", "),
                authoring::names(DEFINITION_FIELDS)
            ),
            "remove it, or rename it to a field the definition takes (cardo help modules)".into(),
        ));
    }
    let missing: Vec<&str> = DEFINITION_FIELDS
        .iter()
        .filter(|f| f.required && !fields.contains_key(f.name))
        .map(|f| f.name)
        .collect();
    if !missing.is_empty() {
        return Err((
            "interface_invalid".into(),
            format!(
                "{full}: a definition needs {}, and this one has no {}",
                DEFINITION_FIELDS
                    .iter()
                    .filter(|f| f.required)
                    .map(|f| f.name)
                    .collect::<Vec<_>>()
                    .join(" and "),
                missing.join(" or ")
            ),
            SKELETON.into(),
        ));
    }
    let mut with_name = fields.clone();
    with_name.insert("name".into(), json!(full));
    // The owner's spelling of a graph fence (wire v3 §1).
    if with_name.get("fences") == Some(&json!("graph")) {
        with_name.insert("fences".into(), json!("document"));
    }
    match serde_json::from_value::<OperationDeclaration>(Value::Object(with_name)) {
        Ok(parsed) => Ok(serde_json::to_value(&parsed).expect("a declaration serializes")),
        Err(error) => {
            let text = error.to_string();
            let rule = if text.contains("unknown field") {
                "unknown_field"
            } else {
                "interface_invalid"
            };
            Err((
                rule.into(),
                format!("{full}: {text}"),
                "fix the definition's field the message names (cardo help modules, cardo help types)"
                    .into(),
            ))
        }
    }
}

/// Reads `implements` from an already-parsed `app.json`.
pub(crate) fn implements(app: &Map<String, Value>) -> Option<&Value> {
    app.get("implements")
}
