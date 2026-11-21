//! Interface files and command bindings (design `cardo-lattice-v1.md`
//! §3.5.1): operations a module defines as data in `interfaces/*.json`,
//! and the `implements` object of its `app.json` that binds one to a
//! command.
//!
//! Everything here is read and checked the same way for a live load, a
//! hot reload and the offline `cardo check`. Kernel variables resolve at
//! load: they are fixed for the kernel's life, and `{module}` is the
//! module's own directory.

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

#[allow(clippy::too_many_arguments)]
fn bind(
    dir: &Path,
    at: &str,
    operation: &str,
    definition: &Value,
    entry: &Value,
    vars: &Vars,
    push: &mut Push<'_>,
    unresolved: &mut BTreeSet<String>,
) -> Option<Binding> {
    let invalid = "command_template_invalid";
    let Some(entry) = entry.as_object() else {
        push(
            at,
            invalid,
            format!("{operation}'s implementation is not an object"),
            "write {\"command\": {...}}",
        );
        return None;
    };
    for key in entry.keys().filter(|k| *k != "command") {
        push(
            &format!("{at}.{key}"),
            "unknown_field",
            format!("an implementation has no kind {key:?}"),
            "the one implementation kind is command",
        );
    }
    let Some(command) = entry.get("command").and_then(Value::as_object) else {
        push(
            at,
            invalid,
            format!("{operation} names no command"),
            "write {\"command\": {\"argv\": [...], \"timeout_s\": 30}}",
        );
        return None;
    };
    let at = format!("{at}.command");
    let mut ok = true;
    let mut fail = |path: &str, rule: &str, message: String, fix: &str| {
        ok = false;
        push(path, rule, message, fix);
    };
    for key in command.keys() {
        if authoring::find(COMMAND_FIELDS, key).is_none() {
            fail(
                &format!("{at}.{key}"),
                "unknown_field",
                format!("a command has no field {key:?}"),
                &format!(
                    "a command takes {} (cardo help modules)",
                    authoring::names(COMMAND_FIELDS)
                ),
            );
        }
    }
    let declared: OperationDeclaration =
        serde_json::from_value(definition.clone()).expect("checked when read");
    if declared.fences != OperationFences::None {
        fail(
            &at,
            "command_graph_operation",
            format!("{operation} takes a graph, and a command is given no graph"),
            "define the operation with \"fences\": \"none\", or implement it with a Python handler",
        );
        return None;
    }
    let fields: BTreeMap<String, (Schema, bool, bool)> = match &declared.input {
        Schema::Object(object) => object
            .fields
            .iter()
            .map(|(name, schema)| {
                (
                    name.clone(),
                    (
                        schema.clone(),
                        object.required.contains(name),
                        object.nullable.contains(name),
                    ),
                )
            })
            .collect(),
        _ => BTreeMap::new(),
    };
    let module = dir.to_string_lossy().to_string();
    let lookup = |name: &str| -> Option<String> {
        if name == "module" {
            Some(module.clone())
        } else {
            vars.values.get(name).cloned()
        }
    };
    let known_var = |name: &str| name == "module" || vars.values.contains_key(name);
    let field_names = || fields.keys().cloned().collect::<Vec<_>>().join(", ");
    // Resolve one template with kernel variables only.
    let resolve = |path: &str,
                   text: &str,
                   fail: &mut dyn FnMut(&str, &str, String, &str),
                   unresolved: &mut BTreeSet<String>|
     -> Option<String> {
        let segments = match segments(text) {
            Ok(segments) => segments,
            Err(message) => {
                fail(
                    path,
                    invalid,
                    message,
                    "write {name} for a value, {{ and }} for a literal brace",
                );
                return None;
            }
        };
        let mut out = String::new();
        let mut complete = true;
        for segment in segments {
            match segment {
                Segment::Text(text) => out.push_str(&text),
                Segment::Name(name) => {
                    if fields.contains_key(&name) && known_var(&name) {
                        fail(
                            path,
                            invalid,
                            format!("{{{name}}} is both an input field and a kernel variable"),
                            "rename the input field",
                        );
                        return None;
                    }
                    if fields.contains_key(&name) {
                        fail(
                            path,
                            invalid,
                            format!("{{{name}}} is an input field inside a larger string"),
                            "make the field a whole argv element, or take the arguments on stdin with \"stdin\": \"args\"",
                        );
                        return None;
                    }
                    match lookup(&name) {
                        Some(value) => out.push_str(&value),
                        None if vars.offline => {
                            unresolved.insert(name);
                            complete = false;
                        }
                        None => {
                            let fix = if authoring::is_literal_text(&name) {
                                format!(
                                    "{{{name}}} reads as literal text, not a variable: write {{{{ and }}}} for a literal brace, as in \"{{{{{name}}}}}\""
                                )
                            } else {
                                format!(
                                    "supply the variable: `cardo serve DIR --var {name}=VALUE`, or App::command_var(\"{name}\", value) in a Rust kernel; for a literal brace write {{{{ and }}}}"
                                )
                            };
                            fail(
                                path,
                                "command_var_unknown",
                                format!(
                                    "{{{name}}} names no input field of {operation} ({}) and no kernel variable",
                                    if fields.is_empty() {
                                        "it has none".to_string()
                                    } else {
                                        field_names()
                                    }
                                ),
                                &fix,
                            );
                            return None;
                        }
                    }
                }
            }
        }
        complete.then_some(out)
    };
    // argv.
    let mut argv = Vec::new();
    match command.get("argv").and_then(Value::as_array) {
        Some(list) if !list.is_empty() => {
            for (i, element) in list.iter().enumerate() {
                let path = format!("{at}.argv[{i}]");
                let Some(text) = element.as_str() else {
                    fail(
                        &path,
                        invalid,
                        "an argv element is a string".into(),
                        "write each element as a string",
                    );
                    continue;
                };
                let whole_field = match segments(text) {
                    Ok(s) if s.len() == 1 => match &s[0] {
                        Segment::Name(n) if fields.contains_key(n) && !known_var(n) => {
                            Some(n.clone())
                        }
                        _ => None,
                    },
                    _ => None,
                };
                if let Some(field) = whole_field {
                    let (schema, required, nullable) = &fields[&field];
                    if i == 0 {
                        fail(
                            &path,
                            "command_executable_relative",
                            format!("the executable is the input field {{{field}}}"),
                            "make argv[0] an absolute path, or begin it with a kernel variable such as {module}",
                        );
                    } else if !required || *nullable || !is_scalar(schema) {
                        fail(
                            &path,
                            invalid,
                            format!(
                                "{{{field}}} must be a required, non-nullable string, integer, number or enum to appear in argv"
                            ),
                            "move an optional field to options, a boolean to flags, or take the arguments on stdin with \"stdin\": \"args\"",
                        );
                    } else {
                        argv.push(Element::Field(field));
                    }
                    continue;
                }
                if i == 0
                    && !(text.starts_with('/') || text.starts_with('{') && !text.starts_with("{{"))
                {
                    fail(
                        &path,
                        "command_executable_relative",
                        format!("the executable {text:?} is not an absolute path"),
                        "write an absolute path, or begin it with a kernel variable such as {module}; nothing is looked up on PATH",
                    );
                    continue;
                }
                if let Some(resolved) = resolve(&path, text, &mut fail, unresolved) {
                    if i == 0 && !Path::new(&resolved).is_absolute() {
                        fail(
                            &path,
                            "command_executable_relative",
                            format!(
                                "the executable {text:?} is {resolved:?}, which is not an absolute path"
                            ),
                            "supply an absolute path for the variable (nothing is looked up on PATH)",
                        );
                        continue;
                    }
                    argv.push(Element::Text(resolved));
                } else {
                    argv.push(Element::Text(String::new()));
                }
            }
        }
        _ => fail(
            &format!("{at}.argv"),
            invalid,
            "argv is missing or empty".into(),
            "write argv as a non-empty list of strings",
        ),
    }
    // flags and options.
    let mut flagged = BTreeSet::new();
    let mut pairs = |key: &str,
                     fail: &mut dyn FnMut(&str, &str, String, &str)|
     -> Vec<(String, String)> {
        let mut out = Vec::new();
        match command.get(key) {
            None => {}
            Some(Value::Object(map)) => {
                for (field, flag) in map {
                    let path = format!("{at}.{key}.{field}");
                    let Some(flag) = flag.as_str() else {
                        fail(
                            &path,
                            invalid,
                            "a flag is a string".into(),
                            "write the flag as a string, \"--name\"",
                        );
                        continue;
                    };
                    let Some((schema, _, _)) = fields.get(field) else {
                        fail(
                            &path,
                            invalid,
                            format!("{field:?} is not an input field of {operation}"),
                            &format!("name one of its fields: {}", field_names()),
                        );
                        continue;
                    };
                    let fits = if key == "flags" {
                        matches!(schema, Schema::Boolean(_))
                    } else {
                        is_scalar(schema)
                    };
                    if !fits {
                        fail(
                            &path,
                            invalid,
                            format!(
                                "{field:?} is not a {}",
                                if key == "flags" {
                                    "boolean"
                                } else {
                                    "string, integer, number or enum"
                                }
                            ),
                            "flags take boolean fields and options scalar ones; take any other on stdin with \"stdin\": \"args\"",
                        );
                        continue;
                    }
                    if !flagged.insert(field.clone()) {
                        fail(
                            &path,
                            invalid,
                            format!("{field:?} is in flags and options"),
                            "keep it in one",
                        );
                        continue;
                    }
                    out.push((field.clone(), flag.to_owned()));
                }
            }
            Some(_) => fail(
                &format!("{at}.{key}"),
                invalid,
                format!("{key} is not an object"),
                "write {\"<field>\": \"--flag\"}",
            ),
        }
        out
    };
    let flags = pairs("flags", &mut fail);
    let options = pairs("options", &mut fail);
    let stdin_args = match command.get("stdin").map(|v| v.as_str()) {
        None | Some(Some("none")) => false,
        Some(Some("args")) => true,
        _ => {
            fail(
                &format!("{at}.stdin"),
                invalid,
                "stdin is none or args".into(),
                "write \"stdin\": \"none\" (the default) or \"args\"",
            );
            false
        }
    };
    let exits = |key: &str,
                 default: Vec<i32>,
                 fail: &mut dyn FnMut(&str, &str, String, &str)|
     -> Vec<i32> {
        match command.get(key) {
            None => default,
            Some(Value::Array(list)) => {
                let codes: Vec<i32> = list
                    .iter()
                    .filter_map(|v| {
                        v.as_i64()
                            .filter(|c| (0..=255).contains(c))
                            .map(|c| c as i32)
                    })
                    .collect();
                if codes.len() != list.len() {
                    fail(
                        &format!("{at}.{key}"),
                        invalid,
                        format!("{key} holds a value that is not an exit code"),
                        "write exit codes from 0 to 255",
                    );
                }
                codes
            }
            Some(_) => {
                fail(
                    &format!("{at}.{key}"),
                    invalid,
                    format!("{key} is not a list"),
                    "write a list of exit codes, [0]",
                );
                default
            }
        }
    };
    let ok_exit = exits("ok_exit", vec![0], &mut fail);
    let refuse_exit = exits("refuse_exit", vec![], &mut fail);
    if let Some(both) = ok_exit.iter().find(|c| refuse_exit.contains(c)) {
        fail(
            &format!("{at}.refuse_exit"),
            invalid,
            format!("exit {both} is in ok_exit and refuse_exit"),
            "list each exit code in one of them",
        );
    }
    let timeout = match command.get("timeout_s").and_then(Value::as_f64) {
        Some(seconds) => match Duration::try_from_secs_f64(seconds) {
            Ok(duration) if !duration.is_zero() => duration,
            _ => {
                fail(
                    &format!("{at}.timeout_s"),
                    invalid,
                    "timeout_s is not a positive number".into(),
                    "write the call's deadline in seconds, for example 30",
                );
                Duration::from_secs(1)
            }
        },
        None => {
            fail(
                &format!("{at}.timeout_s"),
                invalid,
                "timeout_s is required".into(),
                "write the call's deadline in seconds, for example 30",
            );
            Duration::from_secs(1)
        }
    };
    if declared.long && declared.timeout.is_some() {
        fail(
            &format!("{at}.timeout_s"),
            invalid,
            format!("{operation} is long and sets timeout; a command's timeout_s is its timeout"),
            "remove timeout from the definition",
        );
    }
    let cwd_text = command
        .get("cwd")
        .and_then(Value::as_str)
        .unwrap_or("{module}");
    if command.get("cwd").is_some_and(|c| !c.is_string()) {
        fail(
            &format!("{at}.cwd"),
            invalid,
            "cwd is not a string".into(),
            "write cwd as a path, \"{module}\"",
        );
    }
    let cwd = resolve(&format!("{at}.cwd"), cwd_text, &mut fail, unresolved).map(PathBuf::from);
    if let Some(cwd) = &cwd
        && !cwd.is_absolute()
    {
        fail(
            &format!("{at}.cwd"),
            invalid,
            format!("cwd {} is not absolute", cwd.display()),
            "begin cwd with {module} or an absolute path",
        );
    }
    let mut env = BTreeMap::new();
    match command.get("env") {
        None => {}
        Some(Value::Object(map)) => {
            for (key, value) in map {
                let path = format!("{at}.env.{key}");
                match value.as_str() {
                    Some(text) => {
                        if let Some(resolved) = resolve(&path, text, &mut fail, unresolved) {
                            env.insert(key.clone(), resolved);
                        }
                    }
                    None => fail(
                        &path,
                        invalid,
                        "an environment value is a string".into(),
                        "write the value as a string",
                    ),
                }
            }
        }
        Some(_) => fail(
            &format!("{at}.env"),
            invalid,
            "env is not an object".into(),
            "write env as {\"NAME\": \"value\"}",
        ),
    }
    let errors = declared.errors.iter().map(|e| e.code.clone()).collect();
    // Offline, a binding with an unresolved variable still implements its
    // operation; only `serve` resolves it.
    ok.then(|| Binding {
        argv,
        flags,
        options,
        stdin_args,
        ok_exit,
        refuse_exit,
        timeout,
        cwd: cwd.unwrap_or_else(|| dir.to_path_buf()),
        env,
        errors,
        terms: crate::calls::Terms::of(&declared, "timeout_s"),
    })
}

fn is_scalar(schema: &Schema) -> bool {
    matches!(
        schema,
        Schema::String(_) | Schema::Integer(_) | Schema::Number(_) | Schema::Enum(_)
    )
}

enum Segment {
    Text(String),
    Name(String),
}

/// `{name}` and literal text; `{{` and `}}` are literal braces.
fn segments(text: &str) -> Result<Vec<Segment>, String> {
    let mut out = Vec::new();
    let mut literal = String::new();
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '{' if chars.peek() == Some(&'{') => {
                chars.next();
                literal.push('{');
            }
            '}' if chars.peek() == Some(&'}') => {
                chars.next();
                literal.push('}');
            }
            '{' => {
                let mut name = String::new();
                loop {
                    match chars.next() {
                        Some('}') => break,
                        Some('{') | None => return Err(format!("{text:?} has an unclosed {{")),
                        Some(c) => name.push(c),
                    }
                }
                if name.is_empty() {
                    return Err(format!("{text:?} has an empty {{}}"));
                }
                if !literal.is_empty() {
                    out.push(Segment::Text(std::mem::take(&mut literal)));
                }
                out.push(Segment::Name(name));
            }
            '}' => return Err(format!("{text:?} has a }} with no {{")),
            c => literal.push(c),
        }
    }
    if !literal.is_empty() || out.is_empty() {
        out.push(Segment::Text(literal));
    }
    Ok(out)
}

/// Reads `implements` from an already-parsed `app.json`.
pub(crate) fn implements(app: &Map<String, Value>) -> Option<&Value> {
    app.get("implements")
}
