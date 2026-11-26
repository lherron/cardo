//! Validate command bindings and expand their argument and environment templates.

use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) fn bind(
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
