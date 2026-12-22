//! The command that calls an operation, written out so it can be copied: on a
//! kernel's card, in `describe`, and in the refusal of a call typed another
//! way.

use crate::args;
use crate::out::Fail;
use cardo_client::cli::Session;
use cardo_runtime::wire3::card::estimate_tokens;
use serde_json::{Map, Value, json};

/// One shell word: as it is when the shell leaves it alone, else quoted.
fn quote(word: &str) -> String {
    let plain = |c: char| c.is_ascii_alphanumeric() || "-_./:@=,+%".contains(c);
    if !word.is_empty() && word.chars().all(plain) {
        word.to_owned()
    } else {
        format!("'{}'", word.replace('\'', "'\\''"))
    }
}

/// `cardo <address>` as this command reached the kernel, `--root` included
/// when it is not the default.
pub fn prefix(s: &Session) -> String {
    let root = if s.root == cardo_app::args::default_root() {
        String::new()
    } else {
        format!("--root {} ", quote(&s.root.display().to_string()))
    };
    let mut address = s.at(s.addr.owner.as_deref());
    if let Some(graph) = &s.addr.graph {
        address = format!("{address}/{graph}");
    }
    format!("cardo {root}{address}")
}

/// Whether a call presents a fence. A built-in says so by requiring `target`.
pub fn fenced(operation: &Value) -> bool {
    if operation["provider"] == "cardo" {
        return operation["input"]["required"]
            .as_array()
            .is_some_and(|required| required.iter().any(|name| name == "target"));
    }
    operation["fences_on"] == "graph"
        && operation["effect"] == "write"
        && operation["kind"] != "ingest"
}

/// The arguments to show: the first declared example's, else a value to
/// replace for each required field.
fn shown_args(operation: &Value) -> Value {
    if let Some(args) = operation["examples"][0]["args"].as_object() {
        return json!(args);
    }
    let required = operation["input"]["required"].as_array();
    let args: Map<String, Value> = required
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .filter(|name| operation["provider"] != "cardo" || *name != "target")
        .map(|name| {
            let kind = operation["input"]["fields"][name]["kind"].as_str();
            (
                name.to_owned(),
                json!(format!("<{}>", kind.unwrap_or("value"))),
            )
        })
        .collect();
    Value::Object(args)
}

/// `cardo <mount> op NAME 'ARGS-JSON' --fence TOKEN` for one operation.
fn command(s: &Session, operation: &Value, args: &Value, fence: Option<&str>) -> String {
    let mut text = format!(
        "{} op {}",
        prefix(s),
        operation["name"].as_str().unwrap_or("NAME")
    );
    if args.as_object().is_some_and(|args| !args.is_empty()) {
        text = format!("{text} '{}'", args.to_string().replace('\'', "'\\''"));
    }
    match fence {
        Some(fence) => format!("{text} --fence {}", quote(fence)),
        None if fenced(operation) => format!("{text} --fence TOKEN"),
        None => text,
    }
}

/// The call an operation's declaration shows.
pub fn example(s: &Session, operation: &Value) -> String {
    command(s, operation, &shown_args(operation), None)
}

/// Where TOKEN comes from.
pub fn token_note(s: &Session) -> String {
    format!(
        "TOKEN is the \"fence\" of your last read, such as {} query",
        prefix(s)
    )
}

/// Adds how to call an operation to a kernel's card, after its first line:
/// one read and one write of the kernel's own, from their examples, within
/// the card's budget.
pub fn on_card(s: &mut Session, result: &mut Value, module: Option<&str>) -> Result<(), Fail> {
    let Some(text) = result["card"]["text"].as_str().map(str::to_owned) else {
        return Ok(());
    };
    let owner = s.addr.owner.clone();
    let catalog = s
        .read("registry.discover", json!({}), owner.as_deref())?
        .result;
    let own: Vec<&Value> = catalog["operations"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|op| {
            let provider = op["provider"].as_str().unwrap_or("");
            !matches!(provider, "cardo" | "kernel")
                && op["kind"] != "ingest"
                && module.is_none_or(|m| provider.rsplit('.').next() == Some(m))
        })
        .collect();
    let pick = |write: bool| {
        let of = |op: &&&Value| fenced(op) == write;
        own.iter()
            .filter(of)
            .find(|op| op["examples"][0]["args"].is_object())
            .or_else(|| own.iter().find(of))
            .map(|op| example(s, op))
    };
    let (read, write) = (pick(false), pick(true));
    let note = write.as_ref().map(|_| token_note(s));
    let form = format!("{} op NAME 'ARGS-JSON' --fence TOKEN", prefix(s));
    let choices = [
        [read, write.clone(), note.clone()],
        [None, write, note],
        [Some(form), None, None],
    ];
    let budget = result["card"]["budget"].as_u64().unwrap_or(u64::MAX) as usize;
    let (head, body) = text.split_once('\n').unwrap_or((&text, ""));
    for lines in choices {
        let lines: Vec<String> = lines.into_iter().flatten().collect();
        if lines.is_empty() {
            continue;
        }
        let call = format!("call       {}", lines.join("\n           "));
        let text = format!("{head}\n{call}\n{body}");
        let tokens = estimate_tokens(&text);
        if tokens <= budget {
            result["card"]["text"] = json!(text.trim_end());
            result["card"]["tokens"] = json!(tokens);
            break;
        }
    }
    Ok(())
}

/// The declaration `word` names: an operation's full name, or a short name
/// only one operation has.
fn declared(s: &mut Session, word: &str) -> Option<Value> {
    let owner = s.owner().ok()?;
    let catalog = s
        .read("registry.discover", json!({}), owner.as_deref())
        .ok()?
        .result;
    let operations = catalog["operations"].as_array()?;
    if let Some(found) = operations.iter().find(|op| op["name"] == word) {
        return Some(found.clone());
    }
    let mut short = operations.iter().filter(|op| {
        !matches!(op["provider"].as_str(), Some("cardo" | "kernel"))
            && op["name"]
                .as_str()
                .and_then(|name| name.split_once('.'))
                .is_some_and(|(_, short)| short == word)
    });
    match (short.next(), short.next()) {
        (Some(one), None) => Some(one.clone()),
        _ => None,
    }
}

/// A word's value for a field: text for a field that holds text, else JSON
/// when it parses.
fn typed(schema: &Value, text: &str) -> Value {
    match schema["kind"].as_str() {
        Some("string" | "enum" | "reference") => json!(text),
        Some("file_in" | "file_out") if !text.starts_with('{') => json!({"path": text}),
        _ => args::value(text),
    }
}

/// The command `words` meant: `op`'s own form, with `field=value` and
/// `--field value` words as members of the JSON object. Its second line, when
/// there is one, names the fields the operation does not have.
fn corrected(s: &mut Session, operation: &Value, words: &[String]) -> String {
    let fields = &operation["input"]["fields"];
    let mut given = Map::new();
    let mut unknown = Vec::new();
    let mut fence = None;
    let mut put = |name: &str, text: &str| {
        let name = match fields.get(name) {
            Some(_) => name.to_owned(),
            None => name.replace('-', "_"),
        };
        match fields.get(&name) {
            Some(schema) => {
                given.insert(name, typed(schema, text));
            }
            None => unknown.push(name),
        }
    };
    let mut objects = Vec::new();
    let mut words = words.iter().peekable();
    while let Some(word) = words.next() {
        if let Some(token) = word.strip_prefix("--fence=") {
            fence = Some(token.to_owned());
        } else if word == "--fence" {
            fence = words.next().cloned();
        } else if let Ok(Value::Object(object)) = serde_json::from_str(word) {
            objects.push(object);
        } else if let Some((name, text)) = word.trim_start_matches("--").split_once('=') {
            put(name, text);
        } else if word == "--help" || word == "-h" {
            // Asking about the call, not a field of it.
        } else if word == "--args" && !fields["args"].is_object() {
            // The object itself is the next word.
        } else if let Some(name) = word.strip_prefix("--") {
            match words.next_if(|next| !next.starts_with("--")) {
                Some(text) => put(name, text),
                None => put(name, "true"),
            }
        }
    }
    for object in objects {
        given.extend(object);
    }
    let args = if given.is_empty() {
        shown_args(operation)
    } else {
        Value::Object(given)
    };
    let mut text = command(s, operation, &args, fence.as_deref());
    if fence.is_none() && fenced(operation) {
        text = format!("{text}\n{}", token_note(s));
    }
    if !unknown.is_empty() {
        let fields: Vec<&str> = fields
            .as_object()
            .into_iter()
            .flatten()
            .map(|(name, _)| name.as_str())
            .collect();
        text = format!(
            "{text}\n{} has no field {}; its fields are {}",
            operation["name"].as_str().unwrap_or_default(),
            unknown.join(", "),
            fields.join(", ")
        );
    }
    text
}

/// A usage error in `op`'s words, with the command they meant.
pub fn correct_op(s: &mut Session, words: &[String], fail: Fail) -> Fail {
    let Fail::Usage {
        code,
        word,
        message,
    } = fail
    else {
        return fail;
    };
    let name = words.iter().find(|word| !word.starts_with('-')).cloned();
    let Some(operation) = name.as_deref().and_then(|name| declared(s, name)) else {
        return Fail::Usage {
            code,
            word,
            message,
        };
    };
    let rest: Vec<String> = words
        .iter()
        .filter(|word| Some(*word) != name.as_ref())
        .cloned()
        .collect();
    let command = corrected(s, &operation, &rest);
    // Only what was wrong: the command below says the usage better.
    let message = message.lines().next().unwrap_or_default();
    Fail::usage(
        code,
        word,
        format!("{message}. The arguments are one JSON object:\n{command}"),
    )
}

/// What to type for a declared name in a verb's place, if the kernel has it.
pub fn for_name(s: &mut Session, word: &str, words: &[String]) -> Option<String> {
    if let Some(operation) = declared(s, word) {
        let name = operation["name"].as_str().unwrap_or(word).to_owned();
        let command = corrected(s, &operation, words);
        return Some(format!(
            "{name} is an operation; call it with op:\n{command}"
        ));
    }
    let owner = s.owner().ok()?;
    s.read("registry.discover", json!({"type": word}), owner.as_deref())
        .ok()?;
    Some(format!(
        "{word} is a node type; read its nodes with query:\n{} query {word}",
        prefix(s)
    ))
}

/// A refusal for a missing fence, with the CLI's way to pass one.
pub fn fence_fix(s: &Session, mut fail: Fail) -> Fail {
    if let Fail::Refused(error) = &mut fail
        && error["code"] == "target_required"
        && let Some(violations) = error["details"]["violations"].as_array_mut()
    {
        for violation in violations {
            violation["fix"] = json!(format!("add --fence TOKEN. {}", token_note(s)));
        }
    }
    fail
}

/// Whether a schema declares the dotted `path`. What an `object` holds is
/// declared; past a map, a list or free JSON anything may be there.
fn declares(schema: &Value, path: &str) -> bool {
    if schema["kind"] != "object" {
        return true;
    }
    let (first, rest) = path
        .split_once('.')
        .map_or((path, None), |(first, rest)| (first, Some(rest)));
    schema["fields"]
        .get(first)
        .is_some_and(|field| rest.is_none_or(|rest| declares(field, rest)))
}

/// Refuses a `--where` field no queried node can have: the kernel would
/// answer it with zero rows.
pub fn check_where(
    s: &mut Session,
    kind: Option<&str>,
    wheres: &Map<String, Value>,
) -> Result<(), Fail> {
    if wheres.is_empty() {
        return Ok(());
    }
    let owner = s.owner()?;
    let catalog = s
        .read("registry.discover", json!({}), owner.as_deref())?
        .result;
    let types: Vec<&Value> = catalog["node_types"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|declared| kind.is_none_or(|kind| declared["name"] == kind))
        .collect();
    if types.is_empty() {
        // An unknown type is the kernel's to refuse.
        return Ok(());
    }
    for (path, value) in wheres {
        if path.starts_with("domain.") || types.iter().any(|t| declares(&t["payload"], path)) {
            continue;
        }
        let text = value
            .as_str()
            .map_or_else(|| value.to_string(), str::to_owned);
        let at = prefix(s);
        let message = match path.as_str() {
            "id" => format!(
                "--where matches a node's own fields, and an id is not one. Read the node by its id:\n{at} get {}",
                quote(&text)
            ),
            "type" => format!(
                "--where matches a node's own fields, and its type is not one. Name the type first:\n{at} query {}",
                quote(&text)
            ),
            _ => match kind {
                Some(kind) => {
                    let fields: Vec<&str> = types[0]["payload"]["fields"]
                        .as_object()
                        .into_iter()
                        .flatten()
                        .map(|(name, _)| name.as_str())
                        .collect();
                    format!(
                        "{kind} has no field {path:?}; its fields are {}",
                        fields.join(", ")
                    )
                }
                None => {
                    format!("no type here has a field {path:?}; {at} card lists each type's fields")
                }
            },
        };
        return Err(Fail::bad(path, message));
    }
    Ok(())
}
