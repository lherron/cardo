//! Output modes and the CLI failure envelope (lattice §5.1).

use serde_json::{Map, Value, json};
use std::io::{IsTerminal, Write};
use std::path::Path;
use std::sync::OnceLock;

static MODE: OnceLock<Mode> = OnceLock::new();

struct Mode {
    text: bool,
    machine: bool,
}

pub fn set_mode(json: bool, text: bool) {
    let _ = MODE.set(Mode {
        text,
        machine: json || (!text && !std::io::stdout().is_terminal()),
    });
}

pub fn machine() -> bool {
    MODE.get().is_some_and(|mode| mode.machine)
}

#[derive(Debug)]
pub enum Fail {
    /// A script or running kernel owns the process output and exit.
    Script(u8),
    Refused(Value),
    Usage {
        code: &'static str,
        word: String,
        message: String,
    },
    Timeout(Value),
    StreamEnd(Value),
    Unknown(Value),
    NotLive {
        out: Value,
        error: Value,
    },
    Operation(String, Box<Fail>),
}

impl Fail {
    pub fn usage(code: &'static str, word: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Usage {
            code,
            word: word.into(),
            message: message.into(),
        }
    }

    pub fn bad(word: impl Into<String>, message: impl Into<String>) -> Self {
        Self::usage("bad_value", word, message)
    }

    pub fn missing(word: impl Into<String>, message: impl Into<String>) -> Self {
        Self::usage("missing_argument", word, message)
    }

    pub fn extra(word: impl Into<String>, message: impl Into<String>) -> Self {
        Self::usage("too_many_arguments", word, message)
    }

    pub fn invalid(message: String) -> Self {
        let word = message
            .split_whitespace()
            .next()
            .unwrap_or_default()
            .to_owned();
        Self::usage("bad_value", word, message)
    }

    pub fn unknown_flag<'a>(flag: &str, options: impl IntoIterator<Item = &'a str>) -> Self {
        let suggestion = suggest(flag, options);
        Self::usage(
            "unknown_flag",
            flag,
            format!("unknown flag {flag:?}{suggestion}"),
        )
    }

    pub fn with_op(self, op: &str) -> Self {
        Self::Operation(op.into(), Box::new(self))
    }

    /// The embedded error used by commands that report errors per row.
    pub fn error(&self) -> Value {
        match self {
            Self::Refused(error) | Self::Unknown(error) | Self::NotLive { error, .. } => {
                error.clone()
            }
            Self::Timeout(out) | Self::StreamEnd(out) => json!({
                "code": "timeout", "message": "the time bound elapsed", "details": out,
            }),
            Self::Usage {
                code,
                word,
                message,
            } => json!({"code": code, "message": message, "details": {"word": word}}),
            Self::Script(code) => json!({"code": "script", "exit": code}),
            Self::Operation(_, fail) => fail.error(),
        }
    }

    pub fn report(self, op: Option<&str>, usage_help: &str, root: &Path) -> u8 {
        let (error, exit, class, next) = match self {
            Self::Script(code) => return code,
            Self::StreamEnd(out) => {
                print(&out);
                return EXIT_TIME;
            }
            Self::Operation(name, fail) => return fail.report(Some(&name), usage_help, root),
            Self::Usage { .. } => (self.error(), EXIT_USAGE, "usage", vec![usage_help]),
            Self::Timeout(_) => (self.error(), EXIT_TIME, "timeout", vec![]),
            Self::Unknown(error) => (error, EXIT_UNKNOWN, "unknown", vec![]),
            Self::Refused(error) => {
                let code = error["code"].as_str().unwrap_or_default();
                let help = matches!(
                    code,
                    "fence_mismatch" | "target_required" | "protocol_mismatch"
                ) || cardo_runtime::wire3::card::errors()
                    .as_array()
                    .is_some_and(|errors| errors.iter().any(|entry| entry["code"] == code));
                let next = if help {
                    vec!["cardo help errors"]
                } else {
                    vec![]
                };
                if unknown_effect(&error) {
                    (error, EXIT_UNKNOWN, "unknown", next)
                } else {
                    (error, EXIT_REFUSED, "refusal", next)
                }
            }
            Self::NotLive { out, mut error } => {
                refusal_lines(&error);
                let socket = out["socket"].as_str().or(out["record"]["socket"].as_str());
                let endpoint = socket.map_or_else(|| root.display().to_string(), str::to_owned);
                let message = error["message"].as_str().unwrap_or_default();
                if !message.contains(&endpoint) {
                    error["message"] = json!(format!("{message} (at {endpoint})"));
                }
                let mut next = vec!["cardo ls"];
                if out["record"].is_object() {
                    next.push("cardo ls --all");
                }
                // Status consumers read these registry fields at top level.
                if machine() {
                    let mut envelope = failure_json(op, error, "transport", &next);
                    if let Value::Object(status) = out {
                        envelope
                            .as_object_mut()
                            .expect("envelope object")
                            .extend(status);
                    }
                    line(&envelope);
                }
                return EXIT_NOT_LIVE;
            }
        };
        match class {
            "usage" => {
                eprintln!("cardo: {}", error["message"].as_str().unwrap_or_default());
                eprintln!("usage: {usage_help}");
            }
            "timeout" => eprintln!("timeout: {}", error["details"]),
            _ => refusal_lines(&error),
        }
        if class == "usage" {
            return envelope(None, error, exit, class, &next);
        }
        let operation = error["details"]["op"].as_str().map(str::to_owned);
        envelope(operation.as_deref().or(op), error, exit, class, &next)
    }
}

fn envelope(op: Option<&str>, error: Value, exit: u8, class: &str, next: &[&str]) -> u8 {
    failure_envelope(op, error, class, next);
    exit
}

pub fn failure_envelope(op: Option<&str>, error: Value, class: &str, next: &[&str]) {
    if machine() {
        line(&failure_json(op, error, class, next));
    }
}

fn failure_json(op: Option<&str>, mut error: Value, class: &str, next: &[&str]) -> Value {
    if !error["details"].is_object() {
        error["details"] = json!({});
    }
    error["class"] = json!(class);
    error["next"] = json!(next);
    json!({"ok": false, "v": 1, "op": op, "error": error})
}

/// The app has already emitted its startup diagnostic to stderr.
pub fn startup_failure(exit: i32, error: Value) {
    if exit == i32::from(EXIT_NOT_LIVE) {
        failure_envelope(None, error, "transport", &["cardo ls", "cardo ls --all"]);
    } else {
        failure_envelope(None, error, "refusal", &[]);
    }
}

pub fn nearest<'a>(word: &str, options: impl IntoIterator<Item = &'a str>) -> Option<&'a str> {
    options.into_iter().find(|option| one_edit(word, option))
}

pub fn suggest<'a>(word: &str, options: impl IntoIterator<Item = &'a str>) -> String {
    nearest(word, options).map_or_else(String::new, |name| format!("; did you mean {name}?"))
}

fn one_edit(a: &str, b: &str) -> bool {
    let (a_len, b_len) = (a.chars().count(), b.chars().count());
    if a_len > b_len {
        return one_edit(b, a);
    }
    if b_len - a_len > 1 {
        return false;
    }
    let mut short = a.chars();
    let mut long = b.chars();
    while let (Some(a), Some(b)) = (short.next(), long.next()) {
        if a != b {
            return if a_len == b_len {
                short.eq(long)
            } else {
                std::iter::once(a).chain(short).eq(long)
            };
        }
    }
    a_len != b_len
}

pub use cardo_client::cli::{
    EXIT_NOT_LIVE, EXIT_REFUSED, EXIT_TIME, EXIT_UNKNOWN, EXIT_USAGE, refusal, unknown_effect,
};

impl From<cardo_client::Failure> for Fail {
    fn from(failure: cardo_client::Failure) -> Self {
        use cardo_client::Failure;
        match failure {
            Failure::Refused(error)
            | Failure::Transport {
                error,
                status: None,
            } => Self::Refused(error.into_json()),
            Failure::Usage(message) => Self::invalid(message),
            Failure::Timeout(status) => Self::Timeout(status),
            Failure::OutcomeUnknown(error) => Self::Unknown(error.into_json()),
            Failure::NotLive { status, error }
            | Failure::Transport {
                error,
                status: Some(status),
            } => Self::NotLive {
                out: status,
                error: error.into_json(),
            },
        }
    }
}

/// [`refusal`] as a [`Fail::Refused`].
pub fn refused(code: &str, path: &str, message: &str, fix: &str) -> Fail {
    Fail::Refused(refusal(code, path, message, fix))
}

/// One stderr line per violation, `code: path: message -- fix: …`; a
/// refusal with no violations prints `code: message`.
pub fn refusal_lines(error: &Value) {
    let code = error["code"].as_str().unwrap_or("refused");
    let violations = error["details"]["violations"].as_array();
    match violations {
        Some(violations) if !violations.is_empty() => {
            for v in violations {
                let path = v["path"].as_str().unwrap_or("");
                let message = v["message"]
                    .as_str()
                    .map(str::to_string)
                    .unwrap_or_else(|| v["message"].to_string());
                // A message that begins with its own path prints it once.
                let message = message
                    .strip_prefix(path)
                    .and_then(|rest| rest.strip_prefix(": "))
                    .filter(|_| !path.is_empty())
                    .map_or(message.clone(), str::to_owned);
                eprintln!(
                    "{code}: {path}: {message} -- fix: {}",
                    v["fix"].as_str().unwrap_or("")
                );
            }
        }
        _ => eprintln!(
            "{code}: {}",
            error["message"]
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| error["message"].to_string())
        ),
    }
    if code == "target_required" {
        eprintln!("cardo: pass --fence TOKEN from a read of this graph");
    }
}

/// The command's one stdout object: JSON, or with `--text` a table.
pub fn print(value: &impl serde::Serialize) {
    let rendered = if MODE.get().is_some_and(|mode| mode.text) {
        render(&serde_json::to_value(value).expect("CLI output serializes"))
    } else {
        serde_json::to_string(value).expect("CLI output serializes")
    };
    let mut stdout = std::io::stdout().lock();
    let _ = writeln!(stdout, "{rendered}");
    let _ = stdout.flush();
}

pub fn help(value: &impl serde::Serialize) {
    let value = serde_json::to_value(value).expect("help serializes");
    if machine() {
        line(&value);
    } else {
        println!("{}", render(&value));
    }
}

/// One line of a stream (`watch`, `wait`'s progress, `follow`, `log`):
/// always JSON, flushed at once.
pub fn line(value: &Value) {
    let mut stdout = std::io::stdout().lock();
    let _ = writeln!(stdout, "{value}");
    let _ = stdout.flush();
}

/// The `--text` form: scalar members as `key: value` lines, then the
/// first array of objects as a table, every value whole.
fn render(value: &Value) -> String {
    if let Some(instruction) = value["read_first"].as_str() {
        return format!(
            "{}\n{}\nBase verbs: {}",
            instruction,
            serde_json::to_string(&json!({"commands": value["commands"], "types": value["types"]}))
                .expect("help declarations serialize"),
            value["base_verbs"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    if value.get("topic").is_some()
        && let Some(text) = value["text"].as_str()
    {
        return text.trim_end().to_owned();
    }
    if let Some(card) = value
        .get("card")
        .and_then(|card| card.get("text"))
        .and_then(Value::as_str)
    {
        return card.trim_end().to_owned();
    }
    let Value::Object(map) = value else {
        return cell(value);
    };
    let mut lines = Vec::new();
    let mut table: Option<(&str, &Vec<Value>)> = None;
    for (key, member) in map {
        match member {
            Value::Array(items)
                if table.is_none() && !items.is_empty() && items.iter().all(Value::is_object) =>
            {
                table = Some((key, items));
            }
            _ => lines.push(format!("{key}: {}", cell(member))),
        }
    }
    if let Some((key, items)) = table {
        lines.push(format!("{key}:"));
        lines.extend(rows(items));
    }
    lines.join("\n")
}

/// A table of objects. A `payload` member is spread into its fields.
fn rows(items: &[Value]) -> Vec<String> {
    let flat: Vec<Map<String, Value>> = items
        .iter()
        .map(|item| {
            let mut flat = Map::new();
            for (key, value) in item.as_object().into_iter().flatten() {
                match (key.as_str(), value) {
                    ("payload", Value::Object(payload)) => {
                        for (field, v) in payload {
                            flat.insert(field.clone(), v.clone());
                        }
                    }
                    ("domain" | "links", Value::Object(m)) if m.is_empty() => {}
                    _ => {
                        flat.insert(key.clone(), value.clone());
                    }
                }
            }
            flat
        })
        .collect();
    let mut columns: Vec<String> = Vec::new();
    for row in &flat {
        for key in row.keys() {
            if !columns.contains(key) {
                columns.push(key.clone());
            }
        }
    }
    let cells: Vec<Vec<String>> = flat
        .iter()
        .map(|row| {
            columns
                .iter()
                .map(|c| row.get(c).map_or(String::new(), cell))
                .collect()
        })
        .collect();
    let widths: Vec<usize> = columns
        .iter()
        .enumerate()
        .map(|(i, c)| {
            cells
                .iter()
                .map(|r| r[i].chars().count())
                .chain([c.len()])
                .max()
                .unwrap_or(0)
        })
        .collect();
    let format = |row: &[String]| {
        row.iter()
            .zip(&widths)
            .map(|(text, width)| format!("{text:<width$}"))
            .collect::<Vec<_>>()
            .join("  ")
            .trim_end()
            .to_string()
    };
    let mut out = vec![format(&columns)];
    out.extend(cells.iter().map(|row| format(row)));
    out
}

/// A value as text, whole: `--text` never cuts what it prints.
fn cell(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}
