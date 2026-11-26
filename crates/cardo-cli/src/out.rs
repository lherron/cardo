//! What the CLI prints and how it exits (design `cardo-lattice-v1.md` §5.1,
//! §6.2): one JSON object on stdout, a table with `--text`, and a refusal
//! as the refusal object on stdout plus one `code: path: message -- fix: …`
//! line per violation on stderr.

use serde_json::{Map, Value, json};
use std::io::Write;
use std::sync::OnceLock;

pub const EXIT_OK: u8 = 0;
static TEXT: OnceLock<bool> = OnceLock::new();

/// `--text` was given: print a table instead of JSON.
pub fn set_text(text: bool) {
    let _ = TEXT.set(text);
}

fn text() -> bool {
    TEXT.get().copied().unwrap_or(false)
}

/// Why a command did not end with exit 0.
#[derive(Debug)]
pub enum Fail {
    /// The script runner already printed its output and diagnostics.
    Script(u8),
    /// The kernel or the CLI refused: an error object `{code, message, details}`.
    Refused(Value),
    /// The command line is wrong; the message goes to stderr.
    Usage(String),
    /// A wait, watch or follow ended on its time bound; the object goes to stdout.
    Timeout(Value),
    /// A write was sent and its reply was lost: an error object.
    Unknown(Value),
    /// A raw reply carries an unknown effect and keeps its wire envelope.
    UnknownReply(Value),
    /// No live kernel holds the mount: the object for stdout and the error
    /// for the stderr line.
    NotLive { out: Value, error: Value },
}

impl Fail {
    /// The failure as an error object, for a command that reports several
    /// failures in one answer instead of ending on the first.
    pub fn error(&self) -> Value {
        match self {
            Fail::Refused(error) | Fail::Unknown(error) | Fail::NotLive { error, .. } => {
                error.clone()
            }
            Fail::UnknownReply(reply) => reply["error"].clone(),
            Fail::Timeout(out) => json!({"code": "timeout", "details": out}),
            Fail::Usage(message) => json!({"code": "usage", "message": message}),
            Fail::Script(code) => json!({"code": "script", "exit": code}),
        }
    }

    /// Prints what the failure carries and answers the exit code.
    pub fn report(self) -> u8 {
        match self {
            Fail::Script(code) => code,
            Fail::Refused(error) => {
                print(&json!({"ok": false, "error": error}));
                refusal_lines(&error);
                if unknown_effect(&error) {
                    EXIT_UNKNOWN
                } else {
                    EXIT_REFUSED
                }
            }
            Fail::Usage(message) => {
                eprintln!("cardo: {message}");
                eprintln!("usage: cardo <mount>[@<owner>][/<graph>] <verb> …   (cardo --help)");
                EXIT_USAGE
            }
            Fail::Timeout(out) => {
                print(&out);
                EXIT_TIME
            }
            Fail::Unknown(error) => {
                print(&json!({"ok": false, "error": error}));
                refusal_lines(&error);
                EXIT_UNKNOWN
            }
            Fail::UnknownReply(reply) => {
                line(&reply);
                EXIT_UNKNOWN
            }
            Fail::NotLive { out, error } => {
                print(&out);
                refusal_lines(&error);
                EXIT_NOT_LIVE
            }
        }
    }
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
            Failure::Usage(message) => Self::Usage(message),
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
    let rendered = if text() {
        render(&serde_json::to_value(value).expect("CLI output serializes"))
    } else {
        serde_json::to_string(value).expect("CLI output serializes")
    };
    let mut stdout = std::io::stdout().lock();
    let _ = writeln!(stdout, "{rendered}");
    let _ = stdout.flush();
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
