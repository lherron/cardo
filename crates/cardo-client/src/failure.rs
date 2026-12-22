use serde_json::{Value, json};
use std::fmt;

/// Why a request was refused: the error object as the kernel sent it, or as
/// this crate built it for a request it did not send.
#[derive(Debug, Clone)]
pub struct Refusal(Value);

impl Refusal {
    /// The refusal code, such as `mount_unknown`.
    pub fn code(&self) -> &str {
        self.0["code"].as_str().unwrap_or("refused")
    }

    /// What was refused, in a sentence.
    pub fn message(&self) -> &str {
        self.0["message"].as_str().unwrap_or_default()
    }

    /// The rules the request broke, each with a fix.
    pub fn violations(&self) -> impl Iterator<Item = Violation<'_>> {
        self.0["details"]["violations"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|row| Violation {
                path: row["path"].as_str().unwrap_or_default(),
                rule: row["rule"].as_str().unwrap_or_default(),
                message: row["message"].as_str().unwrap_or_default(),
                fix: row["fix"].as_str().unwrap_or_default(),
            })
    }

    /// The whole error object: `code`, `message` and `details`.
    pub fn as_json(&self) -> &Value {
        &self.0
    }

    /// The whole error object, owned.
    pub fn into_json(self) -> Value {
        self.0
    }
}

/// One broken rule in a refusal, and how to fix it.
#[derive(Debug, Clone, Copy)]
pub struct Violation<'a> {
    /// Where in the request or graph the rule was broken.
    pub path: &'a str,
    /// The rule's name.
    pub rule: &'a str,
    /// What is wrong.
    pub message: &'a str,
    /// What to change.
    pub fix: &'a str,
}

/// Why a call failed.
#[derive(Debug)]
pub enum Failure {
    /// The request was refused.
    Refused(Refusal),
    /// An argument is malformed, such as an address with an empty part.
    Usage(String),
    /// The time limit passed. The value says what was being waited for.
    Timeout(Value),
    /// A write may or may not have taken effect: its reply was lost, or the
    /// kernel reported the effect unknown. Read back before writing again.
    OutcomeUnknown(Refusal),
    /// The connection failed before a request was sent, or while a read waited
    /// for its reply.
    Transport {
        /// What failed.
        error: Refusal,
        /// The kernel's registry status, when connecting to it failed.
        status: Option<Value>,
    },
    /// No kernel is running at the address.
    NotLive {
        /// The registry's record of the kernel, with its last failure if it
        /// recorded one.
        status: Value,
        /// What was looked for, and what to do.
        error: Refusal,
    },
}

impl Failure {
    #[doc(hidden)]
    pub fn refused(error: Value) -> Self {
        if unknown_effect(&error) {
            Self::OutcomeUnknown(Refusal(error))
        } else {
            Self::Refused(Refusal(error))
        }
    }

    pub(crate) fn unknown(error: Value) -> Self {
        Self::OutcomeUnknown(Refusal(error))
    }

    pub(crate) fn transport(error: Value, status: Option<Value>) -> Self {
        Self::Transport {
            error: Refusal(error),
            status,
        }
    }

    pub(crate) fn not_live(status: Value, error: Value) -> Self {
        Self::NotLive {
            status,
            error: Refusal(error),
        }
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Usage(message) => formatter.write_str(message),
            Self::Timeout(status) => write!(formatter, "timeout: {status}"),
            Self::Refused(error)
            | Self::OutcomeUnknown(error)
            | Self::Transport { error, .. }
            | Self::NotLive { error, .. } => {
                write!(formatter, "{}: {}", error.code(), error.message())
            }
        }
    }
}

impl std::error::Error for Failure {}

/// Exit status of a refusal.
pub const EXIT_REFUSED: u8 = 1;
/// Exit status of a usage error.
pub const EXIT_USAGE: u8 = 2;
/// Exit status when a time limit passes.
pub const EXIT_TIME: u8 = 3;
/// Exit status when a write's outcome is unknown.
pub const EXIT_UNKNOWN: u8 = 7;
/// Exit status when no kernel is running at the address.
pub const EXIT_NOT_LIVE: u8 = 75;

/// The status the `cardo` CLI exits with for this failure: 1 refused, 2 usage,
/// 3 time limit, 7 outcome unknown, 75 not running or unreachable.
pub fn exit_code(failure: &Failure) -> u8 {
    match failure {
        Failure::Refused(_) | Failure::Transport { status: None, .. } => EXIT_REFUSED,
        Failure::Usage(_) => EXIT_USAGE,
        Failure::Timeout(_) => EXIT_TIME,
        Failure::OutcomeUnknown(_) => EXIT_UNKNOWN,
        Failure::NotLive { .. }
        | Failure::Transport {
            status: Some(_), ..
        } => EXIT_NOT_LIVE,
    }
}

/// Whether an error object says its effect is unknown.
pub fn unknown_effect(error: &Value) -> bool {
    error["details"]["effect"] == "unknown"
}

/// An error object with one violation, whose rule is `code`.
pub fn refusal(code: &str, path: &str, message: &str, fix: &str) -> Value {
    json!({"code": code, "message": message, "details": {"violations": [
        {"path": path, "rule": code, "message": message, "fix": fix}]}})
}
