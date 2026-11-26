use serde_json::{Value, json};
use std::fmt;

/// A refusal and its full wire error object, including any operation-specific details.
#[derive(Debug, Clone)]
pub struct Refusal(Value);

impl Refusal {
    pub fn code(&self) -> &str {
        self.0["code"].as_str().unwrap_or("refused")
    }

    pub fn message(&self) -> &str {
        self.0["message"].as_str().unwrap_or_default()
    }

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

    pub fn as_json(&self) -> &Value {
        &self.0
    }

    pub fn into_json(self) -> Value {
        self.0
    }
}

/// A refusal's violated rule and the kernel's suggested fix.
#[derive(Debug, Clone, Copy)]
pub struct Violation<'a> {
    pub path: &'a str,
    pub rule: &'a str,
    pub message: &'a str,
    pub fix: &'a str,
}

/// Why a live-kernel operation failed.
#[derive(Debug)]
pub enum Failure {
    Refused(Refusal),
    Usage(String),
    Timeout(Value),
    /// The write's effect is unknown. Read back before considering another write.
    OutcomeUnknown(Refusal),
    /// A request could not be exchanged. A connection failure on open also
    /// carries the same registry status the CLI prints.
    Transport {
        error: Refusal,
        status: Option<Value>,
    },
    /// No live kernel holds the mount. The status includes any recorded failure.
    NotLive {
        status: Value,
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

pub const EXIT_REFUSED: u8 = 1;
pub const EXIT_USAGE: u8 = 2;
pub const EXIT_TIME: u8 = 3;
pub const EXIT_UNKNOWN: u8 = 7;
pub const EXIT_NOT_LIVE: u8 = 75;

/// How the cardo CLI exits for this failure.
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

pub fn unknown_effect(error: &Value) -> bool {
    error["details"]["effect"] == "unknown"
}

pub fn refusal(code: &str, path: &str, message: &str, fix: &str) -> Value {
    json!({"code": code, "message": message, "details": {"violations": [
        {"path": path, "rule": code, "message": message, "fix": fix}]}})
}
