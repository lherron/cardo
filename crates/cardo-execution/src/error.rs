//! The execution error.
//!
//! Its code is a string that a product may choose freely. The execution layer
//! asks one question of it, whether the worker transport failed, because that
//! decides whether the worker is replaced. Otherwise it carries the code,
//! message and details unchanged from the domain that raised them to the host
//! that reports them.
//!
//! A host maps these codes onto its own vocabulary at its boundary.

use serde_json::{Value, json};

/// Well-known codes. A product may use codes of its own; they travel as data
/// and are not interpreted here.
pub mod codes {
    /// No running program could answer the call, or it ended before replying.
    pub const PROGRAM_UNAVAILABLE: &str = "program_unavailable";
    /// The call passed its deadline.
    pub const CALL_TIMEOUT: &str = "call_timeout";
    /// A request line was not a well-formed request.
    pub const MALFORMED_REQUEST: &str = "malformed_request";
    /// An argument is unknown or out of range.
    pub const INVALID_ARGUMENT: &str = "invalid_argument";
    /// The operation exists but has no implementation.
    pub const NOT_IMPLEMENTED: &str = "not_implemented";
    /// The host itself failed, not the provider.
    pub const INTERNAL_ERROR: &str = "internal_error";
    /// The worker process could not be started.
    pub const RUNTIME_UNAVAILABLE: &str = "runtime_unavailable";
    /// No runtime has been activated yet.
    pub const RUNTIME_NOT_ACTIVATED: &str = "runtime_not_activated";
    /// The installed Python package is in use and cannot be replaced now.
    pub const RUNTIME_BUSY: &str = "runtime_busy";
    /// The worker's stream broke or lost its place; the worker must be replaced.
    pub const RUNTIME_TRANSPORT_FAILED: &str = "runtime_transport_failed";
    /// The provider's own code failed; its code and traceback are in the details.
    pub const EXTENSION_CALLBACK_FAILED: &str = "extension_callback_failed";
    /// The provider answered something its contract does not allow.
    pub const EXTENSION_CONTRACT_VIOLATION: &str = "extension_contract_violation";
    /// No job has this id.
    pub const JOB_NOT_FOUND: &str = "job_not_found";
    /// The job has no result that may be read as current.
    pub const RESULT_NOT_CURRENT: &str = "result_not_current";
    /// A bounded worker call passed its deadline, and the worker was killed.
    pub const RESOURCE_CURRENTNESS_UNAVAILABLE: &str = "resource_currentness_unavailable";
}

/// One execution failure.
#[derive(Debug, Clone, PartialEq)]
pub struct ExecutionError {
    /// One of [`codes`], or a code of the product's own.
    pub code: String,
    /// What went wrong, for a person to read.
    pub message: String,
    /// Structured facts about the failure; an empty object when there are none.
    pub details: Value,
}

impl ExecutionError {
    /// An error with empty details.
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        ExecutionError {
            code: code.into(),
            message: message.into(),
            details: json!({}),
        }
    }

    /// An error with structured details.
    pub fn with_details(
        code: impl Into<String>,
        message: impl Into<String>,
        details: Value,
    ) -> Self {
        ExecutionError {
            code: code.into(),
            message: message.into(),
            details,
        }
    }

    /// Whether the worker transport failed. A dead or fenced worker serves no
    /// later job, so the executor replaces it rather than failing every job
    /// behind it.
    pub fn is_transport_failure(&self) -> bool {
        self.code == codes::RUNTIME_TRANSPORT_FAILED
    }

    /// The error object as the wire carries it: `{"code","message","details"}`.
    pub fn to_wire(&self) -> Value {
        json!({
            "code": self.code,
            "message": self.message,
            "details": self.details,
        })
    }
}

impl std::fmt::Display for ExecutionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for ExecutionError {}

/// How far an effect outside the kernel got, as a product reports it.
///
/// Nothing here interprets it, rolls an effect back, or replays an uncertain
/// one.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExternalDisposition {
    /// The request was accepted.
    Accepted,
    /// The effect was committed.
    Committed,
    /// The work was evaluated.
    Evaluated,
    /// The effect was delivered.
    Delivered,
    /// A reply was received.
    Replied,
    /// The effect failed.
    Failed,
    /// Whether the effect happened is unknown.
    Uncertain,
}

/// How one unit of backend work ended: completed, failed, or uncertain.
///
/// Uncertain claims no transition. An uncertain effect is reported, never
/// retried here and never presented as a success.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BackendOutcome {
    /// The work completed.
    Completed,
    /// The work failed.
    Failed,
    /// Whether the work took effect is unknown.
    Uncertain,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_shape_is_code_message_and_details() {
        let error = ExecutionError::with_details(
            codes::JOB_NOT_FOUND,
            "no evaluation job \"job-9\"",
            json!({ "job_id": "job-9" }),
        );
        assert_eq!(
            error.to_wire(),
            json!({
                "code": "job_not_found",
                "message": "no evaluation job \"job-9\"",
                "details": { "job_id": "job-9" },
            })
        );
    }

    #[test]
    fn only_the_transport_code_counts_as_a_transport_failure() {
        assert!(ExecutionError::new(codes::RUNTIME_TRANSPORT_FAILED, "x").is_transport_failure());
        assert!(!ExecutionError::new(codes::EXTENSION_CALLBACK_FAILED, "x").is_transport_failure());
        // Product codes pass through and never trigger replacement.
        assert!(!ExecutionError::new("edge_evaluation_failed", "x").is_transport_failure());
    }
}
