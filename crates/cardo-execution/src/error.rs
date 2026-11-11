//! Product-neutral execution error.
//!
//! The code is an opaque product string on purpose. The execution layer
//! understands exactly one predicate over it — whether the worker transport
//! failed, which decides replacement — and otherwise carries the product's
//! own code, message and details untouched from the domain that raised them
//! to the facade that reports them. The wire shape is identical to the
//! historical host error wire, so diagnostics recorded here read back
//! as they did before extraction into this crate.
//!
//! Each product facade maps these codes onto its own closed vocabulary at
//! its boundary; unknown strings never become a new code there.

use serde_json::{Value, json};

/// Well-known neutral codes. Products may use further product-owned codes;
/// those travel as data and are never interpreted here beyond the transport
/// predicate below.
pub mod codes {
    pub const PROGRAM_UNAVAILABLE: &str = "program_unavailable";
    pub const CALL_TIMEOUT: &str = "call_timeout";
    pub const MALFORMED_REQUEST: &str = "malformed_request";
    pub const INVALID_ARGUMENT: &str = "invalid_argument";
    pub const NOT_IMPLEMENTED: &str = "not_implemented";
    pub const INTERNAL_ERROR: &str = "internal_error";
    pub const RUNTIME_UNAVAILABLE: &str = "runtime_unavailable";
    pub const RUNTIME_NOT_ACTIVATED: &str = "runtime_not_activated";
    pub const RUNTIME_BUSY: &str = "runtime_busy";
    pub const RUNTIME_TRANSPORT_FAILED: &str = "runtime_transport_failed";
    pub const EXTENSION_CALLBACK_FAILED: &str = "extension_callback_failed";
    pub const EXTENSION_CONTRACT_VIOLATION: &str = "extension_contract_violation";
    pub const JOB_NOT_FOUND: &str = "job_not_found";
    pub const RESULT_NOT_CURRENT: &str = "result_not_current";
    pub const RESOURCE_CURRENTNESS_UNAVAILABLE: &str = "resource_currentness_unavailable";
}

/// One execution failure, product code included.
#[derive(Debug, Clone, PartialEq)]
pub struct ExecutionError {
    pub code: String,
    pub message: String,
    pub details: Value,
}

impl ExecutionError {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        ExecutionError {
            code: code.into(),
            message: message.into(),
            details: json!({}),
        }
    }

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

    /// The one predicate the execution layer interprets: a dead or fenced
    /// worker serves no later job, so the executor replaces it here rather
    /// than failing everything behind it.
    pub fn is_transport_failure(&self) -> bool {
        self.code == codes::RUNTIME_TRANSPORT_FAILED
    }

    /// The historical error wire: `{"code","message","details"}`.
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

/// A product record the execution layer holds without interpreting.
///
/// Records stay opaque and registered: the layer never deserializes,
/// branches on, or rewrites product payloads. External effects report an
/// explicit disposition below; the layer never promises rollback or
/// automatic replay of an ambiguous effect.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExternalDisposition {
    Accepted,
    Committed,
    Evaluated,
    Delivered,
    Replied,
    Failed,
    Uncertain,
}

/// How one unit of backend work ended: completed, failed, or uncertain.
///
/// Uncertain claims no transition. An uncertain effect is reported, never
/// retried by the layer and never presented as a success.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BackendOutcome {
    Completed,
    Failed,
    Uncertain,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_shape_matches_the_historical_host_error_wire() {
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
