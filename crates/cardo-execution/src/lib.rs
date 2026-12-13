//! Product-neutral derived-work authority.
//!
//! This crate is the one maintained home for the accepted R4
//! execution/currentness machinery: execution bindings, jobs and states,
//! provider generations, scheduling, worker lifecycle and reclaim,
//! cancellation, late-result disposition, retained-result accounting,
//! applicability and currentness. Both products instantiate the same
//! [`EvaluationService`](service::EvaluationService); neither may copy the
//! scheduler, the job table, the currentness reducer, the worker, the
//! cancellation or the retention machinery.
//!
//! The public API and dependency graph contain no product domain, facade,
//! renderer, GUI, Codex, HRC, page, geometry, scene, image, or output type.
//! Product records travel as [`JobInput::worker`] and private
//! [`JobInput::private`] values; the domain owns their interpretation and
//! identity projection. Product error
//! codes travel as opaque strings; the layer interprets exactly one
//! predicate over them (transport failure, which decides worker
//! replacement). Submit-time contracts are product-owned
//! [`ExecutionDomain::Submission`] values carried opaquely from submit to the
//! executor thread.

pub mod command;
#[cfg(windows)]
mod containment;
pub mod error;
pub mod identity;
pub mod interpreter;
pub mod job;
pub mod program;
pub mod service;
pub mod source;
mod supervisor;
pub mod worker;

pub use error::{BackendOutcome, ExecutionError, ExternalDisposition, codes};
pub use identity::{IdentityMap, ProjectionVocabulary, PublicIdentity};
pub use job::{
    Currentness, CurrentnessObserver, ExecutionBinding, Job, JobState, Jobs, RELEASABLE_FIELDS,
    RetainedBytes,
};
pub use service::{
    CancelReport, EvaluationService, ExecutionDomain, JobAuthority, JobContext, JobInput,
    JobOutput, SubmitReceipt, unknown_job,
};
pub use worker::{
    BackendStart, ColdActivation, ReplacementReport, RuntimeResources, TransferBytes, Transport,
    WorkerAbort, WorkerBackend, WorkerConfiguration, WorkerRuntime, map_backend_error,
};
