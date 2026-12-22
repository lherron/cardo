//! Supervised child processes, and derived work computed from a graph.
//!
//! cardo runs work outside the kernel's owner thread: a command, a Python
//! worker that answers requests, a long-running Python program, or a job that
//! computes a result from one revision of a graph. This crate starts that
//! work, bounds it, kills it with everything it started, and says which
//! results are still current.
//!
//! * [`command`] runs one executable to its end with captured output.
//! * [`worker`] drives a request-and-response child, one call at a time.
//! * [`program`] and [`source`] keep a long-running Python child alive,
//!   restarting it with backoff.
//! * [`service`] and [`job`] queue derived work, join equal questions, cancel,
//!   and make a result obsolete when what it was computed from has changed.
//! * [`interpreter`] finds the recorded Python and installs the `cardo`
//!   package that this crate embeds.
//! * [`identity`] replaces private ids with public ones in JSON results.
//!
//! Most products use `cardo-app`, which does all of this for a kernel's
//! modules and its derived work. Use this crate directly to supervise children
//! without a kernel, or to implement [`ExecutionDomain`] for derived work.
//!
//! The crate does not interpret a product's inputs, results or error codes. It
//! reads one thing from an error: whether the worker's transport failed, which
//! decides whether the worker is replaced.
//!
//! # Example
//!
//! Run a command with its input, an output cap, and a handle that can kill it:
//!
//! ```
//! # #[cfg(unix)]
//! # {
//! use cardo_execution::command::{self, CommandSpec, Exit};
//!
//! let spec = CommandSpec {
//!     argv: vec!["/bin/cat".into()],
//!     stdin: Some(b"hello".to_vec()),
//!     cwd: "/".into(),
//!     env: Default::default(),
//!     stdout_cap: 64 * 1024,
//!     stderr_tail: 4 * 1024,
//! };
//! let mut group = None;
//! let output = command::run(spec, |abort| group = Some(abort))?;
//!
//! assert_eq!(output.exit, Exit::Code(0));
//! assert_eq!(output.stdout, b"hello");
//! assert!(group.is_some()); // `kill()` on it ends a run that is still going
//! # }
//! # Ok::<(), std::io::Error>(())
//! ```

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
