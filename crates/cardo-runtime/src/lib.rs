//! The runtime under every cardo kernel: one owner thread that admits requests,
//! runs operations on graphs, and publishes the results in order.
//!
//! Most products should use `cardo-app`, which builds a whole kernel on this
//! crate: arguments, lock, saved state, modules, programs and the wire. Use
//! this crate directly to embed an owner in a process whose lifecycle you
//! manage yourself, or to write a new [`service::DispatchAdapter`].
//!
//! - [`service`] is the owner thread, its clients and its subscriptions.
//! - [`core_adapter`] binds `cardo-core` graphs and operations to an owner.
//! - [`wire3`] serves owners on a socket (`docs/cardo-wire-v3.md`).
//! - [`ingest`] keeps a graph current from an outside source, and [`ledger`]
//!   serves durable event sources to clients.
//!
//! This starts an owner, opens an unsaved graph with one request, and stops:
//!
//! ```
//! use cardo_core::graph::{CoreEdit, CoreRules};
//! use cardo_runtime::core_adapter::CoreAdapter;
//! use cardo_runtime::service::*;
//! use crossbeam_channel::Sender;
//! use serde_json::json;
//! use std::{num::NonZeroUsize, sync::Arc, time::Duration};
//!
//! // `CoreAdapter` runs its own workers, so this executor is never asked.
//! struct NoWork;
//! impl WorkExecutor for NoWork {
//!     fn start(&self, _: WorkRequest, _: Sender<WorkCompletion>) -> Result<(), ExecutorFailure> {
//!         Err(ExecutorFailure { code: "unexpected_work".into(), message: "no executor".into() })
//!     }
//!     fn cancel(&self, _: WorkId) -> Result<ExecutionCancel, ExecutorFailure> {
//!         Ok(ExecutionCancel::Unsupported)
//!     }
//! }
//!
//! // Nothing else runs beside the owner, so a stop has nothing to settle.
//! struct Lifecycle;
//! impl LifecycleParticipant for Lifecycle {
//!     fn request(
//!         &mut self,
//!         _: LifecycleRequest,
//!         done: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
//!     ) -> Result<(), LifecycleFailure> {
//!         let _ = done.send(Ok(LifecycleCompletion::Stopped(ParticipantStopped {
//!             retired_generation: 1,
//!             settled: vec![],
//!             cancelled: vec![],
//!             uncertain: vec![],
//!         })));
//!         Ok(())
//!     }
//!     fn join(self: Box<Self>) -> Result<(), LifecycleFailure> {
//!         Ok(())
//!     }
//! }
//!
//! let adapter = CoreAdapter::new(
//!     || CoreRules,
//!     |_| Ok(Vec::<CoreEdit>::new()), // no worker here proposes edits
//!     Duration::from_secs(5),
//! );
//! let owner = RuntimeOwner::start(
//!     adapter,
//!     Arc::new(NoWork),
//!     Box::new(Lifecycle),
//!     RuntimeConfig {
//!         command_capacity: 16,
//!         subscription_capacity: 16,
//!         subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
//!         terminal_tombstone_capacity: NonZeroUsize::new(16).unwrap(),
//!         control_poll_millis: 50,
//!         ring_events: DEFAULT_RING_EVENTS,
//!         ring_bytes: DEFAULT_RING_BYTES,
//!     },
//! );
//!
//! let command = KernelCommand {
//!     operation: "document.open".into(),
//!     arguments: json!({"document_id": "notes", "durability": {"mode": "explicit_save"}}),
//!     provider_directory: None,
//!     connection: None,
//!     caller: None,
//!     persistence: None,
//!     cause: None,
//! };
//! let reply = owner
//!     .client(ClientRole::External)
//!     .request(Request::Command(CommandRequest::Unguarded(command)))
//!     .expect("admitted")
//!     .reply
//!     .recv()
//!     .expect("answered");
//! assert!(matches!(
//!     reply.outcome,
//!     RequestOutcome::Command(CommandOutcome::Succeeded { .. })
//! ));
//!
//! owner.join().expect("stopped"); // stops the owner, discarding unsaved graphs
//! ```
//!
//! In process a graph is a `document`, as in `document.open` above. On the
//! wire the same operation is `graph.open`.
//!
//! Comments here cite the documents in `docs/` by short name: "lattice" is
//! `cardo-lattice-v1.md`, "wire v3" is `cardo-wire-v3.md`, "semantics" is
//! `cardo-core-semantics-v1.md`, and "ingest spec", "projections v1",
//! "programs v1" and "subscriptions spec" are the files of those names.

pub mod clock;
pub mod core_adapter;
pub mod derived;
pub mod guard;
pub mod ingest;
pub mod keys;
pub mod lane;
pub mod ledger;
pub mod operation;
pub mod perf;
mod query;
#[doc(hidden)]
pub mod redproof;
pub mod wire3;

/// Shared Rust router and server types. Bind a socket through [`wire3`].
pub mod wire {
    pub use crate::wire3::transport::Current;
    pub use crate::wire3::{
        ConnectionId, OwnerInfo, OwnerRouter, Refusal, RoutedHandle, WireServer, WireStop,
        in_process_built_in,
    };
}

pub mod service;

/// Process attribution shared by kernels and the commands their workers run.
pub use cardo_execution::worker::{component_command, declare_component, resolve_caller};
pub use cardo_local as local;
