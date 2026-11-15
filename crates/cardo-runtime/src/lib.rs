//! Product-neutral, single-owner application runtime.
//!
//! The service owns admission and ordered publication; [`core_adapter`] binds
//! core graphs and operations to that existing owner thread.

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
pub mod wire;
pub mod wire3;

pub mod service;

/// Process attribution shared by host composition and worker commands.
pub use cardo_execution::worker::{component_command, declare_component, resolve_caller};
