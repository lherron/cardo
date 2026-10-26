//! Product-neutral, single-owner application runtime.
//!
//! The service owns admission and ordered publication; [`core_adapter`] binds
//! core documents and operations to that existing owner thread.

pub mod clock;
pub mod core_adapter;
pub mod ingest;
mod keys;
pub mod lane;
pub mod ledger;
pub mod operation;
pub mod perf;
mod query;
mod redproof;
pub mod wire;

pub mod service;
