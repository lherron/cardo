//! Owner-thread seam for derived work (lattice v1 §9.5).
//!
//! The app supplies the service. The adapter delivers graph changes before
//! publishing their report, and drains completions only on owner turns.
use crate::service::{AdapterChange, DispatchFailure, JobReadback};
use cardo_core::registry::RegistrySnapshot;
use cardo_core::{Graph, Rules};
use serde_json::Value;

pub trait DerivedWork<R: Rules>: Send {
    /// Invalidate against this new state; schedule only after a receipt.
    /// `None` graph means closed. Registry changes apply to every graph.
    fn changed(
        &mut self,
        graph_id: Option<&str>,
        graph: Option<&Graph<R>>,
        registry: &RegistrySnapshot,
        reason: &str,
        schedule: bool,
    ) -> (Option<Value>, Vec<AdapterChange>);
    fn dispatch(
        &mut self,
        operation: &str,
        arguments: Value,
        graph: Option<&Graph<R>>,
        registry: &RegistrySnapshot,
    ) -> Result<(Value, Vec<AdapterChange>), DispatchFailure>;
    fn poll(&mut self) -> Vec<AdapterChange>;
    fn snapshot(&self) -> Vec<JobReadback>;
    fn shutdown(&mut self);
}
