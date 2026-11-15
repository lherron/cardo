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
    fn set_owner_waker(&mut self, waker: crate::service::OwnerWaker);
    fn directories(&mut self, directories: &[std::path::PathBuf]);
}

/// Product-selected jobs. Selection never interprets a product payload.
#[derive(Clone, Debug)]
pub enum Which {
    All,
    Graph(String),
    Job(String),
}

#[derive(Clone, Debug)]
pub struct Invalidation {
    pub reason: String,
    pub which: Which,
    pub keep_for_inspection: bool,
}

/// A product's `ctx.jobs`: requests are drained on the owner, in that
/// operation's change set. Clones address the same owner's service.
#[derive(Clone, Default)]
pub struct Jobs(std::sync::Arc<std::sync::Mutex<JobRequests>>);
#[derive(Default)]
struct JobRequests {
    pending: Vec<Invalidation>,
    table: Option<std::sync::Arc<std::sync::Mutex<cardo_execution::Jobs>>>,
    waker: Option<crate::service::OwnerWaker>,
}
impl Jobs {
    pub fn connect(&self, table: std::sync::Arc<std::sync::Mutex<cardo_execution::Jobs>>) {
        self.0.lock().expect("job requests").table = Some(table);
    }
    /// Cheap shared result read on the owner; uses the wire's same authority.
    pub fn result(
        &self,
        job_id: &str,
        allow_stale: bool,
    ) -> Result<std::sync::Arc<Value>, DispatchFailure> {
        let table = self.table()?;
        let table = table.lock().expect("jobs");
        let job = table
            .get(job_id)
            .ok_or_else(|| job_failure(cardo_execution::unknown_job(job_id)))?;
        job.result(allow_stale).map_err(job_failure)
    }
    pub fn status(&self, job_id: &str) -> Result<Value, DispatchFailure> {
        let table = self.table()?;
        let table = table.lock().expect("jobs");
        table
            .get(job_id)
            .map(|job| job.status())
            .ok_or_else(|| job_failure(cardo_execution::unknown_job(job_id)))
    }
    fn table(
        &self,
    ) -> Result<std::sync::Arc<std::sync::Mutex<cardo_execution::Jobs>>, DispatchFailure> {
        self.0
            .lock()
            .expect("job requests")
            .table
            .clone()
            .ok_or_else(|| DispatchFailure {
                code: "derived_not_configured".into(),
                message: "this owner has no derived-work service".into(),
                details: serde_json::json!({}),
            })
    }
    pub fn invalidate(&self, reason: impl Into<String>, which: Which) {
        self.request(reason.into(), which, false);
    }
    pub fn keep_for_inspection(&self, reason: impl Into<String>, which: Which) {
        self.request(reason.into(), which, true);
    }
    fn request(&self, reason: String, which: Which, keep_for_inspection: bool) {
        let mut state = self.0.lock().expect("job requests");
        state.pending.push(Invalidation {
            reason,
            which,
            keep_for_inspection,
        });
        if let Some(waker) = &state.waker {
            waker.wake();
        }
    }
    pub fn take(&self) -> Vec<Invalidation> {
        std::mem::take(&mut self.0.lock().expect("job requests").pending)
    }
    pub fn set_owner_waker(&self, waker: crate::service::OwnerWaker) {
        self.0.lock().expect("job requests").waker = Some(waker);
    }
}

fn job_failure(error: cardo_execution::ExecutionError) -> DispatchFailure {
    DispatchFailure {
        code: error.code,
        message: error.message,
        details: error.details,
    }
}
