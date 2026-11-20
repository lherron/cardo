//! Wake-only source watchers, using the shared child supervisor.
use crate::supervisor::{Spec, Supervisor};
use crate::worker::WorkerConfiguration;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct SourceEvent {
    pub state: &'static str,
    pub restarts: u64,
    pub pid: Option<u32>,
    pub backoff_ms: u64,
    pub error: Option<String>,
    pub violation: bool,
}
pub struct SourceProcess(Supervisor);
impl SourceProcess {
    pub fn start(
        worker: WorkerConfiguration,
        entry: String,
        config: Value,
        initial_restarts: u64,
        wake: Arc<dyn Fn() + Send + Sync>,
    ) -> Self {
        Self::start_notifying(
            worker,
            entry,
            config,
            initial_restarts,
            wake,
            Arc::new(|| {}),
        )
    }
    pub fn start_notifying(
        worker: WorkerConfiguration,
        entry: String,
        config: Value,
        initial_restarts: u64,
        wake: Arc<dyn Fn() + Send + Sync>,
        updated: Arc<dyn Fn() + Send + Sync>,
    ) -> Self {
        Self(Supervisor::start(Spec {
            worker,
            entry,
            config: Arc::new(move |_| Ok(config.clone())),
            scope: None,
            observe: None,
            cwd: None,
            initial_restarts,
            program: false,
            contributions: None,
            alive_within: None,
            grace: Duration::ZERO,
            wake,
            updated,
        }))
    }
    pub fn updates(&self) -> impl Iterator<Item = SourceEvent> + '_ {
        self.0.events.try_iter().map(|e| SourceEvent {
            state: e.state,
            restarts: e.restarts,
            pid: e.pid,
            backoff_ms: e.backoff_ms,
            error: e.error,
            violation: e.reason == Some("violation"),
        })
    }
    pub fn stop(&mut self) {
        self.0.stop();
    }
}
