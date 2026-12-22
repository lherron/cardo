//! Supervised source watchers (`docs/cardo-ingest-v1.md` §5).
//!
//! A source is a child process whose only message is that something changed.
//! It is restarted with backoff whenever it ends.
use crate::supervisor::{Spec, Supervisor};
use crate::worker::WorkerConfiguration;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

/// A change in a source's process.
#[derive(Clone, Debug)]
pub struct SourceEvent {
    /// `running`, `restarting`, or `refused` when containment is unavailable.
    pub state: &'static str,
    /// How many times the source had been restarted by then.
    pub restarts: u64,
    /// The running child; `None` in every other state.
    pub pid: Option<u32>,
    /// The wait before the next start, in milliseconds; zero unless restarting.
    pub backoff_ms: u64,
    /// Why the source ended or did not start; `None` while running.
    pub error: Option<String>,
    /// Whether the source was ended for breaking the stdio protocol.
    pub violation: bool,
}
/// One supervised source. Dropping it stops the child.
pub struct SourceProcess(Supervisor);
impl SourceProcess {
    /// Starts `entry` as a Python module under `worker`, with `config` as its first
    /// stdin line. `wake` is called after every start and for each wake the source
    /// sends. The restart count begins at `initial_restarts`.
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
    /// As [`start`](Self::start), and calls `updated` after each event is queued.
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
    /// Takes the events queued since the last call, without waiting.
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
    /// Kills the source and waits until it is reaped.
    pub fn stop(&mut self) {
        self.0.stop();
    }
}
