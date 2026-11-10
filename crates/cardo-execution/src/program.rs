//! Long-running programs with EOF stop and progress-based liveness.
use crate::supervisor::{Spec, Supervisor};
use crate::worker::WorkerConfiguration;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

pub use crate::supervisor::Event as ProgramEvent;
pub type ConfigFactory = Arc<dyn Fn(u64) -> Result<Value, String> + Send + Sync>;
pub struct ProgramSpec {
    pub worker: WorkerConfiguration,
    pub entry: String,
    pub config: ConfigFactory,
    pub initial_restarts: u64,
    pub alive_within: Option<Duration>,
    pub stop_grace: Duration,
    pub updated: Arc<dyn Fn() + Send + Sync>,
}
pub struct ProgramProcess(Supervisor);
impl ProgramProcess {
    pub fn start(spec: ProgramSpec) -> Self {
        Self(Supervisor::start(Spec {
            worker: spec.worker,
            entry: spec.entry,
            config: spec.config,
            initial_restarts: spec.initial_restarts,
            program: true,
            alive_within: spec.alive_within,
            grace: spec.stop_grace,
            wake: Arc::new(|| {}),
            updated: spec.updated,
        }))
    }
    pub fn updates(&self) -> impl Iterator<Item = ProgramEvent> + '_ {
        self.0.events.try_iter()
    }
    pub fn request_stop(&self) {
        self.0.request_stop();
    }
    pub fn stop(&mut self) {
        self.0.stop();
    }
    pub fn restarts(&self) -> u64 {
        self.0.restarts()
    }
}
