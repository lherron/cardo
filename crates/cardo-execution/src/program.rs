//! Long-running programs with EOF stop and progress-based liveness.
use crate::codes;
use crate::supervisor::{Spec, Supervisor};
use crate::worker::WorkerConfiguration;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

pub use crate::supervisor::Event as ProgramEvent;
pub type ConfigFactory = Arc<dyn Fn(u64) -> Result<Value, String> + Send + Sync>;
/// The shell's declarations, accepted before this incarnation serves calls.
pub type Contributions =
    Arc<dyn Fn(Value, ProgramCaller) -> Result<(), ContributionError> + Send + Sync>;

pub enum ContributionError {
    Refused(Value),
    Unavailable(String),
}
/// A call door independent of the lifecycle handle; it remains usable while
/// the child is stopped and answers Unavailable until its next declaration.
#[derive(Clone)]
pub struct ProgramCaller {
    pub(crate) control: Arc<crate::supervisor::Control>,
    pub(crate) thread: std::thread::Thread,
}
pub struct ProgramSpec {
    pub contributions: Option<Contributions>,
    pub worker: WorkerConfiguration,
    pub entry: String,
    pub config: ConfigFactory,
    pub initial_restarts: u64,
    pub alive_within: Option<Duration>,
    pub stop_grace: Duration,
    pub updated: Arc<dyn Fn() + Send + Sync>,
}
/// Why a call did not return a result.
#[derive(Clone, Debug, PartialEq)]
pub enum CallError {
    /// The call was refused before the child could receive it.
    Unavailable,
    /// The child may have received the call before it ended.
    Interrupted,
    /// The call passed its deadline; the program is being restarted.
    Timeout,
    /// The handler answered an error: its error object, unchanged. Its
    /// `code` is the program's own and may be any string.
    Handler(Value),
}
impl CallError {
    /// The error object a host forwards: the supervisor's own code for
    /// `Unavailable` and `Timeout`, the handler's object for `Handler`.
    pub fn into_object(self) -> Value {
        match self {
            Self::Unavailable | Self::Interrupted => {
                serde_json::json!({"code": codes::PROGRAM_UNAVAILABLE})
            }
            Self::Timeout => serde_json::json!({"code": codes::CALL_TIMEOUT}),
            Self::Handler(error) => error,
        }
    }
}
pub type CallOutcome = Result<Value, CallError>;
pub struct ProgramProcess(Supervisor);
impl ProgramProcess {
    pub fn start(spec: ProgramSpec) -> Self {
        Self::start_inner(spec, None, None, None)
    }
    /// Hold a process-scoped resource through one spawn and its reap. `cwd`
    /// is the child's working directory on Unix. On Windows the child keeps
    /// the host's, so that `cwd` can be renamed while it runs, and imports
    /// only through the worker's `python_path`.
    pub fn start_scoped(
        spec: ProgramSpec,
        cwd: Option<std::path::PathBuf>,
        scope: impl Fn(&mut Value) -> Box<dyn Send> + Send + Sync + 'static,
        observe: impl Fn(&ProgramEvent) + Send + Sync + 'static,
    ) -> Self {
        Self::start_inner(spec, cwd, Some(Box::new(scope)), Some(Box::new(observe)))
    }
    fn start_inner(
        spec: ProgramSpec,
        cwd: Option<std::path::PathBuf>,
        scope: Option<crate::supervisor::SpawnScope>,
        observe: Option<crate::supervisor::Observer>,
    ) -> Self {
        Self(Supervisor::start(Spec {
            worker: spec.worker,
            entry: spec.entry,
            config: spec.config,
            scope,
            observe,
            cwd,
            initial_restarts: spec.initial_restarts,
            program: true,
            contributions: spec.contributions,
            alive_within: spec.alive_within,
            grace: spec.stop_grace,
            wake: Arc::new(|| {}),
            updated: spec.updated,
        }))
    }
    pub fn updates(&self) -> impl Iterator<Item = ProgramEvent> + '_ {
        self.0.events.try_iter()
    }
    /// Queue a call with a deadline measured from this invocation. `done`
    /// runs exactly once on the supervisor thread; it must not block or call
    /// this process. It may run before this method returns.
    pub fn call(
        &self,
        op: impl Into<String>,
        args: Value,
        deadline: Duration,
        done: impl FnOnce(CallOutcome) + Send + 'static,
    ) {
        self.0.call(op.into(), args, deadline, Box::new(done));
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
