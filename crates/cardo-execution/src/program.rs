//! Supervised long-running programs (`docs/cardo-programs-v1.md` §1 and §2).
//!
//! A program is a Python child that runs its own loop. It is restarted with
//! backoff whenever it ends, told to stop by EOF on its stdin, and restarted if
//! it stops reporting that it is alive.
use crate::codes;
use crate::supervisor::{Spec, Supervisor};
use crate::worker::WorkerConfiguration;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

pub use crate::supervisor::Event as ProgramEvent;
/// Builds the config object for one start, given the restart count. It is called
/// just before every spawn, after the previous child was reaped.
pub type ConfigFactory = Arc<dyn Fn(u64) -> Result<Value, String> + Send + Sync>;
/// Judges the operations a program declares when it starts, before that start is
/// reported as running. It is given their JSON array and a door for calling the
/// program.
pub type Contributions =
    Arc<dyn Fn(Value, ProgramCaller) -> Result<(), ContributionError> + Send + Sync>;

/// Why a program's declarations were not accepted.
pub enum ContributionError {
    /// They are refused, with this error object. The program is not restarted.
    Refused(Value),
    /// They could not be taken now, for this reason. The program is restarted.
    Unavailable(String),
}
/// Calls a program without holding its [`ProgramProcess`]. It stays usable while
/// the child is stopped, and answers `Unavailable` until the child has declared
/// its operations again.
#[derive(Clone)]
pub struct ProgramCaller {
    pub(crate) control: Arc<crate::supervisor::Control>,
    pub(crate) thread: std::thread::Thread,
}
/// What to run and how to supervise it.
pub struct ProgramSpec {
    /// Judges the operations of each start. With `None` the program counts as
    /// running, and can be called, as soon as it is spawned.
    pub contributions: Option<Contributions>,
    /// The interpreter and paths. Its module is the shell, `cardo.program`.
    pub worker: WorkerConfiguration,
    /// The program's dotted import name, optionally with `:function`; the function
    /// is `main` when none is named.
    pub entry: String,
    /// Builds the config object for each start.
    pub config: ConfigFactory,
    /// Where the restart count begins, for a host that carries it over.
    pub initial_restarts: u64,
    /// The longest silence allowed between alive lines before the program is
    /// killed and restarted; `None` sets no limit.
    pub alive_within: Option<Duration>,
    /// How long a stopping program may take to exit before its group is killed.
    pub stop_grace: Duration,
    /// Called on the supervisor thread after each event is queued.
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
/// A call's result, or why there is none.
pub type CallOutcome = Result<Value, CallError>;
/// One supervised program. Dropping it stops the program.
pub struct ProgramProcess(Supervisor);
impl ProgramProcess {
    /// Starts supervising `spec`. A start that fails is retried with backoff and
    /// reported as an event.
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
    /// Takes the events queued since the last call, without waiting.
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
    /// Closes the program's stdin and returns at once. The supervisor kills the
    /// group if the program outlives its grace period.
    pub fn request_stop(&self) {
        self.0.request_stop();
    }
    /// Requests a stop and waits until the program is reaped.
    pub fn stop(&mut self) {
        self.0.stop();
    }
    /// The current restart count, starting from `initial_restarts`.
    pub fn restarts(&self) -> u64 {
        self.0.restarts()
    }
}
