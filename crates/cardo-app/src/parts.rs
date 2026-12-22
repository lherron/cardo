//! The pieces `run` is made of, public for a product that keeps its own
//! lifecycle (`docs/cardo-lattice-v1.md` §9.4): the lock, the record, the
//! kernel with its openings, the wire handle and the owner.
//!
//! `App::run` uses exactly these. They install no signal handler, never
//! exit the process, return every failure, and can be started and stopped
//! more than once in one process. An embedder calls them in this order and
//! tears down in reverse:
//!
//! ```text
//! let lock = Lock::acquire(&paths.socket)?;          // Held: another instance
//! record.write(&paths.record)?;                      // state: starting
//! let kernel = Kernel::start(openings, setup, health)?;
//! let wire = kernel.bind(&paths.socket)?;
//! record.state = State::Serving; record.write(&paths.record)?;
//! …
//! wire.stop(); wire.join()?; kernel.shutdown()?;
//! std::fs::remove_file(&paths.record)?; drop(lock);
//! ```
//!
//! An embedder inherits none of the policies `App` gives. The conformance
//! suite (`conformance/embed_suite.py`) grades it on each.

pub use crate::args::{Args, Paths, default_root, mount};
pub use crate::dir::Python;
pub use crate::kernel::{
    Call, Candidate, Durability, Gate, GraphSpec, Handler, Kernel, Migration, Modules,
    ModulesConfig, Openings, OwnerControl, OwnerInstance, Setup, Unfenced, Wire, decode_core_edits,
};
pub use crate::log::Logger;
use crate::process::program;
pub use crate::record::{
    Dir, Listed, Protocol, Record, RecordFailure, Start, StartedBy, State, kernels_dir, list,
    lock_path, record_path,
};
pub use crate::service::{Failure, Health, ServiceHealth, ServiceState};
pub use crate::{Cancel, Feed, Long, LongCall, REVISION};
pub use cardo_runtime::local::{self, LocalListener, LocalStream};
use cardo_runtime::service::*;
pub use cardo_runtime::service::{
    ChangeKind, CommandOutcome, CommandRequest, GraphReadback, KernelClient, KernelCommand,
    Observation, ReadbackExtent, Request, RequestOutcome, Subscription, TargetFence,
};
pub use cardo_runtime::wire3::{Caller, CallerRequest, CredentialResolver, ModuleIdentity};
use crossbeam_channel::Sender;
use serde_json::{Value, json};
use std::fs::{File, OpenOptions, TryLockError};
use std::io;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// The exit code for "another instance holds the lock".
pub const EXIT_LOCKED: i32 = 75;

/// A `WorkExecutor` that refuses every job `unexpected_work`: what a product
/// with no async work passes to `RuntimeOwner::start`.
pub struct NoWork;

impl WorkExecutor for NoWork {
    fn start(&self, _: WorkRequest, _: Sender<WorkCompletion>) -> Result<(), ExecutorFailure> {
        Err(ExecutorFailure {
            code: "unexpected_work".into(),
            message: format!("{} runs no async work", program()),
        })
    }
    fn cancel(&self, _: WorkId) -> Result<ExecutionCancel, ExecutorFailure> {
        Ok(ExecutionCancel::Unsupported)
    }
}

/// A `LifecycleParticipant` with nothing to stop: a stop or an actor reset
/// completes at once with nothing settled, cancelled or uncertain.
pub struct Idle;

impl LifecycleParticipant for Idle {
    fn request(
        &mut self,
        request: LifecycleRequest,
        completion: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
    ) -> Result<(), LifecycleFailure> {
        let result = match request {
            LifecycleRequest::Stop { .. } => LifecycleCompletion::Stopped(ParticipantStopped {
                retired_generation: 1,
                settled: vec![],
                cancelled: vec![],
                uncertain: vec![],
            }),
            LifecycleRequest::ResetActor => LifecycleCompletion::Reset(ActorResetReport {
                retired_generation: 1,
                active_generation: 2,
                settled: vec![],
                cancelled: vec![],
                uncertain: vec![],
            }),
        };
        let _ = completion.send(Ok(result));
        Ok(())
    }
    fn join(self: Box<Self>) -> Result<(), LifecycleFailure> {
        Ok(())
    }
}

/// The kernel's sizes and time bounds (`docs/cardo-lattice-v1.md` §9.2).
/// Start from [`Limits::default`] and change what you need.
#[derive(Clone, Debug)]
pub struct Limits {
    /// Commands queued at the owner.
    pub command_capacity: usize,
    /// Events queued per subscriber.
    pub subscription_capacity: usize,
    /// Serialized event bytes queued per subscriber.
    pub subscription_bytes: usize,
    /// Terminal command outcomes remembered for late cancels.
    pub terminal_tombstones: usize,
    /// The owner's idle safety poll, in milliseconds.
    pub poll_millis: u64,
    /// The event ring (`docs/cardo-wire-v3.md` §11): lines kept.
    pub ring_events: usize,
    /// The event ring's serialized bytes.
    pub ring_bytes: usize,
    /// The bound on one blocking worker call, such as a module's short handler.
    pub worker_call: Duration,
    /// How many [`Long`] calls the kernel runs at once. Modules set their own.
    pub long_calls: usize,
    /// The deadline of one `graph.batch`, from its first call to its
    /// commit, in whole seconds (discovery's `batch_seconds_max`,
    /// `docs/cardo-wire-v3.md` §7.1).
    pub batch_seconds: u64,
    /// Whether a queued batch may reuse the work of an equal prefix. Turn it
    /// off only in kernels under test.
    pub batch_cache: bool,
    /// An ingest run that takes longer than this is logged as slow.
    pub ingest_slow_run: Duration,
    /// An ingest run that uses more CPU time than this is logged as slow.
    pub ingest_slow_cpu: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            command_capacity: 64,
            subscription_capacity: 4096,
            subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstones: 64,
            poll_millis: 1000,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
            worker_call: Duration::from_secs(3),
            long_calls: 8,
            batch_seconds: cardo_runtime::core_adapter::batch::DEFAULT_SECONDS,
            batch_cache: true,
            ingest_slow_run: Duration::from_millis(250),
            ingest_slow_cpu: Duration::from_millis(100),
        }
    }
}

impl Limits {
    /// The owner's `RuntimeConfig`.
    pub fn runtime(&self) -> RuntimeConfig {
        RuntimeConfig {
            command_capacity: self.command_capacity,
            subscription_capacity: self.subscription_capacity,
            subscription_bytes: self.subscription_bytes,
            terminal_tombstone_capacity: NonZeroUsize::new(self.terminal_tombstones.max(1))
                .expect("at least one"),
            control_poll_millis: self.poll_millis,
            ring_events: self.ring_events,
            ring_bytes: self.ring_bytes,
        }
    }
}

/// Why a [`send`] did not succeed.
#[derive(Debug)]
pub enum Failed {
    /// The owner did not admit the command (full, or stopping).
    NotAdmitted(AdmissionRefusal),
    /// The owner dropped the reply without answering.
    NoReply,
    /// The command was answered with something other than success: refused,
    /// failed or uncertain.
    Outcome(RequestOutcome),
}

pub(crate) trait DirectoryCommands: Send + Sync {
    fn command(&self, command: KernelCommand) -> Result<Value, Failed>;
    fn owner_client(&self) -> Option<KernelClient> {
        None
    }
    fn routed(&self) -> bool {
        false
    }
}
impl DirectoryCommands for KernelClient {
    fn command(&self, command: KernelCommand) -> Result<Value, Failed> {
        let reply = self
            .request(Request::Command(CommandRequest::Unguarded(command)))
            .map_err(Failed::NotAdmitted)?
            .reply
            .recv()
            .map_err(|_| Failed::NoReply)?;
        match reply.outcome {
            RequestOutcome::Command(
                CommandOutcome::Succeeded { value } | CommandOutcome::Read { value, .. },
            ) => Ok(value),
            other => Err(Failed::Outcome(other)),
        }
    }
    fn owner_client(&self) -> Option<KernelClient> {
        Some(self.clone())
    }
}
pub(crate) fn send_to(
    client: &dyn DirectoryCommands,
    operation: &str,
    arguments: Value,
) -> Result<Value, Failed> {
    send_directory(client, operation, arguments, None)
}
pub(crate) fn send_directory(
    client: &dyn DirectoryCommands,
    operation: &str,
    arguments: Value,
    provider_directory: Option<PathBuf>,
) -> Result<Value, Failed> {
    client.command(KernelCommand {
        provider_directory,
        connection: None,
        caller: None,
        operation: operation.into(),
        arguments,
        persistence: None,
        cause: None,
    })
}

/// Sends one unguarded command and blocks on its reply. `Ok` carries the
/// value of a successful write or read; anything else is a [`Failed`]
/// holding what came back.
///
/// It dispatches every name `KernelClient::inspect_discovery` lists,
/// including the built-ins a connection's wire answers itself
/// (`document.inspect`, `document.query`, `resync`, `perf.snapshot`), through
/// the same code the socket uses. A connection request (`events.subscribe`,
/// `query.subscribe`, `session.shutdown`) is refused with its in-process
/// route as the fix.
pub fn send(client: &KernelClient, operation: &str, arguments: Value) -> Result<Value, Failed> {
    if let Some(mut reply) =
        cardo_runtime::wire3::in_process_built_in(client, operation, &arguments)
    {
        if reply["ok"] == true {
            return Ok(reply["result"].take());
        }
        let error = &mut reply["error"];
        return Err(Failed::Outcome(RequestOutcome::Command(
            CommandOutcome::Refused {
                failure: DispatchFailure {
                    code: error["code"].as_str().unwrap_or("invalid_argument").into(),
                    message: error["message"].as_str().unwrap_or_default().into(),
                    details: error["details"].take(),
                },
            },
        )));
    }
    send_with_directory(client, operation, arguments, None)
}

/// The directory loader attaches its checked root to this exact owner request.
pub(crate) fn send_with_directory(
    client: &KernelClient,
    operation: &str,
    arguments: Value,
    provider_directory: Option<PathBuf>,
) -> Result<Value, Failed> {
    let command = KernelCommand {
        provider_directory,
        connection: None,
        caller: None,
        operation: operation.into(),
        arguments,
        persistence: None,
        cause: None,
    };
    let reply = client
        .request(Request::Command(CommandRequest::Unguarded(command)))
        .map_err(Failed::NotAdmitted)?
        .reply
        .recv()
        .map_err(|_| Failed::NoReply)?;
    match reply.outcome {
        RequestOutcome::Command(
            CommandOutcome::Succeeded { value } | CommandOutcome::Read { value, .. },
        ) => Ok(value),
        other => Err(Failed::Outcome(other)),
    }
}

impl Failed {
    /// This failure as a [`Failure`] with a fix line, for a start that
    /// refuses.
    pub fn into_failure(self, context: &str, fix: &str) -> Failure {
        let (code, message) = match self {
            Failed::NotAdmitted(refusal) => {
                ("owner_not_admitting".to_string(), format!("{refusal:?}"))
            }
            Failed::NoReply => (
                "owner_no_reply".into(),
                "the owner dropped the reply".into(),
            ),
            Failed::Outcome(RequestOutcome::Command(
                CommandOutcome::Refused { failure }
                | CommandOutcome::Uncertain { failure }
                | CommandOutcome::Unavailable { failure },
            )) => (failure.code, failure.message),
            Failed::Outcome(other) => ("owner_failed".into(), format!("{other:?}")),
        };
        Failure::new(&code, format!("{context}: {message}"), fix)
    }
}

/// The exclusive flock on `<socket>.lock`, held for the life of the
/// instance.
///
/// Take it before binding. Binding still replaces whatever file sits at
/// the socket path; holding the lock is what makes that file stale rather
/// than another live instance's socket.
pub struct Lock {
    _file: File,
    path: PathBuf,
}

/// Why [`Lock::acquire`] failed.
#[derive(Debug)]
pub enum LockError {
    /// Another process holds the lock: exit [`EXIT_LOCKED`].
    Held(PathBuf),
    /// The lock file could not be opened or locked.
    Io(PathBuf, io::Error),
}

impl LockError {
    /// [`EXIT_LOCKED`] for contention, 1 otherwise.
    pub fn exit_code(&self) -> i32 {
        match self {
            LockError::Held(_) => EXIT_LOCKED,
            LockError::Io(..) => 1,
        }
    }
}

impl std::fmt::Display for LockError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LockError::Held(path) => write!(f, "{} is held by another instance", path.display()),
            LockError::Io(path, error) => write!(f, "lock {}: {error}", path.display()),
        }
    }
}

impl Lock {
    /// Takes the lock beside `socket` without waiting. Contention is
    /// [`LockError::Held`].
    pub fn acquire(socket: &Path) -> Result<Lock, LockError> {
        Self::acquire_wait(socket, Duration::ZERO)
    }

    /// Waits up to `bound` for the same lock. A zero bound makes one attempt.
    pub fn acquire_wait(socket: &Path, bound: Duration) -> Result<Lock, LockError> {
        let path = lock_path(socket);
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir).map_err(|error| LockError::Io(path.clone(), error))?;
        }
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)
            .map_err(|error| LockError::Io(path.clone(), error))?;
        let start = Instant::now();
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(Lock { _file: file, path }),
                Err(TryLockError::WouldBlock) => {}
                Err(TryLockError::Error(error)) => return Err(LockError::Io(path, error)),
            }
            let remaining = bound.saturating_sub(start.elapsed());
            if remaining.is_zero() {
                return Err(LockError::Held(path));
            }
            std::thread::sleep(remaining.min(Duration::from_millis(25)));
        }
    }

    /// The lock file's path.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// The ready line, `{"status": "serving", "socket", "pid", …extra}`, as
/// one JSON line with its keys sorted. A supervisor reads it as the first
/// stdout line and checks that `status` is `serving`. Print it once the
/// wire is bound (`docs/cardo-app-guide.md` §3.1).
pub fn ready_line(socket: &Path, extra: Value) -> Value {
    let mut line = json!({"status": "serving", "socket": socket, "pid": std::process::id()});
    if let Value::Object(extra) = extra {
        line.as_object_mut().expect("an object").extend(extra);
    }
    line
}
