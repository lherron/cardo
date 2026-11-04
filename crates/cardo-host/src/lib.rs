//! The standard owner composition (`docs/cardo-embedding-guide.md` §3,
//! T-12068): the pieces every product's kernel binary wrote for itself
//! around `RuntimeOwner` and `wire::bind`. A product links it at the same
//! rev as the other cardo crates (guide §1).
//!
//! The order a binary uses them in:
//!
//! ```text
//! let _lock = SingleInstance::acquire(socket)?;      // exit 75 when held
//! let triggers = vec![Shutdown::on_signal()];         // before the ready line
//! let owner = RuntimeOwner::start(adapter, Arc::new(NoWork), Box::new(Idle),
//!                                 RuntimeConfig::host_default());
//! let client = owner.client(ClientRole::Tui);
//! expect_ok(&client, "registry.enable", declarations);
//! let server = wire::bind(client, socket)?;
//! ready_line(socket, json!({}));
//! run(server, owner, triggers, Duration::from_secs(10))?;
//! ```
//!
//! No supervisor, no process workers and no tokio: a product on tokio
//! composes `cardo-runtime-tokio` beside this.

use cardo_runtime::service::*;
use cardo_runtime::wire::WireServer;
use crossbeam_channel::Sender;
use serde_json::{Value, json};
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, Read, Write};
use std::num::NonZeroUsize;
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::{Duration, Instant};

/// The exit code for "another instance holds the socket" (foundry's).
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

/// The `RuntimeConfig` a host uses unless it says otherwise, so a product
/// overrides only the fields it changes:
/// `RuntimeConfig { command_capacity: 256, ..RuntimeConfig::host_default() }`.
pub trait HostDefault {
    fn host_default() -> Self;
}

impl HostDefault for RuntimeConfig {
    /// 64 queued commands, 4096 subscription events bounded by 32 MiB,
    /// 64 terminal tombstones, a 1000 ms idle safety poll and the default wire ring.
    fn host_default() -> Self {
        RuntimeConfig {
            command_capacity: 64,
            subscription_capacity: 4096,
            subscription_bytes: cardo_runtime::service::DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(64).unwrap(),
            control_poll_millis: 1000,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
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

/// Sends one unguarded command and blocks on its reply. `Ok` carries the
/// success value; anything else is a [`Failed`] holding what came back.
pub fn send(client: &KernelClient, operation: &str, arguments: Value) -> Result<Value, Failed> {
    let command = KernelCommand {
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
        RequestOutcome::Command(CommandOutcome::Succeeded { value }) => Ok(value),
        other => Err(Failed::Outcome(other)),
    }
}

/// [`send`] for setup code: a failure is a defect in the composition, so it
/// names the op on stderr and exits 1.
pub fn expect_ok(client: &KernelClient, operation: &str, arguments: Value) -> Value {
    send(client, operation, arguments).unwrap_or_else(|failed| {
        eprintln!("{}: {operation} failed: {failed:?}", program());
        std::process::exit(1);
    })
}

/// The exclusive flock on `<socket>.lock`, held for the life of the process.
///
/// Take it before `wire::bind`. `bind` still replaces whatever file sits at
/// the socket path; holding the lock is what makes that file stale rather
/// than another live instance's socket.
pub struct SingleInstance {
    _file: File,
}

/// Why [`SingleInstance::acquire`] failed.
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

impl SingleInstance {
    /// Takes the lock beside `socket` without waiting. Contention is
    /// [`LockError::Held`].
    pub fn acquire(socket: &Path) -> Result<SingleInstance, LockError> {
        let mut path = socket.as_os_str().to_owned();
        path.push(".lock");
        let path = PathBuf::from(path);
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)
            .map_err(|error| LockError::Io(path.clone(), error))?;
        match file.try_lock() {
            Ok(()) => Ok(SingleInstance { _file: file }),
            Err(TryLockError::WouldBlock) => Err(LockError::Held(path)),
            Err(TryLockError::Error(error)) => Err(LockError::Io(path, error)),
        }
    }
}

/// Prints the ready line, `{"pid", "socket", "status": "serving", …extra}`,
/// as one flushed JSON line on stdout. Keys are sorted, as cardo-ui has
/// always printed them; loggia's `KernelSupervisor` reads the first stdout
/// line and requires `status == "serving"`.
///
/// The ready line means accepting (restart contract R1): print it right
/// after `wire::bind`, never after a projection's bootstrap.
pub fn ready_line(socket: &Path, extra: Value) {
    let mut line = json!({"status": "serving", "socket": socket, "pid": std::process::id()});
    if let Value::Object(extra) = extra {
        line.as_object_mut().unwrap().extend(extra);
    }
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{line}")
        .and_then(|()| stdout.flush())
        .expect("write the ready line");
}

/// One thing that ends [`run`]. Each fires at most once; the first to fire
/// wins and names the reason teardown logs.
pub struct Shutdown {
    arm: Box<dyn FnOnce(Sender<String>) + Send>,
}

/// The write end of the signal socket pair; the handler's only state.
static SIGNAL_FD: AtomicI32 = AtomicI32::new(-1);
static SIGNAL_READER: OnceLock<UnixStream> = OnceLock::new();

extern "C" fn signalled(signal: libc::c_int) {
    let byte = signal as u8;
    // SAFETY: write(2) is async-signal-safe; the fd is a nonblocking socket
    // that lives for the process, so a flood of signals never blocks here.
    unsafe {
        libc::write(
            SIGNAL_FD.load(Ordering::Relaxed),
            (&byte as *const u8).cast(),
            1,
        );
    }
}

impl Shutdown {
    /// Arms every trigger and returns the first reason. This needs neither
    /// a wire server nor an owner, so GUI hosts can compose their own teardown.
    pub fn wait(triggers: Vec<Shutdown>) -> String {
        let (fire, fired) = crossbeam_channel::unbounded();
        for trigger in triggers {
            (trigger.arm)(fire.clone());
        }
        drop(fire);
        fired
            .recv()
            .unwrap_or_else(|_| "every trigger ended".into())
    }

    /// SIGTERM or SIGINT. The handlers are installed when this is called, so
    /// call it before the ready line: a supervisor may signal as soon as it
    /// reads it, and a signal before [`run`] is held until `run` arms.
    pub fn on_signal() -> Shutdown {
        let reader = SIGNAL_READER.get_or_init(|| {
            let (reader, writer) = UnixStream::pair().expect("signal socket pair");
            writer
                .set_nonblocking(true)
                .expect("nonblocking signal writer");
            SIGNAL_FD.store(writer.as_raw_fd(), Ordering::Relaxed);
            std::mem::forget(writer);
            for signal in [libc::SIGTERM, libc::SIGINT] {
                // SAFETY: a zeroed sigaction with an empty mask and a handler
                // that only calls write(2).
                unsafe {
                    let mut action: libc::sigaction = std::mem::zeroed();
                    action.sa_sigaction = signalled as *const () as libc::sighandler_t;
                    action.sa_flags = libc::SA_RESTART;
                    libc::sigemptyset(&mut action.sa_mask);
                    libc::sigaction(signal, &action, std::ptr::null_mut());
                }
            }
            reader
        });
        Shutdown {
            arm: Box::new(move |fire| {
                spawn("cardo-host-signal", move || {
                    let mut byte = [0u8];
                    if (&*reader).read_exact(&mut byte).is_ok() {
                        let name = match byte[0] as libc::c_int {
                            libc::SIGINT => "SIGINT",
                            _ => "SIGTERM",
                        };
                        let _ = fire.send(name.into());
                    }
                });
            }),
        }
    }

    /// Stdin reaching EOF: the host that holds the other end of the pipe
    /// died, and the kernel must not outlive it (foundry's rule). Opt-in: a
    /// host started with stdin on `/dev/null` (loggia's supervisor) would
    /// stop at once.
    pub fn on_stdin_eof() -> Shutdown {
        Shutdown {
            arm: Box::new(|fire| {
                spawn("cardo-host-stdin", move || {
                    let mut sink = [0u8; 4096];
                    let mut stdin = io::stdin().lock();
                    while matches!(stdin.read(&mut sink), Ok(n) if n > 0) {}
                    let _ = fire.send("stdin closed".into());
                });
            }),
        }
    }
}

/// Serves `server` until a trigger fires or the wire ends, then tears down
/// in order: `WireStop` (run returns once every connection is joined, and
/// dropping the server removes the socket), then the owner's shutdown and
/// join. The teardown is bounded by `watchdog`: past it, the process exits 1
/// with the reason on stderr, since a stuck owner would otherwise hold the
/// lock and the socket forever. Arris uses 10 s.
pub fn run(
    server: WireServer,
    owner: RuntimeOwner,
    triggers: Vec<Shutdown>,
    watchdog: Duration,
) -> Result<(), String> {
    let stop = server.stop_handle();
    let (wire_ended, ended) = crossbeam_channel::bounded(1);
    let wire = spawn("cardo-host-wire", move || {
        let result = server.run();
        let _ = wire_ended.send("the wire ended".into());
        result
    });
    let mut triggers = triggers;
    triggers.push(Shutdown {
        arm: Box::new(move |fire| {
            spawn("cardo-host-wire-end", move || {
                if let Ok(reason) = ended.recv() {
                    let _ = fire.send(reason);
                }
            });
        }),
    });
    let reason = Shutdown::wait(triggers);
    eprintln!("{}: stopping: {reason}", program());
    let guard = self::watchdog(reason, watchdog);
    stop.stop();
    let served = wire
        .join()
        .map_err(|_| "the wire thread panicked".to_string())?;
    let owned = owner
        .join()
        .map_err(|failure| format!("owner shutdown: {}", failure.message));
    drop(guard);
    served.map_err(|error| format!("serve socket: {error}"))?;
    owned.map(drop)
}

/// A teardown deadline. Dropping it in time disarms the watchdog.
/// A guard dropped after its deadline still causes exit 1.
pub struct WatchdogGuard {
    done: Sender<Instant>,
}

impl Drop for WatchdogGuard {
    fn drop(&mut self) {
        let _ = self.done.send(Instant::now());
    }
}

/// Exits 1 naming `reason` if teardown has not finished within `duration`.
/// Keep the returned guard alive until all teardown work is complete.
pub fn watchdog(reason: impl Into<String>, duration: Duration) -> WatchdogGuard {
    let reason = reason.into();
    let deadline = Instant::now() + duration;
    let (done, finished) = crossbeam_channel::bounded(1);
    spawn("cardo-host-watchdog", move || {
        if matches!(finished.recv_deadline(deadline), Ok(dropped) if dropped < deadline) {
            return;
        }
        eprintln!(
            "{}: teardown after {reason} exceeded {duration:?}; exiting",
            program()
        );
        std::process::exit(1);
    });
    WatchdogGuard { done }
}

fn spawn<T: Send + 'static>(
    name: &str,
    body: impl FnOnce() -> T + Send + 'static,
) -> std::thread::JoinHandle<T> {
    std::thread::Builder::new()
        .name(name.into())
        .spawn(body)
        .expect("spawn a cardo-host thread")
}

/// The binary's file name, for messages.
fn program() -> String {
    std::env::args_os()
        .next()
        .map(PathBuf::from)
        .and_then(|path| {
            path.file_name()
                .map(|name| name.to_string_lossy().into_owned())
        })
        .unwrap_or_else(|| "cardo-host".into())
}

/// Declare the host component before starting workers or other children.
/// Commands created with `component_command` replace inherited PRAESIDIUM_CALLER.
pub use cardo_runtime::{component_command, declare_component, resolve_caller};

/// Route effect-wire request logs into a host's JSON log destination.
pub use cardo_agent::{EffectLogSink, configure_effect_log_sink};
/// Route runtime slow-run and wire request logs into the same destination.
pub use cardo_runtime::perf::{SlowRunSink, configure_slow_runs};
