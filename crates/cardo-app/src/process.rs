//! Process policies: signals, the ready line, the teardown watchdog and
//! setup that exits on failure. [`App::run`](crate::App::run) applies them
//! for every app. [`parts`](crate::parts) never uses them, so an embedder's
//! process stays its own (design `cardo-lattice-v1.md` §9.4).

use crate::parts::{Failed, send};
use cardo_runtime::service::*;
use cardo_runtime::wire3::WireServer;
use crossbeam_channel::Sender;
use serde_json::Value;
use std::io::{self, Read, Write};
#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
#[cfg(unix)]
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::{Duration, Instant};

/// [`send`] for setup code: a failure is a defect in the composition, so it
/// names the op on stderr and exits 1.
pub fn expect_ok(client: &KernelClient, operation: &str, arguments: Value) -> Value {
    send(client, operation, arguments).unwrap_or_else(|failed: Failed| {
        eprintln!("{}: {operation} failed: {failed:?}", program());
        std::process::exit(1);
    })
}

/// Prints [`parts::ready_line`](crate::parts::ready_line) as one flushed
/// line on stdout.
pub fn ready_line(socket: &Path, extra: Value) {
    write_ready_line(io::stdout().lock(), socket, extra);
}

pub(crate) fn write_ready_line(mut output: impl Write, socket: &Path, extra: Value) {
    let line = crate::parts::ready_line(socket, extra);
    writeln!(output, "{line}")
        .and_then(|()| output.flush())
        .expect("write the ready line");
}

/// Raises the soft open-file limit toward the hard one, answering the two
/// values when it moved. Every client connection holds a descriptor, and
/// launchd starts a process at 256. macOS refuses a value above
/// `kern.maxfilesperproc`, so this steps down until one holds. Child
/// processes inherit the raised limit.
#[cfg(unix)]
pub(crate) fn raise_open_file_limit() -> Option<(u64, u64)> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit writes only the rlimit it is given.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        return None;
    }
    let before = limit.rlim_cur;
    for target in [65536, 10240] {
        limit.rlim_cur = limit.rlim_max.min(target);
        if limit.rlim_cur <= before {
            return None;
        }
        // SAFETY: setrlimit only reads the rlimit it is given.
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) } == 0 {
            return Some((before, limit.rlim_cur));
        }
    }
    None
}
#[cfg(windows)]
pub(crate) fn raise_open_file_limit() -> Option<(u64, u64)> {
    None
}

/// One thing that ends [`run`]. Each fires at most once; the first to fire
/// wins and names the reason teardown logs.
pub struct Shutdown {
    pub(crate) arm: Box<dyn FnOnce(Sender<String>) + Send>,
}

/// The write end of the signal socket pair; the handler's only state.
#[cfg(unix)]
static SIGNAL_FD: AtomicI32 = AtomicI32::new(-1);
#[cfg(unix)]
static SIGNAL_READER: OnceLock<UnixStream> = OnceLock::new();

#[cfg(unix)]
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
    #[cfg(unix)]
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
                spawn("cardo-app-signal", move || {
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

    /// Console interrupt and break run on their own OS thread. Close,
    /// shutdown and logoff keep Windows' default termination behavior.
    #[cfg(windows)]
    pub fn on_signal() -> Shutdown {
        use windows_sys::Win32::System::Console::*;
        static CHANNEL: OnceLock<(
            Sender<&'static str>,
            crossbeam_channel::Receiver<&'static str>,
        )> = OnceLock::new();
        static INSTALL: std::sync::Once = std::sync::Once::new();
        unsafe extern "system" fn control(event: u32) -> i32 {
            let reason = match event {
                CTRL_C_EVENT => "CTRL_C",
                CTRL_BREAK_EVENT => "CTRL_BREAK",
                _ => return 0,
            };
            if let Some((tx, _)) = CHANNEL.get() {
                let _ = tx.try_send(reason);
            }
            1
        }
        let (_, rx) = CHANNEL.get_or_init(|| crossbeam_channel::bounded(1));
        INSTALL.call_once(|| {
            // A detached process may have no console. Wire and EOF still work.
            unsafe {
                SetConsoleCtrlHandler(Some(control), 1);
            }
        });
        Shutdown {
            arm: Box::new(move |fire| {
                spawn("cardo-app-console", move || {
                    if let Ok(reason) = rx.recv() {
                        let _ = fire.send(reason.into());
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
                spawn("cardo-app-stdin", move || {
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
    let wire = spawn("cardo-app-wire", move || {
        let result = server.run();
        let _ = wire_ended.send("the wire ended".into());
        result
    });
    let mut triggers = triggers;
    triggers.push(Shutdown {
        arm: Box::new(move |fire| {
            spawn("cardo-app-wire-end", move || {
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
    spawn("cardo-app-watchdog", move || {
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
        .expect("spawn a cardo-app thread")
}

/// The binary's file name, without `.exe` on Windows: the name in messages,
/// and the product whose `<prefix>/lib/<name>` holds its pinned interpreter
/// (`cardo.exe` installs beside `lib/cardo`).
pub(crate) fn program() -> String {
    std::env::args_os()
        .next()
        .map(PathBuf::from)
        .and_then(|path| {
            let exe = cfg!(windows)
                && path
                    .extension()
                    .is_some_and(|extension| extension.eq_ignore_ascii_case("exe"));
            let name = if exe {
                path.file_stem()
            } else {
                path.file_name()
            };
            name.map(|name| name.to_string_lossy().into_owned())
        })
        .unwrap_or_else(|| "cardo-app".into())
}
