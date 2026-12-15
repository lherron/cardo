//! `run`'s teardown as a process sees it (T-12068): the test binary re-runs
//! itself as a host serving a real socket, and the parent SIGTERMs it.
//! A clean owner exits 0 and leaves no socket; an owner whose lifecycle
//! join never returns trips the watchdog and exits 1 naming the reason.
#![cfg(unix)]

use cardo_app::parts::{Idle, Limits, NoWork};
use cardo_app::process::{Shutdown, ready_line};
use cardo_core::Format;
use cardo_runtime::core_adapter::CoreAdapter;
use cardo_runtime::service::*;
use cardo_runtime::wire3 as wire;
use crossbeam_channel::Sender;
use serde_json::json;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};
use ui_domain::{UiRules, decode_edits};

const CHILD: &str = "CARDO_APP_TEARDOWN_CHILD";
// The tests' own deadline: every claim is relative to it (a clean teardown
// beats it, a stuck one trips it, a dropped guard outlives it), so any value
// a clean teardown reliably beats proves them. 1500 ms cost 6.5 s of waiting.
const WATCHDOG: Duration = Duration::from_millis(500);

/// A participant whose `join` never returns: the stuck owner.
struct Stuck;
impl LifecycleParticipant for Stuck {
    fn request(
        &mut self,
        request: LifecycleRequest,
        completion: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
    ) -> Result<(), LifecycleFailure> {
        Idle.request(request, completion)
    }
    fn join(self: Box<Self>) -> Result<(), LifecycleFailure> {
        loop {
            std::thread::park();
        }
    }
}

/// The host the parent starts: `CHILD=<mode>:<socket>`.
#[test]
fn child() {
    let Ok(spec) = std::env::var(CHILD) else {
        return;
    };
    let (mode, socket) = spec.split_once(':').unwrap();
    let socket = Path::new(socket);
    let triggers = vec![Shutdown::on_signal()];
    if mode.starts_with("standalone") {
        let _listener = std::os::unix::net::UnixListener::bind(socket).unwrap();
        ready_line(socket, json!({}));
        let reason = Shutdown::wait(triggers);
        let guard = cardo_app::process::watchdog(reason, WATCHDOG);
        if mode == "standalone-stuck" {
            std::thread::sleep(WATCHDOG * 3);
        }
        drop(guard);
        // Remain alive past the deadline to prove drop disarms the timer.
        std::thread::sleep(WATCHDOG * 2);
        std::process::exit(0);
    }
    let lifecycle: Box<dyn LifecycleParticipant> = match mode {
        "stuck" => Box::new(Stuck),
        _ => Box::new(Idle),
    };
    let adapter = CoreAdapter::<UiRules>::new(|| UiRules, decode_edits, Duration::from_secs(1))
        .with_format(Format::new("ui", 1));
    let owner = RuntimeOwner::start(
        adapter,
        Arc::new(NoWork),
        lifecycle,
        Limits::default().runtime(),
    );
    let server = wire::bind(owner.client(ClientRole::Tui), "test", socket).unwrap();
    ready_line(socket, json!({}));
    cardo_app::process::run(server, owner, triggers, WATCHDOG).unwrap();
    std::process::exit(0);
}

/// Starts the child host, waits for its ready line, SIGTERMs it and returns
/// (exit code, stderr, seconds from SIGTERM to exit).
fn serve_and_terminate(mode: &str, socket: &Path) -> (i32, String, f64) {
    let mut host = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child", "--nocapture", "--test-threads=1"])
        .env(CHILD, format!("{mode}:{}", socket.display()))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdout = BufReader::new(host.stdout.take().unwrap());
    let ready = loop {
        let mut line = String::new();
        assert!(stdout.read_line(&mut line).unwrap() > 0, "no ready line");
        // libtest prints `test child ... ` without a newline first.
        let json = line.find('{').map_or("", |start| &line[start..]);
        if let Ok(value) = serde_json::from_str::<serde_json::Value>(json) {
            break value;
        }
    };
    assert_eq!(ready["status"], "serving");
    assert!(socket.exists(), "the socket is bound once ready");
    let started = Instant::now();
    // SAFETY: signalling our own child.
    unsafe { libc::kill(host.id() as i32, libc::SIGTERM) };
    // Past this the host is SIGKILLed: teardown never finished on its own.
    let deadline = started + WATCHDOG * 4;
    let status = loop {
        if let Some(status) = host.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            host.kill().unwrap();
            break host.wait().unwrap();
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let elapsed = started.elapsed().as_secs_f64();
    let mut stderr = String::new();
    host.stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    (status.code().unwrap_or(-1), stderr, elapsed)
}

fn scratch(name: &str) -> PathBuf {
    // AF_UNIX paths are capped at 104 bytes on macOS: keep it short.
    let dir = PathBuf::from(format!("/tmp/ch-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("h.sock")
}

#[test]
fn sigterm_stops_the_wire_then_the_owner_and_removes_the_socket() {
    let socket = scratch("clean");
    let (code, stderr, elapsed) = serve_and_terminate("clean", &socket);
    assert_eq!(code, 0, "clean teardown exits 0: {stderr}");
    assert!(stderr.contains("stopping: SIGTERM"), "{stderr}");
    assert!(!socket.exists(), "teardown removes the socket");
    assert!(elapsed < WATCHDOG.as_secs_f64(), "{elapsed}s");
}

#[test]
fn a_stuck_owner_trips_the_watchdog() {
    let socket = scratch("stuck");
    let (code, stderr, elapsed) = serve_and_terminate("stuck", &socket);
    assert_eq!(code, 1, "the watchdog exits 1: {stderr}");
    assert!(
        stderr.contains("teardown after SIGTERM exceeded"),
        "{stderr}"
    );
    assert!(elapsed >= WATCHDOG.as_secs_f64(), "{elapsed}s");
}

#[test]
fn standalone_wait_and_watchdog_need_no_wire_or_owner() {
    let (code, stderr, _) = serve_and_terminate("standalone-clean", &scratch("standalone-clean"));
    assert_eq!(code, 0, "dropping the guard disarms it: {stderr}");
    let (code, stderr, elapsed) =
        serve_and_terminate("standalone-stuck", &scratch("standalone-stuck"));
    assert_eq!(code, 1, "standalone watchdog exits 1: {stderr}");
    assert!(
        stderr.contains("teardown after SIGTERM exceeded"),
        "{stderr}"
    );
    assert!(elapsed >= WATCHDOG.as_secs_f64(), "{elapsed}s");
}
