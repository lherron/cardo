//! Shared child lifecycle for sources and programs.
use crate::worker::WorkerConfiguration;
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

pub(crate) type ConfigFactory = Arc<dyn Fn(u64) -> Result<Value, String> + Send + Sync>;
#[derive(Clone, Debug)]
pub struct Event {
    pub state: &'static str,
    pub pid: Option<u32>,
    pub restarts: u64,
    pub backoff_ms: u64,
    pub error: Option<String>,
    pub reason: Option<&'static str>,
}
pub(crate) struct Spec {
    pub worker: WorkerConfiguration,
    pub entry: String,
    pub config: ConfigFactory,
    pub initial_restarts: u64,
    pub program: bool,
    pub alive_within: Option<Duration>,
    pub grace: Duration,
    pub wake: Arc<dyn Fn() + Send + Sync>,
    pub updated: Arc<dyn Fn() + Send + Sync>,
}
/// What the supervising thread waits on. The thread blocks on these and does
/// not poll: a source wakes it only with a line, its exit, or a stop.
enum Message {
    Line(String),
    ReadFailed(String),
    Closed,
    Stop,
}
/// How often a program's exit is checked apart from its closed stdout, for a
/// program whose pipe outlives it. A healthy program's alive line wakes the
/// thread this often anyway.
const PROGRAM_TICK: Duration = Duration::from_secs(1);
/// The same check while a stop waits out its grace period.
const STOP_TICK: Duration = Duration::from_millis(50);
struct Control {
    stopped: AtomicBool,
    stdin: Mutex<Option<ChildStdin>>,
    /// The current child's message queue, so a stop wakes the blocked thread.
    wake: Mutex<Option<mpsc::SyncSender<Message>>>,
    requested: Mutex<Option<Instant>>,
    restarts: AtomicU64,
}
pub(crate) struct Supervisor {
    control: Arc<Control>,
    pub events: mpsc::Receiver<Event>,
    thread: Option<JoinHandle<()>>,
}
impl Supervisor {
    pub fn start(spec: Spec) -> Self {
        let control = Arc::new(Control {
            stopped: AtomicBool::new(false),
            stdin: Mutex::new(None),
            wake: Mutex::new(None),
            requested: Mutex::new(None),
            restarts: AtomicU64::new(spec.initial_restarts),
        });
        let (sender, events) = mpsc::channel();
        let live = control.clone();
        let thread = thread::spawn(move || supervise(spec, live, sender));
        Self {
            control,
            events,
            thread: Some(thread),
        }
    }
    pub fn request_stop(&self) {
        // Serialize the stop instant and stdin ownership with spawn publication.
        let mut requested = self.control.requested.lock().unwrap();
        if requested.is_none() {
            *requested = Some(Instant::now());
        }
        self.control.stopped.store(true, Ordering::SeqCst);
        self.control.stdin.lock().unwrap().take();
        // A full queue needs no wake: the thread is draining it and rereads
        // `stopped` after every message.
        if let Some(wake) = self.control.wake.lock().unwrap().take() {
            let _ = wake.try_send(Message::Stop);
        }
    }
    pub fn stop(&mut self) {
        self.request_stop();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
    pub fn restarts(&self) -> u64 {
        self.control.restarts.load(Ordering::SeqCst)
    }
}
impl Drop for Supervisor {
    fn drop(&mut self) {
        self.stop();
    }
}

fn spawn(spec: &Spec, config: &Value) -> Result<Child, String> {
    let label = if spec.program { "program" } else { "source" };
    let line = serde_json::to_string(config).map_err(|e| e.to_string())?;
    let mut command = spec.worker.command_for(if spec.program {
        "cardo.program"
    } else {
        &spec.entry
    });
    if spec.program {
        command
            .arg(&spec.entry)
            .arg("--grace-ms")
            .arg(spec.grace.as_millis().to_string());
    }
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .map_err(|e| format!("{label} start failed: {e}"))?;
    if let Err(error) = writeln!(child.stdin.as_mut().expect("piped stdin"), "{line}") {
        let _ = child.kill();
        let _ = child.wait();
        return Err(format!("{label} config write failed: {error}"));
    }
    Ok(child)
}
fn supervise(spec: Spec, control: Arc<Control>, sender: mpsc::Sender<Event>) {
    let mut attempts = spec.initial_restarts;
    let mut delay = Duration::from_secs(1);
    let emit = |event| {
        let _ = sender.send(event);
        (spec.updated)();
    };
    while !control.stopped.load(Ordering::SeqCst) {
        // No previous child exists here: all paths below reap before returning.
        let result = (spec.config)(attempts).and_then(|config| {
            if spec.program && !config.is_object() {
                return Err("program config must be an object".into());
            }
            if control.stopped.load(Ordering::SeqCst) {
                return Err("stopped".into());
            }
            spawn(&spec, &config)
        });
        let mut child = match result {
            Ok(child) => child,
            Err(error) => {
                if control.stopped.load(Ordering::SeqCst) {
                    break;
                }
                emit(Event {
                    state: "restarting",
                    restarts: attempts,
                    pid: None,
                    backoff_ms: delay.as_millis() as u64,
                    error: Some(error),
                    reason: Some("start_failed"),
                });
                attempts += 1;
                control.restarts.store(attempts, Ordering::SeqCst);
                wait_backoff(delay, &control.stopped);
                delay = (delay * 2).min(Duration::from_secs(60));
                continue;
            }
        };
        let (lines_tx, lines) = mpsc::sync_channel(16);
        {
            let _requested = control.requested.lock().unwrap();
            let stdin = child.stdin.take();
            if !control.stopped.load(Ordering::SeqCst) {
                *control.stdin.lock().unwrap() = stdin;
                *control.wake.lock().unwrap() = Some(lines_tx.clone());
            }
        }
        let started = Instant::now();
        let mut last_alive = started;
        let stdout = child.stdout.take().expect("piped stdout");
        let reader = thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            loop {
                let mut line = String::new();
                let message = match reader.read_line(&mut line) {
                    Ok(0) => Message::Closed,
                    Ok(_) => Message::Line(line),
                    Err(e) => Message::ReadFailed(e.to_string()),
                };
                let last = !matches!(message, Message::Line(_));
                if lines_tx.send(message).is_err() || last {
                    break;
                }
            }
        });
        if !control.stopped.load(Ordering::SeqCst) {
            emit(Event {
                state: "running",
                pid: Some(child.id()),
                restarts: attempts,
                backoff_ms: 0,
                error: None,
                reason: None,
            });
            (spec.wake)();
        }
        let label = if spec.program { "program" } else { "source" };
        let exited = |child: &mut Child| match child.try_wait() {
            Ok(Some(status)) => Some(format!("child exited: {status}")),
            Err(e) => Some(e.to_string()),
            Ok(None) => None,
        };
        let (reason, error) = loop {
            if control.stopped.load(Ordering::SeqCst) {
                let requested = control.requested.lock().unwrap().expect("stop instant");
                let left = spec.grace.saturating_sub(requested.elapsed());
                // Out of grace: the kill below ends it. Until then an exit
                // shows as closed stdout, or on the tick for a child whose
                // pipe outlives it.
                if left.is_zero()
                    || matches!(
                        lines.recv_timeout(left.min(STOP_TICK)),
                        Ok(Message::Closed) | Err(mpsc::RecvTimeoutError::Disconnected)
                    )
                    || exited(&mut child).is_some()
                {
                    break ("exited", None);
                }
                continue;
            }
            // A source blocks until it speaks, exits or is stopped. A program
            // also wakes for its deadline and for the exit tick.
            let message = if spec.program {
                let wait = spec.alive_within.map_or(PROGRAM_TICK, |deadline| {
                    deadline
                        .saturating_sub(last_alive.elapsed())
                        .min(PROGRAM_TICK)
                });
                match lines.recv_timeout(wait) {
                    Ok(message) => Some(message),
                    Err(mpsc::RecvTimeoutError::Timeout) => None,
                    Err(mpsc::RecvTimeoutError::Disconnected) => Some(Message::Closed),
                }
            } else {
                Some(lines.recv().unwrap_or(Message::Closed))
            };
            match message {
                Some(Message::Line(line)) => {
                    let expected = if spec.program {
                        json!({"alive":{}})
                    } else {
                        json!({"wake":{}})
                    };
                    if serde_json::from_str::<Value>(&line).ok() != Some(expected) {
                        break (
                            "violation",
                            Some(format!(
                                "{label} protocol violation: {}",
                                line.trim().chars().take(200).collect::<String>()
                            )),
                        );
                    }
                    last_alive = Instant::now();
                    if !spec.program {
                        (spec.wake)();
                    }
                }
                Some(Message::ReadFailed(e)) => {
                    break (
                        "violation",
                        Some(format!("{label} stdout read failed: {e}")),
                    );
                }
                Some(Message::Closed) => {
                    // The pipe closes a moment before the exit is waitable.
                    let until = Instant::now() + Duration::from_millis(200);
                    let status = loop {
                        match exited(&mut child) {
                            None if Instant::now() < until => {
                                thread::sleep(Duration::from_millis(2))
                            }
                            status => break status,
                        }
                    };
                    break (
                        "exited",
                        Some(status.unwrap_or_else(|| "child stdout closed".into())),
                    );
                }
                Some(Message::Stop) | None => {}
            }
            if spec.program
                && let Some(status) = exited(&mut child)
            {
                break ("exited", Some(status));
            }
            if spec
                .alive_within
                .is_some_and(|deadline| last_alive.elapsed() >= deadline)
            {
                break ("silent", Some("child liveness deadline elapsed".into()));
            }
        };
        control.wake.lock().unwrap().take();
        control.stdin.lock().unwrap().take();
        let _ = child.kill();
        let exit = child.wait();
        let error = if !spec.program && reason == "exited" {
            Some(format!("source exited: {exit:?}"))
        } else {
            error
        };
        // Disconnect before joining, including a child flooding the channel.
        drop(lines);
        let _ = reader.join();
        if control.stopped.load(Ordering::SeqCst) {
            break;
        }
        if started.elapsed() >= Duration::from_secs(60) {
            delay = Duration::from_secs(1);
        }
        emit(Event {
            state: "restarting",
            pid: None,
            restarts: attempts,
            backoff_ms: delay.as_millis() as u64,
            error,
            reason: Some(reason),
        });
        attempts += 1;
        control.restarts.store(attempts, Ordering::SeqCst);
        wait_backoff(delay, &control.stopped);
        delay = (delay * 2).min(Duration::from_secs(60));
    }
}
fn wait_backoff(delay: Duration, stopped: &AtomicBool) {
    let until = Instant::now() + delay;
    while !stopped.load(Ordering::SeqCst) && Instant::now() < until {
        thread::sleep(
            Duration::from_millis(20).min(until.saturating_duration_since(Instant::now())),
        );
    }
}
