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
struct Control {
    stopped: AtomicBool,
    stdin: Mutex<Option<ChildStdin>>,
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
        {
            let _requested = control.requested.lock().unwrap();
            let stdin = child.stdin.take();
            if !control.stopped.load(Ordering::SeqCst) {
                *control.stdin.lock().unwrap() = stdin;
            }
        }
        let started = Instant::now();
        let mut last_alive = started;
        let (lines_tx, lines) = mpsc::sync_channel(16);
        let stdout = child.stdout.take().expect("piped stdout");
        let reader = thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            loop {
                let mut line = String::new();
                match reader.read_line(&mut line) {
                    Ok(0) => break,
                    Ok(_) => {
                        if lines_tx.send(Ok(line)).is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        let _ = lines_tx.send(Err(e.to_string()));
                        break;
                    }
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
        let (reason, error) = loop {
            if control.stopped.load(Ordering::SeqCst) {
                let requested = control.requested.lock().unwrap().unwrap();
                if requested.elapsed() >= spec.grace {
                    let _ = child.kill();
                }
                match child.try_wait() {
                    Ok(Some(_)) | Err(_) => break ("exited", None),
                    _ => {
                        thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                }
            }
            match if spec.program {
                child.try_wait()
            } else {
                Ok(None)
            } {
                Ok(Some(status)) => break ("exited", Some(format!("child exited: {status}"))),
                Err(e) => break ("exited", Some(e.to_string())),
                _ => {}
            }
            match lines.recv_timeout(Duration::from_millis(10)) {
                Ok(Ok(line)) => {
                    let expected = if spec.program {
                        json!({"alive":{}})
                    } else {
                        json!({"wake":{}})
                    };
                    if serde_json::from_str::<Value>(&line).ok() != Some(expected) {
                        break (
                            "violation",
                            Some(format!(
                                "{} protocol violation: {}",
                                if spec.program { "program" } else { "source" },
                                line.trim().chars().take(200).collect::<String>()
                            )),
                        );
                    }
                    last_alive = Instant::now();
                    if !spec.program {
                        (spec.wake)();
                    }
                }
                Ok(Err(e)) => {
                    break (
                        "violation",
                        Some(format!(
                            "{} stdout read failed: {e}",
                            if spec.program { "program" } else { "source" }
                        )),
                    );
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    break ("exited", Some("child stdout closed".into()));
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
            if spec
                .alive_within
                .is_some_and(|deadline| last_alive.elapsed() >= deadline)
            {
                break ("silent", Some("child liveness deadline elapsed".into()));
            }
        };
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
