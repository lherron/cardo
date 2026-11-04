//! Long-lived source watcher processes. A watcher sends wake hints only;
//! its stderr is inherited by the host and never enters the protocol.

use crate::worker::WorkerConfiguration;
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

#[derive(Clone, Debug)]
pub struct SourceEvent {
    pub state: &'static str,
    pub restarts: u64,
    pub pid: Option<u32>,
    pub backoff_ms: u64,
    pub error: Option<String>,
    pub violation: bool,
}

/// Owns one supervisor thread and all children it starts. Stop and Drop both
/// kill and reap the current child before returning.
pub struct SourceProcess {
    stopped: Arc<AtomicBool>,
    pid: Arc<AtomicU32>,
    events: Receiver<SourceEvent>,
    thread: Option<JoinHandle<()>>,
}

struct Supervision {
    worker: WorkerConfiguration,
    entry: String,
    config: Value,
    initial_restarts: u64,
    wake: Arc<dyn Fn() + Send + Sync>,
    updated: Arc<dyn Fn() + Send + Sync>,
    sender: Sender<SourceEvent>,
    stopped: Arc<AtomicBool>,
    pid: Arc<AtomicU32>,
}

impl SourceProcess {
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

    /// Like `start`, also notifying after each queued status update. The
    /// callback carries no ingest hint: failures and restarts must be
    /// observable without asking the binding to run again.
    pub fn start_notifying(
        worker: WorkerConfiguration,
        entry: String,
        config: Value,
        initial_restarts: u64,
        wake: Arc<dyn Fn() + Send + Sync>,
        updated: Arc<dyn Fn() + Send + Sync>,
    ) -> Self {
        let stopped = Arc::new(AtomicBool::new(false));
        let pid = Arc::new(AtomicU32::new(0));
        let (sender, events) = mpsc::channel();
        let stop = stopped.clone();
        let live_pid = pid.clone();
        let thread = thread::spawn(move || {
            supervise(Supervision {
                worker,
                entry,
                config,
                initial_restarts,
                wake,
                updated,
                sender,
                stopped: stop,
                pid: live_pid,
            })
        });
        Self {
            stopped,
            pid,
            events,
            thread: Some(thread),
        }
    }

    pub fn updates(&self) -> impl Iterator<Item = SourceEvent> + '_ {
        self.events.try_iter()
    }

    pub fn stop(&mut self) {
        self.stopped.store(true, Ordering::SeqCst);
        let pid = self.pid.load(Ordering::SeqCst);
        if pid != 0 {
            let _ = crate::worker::WorkerAbort { pid }.kill();
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for SourceProcess {
    fn drop(&mut self) {
        self.stop();
    }
}

fn supervise(
    Supervision {
        worker,
        entry,
        config,
        initial_restarts,
        wake,
        updated,
        sender,
        stopped,
        pid,
    }: Supervision,
) {
    let mut attempts = initial_restarts;
    let mut delay = Duration::from_secs(1);
    while !stopped.load(Ordering::SeqCst) {
        let mut child = match spawn(&worker, &entry, &config) {
            Ok(child) => child,
            Err(error) => {
                let _ = sender.send(SourceEvent {
                    state: "restarting",
                    restarts: attempts,
                    pid: None,
                    backoff_ms: delay.as_millis() as u64,
                    error: Some(error),
                    violation: false,
                });
                updated();
                attempts += 1;
                wait_backoff(delay, &stopped);
                delay = (delay * 2).min(Duration::from_secs(60));
                continue;
            }
        };
        let child_pid = child.id();
        pid.store(child_pid, Ordering::SeqCst);
        if stopped.load(Ordering::SeqCst) {
            let _ = child.kill();
            let _ = child.wait();
            pid.store(0, Ordering::SeqCst);
            break;
        }
        let started = Instant::now();
        let restarts = attempts;
        let _ = sender.send(SourceEvent {
            state: "running",
            restarts,
            pid: Some(child_pid),
            backoff_ms: 0,
            error: None,
            violation: false,
        });
        updated();
        wake();
        let mut stdout = BufReader::new(child.stdout.take().expect("piped source stdout"));
        let mut line = String::new();
        let mut violation = None;
        loop {
            line.clear();
            match stdout.read_line(&mut line) {
                Ok(0) => break,
                Ok(_) => {
                    if serde_json::from_str::<Value>(&line).ok() == Some(json!({"wake": {}})) {
                        wake();
                    } else {
                        violation = Some(format!(
                            "source protocol violation: {}",
                            line.trim().chars().take(200).collect::<String>()
                        ));
                        break;
                    }
                }
                Err(error) => {
                    violation = Some(format!("source stdout read failed: {error}"));
                    break;
                }
            }
        }
        let _ = child.kill();
        let exit = child.wait();
        pid.store(0, Ordering::SeqCst);
        if stopped.load(Ordering::SeqCst) {
            break;
        }
        if started.elapsed() >= Duration::from_secs(60) {
            delay = Duration::from_secs(1);
        }
        let error = violation
            .clone()
            .unwrap_or_else(|| format!("source exited: {exit:?}"));
        let _ = sender.send(SourceEvent {
            state: "restarting",
            restarts,
            pid: None,
            backoff_ms: delay.as_millis() as u64,
            error: Some(error),
            violation: violation.is_some(),
        });
        updated();
        attempts += 1;
        wait_backoff(delay, &stopped);
        delay = (delay * 2).min(Duration::from_secs(60));
    }
}

fn spawn(worker: &WorkerConfiguration, entry: &str, config: &Value) -> Result<Child, String> {
    let mut child = worker
        .command_for(entry)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .map_err(|error| format!("source start failed: {error}"))?;
    let line = serde_json::to_string(config).map_err(|error| error.to_string())?;
    // Keep stdin open. The source exits when it sees EOF after host death.
    if let Err(error) = writeln!(child.stdin.as_mut().expect("piped source stdin"), "{line}") {
        let _ = child.kill();
        let _ = child.wait();
        return Err(format!("source config write failed: {error}"));
    }
    Ok(child)
}

fn wait_backoff(delay: Duration, stopped: &AtomicBool) {
    let until = Instant::now() + delay;
    while !stopped.load(Ordering::SeqCst) && Instant::now() < until {
        thread::sleep(
            Duration::from_millis(20).min(until.saturating_duration_since(Instant::now())),
        );
    }
}
