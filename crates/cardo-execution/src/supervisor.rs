//! Shared child lifecycle for sources and programs.
use crate::program::{CallError, CallOutcome, ContributionError, Contributions, ProgramCaller};
use crate::worker::{WorkerConfiguration, kill};
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::process::{Child, ChildStdin, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime};

pub(crate) type ConfigFactory = Arc<dyn Fn(u64) -> Result<Value, String> + Send + Sync>;
pub(crate) type Observer = Box<dyn Fn(&Event) + Send + Sync>;
pub(crate) type SpawnScope = Box<dyn Fn(&mut Value) -> Box<dyn Send> + Send + Sync>;

/// A change in a supervised child's process.
#[derive(Clone, Debug)]
pub struct Event {
    /// `running`, `restarting`, `stopped`, or `refused`, after which it is not
    /// restarted.
    pub state: &'static str,
    /// The running child; `None` in every other state.
    pub pid: Option<u32>,
    /// The restart count when the event happened.
    pub restarts: u64,
    /// The wait before the next start, in milliseconds; zero unless restarting.
    pub backoff_ms: u64,
    /// A description of why the child ended or did not start, when there is one.
    pub error: Option<String>,
    /// Why the child is not running: `exited`, `violation`, `silent`, `call_timeout`,
    /// `start_failed` or `containment_unavailable`. `None` while running.
    pub reason: Option<&'static str>,
    /// When the child this event is about started; `None` if it never did.
    pub started_at: Option<SystemTime>,
    /// How the child ended. Set only for a program whose child had started.
    pub exit: Option<ChildExit>,
    /// The error object behind a `refused` state.
    pub refusal: Option<Value>,
}

/// How one program child ended.
#[derive(Clone, Debug)]
pub struct ChildExit {
    /// The child's pid.
    pub pid: u32,
    /// Its exit code; `None` when a signal ended it.
    pub status: Option<i32>,
    /// The signal that ended it; `None` when it exited.
    pub signal: Option<i32>,
    /// The last line of its stderr, from at most the last 2048 bytes.
    pub stderr_tail: String,
    /// When the supervisor recorded the exit.
    pub at: SystemTime,
    /// The deadline it missed, in milliseconds, if a missed one is why it was killed.
    pub deadline_ms: Option<u64>,
}
pub(crate) struct Spec {
    pub worker: WorkerConfiguration,
    pub entry: String,
    pub config: ConfigFactory,
    pub scope: Option<SpawnScope>,
    pub observe: Option<Observer>,
    pub cwd: Option<std::path::PathBuf>,
    pub initial_restarts: u64,
    pub program: bool,
    pub contributions: Option<Contributions>,
    pub alive_within: Option<Duration>,
    pub grace: Duration,
    pub wake: Arc<dyn Fn() + Send + Sync>,
    pub updated: Arc<dyn Fn() + Send + Sync>,
}
/// Events between process exit checks.
enum Message {
    Line(String),
    ReadFailed(String),
    Closed,
    Stop,
    Calls,
}
/// Check the root even when descendants hold the pipe open.
const EXIT_TICK: Duration = Duration::from_secs(1);
/// The same check while a stop waits out its grace period.
const STOP_TICK: Duration = Duration::from_millis(50);
type Done = Box<dyn FnOnce(CallOutcome) + Send>;
struct Call {
    generation: Option<u64>,
    op: String,
    args: Value,
    until: Instant,
    deadline: Duration,
    done: Done,
}
// The writer marks a call before attempting its first write. The
// supervisor can cancel a queued write without racing that attempt.
const UNSENT: u8 = 0;
const SENDING: u8 = 1;
const EXPIRED: u8 = 2;
struct SendCall {
    line: String,
    until: Instant,
    state: Arc<AtomicU8>,
}

#[derive(Default)]
struct Calls {
    generation: Option<u64>,
    queued: VecDeque<Call>,
}
fn unavailable(call: Call) {
    let error = CallError::Unavailable;
    (call.done)(Err(error));
}
fn reject_calls(control: &Control) {
    let queued = std::mem::take(&mut control.calls.lock().unwrap().queued);
    for call in queued {
        unavailable(call);
    }
}
pub(crate) struct Control {
    stopped: AtomicBool,
    finished: AtomicBool,
    shutdown: AtomicBool,
    calls: Mutex<Calls>,
    writer: Mutex<Option<mpsc::Sender<SendCall>>>,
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
    program: bool,
}
impl Supervisor {
    pub fn start(spec: Spec) -> Self {
        let control = Arc::new(Control {
            stopped: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            shutdown: AtomicBool::new(false),
            calls: Mutex::new(Calls::default()),
            writer: Mutex::new(None),
            stdin: Mutex::new(None),
            wake: Mutex::new(None),
            requested: Mutex::new(None),
            restarts: AtomicU64::new(spec.initial_restarts),
        });
        let (sender, events) = mpsc::channel();
        let live = control.clone();
        let program = spec.program;
        let thread = thread::spawn(move || {
            supervise(spec, live.clone(), sender);
            live.finished.store(true, Ordering::SeqCst);
            // Keep the program's supervisor available to answer calls made
            // after stop, on this same thread. Drop closes this last door.
            if program {
                while !live.shutdown.load(Ordering::SeqCst) {
                    reject_calls(&live);
                    thread::park();
                }
                reject_calls(&live);
            }
        });
        Self {
            control,
            events,
            thread: Some(thread),
            program,
        }
    }
    pub fn caller(&self) -> ProgramCaller {
        ProgramCaller {
            control: self.control.clone(),
            thread: self
                .thread
                .as_ref()
                .expect("supervisor thread")
                .thread()
                .clone(),
        }
    }
    pub fn call(&self, op: String, args: Value, deadline: Duration, done: Done) {
        self.caller().call(op, args, deadline, done);
    }
    pub fn request_stop(&self) {
        // Serialize the stop instant and stdin ownership with spawn publication.
        let mut requested = self.control.requested.lock().unwrap();
        if requested.is_none() {
            *requested = Some(Instant::now());
        }
        self.control.stopped.store(true, Ordering::SeqCst);
        self.control.calls.lock().unwrap().generation = None;
        self.control.writer.lock().unwrap().take();
        self.control.stdin.lock().unwrap().take();
        // A full queue needs no wake: the thread is draining it and rereads
        // `stopped` after every message.
        if let Some(wake) = self.control.wake.lock().unwrap().take() {
            let _ = wake.try_send(Message::Stop);
        }
    }
    pub fn stop(&mut self) {
        self.request_stop();
        if self.program {
            while !self.control.finished.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(2));
            }
        } else if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
    pub fn restarts(&self) -> u64 {
        self.control.restarts.load(Ordering::SeqCst)
    }
}
impl ProgramCaller {
    /// Queues a call, as [`ProgramProcess::call`](crate::program::ProgramProcess::call)
    /// does. Once the program's handle has been dropped, `done` is answered
    /// `Unavailable` on this thread before this returns.
    pub fn call(
        &self,
        op: impl Into<String>,
        args: Value,
        deadline: Duration,
        done: impl FnOnce(CallOutcome) + Send + 'static,
    ) {
        let until = Instant::now() + deadline;
        let mut calls = self.control.calls.lock().unwrap();
        if self.control.shutdown.load(Ordering::SeqCst) {
            drop(calls);
            done(Err(CallError::Unavailable));
            return;
        }
        let generation = calls.generation;
        calls.queued.push_back(Call {
            generation,
            op: op.into(),
            args,
            until,
            deadline,
            done: Box::new(done),
        });
        drop(calls);
        if let Some(wake) = self.control.wake.lock().unwrap().as_ref() {
            let _ = wake.try_send(Message::Calls);
        }
        self.thread.unpark();
    }
}

impl Drop for Supervisor {
    fn drop(&mut self) {
        self.stop();
        self.control.shutdown.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            thread.thread().unpark();
            let _ = thread.join();
        }
    }
}

type StderrReader = JoinHandle<String>;

fn spawn(spec: &Spec, config: &Value) -> io::Result<(Child, Option<StderrReader>)> {
    let label = if spec.program { "program" } else { "source" };
    let line = serde_json::to_string(config)?;
    let module = if spec.program {
        &spec.worker.module
    } else {
        &spec.entry
    };
    // Windows refuses to rename a running process's working directory or any
    // parent of it, so a child started there would block replacing its module.
    // It keeps the host's directory instead, and -P keeps that directory out
    // of sys.path.
    let mut command = match &spec.cwd {
        Some(_) if cfg!(windows) => spec.worker.command_with(&["-P"], module),
        Some(cwd) => {
            let mut command = spec.worker.command_for(module);
            command.current_dir(cwd);
            command
        }
        None => spec.worker.command_for(module),
    };
    if spec.program {
        command
            .arg(&spec.entry)
            .arg("--grace-ms")
            .arg(spec.grace.as_millis().to_string());
    }
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(if spec.program {
            Stdio::piped()
        } else {
            Stdio::inherit()
        });
    let mut child = crate::command::spawn(&mut command).map_err(|error| {
        if crate::command::containment_failed(&error) {
            error
        } else {
            io::Error::other(format!("{label} start failed: {error}"))
        }
    })?;
    let stderr = child
        .stderr
        .take()
        .map(|stderr| thread::spawn(move || stderr_tail(stderr)));
    if let Err(error) = writeln!(child.stdin.as_mut().expect("piped stdin"), "{line}") {
        kill(child.id());
        let _ = child.wait();
        if let Some(stderr) = stderr {
            let _ = stderr.join();
        }
        return Err(io::Error::other(format!(
            "{label} config write failed: {error}"
        )));
    }
    Ok((child, stderr))
}

fn stderr_tail(mut pipe: impl Read) -> String {
    const LIMIT: usize = 2048;
    let mut tail = VecDeque::with_capacity(LIMIT);
    let mut buffer = [0; LIMIT];
    while let Ok(size) = pipe.read(&mut buffer) {
        if size == 0 {
            break;
        }
        let bytes = &buffer[..size];
        let _ = std::io::stderr().write_all(bytes);
        tail.drain(..(tail.len() + size).saturating_sub(LIMIT));
        tail.extend(bytes);
    }
    let mut tail = Vec::from(tail);
    if tail.last() == Some(&b'\n') {
        tail.pop();
    }
    let line = tail
        .rsplit(|byte| *byte == b'\n')
        .next()
        .unwrap_or_default();
    String::from_utf8_lossy(line).trim_end_matches('\r').into()
}

fn supervise(spec: Spec, control: Arc<Control>, sender: mpsc::Sender<Event>) {
    let mut attempts = spec.initial_restarts;
    let mut delay = Duration::from_secs(1);
    let emit = |event: Event| {
        if let Some(observe) = &spec.observe {
            observe(&event);
        }
        let _ = sender.send(event);
        (spec.updated)();
    };
    while !control.stopped.load(Ordering::SeqCst) {
        reject_calls(&control);
        // No previous child exists here: all paths below reap before returning.
        let result = (spec.config)(attempts)
            .map_err(io::Error::other)
            .and_then(|mut config| {
                if spec.program && !config.is_object() {
                    return Err(io::Error::other("program config must be an object"));
                }
                if control.stopped.load(Ordering::SeqCst) {
                    return Err(io::Error::other("stopped"));
                }
                let scope = spec.scope.as_ref().map(|scope| scope(&mut config));
                spawn(&spec, &config).map(|child| (child, scope))
            });
        let ((mut child, stderr), scope) = match result {
            Ok(started) => started,
            Err(error) => {
                if control.stopped.load(Ordering::SeqCst) {
                    break;
                }
                if crate::command::containment_failed(&error) {
                    let error = error.to_string();
                    emit(Event {
                        state: "refused",
                        pid: None,
                        restarts: attempts,
                        backoff_ms: 0,
                        error: Some(error.clone()),
                        reason: Some("containment_unavailable"),
                        started_at: None,
                        exit: None,
                        refusal: Some(json!({"code":"containment_unavailable","message":error})),
                    });
                    return;
                }
                emit(Event {
                    state: "restarting",
                    restarts: attempts,
                    pid: None,
                    backoff_ms: delay.as_millis() as u64,
                    error: Some(error.to_string()),
                    reason: Some("start_failed"),
                    started_at: None,
                    exit: None,
                    refusal: None,
                });
                attempts += 1;
                control.restarts.store(attempts, Ordering::SeqCst);
                wait_backoff(delay, &control);
                delay = (delay * 2).min(Duration::from_secs(60));
                continue;
            }
        };
        let (lines_tx, lines) = mpsc::sync_channel(16);
        let mut writer = None;
        {
            let _requested = control.requested.lock().unwrap();
            let stdin = child.stdin.take();
            if !control.stopped.load(Ordering::SeqCst) {
                if spec.program {
                    let (tx, rx) = mpsc::channel::<SendCall>();
                    *control.writer.lock().unwrap() = Some(tx);
                    control.calls.lock().unwrap().generation =
                        spec.contributions.is_none().then_some(attempts);
                    // The writer alone owns stdin. A blocked write holds no
                    // supervisor lock, so stop and deadline teardown can kill
                    // the child, freeing the writer before it is joined.
                    let live = control.clone();
                    writer = Some(thread::spawn(move || {
                        let mut stdin = stdin.expect("piped stdin");
                        while let Ok(call) = rx.recv() {
                            if live.stopped.load(Ordering::SeqCst) {
                                break;
                            }
                            if Instant::now() < call.until
                                && call
                                    .state
                                    .compare_exchange(
                                        UNSENT,
                                        SENDING,
                                        Ordering::SeqCst,
                                        Ordering::SeqCst,
                                    )
                                    .is_ok()
                                && stdin.write_all(call.line.as_bytes()).is_err()
                            {
                                break;
                            }
                        }
                    }));
                } else {
                    *control.stdin.lock().unwrap() = stdin;
                }
                *control.wake.lock().unwrap() = Some(lines_tx.clone());
            }
        }
        let started = Instant::now();
        let started_at = std::time::SystemTime::now();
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
        if (!spec.program || spec.contributions.is_none())
            && !control.stopped.load(Ordering::SeqCst)
        {
            emit(Event {
                state: "running",
                pid: Some(child.id()),
                restarts: attempts,
                backoff_ms: 0,
                error: None,
                reason: None,
                started_at: Some(started_at),
                exit: None,
                refusal: None,
            });
            (spec.wake)();
        }
        let label = if spec.program { "program" } else { "source" };
        let exited = |child: &mut Child| match child.try_wait() {
            Ok(Some(status)) => Some(format!("child exited: {status}")),
            Err(e) => Some(e.to_string()),
            Ok(None) => None,
        };
        let mut pending: BTreeMap<u64, (Call, Arc<AtomicU8>)> = BTreeMap::new();
        let mut next_id = 0u64;
        let mut declared = false;
        let mut refusal = None;
        let mut deadline_ms = None;
        let (reason, error) = loop {
            let queued = std::mem::take(&mut control.calls.lock().unwrap().queued);
            for call in queued {
                if call.generation != Some(attempts) || control.stopped.load(Ordering::SeqCst) {
                    unavailable(call);
                    continue;
                }
                next_id += 1;
                let line = format!("{}\n", json!({"id":next_id,"op":call.op,"args":call.args}));
                let state = Arc::new(AtomicU8::new(UNSENT));
                let sent = control
                    .writer
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|writer| {
                        writer
                            .send(SendCall {
                                line,
                                until: call.until,
                                state: state.clone(),
                            })
                            .is_ok()
                    });
                if sent {
                    pending.insert(next_id, (call, state));
                } else {
                    unavailable(call);
                }
            }
            let now = Instant::now();
            let expired: Vec<_> = pending
                .iter()
                .filter(|(_, (call, _))| now >= call.until)
                .map(|(id, _)| *id)
                .collect();
            if !expired.is_empty() && !control.stopped.load(Ordering::SeqCst) {
                let mut timed_out = false;
                for id in expired {
                    let (call, state) = pending.remove(&id).unwrap();
                    if state.swap(EXPIRED, Ordering::SeqCst) == SENDING {
                        deadline_ms.get_or_insert(call.deadline.as_millis() as u64);
                        (call.done)(Err(CallError::Timeout));
                        timed_out = true;
                    } else {
                        unavailable(call);
                    }
                }
                if timed_out {
                    break ("call_timeout", Some("child call deadline elapsed".into()));
                }
            }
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
            // A descendant can keep stdout open after the root exits.
            let message = {
                let mut wait = spec.alive_within.map_or(EXIT_TICK, |deadline| {
                    deadline.saturating_sub(last_alive.elapsed()).min(EXIT_TICK)
                });
                if let Some(until) = pending.values().map(|(call, _)| call.until).min() {
                    wait = wait.min(until.saturating_duration_since(Instant::now()));
                }
                match lines.recv_timeout(wait) {
                    Ok(message) => Some(message),
                    Err(mpsc::RecvTimeoutError::Timeout) => None,
                    Err(mpsc::RecvTimeoutError::Disconnected) => Some(Message::Closed),
                }
            };
            match message {
                Some(Message::Line(line)) => {
                    let expected = if spec.program {
                        json!({"alive":{}})
                    } else {
                        json!({"wake":{}})
                    };
                    let value = serde_json::from_str::<Value>(&line).ok();
                    if spec.scope.is_some()
                        && !declared
                        && let Some(violations) =
                            value.as_ref().and_then(|v| v["violations"].as_array())
                        && let Some(first) = violations.first()
                    {
                        let code = first["rule"].as_str().unwrap_or("definition_mismatch");
                        let message = first["message"].as_str().unwrap_or(code);
                        let violations: Vec<_> = violations.iter().map(|v| json!({
                            "path": v["path"].as_str().unwrap_or(&spec.entry),
                            "rule": v["rule"].as_str().unwrap_or(code),
                            "message": v["message"].as_str().unwrap_or(message),
                            "fix": v["fix"].as_str().unwrap_or("fix the program declaration")
                        })).collect();
                        refusal = Some(
                            json!({"code": code, "message": message, "violations": violations}),
                        );
                        break ("violation", Some(message.into()));
                    }
                    if spec.program
                        && !declared
                        && let Some(operations) = value.as_ref().and_then(|v| v.get("operations"))
                        && operations.is_array()
                    {
                        // Once published, a request may arrive on the registry
                        // event before this callback returns. Queue it for this
                        // incarnation; the shell already has its handlers.
                        control.calls.lock().unwrap().generation = Some(attempts);
                        if let Some(contribute) = &spec.contributions {
                            let caller = ProgramCaller {
                                control: control.clone(),
                                thread: thread::current(),
                            };
                            match contribute(operations.clone(), caller) {
                                Err(ContributionError::Refused(error)) => {
                                    let message = error["message"].as_str().map(str::to_owned);
                                    refusal = Some(error);
                                    break ("violation", message);
                                }
                                Err(ContributionError::Unavailable(message)) => {
                                    break ("violation", Some(message));
                                }
                                Ok(()) => {}
                            }
                        }
                        declared = true;
                        control.calls.lock().unwrap().generation = Some(attempts);
                        if spec.contributions.is_some() {
                            emit(Event {
                                state: "running",
                                pid: Some(child.id()),
                                restarts: attempts,
                                backoff_ms: 0,
                                error: None,
                                reason: None,
                                started_at: Some(started_at),
                                exit: None,
                                refusal: None,
                            });
                        }
                        (spec.wake)();
                    } else if spec.program
                        && value.as_ref() != Some(&expected)
                        && let Some(reply) = value.as_ref()
                        && let Some(id) = reply.get("id").and_then(Value::as_u64)
                        && pending.contains_key(&id)
                        && let Some(outcome) = reply_outcome(reply)
                    {
                        let (call, _) = pending.remove(&id).unwrap();
                        // A line dequeued after its deadline is still late.
                        if Instant::now() >= call.until {
                            deadline_ms = Some(call.deadline.as_millis() as u64);
                            (call.done)(Err(CallError::Timeout));
                            break ("call_timeout", Some("child call deadline elapsed".into()));
                        }
                        (call.done)(outcome);
                    } else if value != Some(expected) {
                        break (
                            "violation",
                            Some(format!(
                                "{label} protocol violation: {}",
                                if spec.scope.is_some() {
                                    "unexpected child message".into()
                                } else {
                                    line.trim().chars().take(200).collect::<String>()
                                }
                            )),
                        );
                    } else {
                        last_alive = Instant::now();
                        if !spec.program {
                            (spec.wake)();
                        }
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
                Some(Message::Stop | Message::Calls) | None => {}
            }
            if let Some(status) = exited(&mut child) {
                break ("exited", Some(status));
            }
            if spec
                .alive_within
                .is_some_and(|deadline| last_alive.elapsed() >= deadline)
            {
                deadline_ms = spec
                    .alive_within
                    .map(|deadline| deadline.as_millis() as u64);
                break ("silent", Some("child liveness deadline elapsed".into()));
            }
        };
        control.calls.lock().unwrap().generation = None;
        control.writer.lock().unwrap().take();
        for (_, (call, state)) in pending {
            if state.swap(EXPIRED, Ordering::SeqCst) == SENDING {
                (call.done)(Err(CallError::Interrupted));
            } else {
                unavailable(call);
            }
        }
        reject_calls(&control);
        control.wake.lock().unwrap().take();
        control.stdin.lock().unwrap().take();
        kill(child.id());
        let exit = child.wait();
        drop(scope);
        if let Some(writer) = writer {
            let _ = writer.join();
        }
        let error = if !spec.program && reason == "exited" {
            Some(format!("source exited: {exit:?}"))
        } else {
            error
        };
        // Disconnect before joining, including a child flooding the channel.
        drop(lines);
        let _ = reader.join();
        let stopped = control.stopped.load(Ordering::SeqCst);
        if stopped && !spec.program {
            break;
        }
        if started.elapsed() >= Duration::from_secs(60) {
            delay = Duration::from_secs(1);
        }
        let refused = refusal.is_some();
        let parts = exit
            .as_ref()
            .map(crate::command::exit_parts)
            .unwrap_or_default();
        let exit = spec.program.then(|| ChildExit {
            pid: child.id(),
            status: parts.0,
            signal: parts.1,
            stderr_tail: stderr
                .and_then(|reader| reader.join().ok())
                .unwrap_or_default(),
            at: SystemTime::now(),
            deadline_ms,
        });
        emit(Event {
            state: if refused {
                "refused"
            } else if stopped {
                "stopped"
            } else {
                "restarting"
            },
            pid: None,
            restarts: attempts,
            backoff_ms: if refused || stopped {
                0
            } else {
                delay.as_millis() as u64
            },
            error,
            reason: Some(reason),
            started_at: Some(started_at),
            exit,
            refusal,
        });
        if refused || stopped {
            break;
        }
        attempts += 1;
        control.restarts.store(attempts, Ordering::SeqCst);
        wait_backoff(delay, &control);
        delay = (delay * 2).min(Duration::from_secs(60));
    }
}
fn reply_outcome(reply: &Value) -> Option<CallOutcome> {
    match reply.get("ok")?.as_bool()? {
        true => Some(Ok(reply.get("result")?.clone())),
        false => Some(Err(CallError::Handler(
            reply
                .get("error")
                .filter(|error| error.is_object())?
                .clone(),
        ))),
    }
}
fn wait_backoff(delay: Duration, control: &Control) {
    let until = Instant::now() + delay;
    while !control.stopped.load(Ordering::SeqCst) && Instant::now() < until {
        reject_calls(control);
        thread::sleep(
            Duration::from_millis(20).min(until.saturating_duration_since(Instant::now())),
        );
    }
}
