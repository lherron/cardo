//! The request-and-response worker: one child process, one call at a time.
//!
//! * The child is replaceable. A callback that hangs is a hung child, which can
//!   be killed and replaced, and a new interpreter starts with no old state.
//! * Calls are correlated. Every request carries an id, and an answer with any
//!   other id fences the stream, so that one request never receives another's
//!   result.
//! * The fence: once the stream cannot be trusted, every call is refused until
//!   the worker is replaced.
//! * A bounded call has a deadline, and passing it kills the child, so a
//!   provider that never answers cannot hold the caller's thread.
//!
//! The host chooses the executable, module and `PYTHONPATH`, in a
//! [`WorkerConfiguration`]; there is no default. The domain chooses the
//! operations it sends through [`WorkerBackend::call`].
//!
//! A separate process contains failures. It is not a security sandbox.

use std::io::{BufRead, BufReader, Write};
#[cfg(unix)]
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::error::{ExecutionError, codes};

/// How a batch crosses the boundary. `Native` is only meaningful for an
/// in-process adapter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    /// Values converted directly. No serialization.
    Native,
    /// A JSON string in and out. The worker's only option.
    Json,
}

impl Transport {
    /// The name on the wire: `native` or `json`.
    pub fn as_str(self) -> &'static str {
        match self {
            Transport::Native => "native",
            Transport::Json => "json",
        }
    }

    /// Reads a wire name; any other is refused `invalid_argument`.
    pub fn parse(text: &str) -> Result<Self, ExecutionError> {
        match text {
            "native" => Ok(Transport::Native),
            "json" => Ok(Transport::Json),
            other => Err(ExecutionError::with_details(
                codes::INVALID_ARGUMENT,
                format!("unknown transport {other:?}"),
                json!({ "known": ["native", "json"] }),
            )),
        }
    }
}

/// Bytes actually serialized for one call. Zero on an in-process native path,
/// since nothing is serialized there.
#[derive(Debug, Clone, Copy, Default)]
pub struct TransferBytes {
    /// Bytes of the request line, its newline included.
    pub request_bytes: usize,
    /// Bytes of the last line read, its newline included.
    pub response_bytes: usize,
}

impl TransferBytes {
    /// Both counts, as a JSON object.
    pub fn to_wire(self) -> Value {
        json!({ "request_bytes": self.request_bytes, "response_bytes": self.response_bytes })
    }
}

/// What activating a cold runtime cost, split so the interpreter start and
/// the extension import are separable.
#[derive(Debug, Clone, Copy, Default)]
pub struct ColdActivation {
    /// Nanoseconds from the spawn to the first answered call.
    pub runtime_ready_ns: u128,
    /// Nanoseconds the activation took.
    pub activate_ns: u128,
}

impl ColdActivation {
    /// Both times and their total, as a JSON object.
    pub fn to_wire(self) -> Value {
        json!({
            "runtime_ready_ns": self.runtime_ready_ns,
            "activate_ns": self.activate_ns,
            "total_ns": self.runtime_ready_ns + self.activate_ns,
        })
    }
}

/// What replacing a worker reset, as the old and new workers reported it.
#[derive(Debug, Clone)]
pub struct ReplacementReport {
    /// How many types the old worker had registered, by its last known count.
    pub registrations_dropped: u64,
    /// Whether a new process was started; false for a backend in this process.
    pub interpreter_process_restarted: bool,
    /// What the old worker said of its state, or why it could not say.
    pub state_before: Value,
    /// What the new worker says of its state.
    pub state_after: Value,
    /// Nanoseconds from stopping the old worker to activating the new one.
    pub elapsed_ns: u128,
}

impl ReplacementReport {
    /// The report as JSON, with import and thread counts set side by side.
    pub fn to_wire(&self) -> Value {
        let import_before = self.state_before.get("extension_import_count").cloned();
        let import_after = self.state_after.get("extension_import_count").cloned();
        let threads_before = self.state_before.get("thread_count").cloned();
        let threads_after = self.state_after.get("thread_count").cloned();
        json!({
            "registrations_dropped": self.registrations_dropped,
            "interpreter_process_restarted": self.interpreter_process_restarted,
            "state_before": self.state_before,
            "state_after": self.state_after,
            "interpreter_state_reset": {
                "extension_import_count_before": import_before,
                "extension_import_count_after": import_after,
                "thread_count_before": threads_before,
                "thread_count_after": threads_after,
            },
            "elapsed_ns": self.elapsed_ns,
        })
    }
}

/// Paths a product can hand to a worker of its own. Nothing in this crate reads
/// them, and there are no defaults.
#[derive(Clone, Debug)]
pub struct RuntimeResources {
    /// The worker's executable.
    pub worker_executable: String,
    /// Where the worker finds providers.
    pub provider_paths: Vec<String>,
    /// A profile file of the product's, if it has one.
    pub profile_path: Option<String>,
    /// Where the worker finds other resources.
    pub resource_paths: Vec<String>,
    /// The directory the worker works in.
    pub work_dir: String,
}

/// How to launch a Python child: `<executable> -m <module>`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerConfiguration {
    /// The Python interpreter.
    pub executable: String,
    /// The dotted name of the module to run.
    pub module: String,
    /// The child's `PYTHONPATH`, already joined for this platform.
    pub python_path: String,
}

impl WorkerConfiguration {
    /// A command that runs `module` with this interpreter and path, in a process
    /// group of its own on Unix.
    pub fn command_for(&self, module: &str) -> Command {
        self.command_with(&[], module)
    }

    /// `command_for` with interpreter flags, which precede `-m`.
    pub(crate) fn command_with(&self, flags: &[&str], module: &str) -> Command {
        let mut command = component_command(&self.executable);
        command
            .args(flags)
            .args(["-m", module])
            .env("PYTHONPATH", &self.python_path)
            .env("PYTHONUNBUFFERED", "1");
        #[cfg(unix)]
        command.process_group(0);
        #[cfg(windows)]
        command.env("PYTHONIOENCODING", "utf-8");
        command
    }
}

/// What a domain does its work through: a worker process, or something in this
/// process that answers the same calls.
pub trait WorkerBackend: Send {
    /// The adapter label reported on the wire, e.g. `worker`.
    fn label(&self) -> &'static str;

    /// Sends one operation and waits for its answer. The meaning of `op` and `args`
    /// is between the domain and the worker.
    fn call(&mut self, op: &str, args: Value) -> Result<Value, ExecutionError>;

    /// One call with a deadline, after which the worker is killed. The default
    /// ignores the deadline, because a backend in this process cannot be killed.
    fn call_bounded(
        &mut self,
        op: &str,
        args: Value,
        _deadline: Duration,
    ) -> Result<Value, ExecutionError> {
        self.call(op, args)
    }

    /// The pid of a worker that can be killed from outside a stuck call, which
    /// also leads its process group. `None` for a backend in this process.
    fn abort_pid(&self) -> Option<u32>;

    /// Replaces the worker, activates `dirs` in the new one, and reports what that
    /// reset.
    fn replace(&mut self, dirs: &[PathBuf]) -> Result<ReplacementReport, ExecutionError>;

    /// Cold activation cost recorded when this runtime was started.
    fn cold_activation(&self) -> ColdActivation;

    /// Bytes serialized for the most recent call.
    fn last_transfer(&self) -> TransferBytes {
        TransferBytes::default()
    }

    /// Stop cleanly. A worker's child process must not outlive the host.
    fn shutdown(&mut self);
}

/// Starts a backend with these provider directories activated, and returns it with
/// the activation's answer. The executor keeps it to start a fresh backend when a
/// replacement fails.
pub type BackendStart = Arc<
    dyn Fn(&[PathBuf]) -> Result<(Box<dyn WorkerBackend>, Value), ExecutionError> + Send + Sync,
>;

/// A handle that can terminate the worker without holding the runtime.
///
/// This is how a stuck call is ended from another thread.
#[derive(Debug, Clone, Copy)]
pub struct WorkerAbort {
    /// The worker's pid. On Unix it is also the id of its process group.
    pub pid: u32,
}

impl WorkerAbort {
    /// Kills the worker and what it started. False when there was nothing to kill.
    pub fn kill(&self) -> bool {
        kill(self.pid)
    }
}

#[cfg(unix)]
pub(crate) fn kill(pid: u32) -> bool {
    use std::ffi::c_int;

    unsafe extern "C" {
        fn killpg(pgrp: c_int, sig: c_int) -> c_int;
    }
    const SIGKILL: c_int = 9;

    // Zero would address the kernel's own group. Only signal a group created
    // by the worker command, which makes the child's pid its group id.
    let Ok(group @ 1..) = c_int::try_from(pid) else {
        return false;
    };
    // SAFETY: killpg takes two integer values and uses no Rust memory.
    unsafe { killpg(group, SIGKILL) == 0 }
}

/// Maps an error object from a worker onto this crate's codes.
///
/// A provider chooses its own codes, so most of them become
/// `extension_callback_failed`. The provider's code, details and traceback are
/// kept under `details`.
pub fn map_backend_error(wire: Value) -> ExecutionError {
    let code = wire
        .get("code")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let message = wire
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or("provider callback failed")
        .to_string();
    let neutral_code = match code.as_str() {
        "extension_contract_violation" => codes::EXTENSION_CONTRACT_VIOLATION,
        "invalid_argument" | "unknown_object_type" => codes::INVALID_ARGUMENT,
        _ => codes::EXTENSION_CALLBACK_FAILED,
    };
    let mut details = json!({
        "extension_code": code,
        "python_type": wire.get("python_type").cloned().unwrap_or(Value::Null),
        "traceback": wire.get("traceback").cloned().unwrap_or(Value::Null),
    });
    if let Some(extra) = wire.get("details") {
        details["extension_details"] = extra.clone();
    }
    ExecutionError::with_details(neutral_code, message, details)
}

/// One worker process: JSON Lines over pipes, correlated and fenced.
///
/// Dropping it kills the worker.
pub struct WorkerRuntime {
    progress: Option<Box<dyn Fn(Value) + Send>>,
    child: Child,
    child_reaped: bool,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    next_id: u64,
    cold: ColdActivation,
    interpreter: String,
    configuration: WorkerConfiguration,
    last_transfer: TransferBytes,
    generation_restarts: u64,
    /// Last known registration count, so replacement can report what it
    /// dropped even when the child is already dead and cannot be asked.
    last_known_types: u64,
    /// Set when the response stream stopped being trustworthy. Once set,
    /// every call is refused until the runtime is replaced. A misaligned
    /// stream must never be read as if it were aligned: that is how a queued
    /// response gets attributed to a later request.
    poisoned: Option<ExecutionError>,
    /// The last call wrote its whole request line; see [`Self::request_sent`].
    request_sent: bool,
}

fn transport_failed(message: impl Into<String>, details: Value) -> ExecutionError {
    ExecutionError::with_details(codes::RUNTIME_TRANSPORT_FAILED, message, details)
}

fn spawn(
    configuration: &WorkerConfiguration,
) -> Result<(Child, ChildStdin, BufReader<ChildStdout>), ExecutionError> {
    let mut child = crate::command::spawn(
        configuration
            .command_for(&configuration.module)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            // stderr is inherited: the worker's diagnostics land on the host's
            // diagnostic channel, never on the protocol channel.
            .stderr(Stdio::inherit()),
    )
    .map_err(|e| {
        if crate::command::containment_failed(&e) {
            return ExecutionError::new("containment_unavailable", e.to_string());
        }
        ExecutionError::with_details(
            codes::RUNTIME_UNAVAILABLE,
            format!(
                "could not start worker interpreter {}",
                configuration.executable
            ),
            json!({ "error": e.to_string(), "pythonpath": configuration.python_path }),
        )
    })?;
    let stdin = child.stdin.take().ok_or_else(|| {
        ExecutionError::new(codes::RUNTIME_UNAVAILABLE, "worker stdin unavailable")
    })?;
    let stdout = child.stdout.take().ok_or_else(|| {
        ExecutionError::new(codes::RUNTIME_UNAVAILABLE, "worker stdout unavailable")
    })?;
    Ok((child, stdin, BufReader::new(stdout)))
}

impl WorkerRuntime {
    /// Starts a worker, waits until it answers, and activates `dirs`. Returns the
    /// worker and the activation's answer.
    pub fn start(
        configuration: &WorkerConfiguration,
        dirs: &[PathBuf],
    ) -> Result<(Self, Value), ExecutionError> {
        Self::start_before(configuration, dirs, None)
    }

    /// As [`start`](Self::start), with one deadline over the whole of it.
    pub fn start_bounded(
        configuration: &WorkerConfiguration,
        dirs: &[PathBuf],
        deadline: Instant,
    ) -> Result<(Self, Value), ExecutionError> {
        Self::start_before(configuration, dirs, Some(deadline))
    }

    fn start_before(
        configuration: &WorkerConfiguration,
        dirs: &[PathBuf],
        deadline: Option<Instant>,
    ) -> Result<(Self, Value), ExecutionError> {
        let ready = Instant::now();
        let (child, stdin, stdout) = spawn(configuration)?;
        let mut runtime = WorkerRuntime {
            progress: None,
            child,
            child_reaped: false,
            stdin,
            stdout,
            next_id: 0,
            cold: ColdActivation::default(),
            interpreter: configuration.executable.clone(),
            configuration: configuration.clone(),
            last_transfer: TransferBytes::default(),
            generation_restarts: 0,
            last_known_types: 0,
            poisoned: None,
            request_sent: false,
        };
        // The interpreter is not "ready" when the process exists; it is ready
        // when it answers. Measure the first answer, not the fork.
        match deadline {
            Some(deadline) => runtime.call_bounded_inner(
                "worker.runtime_info",
                json!({}),
                deadline.saturating_duration_since(Instant::now()),
            )?,
            None => runtime.call("worker.runtime_info", json!({}))?,
        };
        runtime.cold.runtime_ready_ns = ready.elapsed().as_nanos();

        let activating = Instant::now();
        let activated = runtime.activate_before(dirs, deadline)?;
        runtime.cold.activate_ns = activating.elapsed().as_nanos();
        Ok((runtime, activated))
    }

    /// A handle that kills this worker from any thread. It names the present child,
    /// so take a new one after a replacement.
    pub fn abort_handle(&self) -> WorkerAbort {
        WorkerAbort {
            pid: self.child.id(),
        }
    }

    /// The interpreter the worker was started with.
    pub fn interpreter(&self) -> &str {
        &self.interpreter
    }

    /// Fence the transport. Every later call is refused until replacement.
    fn poison(&mut self, error: ExecutionError) -> ExecutionError {
        eprintln!("[cardo-execution] worker transport fenced: {error}");
        self.poisoned = Some(error.clone());
        error
    }

    fn call_inner(&mut self, op: &str, args: Value) -> Result<Value, ExecutionError> {
        self.request_sent = false;
        if let Some(reason) = &self.poisoned {
            return Err(ExecutionError::with_details(
                codes::RUNTIME_TRANSPORT_FAILED,
                "the worker transport is fenced and cannot be trusted",
                json!({
                    "op": op,
                    "fenced_because": reason.to_wire(),
                }),
            ));
        }
        self.next_id += 1;
        let id = format!("w{}", self.next_id);
        let line = serde_json::to_string(&json!({ "id": id, "op": op, "args": args }))
            .map_err(|e| ExecutionError::new(codes::INTERNAL_ERROR, e.to_string()))?;
        let request_bytes = line.len() + 1;

        if let Err(err) = writeln!(self.stdin, "{line}").and_then(|_| self.stdin.flush()) {
            let error = transport_failed(
                "worker stdin write failed",
                json!({ "error": err.to_string() }),
            );
            return Err(self.poison(error));
        }
        self.request_sent = true;

        let parsed = loop {
            let mut response = String::new();
            let read = match self.stdout.read_line(&mut response) {
                Ok(read) => read,
                Err(err) => {
                    let error = transport_failed(
                        "worker stdout read failed",
                        json!({ "error": err.to_string() }),
                    );
                    return Err(self.poison(error));
                }
            };
            if read == 0 {
                let pid = self.child.id();
                let error = transport_failed(
                    "worker exited during a call",
                    json!({ "op": op, "pid": pid }),
                );
                return Err(self.poison(error));
            }
            self.last_transfer = TransferBytes {
                request_bytes,
                response_bytes: response.len(),
            };

            let parsed: Value = match serde_json::from_str(&response) {
                Ok(parsed) => parsed,
                Err(err) => {
                    // A non-protocol line means the stream is no longer aligned.
                    // We cannot prove where the next response begins, so refuse
                    // rather than guess.
                    let error = transport_failed(
                        "the worker wrote a line that is not a protocol response",
                        json!({
                            "error": err.to_string(),
                            "op": op,
                            "expected_id": id,
                            "line_preview": response.chars().take(200).collect::<String>(),
                            "cause": "something in the worker wrote to the protocol channel",
                        }),
                    );
                    return Err(self.poison(error));
                }
            };

            if let Some(value) = parsed.get("progress")
                && parsed.get("id").and_then(Value::as_str) == Some(id.as_str())
                && let Some(progress) = &self.progress
            {
                progress(value.clone());
                continue;
            }
            break parsed;
        };

        // Correlate. Accepting a response without checking its id is what
        // turns one stray line into every later request receiving somebody
        // else's result.
        let answered = parsed.get("id").and_then(Value::as_str);
        if answered != Some(id.as_str()) {
            let error = transport_failed(
                "the worker answered a different request",
                json!({
                    "op": op,
                    "expected_id": id,
                    "received_id": parsed.get("id").cloned().unwrap_or(Value::Null),
                    "cause": "the response stream is misaligned; results would be attributed to the wrong request",
                }),
            );
            return Err(self.poison(error));
        }

        if parsed.get("ok").and_then(Value::as_bool) == Some(true) {
            return Ok(parsed.get("result").cloned().unwrap_or(Value::Null));
        }
        let error = parsed.get("error").cloned().unwrap_or(Value::Null);
        // Worker-protocol faults are host defects, not extension misbehaviour.
        match error.get("code").and_then(Value::as_str) {
            Some("malformed_request") => Err(transport_failed(
                "worker rejected a host-generated request",
                error,
            )),
            Some("unknown_operation") => Err(ExecutionError::with_details(
                codes::INTERNAL_ERROR,
                "host called an operation the worker does not implement",
                error,
            )),
            _ => Err(map_backend_error(error)),
        }
    }

    /// Execute one worker call with a finite reclaim deadline. The caller
    /// owns the error vocabulary; this primitive owns only process cleanup.
    fn call_bounded_inner(
        &mut self,
        op: &str,
        args: Value,
        deadline: Duration,
    ) -> Result<Value, ExecutionError> {
        let (done_tx, done_rx) = mpsc::channel();
        let expired = Arc::new(AtomicBool::new(false));
        let timeout = Arc::clone(&expired);
        let abort = self.abort_handle();
        std::thread::spawn(move || {
            if done_rx.recv_timeout(deadline).is_err() {
                timeout.store(true, Ordering::SeqCst);
                let _ = abort.kill();
            }
        });
        let answer = self.call_inner(op, args);
        let _ = done_tx.send(());
        if expired.load(Ordering::SeqCst) {
            return Err(ExecutionError::with_details(
                codes::RESOURCE_CURRENTNESS_UNAVAILABLE,
                format!("the {op} call exceeded its currentness deadline"),
                json!({"reason":"resolver_timeout","deadline_ms":deadline.as_millis()}),
            ));
        }
        answer
    }

    /// Whether the last call's request reached the worker's pipe whole. A
    /// worker acts only on a whole line, so a failed call that answers
    /// `false` ran nothing; one that answers `true` may have had its effect.
    pub fn request_sent(&self) -> bool {
        self.request_sent
    }

    /// The adapter label reported on the wire, e.g. `worker`.
    pub fn worker_label(&self) -> &'static str {
        "worker"
    }

    /// Sets what receives the progress lines a call sends before its answer. Without
    /// it, a progress line is taken for the answer and fails the call.
    pub fn progress(&mut self, callback: impl Fn(Value) + Send + 'static) {
        self.progress = Some(Box::new(callback));
    }

    /// What the worker says of its runtime, with its pid and interpreter added.
    pub fn runtime_info(&mut self) -> Result<Value, ExecutionError> {
        let mut info = self.call_inner("worker.runtime_info", json!({}))?;
        info["adapter"] = json!("worker");
        info["worker_interpreter"] = json!(self.interpreter);
        info["worker_pid"] = json!(self.child.id());
        Ok(info)
    }

    /// Sends `worker.discover` for these provider directories.
    pub fn discover(&mut self, dirs: &[PathBuf]) -> Result<Value, ExecutionError> {
        self.call_inner("worker.discover", json!({ "extension_dirs": dirs }))
    }

    /// Activates the providers in `dirs` and counts the types they register.
    pub fn activate(&mut self, dirs: &[PathBuf]) -> Result<Value, ExecutionError> {
        self.activate_before(dirs, None)
    }

    fn activate_before(
        &mut self,
        dirs: &[PathBuf],
        deadline: Option<Instant>,
    ) -> Result<Value, ExecutionError> {
        let arguments = json!({ "extension_dirs": dirs });
        let activated = match deadline {
            Some(deadline) => self.call_bounded_inner(
                "worker.activate",
                arguments,
                deadline.saturating_duration_since(Instant::now()),
            )?,
            None => self.call_inner("worker.activate", arguments)?,
        };
        self.last_known_types = activated
            .get("activated")
            .and_then(Value::as_array)
            .map(|providers| {
                providers
                    .iter()
                    .map(|p| p.get("types").and_then(Value::as_array).map_or(0, Vec::len) as u64)
                    .sum()
            })
            .unwrap_or(0);
        Ok(activated)
    }

    /// Sends `worker.describe`.
    pub fn describe(&mut self) -> Result<Value, ExecutionError> {
        self.call_inner("worker.describe", json!({}))
    }

    /// Sends one operation and waits for its answer, with no deadline.
    pub fn call(&mut self, op: &str, args: Value) -> Result<Value, ExecutionError> {
        self.call_inner(op, args)
    }

    /// Sends `worker.raise`, which asks a test worker to fail as `mode` names.
    pub fn raise_probe(&mut self, mode: &str) -> Result<Value, ExecutionError> {
        self.call_inner("worker.raise", json!({ "mode": mode }))
    }

    /// Sends `worker.block`, which asks a test worker to stop answering for `seconds`
    /// in the way `mode` names.
    pub fn block(&mut self, mode: &str, seconds: f64) -> Result<Value, ExecutionError> {
        self.call_inner("worker.block", json!({ "mode": mode, "seconds": seconds }))
    }

    /// Sends `worker.interpreter_state`, whose answer a replacement compares.
    pub fn interpreter_state(&mut self) -> Result<Value, ExecutionError> {
        self.call_inner("worker.interpreter_state", json!({}))
    }

    /// Sends `worker.deactivate`.
    pub fn deactivate(&mut self) -> Result<Value, ExecutionError> {
        self.call_inner("worker.deactivate", json!({}))
    }

    /// Kills the worker and starts a new one with `dirs` activated. It works on a dead
    /// or fenced worker, and clears the fence.
    pub fn replace(&mut self, dirs: &[PathBuf]) -> Result<ReplacementReport, ExecutionError> {
        // Replacement must work on an already-dead or fenced worker, so the
        // state before it is best effort.
        let (state_before, dropped) = match self.interpreter_state() {
            Ok(state) => {
                let count = state
                    .get("registered_types")
                    .and_then(Value::as_array)
                    .map(|types| types.len() as u64)
                    .unwrap_or(self.last_known_types);
                (state, count)
            }
            Err(err) => (
                json!({ "unavailable": err.to_wire(), "reason": "worker was not answering" }),
                self.last_known_types,
            ),
        };

        let started = Instant::now();
        self.stop_child();
        let configuration = self.configuration.clone();
        let (child, stdin, stdout) = spawn(&configuration)?;
        self.child = child;
        self.child_reaped = false;
        self.stdin = stdin;
        self.stdout = stdout;
        self.generation_restarts += 1;
        // A new interpreter is a new, aligned stream.
        self.poisoned = None;
        self.activate(dirs)?;
        let elapsed_ns = started.elapsed().as_nanos();

        let state_after = self.interpreter_state()?;
        Ok(ReplacementReport {
            registrations_dropped: dropped,
            interpreter_process_restarted: true,
            state_before,
            state_after,
            elapsed_ns,
        })
    }

    /// What the first start cost. A replacement does not change it.
    pub fn worker_cold_activation(&self) -> ColdActivation {
        self.cold
    }

    /// Asks the worker to shut down, then kills and reaps it.
    pub fn worker_shutdown(&mut self) {
        let _ = self.call_inner("worker.shutdown", json!({}));
        self.stop_child();
    }

    fn stop_child(&mut self) {
        if !self.child_reaped {
            kill(self.child.id());
            self.child_reaped = self.child.wait().is_ok();
        }
    }
}

impl WorkerBackend for WorkerRuntime {
    fn label(&self) -> &'static str {
        self.worker_label()
    }

    fn call(&mut self, op: &str, args: Value) -> Result<Value, ExecutionError> {
        WorkerRuntime::call(self, op, args)
    }

    fn call_bounded(
        &mut self,
        op: &str,
        args: Value,
        deadline: Duration,
    ) -> Result<Value, ExecutionError> {
        self.call_bounded_inner(op, args, deadline)
    }

    fn abort_pid(&self) -> Option<u32> {
        Some(self.child.id())
    }

    fn replace(&mut self, dirs: &[PathBuf]) -> Result<ReplacementReport, ExecutionError> {
        WorkerRuntime::replace(self, dirs)
    }

    fn cold_activation(&self) -> ColdActivation {
        self.worker_cold_activation()
    }

    fn last_transfer(&self) -> TransferBytes {
        self.last_transfer
    }

    fn shutdown(&mut self) {
        self.worker_shutdown()
    }
}

impl Drop for WorkerRuntime {
    fn drop(&mut self) {
        // A worker must never outlive its host.
        self.stop_child();
    }
}

/// The nearest named component, declared before starting any children.
static COMPONENT: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// Declare this process's component once. Repeating the same name is harmless;
/// a different or invalid name is an error. This never mutates the environment.
pub fn declare_component(name: &str) -> Result<(), &'static str> {
    if !valid_caller(name) {
        return Err("component must match [A-Za-z0-9._:@/+-]{1,128}");
    }
    let declared = COMPONENT.get_or_init(|| name.to_owned());
    if declared == name {
        Ok(())
    } else {
        Err("component already declared")
    }
}

/// Whether `value` may name a caller: 1 to 128 of letters, digits and
/// `._:@/+-`. A caller is a label and authenticates nobody.
pub fn valid_caller(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._:@/+-".contains(&byte))
}

/// The caller the environment names: `CARDO_CALLER`, then
/// `PRAESIDIUM_CALLER`, then `ASP_HANDLE`. A value outside the caller grammar
/// is passed over.
fn environment_caller() -> Option<String> {
    ["CARDO_CALLER", "PRAESIDIUM_CALLER", "ASP_HANDLE"]
        .into_iter()
        .filter_map(|name| std::env::var(name).ok())
        .find(|value| valid_caller(value))
}

#[cfg(not(windows))]
fn stdin_is_terminal() -> bool {
    use std::io::IsTerminal;
    std::io::stdin().is_terminal()
}

/// Whether stdin is a console. `IsTerminal` also asks a pipe for its name, to
/// recognise an MSYS terminal, and Windows holds that question for as long as
/// anything is reading the same pipe, a child that inherited it included.
/// `GetConsoleMode` answers at once.
#[cfg(windows)]
fn stdin_is_terminal() -> bool {
    use windows_sys::Win32::System::Console::{GetConsoleMode, GetStdHandle, STD_INPUT_HANDLE};
    let mut mode = 0;
    // SAFETY: `mode` outlives the call, and a missing or closed handle is
    // answered with failure.
    unsafe { GetConsoleMode(GetStdHandle(STD_INPUT_HANDLE), &mut mode) != 0 }
}

/// Who this process calls as: its component, the caller its environment names,
/// then `tty` or `unknown`.
pub fn resolve_caller() -> String {
    COMPONENT
        .get()
        .cloned()
        .or_else(environment_caller)
        .unwrap_or_else(|| {
            if stdin_is_terminal() {
                "tty"
            } else {
                "unknown"
            }
            .into()
        })
}

/// A command whose environment names this process as the caller: its declared
/// component, or else the caller this process was started with.
///
/// The child gets that name in `PRAESIDIUM_CALLER` and never inherits
/// `CARDO_CALLER`. Programs that know only the older name override only that
/// one for their own children, and a `CARDO_CALLER` left over from a parent
/// would win over it and name the wrong caller.
pub fn component_command(program: impl AsRef<std::ffi::OsStr>) -> Command {
    let mut command = Command::new(program);
    command.env_remove("CARDO_CALLER");
    if let Some(component) = COMPONENT.get() {
        command.env("PRAESIDIUM_CALLER", component);
    } else if std::env::var_os("CARDO_CALLER").is_some()
        && let Some(caller) = environment_caller()
    {
        command.env("PRAESIDIUM_CALLER", caller);
    }
    command
}

#[cfg(windows)]
pub(crate) use crate::containment::kill;

#[cfg(test)]
mod tests {
    use super::*;

    fn test_configuration() -> WorkerConfiguration {
        // The executable does not exist, so the tests that use this need no
        // interpreter.
        WorkerConfiguration {
            executable: "/nonexistent/test-python".into(),
            module: "test_worker".into(),
            python_path: "/nonexistent".into(),
        }
    }

    #[test]
    fn an_unavailable_executable_is_refused_without_a_child() {
        match WorkerRuntime::start(&test_configuration(), &[]) {
            Err(error) => assert_eq!(error.code, codes::RUNTIME_UNAVAILABLE),
            Ok(_) => panic!("no interpreter exists at the test path"),
        }
    }

    #[test]
    fn backend_error_mapping_preserves_provider_detail() {
        let error = map_backend_error(json!({
            "code": "rectangle_corner_radius_out_of_range",
            "message": "radius too large",
            "python_type": "ContractViolation",
            "traceback": "tb",
            "details": {"field": "radius"},
        }));
        assert_eq!(error.code, codes::EXTENSION_CALLBACK_FAILED);
        assert_eq!(
            error.details["extension_code"],
            json!("rectangle_corner_radius_out_of_range")
        );
        assert_eq!(
            error.details["extension_details"],
            json!({"field": "radius"})
        );
    }

    #[test]
    fn transport_parsing_refuses_unknown_names() {
        assert!(Transport::parse("json").is_ok());
        assert_eq!(
            Transport::parse("grpc").expect_err("unknown").code,
            codes::INVALID_ARGUMENT
        );
    }
}
