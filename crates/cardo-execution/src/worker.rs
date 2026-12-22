//! The process-boundary worker: one child, one call at a time.
//!
//! Transferred from the host runtime worker with the product configuration
//! factored out. What moved once, whole, into this neutral home:
//!
//! * the `Child`/stdio lifecycle (`spawn`, `start`, `replace`, `shutdown,
//!   `Drop`): a wedged interpreter is a wedged *child* the host can kill and
//!   replace, and the replacement genuinely resets interpreter state because
//!   it is a new interpreter;
//! * call correlation: every request carries an id and a response with any
//!   other id poisons the stream rather than attributing somebody else's
//!   result to a later request;
//! * the fence: once the stream stops being trustworthy every call is refused
//!   until the runtime is replaced;
//! * the bounded call: a deadline that kills the child rather than
//!   inheriting an unbounded provider callback on the caller's thread.
//!
//! What did NOT move: which executable, module and `PYTHONPATH` the child
//! runs (injected [`WorkerConfiguration`], supplied by product composition),
//! and which operation strings the domain sends through [`WorkerBackend::call`]
//! (product protocol vocabulary). This crate contains no bundled-path
//! default.
//!
//! Process separation here is a failure boundary, not a security sandbox.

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
    pub fn as_str(self) -> &'static str {
        match self {
            Transport::Native => "native",
            Transport::Json => "json",
        }
    }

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
/// which is a real property of that arrangement, not a missing measurement.
#[derive(Debug, Clone, Copy, Default)]
pub struct TransferBytes {
    pub request_bytes: usize,
    pub response_bytes: usize,
}

impl TransferBytes {
    pub fn to_wire(self) -> Value {
        json!({ "request_bytes": self.request_bytes, "response_bytes": self.response_bytes })
    }
}

/// What activating a cold runtime cost, split so the interpreter start and
/// the extension import are separable.
#[derive(Debug, Clone, Copy, Default)]
pub struct ColdActivation {
    pub runtime_ready_ns: u128,
    pub activate_ns: u128,
}

impl ColdActivation {
    pub fn to_wire(self) -> Value {
        json!({
            "runtime_ready_ns": self.runtime_ready_ns,
            "activate_ns": self.activate_ns,
            "total_ns": self.runtime_ready_ns + self.activate_ns,
        })
    }
}

/// What a runtime replacement actually reset, measured rather than asserted.
#[derive(Debug, Clone)]
pub struct ReplacementReport {
    pub registrations_dropped: u64,
    pub interpreter_process_restarted: bool,
    pub state_before: Value,
    pub state_after: Value,
    pub elapsed_ns: u128,
}

impl ReplacementReport {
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

/// Injected process/resource configuration. Worker executable, module,
/// provider and resource paths are supplied by product composition; the
/// neutral package contains no product default.
#[derive(Clone, Debug)]
pub struct RuntimeResources {
    pub worker_executable: String,
    pub provider_paths: Vec<String>,
    pub profile_path: Option<String>,
    pub resource_paths: Vec<String>,
    pub work_dir: String,
}

/// The process boundary as one product configures it. Another product
/// receives neither these locations nor any default from here.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerConfiguration {
    pub executable: String,
    pub module: String,
    pub python_path: String,
}

impl WorkerConfiguration {
    /// Shared module resolution for request workers and source watchers.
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

/// The neutral backend boundary: starts work from an immutable request,
/// reports cancel/reclaim support, and returns the work outcome through
/// [`call`](WorkerBackend::call). Domains send product operation strings;
/// this layer owns correlation, fencing and the process lifecycle.
pub trait WorkerBackend: Send {
    /// The adapter label reported on the wire, e.g. `worker`.
    fn label(&self) -> &'static str;

    /// One correlated call. The `op` and `args` are product protocol
    /// vocabulary; correlation, fencing and error mapping are owned here.
    fn call(&mut self, op: &str, args: Value) -> Result<Value, ExecutionError>;

    /// One call with a finite reclaim deadline. The default retains
    /// synchronous semantics; the process worker overrides it with a
    /// killable call. An in-process adapter honestly does not kill.
    fn call_bounded(
        &mut self,
        op: &str,
        args: Value,
        _deadline: Duration,
    ) -> Result<Value, ExecutionError> {
        self.call(op, args)
    }

    /// The pid and group leader of an owned worker that can be killed from
    /// outside a stuck call. An in-process adapter returns `None`.
    fn abort_pid(&self) -> Option<u32>;

    /// Replace the provider generation and report what was actually reset.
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

/// How a session starts an execution boundary, shared with the evaluation
/// thread. `Arc` rather than `Box` because the executor needs the same
/// factory the session was built with.
pub type BackendStart = Arc<
    dyn Fn(&[PathBuf]) -> Result<(Box<dyn WorkerBackend>, Value), ExecutionError> + Send + Sync,
>;

/// A handle that can terminate the worker without holding the runtime.
///
/// A stuck callback can be killed from outside the stuck call: that is the
/// whole point of the worker arrangement.
#[derive(Debug, Clone, Copy)]
pub struct WorkerAbort {
    pub pid: u32,
}

impl WorkerAbort {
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

/// Map a structured provider-side error onto the neutral vocabulary.
///
/// Provider-chosen codes are deliberately *not* neutral codes: the layer
/// reports the provider failure and preserves the provider's own code,
/// details and traceback under `details`.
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
/// This is the transferred R4 worker authority, not a second implementation:
/// the host consumes exactly this type and no duplicate remains.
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
    pub fn start(
        configuration: &WorkerConfiguration,
        dirs: &[PathBuf],
    ) -> Result<(Self, Value), ExecutionError> {
        Self::start_before(configuration, dirs, None)
    }

    /// Start within one enclosing deadline, including readiness and activation.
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

    pub fn abort_handle(&self) -> WorkerAbort {
        WorkerAbort {
            pid: self.child.id(),
        }
    }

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
        if let Some(reason) = &self.poisoned {
            return Err(ExecutionError::with_details(
                codes::RUNTIME_TRANSPORT_FAILED,
                "the worker transport is fenced and cannot be trusted",
                json!({
                    "op": op,
                    "fenced_because": reason.to_wire(),
                    "recover_with": "probe.replace_runtime",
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

    /// The adapter label reported on the wire, e.g. `worker`.
    pub fn worker_label(&self) -> &'static str {
        "worker"
    }

    /// Only explicitly opted-in per-call workers accept progress frames.
    pub fn progress(&mut self, callback: impl Fn(Value) + Send + 'static) {
        self.progress = Some(Box::new(callback));
    }

    pub fn runtime_info(&mut self) -> Result<Value, ExecutionError> {
        let mut info = self.call_inner("worker.runtime_info", json!({}))?;
        info["adapter"] = json!("worker");
        info["worker_interpreter"] = json!(self.interpreter);
        info["worker_pid"] = json!(self.child.id());
        Ok(info)
    }

    pub fn discover(&mut self, dirs: &[PathBuf]) -> Result<Value, ExecutionError> {
        self.call_inner("worker.discover", json!({ "extension_dirs": dirs }))
    }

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

    pub fn describe(&mut self) -> Result<Value, ExecutionError> {
        self.call_inner("worker.describe", json!({}))
    }

    /// Execute an arbitrary product operation over this worker's one owned
    /// transport and lifecycle. Product request construction belongs to the
    /// product domain; this is the neutral shared seam it uses.
    pub fn call(&mut self, op: &str, args: Value) -> Result<Value, ExecutionError> {
        self.call_inner(op, args)
    }

    pub fn raise_probe(&mut self, mode: &str) -> Result<Value, ExecutionError> {
        self.call_inner("worker.raise", json!({ "mode": mode }))
    }

    pub fn block(&mut self, mode: &str, seconds: f64) -> Result<Value, ExecutionError> {
        self.call_inner("worker.block", json!({ "mode": mode, "seconds": seconds }))
    }

    pub fn interpreter_state(&mut self) -> Result<Value, ExecutionError> {
        self.call_inner("worker.interpreter_state", json!({}))
    }

    pub fn deactivate(&mut self) -> Result<Value, ExecutionError> {
        self.call_inner("worker.deactivate", json!({}))
    }

    pub fn replace(&mut self, dirs: &[PathBuf]) -> Result<ReplacementReport, ExecutionError> {
        // Replacement must work on an already-dead or fenced worker -- that is
        // the whole point of the arrangement -- so the pre-state is best effort.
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

    pub fn worker_cold_activation(&self) -> ColdActivation {
        self.cold
    }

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

/// Service-API caller grammar; attribution is never authentication.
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

/// Who this process calls as: its component, the caller its environment names,
/// then `tty` or `unknown`.
pub fn resolve_caller() -> String {
    use std::io::IsTerminal;
    COMPONENT
        .get()
        .cloned()
        .or_else(environment_caller)
        .unwrap_or_else(|| {
            if std::io::stdin().is_terminal() {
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
        // No product default is assumed: the test names an executable that
        // does not exist and asserts the refusal below, so this test runs
        // with no interpreter on disk.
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
