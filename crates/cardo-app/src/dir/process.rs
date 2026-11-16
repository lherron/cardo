//! A directory's one handler process (design §3.3): `python -m
//! cardo.handlers` on the directory's interpreter, spoken to in the worker
//! protocol through `cardo_execution::worker::WorkerRuntime`.
//!
//! It answers one call at a time under the call deadline. A call past the
//! deadline kills the process and answers `call_timeout`; the next call
//! starts a fresh one and loads the directory's handlers into it again. A
//! process that dies answers `program_unavailable` and is started again at
//! the next call. While its directory unloads it refuses new calls
//! `directory_unloading` and finishes the one it is running.
//!
//! A hot reload (design §3.6) retires it: the calls it is running finish,
//! each within its own deadline, and it exits; it never starts again, and a
//! call that reaches it after that (one queued behind the call that was
//! running) refuses `registry_generation_moved`, so its caller calls again
//! and reaches the new generation's process.

use cardo_execution::codes;
use cardo_execution::worker::{WorkerConfiguration, WorkerRuntime};
use cardo_runtime::core_adapter::{CallFactory, WorkerCall};
use cardo_runtime::service::DispatchFailure;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// What the process is started with and loads.
#[derive(Clone)]
pub(crate) struct Launch {
    pub(crate) worker: WorkerConfiguration,
    pub(crate) name: String,
    pub(crate) app: Option<String>,
    pub(crate) graphs: Vec<String>,
    pub(crate) rules: bool,
    pub(crate) dir: PathBuf,
    /// The kernel's own socket: a handler that connects to it is refused
    /// `reentrant_call`.
    pub(crate) socket: Option<PathBuf>,
    pub(crate) ledgers: Value,
    pub(crate) sources: Value,
    pub(crate) calls: crate::calls::Calls,
    pub(crate) limit: usize,
}

pub(crate) struct HandlerProcess {
    launch: Launch,
    fork: CallFactory,
    migrations: Vec<Value>,
    runtime: Mutex<Option<WorkerRuntime>>,
    registry: Mutex<Option<Arc<cardo_core::RegistrySnapshot>>>,
    pid: AtomicU32,
    busy: Mutex<bool>,
    available: Condvar,
    /// Calls admitted whose completion has not yet reached the owner.
    in_flight: Mutex<usize>,
    idle: Condvar,
    draining: AtomicBool,
    retired: AtomicBool,
}

/// Release the process slot on every return path, including a failed call.
struct Turn<'a>(&'a HandlerProcess);
impl Drop for Turn<'_> {
    fn drop(&mut self) {
        *self.0.busy.lock().unwrap_or_else(|p| p.into_inner()) = false;
        self.0.available.notify_one();
    }
}

/// The declarations a fresh process loaded.
pub(crate) struct Loaded {
    pub(crate) operations: Vec<Value>,
    pub(crate) checks: Vec<Value>,
    pub(crate) migrations: Vec<Value>,
    pub(crate) violations: Vec<Value>,
}

impl HandlerProcess {
    /// Starts the process and loads the directory's handlers.
    pub(crate) fn start(launch: Launch) -> Result<(Arc<HandlerProcess>, Loaded), DispatchFailure> {
        let (runtime, loaded) = spawn(&launch)?;
        let fork = super::long::factory(
            launch.clone(),
            &loaded.operations,
            launch.calls.clone(),
            launch.sources.clone(),
            launch.limit,
            runtime.abort_handle(),
        );
        let process = HandlerProcess {
            launch,
            fork,
            migrations: loaded.migrations.clone(),
            pid: AtomicU32::new(runtime.abort_handle().pid),
            runtime: Mutex::new(Some(runtime)),
            registry: Mutex::new(None),
            busy: Mutex::new(false),
            available: Condvar::new(),
            in_flight: Mutex::new(0),
            idle: Condvar::new(),
            draining: AtomicBool::new(false),
            retired: AtomicBool::new(false),
        };
        Ok((Arc::new(process), loaded))
    }

    fn registry(
        &self,
        snapshot: Arc<cardo_core::RegistrySnapshot>,
        timeout: Duration,
    ) -> Result<(), DispatchFailure> {
        let changed = self
            .registry
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .is_none_or(|old| old.generation() != snapshot.generation());
        if changed {
            self.call_inner("registry.snapshot", snapshot.to_json(), timeout)?;
            *self.registry.lock().unwrap_or_else(|p| p.into_inner()) = Some(snapshot);
        }
        Ok(())
    }

    pub(crate) fn rule_graphs(&self) -> &[String] {
        if self.launch.rules {
            &self.launch.graphs
        } else {
            &[]
        }
    }

    /// A graph rule shares the directory process and the extension bound.
    pub(crate) fn validate(
        &self,
        input: Value,
        timeout: Duration,
    ) -> Result<Value, DispatchFailure> {
        self.call_inner("rules.validate", input, timeout)
    }

    /// Refuses new calls, then waits until every admitted call's
    /// completion has reached the owner (`WorkerCall::finished`). Each call
    /// ends within its own deadline, so this wait is bounded by theirs.
    pub(crate) fn drain(&self) {
        self.draining.store(true, Ordering::SeqCst);
        let mut in_flight = self.in_flight.lock().unwrap_or_else(|p| p.into_inner());
        while *in_flight > 0 {
            in_flight = self.idle.wait(in_flight).unwrap_or_else(|p| p.into_inner());
        }
    }

    /// The process of a generation a reload replaced: the call it is
    /// running finishes, then it exits, on a thread of its own; it is never
    /// started again.
    pub(crate) fn retire(self: &Arc<Self>) {
        self.retired.store(true, Ordering::SeqCst);
        self.pid.store(0, Ordering::SeqCst);
        let process = self.clone();
        let _ = std::thread::Builder::new()
            .name("cardo-handler-retire".into())
            .spawn(move || process.stop());
    }

    fn admitted(&self) {
        *self.in_flight.lock().unwrap_or_else(|p| p.into_inner()) += 1;
    }

    fn finished(&self) {
        let mut in_flight = self.in_flight.lock().unwrap_or_else(|p| p.into_inner());
        *in_flight = in_flight.saturating_sub(1);
        if *in_flight == 0 {
            self.idle.notify_all();
        }
    }

    pub(crate) fn migrate(
        &self,
        type_name: &str,
        from: u64,
        payload: Value,
        timeout: Duration,
    ) -> Option<Result<Value, DispatchFailure>> {
        if !self
            .migrations
            .iter()
            .any(|m| m["type"] == type_name && m["from_version"] == from)
        {
            return None;
        }
        // This is called by the owner during a registry transaction, not
        // an admitted operation; no in-flight completion is owed.
        Some(self.call_inner(
            "handlers.migrate",
            json!({"type": type_name, "from_version": from, "payload": payload}),
            timeout,
        ))
    }

    pub(crate) fn pid(&self) -> Option<u32> {
        let pid = self.pid.load(Ordering::SeqCst);
        if pid == 0 || self.retired.load(Ordering::SeqCst) {
            return None;
        }
        // Observe exit without taking the runtime lock or consuming Child's
        // wait status. Busy live processes keep their PID; zombies do not.
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let result = unsafe {
            libc::waitid(
                libc::P_PID,
                pid as libc::id_t,
                &mut info,
                libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
            )
        };
        if (result == 0 && info.si_signo != 0)
            || (result < 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ECHILD))
        {
            let _ = self
                .pid
                .compare_exchange(pid, 0, Ordering::SeqCst, Ordering::SeqCst);
            None
        } else {
            Some(pid)
        }
    }

    pub(crate) fn stop(&self) {
        self.pid.store(0, Ordering::SeqCst);
        if let Some(mut runtime) = self
            .runtime
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take()
        {
            runtime.worker_shutdown();
        }
    }

    /// One call. `Ok` or `Err`, the second member says whether it was
    /// admitted, so [`Call::finished`] releases it.
    fn call(
        &self,
        operation: &str,
        input: Value,
        timeout: Duration,
    ) -> (Result<Value, DispatchFailure>, bool) {
        if self.draining.load(Ordering::SeqCst) {
            let refused = refusal(
                "directory_unloading",
                &format!("directory {} is unloading", self.launch.name),
                &format!(
                    "load the directory again with `cardo <mount> load {}`",
                    self.launch.dir.display()
                ),
            );
            return (Err(refused), false);
        }
        self.admitted();
        (self.call_inner(operation, input, timeout), true)
    }

    fn call_inner(
        &self,
        operation: &str,
        input: Value,
        timeout: Duration,
    ) -> Result<Value, DispatchFailure> {
        // A rule queues behind the directory's handler, but that wait is
        // part of its extension-check bound, not an unbounded mutex wait.
        let deadline = Instant::now() + timeout;
        let mut busy = self.busy.lock().unwrap_or_else(|p| p.into_inner());
        while *busy {
            let Some(left) = deadline.checked_duration_since(Instant::now()) else {
                return Err(refusal(
                    codes::CALL_TIMEOUT,
                    "handler process is occupied past the call deadline",
                    "keep rules.py and short handlers within the extension deadline",
                ));
            };
            busy = self
                .available
                .wait_timeout(busy, left)
                .unwrap_or_else(|p| p.into_inner())
                .0;
        }
        *busy = true;
        drop(busy);
        let _turn = Turn(self);
        let timeout = deadline.saturating_duration_since(Instant::now());
        let mut slot = self
            .runtime
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if slot.is_none() && self.retired.load(Ordering::SeqCst) {
            return Err(refusal(
                "registry_generation_moved",
                &format!(
                    "directory {} reloaded before this call started",
                    self.launch.name
                ),
                "call again: the new generation answers",
            ));
        }
        if slot.is_none() {
            // The last one died or timed out: a fresh process, loaded again.
            let (runtime, loaded) = spawn(&self.launch)?;
            if let Some(first) = loaded.violations.first() {
                return Err(refusal(
                    "program_unavailable",
                    &format!(
                        "the handler process of {} restarted and its handlers no longer load: {}",
                        self.launch.name, first["message"]
                    ),
                    first["fix"]
                        .as_str()
                        .unwrap_or("fix the directory, then unload and load it"),
                ));
            }
            let mut runtime = runtime;
            if operation != "registry.snapshot"
                && let Some(snapshot) = self
                    .registry
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .as_ref()
            {
                runtime
                    .call("registry.snapshot", snapshot.to_json())
                    .map_err(|e| {
                        refusal("program_unavailable", &e.to_string(), "retry the call")
                    })?;
            }
            self.pid.store(runtime.abort_handle().pid, Ordering::SeqCst);
            *slot = Some(runtime);
        }
        let runtime = slot.as_mut().expect("started above");
        match cardo_execution::worker::WorkerBackend::call_bounded(
            runtime, operation, input, timeout,
        ) {
            Ok(value) => Ok(value),
            Err(error) => {
                let timed_out = error.code == codes::RESOURCE_CURRENTNESS_UNAVAILABLE;
                if timed_out || error.is_transport_failure() {
                    self.pid.store(0, Ordering::SeqCst);
                    *slot = None;
                }
                if timed_out {
                    let mut failed = refusal(
                        codes::CALL_TIMEOUT,
                        &format!("{operation} passed its {} ms deadline", timeout.as_millis()),
                        "make the handler answer within the call deadline; its process was restarted",
                    );
                    failed.details["effect"] = json!("unknown");
                    return Err(failed);
                }
                if error.is_transport_failure() {
                    return Err(refusal(
                        codes::PROGRAM_UNAVAILABLE,
                        &format!(
                            "the handler process of {} ended during {operation}: {}",
                            self.launch.name, error.message
                        ),
                        "read the kernel log for the handler's last lines; the next call starts it again",
                    ));
                }
                // A handler's own refusal keeps its code and details.
                let code = error.details["extension_code"]
                    .as_str()
                    .filter(|code| !code.is_empty())
                    .unwrap_or(&error.code)
                    .to_string();
                let mut details = match error.details.get("extension_details") {
                    Some(details) if details.is_object() => details.clone(),
                    _ => json!({"violations": [{"path": "", "rule": code, "message": error.message,
                        "fix": "read the kernel log for the handler's traceback"}]}),
                };
                if matches!(code.as_str(), "call_cancelled" | "call_timeout")
                    && details.get("effect").is_none()
                {
                    details["effect"] = json!("unknown");
                }
                Err(DispatchFailure {
                    code,
                    message: error.message,
                    details,
                })
            }
        }
    }
}

fn spawn(launch: &Launch) -> Result<(WorkerRuntime, Loaded), DispatchFailure> {
    let unavailable = |message: String| {
        refusal(
            "handler_process_failed",
            &message,
            "check the directory's interpreter starts: `cardo-proof`'s or `cardo`'s runtime.json, or CARDO_PYTHON",
        )
    };
    let (mut runtime, _) = WorkerRuntime::start(&launch.worker, &[]).map_err(|error| {
        unavailable(format!(
            "the handler process of {} did not start: {error}",
            launch.name
        ))
    })?;
    let answer = runtime
        .call(
            "handlers.load",
            json!({"dir": launch.dir, "name": launch.name, "app":launch.app, "socket": launch.socket, "sources":launch.sources,"ledgers":launch.ledgers}),
        )
        .map_err(|error| {
            unavailable(format!(
                "the handler process of {} did not load: {error}",
                launch.name
            ))
        })?;
    let list = |key: &str| answer[key].as_array().cloned().unwrap_or_default();
    Ok((
        runtime,
        Loaded {
            operations: list("operations"),
            checks: list("checks"),
            migrations: list("migrations"),
            violations: list("violations"),
        },
    ))
}

fn refusal(code: &str, message: &str, fix: &str) -> DispatchFailure {
    DispatchFailure {
        code: code.into(),
        message: message.into(),
        details: json!({"violations": [{"path": "", "rule": code, "message": message, "fix": fix}]}),
    }
}

/// The owner's handle on a handler process.
pub(crate) struct Call {
    process: Arc<HandlerProcess>,
    /// The last call was admitted and its completion is not yet with the
    /// owner.
    admitted: bool,
}

impl Call {
    pub(crate) fn new(process: Arc<HandlerProcess>) -> Call {
        Call {
            process,
            admitted: false,
        }
    }
}

impl WorkerCall for Call {
    fn registry(
        &mut self,
        snapshot: Arc<cardo_core::RegistrySnapshot>,
        timeout: Duration,
    ) -> Result<(), DispatchFailure> {
        self.process.registry(snapshot, timeout)
    }

    fn fork_factory(&self) -> Option<CallFactory> {
        Some(self.process.fork.clone())
    }
    fn migrate(
        &mut self,
        type_name: &str,
        from: u64,
        payload: Value,
        timeout: Duration,
    ) -> Option<Result<Value, DispatchFailure>> {
        self.process.migrate(type_name, from, payload, timeout)
    }

    fn call(
        &mut self,
        operation: &str,
        input: Value,
        timeout: Duration,
    ) -> Result<Value, DispatchFailure> {
        let (answer, admitted) = self.process.call(operation, input, timeout);
        self.admitted = admitted;
        answer
    }

    fn finished(&mut self) {
        if std::mem::take(&mut self.admitted) {
            self.process.finished();
        }
    }

    fn shutdown(&mut self) {
        self.process.stop();
    }
}

/// `operations/*.py` under `dir`, so a directory with no Python starts no
/// process.
pub(crate) fn has_python(dir: &Path) -> bool {
    dir.join("rules.py").is_file()
        || ["operations", "checks", "migrations"].iter().any(|part| {
            std::fs::read_dir(dir.join(part)).is_ok_and(|entries| {
                entries
                    .flatten()
                    .any(|entry| entry.path().extension().is_some_and(|ext| ext == "py"))
            })
        })
}

/// Capture the exact handler generation before either process imports it.
pub(super) fn sources(dir: &Path) -> Result<Value, DispatchFailure> {
    let mut sources = serde_json::Map::new();
    for file in super::sorted_files(&dir.join("operations"), "py") {
        let text = std::fs::read_to_string(&file).map_err(|e| {
            refusal(
                "handler_source_unreadable",
                &e.to_string(),
                "make the handler file readable UTF-8",
            )
        })?;
        sources.insert(
            file.file_name().unwrap().to_string_lossy().into_owned(),
            json!(text),
        );
    }
    let rules = if dir.join("rules.py").is_file() {
        Some(std::fs::read_to_string(dir.join("rules.py")).map_err(|e| {
            refusal(
                "handler_source_unreadable",
                &e.to_string(),
                "make rules.py readable UTF-8",
            )
        })?)
    } else {
        None
    };
    let mut migrations = serde_json::Map::new();
    for file in super::sorted_files(&dir.join("migrations"), "py") {
        let text = std::fs::read_to_string(&file).map_err(|e| {
            refusal(
                "migration_source_unreadable",
                &e.to_string(),
                "make migration files readable UTF-8",
            )
        })?;
        migrations.insert(
            file.file_name().unwrap().to_string_lossy().into_owned(),
            json!(text),
        );
    }
    let mut checks = serde_json::Map::new();
    for file in super::sorted_files(&dir.join("checks"), "py") {
        let text = std::fs::read_to_string(&file).map_err(|e| {
            refusal(
                "check_source_unreadable",
                &e.to_string(),
                "make checks/*.py readable UTF-8",
            )
        })?;
        checks.insert(
            file.file_name().unwrap().to_string_lossy().into_owned(),
            json!(text),
        );
    }
    Ok(json!({"operations":sources,"checks":checks,"rules":rules,"migrations":migrations}))
}
