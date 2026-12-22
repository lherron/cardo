//! A directory's one handler process (`docs/cardo-lattice-v1.md` §3.3):
//! `python -m cardo.handlers` on the directory's interpreter, spoken to in the
//! worker protocol through `cardo_execution::worker::WorkerRuntime`.
//!
//! It answers one call at a time under the call deadline. A call past the
//! deadline kills the process and answers `call_timeout`; the next call
//! starts a fresh one and loads the directory's handlers into it again. A
//! process that dies answers `program_unavailable`, with effect unknown once
//! it has the request, and is started again at the next call. While its
//! directory unloads it refuses new calls `directory_unloading` and finishes
//! the one it is running.
//!
//! A hot reload (§3.6) retires it: the calls it is running finish,
//! each within its own deadline, and it exits; it never starts again, and a
//! call that reaches it after that (one queued behind the call that was
//! running) refuses `registry_generation_moved`, so its caller calls again
//! and reaches the new generation's process.

use super::credentials::{Credential, Credentials};
use cardo_execution::codes;
use cardo_execution::worker::{WorkerConfiguration, WorkerRuntime};
use cardo_runtime::core_adapter::{ContextualCallFactory, WorkerCall};
use cardo_runtime::guard::call_effect;
use cardo_runtime::service::DispatchFailure;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// What the process is started with and loads.
struct Running {
    runtime: WorkerRuntime,
    _credential: Credential,
}

#[derive(Clone)]
pub(crate) struct Launch {
    pub(crate) worker: WorkerConfiguration,
    pub(crate) credentials: Credentials,
    pub(crate) identity: cardo_runtime::wire3::ModuleIdentity,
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
    /// The module's interface definitions, by name (§3.5.1).
    pub(crate) definitions: Value,
    /// Interface names an own module's handlers may not use.
    pub(crate) reserved: Value,
}

pub(crate) struct HandlerProcess {
    launch: Launch,
    fork: ContextualCallFactory,
    migrations: Vec<Value>,
    operations: Vec<Value>,
    runtime: Mutex<Option<Running>>,
    registry: Mutex<Option<Arc<cardo_core::RegistrySnapshot>>>,
    pid: AtomicU32,
    restarts: AtomicU64,
    started_at: Mutex<String>,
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
            runtime.runtime.abort_handle(),
        );
        let process = HandlerProcess {
            launch,
            fork,
            migrations: loaded.migrations.clone(),
            operations: loaded.operations.clone(),
            pid: AtomicU32::new(runtime.runtime.abort_handle().pid),
            restarts: AtomicU64::new(0),
            started_at: Mutex::new(crate::log::now()),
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

    pub(crate) fn rule_graphs(&self) -> &[String] {
        if self.launch.rules {
            &self.launch.graphs
        } else {
            &[]
        }
    }

    /// A graph rule shares the directory process and the worker-call bound.
    pub(crate) fn validate(
        &self,
        input: Value,
        timeout: Duration,
        snapshot: Arc<cardo_core::RegistrySnapshot>,
    ) -> Result<Value, DispatchFailure> {
        self.call_context("rules.validate", input, timeout, Some(snapshot), false)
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
        snapshot: Option<Arc<cardo_core::RegistrySnapshot>>,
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
        Some(self.call_context(
            "handlers.migrate",
            json!({"type": type_name, "from_version": from, "payload": payload}),
            timeout,
            snapshot,
            false,
        ))
    }

    pub(crate) fn pid(&self) -> Option<u32> {
        let pid = self.pid.load(Ordering::SeqCst);
        if pid == 0 || self.retired.load(Ordering::SeqCst) {
            return None;
        }
        if process_alive(pid) {
            Some(pid)
        } else {
            let _ = self
                .pid
                .compare_exchange(pid, 0, Ordering::SeqCst, Ordering::SeqCst);
            None
        }
    }

    pub(crate) fn status(&self) -> Value {
        let restarts = self.restarts.load(Ordering::SeqCst);
        let started_at = self
            .started_at
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        json!({"name": "handlers", "pid": self.pid(), "restarts": restarts,
            "generation": restarts + 1, "started_at": started_at})
    }

    pub(crate) fn stop(&self) {
        self.pid.store(0, Ordering::SeqCst);
        if let Some(mut runtime) = self
            .runtime
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take()
        {
            runtime.runtime.worker_shutdown();
        }
    }

    pub(crate) fn call_context(
        &self,
        operation: &str,
        input: Value,
        timeout: Duration,
        snapshot: Option<Arc<cardo_core::RegistrySnapshot>>,
        observation: bool,
    ) -> Result<Value, DispatchFailure> {
        // A rule queues behind the directory's handler, but that wait is
        // part of its worker-call bound, not an unbounded mutex wait.
        let deadline = Instant::now() + timeout;
        let mut busy = self.busy.lock().unwrap_or_else(|p| p.into_inner());
        while *busy {
            let Some(left) = deadline.checked_duration_since(Instant::now()) else {
                return Err(refusal(
                    codes::CALL_TIMEOUT,
                    "handler process is occupied past the call deadline",
                    "keep rules.py and short handlers within the handler deadline",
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
        let mut slot = self
            .runtime
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if slot.is_none() && observation {
            return Err(refusal(
                codes::RESOURCE_CURRENTNESS_UNAVAILABLE,
                "resource observation cannot restart a handler process",
                "prepare a new evaluation",
            ));
        }
        if slot.is_none() && self.retired.load(Ordering::SeqCst) {
            return Err(refusal(
                "registry_generation_moved",
                &format!(
                    "module {} reloaded before this call started",
                    self.launch.name
                ),
                "call again: the new generation answers",
            ));
        }
        if slot.is_none() {
            // The last one died or timed out: a fresh process, loaded again.
            let (runtime, loaded) = spawn_before(&self.launch, Some(deadline))?;
            if let Some(first) = loaded.violations.first() {
                return Err(refusal(
                    "program_unavailable",
                    &format!(
                        "the handler process of {} restarted and its handlers no longer load: {}",
                        self.launch.name, first["message"]
                    ),
                    first["fix"]
                        .as_str()
                        .unwrap_or("fix the module, then unload and load it"),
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
                cardo_execution::worker::WorkerBackend::call_bounded(
                    &mut runtime.runtime,
                    "registry.snapshot",
                    snapshot.to_json(),
                    deadline.saturating_duration_since(Instant::now()),
                )
                .map_err(|e| refusal("program_unavailable", &e.to_string(), "retry the call"))?;
            }
            self.restarts.fetch_add(1, Ordering::SeqCst);
            *self.started_at.lock().unwrap_or_else(|p| p.into_inner()) = crate::log::now();
            self.pid
                .store(runtime.runtime.abort_handle().pid, Ordering::SeqCst);
            *slot = Some(runtime);
        }
        let runtime = &mut slot.as_mut().expect("started above").runtime;
        if let Some(snapshot) = snapshot {
            let changed = self
                .registry
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .as_ref()
                .is_none_or(|old| !Arc::ptr_eq(old, &snapshot));
            if changed {
                let sent = cardo_execution::worker::WorkerBackend::call_bounded(
                    runtime,
                    "registry.snapshot",
                    snapshot.to_json(),
                    deadline.saturating_duration_since(Instant::now()),
                );
                if let Err(error) = sent {
                    // The call was not sent. Its process is dead or was
                    // killed, so the next call starts another.
                    self.pid.store(0, Ordering::SeqCst);
                    *slot = None;
                    return Err(DispatchFailure {
                        code: error.code,
                        message: error.message,
                        details: error.details,
                    });
                }
                *self.registry.lock().unwrap_or_else(|p| p.into_inner()) = Some(snapshot);
            }
        }
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            return Err(refusal(
                codes::CALL_TIMEOUT,
                "handler deadline elapsed",
                "retry within the deadline",
            ));
        }
        match cardo_execution::worker::WorkerBackend::call_bounded(
            runtime, operation, input, timeout,
        ) {
            Ok(value) => Ok(value),
            Err(error) => {
                let timed_out = error.code == codes::RESOURCE_CURRENTNESS_UNAVAILABLE;
                let effect = call_effect(runtime.request_sent(), None);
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
                    let mut failed = refusal(
                        codes::PROGRAM_UNAVAILABLE,
                        &format!(
                            "the handler process of {} ended during {operation}: {}",
                            self.launch.name, error.message
                        ),
                        "read the kernel log for the handler's last lines; the next call starts it again",
                    );
                    failed.details["effect"] = json!(effect.as_str());
                    return Err(failed);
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

#[cfg(windows)]
pub(super) use cardo_core::platform::pid_runs as process_alive;
#[cfg(unix)]
pub(super) fn process_alive(pid: u32) -> bool {
    // Observe exit without consuming Child's wait status.
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let result = unsafe {
        libc::waitid(
            libc::P_PID,
            pid as libc::id_t,
            &mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        )
    };
    !((result == 0 && info.si_signo != 0)
        || (result < 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ECHILD)))
}

fn spawn(launch: &Launch) -> Result<(Running, Loaded), DispatchFailure> {
    spawn_before(launch, None)
}

fn spawn_before(
    launch: &Launch,
    deadline: Option<Instant>,
) -> Result<(Running, Loaded), DispatchFailure> {
    let unavailable = |message: String| {
        refusal(
            "handler_process_failed",
            &message,
            "check that the module's Python starts: PREFIX/lib/KERNEL/runtime.json names it for a kernel whose binary is PREFIX/bin/KERNEL, unless CARDO_PYTHON is set",
        )
    };
    let started = match deadline {
        Some(deadline) => WorkerRuntime::start_bounded(&launch.worker, &[], deadline),
        None => WorkerRuntime::start(&launch.worker, &[]),
    };
    let (mut runtime, _) = started.map_err(|error| {
        if error.code == "containment_unavailable" {
            return refusal(
                &error.code,
                &error.message,
                "allow nested jobs for the kernel",
            );
        }
        unavailable(format!(
            "the handler process of {} did not start: {error}",
            launch.name
        ))
    })?;
    let mut arguments = json!({"dir": launch.dir, "name": launch.name, "app":launch.app, "socket": launch.socket, "sources":launch.sources,"ledgers":launch.ledgers,
        "definitions": launch.definitions, "reserved": launch.reserved});
    let credential = launch.credentials.issue(
        &mut arguments,
        &launch.identity,
        Some(runtime.abort_handle().pid),
    );
    let answer = match deadline {
        Some(deadline) => cardo_execution::worker::WorkerBackend::call_bounded(
            &mut runtime,
            "handlers.load",
            arguments,
            deadline.saturating_duration_since(Instant::now()),
        ),
        None => runtime.call("handlers.load", arguments),
    }
    .map_err(|error| {
        unavailable(format!(
            "the handler process of {} did not load: {error}",
            launch.name
        ))
    })?;
    let list = |key: &str| answer[key].as_array().cloned().unwrap_or_default();
    Ok((
        Running {
            runtime,
            _credential: credential,
        },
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
    registry: Option<Arc<cardo_core::RegistrySnapshot>>,
    fork: Option<ContextualCallFactory>,
}

impl Call {
    pub(crate) fn new(process: Arc<HandlerProcess>) -> Call {
        Call {
            process,
            admitted: false,
            registry: None,
            fork: None,
        }
    }
}

impl WorkerCall for Call {
    fn owner_context(&mut self, name: &str, announcer: cardo_runtime::core_adapter::Announcer) {
        let calls = self.process.launch.calls.for_owner(name, announcer);
        self.fork = Some(super::long::factory(
            self.process.launch.clone(),
            &self.process.operations,
            calls,
            self.process.launch.sources.clone(),
            self.process.launch.limit,
            cardo_execution::worker::WorkerAbort {
                pid: self.process.pid.load(Ordering::SeqCst),
            },
        ));
    }
    fn registry(
        &mut self,
        snapshot: Arc<cardo_core::RegistrySnapshot>,
        _timeout: Duration,
    ) -> Result<(), DispatchFailure> {
        self.registry = Some(snapshot);
        Ok(())
    }

    fn contextual_fork_factory(&self) -> Option<ContextualCallFactory> {
        Some(self.fork.as_ref().unwrap_or(&self.process.fork).clone())
    }
    fn migrate(
        &mut self,
        type_name: &str,
        from: u64,
        payload: Value,
        timeout: Duration,
    ) -> Option<Result<Value, DispatchFailure>> {
        self.process
            .migrate(type_name, from, payload, timeout, self.registry.clone())
    }

    fn call(
        &mut self,
        operation: &str,
        input: Value,
        timeout: Duration,
    ) -> Result<Value, DispatchFailure> {
        if self.process.draining.load(Ordering::SeqCst) {
            return Err(refusal(
                "directory_unloading",
                "module is unloading",
                "retry after loading",
            ));
        }
        self.process.admitted();
        self.admitted = true;
        self.process
            .call_context(operation, input, timeout, self.registry.clone(), false)
    }

    fn finished(&mut self) {
        if std::mem::take(&mut self.admitted) {
            self.process.finished();
        }
    }

    fn shutdown(&mut self) {} // Dirs owns the shared process lifetime.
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
