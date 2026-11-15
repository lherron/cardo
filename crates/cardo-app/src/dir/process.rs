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

use cardo_execution::codes;
use cardo_execution::worker::{WorkerConfiguration, WorkerRuntime};
use cardo_runtime::core_adapter::WorkerCall;
use cardo_runtime::service::DispatchFailure;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// What the process is started with and loads.
#[derive(Clone)]
pub(crate) struct Launch {
    pub(crate) worker: WorkerConfiguration,
    pub(crate) name: String,
    pub(crate) dir: PathBuf,
    /// The kernel's own socket: a handler that connects to it is refused
    /// `reentrant_call`.
    pub(crate) socket: Option<PathBuf>,
}

pub(crate) struct HandlerProcess {
    launch: Launch,
    runtime: Mutex<Option<WorkerRuntime>>,
    in_flight: AtomicUsize,
    draining: AtomicBool,
}

/// The declarations a fresh process loaded.
pub(crate) struct Loaded {
    pub(crate) operations: Vec<Value>,
    pub(crate) violations: Vec<Value>,
}

impl HandlerProcess {
    /// Starts the process and loads the directory's handlers.
    pub(crate) fn start(launch: Launch) -> Result<(Arc<HandlerProcess>, Loaded), DispatchFailure> {
        let (runtime, loaded) = spawn(&launch)?;
        let process = HandlerProcess {
            launch,
            runtime: Mutex::new(Some(runtime)),
            in_flight: AtomicUsize::new(0),
            draining: AtomicBool::new(false),
        };
        Ok((Arc::new(process), loaded))
    }

    /// Refuses new calls; true once none is running.
    pub(crate) fn drain(&self) -> bool {
        self.draining.store(true, Ordering::SeqCst);
        self.in_flight.load(Ordering::SeqCst) == 0
    }

    pub(crate) fn pid(&self) -> Option<u32> {
        let runtime = self.runtime.try_lock().ok()?;
        runtime
            .as_ref()
            .and_then(cardo_execution::worker::WorkerBackend::abort_pid)
    }

    pub(crate) fn stop(&self) {
        if let Some(mut runtime) = self
            .runtime
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take()
        {
            runtime.worker_shutdown();
        }
    }

    fn call(
        &self,
        operation: &str,
        input: Value,
        timeout: Duration,
    ) -> Result<Value, DispatchFailure> {
        if self.draining.load(Ordering::SeqCst) {
            return Err(refusal(
                "directory_unloading",
                &format!("directory {} is unloading", self.launch.name),
                &format!(
                    "load the directory again with `cardo <mount> load {}`",
                    self.launch.dir.display()
                ),
            ));
        }
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        let answer = self.call_inner(operation, input, timeout);
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        answer
    }

    fn call_inner(
        &self,
        operation: &str,
        input: Value,
        timeout: Duration,
    ) -> Result<Value, DispatchFailure> {
        let mut slot = self
            .runtime
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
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
                    *slot = None;
                }
                if timed_out {
                    return Err(refusal(
                        codes::CALL_TIMEOUT,
                        &format!("{operation} passed its {} ms deadline", timeout.as_millis()),
                        "make the handler answer within the call deadline; its process was restarted",
                    ));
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
                let details = match error.details.get("extension_details") {
                    Some(details) if details.is_object() => details.clone(),
                    _ => json!({"violations": [{"path": "", "rule": code, "message": error.message,
                        "fix": "read the kernel log for the handler's traceback"}]}),
                };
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
            json!({"dir": launch.dir, "name": launch.name, "socket": launch.socket}),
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
pub(crate) struct Call(pub(crate) Arc<HandlerProcess>);

impl WorkerCall for Call {
    fn call(
        &mut self,
        operation: &str,
        input: Value,
        timeout: Duration,
    ) -> Result<Value, DispatchFailure> {
        self.0.call(operation, input, timeout)
    }

    fn shutdown(&mut self) {
        self.0.stop();
    }
}

/// `operations/*.py` under `dir`, so a directory with no Python starts no
/// process.
pub(crate) fn has_python(dir: &Path) -> bool {
    std::fs::read_dir(dir.join("operations")).is_ok_and(|entries| {
        entries
            .flatten()
            .any(|entry| entry.path().extension().is_some_and(|ext| ext == "py"))
    })
}
