//! Startup contribution and the existing sourced-call bridge for programs.
use super::{Checked, Dirs, Origin, Program, Refused, lock, violation};
use crate::authoring::ModuleEvent;
use crate::parts::send;
use cardo_execution::program::{
    CallError, ContributionError, Contributions, ProgramCaller, ProgramEvent, ProgramProcess,
    ProgramSpec,
};
use cardo_runtime::core_adapter::WorkerCall;
use cardo_runtime::service::{CommandOutcome, DispatchFailure, KernelClient, RequestOutcome};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

pub(super) type Staged = Arc<Mutex<BTreeMap<String, Call>>>;

pub(super) fn contribute(
    client: KernelClient,
    staged: Staged,
    (provider, module_name): (String, String),
    deadlines: BTreeMap<String, Duration>,
    module: Option<(PathBuf, String)>,
) -> Contributions {
    let deadlines = Arc::new(deadlines);
    Arc::new(move |mut operations, caller| {
        // In-process registry calls use the kernel's internal graph spelling.
        for op in operations
            .as_array_mut()
            .ok_or_else(|| ContributionError::Unavailable("operations must be an array".into()))?
        {
            if op["fences"] == "graph" {
                op["fences"] = json!("document");
            }
        }
        if let Some((dir, mount)) = &module {
            let violations = super::command_name_violations(mount, operations.as_array().unwrap());
            if !violations.is_empty() {
                return Err(ContributionError::Refused(
                    Refused::new(dir, violations).row(),
                ));
            }
        }
        let discovery = send(&client, "registry.discover", json!({"protocol": 3}))
            .map_err(|e| ContributionError::Unavailable(format!("program discovery: {e:?}")))?;
        let exists = discovery["providers"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|p| p["name"] == provider);
        // A program with no operations contributes no provider. In
        // particular, starting an ordinary background loop must not move
        // discovery after its directory's load already answered.
        if !exists && operations.as_array().is_some_and(Vec::is_empty) {
            return Ok(());
        }
        lock(&staged).insert(provider.clone(), Call(caller, deadlines.clone()));
        let result = send(
            &client,
            if exists {
                "registry.reload"
            } else {
                "registry.enable"
            },
            json!({"provider": provider, "version": "1", "module": module_name,
                   "operations": operations}),
        );
        lock(&staged).remove(&provider);
        result.map(|_| ()).map_err(|error| match (error, &module) {
            (
                crate::parts::Failed::Outcome(RequestOutcome::Command(CommandOutcome::Refused {
                    failure,
                })),
                Some((dir, _)),
            ) if matches!(
                failure.code.as_str(),
                "activation_refused"
                    | "schema_refused"
                    | "duplicate_operation"
                    | "name_reserved"
                    | "definition_mismatch"
            ) =>
            {
                ContributionError::Refused(
                    Refused::from_failure(dir, failure, &provider, "fix the program declarations")
                        .row(),
                )
            }
            (error, _) => ContributionError::Unavailable(format!(
                "program contribution {provider}: {error:?}"
            )),
        })
    })
}

#[derive(Clone)]
pub(super) struct Call(ProgramCaller, Arc<BTreeMap<String, Duration>>);
impl Call {
    fn enqueue(
        &self,
        operation: String,
        input: Value,
        timeout: Duration,
        done: cardo_runtime::core_adapter::CallCompletion,
    ) {
        let timeout = self.1.get(&operation).copied().unwrap_or(timeout);
        self.0
            .call(operation.clone(), input, timeout, move |outcome| {
                done(outcome.map_err(|error| program_failure(error, &operation, timeout)));
            });
    }
}

impl WorkerCall for Call {
    fn queued_calls(&self) -> Option<cardo_runtime::core_adapter::QueuedCalls> {
        let call = self.clone();
        Some(Arc::new(move |operation, input, timeout, done| {
            call.enqueue(operation, input, timeout, done);
        }))
    }

    fn call(
        &mut self,
        operation: &str,
        input: Value,
        timeout: Duration,
    ) -> Result<Value, DispatchFailure> {
        let (send, receive) = mpsc::sync_channel(1);
        self.enqueue(
            operation.to_owned(),
            input,
            timeout,
            Box::new(move |outcome| {
                let _ = send.send(outcome);
            }),
        );
        receive
            .recv()
            .unwrap_or_else(|_| Err(program_failure(CallError::Interrupted, operation, timeout)))
    }

    // The host owns the supervisor across registry generations.
    fn shutdown(&mut self) {}
}

fn program_failure(error: CallError, operation: &str, timeout: Duration) -> DispatchFailure {
    if error == CallError::Timeout {
        let within = format!("did not answer within {} ms", timeout.as_millis());
        return DispatchFailure {
            code: "call_timeout".into(),
            details: json!({"effect":"unknown", "violations":[violation(
                operation, "call_timeout", &within, "inspect its effect before retrying",
            )]}),
            message: format!("{operation} {within}"),
        };
    }
    let effect = match &error {
        CallError::Unavailable => Some("none"),
        CallError::Interrupted | CallError::Timeout => Some("unknown"),
        CallError::Handler(_) => None,
    };
    let mut error = error.into_object();
    if let Some(effect) = effect {
        error["details"] = json!({"effect":effect});
    }
    DispatchFailure {
        code: error["code"]
            .as_str()
            .unwrap_or("program_unavailable")
            .into(),
        message: error["message"]
            .as_str()
            .unwrap_or("the program is unavailable; wait for its restart")
            .into(),
        details: error.get("details").cloned().unwrap_or(json!({})),
    }
}

pub(super) fn log(level: &str, event: ModuleEvent, data: Value) {
    cardo_runtime::perf::emit_log(json!({
        "ts": crate::log::now(), "level": level, "component": "modules",
        "event": event.as_str(), "data": data,
    }));
}

pub(super) fn log_refused(name: &str, refused: &Value) {
    log(
        "warn",
        ModuleEvent::Refused,
        json!({
            "name": name, "code": refused["code"], "message": refused["message"],
            "fix": refused["violations"][0]["fix"],
        }),
    );
}

pub(super) fn log_ignored(name: &str, path: &std::path::Path, reason: &str) {
    log(
        "info",
        ModuleEvent::Ignored,
        json!({"name": name, "path": path, "reason": reason}),
    );
}

pub(super) fn log_process(name: &str, event: &ProgramEvent) {
    let reason = event.reason.unwrap_or("exited");
    if let Some(exit) = &event.exit {
        if matches!(reason, "call_timeout" | "silent" | "violation") {
            let mut data = json!({"name": name, "pid": exit.pid, "reason": reason});
            if let Some(ms) = exit.deadline_ms {
                data["deadline_ms"] = json!(ms);
            }
            log("warn", ModuleEvent::Killed, data);
        }
        let mut data = json!({"name": name, "pid": exit.pid, "stderr_tail": exit.stderr_tail});
        if let Some(status) = exit.status {
            data["status"] = json!(status);
        }
        if let Some(signal) = exit.signal {
            data["signal"] = json!(signal);
        }
        // A stop the kernel asked for is not a crash, even when the grace
        // period ends in a kill (FF-23).
        if event.state == "stopped" {
            data.as_object_mut().map(|d| d.remove("stderr_tail"));
            log("info", ModuleEvent::Stopped, data);
        } else {
            log("info", ModuleEvent::Exited, data);
        }
    }
    if let Some(refused) = &event.refusal {
        log_refused(name, refused);
    } else if event.backoff_ms != 0 {
        log(
            "info",
            ModuleEvent::Restarted,
            json!({
                "name": name, "reason": reason, "backoff_ms": event.backoff_ms,
            }),
        );
    }
}

pub(super) fn log_loaded(name: &str, origin: Origin, generation: &Value) {
    log(
        "info",
        ModuleEvent::Loaded,
        json!({
            "name": name, "origin": origin.name(), "generation": generation,
        }),
    );
}

/// The directory an entry program imports from. Canonicalizing on Windows
/// yields `\\?\C:\...`; imports use the plain form, so `__file__` does too.
fn import_path(dir: &Path) -> std::path::PathBuf {
    #[cfg(windows)]
    if let Some(std::path::Component::Prefix(prefix)) = dir.components().next()
        && let std::path::Prefix::VerbatimDisk(_) = prefix.kind()
        && let Some(plain) = dir.to_str().and_then(|dir| dir.strip_prefix(r"\\?\"))
    {
        return plain.into();
    }
    dir.to_owned()
}

impl Dirs {
    /// Starts `programs/<stem>.py` under the supervisor; `updated` is
    /// called on each of its state changes.
    pub(super) fn start_program(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        dir: &Path,
        (stem, source): (&str, Vec<u8>),
        checked: &Checked,
        (origin, loaded): (Origin, Arc<std::sync::atomic::AtomicBool>),
        updated: impl Fn() + Send + Sync + 'static,
    ) -> Option<Program> {
        let client = client.owner_client()?;
        let pin = self.interpreter(dir).ok()?;
        let name = &checked.name;
        let identity_provider = if self.options.roots.contains(dir) {
            self.provider_name(name, dir)
        } else {
            name.clone()
        };
        let (entry, python_path, provider) = match stem.strip_prefix("entry:") {
            Some(entry) => (
                entry,
                import_path(dir),
                format!("{identity_provider}.entry.{entry}"),
            ),
            None => (
                stem,
                dir.join("programs"),
                format!("{identity_provider}.{stem}"),
            ),
        };
        let config = json!({"socket": self.socket, "mount": self.mount, "dir": dir,
                            "directory": name, "program": stem, "ledgers": self.ledgers.config(name),
                            "app": self.own_app(dir), "definitions": checked.definitions(),
                            "reserved": self.options.reserved});
        let deadlines = checked
            .interfaces
            .program_deadlines
            .iter()
            .map(|(name, deadline)| (name.clone(), deadline.unwrap_or(self.options.worker_call)))
            .collect();
        let credentials = self.credentials.clone();
        let identity = checked.module_identity();
        let module = name.clone();
        let discovery = client.clone();
        let process = ProgramProcess::start_scoped(
            ProgramSpec {
                contributions: Some(contribute(
                    client,
                    self.staged_programs.clone(),
                    (provider, name.clone()),
                    deadlines,
                    Some((dir.to_path_buf(), self.mount_name().into())),
                )),
                worker: pin.worker("cardo.program", &[python_path]),
                entry: entry.into(),
                config: Arc::new(move |_| Ok(config.clone())),
                initial_restarts: 0,
                alive_within: self.options.alive_within,
                stop_grace: self.options.stop_grace,
                updated: Arc::new(updated),
            },
            stem.starts_with("entry:").then(|| dir.to_owned()),
            move |config| Box::new(credentials.issue(config, &identity, None)),
            move |event| {
                log_process(&module, event);
                if event.state == "running"
                    && !loaded.swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    let generation =
                        super::send(&discovery, "registry.discover", json!({"protocol":3}))
                            .map(|catalog| catalog["generation"].clone())
                            .unwrap_or(Value::Null);
                    log_loaded(&module, origin, &generation);
                }
            },
        );
        Some(Program {
            name: stem.into(),
            process,
            last: json!({"state": "starting"}),
            refusal: None,
            source,
        })
    }
}
