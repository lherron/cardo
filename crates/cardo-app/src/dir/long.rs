//! One process for one long call, independent of the directory's worker.
use super::process::Launch;
use crate::calls::{Calls, Terms, Ticket};
use cardo_execution::worker::{WorkerAbort, WorkerRuntime};
use cardo_runtime::core_adapter::{ContextualCallFactory, WorkerCall};
use cardo_runtime::service::DispatchFailure;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

pub(super) fn factory(
    launch: Launch,
    operations: &[Value],
    calls: Calls,
    sources: Value,
    limit: usize,
    handler_abort: WorkerAbort,
) -> ContextualCallFactory {
    let timeouts: BTreeMap<String, (Duration, Terms)> = operations
        .iter()
        .filter(|op| op["long"] == true)
        .filter_map(|op| {
            Some((
                op["name"].as_str()?.into(),
                (
                    Duration::try_from_secs_f64(op["timeout"].as_f64()?).ok()?,
                    Terms {
                        read: op["effect"] == "read",
                        keyed: op["idempotency"].is_object(),
                        deadline: "timeout",
                    },
                ),
            ))
        })
        .collect();
    Arc::new(move |op, caller, command| {
        let Some((timeout, terms)) = timeouts.get(op) else {
            return Ok(None);
        };
        let calls = calls.with_command(command);
        let ticket = calls.admit(&launch.name, op, caller, limit, *timeout, *terms)?;
        Ok(Some(Box::new(Process {
            launch: launch.clone(),
            sources: sources.clone(),
            handler_abort,
            ticket,
            registry: None,
        })))
    })
}
struct Process {
    launch: Launch,
    sources: Value,
    handler_abort: WorkerAbort,
    ticket: Arc<Ticket>,
    registry: Option<Arc<cardo_core::RegistrySnapshot>>,
}
impl WorkerCall for Process {
    fn registry(
        &mut self,
        snapshot: Arc<cardo_core::RegistrySnapshot>,
        _: Duration,
    ) -> Result<(), DispatchFailure> {
        self.registry = Some(snapshot);
        Ok(())
    }

    fn call_cancel(&self) -> Option<cardo_runtime::core_adapter::CallCancel> {
        Some(self.ticket.cancel_handle())
    }
    fn call(
        &mut self,
        operation: &str,
        input: Value,
        _: Duration,
    ) -> Result<Value, DispatchFailure> {
        self.ticket.deadline();
        let result = self.ticket.start().and_then(|()| {
            let mut config = self.launch.worker.clone();
            config.module = "cardo.long_handlers".into();
            let (mut runtime, _) = WorkerRuntime::start(&config, &[]).map_err(failed)?;
            self.ticket.bind(runtime.abort_handle());
            let ticket = self.ticket.clone();
            runtime.progress(move |value| ticket.progress(value));
            let mut arguments = json!({"dir": self.launch.dir, "name":self.launch.name,"app":self.launch.app,
                "socket":self.launch.socket,"independent":true,"sources":self.sources,"ledgers":self.launch.ledgers,
                "definitions":self.launch.definitions,"reserved":self.launch.reserved});
            let _credential = self.launch.credentials.issue(&mut arguments, &self.launch.identity, Some(runtime.abort_handle().pid));
            let loaded = runtime.call("handlers.load", arguments).map_err(failed)?;
            if loaded["violations"]
                .as_array()
                .is_some_and(|v| !v.is_empty())
            {
                return Err(DispatchFailure {
                    code: "program_unavailable".into(),
                    message: "the captured handler generation did not load".into(),
                    details: loaded,
                });
            }
            if let Some(registry) = &self.registry {
                runtime.call("registry.snapshot", registry.to_json()).map_err(failed)?;
            }
            // The ticket's deadline/cancel kills this call's process group.
            // Drop reaps the worker before the call ends or cancel is acknowledged.
            runtime.call(operation, input).map_err(|error| {
                let died = error.is_transport_failure();
                let mut failure = failed(error);
                if died {
                    let effect = cardo_runtime::guard::call_effect(runtime.request_sent(), None);
                    failure.details["effect"] = json!(effect.as_str());
                }
                failure
            })
        });
        let result = self.ticket.finish(result);
        if result.as_ref().is_err_and(|e| e.code == "call_timeout")
            && cardo_runtime::redproof::broken("long_timeout_restarts_handler")
        {
            self.handler_abort.kill();
        }
        result
    }
    fn shutdown(&mut self) {}
}
fn failed(error: cardo_execution::ExecutionError) -> DispatchFailure {
    DispatchFailure {
        code: error.details["extension_code"]
            .as_str()
            .unwrap_or(&error.code)
            .into(),
        message: error.message,
        details: error
            .details
            .get("extension_details")
            .cloned()
            .unwrap_or(error.details),
    }
}
