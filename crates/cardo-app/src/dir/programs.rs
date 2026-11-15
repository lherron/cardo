//! Startup contribution and the existing sourced-call bridge for programs.
use super::lock;
use crate::parts::send;
use cardo_execution::program::{Contributions, ProgramCaller};
use cardo_runtime::core_adapter::WorkerCall;
use cardo_runtime::service::{DispatchFailure, KernelClient};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

pub(super) type Staged = Arc<Mutex<BTreeMap<String, ProgramCaller>>>;

pub(super) fn contribute(client: KernelClient, staged: Staged, provider: String) -> Contributions {
    Arc::new(move |mut operations, caller| {
        // In-process registry calls use the kernel's internal graph spelling.
        for op in operations
            .as_array_mut()
            .ok_or("operations must be an array")?
        {
            if op["fences"] == "graph" {
                op["fences"] = json!("document");
            }
        }
        let discovery = send(&client, "registry.discover", json!({"protocol": 3}))
            .map_err(|e| format!("program discovery: {e:?}"))?;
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
        lock(&staged).insert(provider.clone(), caller);
        let result = send(
            &client,
            if exists {
                "registry.reload"
            } else {
                "registry.enable"
            },
            json!({"provider": provider, "version": "1", "operations": operations}),
        );
        lock(&staged).remove(&provider);
        result
            .map(|_| ())
            .map_err(|e| format!("program contribution {provider}: {e:?}"))
    })
}

pub(super) struct Call(pub(super) ProgramCaller);
impl WorkerCall for Call {
    fn call(
        &mut self,
        operation: &str,
        input: Value,
        timeout: Duration,
    ) -> Result<Value, DispatchFailure> {
        let (send, receive) = mpsc::sync_channel(1);
        self.0.call(operation, input, timeout, move |outcome| {
            let _ = send.send(outcome);
        });
        receive
            .recv()
            .unwrap_or(Err(cardo_execution::program::CallError::Unavailable))
            .map_err(|error| {
                let error = error.into_object();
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
            })
    }
    // Lifecycle belongs to the directory. Replacing this binding at a warm
    // start must not stop the just-started child.
    fn shutdown(&mut self) {}
}
