//! Rust long handlers, on the same independent call path as modules' long
//! operations.
use crate::calls::{Calls, Ticket};
use crate::{Cancel, Failure};
use cardo_core::{OperationDeclaration, OperationFences};
use cardo_runtime::core_adapter::WorkerCall;
use cardo_runtime::guard::{self, Effect};
use cardo_runtime::service::{DispatchFailure, KernelClient};
use serde_json::{Value, json};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// A Rust handler that runs as an independent call with its own deadline. It
/// must honour [`LongCall::cancel`], since a Rust thread cannot be killed. One
/// that takes a graph must be a read, and is given a snapshot of it.
#[derive(Clone)]
pub struct Long {
    pub(crate) declaration: OperationDeclaration,
    handler: Arc<dyn Fn(&LongCall) -> Result<Value, Failure> + Send + Sync>,
}
/// One call of a [`Long`] handler.
pub struct LongCall {
    /// Who is calling, as the kernel admitted it.
    pub caller: Option<Value>,
    /// The arguments, checked against the input schema.
    pub args: Value,
    /// The graph as it was when the call started; `None` with no graph.
    pub snapshot: Option<Value>,
    /// The in-process client of the owner that runs this handler.
    pub app: KernelClient,
    /// Set when the call is cancelled, passes its deadline, or its caller
    /// disconnects.
    pub cancel: Cancel,
    ticket: Arc<Ticket>,
}
impl LongCall {
    /// Announces `value` as a `call.progress` event.
    pub fn progress(&self, value: Value) {
        self.ticket.progress(value);
    }
}
impl Long {
    /// A handler for `declaration`, which is marked `long` and `holds` with
    /// `timeout` as its deadline. The start refuses a zero timeout and a write
    /// that takes a graph.
    pub fn new(
        mut declaration: OperationDeclaration,
        timeout: Duration,
        handler: impl Fn(&LongCall) -> Result<Value, Failure> + Send + Sync + 'static,
    ) -> Self {
        declaration.long = true;
        declaration.holds = true;
        declaration.timeout = Some(timeout.as_secs_f64());
        Self {
            declaration,
            handler: Arc::new(handler),
        }
    }
    pub(crate) fn validate(&self) -> Result<(), Failure> {
        if self.declaration.name.starts_with("kernel.")
            || self.declaration.name.starts_with("call.")
        {
            return Err(Failure::new(
                "duplicate_operation",
                "a long handler names a kernel operation",
                "leave kernel.* and call.* to cardo",
            ));
        }
        if self.declaration.effect.is_write() && self.declaration.fences != OperationFences::None {
            return Err(Failure::new(
                "long_write",
                "a long handler may not hold a graph write lane",
                "declare a read or an unfenced operation and call a short write through LongCall::app",
            ));
        }
        if !self
            .declaration
            .timeout
            .is_some_and(|v| Duration::try_from_secs_f64(v).is_ok_and(|d| !d.is_zero()))
        {
            return Err(Failure::new(
                "invalid_timeout",
                "long timeout must be positive and finite",
                "declare a positive timeout in seconds",
            ));
        }
        Ok(())
    }
    pub(crate) fn worker(
        &self,
        calls: Calls,
        client: Arc<OnceLock<KernelClient>>,
        limit: usize,
    ) -> Box<dyn WorkerCall> {
        Box::new(RustWorker {
            handler: self.clone(),
            calls,
            client,
            limit,
            ticket: None,
        })
    }
}
struct RustWorker {
    handler: Long,
    calls: Calls,
    client: Arc<OnceLock<KernelClient>>,
    limit: usize,
    ticket: Option<Arc<Ticket>>,
}
impl WorkerCall for RustWorker {
    fn call_cancel(&self) -> Option<cardo_runtime::core_adapter::CallCancel> {
        self.ticket.as_ref().map(|ticket| ticket.cancel_handle())
    }
    fn contextual_fork_factory(
        &self,
    ) -> Option<cardo_runtime::core_adapter::ContextualCallFactory> {
        let handler = self.handler.clone();
        let calls = self.calls.clone();
        let client = self.client.clone();
        let limit = self.limit;
        Some(Arc::new(move |op, caller, command| {
            let calls = calls.with_command(command);
            let ticket = calls.admit(
                "rust",
                op,
                caller,
                limit,
                Duration::from_secs_f64(handler.declaration.timeout.unwrap()),
                crate::calls::Terms::of(&handler.declaration, "timeout"),
            )?;
            Ok(Some(Box::new(RustWorker {
                handler: handler.clone(),
                calls: calls.clone(),
                client: client.clone(),
                limit,
                ticket: Some(ticket),
            })))
        }))
    }
    fn call(&mut self, op: &str, input: Value, _: Duration) -> Result<Value, DispatchFailure> {
        let ticket = self.ticket.as_ref().expect("independent Rust call").clone();
        ticket.deadline();
        let result = ticket.start().and_then(|()| {
            let call = LongCall {
                caller: input.get("caller").filter(|v| !v.is_null()).cloned(),
                args: input["arguments"].clone(),
                snapshot: input.get("snapshot").cloned(),
                app: self.client.get().expect("owner started").clone(),
                cancel: ticket.token(),
                ticket: ticket.clone(),
            };
            match guard::guarded(op, || (self.handler.handler)(&call)) {
                Ok(Ok(value)) => self
                    .handler
                    .declaration
                    .output
                    .check(&value, "output")
                    .map(|()| json!({"value":value}))
                    .map_err(|v| {
                        let mut failure = cardo_runtime::core_adapter::output_refused(v);
                        if self.handler.declaration.effect.is_write() {
                            failure.details["effect"] = json!("unknown");
                        }
                        failure
                    }),
                Ok(Err(failure)) => Err(failure.refusal("")),
                Err(panic) => Err(panic.refusal(op, Effect::Unknown)),
            }
        });
        ticket.finish(result)
    }
    fn shutdown(&mut self) {}
}
