//! Command-bound operations (design `cardo-lattice-v1.md` §3.5.1): each
//! call is a tracked call that runs the binding's executable in a process
//! group of its own (`cardo_execution::command`).
//!
//! A module's worker is this module's [`Call`]: it forks a command call for
//! an operation a binding implements, and hands every other call to the
//! module's handler process, as a module with no bindings does. A call
//! captures its binding when it starts, so a reload that changes or removes
//! the binding leaves it running to its own end.

use super::interfaces::Binding;
use crate::calls::{Calls, Ticket};
use cardo_execution::command::{self, CommandSpec, Exit};
use cardo_runtime::core_adapter::{Announcer, CallCancel, ContextualCallFactory, WorkerCall};
use cardo_runtime::service::DispatchFailure;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

const STDOUT_CAP: usize = 16 * 1024 * 1024;
const STDERR_TAIL: usize = 2048;

/// One module generation's bindings.
pub(crate) struct Commands {
    pub(crate) name: String,
    pub(crate) bindings: BTreeMap<String, Arc<Binding>>,
    pub(crate) calls: Calls,
    pub(crate) limit: usize,
}

/// The owner's worker for a module with command bindings.
pub(crate) struct Call {
    commands: Arc<Commands>,
    calls: Calls,
    inner: Option<Box<dyn WorkerCall>>,
}

impl Call {
    pub(crate) fn new(commands: Arc<Commands>, inner: Option<Box<dyn WorkerCall>>) -> Call {
        Call {
            calls: commands.calls.clone(),
            commands,
            inner,
        }
    }
}

impl WorkerCall for Call {
    fn owner_context(&mut self, name: &str, announcer: Announcer) {
        self.calls = self.commands.calls.for_owner(name, announcer.clone());
        if let Some(inner) = &mut self.inner {
            inner.owner_context(name, announcer);
        }
    }

    fn registry(
        &mut self,
        snapshot: Arc<cardo_core::RegistrySnapshot>,
        timeout: Duration,
    ) -> Result<(), DispatchFailure> {
        match &mut self.inner {
            Some(inner) => inner.registry(snapshot, timeout),
            None => Ok(()),
        }
    }

    fn call(
        &mut self,
        operation: &str,
        input: Value,
        timeout: Duration,
    ) -> Result<Value, DispatchFailure> {
        match &mut self.inner {
            Some(inner) => inner.call(operation, input, timeout),
            None => Err(DispatchFailure {
                code: "program_unavailable".into(),
                message: format!("{operation} has no handler in {}", self.commands.name),
                details: json!({"effect": "none"}),
            }),
        }
    }

    fn contextual_fork_factory(&self) -> Option<ContextualCallFactory> {
        let inner = self
            .inner
            .as_ref()
            .and_then(|inner| inner.contextual_fork_factory());
        let commands = self.commands.clone();
        let calls = self.calls.clone();
        Some(Arc::new(move |op, caller, command| {
            let Some(binding) = commands.bindings.get(op) else {
                return match &inner {
                    Some(inner) => inner(op, caller, command),
                    None => Ok(None),
                };
            };
            let ticket = calls.with_command(command).admit(
                &commands.name,
                op,
                caller,
                commands.limit,
                binding.timeout,
                binding.terms,
            )?;
            Ok(Some(Box::new(Run {
                binding: binding.clone(),
                ticket,
            }) as Box<dyn WorkerCall>))
        }))
    }

    fn migrate(
        &mut self,
        type_name: &str,
        from: u64,
        payload: Value,
        timeout: Duration,
    ) -> Option<Result<Value, DispatchFailure>> {
        self.inner
            .as_mut()?
            .migrate(type_name, from, payload, timeout)
    }

    fn finished(&mut self) {
        if let Some(inner) = &mut self.inner {
            inner.finished();
        }
    }

    fn shutdown(&mut self) {
        if let Some(inner) = &mut self.inner {
            inner.shutdown();
        }
    }
}

/// One command call.
struct Run {
    binding: Arc<Binding>,
    ticket: Arc<Ticket>,
}

impl WorkerCall for Run {
    fn call_cancel(&self) -> Option<CallCancel> {
        Some(self.ticket.cancel_handle())
    }

    fn call(
        &mut self,
        operation: &str,
        input: Value,
        _: Duration,
    ) -> Result<Value, DispatchFailure> {
        self.ticket.deadline();
        let result = self
            .ticket
            .start()
            .and_then(|()| run(operation, &self.binding, &self.ticket, &input["arguments"]));
        self.ticket.finish(result)
    }

    fn shutdown(&mut self) {}
}

fn run(
    operation: &str,
    binding: &Binding,
    ticket: &Arc<Ticket>,
    arguments: &Value,
) -> Result<Value, DispatchFailure> {
    let arguments = if arguments.is_object() {
        arguments.clone()
    } else {
        json!({})
    };
    let spec = CommandSpec {
        argv: binding.argv(&arguments),
        stdin: binding
            .stdin_args
            .then(|| serde_json::to_vec(&arguments).expect("arguments serialize")),
        cwd: binding.cwd.clone(),
        env: binding.env.clone(),
        stdout_cap: STDOUT_CAP,
        stderr_tail: STDERR_TAIL,
    };
    let after = binding.terms.after_unknown();
    let output = command::run(spec, |abort| ticket.bind(abort)).map_err(|error| {
        refusal(
            operation,
            if error.kind() == std::io::ErrorKind::Unsupported && cfg!(windows) {
                "unsupported_platform"
            } else {
                "command_failed"
            },
            format!("the command did not start: {error}"),
            json!({"effect": "none"}),
            "check the binding's executable and cwd exist and the executable is runnable",
        )
    })?;
    let stderr_tail = String::from_utf8_lossy(&output.stderr).into_owned();
    if output.overflowed {
        return Err(refusal(
            operation,
            "command_output_invalid",
            format!("stdout passed {STDOUT_CAP} bytes; the command was killed"),
            json!({"effect": "unknown", "stderr_tail": stderr_tail}),
            &format!("write one JSON object to stdout; {after}"),
        ));
    }
    let code = match output.exit {
        Exit::Code(code) => code,
        Exit::Signal(signal) => {
            return Err(refusal(
                operation,
                "command_failed",
                format!("the command died by signal {signal}"),
                json!({"signal": signal, "stderr_tail": stderr_tail, "effect": "unknown"}),
                &format!("read the stderr tail; {after}"),
            ));
        }
    };
    let invalid = |why: String| {
        refusal(
            operation,
            "command_output_invalid",
            format!("exit {code}: {why}"),
            json!({"exit_code": code, "stderr_tail": stderr_tail, "effect": "unknown"}),
            &format!("make the command print exactly one JSON object; {after}"),
        )
    };
    if binding.ok_exit.contains(&code) {
        return match serde_json::from_slice::<Value>(&output.stdout) {
            Ok(value @ Value::Object(_)) => Ok(json!({"value": value})),
            Ok(_) => Err(invalid("stdout is JSON but not an object".into())),
            Err(error) => Err(invalid(format!("stdout is not one JSON object: {error}"))),
        };
    }
    if binding.refuse_exit.contains(&code) {
        let parsed: Value = serde_json::from_slice(&output.stdout)
            .map_err(|error| invalid(format!("stdout is not one JSON object: {error}")))?;
        let error = parsed
            .as_object()
            .filter(|o| o.len() == 1)
            .and_then(|o| o.get("error"))
            .and_then(Value::as_object)
            .ok_or_else(|| {
                invalid("a refusal is {\"error\": {code, message, details?, effect?}}".into())
            })?;
        if let Some(key) = error
            .keys()
            .find(|k| !["code", "message", "details", "effect"].contains(&k.as_str()))
        {
            return Err(invalid(format!("a refusal's error has no field {key:?}")));
        }
        let (Some(refused), Some(message)) = (
            error.get("code").and_then(Value::as_str),
            error.get("message").and_then(Value::as_str),
        ) else {
            return Err(invalid(
                "a refusal's error needs a string code and message".into(),
            ));
        };
        if !binding.errors.contains(refused) {
            return Err(invalid(format!(
                "the command refused {refused:?}, which {operation}'s definition does not list in errors"
            )));
        }
        let mut details = match error.get("details") {
            None => json!({}),
            Some(details @ Value::Object(_)) => details.clone(),
            Some(_) => return Err(invalid("a refusal's details is not an object".into())),
        };
        details["effect"] = match error.get("effect").and_then(Value::as_str) {
            None | Some("unknown") => json!("unknown"),
            Some("none") => json!("none"),
            Some(other) => return Err(invalid(format!("effect {other:?} is not none or unknown"))),
        };
        details["violations"] = json!([{"path": operation, "rule": refused, "message": message,
        "fix": if details["effect"] == "none" {
            "the command says nothing landed; fix what the message names and call again"
        } else {
            after
        }}]);
        return Err(DispatchFailure {
            code: refused.into(),
            message: message.into(),
            details,
        });
    }
    Err(refusal(
        operation,
        "command_failed",
        format!("the command exited {code}"),
        json!({"exit_code": code, "stderr_tail": stderr_tail, "effect": "unknown"}),
        &format!("read the stderr tail; {after}"),
    ))
}

/// The refusal's message names the operation; its one violation's path
/// does, so the violation's message does not name it again.
fn refusal(
    operation: &str,
    code: &str,
    message: String,
    mut details: Value,
    fix: &str,
) -> DispatchFailure {
    details["violations"] =
        json!([{"path": operation, "rule": code, "message": message, "fix": fix}]);
    DispatchFailure {
        code: code.into(),
        message: format!("{operation}: {message}"),
        details,
    }
}
