//! Independent calls: admission, cancellation, progress and terminal events.
use cardo_execution::worker::WorkerAbort;
use cardo_runtime::core_adapter::{Announcement, Announcer};
use cardo_runtime::guard::Effect;
use cardo_runtime::service::DispatchFailure;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone, Default)]
pub(crate) struct Calls {
    inner: Arc<Mutex<State>>,
    announcer: Arc<Mutex<Option<Announcer>>>,
    owner: Option<String>,
    command: Option<cardo_runtime::service::CommandId>,
}
#[derive(Default)]
struct State {
    running: BTreeMap<String, Arc<Ticket>>,
    closed: BTreeSet<String>,
    stopped: bool,
}
struct Signal {
    reason: Option<&'static str>,
    abort: Option<WorkerAbort>,
    effect: Option<Effect>,
    started: bool,
    done: bool,
}
/// Tells a [`Long`](crate::Long) handler to stop: on a cancel, a timeout, or
/// the disconnect of the connection that made this call. Other connections
/// don't affect it.
#[derive(Clone)]
pub struct Cancel(Arc<Ticket>);
impl Cancel {
    /// Whether the call was cancelled, timed out or lost its caller.
    pub fn is_cancelled(&self) -> bool {
        self.0.signal.lock().expect("call signal").reason.is_some()
    }
    /// Wait until cancelled, timed out or left by the caller, without polling.
    pub fn wait(&self) {
        let signal = self.0.signal.lock().expect("call signal");
        drop(
            self.0
                .changed
                .wait_while(signal, |s| s.reason.is_none())
                .expect("call signal"),
        );
    }
    /// States what the call has done so far. If the call is interrupted, its
    /// refusal reports this effect.
    pub fn effect(&self, effect: Effect) {
        self.0.signal.lock().expect("call signal").effect = Some(effect);
    }
}
/// What a call's refusals tell its caller to do next: a read can simply
/// be repeated, and only an operation with an idempotency key has one to
/// repeat with. `deadline` names the field that set the call's timeout.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Terms {
    pub(crate) read: bool,
    pub(crate) keyed: bool,
    pub(crate) deadline: &'static str,
}

impl Terms {
    pub(crate) fn of(
        declaration: &cardo_core::OperationDeclaration,
        deadline: &'static str,
    ) -> Terms {
        Terms {
            read: declaration.effect == cardo_core::OperationEffect::Read,
            keyed: declaration.idempotency.is_some(),
            deadline,
        }
    }

    /// The fix for an outcome that may have taken effect.
    pub(crate) fn after_unknown(self) -> &'static str {
        if self.read {
            "the read can be repeated"
        } else if self.keyed {
            "read back what the operation changes before repeating it; a repeat with the same idempotency key answers idempotency_uncertain"
        } else {
            "read back what the operation changes before repeating it"
        }
    }
}

/// Seconds as a person writes them: `5 s`, `0.5 s`.
pub(crate) fn seconds(duration: Duration) -> String {
    format!("{} s", duration.as_secs_f64())
}

pub(crate) struct Ticket {
    pub(crate) id: String,
    op: String,
    dir: String,
    timeout: Duration,
    terms: Terms,
    started: Instant,
    signal: Mutex<Signal>,
    changed: Condvar,
    calls: Calls,
}
impl Calls {
    pub(crate) fn for_owner(&self, name: &str, announcer: Announcer) -> Self {
        Self {
            inner: self.inner.clone(),
            announcer: Arc::new(Mutex::new(Some(announcer))),
            owner: Some(name.into()),
            command: self.command,
        }
    }
    pub(crate) fn with_command(&self, command: cardo_runtime::service::CommandId) -> Self {
        Self {
            inner: self.inner.clone(),
            announcer: self.announcer.clone(),
            owner: self.owner.clone(),
            command: Some(command),
        }
    }
    fn emit(&self, kind: Announcement, mut detail: Value) {
        if let Some(command) = self.command {
            detail["__cardo_call_cause"] = json!(command);
        }
        if let Some(announcer) = &*self.announcer.lock().expect("announcer") {
            announcer.announce(kind, detail);
        }
    }
    pub(crate) fn admit(
        &self,
        dir: &str,
        op: &str,
        caller: &Value,
        limit: usize,
        timeout: Duration,
        terms: Terms,
    ) -> Result<Arc<Ticket>, DispatchFailure> {
        let mut state = self.inner.lock().expect("calls");
        if state.stopped || state.closed.contains(dir) {
            return Err(refused(
                "directory_unloading",
                "the call's module is stopping",
            ));
        }
        if state.running.values().filter(|c| c.dir == dir).count() >= limit {
            return Err(refused(
                "long_calls_full",
                "all long-call slots are occupied",
            ));
        }
        let call = Arc::new(Ticket {
            id: uuid::Uuid::new_v4().to_string(),
            op: op.into(),
            dir: dir.into(),
            timeout,
            terms,
            started: Instant::now(),
            signal: Mutex::new(Signal {
                reason: None,
                abort: None,
                effect: None,
                started: false,
                done: false,
            }),
            changed: Condvar::new(),
            calls: self.clone(),
        });
        state.running.insert(call.id.clone(), call.clone());
        self.emit(
            Announcement::CallStarted,
            json!({"call":call.id,"op":op,"caller":caller}),
        );
        Ok(call)
    }
    pub(crate) fn list(&self) -> Value {
        json!({"calls": self.inner.lock().expect("calls").running.values().map(|c| json!({"call":c.id,"op":c.op,"directory":c.dir,"elapsed_ms":c.started.elapsed().as_millis(),"timeout":c.timeout.as_secs_f64()})).collect::<Vec<_>>()})
    }
    pub(crate) fn cancel(&self, id: &str) -> Result<Value, DispatchFailure> {
        let call = self
            .inner
            .lock()
            .expect("calls")
            .running
            .get(id)
            .cloned()
            .ok_or_else(|| refused("call_unknown", "no running call has that id"))?;
        call.cancel("call_cancelled");
        if !cardo_runtime::redproof::broken("long_cancel_leaves_process") {
            call.join();
        }
        Ok(json!({"call":id,"cancelled":true}))
    }
    pub(crate) fn seal(&self, dir: &str) {
        self.inner.lock().expect("calls").closed.insert(dir.into());
    }
    pub(crate) fn close(&self, dir: Option<&str>) {
        let calls = {
            let mut state = self.inner.lock().expect("calls");
            if let Some(dir) = dir {
                state.closed.insert(dir.into());
            } else {
                state.stopped = true;
            }
            state
                .running
                .values()
                .filter(|c| dir.is_none_or(|dir| c.dir == dir))
                .cloned()
                .collect::<Vec<_>>()
        };
        for call in &calls {
            call.cancel("call_cancelled");
        }
        for call in calls {
            call.join();
        }
    }
    pub(crate) fn open(&self, dir: &str) {
        self.inner.lock().expect("calls").closed.remove(dir);
    }
}
impl Ticket {
    pub(crate) fn token(self: &Arc<Self>) -> Cancel {
        Cancel(self.clone())
    }
    pub(crate) fn start(&self) -> Result<(), DispatchFailure> {
        let mut signal = self.signal.lock().expect("call signal");
        if signal.reason.is_some() {
            return Err(self.failure(&signal));
        }
        signal.started = true;
        Ok(())
    }
    pub(crate) fn bind(&self, abort: WorkerAbort) {
        let mut signal = self.signal.lock().expect("call signal");
        if signal.reason.is_some() {
            abort.kill();
        }
        signal.abort = Some(abort);
    }
    pub(crate) fn progress(&self, value: Value) {
        self.calls.emit(
            Announcement::CallProgress,
            json!({"call":self.id,"value":value}),
        );
    }
    pub(crate) fn cancel(&self, reason: &'static str) {
        let mut signal = self.signal.lock().expect("call signal");
        if signal.done || signal.reason.is_some() {
            return;
        }
        signal.reason = Some(reason);
        if !(reason == "call_cancelled"
            && cardo_runtime::redproof::broken("long_cancel_leaves_process"))
            && let Some(abort) = &signal.abort
        {
            abort.kill();
        }
        self.changed.notify_all();
    }
    pub(crate) fn cancel_handle(self: &Arc<Self>) -> cardo_runtime::core_adapter::CallCancel {
        let call = self.clone();
        Arc::new(move || {
            call.cancel("call_cancelled");
            call.failure(&call.signal.lock().expect("call signal"))
        })
    }
    pub(crate) fn deadline(self: &Arc<Self>) {
        let call = self.clone();
        std::thread::spawn(move || {
            let signal = call.signal.lock().expect("call signal");
            let (signal, expired) = call
                .changed
                .wait_timeout_while(
                    signal,
                    call.timeout.saturating_sub(call.started.elapsed()),
                    |s| !s.done && s.reason.is_none(),
                )
                .expect("call signal");
            drop(signal);
            if expired.timed_out() {
                call.cancel("call_timeout");
            }
        });
    }
    fn failure(&self, signal: &Signal) -> DispatchFailure {
        let code = signal.reason.unwrap_or("call_cancelled");
        let message = if code == "call_timeout" {
            format!(
                "{} did not answer within its {} of {} and was stopped",
                self.op,
                self.terms.deadline,
                seconds(self.timeout)
            )
        } else {
            format!("{} was cancelled", self.op)
        };
        let mut failure = DispatchFailure {
            code: code.into(),
            message,
            details: json!({}),
        };
        self.interruption_details(&mut failure, signal);
        failure
    }
    fn interruption_details(&self, error: &mut DispatchFailure, signal: &Signal) {
        if !error.details.is_object() {
            error.details = json!({});
        }
        if error.details.get("effect").is_none() {
            error.details["effect"] =
                json!(cardo_runtime::guard::call_effect(signal.started, signal.effect).as_str());
        }
        let fix = if error.details["effect"] == "none" {
            "the call did not run and can be repeated"
        } else {
            self.terms.after_unknown()
        };
        // The violation's path names the operation; its message does not
        // name it again.
        let message = error
            .message
            .strip_prefix(&self.op)
            .map(|rest| rest.trim_start_matches(':').trim_start())
            .filter(|rest| !rest.is_empty())
            .unwrap_or(&error.message)
            .to_owned();
        error.details["call"] = json!(self.id);
        error.details["violations"] = json!([{
            "path": self.op, "rule": error.code, "message": message, "fix": fix
        }]);
    }
    pub(crate) fn finish(
        &self,
        result: Result<Value, DispatchFailure>,
    ) -> Result<Value, DispatchFailure> {
        let mut signal = self.signal.lock().expect("call signal");
        let mut result = if signal.reason.is_some() {
            Err(self.failure(&signal))
        } else {
            result
        };
        if let Err(error) = &mut result
            && matches!(error.code.as_str(), "call_cancelled" | "call_timeout")
        {
            self.interruption_details(error, &signal);
        }
        self.calls
            .inner
            .lock()
            .expect("calls")
            .running
            .remove(&self.id);
        self.calls.emit(Announcement::CallEnded, json!({"call":self.id,"outcome": match &result { Ok(_) => "succeeded", Err(e) => &e.code }}));
        signal.done = true;
        self.changed.notify_all();
        result
    }
    fn join(&self) {
        let signal = self.signal.lock().expect("call signal");
        drop(
            self.changed
                .wait_while(signal, |s| !s.done)
                .expect("call signal"),
        );
    }
}
fn refused(code: &str, message: &str) -> DispatchFailure {
    DispatchFailure {
        code: code.into(),
        message: message.into(),
        details: json!({"effect":"none"}),
    }
}
