//! The effect wire v1 (`docs/cardo-agent-v1.md` §3) as a library.
//!
//! A host composes a [`HostExecutor`](crate::HostExecutor), runs its startup
//! recovery, starts the host service, derives the delegated host on the same
//! workspace, and hands both to [`bind`]; [`AgentWireServer::run`] serves
//! them. The envelope is the cardo wire's (`cardo-wire-v1` §1), JSON Lines on
//! a Unix socket: `{"id","op","args"}` in, `{"id","ok":true,"result"}` or
//! `{"id","ok":false,"error":{"code","message","details"}}` out. It is
//! re-implemented here because `cardo-agent` never depends on the runtime.
//!
//! The wire serves direct callers only. Resident callers, with their stop,
//! steering, instance and turn fences, stay in-process.

use crate::{DelegatedExecutionHost, DeliveryDirective, EventSubscription, HostClient};
use cardo_agent_contracts::*;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};
use std::io::{self, BufRead, BufReader, Write};
use std::net::Shutdown;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

struct Hosts {
    client: HostClient,
    delegated: DelegatedExecutionHost,
}

/// A bound effect-wire socket. Dropping it removes the socket file.
pub struct AgentWireServer {
    hosts: Arc<Hosts>,
    listener: UnixListener,
    socket: PathBuf,
}

/// Replaces a stale socket at `socket` and binds it. `client` runs route-host
/// actions on the host service's worker pool; `delegated` is the delegated
/// host on the same workspace (`HostExecutor::configured_mcp_host`), so both
/// routes share one journal, one set of fences and one event sequence.
pub fn bind(
    client: HostClient,
    delegated: DelegatedExecutionHost,
    socket: &Path,
) -> io::Result<AgentWireServer> {
    if socket.exists() {
        std::fs::remove_file(socket)?;
    }
    let listener = UnixListener::bind(socket)?;
    Ok(AgentWireServer {
        hosts: Arc::new(Hosts { client, delegated }),
        listener,
        socket: socket.to_path_buf(),
    })
}

impl AgentWireServer {
    /// Accepts connections, one thread each, until the listener fails.
    pub fn run(self) -> io::Result<()> {
        for stream in self.listener.incoming() {
            let stream = match stream {
                Ok(stream) => stream,
                Err(failure)
                    if matches!(
                        failure.kind(),
                        io::ErrorKind::ConnectionAborted | io::ErrorKind::Interrupted
                    ) =>
                {
                    continue;
                }
                Err(failure) => return Err(failure),
            };
            let hosts = self.hosts.clone();
            std::thread::spawn(move || connection(stream, &hosts));
        }
        Ok(())
    }
}

impl Drop for AgentWireServer {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.socket);
    }
}

fn connection(stream: UnixStream, hosts: &Hosts) {
    let Ok(reader) = stream.try_clone() else {
        return;
    };
    let mut reader = BufReader::new(reader);
    let mut writer = stream;
    let mut first = true;
    loop {
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
        if line.trim().is_empty() {
            continue;
        }
        let answer = match envelope(&line) {
            Err(answer) => answer,
            Ok((id, op, _)) if op == "events.subscribe" && !first => error(
                id,
                "invalid_input",
                "events.subscribe must be the first request",
            ),
            Ok((id, op, args)) if op == "events.subscribe" => {
                if !args.is_empty() {
                    error(id, "invalid_input", "events.subscribe takes no arguments")
                } else {
                    let subscription = hosts
                        .client
                        .executor()
                        .events()
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .subscribe();
                    if write_line(&mut writer, &json!({"id": id, "ok": true, "result": {}})).is_ok()
                    {
                        subscribed(reader, writer, subscription);
                    }
                    return;
                }
            }
            Ok((id, op, args)) => match operation(hosts, &op, Value::Object(args)) {
                Ok(result) => json!({"id": id, "ok": true, "result": result}),
                Err(failure) => error(id, &failure.code, &failure.message),
            },
        };
        first = false;
        if write_line(&mut writer, &answer).is_err() {
            break;
        }
    }
}

/// Splits a request line into `(id, op, args)`, or answers the malformed
/// request (cardo-wire §1): a non-object line answers with `id: null`; an
/// unknown request field or a missing op is `malformed_request`.
fn envelope(line: &str) -> Result<(Value, String, Map<String, Value>), Value> {
    let Ok(Value::Object(request)) = serde_json::from_str::<Value>(line) else {
        return Err(error(Value::Null, "malformed_request", "not a JSON object"));
    };
    let id = request.get("id").cloned().unwrap_or(Value::Null);
    if let Some(key) = request
        .keys()
        .find(|key| !matches!(key.as_str(), "id" | "op" | "args"))
    {
        let message = format!("unknown request field {key:?}; a request has id, op and args");
        return Err(error(id, "malformed_request", &message));
    }
    let Some(op) = request.get("op").and_then(Value::as_str) else {
        return Err(error(id, "malformed_request", "the request names no op"));
    };
    let args = match request.get("args") {
        None => Map::new(),
        Some(Value::Object(args)) => args.clone(),
        Some(_) => return Err(error(id, "invalid_input", "args must be an object")),
    };
    Ok((id, op.to_owned(), args))
}

fn write_line(writer: &mut UnixStream, value: &Value) -> io::Result<()> {
    writer.write_all(format!("{value}\n").as_bytes())
}

fn error(id: Value, code: &str, message: &str) -> Value {
    json!({"id": id, "ok": false, "error": {"code": code, "message": message, "details": {}}})
}

/// A subscribed connection streams `{"event": HostEvent}` lines until either
/// side closes; any further request is refused `connection_subscribed`.
fn subscribed(
    mut reader: BufReader<UnixStream>,
    stream: UnixStream,
    subscription: EventSubscription,
) {
    let writer = Arc::new(Mutex::new(stream));
    let (stop, stopping) = crossbeam_channel::bounded::<()>(1);
    let stopped = Arc::new(AtomicBool::new(false));
    let event_writer = writer.clone();
    let event_stopped = stopped.clone();
    let events = std::thread::Builder::new()
        .name("cardo-agent-events".into())
        .spawn(move || {
            loop {
                let received = crossbeam_channel::select_biased! {
                    recv(stopping) -> _ => break,
                    recv(subscription.receiver()) -> received => received,
                };
                let Some(event) = subscription.complete_recv(received) else {
                    break;
                };
                let mut socket = event_writer.lock().unwrap_or_else(PoisonError::into_inner);
                if event_stopped.load(Ordering::Acquire) {
                    break;
                }
                if write_line(&mut socket, &json!({"event": event})).is_err() {
                    let _ = socket.shutdown(Shutdown::Both);
                    break;
                }
            }
            event_stopped.store(true, Ordering::Relaxed);
        })
        .expect("spawn an event subscriber thread");
    loop {
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
        if line.trim().is_empty() {
            continue;
        }
        let id = serde_json::from_str::<Value>(&line)
            .ok()
            .and_then(|value| value.get("id").cloned())
            .unwrap_or(Value::Null);
        let mut socket = writer.lock().unwrap_or_else(PoisonError::into_inner);
        if write_line(
            &mut socket,
            &error(id, "connection_subscribed", "connection is subscribed"),
        )
        .is_err()
        {
            break;
        }
    }
    {
        let _socket = writer.lock().unwrap_or_else(PoisonError::into_inner);
        stopped.store(true, Ordering::Release);
        let _ = stop.try_send(());
    }
    let _ = events.join();
}

// --- operations ------------------------------------------------------------

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Route {
    Host,
    Delegated,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProposeArgs {
    caller: CallerContext,
    capability: CapabilityId,
    target: CommandTarget,
    input: Value,
    #[serde(default)]
    correlation: Option<Correlation>,
    route: Route,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthorizationArgs {
    authorization: DispatchAuthorization,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum WireOutcome {
    Known { result: Value },
    Uncertain { reason: String },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CompleteArgs {
    authorization: DispatchAuthorization,
    outcome: WireOutcome,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeliveredArgs {
    action_id: ActionId,
    outcome_sequence: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AbandonArgs {
    action_id: ActionId,
    reason: AbandonReason,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ActionArgs {
    action_id: ActionId,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CorrelationArgs {
    correlation: Correlation,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NoArgs {}

/// Closed argument schemas: an unknown or missing field is `invalid_input`.
fn parse<T: DeserializeOwned>(op: &str, args: Value) -> HostResult<T> {
    serde_json::from_value(args)
        .map_err(|failure| HostError::new("invalid_input", format!("{op}: {failure}")))
}

fn operation(hosts: &Hosts, op: &str, args: Value) -> HostResult<Value> {
    let executor = hosts.client.executor();
    match op {
        "action.propose" => propose(hosts, parse(op, args)?),
        "action.consume" => {
            let args: AuthorizationArgs = parse(op, args)?;
            match hosts.delegated.consume(&args.authorization)? {
                ConsumeOutcome::Ready { final_input } => Ok(json!({"final_input": final_input})),
                ConsumeOutcome::Refused { refusal } => {
                    Err(HostError::new(refusal.code, refusal.message))
                }
            }
        }
        "action.complete" => {
            let args: CompleteArgs = parse(op, args)?;
            let outcome = match args.outcome {
                WireOutcome::Known { result } => DelegatedCallOutcome::Completed {
                    value: result,
                    is_error: false,
                },
                WireOutcome::Uncertain { reason } => DelegatedCallOutcome::TransportFailed {
                    code: "dispatch_uncertain".into(),
                    message: reason,
                },
            };
            let ack = hosts.delegated.complete(&args.authorization, outcome)?;
            let record = live(executor, &ack.action_id)?;
            let mut result = with_outcome(&record);
            if outcome_sequence(&record).is_some() {
                result["projection"] = json!(ack.projection);
            }
            Ok(result)
        }
        "action.delivered" => {
            let args: DeliveredArgs = parse(op, args)?;
            let record = hosts
                .delegated
                .delivered(&args.action_id, args.outcome_sequence)?;
            Ok(json!({"record": record}))
        }
        "action.abandon" => {
            let args: AbandonArgs = parse(op, args)?;
            let record = hosts.delegated.abandon(&args.action_id, args.reason)?;
            Ok(json!({"record": record}))
        }
        "action.reconcile" => {
            let args: ActionArgs = parse(op, args)?;
            let record = live(executor, &args.action_id)?;
            if !executor.reconcilable(&record)? {
                return Err(HostError::new(
                    "reconciliation_unavailable",
                    "the capability declares no reconciliation",
                ));
            }
            let record = executor.reconcile_uncertain(&args.action_id)?;
            Ok(with_outcome(&record))
        }
        "action.lookup" => {
            let record = match args.get("correlation") {
                Some(_) => {
                    let args: CorrelationArgs = parse(op, args)?;
                    executor
                        .lookup_correlation(&args.correlation)?
                        .ok_or_else(|| {
                            HostError::new("unknown_action", "no live action has this correlation")
                        })?
                }
                None => {
                    let args: ActionArgs = parse(op, args)?;
                    live(executor, &args.action_id)?
                }
            };
            Ok(with_outcome(&record))
        }
        "action.unresolved" => {
            let _: NoArgs = parse(op, args)?;
            Ok(json!({"records": executor.unresolved()?}))
        }
        _ => Err(HostError::new(
            "unknown_operation",
            format!("{op} is not an effect-wire operation"),
        )),
    }
}

fn live(executor: &crate::HostExecutor, action_id: &ActionId) -> HostResult<ActionRecord> {
    executor
        .inspect_ledger(action_id)?
        .ok_or_else(|| HostError::new("unknown_action", action_id.as_str()))
}

fn propose(hosts: &Hosts, args: ProposeArgs) -> HostResult<Value> {
    if !args.caller.is_direct() {
        return Err(HostError::new(
            "resident_caller_in_process_only",
            "the effect wire serves direct callers; resident callers stay in-process",
        ));
    }
    let executor = hosts.client.executor();
    if let Some(correlation) = args.correlation.as_ref()
        && let Some(record) = executor.lookup_correlation(correlation)?
    {
        return Ok(replay(&record));
    }
    let proposal = Proposal {
        caller: args.caller,
        capability: args.capability,
        target: args.target,
        input: args.input,
    };
    let correlation = args.correlation.clone();
    let answered = match args.route {
        Route::Host => hosts
            .client
            .try_invoke_correlated(proposal, correlation, DeliveryDirective::Await)
            .and_then(|queued| queued.wait())
            .map(|record| host_result(&record)),
        Route::Delegated => hosts
            .delegated
            .admit_correlated(proposal, correlation)
            .and_then(|outcome| delegated_result(executor, outcome)),
    };
    match answered {
        // Another proposal committed this correlation first: answer from its
        // record, never admit a second action for it.
        Err(failure) if failure.code == "correlation_conflict" => {
            let correlation = args
                .correlation
                .as_ref()
                .expect("a conflict has a correlation");
            let record = executor.lookup_correlation(correlation)?.ok_or(failure)?;
            Ok(replay(&record))
        }
        answered => answered,
    }
}

fn host_result(record: &ActionRecord) -> Value {
    match record.status {
        ActionStatus::Refused => refused(record),
        ActionStatus::Deferred => json!({"action_id": record.action_id, "disposition": "defer"}),
        _ => {
            let mut result = with_outcome(record);
            result["action_id"] = json!(record.action_id);
            if let Some(projection) = projection(record) {
                result["projection"] = json!(projection);
            }
            result
        }
    }
}

fn delegated_result(
    executor: &crate::HostExecutor,
    outcome: AdmissionOutcome,
) -> HostResult<Value> {
    Ok(match outcome {
        AdmissionOutcome::Refused { action_id, refusal } => {
            json!({"action_id": action_id, "disposition": "refuse", "refusal": refusal})
        }
        AdmissionOutcome::Deferred { action_id, .. } => {
            json!({"action_id": action_id, "disposition": "defer"})
        }
        AdmissionOutcome::Authorized { authorization } => {
            let record = live(executor, &authorization.action_id)?;
            let final_input = record
                .final_request
                .map(|request| request.final_input)
                .ok_or_else(|| {
                    HostError::new("missing_final_request", "prepared dispatch has no request")
                })?;
            json!({"action_id": authorization.action_id, "disposition": "proceed",
                   "authorization": authorization, "final_input": final_input})
        }
    })
}

/// A correlation re-propose never re-admits or re-executes: it answers from
/// the live record (spec §3.3).
fn replay(record: &ActionRecord) -> Value {
    let action_id = json!(record.action_id);
    match record.status {
        ActionStatus::Delivered | ActionStatus::DeliveryPending => host_result(record),
        ActionStatus::Running | ActionStatus::OutcomeKnown => {
            json!({"action_id": action_id, "in_flight": true})
        }
        ActionStatus::OutcomeUncertain => json!({"action_id": action_id, "uncertain": true}),
        ActionStatus::Refused => refused(record),
        ActionStatus::Proposed | ActionStatus::Deferred | ActionStatus::DispatchPrepared => {
            json!({"action_id": action_id, "record": record})
        }
    }
}

fn refused(record: &ActionRecord) -> Value {
    let refusal = match record.decision.as_ref() {
        Some(Decision::Refuse { refusal }) => Some(refusal),
        _ => None,
    };
    json!({"action_id": record.action_id, "disposition": "refuse", "refusal": refusal})
}

/// `{record, outcome_sequence?}`: the sequence is carried once the record
/// has passed `OutcomeKnown`.
fn with_outcome(record: &ActionRecord) -> Value {
    let mut result = json!({"record": record});
    if let Some(sequence) = outcome_sequence(record) {
        result["outcome_sequence"] = json!(sequence);
    }
    result
}

fn outcome_sequence(record: &ActionRecord) -> Option<u64> {
    matches!(
        record.status,
        ActionStatus::OutcomeKnown | ActionStatus::DeliveryPending | ActionStatus::Delivered
    )
    .then_some(record.outcome_sequence)
    .flatten()
}

fn projection(record: &ActionRecord) -> Option<&DeliveredProjection> {
    matches!(
        record.status,
        ActionStatus::DeliveryPending | ActionStatus::Delivered
    )
    .then_some(record.delivered_projection.as_ref())
    .flatten()
}
