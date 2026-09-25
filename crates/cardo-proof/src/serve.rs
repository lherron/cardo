//! `cardo-proof serve --socket PATH`: the reference host on the cardo wire
//! (`docs/cardo-wire-v1.md`), for the black-box conformance suite (T-08877).
//!
//! The same composition as the proof (the nonvisual domain plus the `nvext`
//! worker), plus the `nvingest` ingest provider (ingest spec §12), behind a Unix socket speaking JSON Lines: `{"id","op","args"}` in,
//! `{"id","ok":true,"result"[,"receipt"]}` or
//! `{"id","ok":false,"error":{"code","message","details"}}` out.
//!
//! A write presents `args.target = {"fence": {"kind": "whole_document",
//! "document_id", "session", "revision"}}` or a `node_scoped` fence with
//! `reads` in place of the revision, which becomes a guarded command.
//! `"current"` is in-process only and is refused on the wire. A command that
//! committed also carries its receipt, taken from the event stream: the
//! runtime publishes a command's changes before its settled event and reply.

use crate::{
    INGEST_SOURCE, INGEST_WORKER, WORKER, expect_ok, nvext_declarations, nvingest_declarations,
    send, start_runtime,
};
use cardo_core::Fence;
use cardo_runtime::service::*;
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Write};
use std::net::Shutdown;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

/// Receipts and settled commands, keyed by the command that caused them.
#[derive(Default)]
struct Caused {
    settled: BTreeSet<CommandId>,
    receipts: BTreeMap<CommandId, Value>,
}

type Events = Arc<(Mutex<Caused>, Condvar)>;

pub fn serve(socket: &Path) {
    // The worker module sits beside the socket, so removing the socket's
    // directory removes everything the serve wrote.
    let worker_dir = socket.with_extension("worker");
    std::fs::create_dir_all(&worker_dir).expect("create worker dir");
    std::fs::write(worker_dir.join("nvext_worker.py"), WORKER).expect("write worker");
    std::fs::write(worker_dir.join("nvingest_worker.py"), INGEST_WORKER)
        .expect("write ingest worker");
    std::fs::write(worker_dir.join("nvingest_source.py"), INGEST_SOURCE)
        .expect("write ingest source");
    let (_owner, client) = start_runtime(Some(&worker_dir), true);
    for declarations in [nvext_declarations(), nvingest_declarations()] {
        expect_ok(send(
            &client,
            None,
            "registry.enable",
            declarations.to_json(),
        ));
    }
    let events = watch(&client);
    if socket.exists() {
        std::fs::remove_file(socket).expect("replace stale socket");
    }
    let listener = UnixListener::bind(socket).expect("bind socket");
    println!(
        "{}",
        json!({"status": "serving", "socket": socket, "pid": std::process::id()})
    );
    for stream in listener.incoming() {
        let Ok(stream) = stream else { continue };
        let (client, events) = (client.clone(), events.clone());
        std::thread::spawn(move || connection(stream, &client, &events));
    }
}

fn watch(client: &KernelClient) -> Events {
    let mut subscription = client.subscribe().expect("subscribe");
    let events: Events = Arc::default();
    let sink = events.clone();
    std::thread::spawn(move || {
        while let Some(observation) = subscription.recv() {
            let Observation::Change(change) = observation else {
                continue;
            };
            let Some(cause) = change.cause else { continue };
            let (lock, ready) = &*sink;
            let mut caused = lock.lock().unwrap();
            match change.change.kind {
                ChangeKind::Receipt => {
                    caused
                        .receipts
                        .insert(cause, change.change.detail.unwrap_or(Value::Null));
                }
                ChangeKind::ResultSettled => {
                    caused.settled.insert(cause);
                    ready.notify_all();
                }
                _ => {}
            }
        }
    });
    events
}

fn connection(stream: UnixStream, client: &KernelClient, events: &Events) {
    let Ok(reader) = stream.try_clone() else {
        return;
    };
    let mut reader = BufReader::new(reader);
    let mut writer = stream;
    let mut first = true;
    loop {
        let mut line = String::new();
        let Ok(read) = reader.read_line(&mut line) else {
            break;
        };
        if read == 0 {
            break;
        }
        if line.trim().is_empty() {
            continue;
        }
        if first && is_subscribe(&line) {
            match subscribe_request(client, &line) {
                Ok((id, subscription, filter)) => {
                    let cursor = subscription.cursor();
                    if write_line(
                        &mut writer,
                        &json!({"id": id, "ok": true, "result": {"cursor": cursor}}),
                    )
                    .is_ok()
                    {
                        subscribed(reader, writer, subscription, filter);
                    }
                    return;
                }
                Err(answer) => {
                    if write_line(&mut writer, &answer).is_err() {
                        return;
                    }
                    first = false;
                    continue;
                }
            }
        }
        first = false;
        let (answer, detach) = answer(client, events, &line);
        if write_line(&mut writer, &answer).is_err() || detach {
            break;
        }
    }
}

fn write_line(writer: &mut UnixStream, value: &Value) -> std::io::Result<()> {
    writer.write_all(format!("{value}\n").as_bytes())
}

fn is_subscribe(line: &str) -> bool {
    serde_json::from_str::<Value>(line)
        .ok()
        .and_then(|value| value.get("op").cloned())
        .is_some_and(|op| op == "events.subscribe")
}

struct EventFilter {
    documents: Option<BTreeSet<String>>,
    kinds: Option<BTreeSet<String>>,
}

fn subscribe_request(
    client: &KernelClient,
    line: &str,
) -> Result<(Value, Subscription, EventFilter), Value> {
    let request: Map<String, Value> = serde_json::from_str(line).expect("subscribe is an object");
    let id = request.get("id").cloned().unwrap_or(Value::Null);
    if request
        .keys()
        .any(|key| !matches!(key.as_str(), "id" | "op" | "args"))
    {
        return Err(error(id, "malformed_request", "unknown request field"));
    }
    let args = request.get("args").cloned().unwrap_or_else(|| json!({}));
    let Some(args) = args.as_object() else {
        return Err(error(id, "invalid_argument", "args must be an object"));
    };
    if args
        .keys()
        .any(|key| !matches!(key.as_str(), "documents" | "kinds"))
    {
        return Err(error(
            id,
            "invalid_argument",
            "unknown events.subscribe filter",
        ));
    }
    let strings = |key: &str| -> Result<Option<BTreeSet<String>>, Value> {
        args.get(key)
            .map(|value| {
                value
                    .as_array()
                    .and_then(|items| {
                        items
                            .iter()
                            .map(|item| item.as_str().map(str::to_owned))
                            .collect()
                    })
                    .ok_or_else(|| {
                        error(
                            id.clone(),
                            "invalid_argument",
                            &format!("{key} must be an array of strings"),
                        )
                    })
            })
            .transpose()
    };
    let documents = strings("documents")?;
    let kinds = strings("kinds")?;
    if kinds.as_ref().is_some_and(|kinds| {
        kinds.iter().any(|kind| {
            !matches!(
                kind.as_str(),
                "receipt" | "result.settled" | "ingest.settled" | "ingest.source"
            )
        })
    }) {
        return Err(error(id, "invalid_argument", "unknown event kind"));
    }
    let subscription = client
        .subscribe()
        .map_err(|failure| error(id.clone(), &failure.code, &failure.message))?;
    Ok((id, subscription, EventFilter { documents, kinds }))
}

fn subscribed(
    mut reader: BufReader<UnixStream>,
    stream: UnixStream,
    mut subscription: Subscription,
    filter: EventFilter,
) {
    let writer = Arc::new(Mutex::new(stream));
    let stopped = Arc::new(AtomicBool::new(false));
    let event_writer = writer.clone();
    let event_stopped = stopped.clone();
    let event_thread = std::thread::spawn(move || {
        while !event_stopped.load(Ordering::Relaxed) {
            let observation = match subscription.recv_timeout(Duration::from_millis(100)) {
                Ok(observation) => observation,
                Err(crossbeam_channel::RecvTimeoutError::Timeout) => continue,
                Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
            };
            let line = match observation {
                Observation::Change(change) => {
                    let event = event_body(&change);
                    let document_id = event.get("document_id").and_then(Value::as_str);
                    let kind = event.get("kind").and_then(Value::as_str).unwrap_or("");
                    if document_id.is_some_and(|id| {
                        filter
                            .documents
                            .as_ref()
                            .is_some_and(|ids| !ids.contains(id))
                    }) || filter
                        .kinds
                        .as_ref()
                        .is_some_and(|kinds| !kinds.contains(kind))
                    {
                        continue;
                    }
                    json!({"event": event})
                }
                Observation::Lagged { .. } => json!({"event": {"kind": "lag"}}),
                Observation::Closed { .. } => break,
            };
            let lag = line["event"]["kind"] == "lag";
            let mut socket = event_writer.lock().unwrap();
            if write_line(&mut socket, &line).is_err() || lag {
                let _ = socket.shutdown(Shutdown::Both);
                break;
            }
        }
        event_stopped.store(true, Ordering::Relaxed);
    });
    loop {
        let mut line = String::new();
        let Ok(read) = reader.read_line(&mut line) else {
            break;
        };
        if read == 0 {
            break;
        }
        if line.trim().is_empty() {
            continue;
        }
        let id = serde_json::from_str::<Value>(&line)
            .ok()
            .and_then(|value| value.get("id").cloned())
            .unwrap_or(Value::Null);
        let mut socket = writer.lock().unwrap();
        if write_line(
            &mut socket,
            &error(id, "connection_subscribed", "connection is subscribed"),
        )
        .is_err()
        {
            break;
        }
    }
    stopped.store(true, Ordering::Relaxed);
    let _ = event_thread.join();
}

fn event_body(change: &ServiceChange) -> Value {
    let mut body = serde_json::to_value(&change.change).expect("AdapterChange serializes");
    let map = body.as_object_mut().expect("AdapterChange is an object");
    let kind = map
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or("")
        .chars()
        .enumerate()
        .fold(String::new(), |mut name, (index, character)| {
            if index > 0 && character.is_uppercase() {
                name.push('.');
            }
            name.extend(character.to_lowercase());
            name
        });
    map.insert("kind".into(), json!(kind));
    map.insert("cursor".into(), json!(change.seq));
    map.insert("cause".into(), json!(change.cause));
    map.insert("host_incarnation".into(), json!(change.host_incarnation));
    if let Some(id) = change
        .change
        .document
        .as_ref()
        .map(|document| &document.document_id)
    {
        map.insert("document_id".into(), json!(id));
    } else if let Some(id) = change
        .change
        .detail
        .as_ref()
        .and_then(|detail| detail.get("document_id"))
    {
        map.insert("document_id".into(), id.clone());
    }
    body
}

fn error(id: Value, code: &str, message: &str) -> Value {
    json!({"id": id, "ok": false, "error": {"code": code, "message": message, "details": {}}})
}

fn answer(client: &KernelClient, events: &Events, line: &str) -> (Value, bool) {
    let request: Map<String, Value> = match serde_json::from_str(line) {
        Ok(Value::Object(request)) => request,
        _ => {
            return (
                error(Value::Null, "malformed_request", "not a JSON object"),
                false,
            );
        }
    };
    let id = request.get("id").cloned().unwrap_or(Value::Null);
    if let Some(key) = request
        .keys()
        .find(|key| !matches!(key.as_str(), "id" | "op" | "args"))
    {
        let message = format!("unknown request field {key:?}; a request has id, op and args");
        return (error(id, "malformed_request", &message), false);
    }
    let Some(operation) = request.get("op").and_then(Value::as_str) else {
        return (
            error(id, "malformed_request", "the request names no op"),
            false,
        );
    };
    let mut arguments = request.get("args").cloned().unwrap_or_else(|| json!({}));
    match operation {
        "events.subscribe" => {
            return (
                error(
                    id,
                    "invalid_argument",
                    "events.subscribe must be the first request",
                ),
                false,
            );
        }
        "resync" => {
            if arguments.as_object().is_none_or(|args| !args.is_empty()) {
                return (
                    error(id, "invalid_argument", "resync takes no arguments"),
                    false,
                );
            }
            return (
                match client.snapshot() {
                    Ok(snapshot) => {
                        let documents: BTreeMap<_, _> = snapshot
                            .documents
                            .iter()
                            .map(|(key, readback)| {
                                (
                                    key.clone(),
                                    document_result(readback, snapshot.registry_generation),
                                )
                            })
                            .collect();
                        json!({"id": id, "ok": true, "result": {"cursor": snapshot.cursor, "documents": documents}})
                    }
                    Err(failure) => error(id, &failure.code, &failure.message),
                },
                false,
            );
        }
        "session.shutdown" => {
            return (
                json!({"id": id, "ok": true, "result": {"detached": true}}),
                true,
            );
        }
        "document.inspect" => return (inspect(client, id, &arguments), false),
        _ => {}
    }
    let fence = match fence(client, &mut arguments) {
        Ok(fence) => fence,
        Err((code, message)) => return (error(id, code, &message), false),
    };
    let command = KernelCommand {
        operation: operation.into(),
        arguments,
        persistence: None,
    };
    let request = match fence {
        Some(fence) => Request::Command(CommandRequest::Guarded { fence, command }),
        None => Request::Command(CommandRequest::Unguarded(command)),
    };
    let submitted = match client.request(request) {
        Ok(submitted) => submitted,
        Err(refusal) => return (error(id, &refusal.code, &refusal.message), false),
    };
    let command_id = submitted.command_id;
    let outcome = submitted.reply.recv().map(|reply| reply.outcome);
    let receipt = receipt_of(events, command_id);
    let line = match outcome {
        Ok(RequestOutcome::Command(CommandOutcome::Succeeded { value })) => {
            let mut line = json!({"id": id, "ok": true, "result": value});
            if let Some(receipt) = receipt {
                line["receipt"] = receipt;
            }
            line
        }
        Ok(RequestOutcome::Command(
            CommandOutcome::Refused { failure }
            | CommandOutcome::Uncertain { failure }
            | CommandOutcome::Unavailable { failure },
        )) => json!({"id": id, "ok": false, "error": {
            "code": failure.code, "message": failure.message, "details": failure.details}}),
        other => error(id, "unexpected_outcome", &format!("{other:?}")),
    };
    (line, false)
}

/// The wire fence: `args.target` is a tagged whole-document or node-scoped
/// fence, strictly shaped, or absent. `"current"` never crosses the wire.
fn fence(
    client: &KernelClient,
    arguments: &mut Value,
) -> Result<Option<TargetFence>, (&'static str, String)> {
    let Some(target) = arguments
        .as_object_mut()
        .and_then(|map| map.remove("target"))
    else {
        return Ok(None);
    };
    if target == json!("current") {
        return Err((
            "fence_required",
            "a wire write presents {\"fence\": {...}}; \"current\" is in-process only".into(),
        ));
    }
    let invalid = |message: &str| ("invalid_target", message.to_string());
    let fence = target
        .as_object()
        .filter(|target| target.len() == 1)
        .and_then(|target| target.get("fence"))
        .cloned()
        .ok_or_else(|| invalid("target is {\"fence\": {kind, ...}}"))?;
    // Strict: unknown kinds, unknown keys and unknown read predicates refuse.
    let fence: Fence = serde_json::from_value(fence).map_err(|error| {
        invalid(&format!(
            "a fence is whole_document {{document_id, session, revision}} or \
             node_scoped {{document_id, session, reads}}: {error}"
        ))
    })?;
    let host_incarnation = client
        .snapshot()
        .map_err(|failure| ("owner_unavailable", failure.message))?
        .host_incarnation;
    Ok(Some(match fence {
        Fence::WholeDocument(fence) => TargetFence {
            document_id: Some(fence.document_id),
            session_token: Some(fence.session),
            expected_revision: Some(fence.revision),
            host_incarnation,
            reads: None,
        },
        Fence::NodeScoped(fence) => TargetFence {
            document_id: Some(fence.document_id),
            session_token: Some(fence.session),
            expected_revision: None,
            host_incarnation,
            reads: Some(fence.reads),
        },
    }))
}

/// The receipt a command committed, once its settled event has arrived.
fn receipt_of(events: &Events, command_id: CommandId) -> Option<Value> {
    let (lock, ready) = &**events;
    let mut caused = lock.lock().unwrap();
    while !caused.settled.contains(&command_id) {
        let (next, timeout) = ready.wait_timeout(caused, Duration::from_secs(10)).unwrap();
        caused = next;
        if timeout.timed_out() {
            return None;
        }
    }
    caused.settled.remove(&command_id);
    caused.receipts.remove(&command_id)
}

/// A document's readback: id, session, revision and its nodes.
fn inspect(client: &KernelClient, id: Value, arguments: &Value) -> Value {
    let Some(document_id) = arguments
        .as_object()
        .filter(|args| args.len() == 1)
        .and_then(|args| args.get("document_id"))
        .and_then(Value::as_str)
    else {
        return error(
            id,
            "invalid_input",
            "document.inspect takes exactly document_id",
        );
    };
    let snapshot = match client.snapshot() {
        Ok(snapshot) => snapshot,
        Err(failure) => return error(id, &failure.code, &failure.message),
    };
    let Some(readback) = snapshot.documents.get(document_id) else {
        return error(id, "document_unknown", document_id);
    };
    match &readback.authored {
        Ok(_) => {
            json!({"id": id, "ok": true, "result": document_result(readback, snapshot.registry_generation)})
        }
        Err(failure) => json!({"id": id, "ok": false, "error": {
            "code": failure.code, "message": failure.message, "details": failure.details}}),
    }
}

fn document_result(readback: &DocumentReadback, registry_generation: u64) -> Value {
    let base = json!({
        "document_id": readback.document_id,
        "session": readback.session_token,
        "revision": readback.revision,
        "registry_generation": registry_generation,
    });
    let mut document = base
        .as_object()
        .expect("document readback is an object")
        .clone();
    match &readback.authored {
        Ok(authored) => {
            document.insert(
                "nodes".into(),
                authored.get("nodes").cloned().unwrap_or_else(|| json!([])),
            );
        }
        Err(failure) => {
            document.insert(
                "error".into(),
                json!({
                    "code": failure.code, "message": failure.message, "details": failure.details,
                }),
            );
        }
    }
    Value::Object(document)
}
