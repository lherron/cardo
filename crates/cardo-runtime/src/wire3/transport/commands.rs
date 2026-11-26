//! Command dispatch and built-in graph readback.

use super::*;

pub(crate) fn error(id: Value, code: &str, message: &str) -> Value {
    json!({"id": id, "ok": false, "error": {"code": code, "message": message, "details": {}}})
}

pub(crate) fn dispatch(
    client: &KernelClient,
    current: Option<&(dyn Fn(&str) -> Option<String> + Send + Sync)>,
    id: Value,
    operation: &str,
    arguments: Value,
    cause: Option<Value>,
) -> Value {
    dispatch_connected(
        client, current, id, operation, arguments, cause, None, None, None, None, None, false,
    )
    .0
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn dispatch_connected(
    client: &KernelClient,
    current: Option<&(dyn Fn(&str) -> Option<String> + Send + Sync)>,
    id: Value,
    operation: &str,
    mut arguments: Value,
    cause: Option<Value>,
    caller: Option<Value>,
    pending: Option<&mut Option<(Value, SubmissionReceipt)>>,
    admission: Option<&dyn Fn(&str) -> Result<(), Refusal>>,
    mut connection: Option<crate::service::ConnectionContext>,
    envelope_target: Option<&Value>,
    target_input: bool,
) -> (Value, bool) {
    match operation {
        "events.subscribe" | "query.subscribe" => {
            return (
                error(
                    id,
                    "invalid_argument",
                    &format!("{operation} must be the first request"),
                ),
                false,
            );
        }
        "resync" => return (resync(client, id, &arguments), false),
        "session.shutdown" => {
            return (
                json!({"id": id, "ok": true, "result": {"detached": true}}),
                true,
            );
        }
        "document.inspect" => return (inspect(client, id, &arguments), false),
        "document.query" => return (graph_query(client, id, &arguments), false),
        "perf.snapshot" => return (perf_snapshot(id, &arguments), false),
        _ => {}
    }
    let fence = match if target_input {
        let mut envelope = json!({});
        if let Some(target) = envelope_target {
            envelope["target"] = target.clone();
        }
        fence(client, &mut envelope)
    } else {
        fence(client, &mut arguments)
    } {
        Ok(fence) => fence,
        Err((code, message)) => return (error(id, code, &message), false),
    };
    if fence.is_none()
        && let Some(graph_id) = current.and_then(|current| current(operation))
        && let Some(map) = arguments.as_object_mut()
    {
        map.insert("document_id".into(), json!(graph_id));
        if target_input {
            if let Some(connection) = &mut connection {
                connection.input_target_current = true;
            }
        } else {
            map.insert("target".into(), json!("current"));
        }
    }
    // The owner will dispatch to the fence's graph, or the resolved current/
    // flat graph when unfenced. Wire policy belongs at this resolved boundary,
    // after parsing every supported fence form and applying current routing.
    if let Some(admit) = admission
        && let Some(graph) = fence
            .as_ref()
            .and_then(|f| f.graph_id.as_deref())
            .or_else(|| arguments["document_id"].as_str())
        && let Err(failure) = admit(graph)
    {
        return (json!({"id":id,"ok":false,"error":failure}), false);
    }
    let command = KernelCommand {
        provider_directory: None,
        connection,
        caller,
        operation: operation.into(),
        arguments,
        persistence: None,
        cause,
    };
    let request = match fence {
        Some(fence) => Request::Command(CommandRequest::Guarded { fence, command }),
        None => Request::Command(CommandRequest::Unguarded(command)),
    };
    let submitted = match client.request(request) {
        Ok(submitted) => submitted,
        Err(refusal) => return (error(id, &refusal.code, &refusal.message), false),
    };
    if submitted.holds
        && let Some(pending) = pending
    {
        *pending = Some((id, submitted));
        return (Value::Null, false);
    }
    (command_answer(id, submitted.reply.recv()), false)
}

/// Both completion paths preserve exactly the same correlated envelope.
pub(super) fn command_answer(
    id: Value,
    reply: Result<CorrelatedReply, crossbeam_channel::RecvError>,
) -> Value {
    // A closed reply channel is the owner's death/stop, not an outcome.
    // Null is dispatch's internal no-answer marker; connection drivers close
    // the socket before rendering or writing it.
    let Ok(reply) = reply else { return Value::Null };
    let (outcome, receipt) = (reply.outcome, reply.receipt);
    match outcome {
        RequestOutcome::Command(CommandOutcome::Read { value, fence }) => {
            json!({"id": id, "ok": true, "result": value, "fence": fence})
        }
        RequestOutcome::Command(CommandOutcome::Succeeded { value }) => {
            // Move the result from the owner into the envelope. The socket
            // writer serializes the complete frame after wire translation.
            let mut line = Map::from_iter([
                ("id".into(), id),
                ("ok".into(), Value::Bool(true)),
                ("result".into(), value),
            ]);
            if let Some(receipt) = receipt {
                line.insert("receipt".into(), receipt);
            }
            Value::Object(line)
        }
        RequestOutcome::Command(
            CommandOutcome::Refused { failure }
            | CommandOutcome::Uncertain { failure }
            | CommandOutcome::Unavailable { failure },
        ) => json!({"id": id, "ok": false, "error": {
            "code": failure.code, "message": failure.message, "details": failure.details}}),
        _ => error(
            id,
            "internal_error",
            "The owner returned an outcome that does not answer a command.",
        ),
    }
}

/// The wire fence: `args.target` is a tagged whole-graph or node-scoped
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
    // Constant for the owner's life (`docs/cardo-wire-v3.md` §12). Reading it from the
    // client costs nothing; a snapshot here was a Full readback of every
    // graph on each fenced write (T-12539 measurement).
    let host_incarnation = client.host_incarnation();
    Ok(Some(match fence {
        Fence::WholeGraph(fence) => TargetFence {
            graph_id: Some(fence.graph_id),
            session_token: Some(fence.session),
            expected_revision: Some(fence.revision),
            host_incarnation,
            reads: None,
        },
        Fence::NodeScoped(fence) => TargetFence {
            graph_id: Some(fence.graph_id),
            session_token: Some(fence.session),
            expected_revision: None,
            host_incarnation,
            reads: Some(fence.reads),
        },
    }))
}

/// Recover the current owner cursor and every graph's node readback.
pub fn resync(client: &KernelClient, id: Value, arguments: &Value) -> Value {
    resync_inner(client, id, arguments, false)
}

/// Protocol 3 includes the owner's recorded jobs in the same snapshot.
pub(crate) fn resync_jobs(client: &KernelClient, id: Value, arguments: &Value) -> Value {
    resync_inner(client, id, arguments, true)
}

fn resync_inner(client: &KernelClient, id: Value, arguments: &Value, jobs: bool) -> Value {
    if arguments.as_object().is_none_or(|args| !args.is_empty()) {
        return error(id, "invalid_argument", "resync takes no arguments");
    }
    match client.snapshot() {
        Ok(snapshot) => {
            let graphs: BTreeMap<_, _> = snapshot
                .graphs
                .iter()
                .map(|(key, readback)| {
                    (
                        key.clone(),
                        graph_result(readback, snapshot.registry_generation),
                    )
                })
                .collect();
            let mut result = json!({"cursor": snapshot.cursor,
                "host_incarnation": snapshot.host_incarnation, "documents": graphs});
            if jobs {
                result["jobs"] = json!(snapshot.jobs);
            }
            json!({"id": id, "ok": true, "result": result})
        }
        Err(failure) => error(id, &failure.code, &failure.message),
    }
}

/// In-process dispatch gives precedence to the owner's declaration. Read
/// it each time so provider enable, reload and disable apply.
fn owner_declares_inspect(client: &KernelClient) -> Result<bool, Value> {
    let catalog = dispatch(
        client,
        None,
        Value::Null,
        "registry.discover",
        json!({}),
        None,
    );
    if catalog["ok"] != true {
        return Err(catalog);
    }
    Ok(catalog["result"]["operations"]
        .as_array()
        .is_some_and(|rows| {
            rows.iter().any(|row| {
                row["name"] == "document.inspect"
                    && row["provider"]
                        .as_str()
                        .is_some_and(|provider| provider != "cardo")
            })
        }))
}

/// The built-ins a connection's wire answers itself rather than the owner
/// (see `dispatch_connected`), for an in-process caller dispatching the same
/// catalogue `KernelClient::inspect_discovery` lists. Answers the wire reply
/// line (`{ok, result}` or `{ok: false, error}`), or `None` when the owner
/// answers `operation` itself. Connection requests refuse with the
/// in-process route as their fix.
pub fn in_process_built_in(
    client: &KernelClient,
    operation: &str,
    arguments: &Value,
) -> Option<Value> {
    let id = Value::Null;
    match operation {
        "document.inspect" => match owner_declares_inspect(client) {
            Ok(true) => None,
            Ok(false) => Some(inspect(client, id, arguments)),
            Err(failure) => Some(failure),
        },
        "document.query" => Some(graph_query(client, id, arguments)),
        "resync" => Some(resync(client, id, arguments)),
        "perf.snapshot" => Some(perf_snapshot(id, arguments)),
        "events.subscribe" | "query.subscribe" | "session.shutdown" => Some(json!({
            "id": id, "ok": false, "error": {"code": "invalid_argument",
            "message": format!("{operation} is a connection request, not a call"),
            "details": {"fix": "in process, use KernelClient::subscribe for events and query subscriptions; there is no connection to shut down"}}})),
        _ => None,
    }
}

fn perf_snapshot(id: Value, arguments: &Value) -> Value {
    if arguments.as_object().is_none_or(|args| !args.is_empty()) {
        return error(id, "invalid_argument", "perf.snapshot takes no arguments");
    }
    json!({"id": id, "ok": true, "result": perf::snapshot()})
}

/// One page of a graph's rows, read at one owner snapshot.
pub fn graph_query(client: &KernelClient, id: Value, arguments: &Value) -> Value {
    let refuse = |failure: query::Failure| {
        json!({"id": id, "ok": false, "error": {
            "code": failure.code, "message": failure.message, "details": failure.details}})
    };
    let (filter, page) = match query::parse(arguments, false) {
        Ok(parsed) => parsed,
        Err(failure) => return refuse(failure),
    };
    let snapshot = match client.snapshot_for_graph(None) {
        Ok(snapshot) => snapshot,
        Err(failure) => return error(id, &failure.code, &failure.message),
    };
    let Some(readback) = snapshot.graphs.get(&filter.graph_id) else {
        return error(id, "document_unknown", &filter.graph_id);
    };
    match query::query(&filter, &page, readback, snapshot.cursor) {
        Ok(result) => json!({"id": id, "ok": true, "result": result}),
        Err(failure) => refuse(failure),
    }
}

/// A graph's readback: id, session, revision and its nodes.
fn inspect(client: &KernelClient, id: Value, arguments: &Value) -> Value {
    let Some(graph_id) = arguments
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
    let snapshot = match client.snapshot_for_graph(Some(graph_id)) {
        Ok(snapshot) => snapshot,
        Err(failure) => return error(id, &failure.code, &failure.message),
    };
    let Some(readback) = snapshot.graphs.get(graph_id) else {
        return error(id, "document_unknown", graph_id);
    };
    match &readback.authored {
        Ok(_) => {
            json!({"id": id, "ok": true, "result": graph_result(readback, snapshot.registry_generation)})
        }
        Err(failure) => json!({"id": id, "ok": false, "error": {
            "code": failure.code, "message": failure.message, "details": failure.details}}),
    }
}

fn graph_result(readback: &GraphReadback, registry_generation: u64) -> Value {
    let mut graph = Map::new();
    graph.insert("document_id".into(), json!(readback.graph_id));
    graph.insert("session".into(), json!(readback.session_token));
    graph.insert("revision".into(), json!(readback.revision));
    graph.insert("registry_generation".into(), json!(registry_generation));
    match &readback.authored {
        Ok(authored) => {
            graph.insert(
                "nodes".into(),
                authored.get("nodes").cloned().unwrap_or_else(|| json!([])),
            );
            if let Some(flag) = authored.get("bootstrapping") {
                graph.insert("bootstrapping".into(), flag.clone());
            }
            // The owner's persistence facts for this graph (wire v3 §8.1.1).
            if let Some(persistence) = &readback.persistence {
                graph.insert("persistence".into(), json!(persistence));
            }
            // Retained undo/redo counts at this same state (wire v3 §6.1).
            if let Some(history) = &readback.history {
                graph.insert("history".into(), json!(history));
            }
        }
        Err(failure) => {
            graph.insert(
                "error".into(),
                json!({
                    "code": failure.code, "message": failure.message, "details": failure.details,
                }),
            );
        }
    }
    Value::Object(graph)
}
