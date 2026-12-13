//! Wire v3 request dispatch and the subscription connection loop.

use super::catalogue::{Narrow, discover, discovery_projection};
use super::*;

struct Release<'a> {
    owners: &'a Owners,
    conn: ConnectionId,
}
impl Drop for Release<'_> {
    fn drop(&mut self) {
        self.owners.release(self.conn);
    }
}

/// How a subscribed connection's stream ended.
enum Ended {
    /// The client left or the socket failed.
    Gone,
    /// The stream's owner was retired: the connection takes requests again.
    Retired,
}

pub(crate) fn connection(stream: Socket, single: Option<Endpoint>, owners: &Owners) {
    let conn = ConnectionId(owners.next.fetch_add(1, Ordering::Relaxed));
    let connection = crate::service::ConnectionContext {
        protocol3: true,
        ..Default::default()
    };
    let _release = Release { owners, conn };
    let mut reader = BufReader::new(stream.clone());
    let writer = Arc::new(Mutex::new(stream));
    let held = HeldCalls::new(writer.clone());
    let mut first = true;
    loop {
        held.capacity();
        let Some(line) = transport::read_line(&mut reader) else {
            break;
        };
        let started = perf::Timer::start();
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let mut log = RequestLog::new(&String::from_utf8_lossy(&line));
        let send = |log: &mut RequestLog, reply: &Value, op: Option<&str>| {
            if op == Some("graph.batch") && reply["ok"] == false {
                *connection.state.lock().expect("connection state") = None;
            }
            let completed = (reply.get("error").is_some()
                || matches!(op, Some("kernel.health" | "kernel.status")))
            .then(|| {
                let mut reply = reply.clone();
                names::complete_reply(&mut reply, op);
                reply
            });
            let reply = completed.as_ref().unwrap_or(reply);
            log.reply(reply);
            let sent = write_line(&mut lock(&writer), reply);
            if let Some(op) = op {
                perf::record_measurement(&format!("op.{op}"), started.elapsed());
            }
            sent
        };
        let Ok(line) = String::from_utf8(line) else {
            first = false;
            let answer =
                transport::error(Value::Null, "malformed_request", "the line is not UTF-8");
            if send(&mut log, &answer, None).is_err() {
                break;
            }
            continue;
        };
        let mut request = match Request::parse(&line, owners, &mut log) {
            Ok(request) => request,
            Err(answer) => {
                first = false;
                if send(&mut log, &answer, None).is_err() {
                    break;
                }
                continue;
            }
        };
        if !crate::redproof::broken("caller_admission")
            && let Kind::Routed { router, .. } = &owners.kind
        {
            request.caller = router.caller(&CallerRequest {
                envelope: &request.envelope,
                connection: conn,
                module: request.module.as_ref(),
            });
        } else if let Some(module) = &request.module {
            request.caller = Some(json!(module));
        }
        let context = crate::service::ConnectionContext {
            module: request.module.clone(),
            ..connection.clone()
        };
        let op = request.op.clone();
        // These base routes run before catalog admission. Apply the same
        // placement rule before their existing argument checks.
        if matches!(
            op.as_str(),
            "owner.list" | "registry.discover" | "events.subscribe" | "query.subscribe"
        ) && let Some(target) = &request.target
        {
            if request.args.get("target").is_some() {
                let answer = transport::error(
                    request.id,
                    "invalid_argument",
                    "give the fence once, at the top level or in args.target",
                );
                if send(&mut log, &answer, Some(&op)).is_err() {
                    break;
                }
                continue;
            }
            if let Some(args) = request.args.as_object_mut() {
                args.insert("target".into(), target.clone());
            }
        }
        // Neither of these consumes the first-request slot.
        if op == "owner.list" {
            let answer = owner_list(owners, &request);
            if send(&mut log, &answer, Some(&op)).is_err() {
                break;
            }
            continue;
        }
        if owners.host_op(&op) {
            let answer = host(owners, conn, single.as_ref(), &request);
            if send(&mut log, &answer, Some(&op)).is_err() {
                break;
            }
            if answer["ok"] == true {
                owners.answered(conn, &op);
            }
            continue;
        }
        // A detach names only this connection, so it needs no owner.
        if op == "session.shutdown" {
            held.stop();
            let answer = json!({"id": request.id, "ok": true, "result": {"detached": true}});
            let _ = send(&mut log, &answer, Some(&op));
            break;
        }
        if op == "registry.discover" && request.owner.is_none() && owners.default().is_none() {
            match owners.app_catalog() {
                Ok(Some(catalog)) => {
                    first = false;
                    let generation = catalog["generation"].clone();
                    let mut answer = match Narrow::parse(&request.args) {
                        Ok(narrow) => discovery_projection(owners, None, catalog, narrow, &request),
                        Err(failure) => refused(request.id.clone(), failure),
                    };
                    answer["generation"] = generation;
                    if send(&mut log, &answer, Some(&op)).is_err() {
                        break;
                    }
                    continue;
                }
                Ok(None) => {}
                Err(failure) => {
                    if send(&mut log, &refused(request.id, failure), Some(&op)).is_err() {
                        break;
                    }
                    continue;
                }
            }
        }
        let (name, endpoint) = match owners.resolve(request.owner.as_deref(), conn, single.as_ref())
        {
            Ok(resolved) => resolved,
            Err(failure) => {
                if send(&mut log, &refused(request.id, failure), Some(&op)).is_err() {
                    break;
                }
                continue;
            }
        };
        let send = |log: &mut RequestLog, reply: Value, op: Option<&str>| {
            send(log, &with_generation(reply, &endpoint.client), op)
        };
        if op == "registry.discover" {
            first = false;
            let answer = discover(owners, &name, &endpoint, &request);
            if send(&mut log, answer, Some(&op)).is_err() {
                break;
            }
            continue;
        }
        if first && matches!(op.as_str(), "events.subscribe" | "query.subscribe") {
            let line = match names::request_in(&op, request.args.clone(), false) {
                Ok((op2, args)) => request.owner_line(&op2, args),
                Err(failure) => {
                    first = false;
                    if send(&mut log, refused(request.id, failure), Some(&op)).is_err() {
                        break;
                    }
                    continue;
                }
            };
            let epoch = owners.epoch(&name);
            let ended = || owners.epoch(&name) != epoch;
            match subscribe(
                owners,
                &endpoint,
                &op,
                &line,
                &mut reader,
                &writer,
                &mut log,
                &ended,
            ) {
                Subscribe::Refused(answer) => {
                    first = transport::reusable(&answer);
                    let answer = names::reply_out(&op, answer);
                    if send(&mut log, answer, Some(&op)).is_err() {
                        break;
                    }
                    continue;
                }
                Subscribe::Streamed(Ended::Retired) => {
                    if write_line(&mut lock(&writer), &json!({"event": {"kind": "closed"}}))
                        .is_err()
                    {
                        break;
                    }
                    first = true;
                    continue;
                }
                Subscribe::Streamed(Ended::Gone) => break,
            }
        }
        first = false;
        if op == "graph.batch"
            && let Some(failure) = host_call(owners, &request.args)
        {
            if send(&mut log, refused(request.id, failure), Some(&op)).is_err() {
                break;
            }
            continue;
        }
        // Check the operation name at admission, independently of arguments
        // or later type/guide lookup refusals. Protocol 2 keeps its old code.
        let admission = match owners.admission(&name, &endpoint, Some(&op)) {
            Ok(admission) => admission,
            Err(failure) => {
                if send(&mut log, refused(request.id, failure), Some(&op)).is_err() {
                    break;
                }
                continue;
            }
        };
        // Only a non-base declaration can own args.target as operation input.
        let target_input = admission.wire[&op];
        if !target_input && request.target.is_some() && request.args.get("target").is_some() {
            let answer = transport::error(
                request.id,
                "invalid_argument",
                "give the fence once, at the top level or in args.target",
            );
            if send(&mut log, answer, Some(&op)).is_err() {
                break;
            }
            continue;
        }
        if !target_input
            && let Some(target) = &request.target
            && let Some(args) = request.args.as_object_mut()
        {
            args.insert("target".into(), target.clone());
        }
        let (op2, args) = match names::request_in(&op, request.args, target_input) {
            Ok(translated) => translated,
            Err(failure) => {
                if send(&mut log, refused(request.id, failure), Some(&op)).is_err() {
                    break;
                }
                continue;
            }
        };
        let route = admission.owner.get(&op2);
        if target_input && request.target.is_none() && route.is_some_and(|route| route.fenced_write)
        {
            let mut answer = transport::error(
                request.id,
                "target_required",
                "a write to a graph presents the fence returned by a read of that graph",
            );
            names::error_out(&mut answer["error"]);
            answer["error"]["details"]["violations"][0]["fix"] = json!(
                "read the graph, then put its fence in the request’s top-level target.fence; args.target is operation input"
            );
            if send(&mut log, answer, Some(&op)).is_err() {
                break;
            }
            continue;
        }
        let mut envelope_target = request.target.clone();
        if target_input
            && let Some(target) = &mut envelope_target
            && let Err(failure) = names::fence_in(target)
        {
            if send(&mut log, refused(request.id, failure), Some(&op)).is_err() {
                break;
            }
            continue;
        }
        let request_graph = args["document_id"].as_str().map(str::to_owned);
        let current_map: Option<Current> = match &owners.kind {
            Kind::Routed { router, .. } => router.current_graph(&name),
            Kind::One(_) => endpoint
                .current
                .clone()
                .map(|map| Arc::new(move |op: &str, _: Option<&str>| map(op)) as Current),
        };
        let writes = route.is_some_and(|route| route.writes)
            || matches!(op2.as_str(), "document.undo" | "document.redo");
        if op2 == "resync" {
            let answer = names::reply_out(
                &op2,
                transport::resync_jobs(&endpoint.client, request.id, &args),
            );
            if send(&mut log, answer, Some(&op)).is_err() {
                break;
            }
            continue;
        }
        // Discovery authorizes the trusted in-process current route for graph
        // reads. The shared wire fence parser still rejects a client-sent
        // "current" and honours any explicit fence before calling this hook.
        let read_graph = if (target_input || args.get("target").is_none())
            && route.is_some_and(|route| route.graph_read)
        {
            request_graph.clone()
        } else {
            None
        };
        let current = |name: &str| {
            read_graph.clone().or_else(|| {
                current_map
                    .as_deref()
                    .and_then(|f| f(name, request_graph.as_deref()))
            })
        };
        let mut pending = None;
        let admit = |graph: &str| {
            if writes && let Kind::Routed { router, .. } = &owners.kind {
                router.admit_graph_write(&name, graph)
            } else {
                Ok(())
            }
        };
        let (answer, _) = transport::dispatch_connected(
            &endpoint.client,
            Some(&current),
            request.id,
            &op2,
            args,
            request.cause,
            request.caller,
            Some(&mut pending),
            Some(&admit),
            Some(context),
            envelope_target.as_ref().filter(|_| target_input),
            target_input,
        );
        if let Some((id, submitted)) = pending {
            held.submit(HeldCall {
                id,
                client: endpoint.client.clone(),
                command_id: submitted.command_id,
                reply: submitted.reply.into_receiver(),
                request_log: log,
                started: std::time::Instant::now() - started.elapsed().wall,
                operation: op,
                finish: {
                    let client = endpoint.client.clone();
                    Box::new(move |answer| with_generation(names::reply_out(&op2, answer), &client))
                },
            });
            continue;
        }
        if answer.is_null() {
            break;
        }
        let mut answer = names::reply_out(&op2, answer);
        if target_input && answer["error"]["code"] == "target_required" {
            answer["error"]["details"]["violations"][0]["fix"] = json!(
                "read the graph, then put its fence in the request’s top-level target.fence; args.target is operation input"
            );
        }
        if send(&mut log, answer, Some(&op)).is_err() {
            break;
        }
    }
}

/// A `graph.batch` call naming one of the router's host operations, which
/// are unfenced and served off the owner, so no batch runs them (design
/// §5.7). The owner judges every other call.
fn host_call(owners: &Owners, args: &Value) -> Option<Refusal> {
    let calls = args.get("calls")?.as_array()?;
    let (index, op) = calls.iter().enumerate().find_map(|(index, call)| {
        let op = call.get("op")?.as_str()?;
        owners.host_op(op).then_some((index, op))
    })?;
    let message =
        format!("call {index}, {op}, cannot run in a batch: it is unfenced (fences: none)");
    Some(refusal(
        "batch_call_unsupported",
        &message,
        json!({"call": {"index": index, "op": op}, "violations": [{
            "path": format!("calls[{index}].op"), "rule": "batch_call_unsupported",
            "message": message, "fix": format!("send {op} on its own, outside the batch")}]}),
    ))
}

fn owner_list(owners: &Owners, request: &Request) -> Value {
    if request.args.as_object().is_none_or(|args| !args.is_empty()) {
        return transport::error(
            request.id.clone(),
            "invalid_argument",
            "owner.list takes no arguments",
        );
    }
    let list = owners.inventory();
    let default = owners.default();
    json!({"id": request.id, "ok": true, "result": {"owners": list, "default": default}})
}

/// A router host operation. It needs no owner; when the request names one,
/// or there is a default, that owner's catalog is checked for a collision.
fn host(
    owners: &Owners,
    conn: ConnectionId,
    single: Option<&Endpoint>,
    request: &Request,
) -> Value {
    let Kind::Routed { router, .. } = &owners.kind else {
        unreachable!("host operations are routed");
    };
    let Some(args) = request.args.as_object() else {
        return transport::error(
            request.id.clone(),
            "invalid_argument",
            "args must be an object",
        );
    };
    if args.contains_key("target") || request.target.is_some() {
        return transport::error(
            request.id.clone(),
            "invalid_argument",
            "host operations take no fence",
        );
    }
    let endpoint = match (request.owner.as_deref(), owners.default()) {
        (None, None) => None,
        (owner, _) => match owners.resolve(owner, conn, single) {
            Ok((name, endpoint)) => Some((name, endpoint)),
            Err(failure) => return names::reply_out("", refused(request.id.clone(), failure)),
        },
    };
    let result = endpoint
        .as_ref()
        .map_or(Ok(()), |(name, endpoint)| {
            owners.admission(name, endpoint, None).map(|_| ())
        })
        .and_then(|()| {
            router.host_op_for_owner(
                conn,
                endpoint.as_ref().map(|(name, _)| name.as_str()),
                &request.op,
                &request.args,
                request.caller.as_ref(),
            )
        });
    let answer = match result {
        Ok(value) => json!({"id": request.id, "ok": true, "result": value}),
        Err(failure) => refused(request.id.clone(), failure),
    };
    let answer = names::reply_out("", answer);
    match endpoint {
        Some((_, endpoint)) => with_generation(answer, &endpoint.client),
        None => answer,
    }
}

/// The generation observed after answering: clients refresh their catalogue
/// before their next call when this moves (lattice v1 §7).
fn with_generation(mut reply: Value, client: &KernelClient) -> Value {
    let generation = match client.inspect_registry() {
        Ok(Some(registry)) => Some(registry.generation()),
        // Adapters without registry inspection can still report it in their snapshot.
        _ => client
            .snapshot_for_graph(None)
            .ok()
            .map(|snapshot| snapshot.registry_generation),
    };
    if let Some(generation) = generation {
        reply["generation"] = json!(generation);
    }
    reply
}

enum Subscribe {
    Refused(Value),
    Streamed(Ended),
}

/// A first-request subscribe on `endpoint`: a kernel event stream, a ledger
/// source or a query stream, translated line by line.
#[allow(clippy::too_many_arguments)]
fn subscribe<R: Read + SocketHandle>(
    owners: &Owners,
    endpoint: &Endpoint,
    op: &str,
    line: &str,
    reader: &mut BufReader<R>,
    writer: &Arc<Mutex<Socket>>,
    log: &mut RequestLog,
    ended: &dyn Fn() -> bool,
) -> Subscribe {
    let client = &endpoint.client;
    let requests = |reader: &mut BufReader<R>, writer: &Mutex<Socket>| {
        subscribed_requests(reader, writer, owners, client, ended)
    };
    if op == "events.subscribe" && ledger::named(line).is_some() {
        return match ledger::admit(&endpoint.ledger, line, client.host_incarnation()) {
            Ok((reply, admitted)) => {
                let reply = with_generation(reply, client);
                log.reply(&reply);
                if write_line(&mut lock(writer), &reply).is_err() {
                    return Subscribe::Streamed(Ended::Gone);
                }
                log.open(&reply);
                let stream = lock(writer).clone();
                Subscribe::Streamed(ledger::stream_until(reader, stream, admitted, requests))
            }
            Err(answer) => Subscribe::Refused(answer),
        };
    }
    let accepted = if op == "query.subscribe" {
        transport::query_subscribe_request(client, line)
    } else {
        transport::subscribe_request(client, line)
    };
    let (reply, subscription, render, replay) = match accepted {
        Ok(accepted) => accepted,
        Err(answer) => return Subscribe::Refused(answer),
    };
    let reply = with_generation(names::reply_out(op, reply), client);
    log.reply(&reply);
    let mut sent = write_line(&mut lock(writer), &reply);
    for ring in replay {
        let line = serde_json::from_str::<Value>(&ring.line)
            .map(names::line_out)
            .unwrap_or(Value::Null);
        sent = sent.and_then(|()| {
            if line.is_null() {
                lock(writer).write_all(format!("{}\n", ring.line).as_bytes())
            } else {
                write_line(&mut lock(writer), &line)
            }
        });
    }
    if sent.is_err() {
        return Subscribe::Streamed(Ended::Gone);
    }
    log.open(&reply);
    drop(reply);
    let render: transport::Render = Box::new(move |change, previous| {
        render(change, previous)
            .into_iter()
            .map(names::line_out)
            .collect()
    });
    let stream = lock(writer).clone();
    Subscribe::Streamed(transport::subscribed(
        reader,
        stream,
        subscription,
        render,
        requests,
    ))
}

/// A subscribed connection's other lines: `owner.list` is answered, every
/// other line refuses `connection_subscribed`. Ends when the client leaves
/// or the stream's owner is retired.
fn subscribed_requests(
    reader: &mut BufReader<impl Read + SocketHandle>,
    writer: &Mutex<Socket>,
    owners: &Owners,
    client: &KernelClient,
    ended: &dyn Fn() -> bool,
) -> Ended {
    loop {
        let line = match transport::polled_line(reader, ended) {
            Err(()) => return Ended::Retired,
            Ok(Some(line)) => line,
            Ok(None) => return Ended::Gone,
        };
        let line = String::from_utf8_lossy(&line);
        if line.trim().is_empty() {
            continue;
        }
        let mut log = RequestLog::new(&line);
        let reply = match Request::parse(&line, owners, &mut log) {
            Ok(request) if request.op == "owner.list" => owner_list(owners, &request),
            Ok(request) => transport::error(
                request.id,
                "connection_subscribed",
                "connection is subscribed",
            ),
            Err(answer) if answer["error"]["code"] == "credential_unknown" => answer,
            Err(_) => {
                let id = serde_json::from_str::<Value>(&line)
                    .ok()
                    .and_then(|value| value.get("id").cloned())
                    .unwrap_or(Value::Null);
                transport::error(id, "connection_subscribed", "connection is subscribed")
            }
        };
        let mut reply = with_generation(reply, client);
        names::complete_reply(&mut reply, None);
        log.reply(&reply);
        if write_line(&mut lock(writer), &reply).is_err() {
            return Ended::Gone;
        }
    }
}
