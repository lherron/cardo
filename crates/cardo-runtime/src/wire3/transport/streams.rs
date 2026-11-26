//! Event and query subscriptions and their live delivery loop.

use super::*;

/// An off-ring `after` (wire v3 §11), or a ledger source that is unknown or
/// can't answer (§3.7), leaves the connection unsubscribed and free to
/// subscribe again.
pub(crate) fn reusable(answer: &Value) -> bool {
    matches!(
        answer["error"]["code"].as_str(),
        Some("lag" | "source_unknown" | "source_unavailable")
    )
}

/// Maps one change on a subscribed connection to the lines it emits.
pub(crate) type Render = Box<dyn FnMut(&ServiceChange) -> Vec<Value> + Send>;

/// A subscribe request's reply, its runtime subscription, its renderer and
/// the ring lines it replays before the first live line.
pub(crate) type Subscribed = (Value, Subscription, Render, Vec<RingLine>);

/// A subscribe request's id and args, strictly shaped.
fn subscribe_envelope(line: &str) -> Result<(Value, Value), Value> {
    let Ok(request) = serde_json::from_str::<Map<String, Value>>(line) else {
        return Err(error(Value::Null, "malformed_request", "not a JSON object"));
    };
    let id = request.get("id").cloned().unwrap_or(Value::Null);
    if request
        .keys()
        .any(|key| !matches!(key.as_str(), "id" | "op" | "args" | "client" | "caller"))
    {
        return Err(error(id, "malformed_request", "unknown request field"));
    }
    let args = request.get("args").cloned().unwrap_or_else(|| json!({}));
    Ok((id, args))
}

pub(crate) fn subscribe_request(client: &KernelClient, line: &str) -> Result<Subscribed, Value> {
    let (id, args) = subscribe_envelope(line)?;
    let Some(args) = args.as_object() else {
        return Err(error(id, "invalid_argument", "args must be an object"));
    };
    if args.keys().any(|key| {
        !matches!(
            key.as_str(),
            "documents" | "kinds" | "after" | "incarnation" | "source"
        )
    }) {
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
    let graphs = strings("documents")?;
    let kinds = strings("kinds")?;
    if kinds.as_ref().is_some_and(|kinds| {
        kinds.iter().any(|kind| {
            !matches!(
                kind.as_str(),
                "receipt"
                    | "result.settled"
                    | "ingest.settled"
                    | "ingest.source"
                    | "registry.reloaded"
                    | "program.restarted"
            )
        })
    }) {
        return Err(error(id, "invalid_argument", "unknown event kind"));
    }
    let count = |key: &str| -> Result<Option<u64>, Value> {
        args.get(key)
            .map(|value| {
                value.as_u64().ok_or_else(|| {
                    error(
                        id.clone(),
                        "invalid_argument",
                        &format!("{key} must be a non-negative integer"),
                    )
                })
            })
            .transpose()
    };
    let after = count("after")?;
    let incarnation = count("incarnation")?;
    let current_incarnation = client.host_incarnation();
    match (after, incarnation) {
        (None, Some(_)) => {
            return Err(error(id, "invalid_argument", "incarnation requires after"));
        }
        // A cursor from another process is never admissible, whatever this
        // process's ring holds (`docs/cardo-wire-v3.md` §12).
        (Some(after), Some(incarnation)) if incarnation != current_incarnation => {
            return Err(json!({"id": id, "ok": false, "error": {
                "code": "lag",
                "message": format!(
                    "cursor {after} belongs to host incarnation {incarnation}, not the current \
                     {current_incarnation}; resync, then subscribe again"
                ),
                "details": {"after": after, "incarnation": incarnation,
                            "current_incarnation": current_incarnation},
            }}));
        }
        _ => {}
    }
    // A resume consults only the lanes these graphs name (`docs/cardo-wire-v3.md` §11).
    let lanes = graphs.clone();
    let admits = move |event: &Value| {
        let graph_id = event.get("document_id").and_then(Value::as_str);
        let kind = event.get("kind").and_then(Value::as_str).unwrap_or("");
        !(graph_id.is_some_and(|id| graphs.as_ref().is_some_and(|ids| !ids.contains(id)))
            || kinds.as_ref().is_some_and(|kinds| !kinds.contains(kind)))
    };
    let refused = |failure: AdmissionRefusal| error(id.clone(), &failure.code, &failure.message);
    let (subscription, replay) = match after {
        None => (client.subscribe().map_err(refused)?, None),
        Some(after) => match client.resume(after, lanes).map_err(refused)? {
            Resumed::Replay {
                lines,
                subscription,
            } => (subscription, Some(lines)),
            Resumed::Lagged {
                after,
                oldest,
                newest,
            } => {
                return Err(json!({"id": id, "ok": false, "error": {
                    "code": "lag",
                    "message": format!(
                        "cursor {after} is off the event ring (retained {oldest}..={newest}); \
                         resync, then subscribe again"
                    ),
                    "details": {"after": after, "oldest": oldest, "newest": newest},
                }}));
            }
        },
    };
    let mut result =
        json!({"cursor": subscription.cursor(), "host_incarnation": current_incarnation});
    let replay: Vec<RingLine> = replay
        .map(|lines| {
            let lines: Vec<RingLine> = lines
                .into_iter()
                .filter(|line| {
                    serde_json::from_str::<Value>(&line.line)
                        .is_ok_and(|parsed| admits(&parsed["event"]))
                })
                .collect();
            result["replayed"] = json!(lines.len());
            lines
        })
        .unwrap_or_default();
    let reply = json!({"id": id, "ok": true, "result": result});
    let render: Render = Box::new(move |change| {
        // An event that does not serialize is dropped, not fatal.
        match event_body(change) {
            Some(event) if admits(&event) => vec![json!({"event": event})],
            _ => vec![],
        }
    });
    Ok((reply, subscription, render, replay))
}

/// `query.subscribe`: the matching rows of the subscription's own initial
/// snapshot, then one `diff` per change to that row set.
pub(crate) fn query_subscribe_request(
    client: &KernelClient,
    line: &str,
) -> Result<Subscribed, Value> {
    let (id, args) = subscribe_envelope(line)?;
    let refuse = |failure: query::Failure| {
        json!({"id": id, "ok": false, "error": {
            "code": failure.code, "message": failure.message, "details": failure.details}})
    };
    let (filter, _) = query::parse(&args, true).map_err(refuse)?;
    let subscription = client
        .subscribe()
        .map_err(|failure| error(id.clone(), &failure.code, &failure.message))?;
    let snapshot = subscription.initial();
    let Some(readback) = snapshot.graphs.get(&filter.graph_id) else {
        return Err(error(id, "document_unknown", &filter.graph_id));
    };
    filter.check(readback).map_err(refuse)?;
    let hierarchies = query::hierarchies(readback);
    let rows = filter
        .rows(readback, hierarchies.as_deref())
        .map_err(refuse)?;
    if rows.len() > query::MAX_ROWS {
        return Err(refuse(query::Failure {
            code: "invalid_argument".into(),
            message: format!(
                "the filter matches {} rows, more than {}; narrow it",
                rows.len(),
                query::MAX_ROWS
            ),
            details: json!({"rule": "subscribe_too_wide"}),
        }));
    }
    let reply = json!({"id": id, "ok": true, "result": {
        "fence": query::fence(readback), "cursor": subscription.cursor(),
        "rows": rows.values().collect::<Vec<_>>()}});
    let render = query_render(filter, hierarchies, rows);
    Ok((reply, subscription, render, vec![]))
}

fn query_render(
    filter: Filter,
    hierarchies: Option<Vec<String>>,
    mut rows: BTreeMap<String, Value>,
) -> Render {
    Box::new(move |change| {
        let Some(readback) = change
            .change
            .graph
            .as_ref()
            .filter(|readback| readback.graph_id == filter.graph_id)
        else {
            return vec![];
        };
        let fresh = |readback| {
            filter
                .rows(readback, hierarchies.as_deref())
                .unwrap_or_default()
        };
        match change.change.kind {
            ChangeKind::Receipt => {
                let mut affected = BTreeSet::new();
                if let Some(deleted) = change
                    .change
                    .detail
                    .as_ref()
                    .and_then(|receipt| receipt.get("deleted"))
                    .and_then(Value::as_array)
                {
                    affected.extend(deleted.iter().filter_map(Value::as_str));
                }
                let changed = readback
                    .authored
                    .as_ref()
                    .ok()
                    .and_then(|authored| authored.get("changed"))
                    .and_then(Value::as_array);
                if let Some(changed) = changed {
                    affected.extend(
                        changed
                            .iter()
                            .filter_map(|node| node.get("id").and_then(Value::as_str)),
                    );
                }
                // Save only affected rows: neither copying nor re-filtering the
                // whole result set is needed for a node-local projection.
                let before: BTreeMap<String, Value> = affected
                    .iter()
                    .filter_map(|id| rows.remove(*id).map(|row| ((*id).to_owned(), row)))
                    .collect();
                if let Some(changed) = changed {
                    for node in changed.iter().filter(|node| filter.matches(node)) {
                        if let Some(id) = node.get("id").and_then(Value::as_str) {
                            rows.insert(id.to_owned(), filter.row(node, hierarchies.as_deref()));
                        }
                    }
                }
                let after = affected
                    .iter()
                    .filter_map(|id| rows.get(*id).map(|row| ((*id).to_owned(), row.clone())))
                    .collect();
                let (upsert, remove) = query::diff(&before, &after);
                if upsert.is_empty() && remove.is_empty() {
                    return vec![];
                }
                let receipt_id = change
                    .change
                    .detail
                    .as_ref()
                    .and_then(|receipt| receipt.get("receipt_id"))
                    .cloned();
                vec![json!({"diff": {
                    "cursor": change.seq, "receipt_id": receipt_id, "cause": change.cause,
                    "fence": query::fence(readback), "upsert": upsert, "remove": remove}})]
            }
            ChangeKind::GraphOpened | ChangeKind::GraphReplaced => {
                rows = fresh(readback);
                vec![json!({"diff": {"cursor": change.seq, "reset": true,
                    "fence": query::fence(readback), "rows": rows.values().collect::<Vec<_>>()}})]
            }
            ChangeKind::GraphClosed => {
                rows.clear();
                vec![json!({"diff": {"cursor": change.seq, "reset": true,
                    "fence": null, "rows": []}})]
            }
            _ => vec![],
        }
    })
}

/// Streams `subscription` through `render` while `requests` answers the
/// connection's other lines; ends with whatever `requests` returns.
pub(crate) fn subscribed<R: Read + AsRawFd, T>(
    reader: &mut BufReader<R>,
    stream: Socket,
    mut subscription: Subscription,
    mut render: Render,
    requests: impl FnOnce(&mut BufReader<R>, &Mutex<Socket>) -> T,
) -> T {
    let writer = Arc::new(Mutex::new(stream));
    let (stop, stopping) = crossbeam_channel::bounded::<()>(1);
    let stopped = Arc::new(AtomicBool::new(false));
    let event_writer = writer.clone();
    let event_stopped = stopped.clone();
    let event_thread = std::thread::Builder::new()
        .name("cardo-wire-subscriber".into())
        .spawn(move || {
            loop {
                let received = crossbeam_channel::select_biased! {
                    recv(stopping) -> _ => break,
                    recv(subscription.receiver()) -> received => received,
                };
                let Some(observation) = subscription.complete_recv(received) else {
                    break;
                };
                let delivering = perf::Timer::start();
                let (lines, lag) = match observation {
                    Observation::Change(change) => (render(&change), false),
                    // `after` is the last cursor delivered: resume from it.
                    Observation::Lagged { after, .. } => (
                        vec![json!({"event": {"kind": "lag", "after": after}})],
                        true,
                    ),
                    Observation::Closed { .. } => break,
                };
                let mut socket = lock(&event_writer);
                if event_stopped.load(Ordering::Acquire) {
                    break;
                }
                let failed = lines
                    .iter()
                    .any(|line| write_line(&mut socket, line).is_err());
                if !lines.is_empty() {
                    perf::record_measurement("subscription.deliver", delivering.elapsed());
                }
                if failed || lag {
                    let _ = socket.shutdown(Shutdown::Both);
                    break;
                }
            }
            event_stopped.store(true, Ordering::Relaxed);
        })
        .expect("spawn a subscriber thread");
    let rebound = requests(reader, &writer);
    {
        let _socket = lock(&writer);
        stopped.store(true, Ordering::Release);
        let _ = stop.try_send(());
    }
    let _ = event_thread.join();
    rebound
}
