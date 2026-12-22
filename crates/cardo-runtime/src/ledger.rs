//! Ledger sources on the wire (`docs/cardo-wire-v3.md` §13).
//!
//! A product registers [`LedgerSource`]s when it composes the kernel.
//! Discovery declares each one (`durability: ledger`) beside the kernel's own
//! ring stream (`kernel`, `durability: ring`). `events.subscribe {source}`
//! streams one source per connection, from the ledger's own `{incarnation,
//! seq}` cursor. Replay and live are one `read_after` loop on the
//! connection's thread: a read that returned rows reads again at once, and
//! only an empty read waits for the source's wake or the poll
//! (`docs/cardo-subscriptions-v1.md` §5.4). The ring is never consulted for a
//! ledger source, and the owner thread never reads one.

use crate::wire3::transport::Socket;
use cardo_store::ledger::{LedgerRow, LedgerSource, ReadBatch, SourceError};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::io::{self, BufReader};
use std::net::Shutdown;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

/// The kernel's own event stream (wire v3 §11), the default `source`.
pub const KERNEL: &str = "kernel";
/// Rows per `read_after`.
const BATCH: usize = 256;
/// The wait after an empty read when no wake arrives.
const POLL: Duration = Duration::from_millis(250);
/// The longest wait between retries of an unavailable source.
const BACKOFF_MAX: Duration = Duration::from_secs(5);
/// Admissions that may meet a replacement before admission gives up.
const ADMIT_ATTEMPTS: usize = 3;

#[derive(Clone)]
struct Registered {
    source: Arc<dyn LedgerSource>,
    filter: Value,
    retention: String,
}

/// The ledger sources a kernel serves (wire v3 §13). The product builds one and
/// hands clones to [`CoreAdapter::ledger_sources`](crate::core_adapter::CoreAdapter::ledger_sources)
/// for discovery and to [`WireServer::with_ledger_sources`](crate::wire3::WireServer::with_ledger_sources)
/// to serve them.
#[derive(Clone, Default)]
pub struct LedgerSources {
    sources: Arc<RwLock<BTreeMap<String, Registered>>>,
}

impl LedgerSources {
    /// An empty set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers `source` under its own name ([`LedgerSource::source`]).
    /// `filter` is the schema of the source-defined filter, which discovery
    /// declares; `retention` is the product's retention policy in words.
    /// Refuses a blank name, `kernel`, and a name already registered.
    pub fn register(
        &mut self,
        source: Arc<dyn LedgerSource>,
        filter: Value,
        retention: impl Into<String>,
    ) -> Result<(), String> {
        let name = source.source().to_owned();
        if name.trim().is_empty()
            || name == KERNEL
            || self
                .sources
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .contains_key(&name)
        {
            return Err(format!(
                "a ledger source needs a nonblank name other than {KERNEL:?} that is not already \
                 registered, not {name:?}"
            ));
        }
        self.sources
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(
                name,
                Registered {
                    source,
                    filter,
                    retention: retention.into(),
                },
            );
        Ok(())
    }

    /// Whether this source is currently declared.
    pub fn contains(&self, name: &str) -> bool {
        self.sources
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(name)
    }

    /// Replace the sources named in `removed` with `added`, each a source, its
    /// filter schema and its retention in words, as one change. Existing
    /// subscriptions retain their admitted readers; new admissions see either
    /// complete set.
    pub fn replace(
        &self,
        removed: &[String],
        added: Vec<(Arc<dyn LedgerSource>, Value, String)>,
    ) -> Result<(), String> {
        let mut sources = self.sources.write().unwrap_or_else(PoisonError::into_inner);
        let mut names = std::collections::BTreeSet::new();
        for (source, _, _) in &added {
            let name = source.source();
            if name.trim().is_empty()
                || name == KERNEL
                || !names.insert(name.to_string())
                || (sources.contains_key(name) && !removed.iter().any(|n| n == name))
            {
                return Err(format!(
                    "source {name:?} is reserved or already declared; choose another ledger name"
                ));
            }
        }
        for name in removed {
            sources.remove(name);
        }
        for (source, filter, retention) in added {
            sources.insert(
                source.source().to_string(),
                Registered {
                    source,
                    filter,
                    retention,
                },
            );
        }
        Ok(())
    }

    /// Removes a declaration while retaining the ledger's durable rows.
    pub fn unregister(&self, name: &str) {
        self.sources
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(name);
    }

    /// Discovery's `sources`: `kernel` with `ring` as its retention, and each
    /// ledger source, sorted by name.
    pub fn discovery(&self, ring: &Value) -> Value {
        let mut entries: Vec<Value> = self
            .sources
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(name, registered)| {
                json!({"name": name, "durability": "ledger", "filter": registered.filter,
                       "retention": {"description": registered.retention}})
            })
            .collect();
        entries.push(json!({"name": KERNEL, "durability": "ring", "retention": ring}));
        entries.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
        Value::Array(entries)
    }
}

/// The ledger source a subscribe request names, if it names one other than
/// `kernel`. `None` sends the request down the kernel's own path.
pub(crate) fn named(line: &str) -> Option<String> {
    let request = serde_json::from_str::<Value>(line).ok()?;
    match request.get("args")?.get("source")? {
        Value::String(name) if name == KERNEL => None,
        Value::String(name) => Some(name.clone()),
        // Not a string: the ledger path refuses it with invalid_argument.
        other => Some(other.to_string()),
    }
}

/// An admitted ledger subscription, ready to stream.
pub(crate) struct Admitted {
    name: String,
    source: Arc<dyn LedgerSource>,
    filter: Value,
    incarnation: String,
    cursor: i64,
    first: ReadBatch,
}

fn refusal(id: &Value, code: &str, message: String, details: Value) -> Value {
    json!({"id": id, "ok": false, "error": {"code": code, "message": message, "details": details}})
}

fn source_failure(id: &Value, name: &str, failure: SourceError) -> Value {
    match failure {
        SourceError::Filter(message) => refusal(
            id,
            "invalid_argument",
            format!("ledger source {name} refused the filter: {message}"),
            json!({"rule": "filter"}),
        ),
        other => refusal(
            id,
            "source_unavailable",
            format!("ledger source {name} cannot answer: {other}"),
            json!({"source": name}),
        ),
    }
}

/// Admits `events.subscribe {source, after?, incarnation?, filter?}`.
/// The reply on success; on a refusal, the answer to write. A refusal leaves
/// the connection unsubscribed.
pub(crate) fn admit(
    sources: &LedgerSources,
    line: &str,
    host_incarnation: u64,
) -> Result<(Value, Admitted), Value> {
    let request: Map<String, Value> = serde_json::from_str(line).map_err(|_| {
        refusal(
            &Value::Null,
            "malformed_request",
            "not a JSON object".into(),
            json!({}),
        )
    })?;
    let id = request.get("id").cloned().unwrap_or(Value::Null);
    if request
        .keys()
        .any(|key| !matches!(key.as_str(), "id" | "op" | "args" | "client" | "caller"))
    {
        return Err(refusal(
            &id,
            "malformed_request",
            "unknown request field".into(),
            json!({}),
        ));
    }
    let invalid = |message: &str| refusal(&id, "invalid_argument", message.into(), json!({}));
    let Some(args) = request.get("args").and_then(Value::as_object) else {
        return Err(invalid("args must be an object"));
    };
    let Some(name) = args.get("source").and_then(Value::as_str) else {
        return Err(invalid("source must be a string"));
    };
    if args.contains_key("documents") || args.contains_key("kinds") {
        return Err(invalid(
            "documents and kinds filter kernel lines; a ledger source takes filter",
        ));
    }
    if args
        .keys()
        .any(|key| !matches!(key.as_str(), "source" | "after" | "incarnation" | "filter"))
    {
        return Err(invalid("unknown events.subscribe filter"));
    }
    let after = match args.get("after") {
        None => None,
        Some(value) => Some(
            value
                .as_u64()
                .and_then(|after| i64::try_from(after).ok())
                .ok_or_else(|| invalid("after must be a non-negative integer"))?,
        ),
    };
    let incarnation = match args.get("incarnation") {
        None => None,
        Some(value) => Some(
            value
                .as_str()
                .ok_or_else(|| invalid("a ledger source's incarnation is a string"))?
                .to_owned(),
        ),
    };
    let filter = args.get("filter").cloned().unwrap_or_else(|| json!({}));
    let registered = sources
        .sources
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .get(name)
        .cloned();
    let Some(registered) = registered else {
        return Err(refusal(
            &id,
            "source_unknown",
            format!("no event source {name:?}; discovery lists the sources"),
            json!({"source": name, "fix": "load the module declaring this ledger; discovery lists active sources"}),
        ));
    };
    let source = registered.source.clone();
    let failed = |failure| source_failure(&id, name, failure);
    let lag = |message: String, details: Value| refusal(&id, "lag", message, details);
    for _ in 0..ADMIT_ATTEMPTS {
        let (cursor, first) = match (&after, &incarnation) {
            (Some(after), Some(incarnation)) => {
                let after = if crate::redproof::broken("ledger_repeat_cursor") {
                    after.saturating_sub(1)
                } else {
                    *after
                };
                let batch = source.read_after(after, &filter, BATCH).map_err(failed)?;
                if &batch.incarnation != incarnation {
                    return Err(lag(
                        format!(
                            "cursor {after} belongs to ledger incarnation {incarnation}, not the \
                             current {}; subscribe without after",
                            batch.incarnation
                        ),
                        json!({"source": name, "after": after, "incarnation": incarnation,
                               "current_incarnation": batch.incarnation}),
                    ));
                }
                if after < batch.floor {
                    return Err(lag(
                        format!(
                            "cursor {after} is below the ledger's floor {}; subscribe without after",
                            batch.floor
                        ),
                        json!({"source": name, "after": after, "floor": batch.floor}),
                    ));
                }
                // A head of the batch's incarnation, taken at or after its
                // snapshot: bracketed by the incarnation read after it.
                let head = source.head().map_err(failed)?;
                if source.incarnation().map_err(failed)? != batch.incarnation {
                    continue;
                }
                if after > head {
                    return Err(lag(
                        format!("cursor {after} is ahead of the ledger's head {head}"),
                        json!({"source": name, "after": after, "head": head}),
                    ));
                }
                (after, batch)
            }
            (None, None) => {
                let incarnation = source.incarnation().map_err(failed)?;
                let head = source.head().map_err(failed)?;
                let batch = source.read_after(head, &filter, BATCH).map_err(failed)?;
                if batch.incarnation != incarnation {
                    continue;
                }
                (head, batch)
            }
            _ => {
                return Err(invalid(
                    "a ledger source's after and incarnation come together",
                ));
            }
        };
        let reply = json!({"id": id, "ok": true, "result": {
            "source": name, "incarnation": first.incarnation, "cursor": cursor,
            "floor": first.floor, "host_incarnation": host_incarnation}});
        return Ok((
            reply,
            Admitted {
                name: name.to_owned(),
                incarnation: first.incarnation.clone(),
                source,
                filter,
                cursor,
                first,
            },
        ));
    }
    Err(refusal(
        &id,
        "source_unavailable",
        format!("ledger source {name} was replaced during each of {ADMIT_ATTEMPTS} admissions"),
        json!({"source": name}),
    ))
}

fn row_line(name: &str, incarnation: &str, row: &LedgerRow) -> Value {
    json!({"event": {"kind": "ledger.row", "source": name, "incarnation": incarnation,
                     "cursor": row.seq,
                     "row": {"kind": row.kind, "identity": row.identity, "payload": row.payload}}})
}

/// Streams an admitted subscription until the client leaves, the socket is
/// shut down, or the cursor stops being valid. The connection's other
/// lines are answered `connection_subscribed`, as on the kernel's stream.
pub(crate) fn stream_until<R, T>(
    reader: &mut BufReader<R>,
    stream: Socket,
    admitted: Admitted,
    requests: impl FnOnce(&mut BufReader<R>, &Mutex<Socket>) -> T,
) -> T {
    let writer = Arc::new(Mutex::new(stream));
    let stopped = Arc::new(AtomicBool::new(false));
    let pump = {
        let (writer, stopped) = (writer.clone(), stopped.clone());
        let thread = std::thread::Builder::new().name("cardo-ledger-pump".into());
        thread
            .spawn(move || {
                pump(&writer, &stopped, admitted);
                if !stopped.swap(true, Ordering::Relaxed) {
                    let socket = writer.lock().unwrap_or_else(PoisonError::into_inner);
                    let _ = socket.shutdown(Shutdown::Both);
                }
            })
            .expect("spawn a ledger pump thread")
    };
    let result = requests(reader, &writer);
    stopped.store(true, Ordering::Relaxed);
    let _ = pump.join();
    result
}

fn write_lines(writer: &Mutex<Socket>, lines: &[Value]) -> io::Result<()> {
    let mut socket = writer.lock().unwrap_or_else(PoisonError::into_inner);
    for line in lines {
        crate::wire3::transport::write_line(&mut socket, line)?;
    }
    Ok(())
}

fn pump(writer: &Mutex<Socket>, stopped: &AtomicBool, admitted: Admitted) {
    let Admitted {
        name,
        source,
        filter,
        incarnation,
        mut cursor,
        first,
    } = admitted;
    let wake = source.wake();
    let mut next = Some(first);
    let mut caught_up = false;
    let mut backoff = POLL;
    while !stopped.load(Ordering::Relaxed) {
        let batch = match next.take() {
            Some(batch) => batch,
            None => match source.read_after(cursor, &filter, BATCH) {
                Ok(batch) => {
                    backoff = POLL;
                    batch
                }
                // Retried, never skipped.
                Err(_) => {
                    let _ = wake.wait(backoff);
                    backoff = (backoff * 2).min(BACKOFF_MAX);
                    continue;
                }
            },
        };
        let delivering = crate::perf::Timer::start();
        let ended = if batch.incarnation != incarnation {
            Some(
                json!({"event": {"kind": "lag", "source": name, "after": cursor,
                "incarnation": incarnation, "current_incarnation": batch.incarnation}}),
            )
        } else if batch.floor > cursor {
            Some(
                json!({"event": {"kind": "lag", "source": name, "after": cursor,
                "floor": batch.floor}}),
            )
        } else {
            None
        };
        if let Some(lag) = ended {
            let _ = write_lines(writer, &[lag]);
            return;
        }
        let mut lines: Vec<Value> = batch
            .rows
            .iter()
            .filter(|row| row.seq > cursor)
            .map(|row| row_line(&name, &incarnation, row))
            .collect();
        let empty = batch.rows.is_empty();
        let last = batch.rows.last().map_or(cursor, |row| row.seq);
        cursor = cursor.max(batch.scanned_through).max(last);
        if empty && !caught_up {
            caught_up = true;
            lines.push(json!({"event": {"kind": "caught_up", "source": name,
                "incarnation": incarnation, "cursor": cursor}}));
        }
        let written = write_lines(writer, &lines);
        if !lines.is_empty() {
            crate::perf::record_measurement("subscription.deliver", delivering.elapsed());
        }
        if written.is_err() {
            return;
        }
        if empty {
            let _ = wake.wait(POLL);
        }
    }
}
