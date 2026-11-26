//! Socket, dispatch and subscription plumbing for the protocol 3 server.

use crate::ledger::LedgerSources;
use crate::perf;
use crate::query::{self, Filter};
use crate::service::*;
use cardo_core::{Fence, OperationDeclaration};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::Shutdown;
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

/// A bound wire socket, ready to accept connections. Dropping it removes
/// the socket file.
pub struct WireServer {
    client: Option<KernelClient>,
    owners: Arc<crate::wire3::Owners>,
    listener: UnixListener,
    socket: PathBuf,
    current: Option<Current>,
    ledger: LedgerSources,
    stop: Arc<Stopping>,
}

/// One stable address in a routed socket's inventory.
#[derive(Debug, Clone, serde::Serialize)]
pub struct OwnerInfo {
    pub name: String,
    pub started: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attached: Option<Vec<String>>,
}

/// Opaque connection identity, unique within a routed server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ConnectionId(pub(crate) u64);

impl ConnectionId {
    /// The id a host uses for a call it makes itself, never a socket's.
    pub const HOST: ConnectionId = ConnectionId(u64::MAX);
}

/// A router refusal, including host-supplied recovery details.
pub type Refusal = DispatchFailure;

/// Product-owned inventory and lazy owner resolution.
/// Names must keep referring to the same retained owner while served.
pub trait OwnerRouter: Send + Sync {
    /// Protocol 3 admission. The result replaces the envelope's caller.
    fn caller(&self, request: &crate::wire3::CallerRequest<'_>) -> Option<Value> {
        request
            .module
            .map(|module| json!(module))
            .or_else(|| request.envelope.get("caller").cloned())
    }
    /// Protocol 3 host dispatch with the admitted caller kept outside args.
    fn host_op_with_caller(
        &self,
        conn: ConnectionId,
        name: &str,
        args: &Value,
        _caller: Option<&Value>,
    ) -> Result<Value, Refusal> {
        self.host_op(conn, name, args)
    }

    /// Additive owner-aware host dispatch; existing routers keep their hook.
    fn host_op_for_owner(
        &self,
        conn: ConnectionId,
        _owner: Option<&str>,
        name: &str,
        args: &Value,
        caller: Option<&Value>,
    ) -> Result<Value, Refusal> {
        self.host_op_with_caller(conn, name, args, caller)
    }
    /// App-addressed discovery, independent of owner inventory.
    fn app_catalog(&self) -> Result<Option<Value>, Refusal> {
        Ok(None)
    }

    /// Lists addresses and optional host-owned presence labels without starting owners.
    fn list(&self) -> Vec<OwnerInfo>;
    /// Resolves or starts an owner and attaches this connection's optional label.
    /// Unknown names refuse `owner_unknown`; refusal details pass through unchanged.
    fn select(
        &self,
        name: &str,
        client: Option<&str>,
        conn: ConnectionId,
    ) -> Result<KernelClient, Refusal>;
    /// Releases any attachment. May be called repeatedly, including before selection.
    fn release(&self, _conn: ConnectionId) {}
    /// Owner used when the request names none, unless it has retired.
    fn default(&self) -> Option<String>;
    /// Provider identity used for host operations in discovery.
    fn provider_name(&self) -> &str {
        "host"
    }
    /// Unfenced operations available even without an owner selection.
    fn host_operations(&self) -> Vec<OperationDeclaration> {
        Vec::new()
    }
    /// Answers a declared host operation for this connection.
    fn host_op(&self, _conn: ConnectionId, name: &str, _args: &Value) -> Result<Value, Refusal> {
        Err(refusal("unknown_operation", name, json!({})))
    }
    /// The provider discovery names for one host operation; protocol 3
    /// only. [`provider_name`](Self::provider_name) unless a router serves
    /// host operations of several providers.
    fn host_provider(&self, _name: &str) -> String {
        self.provider_name().into()
    }
    /// Called once a host operation's answer has been written to its
    /// connection; protocol 3 only. A host operation whose effect must
    /// follow its answer (`kernel.stop`, `cardo-app`) acts here.
    fn host_answered(&self, _conn: ConnectionId, _name: &str) {}
    /// Host metadata describing graphs on the protocol 3 card.
    fn graph_metadata(&self, _owner: &str) -> Value {
        serde_json::json!({})
    }

    /// Protocol 3 graph-write admission, before dispatch. In-process clients
    /// do not pass through this wire policy.
    fn admit_graph_write(&self, _owner: &str, _graph: &str) -> Result<(), Refusal> {
        Ok(())
    }

    /// Selected owner's equivalent of [`WireServer::with_current`].
    fn current(&self, _name: &str) -> Option<Current> {
        None
    }
    /// Route with the request's optional graph.
    fn current_graph(&self, name: &str) -> Option<crate::wire3::Current> {
        self.current(name)
            .map(|map| Arc::new(move |op: &str, _: Option<&str>| map(op)) as crate::wire3::Current)
    }
    /// Selected owner's equivalent of [`WireServer::with_ledger_sources`].
    fn ledger_sources(&self, _name: &str) -> LedgerSources {
        LedgerSources::default()
    }
}

#[derive(Clone)]
pub(crate) struct Endpoint {
    pub(crate) client: KernelClient,
    pub(crate) current: Option<Current>,
    pub(crate) ledger: LedgerSources,
}

/// Host-only control of routed owners. Retirement ends streams bound to
/// that owner. Requests naming it refuse until the router lists it again.
#[derive(Clone)]
pub struct RoutedHandle {
    owners: Arc<crate::wire3::Owners>,
}

impl RoutedHandle {
    pub fn retire(&self, name: &str) {
        self.owners.retire(name);
    }
}

pub(crate) fn refusal(code: &str, message: &str, details: Value) -> Refusal {
    Refusal {
        code: code.into(),
        message: message.into(),
        details,
    }
}

pub(crate) fn refused(id: Value, failure: Refusal) -> Value {
    json!({"id": id, "ok": false, "error": failure})
}

/// Ends a [`WireServer::run`] from another thread. Cloneable; stopping twice
/// is harmless.
#[derive(Clone)]
pub struct WireStop {
    stopping: Arc<Stopping>,
}

struct Stopping {
    requested: AtomicBool,
    socket: PathBuf,
}

impl WireStop {
    /// Asks `run` to return. It stops accepting, shuts down every open
    /// connection, joins their threads and then returns `Ok`; join the
    /// thread that called `run` to wait for that. A blocked `accept` wakes
    /// for neither `O_NONBLOCK` nor `shutdown` on macOS, so this connects
    /// once to the socket to wake it.
    pub fn stop(&self) {
        if !self.stopping.requested.swap(true, Ordering::SeqCst) {
            let _ = UnixStream::connect(&self.stopping.socket);
        }
    }
}

/// The product's map from an op to the graph it runs on at `"current"`.
pub type Current = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

pub(crate) fn socket_server(
    client: Option<KernelClient>,
    owners: Arc<crate::wire3::Owners>,
    socket: &Path,
) -> io::Result<WireServer> {
    if socket.exists() {
        std::fs::remove_file(socket)?;
    }
    let listener = UnixListener::bind(socket)?;
    // Owner-only whatever the umask: a kernel socket has no reason for
    // group or other access. Set before the server accepts anything.
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(socket, std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(WireServer {
        client,
        owners,
        listener,
        socket: socket.to_path_buf(),
        current: None,
        ledger: LedgerSources::default(),
        stop: Arc::new(Stopping {
            requested: AtomicBool::new(false),
            socket: socket.to_path_buf(),
        }),
    })
}

impl WireServer {
    /// Host-only owner retirement control, available on routed servers.
    pub fn routed_handle(&self) -> Option<RoutedHandle> {
        self.owners.routed().then(|| RoutedHandle {
            owners: self.owners.clone(),
        })
    }

    /// Sets a single-owner [`bind`] server's `"current"` map. Routed servers
    /// use [`OwnerRouter::current`] instead. A request that names no
    /// `args.target`, and whose op `current` maps to `Some(document_id)`, is
    /// submitted in-process with `document_id` and `target: "current"`. A
    /// client-sent `"current"` is still refused `fence_required`, and a
    /// client-sent fence passes through untouched: the hook only fills in a
    /// target the client left out.
    ///
    /// Mapping an op here is the product's declaration that the op is safe
    /// without a client fence (a read, or a write outside the graph).
    /// cardo does not police it. Without a map, every request is served as
    /// the wire contract states.
    pub fn with_current(
        mut self,
        current: impl Fn(&str) -> Option<String> + Send + Sync + 'static,
    ) -> Self {
        self.current = Some(Arc::new(current));
        self
    }

    /// Sets a single-owner [`bind`] server's ledger sources. Routed servers
    /// use [`OwnerRouter::ledger_sources`] instead.
    /// Serves `sources` on `events.subscribe {source}` (wire v3 §11). Hand
    /// the same value to the adapter so discovery declares them.
    pub fn with_ledger_sources(mut self, sources: LedgerSources) -> Self {
        self.ledger = sources;
        self
    }

    /// The handle that ends [`WireServer::run`].
    pub fn stop_handle(&self) -> WireStop {
        WireStop {
            stopping: self.stop.clone(),
        }
    }

    /// Accepts connections, one thread each, until the listener fails or
    /// [`WireStop::stop`] is called. A failed connection drops only that
    /// connection; a transient accept failure is skipped; any other listener
    /// error is returned. On a stop, every open connection is shut down and
    /// its thread joined before `run` returns.
    pub fn run(self) -> io::Result<()> {
        // Each live connection's socket, by accept order; the connection
        // removes its own entry when it ends.
        let open: Arc<Mutex<BTreeMap<u64, Socket>>> = Arc::default();
        let mut threads: Vec<std::thread::JoinHandle<()>> = Vec::new();
        for (accepted, stream) in (0u64..).zip(self.listener.incoming()) {
            if self.stop.requested.load(Ordering::SeqCst) {
                break;
            }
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
            let endpoint = self.client.clone().map(|client| Endpoint {
                client,
                current: self.current.clone(),
                ledger: self.ledger.clone(),
            });
            let owners = self.owners.clone();
            threads.retain(|thread| !thread.is_finished());
            let socket = Socket::new(stream);
            lock(&open).insert(accepted, socket.clone());
            let ended = Ended {
                open: open.clone(),
                accepted,
            };
            let thread = std::thread::Builder::new()
                .name("cardo-wire-connection".into())
                .spawn(move || {
                    let _ended = ended;
                    crate::wire3::connection(socket, endpoint, &owners);
                })
                .expect("spawn a wire connection thread");
            threads.push(thread);
        }
        for socket in lock(&open).values() {
            let _ = socket.shutdown(Shutdown::Both);
        }
        for thread in threads {
            let _ = thread.join();
        }
        Ok(())
    }
}

/// One accepted connection's socket. Its reader, writer, subscriber and the
/// server's stop all share this one descriptor: a clone is a reference, not
/// a `dup`, so a connection costs the process exactly one fd.
#[derive(Clone)]
pub(crate) struct Socket(Arc<UnixStream>);

impl Socket {
    pub(crate) fn new(stream: UnixStream) -> Socket {
        Socket(Arc::new(stream))
    }
}

impl std::ops::Deref for Socket {
    type Target = UnixStream;
    fn deref(&self) -> &UnixStream {
        &self.0
    }
}

impl Read for Socket {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        (&*self.0).read(buf)
    }
}

impl Write for Socket {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        (&*self.0).write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        (&*self.0).flush()
    }
}

impl AsRawFd for Socket {
    fn as_raw_fd(&self) -> RawFd {
        self.0.as_raw_fd()
    }
}

/// Ends a connection however its thread leaves `connection`, a panic
/// included: takes its socket out of the server's `open` set and shuts it
/// down, so the client sees EOF now and the descriptor closes with the
/// thread's last reference rather than at the server's next accept.
struct Ended {
    open: Arc<Mutex<BTreeMap<u64, Socket>>>,
    accepted: u64,
}

impl Drop for Ended {
    fn drop(&mut self) {
        if let Some(socket) = lock(&self.open).remove(&self.accepted) {
            let _ = socket.shutdown(Shutdown::Both);
        }
    }
}

impl Drop for WireServer {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.socket);
    }
}

/// A lock whose holder panicked still guards consistent data here.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One per-connection completer owns the pending reply channels. Its stop
/// message drops every waiter and cancels through the command's original owner.
pub(crate) struct HeldCall {
    pub(crate) id: Value,
    pub(crate) client: KernelClient,
    pub(crate) command_id: CommandId,
    pub(crate) reply: crossbeam_channel::Receiver<CorrelatedReply>,
    pub(crate) request_log: RequestLog,
    pub(crate) started: std::time::Instant,
    pub(crate) operation: String,
    /// Puts the owner's answer into the connection's protocol.
    pub(crate) finish: Finish,
}

/// Maps an owner's answer to the line the connection's protocol writes.
pub(crate) type Finish = Box<dyn FnOnce(Value) -> Value + Send>;

pub(crate) struct HeldCalls {
    sender: crossbeam_channel::Sender<Option<HeldCall>>,
    outstanding: Arc<std::sync::atomic::AtomicUsize>,
    completed: crossbeam_channel::Receiver<()>,
    stopped: Arc<AtomicBool>,
}

impl HeldCalls {
    pub(crate) fn new(writer: Arc<Mutex<Socket>>) -> Self {
        let (sender, incoming) = crossbeam_channel::unbounded::<Option<HeldCall>>();
        let (done, completed) = crossbeam_channel::bounded(1);
        let outstanding = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = outstanding.clone();
        let stopped = Arc::new(AtomicBool::new(false));
        let stopping = stopped.clone();
        std::thread::spawn(move || {
            let mut calls: Vec<HeldCall> = Vec::new();
            let mut failed_write = false;
            loop {
                let mut select = crossbeam_channel::Select::new();
                select.recv(&incoming);
                for call in &calls {
                    select.recv(&call.reply);
                }
                let ready = select.select();
                let index = ready.index();
                if index == 0 {
                    match ready.recv(&incoming) {
                        Ok(Some(call)) => calls.push(call),
                        _ => break,
                    }
                } else {
                    let reply = ready.recv(&calls[index - 1].reply);
                    let mut call = calls.swap_remove(index - 1);
                    let mut socket = lock(&writer);
                    if stopping.load(Ordering::Acquire) {
                        drop(socket);
                        let _ = call.client.cancel(call.command_id);
                        call.request_log
                            .reply(&error(call.id, "cancelled", "connection ended"));
                        count.fetch_sub(1, Ordering::AcqRel);
                        let _ = done.try_send(());
                        continue;
                    }
                    let answer = command_answer(call.id, reply);
                    if answer.is_null() {
                        count.fetch_sub(1, Ordering::AcqRel);
                        let _ = done.try_send(());
                        let _ = socket.shutdown(Shutdown::Both);
                        failed_write = true;
                        break;
                    }
                    let answer = (call.finish)(answer);
                    call.request_log.reply(&answer);
                    let sent = write_line(&mut socket, &answer);
                    drop(socket);
                    perf::record(&format!("op.{}", call.operation), call.started.elapsed());
                    count.fetch_sub(1, Ordering::AcqRel);
                    let _ = done.try_send(());
                    if sent.is_err() {
                        let _ = call.client.cancel(call.command_id);
                        let _ = lock(&writer).shutdown(Shutdown::Both);
                        failed_write = true;
                        break;
                    }
                }
            }
            for mut call in calls {
                let _ = call.client.cancel(call.command_id);
                call.request_log
                    .reply(&error(call.id, "cancelled", "connection ended"));
            }
            // Shutdown wakes the reader. Until its stop message arrives, a
            // submission racing the failed write is still ours to cancel.
            if failed_write {
                while let Ok(Some(mut call)) = incoming.recv() {
                    let _ = call.client.cancel(call.command_id);
                    call.request_log
                        .reply(&error(call.id, "cancelled", "connection ended"));
                }
            }
        });
        Self {
            sender,
            outstanding,
            completed,
            stopped,
        }
    }
    pub(crate) fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
    }
    fn len(&self) -> usize {
        self.outstanding.load(Ordering::Acquire)
    }
    pub(crate) fn capacity(&self) {
        while self.len() >= 16 {
            if self.completed.recv().is_err() {
                break;
            }
        }
    }
    pub(crate) fn submit(&self, call: HeldCall) {
        self.outstanding.fetch_add(1, Ordering::AcqRel);
        if let Err(failed) = self.sender.send(Some(call)) {
            self.outstanding.fetch_sub(1, Ordering::AcqRel);
            if let Some(call) = failed.0 {
                let _ = call.client.cancel(call.command_id);
            }
        }
    }
}
impl Drop for HeldCalls {
    fn drop(&mut self) {
        self.stop();
        let _ = self.sender.send(None);
    }
}

/// An off-ring `after` (wire v3 §11), or a ledger source that is unknown or
/// can't answer (§3.7), leaves the connection unsubscribed and free to
/// subscribe again.
pub(crate) fn reusable(answer: &Value) -> bool {
    matches!(
        answer["error"]["code"].as_str(),
        Some("lag" | "source_unknown" | "source_unavailable")
    )
}

/// The next line's bytes, or `None` at EOF or on a failed read. The bytes
/// are not decoded here, so a line that is not UTF-8 can still be answered.
pub(crate) fn read_line(reader: &mut BufReader<impl Read>) -> Option<Vec<u8>> {
    let mut line = Vec::new();
    match reader.read_until(b'\n', &mut line) {
        Ok(0) | Err(_) => None,
        Ok(_) => Some(line),
    }
}

pub(crate) fn write_line(writer: &mut Socket, value: &Value) -> std::io::Result<()> {
    // Only refusal frames can contain private schema evidence. Never rewrite
    // application result values or clone successful graph readbacks.
    let failure = value.get("error").or_else(|| {
        value
            .get("event")?
            .get("detail")?
            .get("Command")?
            .as_object()?
            .values()
            .next()?
            .get("failure")
    });
    if failure.is_some_and(|f| {
        f["details"]
            .get(crate::core_adapter::OUTPUT_VIOLATIONS)
            .is_some()
    }) {
        let mut legacy = value.clone();
        let failure = if legacy.get("error").is_some() {
            &mut legacy["error"]
        } else {
            legacy["event"]["detail"]["Command"]
                .as_object_mut()
                .unwrap()
                .values_mut()
                .next()
                .unwrap()
                .get_mut("failure")
                .unwrap()
        };
        failure["details"]
            .as_object_mut()
            .unwrap()
            .remove(crate::core_adapter::OUTPUT_VIOLATIONS);
        return writer.write_all(format!("{legacy}\n").as_bytes());
    }
    writer.write_all(format!("{value}\n").as_bytes())
}

/// Ring replay retains its encoded bytes unless private schema evidence
/// needs the same legacy rendering as a live refusal.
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

/// The next line, polled so that `ended` can end the wait: `Err` once it
/// holds, `Ok(None)` at EOF or on a failed read.
pub(crate) fn polled_line(
    reader: &mut BufReader<impl Read + AsRawFd>,
    ended: &dyn Fn() -> bool,
) -> Result<Option<Vec<u8>>, ()> {
    let mut line = Vec::new();
    loop {
        if ended() {
            return Err(());
        }
        if reader.buffer().is_empty() {
            let mut fd = libc::pollfd {
                fd: reader.get_ref().as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: one live socket descriptor; poll never changes it.
            let ready = unsafe { libc::poll(&mut fd, 1, 50) };
            if ready == 0 {
                continue;
            }
            if ready < 0 {
                if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Ok(None);
            }
        }
        let available = match reader.fill_buf() {
            Ok([]) => return Ok(None),
            Ok(bytes) => bytes,
            Err(_) => return Ok(None),
        };
        let end = available
            .iter()
            .position(|byte| *byte == b'\n')
            .map(|n| n + 1);
        let count = end.unwrap_or(available.len());
        line.extend_from_slice(&available[..count]);
        reader.consume(count);
        if end.is_some() {
            return Ok(Some(line));
        }
    }
}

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
fn command_answer(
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

/// Successful polls whose request lines may be sampled (L3). Failures always log.
const SAMPLED_REQUEST_OPS: &[&str] = &["perf.snapshot", "subscriptions.status"];
struct PollSample {
    at: std::time::Instant,
    suppressed: u64,
}
static REQUEST_SAMPLES: std::sync::LazyLock<Mutex<BTreeMap<(String, String, String), PollSample>>> =
    std::sync::LazyLock::new(Mutex::default);

/// Scope-bound completion ensures early returns and routing refusals log too.
pub(crate) struct RequestLog {
    started: std::time::Instant,
    op: String,
    client: String,
    caller: String,
    /// Set only by credential resolution, never from a label.
    module: Option<String>,
    outcome: String,
    stream: bool,
}
impl RequestLog {
    pub(crate) fn new(line: &str) -> Self {
        let started = std::time::Instant::now();
        let value = serde_json::from_str::<Value>(line).unwrap_or(Value::Null);
        let caller = match value.get("caller") {
            None => "unknown",
            Some(Value::String(name)) if cardo_execution::worker::valid_caller(name) => name,
            Some(_) => "invalid",
        };
        Self {
            started,
            op: value["op"].as_str().unwrap_or("unknown").into(),
            client: value["client"].as_str().unwrap_or("unknown").into(),
            caller: caller.into(),
            module: None,
            outcome: "internal_error".into(),
            stream: false,
        }
    }
    /// A resolved credential: the line names the module, as `module:<name>`
    /// in `caller` and in a `module` field no client label can set.
    pub(crate) fn module(&mut self, name: &str) {
        self.caller = format!("module:{name}");
        self.module = Some(name.into());
    }

    pub(crate) fn reply(&mut self, reply: &Value) {
        self.outcome = if reply["ok"] == true {
            "ok"
        } else {
            reply["error"]["code"].as_str().unwrap_or("internal_error")
        }
        .into();
    }
    pub(crate) fn open(&mut self, reply: &Value) {
        self.reply(reply);
        self.stream = true;
        self.emit("rpc.stream.open", None);
    }
    fn emit(&self, event: &str, suppressed: Option<u64>) {
        let level = match self.outcome.as_str() {
            "ok" => "info",
            "internal_error" | "internal_failure" | "owner_panicked" | "owner_unavailable"
            | "worker_failed" | "delivery_failed" | "store_error" => "error",
            _ => "warn",
        };
        let mut data = json!({"listener": "operation", "op": self.op,
            "outcome": self.outcome, "durationMs": self.started.elapsed().as_secs_f64() * 1000.0,
            "client": self.client, "caller": self.caller});
        if let Some(count) = suppressed {
            data["suppressed"] = json!(count);
        }
        if let Some(module) = &self.module {
            data["module"] = json!(module);
        }
        perf::emit_log(json!({
            "ts": crate::clock::format_rfc3339(crate::clock::millis(std::time::SystemTime::now())),
            "level": level, "component": "rpc", "event": event, "data": data
        }));
    }
}
impl Drop for RequestLog {
    fn drop(&mut self) {
        if self.stream {
            self.emit("rpc.stream.close", None);
            return;
        }
        let suppressed = if self.outcome == "ok" && SAMPLED_REQUEST_OPS.contains(&self.op.as_str())
        {
            let mut samples = lock(&REQUEST_SAMPLES);
            let key = (self.client.clone(), self.caller.clone(), self.op.clone());
            let now = std::time::Instant::now();
            if let Some(sample) = samples.get_mut(&key) {
                if now.duration_since(sample.at) < Duration::from_secs(60) {
                    sample.suppressed = sample.suppressed.saturating_add(1);
                    return;
                }
                sample.at = now;
                Some(std::mem::take(&mut sample.suppressed))
            } else {
                // Bound attribution cardinality. At capacity, mute new success
                // keys (also allowed by L3), never failures or other operations.
                if samples.len() >= 4096 {
                    samples.retain(|_, sample| {
                        now.duration_since(sample.at) < Duration::from_secs(60)
                    });
                    if samples.len() >= 4096 {
                        return;
                    }
                }
                samples.insert(
                    key,
                    PollSample {
                        at: now,
                        suppressed: 0,
                    },
                );
                Some(0)
            }
        } else {
            None
        };
        self.emit("rpc.request", suppressed);
    }
}
