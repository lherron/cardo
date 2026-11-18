//! The cardo wire server (`docs/cardo-wire-v1.md`) as a library.
//!
//! A host composes its own runtime owner, then hands an owner client to
//! [`bind`] and calls [`WireServer::run`]. The server speaks JSON Lines on a
//! Unix socket: `{"id","op","args"}` in, `{"id","ok":true,"result"[,"receipt"]}`
//! or `{"id","ok":false,"error":{"code","message","details"}}` out. Unknown
//! request fields, fences and subscribe filters are refused.
//!
//! A write presents `args.target = {"fence": {"kind": "whole_document",
//! "document_id", "session", "revision"}}` or a `node_scoped` fence with
//! `reads` in place of the revision, which becomes a guarded command.
//! `"current"` is in-process only and is refused on the wire. A command that
//! committed also carries its receipt in its correlated owner reply: the
//! runtime publishes a command's changes before its settled event and reply.
//! `document.inspect` and `resync` read the adapter's generic readback.
//! `perf.snapshot` answers the process's meter ([`crate::perf`], wire v2
//! §14), and every request is an `op.<operation>` span on it.
//!
//! `document.query` and `query.subscribe` (`docs/cardo-wire-v2.md` §2) are
//! served here from an owner snapshot, not as registry operations: rows are
//! the readback's nodes filtered by [`crate::query`]. A query subscription
//! diffs its row set on every receipt for its graph and resets on open
//! and close.

use crate::ledger::{self, LedgerSources};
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
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

/// A bound wire socket, ready to accept connections. Dropping it removes
/// the socket file.
pub struct WireServer {
    client: Option<KernelClient>,
    routed: Option<Arc<Routes>>,
    /// Set when this socket speaks protocol 3 (`crate::wire3`).
    v3: Option<Arc<crate::wire3::Owners>>,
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

/// Product-owned inventory and lazy owner selection (wire v2 §15).
/// Names must keep referring to the same retained owner while served.
pub trait OwnerRouter: Send + Sync {
    /// Protocol 3 admission. The result replaces the envelope's caller.
    fn caller(&self, request: &crate::wire3::CallerRequest<'_>) -> Option<Value> {
        request.envelope.get("caller").cloned()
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
    /// Owner used before explicit selection, unless it has retired.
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
    /// Recovery details for `owner_required`, or `{}` when absent.
    fn selection_required(&self) -> Option<Value> {
        None
    }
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
    /// Protocol 3 route with the request's optional graph. Protocol 2 keeps
    /// its operation-only opening above.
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

#[derive(Default)]
struct Selection {
    name: Option<String>,
    retired: Option<String>,
}

pub(crate) struct Routes {
    router: Box<dyn OwnerRouter>,
    operations: Vec<OperationDeclaration>,
    retired: Mutex<BTreeSet<String>>,
    connections: Mutex<BTreeMap<ConnectionId, Selection>>,
    next: AtomicU64,
}

/// Host-only control of routed owners. Retirement never affects other owners.
#[derive(Clone)]
pub struct RoutedHandle {
    routes: Handle,
}

#[derive(Clone)]
enum Handle {
    V2(Arc<Routes>),
    V3(Arc<crate::wire3::Owners>),
}

impl RoutedHandle {
    /// Removes an owner, clears its selections and ends their subscriptions.
    /// A retirement racing an in-flight select is explicitly unsupported.
    /// On protocol 3 it ends the subscriptions bound to that owner, and a
    /// request naming it refuses `owner_unknown` until the router lists it
    /// again.
    pub fn retire(&self, name: &str) {
        let routes = match &self.routes {
            Handle::V2(routes) => routes,
            Handle::V3(owners) => return owners.retire(name),
        };
        lock(&routes.retired).insert(name.into());
        let mut connections = lock(&routes.connections);
        for (conn, selection) in connections.iter_mut() {
            if selection.name.as_deref() == Some(name) {
                selection.name = None;
                selection.retired = Some(name.into());
                routes.router.release(*conn);
            }
        }
    }
}

struct Attachment<'a> {
    routes: &'a Routes,
    conn: ConnectionId,
}
impl Drop for Attachment<'_> {
    fn drop(&mut self) {
        lock(&self.routes.connections).remove(&self.conn);
        self.routes.router.release(self.conn);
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

impl Routes {
    // Re-listing a retired name announces a new owner. Per-connection
    // retirement belongs to the old selection and survives this refresh.
    fn inventory(&self) -> Vec<OwnerInfo> {
        let owners = self.router.list();
        lock(&self.retired).retain(|name| !owners.iter().any(|owner| &owner.name == name));
        owners
    }

    fn default(&self) -> Option<String> {
        self.inventory();
        self.router
            .default()
            .filter(|name| !lock(&self.retired).contains(name))
    }

    fn retired(&self, conn: ConnectionId) -> Option<String> {
        lock(&self.connections)
            .get(&conn)
            .and_then(|s| s.retired.clone())
    }

    fn select(
        &self,
        name: &str,
        client: Option<&str>,
        conn: ConnectionId,
    ) -> Result<Endpoint, Refusal> {
        self.inventory();
        if lock(&self.retired).contains(name) {
            return Err(refusal(
                "owner_retired",
                "owner retired",
                json!({"name": name}),
            ));
        }
        self.router.release(conn);
        let selected = (|| {
            let client = self.router.select(name, client, conn)?;
            let endpoint = Endpoint {
                client,
                current: self.router.current(name),
                ledger: self.router.ledger_sources(name),
            };
            self.catalog(Some(&endpoint))?;
            Ok(endpoint)
        })();
        match selected {
            Ok(endpoint) => {
                lock(&self.connections).insert(
                    conn,
                    Selection {
                        name: Some(name.into()),
                        retired: None,
                    },
                );
                Ok(endpoint)
            }
            Err(failure) => {
                self.router.release(conn);
                Err(failure)
            }
        }
    }

    fn catalog(&self, endpoint: Option<&Endpoint>) -> Result<Value, Refusal> {
        let mut catalog = if let Some(endpoint) = endpoint {
            let (reply, _) = dispatch(
                &endpoint.client,
                None,
                Value::Null,
                "registry.discover",
                json!({}),
                None,
                true,
            );
            if reply["ok"] != true {
                return Err(
                    serde_json::from_value(reply["error"].clone()).unwrap_or_else(|_| {
                        refusal("owner_unavailable", "discovery unavailable", json!({}))
                    }),
                );
            }
            reply["result"].clone()
        } else {
            crate::core_adapter::discovery::project(
                &cardo_core::RegistrySnapshot::default(),
                crate::core_adapter::discovery::RingBound {
                    events: DEFAULT_RING_EVENTS,
                    bytes: DEFAULT_RING_BYTES,
                },
            )
        };
        let operations = catalog["operations"]
            .as_array_mut()
            .expect("discovery operations");
        for declaration in &self.operations {
            if operations.iter().any(|op| op["name"] == declaration.name) {
                return Err(refusal(
                    "duplicate_operation",
                    &declaration.name,
                    json!({"name": declaration.name}),
                ));
            }
            operations.push(crate::core_adapter::discovery::operation(
                self.router.provider_name(),
                declaration,
            ));
        }
        operations.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
        if !self.operations.is_empty() {
            catalog["providers"]
                .as_array_mut()
                .unwrap()
                .push(json!({"name": self.router.provider_name(), "version": "1"}));
        }
        catalog["providers"]
            .as_array_mut()
            .unwrap()
            .sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
        Ok(catalog)
    }

    fn request(
        &self,
        line: &str,
        conn: ConnectionId,
        endpoint: Option<&Endpoint>,
    ) -> Option<(Value, Option<Endpoint>)> {
        let request: Value = serde_json::from_str(line).ok()?;
        let op = request.get("op")?.as_str()?;
        let host = self.operations.iter().any(|d| d.name == op);
        if !host && !matches!(op, "owner.list" | "owner.select" | "registry.discover") {
            return None;
        }
        let (id, _, args, _) = match parse_request(line) {
            Ok(request) => request,
            Err(reply) => return Some((reply, None)),
        };
        let fail = |code, message| Some((error(id.clone(), code, message), None));
        let Some(object) = args.as_object() else {
            return fail("invalid_argument", "args must be an object");
        };
        if object.contains_key("target") {
            return fail("invalid_argument", "router operations take no fence");
        }
        if host {
            let result = self
                .catalog(endpoint)
                .and_then(|_| self.router.host_op(conn, op, &args));
            return Some((
                match result {
                    Ok(value) => json!({"id": id, "ok": true, "result": value}),
                    Err(failure) => refused(id, failure),
                },
                None,
            ));
        }
        if op == "registry.discover" {
            if !object.is_empty() {
                return fail("invalid_argument", "discovery takes no arguments or fence");
            }
            return Some((
                match self.catalog(endpoint) {
                    Ok(value) => json!({"id": id, "ok": true, "result": value}),
                    Err(failure) => refused(id, failure),
                },
                None,
            ));
        }
        if op == "owner.list" {
            if !object.is_empty() {
                return fail("invalid_argument", "owner.list takes no arguments");
            }
            let owners = self.inventory();
            let retired = lock(&self.retired);
            let default = self.router.default().filter(|name| !retired.contains(name));
            return Some((
                json!({"id": id, "ok": true, "result": {"owners": owners, "default": default}}),
                None,
            ));
        }
        let Some(name) = args.get("name").and_then(Value::as_str) else {
            return fail("invalid_argument", "name is required");
        };
        if object
            .keys()
            .any(|key| !matches!(key.as_str(), "name" | "client"))
        {
            return fail("invalid_argument", "expected owner.select {name, client?}");
        }
        let label = match object.get("client") {
            Some(Value::String(label)) if label.chars().count() <= 32 => Some(label.as_str()),
            None => None,
            _ => {
                return fail(
                    "invalid_input",
                    "client must be text of at most 32 characters",
                );
            }
        };
        Some(match self.select(name, label, conn) {
            Ok(endpoint) => (
                json!({"id": id, "ok": true, "result": {"name": name}}),
                Some(endpoint),
            ),
            Err(failure) => (refused(id, failure), None),
        })
    }
}

/// Binds one socket to independent owners. Built-in/host duplicates fail
/// before the socket is replaced; lazy owner collisions fail on selection.
pub fn bind_routed(router: impl OwnerRouter + 'static, socket: &Path) -> io::Result<WireServer> {
    let operations = router.host_operations();
    let mut names: BTreeSet<_> = crate::core_adapter::discovery::built_in_names()
        .into_iter()
        .collect();
    names.extend(["owner.list", "owner.select"].map(str::to_owned));
    for op in &operations {
        if op.holds {
            return Err(io::Error::other(format!("holds_host: {}", op.name)));
        }
        if !names.insert(op.name.clone()) {
            return Err(io::Error::other(format!(
                "duplicate_operation: {}",
                op.name
            )));
        }
    }
    socket_server(
        None,
        None,
        Some(Arc::new(Routes {
            router: Box::new(router),
            operations,
            retired: Mutex::new(BTreeSet::new()),
            connections: Mutex::new(BTreeMap::new()),
            next: AtomicU64::new(1),
        })),
        socket,
    )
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

/// Replaces a stale socket at `socket` and binds it. `client` is an
/// already-composed owner client; the caller keeps its `RuntimeOwner`
/// alive for as long as it serves.
pub fn bind(client: KernelClient, socket: &Path) -> io::Result<WireServer> {
    socket_server(Some(client), None, None, socket)
}

pub(crate) fn socket_server(
    client: Option<KernelClient>,
    v3: Option<Arc<crate::wire3::Owners>>,
    routed: Option<Arc<Routes>>,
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
        routed,
        v3,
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
        if let Some(owners) = self.v3.as_ref().filter(|owners| owners.routed()) {
            return Some(RoutedHandle {
                routes: Handle::V3(owners.clone()),
            });
        }
        self.routed.as_ref().map(|routes| RoutedHandle {
            routes: Handle::V2(routes.clone()),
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
    /// Serves `sources` on `events.subscribe {source}` (wire v2 §3.7). Hand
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
            let routed = self.routed.clone();
            let v3 = self.v3.clone();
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
                    match v3 {
                        Some(owners) => crate::wire3::connection(socket, endpoint, &owners),
                        None => connection(socket, endpoint, routed.as_deref()),
                    }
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
    pub read_fence: bool,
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
                    let answer = command_answer(call.id, reply, call.read_fence);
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

fn connection(stream: Socket, mut endpoint: Option<Endpoint>, routed: Option<&Routes>) {
    let attachment = routed.map(|routes| {
        let conn = ConnectionId(routes.next.fetch_add(1, Ordering::Relaxed));
        lock(&routes.connections).insert(conn, Selection::default());
        Attachment { routes, conn }
    });
    let context = attachment.as_ref().map(|a| (a.routes, a.conn));
    let mut reader = BufReader::new(stream.clone());
    let writer = Arc::new(Mutex::new(stream));
    let held = HeldCalls::new(writer.clone());
    let mut first = true;
    loop {
        held.capacity();
        let Some(line) = read_line(&mut reader) else {
            break;
        };
        let started = perf::Timer::start();
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let mut request_log = RequestLog::new(&String::from_utf8_lossy(&line));
        let Ok(line) = String::from_utf8(line) else {
            first = false;
            let answer = error(Value::Null, "malformed_request", "the line is not UTF-8");
            request_log.reply(&answer);
            if write_line(&mut lock(&writer), &answer).is_err() {
                break;
            }
            continue;
        };
        if line.trim().is_empty() {
            continue;
        }
        if let Some((routes, conn)) = context {
            let retired = routes.retired(conn);
            if retired.is_some() {
                endpoint = None;
                first = true;
            }
            // With a default, discovery retains the ordinary owner's catalog.
            let discover = serde_json::from_str::<Value>(&line)
                .ok()
                .is_some_and(|v| v["op"] == "registry.discover");
            if discover
                && endpoint.is_none()
                && retired.is_none()
                && let Some(name) = routes.default()
            {
                match routes.select(&name, None, conn) {
                    Ok(selected) => endpoint = Some(selected),
                    Err(failure) => {
                        let id = serde_json::from_str::<Value>(&line)
                            .ok()
                            .map(|v| v["id"].clone())
                            .unwrap_or(Value::Null);
                        let reply = refused(id, failure);
                        request_log.reply(&reply);
                        if write_line(&mut lock(&writer), &reply).is_err() {
                            return;
                        }
                        continue;
                    }
                }
            }
            // A detach names only this connection, so it needs no owner: a
            // control connection that only ever used host ops closes with
            // `detached`, never `owner_required`, and never selects a default.
            if endpoint.is_none()
                && let Ok((id, op, _, _)) = parse_request(&line)
                && op == "session.shutdown"
            {
                let reply = json!({"id": id, "ok": true, "result": {"detached": true}});
                request_log.reply(&reply);
                let _ = write_line(&mut lock(&writer), &reply);
                return;
            }
            let outstanding = held.len();
            if let Ok((id, op, _, _)) = parse_request(&line)
                && op == "owner.select"
                && outstanding > 0
            {
                let reply = refused(
                    id,
                    refusal(
                        "calls_outstanding",
                        "calls are outstanding",
                        json!({"outstanding": outstanding}),
                    ),
                );
                request_log.reply(&reply);
                let sent = write_line(&mut lock(&writer), &reply);
                op_span(Some(&op), started);
                if sent.is_err() {
                    return;
                }
                continue;
            }
            if let Some((reply, selected)) = routes.request(&line, conn, endpoint.as_ref()) {
                if let Some(selected) = selected {
                    endpoint = Some(selected);
                    first = true;
                }
                if discover && endpoint.is_some() {
                    first = false;
                }
                request_log.reply(&reply);
                let sent = write_line(&mut lock(&writer), &reply);
                let op = serde_json::from_str::<Value>(&line).ok();
                op_span(op.as_ref().and_then(|value| value["op"].as_str()), started);
                if sent.is_err() {
                    return;
                }
                continue;
            }
            if endpoint.is_none() {
                // Parse before owner admission, preserving malformed envelopes.
                let selected = if retired.is_none() {
                    routes
                        .default()
                        .map(|name| routes.select(&name, None, conn))
                } else {
                    None
                };
                match selected {
                    Some(Ok(selected)) => endpoint = Some(selected),
                    other => {
                        let reply = match parse_request(&line) {
                            Err(reply) => reply,
                            Ok((id, _, _, _)) => match (retired, other) {
                                (Some(name), _) => refused(
                                    id,
                                    refusal(
                                        "owner_retired",
                                        "owner retired",
                                        json!({"name": name}),
                                    ),
                                ),
                                (_, Some(Err(failure))) => refused(id, failure),
                                _ => refused(
                                    id,
                                    refusal(
                                        "owner_required",
                                        "select an owner first",
                                        routes
                                            .router
                                            .selection_required()
                                            .unwrap_or_else(|| json!({})),
                                    ),
                                ),
                            },
                        };
                        request_log.reply(&reply);
                        if write_line(&mut lock(&writer), &reply).is_err() {
                            return;
                        }
                        continue;
                    }
                }
            }
        }
        let Some(selected) = endpoint.as_ref() else {
            return;
        };
        let (client, current, ledger) = (
            &selected.client,
            selected.current.as_deref(),
            &selected.ledger,
        );
        let subscribe = subscribe_op(&line);
        // A ledger source streams from its ledger, not the ring (§3.7).
        if first && subscribe == Some("events.subscribe") && ledger::named(&line).is_some() {
            match ledger::admit(ledger, &line, client.host_incarnation()) {
                Ok((reply, admitted)) => {
                    request_log.reply(&reply);
                    let sent = write_line(&mut lock(&writer), &reply);
                    op_span(subscribe, started);
                    if sent.is_ok() {
                        request_log.open(&reply);
                        let rebound = ledger::stream_until(
                            &mut reader,
                            lock(&writer).clone(),
                            admitted,
                            |reader, writer| subscribed_requests(reader, writer, context),
                        );
                        if let Some((selected, reply)) = rebound {
                            endpoint = selected;
                            first = true;
                            if finish_rebind(&mut lock(&writer), &reply).is_err() {
                                return;
                            }
                            continue;
                        }
                    }
                    return;
                }
                Err(answer) => {
                    request_log.reply(&answer);
                    let sent = write_line(&mut lock(&writer), &answer);
                    op_span(subscribe, started);
                    if sent.is_err() {
                        return;
                    }
                    first = reusable(&answer);
                    continue;
                }
            }
        }
        if first && subscribe.is_some() {
            let accepted = if subscribe == Some("query.subscribe") {
                query_subscribe_request(client, &line)
            } else {
                subscribe_request(client, &line)
            };
            match accepted {
                Ok((reply, subscription, render, replay)) => {
                    // Replayed lines go out before any live event: the
                    // subscription was taken with the ring read.
                    request_log.reply(&reply);
                    let mut sent = write_line(&mut lock(&writer), &reply);
                    for line in &replay {
                        sent = sent.and_then(|()| write_ring_line(&mut lock(&writer), &line.line));
                    }
                    op_span(subscribe, started);
                    if sent.is_ok() {
                        request_log.open(&reply);
                    }
                    let subscription_writer = lock(&writer).clone();
                    if sent.is_ok()
                        && let Some((selected, reply)) = subscribed(
                            &mut reader,
                            subscription_writer,
                            subscription,
                            render,
                            |reader, writer| subscribed_requests(reader, writer, context),
                        )
                    {
                        endpoint = selected;
                        first = true;
                        if finish_rebind(&mut lock(&writer), &reply).is_err() {
                            return;
                        }
                        continue;
                    }
                    return;
                }
                Err(answer) => {
                    request_log.reply(&answer);
                    let sent = write_line(&mut lock(&writer), &answer);
                    op_span(subscribe, started);
                    if sent.is_err() {
                        return;
                    }
                    first = reusable(&answer);
                    continue;
                }
            }
        }
        first = false;
        let mut pending = None;
        let (answer, detach, operation) = answer(client, current, &line, &mut pending);
        if let Some((id, submitted)) = pending {
            held.submit(HeldCall {
                read_fence: false,
                id,
                client: client.clone(),
                command_id: submitted.command_id,
                reply: submitted.reply.into_receiver(),
                request_log,
                started: std::time::Instant::now() - started.elapsed().wall,
                operation: operation.unwrap_or_default(),
                finish: Box::new(|answer| answer),
            });
            continue;
        }
        if answer.is_null() {
            break;
        }
        if detach {
            held.stop();
        }
        request_log.reply(&answer);
        let sent = write_line(&mut lock(&writer), &answer);
        op_span(operation.as_deref(), started);
        if sent.is_err() || detach {
            break;
        }
    }
}

/// One `op.<operation>` span, from the parsed request to its written reply
/// line; a request that names no op has none.
pub(crate) fn op_span(operation: Option<&str>, started: perf::Timer) {
    if let Some(operation) = operation {
        perf::record_measurement(&format!("op.{operation}"), started.elapsed());
    }
}

/// An off-ring `after` (wire v2 §3.2), or a ledger source that is unknown or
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
fn write_ring_line(writer: &mut Socket, line: &str) -> std::io::Result<()> {
    if line.contains(crate::core_adapter::OUTPUT_VIOLATIONS)
        && let Ok(value) = serde_json::from_str::<Value>(line)
    {
        return write_line(writer, &value);
    }
    writer.write_all(format!("{line}\n").as_bytes())
}

/// Serve a wire-v2 subscription on an already bound product connection.
/// Refusals leave the connection available to its caller; success consumes it.
pub fn serve_subscription(
    client: &KernelClient,
    line: &str,
    reader: &mut BufReader<UnixStream>,
    writer: UnixStream,
) -> Result<(), Value> {
    let mut request_log = RequestLog::new(line);
    let mut writer = Socket::new(writer);
    let accepted = if subscribe_op(line) == Some("query.subscribe") {
        query_subscribe_request(client, line)
    } else {
        subscribe_request(client, line)
    };
    let (answer, subscription, render, replay) =
        accepted.inspect_err(|answer| request_log.reply(answer))?;
    request_log.reply(&answer);
    let mut sent = write_line(&mut writer, &answer);
    for line in replay {
        sent = sent.and_then(|()| write_ring_line(&mut writer, &line.line));
    }
    if sent.is_ok() {
        request_log.open(&answer);
        subscribed(reader, writer, subscription, render, |reader, writer| {
            subscribed_requests(reader, writer, None)
        });
    }
    Ok(())
}

/// The subscribe op a line names, if any.
fn subscribe_op(line: &str) -> Option<&'static str> {
    let value = serde_json::from_str::<Value>(line).ok()?;
    ["events.subscribe", "query.subscribe"]
        .into_iter()
        .find(|op| value.get("op").is_some_and(|named| named == op))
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
        // process's ring holds (wire v2 §3.5).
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
    // A resume consults only the lanes these graphs name (wire v2 §3.6).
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

fn finish_rebind(writer: &mut Socket, reply: &Value) -> io::Result<()> {
    write_line(writer, &json!({"event": {"kind": "closed"}}))?;
    if !reply.is_null() {
        write_line(writer, reply)?;
    }
    Ok(())
}

// Read partial requests without preventing host retirement. Unlike a timed
// read_until, this retains every byte while waiting for the next socket wake.
fn routed_line(
    reader: &mut BufReader<impl Read + AsRawFd>,
    routes: &Routes,
    conn: ConnectionId,
) -> Result<Option<Vec<u8>>, ()> {
    polled_line(reader, &|| routes.retired(conn).is_some())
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

fn subscribed_requests(
    reader: &mut BufReader<impl Read + AsRawFd>,
    writer: &Mutex<Socket>,
    routed: Option<(&Routes, ConnectionId)>,
) -> Option<(Option<Endpoint>, Value)> {
    loop {
        let line = if let Some((routes, conn)) = routed {
            match routed_line(reader, routes, conn) {
                Err(()) => return Some((None, Value::Null)),
                Ok(Some(line)) => line,
                Ok(None) => break,
            }
        } else {
            let Some(line) = read_line(reader) else {
                break;
            };
            line
        };
        let line = String::from_utf8_lossy(&line);
        if line.trim().is_empty() {
            continue;
        }
        let mut request_log = RequestLog::new(&line);
        if let Some((routes, conn)) = routed
            && serde_json::from_str::<Value>(&line)
                .ok()
                .is_some_and(|v| matches!(v["op"].as_str(), Some("owner.select" | "owner.list")))
            && let Some((reply, selected)) = routes.request(&line, conn, None)
        {
            request_log.reply(&reply);
            if let Some(selected) = selected {
                return Some((Some(selected), reply));
            }
            if write_line(&mut lock(writer), &reply).is_err() {
                break;
            }
            continue;
        }
        let id = serde_json::from_str::<Value>(&line)
            .ok()
            .and_then(|value| value.get("id").cloned())
            .unwrap_or(Value::Null);
        let mut socket = lock(writer);
        let reply = error(id, "connection_subscribed", "connection is subscribed");
        request_log.reply(&reply);
        if write_line(&mut socket, &reply).is_err() {
            break;
        }
    }
    None
}

pub(crate) fn error(id: Value, code: &str, message: &str) -> Value {
    json!({"id": id, "ok": false, "error": {"code": code, "message": message, "details": {}}})
}

/// A request line's reply, whether it detaches the connection, and the op
/// it named.
fn answer(
    client: &KernelClient,
    current: Option<&(dyn Fn(&str) -> Option<String> + Send + Sync)>,
    line: &str,
    pending: &mut Option<(Value, SubmissionReceipt)>,
) -> (Value, bool, Option<String>) {
    let (id, operation, arguments, cause) = match parse_request(line) {
        Ok(request) => request,
        Err(reply) => return (reply, false, None),
    };
    // Queued batches are protocol 3's (design `cardo-lattice-v1.md` §5.7).
    if operation == crate::core_adapter::batch::OPERATION {
        let reply = error(
            id,
            "unknown_declaration",
            "protocol 2 has no batch operation",
        );
        return (reply, false, Some(operation));
    }
    let (line, detach) = dispatch_inner(
        client,
        current,
        id,
        &operation,
        arguments,
        cause,
        None,
        Some(pending),
        true,
    );
    (line, detach, Some(operation.to_owned()))
}

type ParsedRequest = (Value, String, Value, Option<Value>);

fn parse_request(line: &str) -> Result<ParsedRequest, Value> {
    let request: Map<String, Value> = match serde_json::from_str(line) {
        Ok(Value::Object(request)) => request,
        _ => {
            return Err(error(Value::Null, "malformed_request", "not a JSON object"));
        }
    };
    let id = request.get("id").cloned().unwrap_or(Value::Null);
    if let Some(key) = request.keys().find(|key| {
        !matches!(
            key.as_str(),
            "id" | "op" | "args" | "cause" | "client" | "caller"
        )
    }) {
        let message = format!(
            "unknown request field {key:?}; a request has id, op, args, cause, client and caller"
        );
        return Err(error(id, "malformed_request", &message));
    }
    // The product's reason, carried on the receipt (wire v2 §12).
    let cause = match request.get("cause") {
        None => None,
        Some(cause @ Value::Object(_)) => Some(cause.clone()),
        Some(_) => {
            return Err(error(
                id,
                "malformed_request",
                "a request's cause is a JSON object",
            ));
        }
    };
    let Some(operation) = request.get("op").and_then(Value::as_str) else {
        return Err(error(id, "malformed_request", "the request names no op"));
    };
    let arguments = request.get("args").cloned().unwrap_or_else(|| json!({}));
    Ok((id, operation.to_owned(), arguments, cause))
}

/// Answers one well-formed request: a pre-dispatch verb here, anything else
/// as a kernel command.
pub(crate) fn dispatch(
    client: &KernelClient,
    current: Option<&(dyn Fn(&str) -> Option<String> + Send + Sync)>,
    id: Value,
    operation: &str,
    arguments: Value,
    cause: Option<Value>,
    dialect: bool,
) -> (Value, bool) {
    dispatch_inner(
        client, current, id, operation, arguments, cause, None, None, dialect,
    )
}

/// `dialect`: protocol 2's owner `document.inspect` exception (wire v2 §1)
/// applies. Protocol 3 removed it.
#[allow(clippy::too_many_arguments)]
pub(crate) fn dispatch_inner(
    client: &KernelClient,
    current: Option<&(dyn Fn(&str) -> Option<String> + Send + Sync)>,
    id: Value,
    operation: &str,
    arguments: Value,
    cause: Option<Value>,
    caller: Option<Value>,
    pending: Option<&mut Option<(Value, SubmissionReceipt)>>,
    dialect: bool,
) -> (Value, bool) {
    dispatch_admitted(
        client, current, id, operation, arguments, cause, caller, pending, dialect, None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn dispatch_admitted(
    client: &KernelClient,
    current: Option<&(dyn Fn(&str) -> Option<String> + Send + Sync)>,
    id: Value,
    operation: &str,
    arguments: Value,
    cause: Option<Value>,
    caller: Option<Value>,
    pending: Option<&mut Option<(Value, SubmissionReceipt)>>,
    dialect: bool,
    admission: Option<&dyn Fn(&str) -> Result<(), Refusal>>,
) -> (Value, bool) {
    dispatch_connected(
        client, current, id, operation, arguments, cause, caller, pending, dialect, admission,
        None, None, false,
    )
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
    dialect: bool,
    admission: Option<&dyn Fn(&str) -> Result<(), Refusal>>,
    mut connection: Option<crate::service::ConnectionContext>,
    envelope_target: Option<&Value>,
    target_input: bool,
) -> (Value, bool) {
    // Only document.inspect may use an owner's declared dialect. Read the
    // owner's discovery each time so provider enable/reload/disable applies.
    let owner_inspect = if dialect && operation == "document.inspect" {
        match owner_declares_inspect(client) {
            Ok(declared) => declared,
            Err(mut failure) => {
                failure["id"] = id;
                return (failure, false);
            }
        }
    } else {
        false
    };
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
        "document.inspect" if !owner_inspect => return (inspect(client, id, &arguments), false),
        "document.query" => return (graph_query(client, id, &arguments), false),
        "perf.snapshot" => return (perf_snapshot(id, &arguments), false),
        _ => {}
    }
    let fence = match if owner_inspect {
        Ok(None)
    } else if target_input {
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
    // Protocol 2 retains its fenced-save refusal. Native and protocol 3
    // share the owner's observed-state admission (wire v3 §8.2).
    if dialect && operation == "document.save" && fence.is_some() {
        return (error(id, "invalid_target", "save is not guarded"), false);
    }
    if !owner_inspect
        && fence.is_none()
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
    (command_answer(id, submitted.reply.recv(), !dialect), false)
}

/// Both completion paths preserve exactly the same correlated envelope.
fn command_answer(
    id: Value,
    reply: Result<CorrelatedReply, crossbeam_channel::RecvError>,
    read_fence: bool,
) -> Value {
    // A closed reply channel is the owner's death/stop, not an outcome.
    // Null is dispatch's internal no-answer marker; connection drivers close
    // the socket before rendering or writing it.
    let Ok(reply) = reply else { return Value::Null };
    let (outcome, receipt) = (reply.outcome, reply.receipt);
    match outcome {
        RequestOutcome::Command(CommandOutcome::Read { value, fence }) => {
            let mut line = json!({"id": id, "ok": true, "result": value});
            if read_fence {
                line["fence"] = json!(fence);
            }
            line
        }
        RequestOutcome::Command(CommandOutcome::Succeeded { value }) => {
            let mut line = json!({"id": id, "ok": true, "result": value});
            if let Some(receipt) = receipt {
                line["receipt"] = receipt;
            }
            line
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
    // Constant for the owner's life (wire v2 §3.5). Reading it from the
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

/// The process's profile (wire v2 §14): unfenced, needing no graph.
/// Whether a product provider declares its own `document.inspect` (an
/// owner dialect), read from the owner's discovery each time so provider
/// enable, reload and disable apply. `Err` is the discovery refusal.
fn owner_declares_inspect(client: &KernelClient) -> Result<bool, Value> {
    let (catalog, _) = dispatch(
        client,
        None,
        Value::Null,
        "registry.discover",
        json!({}),
        None,
        true,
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
            outcome: "internal_error".into(),
            stream: false,
        }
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
