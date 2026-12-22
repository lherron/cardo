//! Socket, dispatch and subscription plumbing for the protocol 3 server.

mod commands;
mod framing;
mod streams;

pub use commands::in_process_built_in;
pub(crate) use commands::{dispatch, dispatch_connected, error, resync_jobs};
pub(crate) use framing::{HeldCall, HeldCalls, RequestLog, polled_line, read_line, write_line};
pub(crate) use streams::{
    Render, query_subscribe_request, reusable, subscribe_request, subscribed,
};

use crate::ledger::LedgerSources;
use crate::perf;
use crate::query::{self, Filter};
use crate::service::*;
use cardo_core::{Fence, OperationDeclaration};
use cardo_local::{LocalListener, LocalStream};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::Shutdown;
#[cfg(unix)]
use std::os::fd::{AsRawFd as SocketHandle, RawFd};
#[cfg(windows)]
use std::os::windows::io::{AsRawSocket as SocketHandle, RawSocket};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

/// A bound wire socket, ready to accept connections. Dropping it removes
/// the socket file.
pub struct WireServer {
    client: Option<KernelClient>,
    owners: Arc<crate::wire3::Owners>,
    listener: LocalListener,
    socket: PathBuf,
    current: Option<Current>,
    ledger: LedgerSources,
    stop: Arc<Stopping>,
}

/// One stable address in a routed socket's inventory.
#[derive(Debug, Clone, serde::Serialize)]
pub struct OwnerInfo {
    /// The name a request puts in `owner`.
    pub name: String,
    /// Whether the owner is running.
    pub started: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    /// Labels of the clients attached to it; `None` when the router reports none.
    pub attached: Option<Vec<String>>,
}

/// Opaque connection identity, unique within a routed server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ConnectionId(pub(crate) u64);

impl ConnectionId {
    /// The id a kernel uses for a call it makes itself, never a socket's.
    pub const HOST: ConnectionId = ConnectionId(u64::MAX);
}

/// A router's refusal: code, message and details.
pub type Refusal = DispatchFailure;

/// Product-owned inventory and lazy owner resolution.
/// Names must keep referring to the same retained owner while served.
pub trait OwnerRouter: Send + Sync {
    /// Admits a request's caller. The result replaces the envelope's `caller`;
    /// `None` removes it.
    fn caller(&self, request: &crate::wire3::CallerRequest<'_>) -> Option<Value> {
        request
            .module
            .map(|module| json!(module))
            .or_else(|| request.envelope.get("caller").cloned())
    }
    /// [`host_op`](Self::host_op) with the admitted caller, which is never part
    /// of `args`. The default ignores the caller.
    fn host_op_with_caller(
        &self,
        conn: ConnectionId,
        name: &str,
        args: &Value,
        _caller: Option<&Value>,
    ) -> Result<Value, Refusal> {
        self.host_op(conn, name, args)
    }

    /// [`host_op_with_caller`](Self::host_op_with_caller) with the owner the
    /// request names. The default ignores the owner.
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
    /// The kernel's own discovery catalog, independent of any owner; `None` when
    /// the router has none.
    fn app_catalog(&self) -> Result<Option<Value>, Refusal> {
        Ok(None)
    }

    /// Lists the owners this router serves, without starting any.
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
    /// The provider name discovery gives host operations.
    fn provider_name(&self) -> &str {
        "host"
    }
    /// Host operations: unfenced operations the router answers itself, whether
    /// or not the request names an owner.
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

/// The kernel's control of routed owners. Retirement ends streams bound to
/// that owner. Requests naming it refuse until the router lists it again.
#[derive(Clone)]
pub struct RoutedHandle {
    owners: Arc<crate::wire3::Owners>,
}

impl RoutedHandle {
    /// Retires `name`.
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
    /// Each live connection's socket, by accept order; the connection
    /// removes its own entry when it ends.
    open: Arc<Mutex<BTreeMap<u64, Socket>>>,
}

impl WireStop {
    /// Asks `run` to return. It stops accepting, shuts down every open
    /// connection, joins their threads and then returns `Ok`; join the
    /// thread that called `run` to wait for that. A blocked `accept` wakes
    /// for neither `O_NONBLOCK` nor `shutdown` on macOS, so this connects
    /// once to the socket to wake it. With no descriptor left for that, it
    /// closes the open connections first and tries until one frees.
    pub fn stop(&self) {
        if self.stopping.requested.swap(true, Ordering::SeqCst) {
            return;
        }
        let give_up = std::time::Instant::now() + Duration::from_secs(2);
        while let Err(failure) = LocalStream::connect(&self.stopping.socket)
            && cardo_local::out_of_descriptors(&failure)
            && std::time::Instant::now() < give_up
        {
            for socket in lock(&self.stopping.open).values() {
                let _ = socket.shutdown(Shutdown::Both);
            }
            std::thread::sleep(Duration::from_millis(10));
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
    let listener = LocalListener::bind(socket)?;
    // Owner-only whatever the umask: a kernel socket has no reason for
    // group or other access. Set before the server accepts anything.
    cardo_core::platform::restrict_to_owner(socket)?;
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
            open: Arc::default(),
        }),
    })
}

impl WireServer {
    /// Retires owners by name. `None` for a single-owner server.
    pub fn routed_handle(&self) -> Option<RoutedHandle> {
        self.owners.routed().then(|| RoutedHandle {
            owners: self.owners.clone(),
        })
    }

    /// Sets a single-owner [`bind`](crate::wire3::bind) server's `"current"`
    /// map. Routed servers use [`OwnerRouter::current`] instead. A request that
    /// names no `args.target`, and whose op `current` maps to
    /// `Some(document_id)`, is submitted in-process with `document_id` and
    /// `target: "current"`. A client-sent `"current"` is still refused
    /// `fence_required`, and a client-sent fence passes through untouched: the
    /// hook only fills in a target the client left out.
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

    /// Serves `sources` on `events.subscribe {source}` (wire v3 §13), for a
    /// single-owner [`bind`](crate::wire3::bind) server. Routed servers use
    /// [`OwnerRouter::ledger_sources`] instead. Hand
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
    /// connection; a transient accept failure is skipped; out of descriptors,
    /// new connections wait until one frees; any other listener error is
    /// returned. On a stop, every open connection is shut down and
    /// its thread joined before `run` returns.
    pub fn run(self) -> io::Result<()> {
        let open = self.stop.open.clone();
        let mut threads: Vec<std::thread::JoinHandle<()>> = Vec::new();
        let mut retry = cardo_local::AcceptRetry::default();
        for (accepted, stream) in (0u64..).zip(self.listener.incoming()) {
            if self.stop.requested.load(Ordering::SeqCst) {
                break;
            }
            let stream = match stream {
                Ok(stream) => stream,
                Err(failure) => {
                    let warn = |failure: &io::Error| {
                        crate::perf::emit_log(json!({
                            "ts": crate::clock::format_rfc3339(crate::clock::millis(std::time::SystemTime::now())),
                            "level": "warn", "component": "rpc", "event": "rpc.accept_waiting",
                            "data": {"listener": "operation", "message": failure.to_string()}
                        }));
                    };
                    if retry.after(&self.listener, &failure, warn) {
                        continue;
                    }
                    return Err(failure);
                }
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
pub(crate) struct Socket(Arc<LocalStream>, Arc<AtomicBool>);

impl Socket {
    pub(crate) fn new(stream: LocalStream) -> Socket {
        Socket(Arc::new(stream), Arc::default())
    }

    /// Shuts the stream down and marks it shut for every clone. A blocked
    /// read returns on both platforms, but on Windows a socket's own
    /// shutdown never makes it ready for `WSAPoll`, so [`polled_line`]
    /// checks the mark instead of waiting for readiness that never comes.
    pub(crate) fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        self.1.store(true, Ordering::SeqCst);
        self.0.shutdown(how)
    }
}

/// A connection's read side, as [`polled_line`] waits on it.
pub(crate) trait Polled: Read + SocketHandle {
    /// Whether this side shut the connection down.
    fn shut(&self) -> bool;
}

impl Polled for Socket {
    fn shut(&self) -> bool {
        self.1.load(Ordering::SeqCst)
    }
}

impl std::ops::Deref for Socket {
    type Target = LocalStream;
    fn deref(&self) -> &LocalStream {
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

#[cfg(windows)]
impl SocketHandle for Socket {
    fn as_raw_socket(&self) -> RawSocket {
        self.0.as_raw_socket()
    }
}
#[cfg(unix)]
impl SocketHandle for Socket {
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
