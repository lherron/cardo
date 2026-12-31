//! The kernel that `run` composes and an embedder composes by hand
//! (`docs/cardo-lattice-v1.md` §9.2, §9.4): the openings, the owner they
//! fill, the protocol 3 wire and the standard operations.
//!
//! Nothing here installs a signal handler, exits the process or reads the
//! process's arguments, and every step returns its failure. A process may
//! start and stop a [`Kernel`] more than once. A panic in a Rust handler or
//! in `impl Rules` while staging refuses `handler_panicked` and leaves the
//! process up (`cardo_runtime::guard`).

use crate::dir::{Dirs, Python};
use crate::parts::{Idle, Limits, NoWork, send};
use crate::service::{Failure, Health};
use cardo_core::graph::Rules;
use cardo_core::{
    CoreEdit, CoreRules, Format, OperationDeclaration, OperationFences, ProviderDeclarations,
    Refusal, decode_batch, decode_core_edit,
};
use cardo_runtime::clock::{self, Clock};
use cardo_runtime::core_adapter::CoreAdapter;
use cardo_runtime::guard::{self, Effect};
use cardo_runtime::keys::{Claim, IdempotencyKey, Keys};
use cardo_runtime::ledger::LedgerSources;
use cardo_runtime::operation::GraphHandler;
use cardo_runtime::service::{
    ClientRole, CommandOutcome, DispatchFailure, KernelClient, RuntimeOwner, WorkExecutor,
};
use cardo_runtime::wire3::{self, ConnectionId, Current, OwnerInfo, OwnerRouter, RoutedHandle};
use crossbeam_channel::{Receiver, Sender};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Where a kernel serves and keeps its graphs.
#[derive(Clone, Debug)]
pub struct Setup {
    /// The mount, for messages and `kernel.status`.
    pub mount: String,
    /// The single owner's default name.
    pub owner: String,
    /// The directory saved graphs live in.
    pub graphs: PathBuf,
    /// The kernel's own socket, which a module's short handler may not call
    /// (§3.3, `reentrant_call`).
    pub socket: Option<PathBuf>,
}

/// Starts and retires the owners of a kernel that has several
/// (`docs/cardo-wire-v3.md` §3). [`App::owners`](crate::App::owners) gives it
/// to the router.
#[derive(Clone)]
pub struct OwnerControl {
    handle: Arc<OnceLock<RoutedHandle>>,
    keys: Arc<dyn Fn() -> Option<cardo_store::Store> + Send + Sync>,
    graphs: PathBuf,
    shared: Option<Arc<AppShared>>,
}
impl Default for OwnerControl {
    fn default() -> Self {
        Self {
            handle: Arc::default(),
            keys: Arc::new(|| None),
            graphs: PathBuf::new(),
            shared: None,
        }
    }
}

fn owner_graphs_directory(graphs: &Path, owner: &str) -> PathBuf {
    graphs
        .parent()
        .unwrap_or(graphs)
        .join("owners")
        .join(owner)
        .join("graphs")
}

impl OwnerControl {
    /// The directory `owner` should save its graphs in, where
    /// `cardo graphs move` finds them while the kernel is down.
    pub fn graphs_directory(&self, owner: &str) -> PathBuf {
        owner_graphs_directory(&self.graphs, owner)
    }

    /// The idempotency keys for an owner built by hand, to pass to
    /// `RuntimeOwner::start_with_keys`. The table shares the app database with
    /// unfenced calls, opening it on demand.
    pub fn idempotency_keys(&self) -> Keys {
        Keys::lazy(self.keys.clone())
    }

    /// Ends the owner's subscriptions; requests naming it refuse
    /// `owner_unknown` until the router lists it again. Before the wire is
    /// bound there is nothing to end.
    pub fn retire(&self, name: &str) {
        if let Some(handle) = self.handle.get() {
            handle.retire(name);
        }
    }
}

pub(crate) mod composition;
mod modules;
mod openings;
mod routing;
pub use composition::OwnerInstance;
use composition::{AppShared, prepare_openings};
pub use modules::{Candidate, Gate, Modules, ModulesConfig};
pub use openings::{
    Call, Durability, GraphSpec, Handler, Migration, Openings, Unfenced, decode_core_edits,
};
use routing::{Shared, kernel_operations};
pub(crate) use routing::{kernel_operation_names, list_provided_rows};

/// The owner side of a running kernel. Bind its wire with [`Kernel::bind`];
/// stop the wire before [`Kernel::shutdown`].
pub struct Kernel {
    router: Arc<AppRouter>,
    feed_wakes: crate::feed::FeedWakes,
    owner: Option<OwnerInstance>,
    client: Option<KernelClient>,
    control: OwnerControl,
    stop_requests: Receiver<String>,
    graphs: Vec<String>,
    dirs: Option<Arc<Dirs>>,
    modules: Modules,
}

impl Kernel {
    /// Enables the providers, starts the owner, opens the graphs and loads the
    /// modules. A refused step stops what was started and returns its failure.
    pub fn start<R: Rules + Send + 'static>(
        mut openings: Openings<R>,
        setup: Setup,
        health: Health,
    ) -> Result<Kernel, Failure>
    where
        R::Edit: Send,
    {
        cardo_runtime::perf::configure_slow_runs(
            openings.limits.ingest_slow_run,
            openings.limits.ingest_slow_cpu,
            None,
        );
        if let Some(failure) = openings.errors.first().cloned() {
            return Err(failure);
        }
        crate::dir::validate_module_watch_interval(openings.module_watch_interval)?;
        prepare_openings(&mut openings)?;
        let calls = crate::calls::Calls::default();
        let (stop_tx, stop_requests) = crossbeam_channel::unbounded();
        check_described(&openings.providers, &openings.unfenced)?;
        check_unfenced(&openings.unfenced)?;
        #[cfg(feature = "store")]
        let open: Arc<dyn Fn() -> Option<cardo_store::Store> + Send + Sync> = {
            let mut database = setup
                .graphs
                .parent()
                .unwrap_or(&setup.graphs)
                .as_os_str()
                .to_os_string();
            database.push(".db");
            let database = PathBuf::from(database);
            if openings.store.is_none() && openings.needs_store() {
                openings.store = Some(cardo_store::Store::open(&database, openings.store_migrations).map_err(|error| Failure::new(
                    "store_start_failed",
                    error.to_string(),
                    "use a binary matching the database schema or repair the named migration",
                ))?);
            }

            let shared = Arc::new(OnceLock::new());
            if let Some(store) = &openings.store {
                let _ = shared.set(store.clone());
            }
            let open_lock = Mutex::new(());
            Arc::new(move || {
                // A single shared opener prevents one table user treating another
                // user's live claims as interrupted calls during lazy activation.
                let _guard = open_lock.lock().unwrap_or_else(|p| p.into_inner());
                if let Some(store) = shared.get() {
                    return Some(store.clone());
                }
                let store = cardo_store::Store::open(&database, None).ok()?;
                let _ = shared.set(store.clone());
                Some(store)
            })
        };
        #[cfg(not(feature = "store"))]
        let open: Arc<dyn Fn() -> Option<cardo_store::Store> + Send + Sync> = Arc::new(|| None);
        let store = openings.store.clone();
        let keys = || Keys::lazy(open.clone());
        let control = OwnerControl {
            handle: Arc::default(),
            keys: open.clone(),
            graphs: setup.graphs.clone(),
            shared: None,
        };
        let mut dirs = Dirs::new(
            &setup.mount,
            &openings.own_dirs,
            setup.socket.clone(),
            &setup.graphs,
            openings
                .python
                .take()
                .unwrap_or_else(|| Python::Installed(crate::process::program())),
            calls.clone(),
            crate::dir::ledger::Ledgers::new(
                open.clone(),
                openings.ledger_sources.clone(),
                setup.socket.as_deref(),
            ),
        );
        dirs.own_requirements = openings.own_requirements.take();
        dirs.vars = std::mem::take(&mut openings.command_vars);
        dirs.options.roots =
            std::mem::take(&mut openings.module_roots).map(modules::directory_path);
        dirs.options.shipped_only = std::mem::take(&mut openings.shipped_only_modules);
        dirs.options.watch_interval = openings.module_watch_interval;
        dirs.options.worker_call = openings.limits.worker_call;
        let dirs = Arc::new(dirs);
        let routed = openings.owners.is_some();
        let shared = AppShared::new(
            &openings,
            setup.clone(),
            dirs.clone(),
            calls.clone(),
            store.clone(),
            open.clone(),
            stop_tx.clone(),
        );
        let modules = Modules::from_shared(shared.clone());
        let mut control = control;
        control.shared = Some(shared.clone());
        for declarations in &openings.providers {
            shared.enable_initial(declarations.clone())?;
        }
        let unfenced = std::mem::take(&mut openings.unfenced);
        dirs.host_operations(
            kernel_operations()
                .into_iter()
                .map(|op| op.name)
                .chain(unfenced.iter().map(|u| u.declaration.name.clone())),
        );
        let caller = openings.caller.take();
        let stop_fix = openings.stop_fix.take();
        if !routed
            && openings.graphs.is_empty()
            && openings.format.is_none()
            && (!openings.dirs.is_empty() || !dirs.options.roots.paths().is_empty())
        {
            openings.format = Some(Format::new(DIR_FORMAT, 1));
        }
        let build_dirs = std::mem::take(&mut openings.dirs);
        // Routed owners are born only after App-shared directories are ready.
        // Single-owner directory graphs retain their existing owner composition.
        let (owners, instance) = if let Some(make) = openings.owners.take() {
            if !openings.bindings.is_empty()
                || !openings.graphs.is_empty()
                || !openings.compose.is_empty()
                || !openings.feeds.is_empty()
                || openings.format.is_some()
                || openings.current.is_some()
                || openings.executor.is_some()
            {
                return Err(Failure::new(
                    "owners_exclusive",
                    "routed App has owner-local openings",
                    "put graph, format, rules, feeds and derived work in each named owner's fresh Openings",
                ));
            }
            modules.load_start(shared.as_ref(), &build_dirs)?;
            (Owners::Routed(make(control.clone())), None)
        } else {
            let name = openings
                .owner_name
                .clone()
                .unwrap_or_else(|| setup.owner.clone());
            let ledger = openings.ledger_sources.clone();
            let current = openings.current.clone();
            let instance = shared.start_owner(&name, openings)?;
            let client = instance.client(ClientRole::Tui);
            modules.load_start(&client, &build_dirs)?;
            (
                Owners::One {
                    name,
                    client,
                    ledger,
                    current,
                },
                Some(instance),
            )
        };
        let event_shared = Arc::downgrade(&shared);
        modules.watch(
            shared.commands(instance.as_ref()),
            Some(Arc::new(move |kind, detail| {
                if let Some(shared) = event_shared.upgrade() {
                    shared.announce(kind, detail);
                }
            })),
        );
        let client = instance.as_ref().map(|i| i.client(ClientRole::Tui));
        let graphs = instance
            .as_ref()
            .map(|i| i.0.graphs.clone())
            .unwrap_or_default();
        let router = AppRouter {
            caller,
            owners,
            unfenced,
            stop: stop_tx,
            stop_fix,
            health,
            setup,
            status: Mutex::new(json!({})),
            known_graphs: Mutex::new(BTreeMap::new()),
            keys: Mutex::new(keys()),
            store,
            dirs: Some(dirs.clone()),
            calls,
            shared: shared.clone(),
        };
        Ok(Kernel {
            router: Arc::new(router),
            feed_wakes: crate::feed::FeedWakes::default(),
            owner: instance,
            client,
            control,
            stop_requests,
            graphs,
            dirs: Some(dirs),
            modules,
        })
    }

    /// The single owner's in-process client, or a routed app's default
    /// owner's.
    pub fn client(&self) -> Option<KernelClient> {
        if let Some(client) = &self.client {
            return Some(client.clone());
        }
        let Owners::Routed(router) = &self.router.owners else {
            return None;
        };
        let name = router.default()?;
        router.select(&name, None, ConnectionId::HOST).ok()
    }

    /// The graphs the single owner opened at start, then those its modules
    /// have open. A graph a client opened with `graph.open` is not listed.
    pub fn graphs(&self) -> Vec<String> {
        let mut graphs = self.graphs.clone();
        if let Some(dirs) = &self.dirs {
            graphs.extend(dirs.graphs());
        }
        graphs
    }

    /// Module reloads are logged to `log` from now on (`App` passes the
    /// kernel log); before, and for an embedder that never calls this, to
    /// stderr.
    pub fn log_dirs(&self, log: crate::log::Logger) {
        if let Some(dirs) = &self.dirs {
            dirs.log_to(log);
        }
    }

    /// The modules loaded now (§3.8), for the record's `dirs`.
    pub fn dirs(&self) -> Vec<crate::record::Dir> {
        self.dirs.as_ref().map(|d| d.records()).unwrap_or_default()
    }

    /// Calls `listener` with the loaded modules now and after each load, unload
    /// and reload, so the embedder can rewrite the registry record (`App`
    /// does). It answers whether the record was written.
    pub fn on_dirs(
        &self,
        listener: impl Fn(Vec<crate::record::Dir>) -> bool + Send + Sync + 'static,
    ) {
        if let Some(dirs) = &self.dirs {
            dirs.listen(listener);
        }
    }

    /// `kernel.stop` requests, each with its reason. The embedder decides
    /// what a request does; `App` shuts down in order.
    pub fn stop_requests(&self) -> Receiver<String> {
        self.stop_requests.clone()
    }

    /// Each started owner's directory of saved graphs, by owner name.
    pub fn graph_locations(&self) -> BTreeMap<String, PathBuf> {
        let mut paths = BTreeMap::new();
        for owner in self.router.list().into_iter().filter(|o| o.started) {
            if let Ok(client) = self.router.select(&owner.name, None, ConnectionId::HOST)
                && let Ok(Some(discovery)) = client.inspect_discovery()
                && let Some(path) = discovery["graphs_directory"].as_str()
            {
                paths.insert(owner.name, PathBuf::from(path));
            }
        }
        paths
    }

    /// Members merged into `kernel.status`'s answer (the record, for an
    /// `App`).
    pub fn set_status(&self, status: Value) {
        *self
            .router
            .status
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = status;
    }

    /// Binds the protocol 3 wire on `socket` and serves it on a thread of
    /// its own. Replaces a stale socket file; take the lock first.
    pub fn bind(&self, socket: &Path) -> Result<Wire, Failure> {
        let server = wire3::bind_routed_with_credentials(
            Shared(self.router.clone()),
            socket,
            Some(self.modules.resolver()),
        )
        .map_err(|error| {
            Failure::new(
                "bind_failed",
                format!("bind {}: {error}", socket.display()),
                if cfg!(windows) {
                    "check socket permissions and use a path under 108 bytes"
                } else {
                    "check the socket's directory exists and its path is under 104 bytes"
                },
            )
        })?;
        if let Some(handle) = server.routed_handle() {
            let _ = self.control.handle.set(handle);
        }
        let stop = server.stop_handle();
        let (ended_tx, ended) = crossbeam_channel::bounded(1);
        let thread = std::thread::Builder::new()
            .name("cardo-app-wire".into())
            .spawn(move || {
                let result = server.run();
                let _ = ended_tx.send(());
                result
            })
            .map_err(|error| {
                Failure::new(
                    "thread_failed",
                    format!("spawn the wire thread: {error}"),
                    "raise the process's thread limit",
                )
            })?;
        Ok(Wire {
            stop,
            thread: Some(thread),
            ended,
        })
    }

    /// Stops the modules, then the owners, and joins them. Stop the wire first.
    pub fn shutdown(self) -> Result<(), Failure> {
        let Kernel {
            feed_wakes,
            owner,
            router,
            modules,
            ..
        } = self;
        drop(feed_wakes);
        modules.stop();
        router.shared.shutdown_owners()?;
        let owned = match owner {
            Some(owner) => owner.shutdown().map(drop).map_err(|failure| {
                Failure::new(
                    "owner_shutdown_failed",
                    format!("owner shutdown: {}", failure.message),
                    "read the kernel log for the owner's last lines",
                )
            }),
            None => Ok(()),
        };
        // A routed app's owners are the router's; they stop when it drops.
        drop(router);
        owned
    }
}

/// The served wire: stop it, then join it, from any thread or runtime.
pub struct Wire {
    stop: wire3::WireStop,
    thread: Option<JoinHandle<std::io::Result<()>>>,
    ended: Receiver<()>,
}

impl Wire {
    /// Asks the wire to stop accepting and to close every connection.
    pub fn stop(&self) {
        self.stop.stop();
    }

    /// Fires once the wire's thread has ended, for whatever reason.
    pub fn ended(&self) -> Receiver<()> {
        self.ended.clone()
    }

    /// Waits for the wire's thread. `Ok` once it stopped on request; a
    /// listener failure is returned. The socket file is removed.
    pub fn join(mut self) -> Result<(), Failure> {
        let thread = self.thread.take().expect("joined once");
        match thread.join() {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(Failure::new(
                "wire_failed",
                format!("the wire's listener failed: {error}"),
                "read the kernel log, then start the kernel again",
            )),
            Err(_) => Err(Failure::new(
                "wire_panicked",
                "the wire thread panicked",
                "read the kernel log, then report it to cardo",
            )),
        }
    }
}

/// Protocol 3 refuses an operation input field with no description
/// (§6.1, `activation_refused`, rule `undescribed_argument`). The
/// wire checks `registry.enable`; a product's declarations enter here.
fn check_described(providers: &[Value], unfenced: &[Unfenced]) -> Result<(), Failure> {
    let mut declared: Vec<ProviderDeclarations> = providers
        .iter()
        .filter_map(|json| ProviderDeclarations::from_json(json).ok())
        .collect();
    for handler in unfenced {
        let mut provider = ProviderDeclarations::new(&handler.provider, "1");
        provider.operations.push(handler.declaration.clone());
        declared.push(provider);
    }
    let missing: Vec<String> = declared
        .iter()
        .flat_map(|provider| {
            cardo_core::undescribed_arguments(provider)
                .into_iter()
                .map(|v| format!("provider {:?}: {}", provider.provider, v.message))
        })
        .collect();
    if !missing.is_empty() {
        return Err(Failure::new(
            "activation_refused",
            format!(
                "operation input fields have no description (undescribed_argument):\n{}",
                missing.join("\n")
            ),
            "describe every input field named above: one sentence on what the value means",
        ));
    }
    Ok(())
}

/// Every operation the current map names is declared `fences: none` and
/// maps to a graph this app opened at start.
fn check_current(client: &KernelClient, map: &Current, graphs: &[String]) -> Result<(), Failure> {
    let discovery = send(client, "registry.discover", json!({})).map_err(|failed| {
        failed.into_failure(
            "discovery did not answer",
            "report this with the kernel's log at https://github.com/lherron/cardo/issues",
        )
    })?;
    for op in discovery["operations"].as_array().into_iter().flatten() {
        let Some(name) = op["name"].as_str() else {
            continue;
        };
        for requested in
            std::iter::once(None).chain(graphs.iter().map(|graph| Some(graph.as_str())))
        {
            let Some(graph) = map(name, requested) else {
                continue;
            };
            if op["fences_on"] != "none" {
                return Err(Failure::new(
                    "current_fenced",
                    format!(
                        "{name} is mapped to commit at current but is declared with a graph fence"
                    ),
                    format!("declare {name} with fences none, or leave it out of .current"),
                ));
            }
            if !graphs.contains(&graph) {
                return Err(Failure::new(
                    "current_graph_unknown",
                    format!(
                        "{name} is mapped to graph {graph:?}, which the kernel does not open at start"
                    ),
                    format!("open {graph} with .graph, or map {name} to a graph the kernel opens"),
                ));
            }
        }
    }
    Ok(())
}

fn check_unfenced(unfenced: &[Unfenced]) -> Result<(), Failure> {
    let mut names = BTreeSet::new();
    for handler in unfenced {
        let name = &handler.declaration.name;
        if handler.declaration.holds {
            return Err(Failure::new(
                "holds_unfenced",
                format!("{name} declares holds"),
                "an unfenced Rust handler answers on its connection's thread; drop holds",
            ));
        }
        if name.starts_with("kernel.") || !names.insert(name.clone()) {
            return Err(Failure::new(
                "duplicate_operation",
                format!("{name} is declared twice or is a kernel operation"),
                "give each operation one handler and leave kernel.* to cardo",
            ));
        }
    }
    Ok(())
}

enum Owners {
    One {
        name: String,
        client: KernelClient,
        ledger: LedgerSources,
        current: Option<Current>,
    },
    Routed(Box<dyn OwnerRouter>),
}

/// The router every app serves: its owners, its unfenced handlers and the
/// standard `kernel.*` operations.
pub(crate) struct AppRouter {
    caller: Option<wire3::Caller>,
    owners: Owners,
    unfenced: Vec<Unfenced>,
    stop: Sender<String>,
    stop_fix: Option<String>,
    health: Health,
    setup: Setup,
    status: Mutex<Value>,
    known_graphs: Mutex<BTreeMap<String, u64>>,
    /// Unfenced calls' idempotency keys (keys.rs's table).
    keys: Mutex<Keys>,
    store: Option<cardo_store::Store>,
    dirs: Option<Arc<Dirs>>,
    calls: crate::calls::Calls,
    shared: Arc<AppShared>,
}

/// The saved-graph format of an app made only of directories.
const DIR_FORMAT: &str = "cardo";
