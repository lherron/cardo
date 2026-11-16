//! The kernel that `run` composes and an embedder composes by hand
//! (design `cardo-lattice-v1.md` §9.2, §9.4): the openings, the owner they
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
use cardo_runtime::wire::{self, ConnectionId, OwnerInfo, OwnerRouter, RoutedHandle};
use cardo_runtime::wire3::{self, Current};
use crossbeam_channel::{Receiver, Sender};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// An unfenced Rust handler: no graph, no fence, answered on the calling
/// connection's thread, never on the owner. It may block; each connection
/// runs its own calls one at a time and connections run side by side.
#[derive(Clone)]
pub struct Unfenced {
    pub(crate) declaration: OperationDeclaration,
    pub(crate) provider: String,
    pub(crate) handler: Arc<dyn Fn(&Call) -> Result<Value, Failure> + Send + Sync>,
}

/// One unfenced call: its checked arguments and the in-process client of
/// the app's (default) owner, for a handler that reads or waits on it.
pub struct Call<'a> {
    pub caller: Option<&'a Value>,
    pub args: &'a Value,
    pub client: Option<&'a KernelClient>,
    pub store: Option<&'a cardo_store::Store>,
    /// One immutable snapshot captured from `client`'s default owner before
    /// this invocation. None when no default owner or registry is available.
    /// Later registry changes cannot mutate it; no graph is required.
    pub registry: Option<Arc<cardo_core::RegistrySnapshot>>,
}

impl Unfenced {
    /// `declaration`'s name is `<provider>.<verb>`; its fences are forced
    /// to `none`.
    pub fn new(
        mut declaration: OperationDeclaration,
        handler: impl Fn(&Call) -> Result<Value, Failure> + Send + Sync + 'static,
    ) -> Unfenced {
        declaration.fences = OperationFences::None;
        let provider = declaration
            .name
            .split_once('.')
            .map_or(declaration.name.as_str(), |(provider, _)| provider)
            .to_string();
        Unfenced {
            declaration,
            provider,
            handler: Arc::new(handler),
        }
    }
}

/// One handler for the `.handlers` opening.
pub enum Handler<R: Rules> {
    Graph(GraphHandler<R>),
    Unfenced(Unfenced),
    Long(crate::Long),
}

impl<R: Rules> From<GraphHandler<R>> for Handler<R> {
    fn from(handler: GraphHandler<R>) -> Self {
        Handler::Graph(handler)
    }
}

impl<R: Rules> From<Unfenced> for Handler<R> {
    fn from(unfenced: Unfenced) -> Self {
        Handler::Unfenced(unfenced)
    }
}

impl<R: Rules> From<crate::Long> for Handler<R> {
    fn from(handler: crate::Long) -> Self {
        Handler::Long(handler)
    }
}

/// How a graph is kept on disk (wire v2 §2).
#[derive(Clone, Debug)]
pub enum Durability {
    /// Every commit is written before it is acknowledged.
    PerCommit,
    /// Written on `graph.save`.
    ExplicitSave,
    /// Never written; the graph opens empty (rebuildable only).
    None,
}

/// A graph the app opens at start. Its file is
/// `<root>/state/<app>/<instance>/graphs/<graph>.doms.json`, or the file
/// named by [`GraphSpec::at`], restored when it exists. The format names
/// the saved file's identity: a file without it, or with another, refuses
/// `format_required`.
#[derive(Clone, Debug)]
pub struct GraphSpec {
    pub graph: String,
    pub format: Option<Format>,
    pub durability: Durability,
    pub history: Option<Value>,
    pub rebuildable: bool,
    pub ingest_only: bool,
    pub app_written: bool,
    pub existing: bool,
    pub file: Option<PathBuf>,
    pub initial: Option<Value>,
}

impl GraphSpec {
    /// A per-commit graph in `format`.
    pub fn new(graph: &str, format: Format) -> GraphSpec {
        GraphSpec {
            graph: graph.into(),
            format: Some(format),
            durability: Durability::PerCommit,
            history: None,
            rebuildable: false,
            ingest_only: false,
            app_written: false,
            existing: false,
            file: None,
            initial: None,
        }
    }

    /// Require the saved graph to exist; never silently start it empty.
    /// A missing file refuses startup with `graph_missing` and its path.
    pub fn existing(mut self) -> GraphSpec {
        self.existing = true;
        self
    }

    /// Keep this graph in `file`, a file the operator names (a document
    /// editor's `PATH` argument), not under the app's managed graphs
    /// directory. The graph is restored from it when it exists, `.existing()`
    /// checks it, and every save writes it. A relative path is taken from
    /// the working directory at this call. `cardo graphs move` does not
    /// reach such a graph: its file is the operator's to move.
    pub fn at(mut self, file: impl AsRef<Path>) -> GraphSpec {
        let file = file.as_ref();
        self.file = Some(std::path::absolute(file).unwrap_or_else(|_| file.to_path_buf()));
        self
    }

    /// What a new graph holds. `document` is the content of a saved file in
    /// this graph's format, and is used only when the graph's file is
    /// absent: the graph then opens as if that file had been there, with
    /// the same format, schema and rule checks as a restore, before the
    /// kernel serves and with no commit of its own. An existing file is
    /// restored and `document` ignored. Nothing is written to the graph's
    /// file until the first save or commit.
    pub fn initial(mut self, document: Value) -> GraphSpec {
        self.initial = Some(document);
        self
    }

    pub fn durability(mut self, durability: Durability) -> GraphSpec {
        self.durability = durability;
        self
    }

    /// The graph's history policy, as `graph.open` takes it.
    pub fn history(mut self, history: Value) -> GraphSpec {
        self.history = Some(history);
        self
    }

    pub fn rebuildable(mut self, ingest_only: bool) -> GraphSpec {
        self.rebuildable = true;
        self.ingest_only = ingest_only;
        self
    }

    /// Only in-process app code writes this graph; wire clients may read it.
    pub fn app_written(mut self) -> Self {
        self.app_written = true;
        self
    }

    /// Where this graph is saved: its own file, or under `graphs`.
    pub fn path(&self, graphs: &Path) -> PathBuf {
        if let Some(file) = &self.file {
            return file.clone();
        }
        graphs.join(format!("{}.doms.json", self.graph))
    }
}

/// A pure payload rewrite for a changed type (§3.9), applied during reload
/// or before a saved graph is served.
pub type Migration = Arc<dyn Fn(Value) -> Result<Value, Failure> + Send + Sync>;

type RulesFactory<R> = Arc<dyn Fn() -> R + Send + Sync>;
type Decoder<R> = Arc<dyn Fn(Value) -> Result<Vec<<R as Rules>::Edit>, Refusal> + Send + Sync>;
type Compose<R> = Box<dyn FnOnce(&mut CoreAdapter<R>) + Send>;
type MakeRouter = Box<dyn FnOnce(OwnerControl) -> Box<dyn OwnerRouter> + Send>;

/// Everything a product puts in a kernel. `App` fills these from its
/// builder; an embedder fills them directly and hands them to
/// [`Kernel::start`].
pub struct Openings<R: Rules + Send + 'static = CoreRules>
where
    R::Edit: Send,
{
    pub(crate) jobs: crate::derived::Jobs,
    pub(crate) rules: RulesFactory<R>,
    pub(crate) decode: Decoder<R>,
    app_edits: bool,
    pub(crate) providers: Vec<Value>,
    pub(crate) feeds: Vec<crate::Feed>,
    pub(crate) bindings: Vec<GraphHandler<R>>,
    pub(crate) unfenced: Vec<Unfenced>,
    pub(crate) long: Vec<crate::Long>,
    pub(crate) graphs: Vec<GraphSpec>,
    pub(crate) dirs: Vec<PathBuf>,
    pub(crate) own_dirs: Vec<PathBuf>,
    pub(crate) own_requirements: Option<PathBuf>,
    pub(crate) migrations: Vec<(String, Option<u64>, Migration)>,
    pub(crate) compose: Vec<Compose<R>>,
    pub(crate) executor: Option<Arc<dyn WorkExecutor>>,
    pub(crate) owners: Option<MakeRouter>,
    pub(crate) ledger_sources: LedgerSources,
    pub(crate) clock: Clock,
    pub(crate) limits: Limits,
    pub(crate) owner_name: Option<String>,
    pub(crate) format: Option<Format>,
    pub(crate) caller: Option<wire3::Caller>,
    pub(crate) current: Option<Current>,
    pub(crate) stop_fix: Option<String>,
    pub(crate) store: Option<cardo_store::Store>,
    pub(crate) store_migrations: Option<cardo_store::Migrations>,
    pub(crate) python: Option<Python>,
    pub(crate) errors: Vec<Failure>,
}

impl Default for Openings<CoreRules> {
    fn default() -> Self {
        let mut openings = Openings::with_rules(|| CoreRules, decode_core_edits);
        openings.app_edits = false;
        openings
    }
}

impl Openings<CoreRules> {
    pub fn new() -> Self {
        Self::default()
    }
}

/// Decodes a wire batch of core edits (`upsert`, `remove_by_key`, …), for
/// an app with no rules of its own.
pub fn decode_core_edits(wire: Value) -> Result<Vec<CoreEdit>, Refusal> {
    decode_batch(wire, |item, _subject| {
        let Value::Object(mut fields) = item else {
            return Err(Refusal::invalid(
                "edit_rejected",
                "an edit must be an object",
            ));
        };
        let kind = match fields.remove("kind") {
            Some(Value::String(kind)) => kind,
            _ => return Err(Refusal::invalid("edit_rejected", "an edit names its kind")),
        };
        decode_core_edit(&kind, Value::Object(fields)).unwrap_or_else(|| {
            Err(Refusal::invalid(
                "edit_rejected",
                format!("unknown edit kind {kind:?}"),
            ))
        })
    })
}

impl<R: Rules + Send + 'static> Openings<R>
where
    R::Edit: Send,
{
    pub fn with_rules(
        rules: impl Fn() -> R + Send + Sync + 'static,
        decode: impl Fn(Value) -> Result<Vec<R::Edit>, Refusal> + Send + Sync + 'static,
    ) -> Self {
        Openings {
            jobs: crate::derived::Jobs::default(),
            rules: Arc::new(rules),
            decode: Arc::new(decode),
            app_edits: true,
            providers: Vec::new(),
            feeds: Vec::new(),
            bindings: Vec::new(),
            unfenced: Vec::new(),
            long: Vec::new(),
            graphs: Vec::new(),
            dirs: Vec::new(),
            own_dirs: Vec::new(),
            own_requirements: None,
            migrations: Vec::new(),
            compose: Vec::new(),
            executor: None,
            owners: None,
            ledger_sources: LedgerSources::default(),
            clock: clock::system(),
            limits: Limits::default(),
            owner_name: None,
            format: None,
            caller: None,
            current: None,
            stop_fix: None,
            store: None,
            store_migrations: None,
            python: None,
            errors: Vec::new(),
        }
    }

    /// The rules, keeping every other opening but the graph handlers, which
    /// are typed by the rules: call it before `.handlers`.
    pub(crate) fn rules<R2: Rules + Send + 'static>(
        self,
        rules: impl Fn() -> R2 + Send + Sync + 'static,
        decode: impl Fn(Value) -> Result<Vec<R2::Edit>, Refusal> + Send + Sync + 'static,
    ) -> Openings<R2>
    where
        R2::Edit: Send,
    {
        let mut errors = self.errors;
        if !self.bindings.is_empty() || !self.compose.is_empty() {
            errors.push(Failure::new(
                "composition_order",
                "rules were given after handlers or owner composition",
                "call .rules before .handlers, .attacher and .compose",
            ));
        }
        Openings {
            jobs: self.jobs,
            rules: Arc::new(rules),
            decode: Arc::new(decode),
            app_edits: true,
            providers: self.providers,
            feeds: self.feeds,
            bindings: Vec::new(),
            unfenced: self.unfenced,
            long: self.long,
            graphs: self.graphs,
            dirs: self.dirs,
            own_dirs: self.own_dirs,
            own_requirements: self.own_requirements,
            migrations: self.migrations,
            compose: Vec::new(),
            executor: self.executor,
            owners: self.owners,
            ledger_sources: self.ledger_sources,
            clock: self.clock,
            limits: self.limits,
            owner_name: self.owner_name,
            format: self.format,
            caller: self.caller,
            current: self.current,
            stop_fix: self.stop_fix,
            store: self.store,
            store_migrations: self.store_migrations,
            python: self.python,
            errors,
        }
    }

    /// A provider's declarations: its types, hierarchies and operations.
    pub fn provider(&mut self, declarations: &ProviderDeclarations) {
        self.providers.push(declarations.to_json());
    }

    /// Declarations as JSON, as `registry.enable` takes them.
    pub fn provider_json(&mut self, declarations: Value) {
        self.providers.push(declarations);
    }

    pub fn handler(&mut self, handler: Handler<R>) {
        match handler {
            Handler::Graph(binding) => self.bindings.push(binding),
            Handler::Unfenced(unfenced) => self.unfenced.push(unfenced),
            Handler::Long(long) => self.long.push(long),
        }
    }

    pub fn graph(&mut self, spec: GraphSpec) {
        self.graphs.push(spec);
    }

    /// A directory loaded at every start (design §3.8). A directory that
    /// does not load refuses the start.
    pub fn dir(&mut self, path: PathBuf) {
        self.dirs.push(path);
    }

    /// Lists a directory as the host app's own. This does not load it.
    pub fn own_dir(&mut self, path: PathBuf) {
        self.own_dirs.push(path);
    }

    /// The installer's own-directory requirements records (§37).
    pub fn own_requirements(&mut self, path: PathBuf) {
        self.own_requirements = Some(path);
    }

    /// The interpreter directories' handler processes and programs start
    /// from. By default `<prefix>/lib/<binary>/runtime.json` beside the
    /// running binary (programs v1 §3), or `CARDO_PYTHON` with
    /// `CARDO_PYTHON_PACKAGE` for a build tree.
    pub fn python(&mut self, pin: cardo_execution::interpreter::Pin) {
        self.python = Some(Python::Pin(pin));
    }

    /// Accepted and stored; applying one is T-13559's.
    pub fn migration(&mut self, type_name: &str, migration: Migration) {
        self.migrations.push((type_name.into(), None, migration));
    }

    /// Declare one step in a chain, from this version to the next.
    pub fn migration_from(&mut self, type_name: &str, from_version: u64, migration: Migration) {
        self.migrations
            .push((type_name.into(), Some(from_version), migration));
    }

    /// Attach a Rust ingest binding after its declared graph opens.
    pub fn feed(&mut self, feed: crate::Feed) {
        self.feeds.push(feed);
    }

    /// Composition beyond the named openings, before the owner starts.
    pub fn compose(&mut self, compose: impl FnOnce(&mut CoreAdapter<R>) + Send + 'static) {
        self.compose.push(Box::new(compose));
    }

    /// The same derived-work opening an App fills.
    pub fn derived<D, F>(&mut self, domain: D, schedule: F)
    where
        D: crate::derived::ExecutionDomain,
        F: Fn(
                &cardo_core::Graph<R>,
                &crate::derived::RegistryView,
                &Value,
            ) -> Result<Option<crate::derived::JobInput<D::Submission>>, Refusal>
            + Send
            + 'static,
    {
        self.provider_json(crate::derived::declarations());
        let service = crate::derived::Derived::new(domain, schedule, self.jobs.clone());
        self.compose(move |adapter| adapter.derived(service));
    }

    pub fn executor(&mut self, executor: Arc<dyn WorkExecutor>) {
        self.executor = Some(executor);
    }

    /// Several owners behind the product's router (§5.4). The router owns
    /// its owners; rules, graph handlers, providers, graphs, compose and
    /// the executor are then the router's to apply and refuse here.
    pub fn owners<O: OwnerRouter + 'static>(
        &mut self,
        router: impl FnOnce(OwnerControl) -> O + Send + 'static,
    ) {
        self.owners = Some(Box::new(move |control| Box::new(router(control))));
    }

    /// Rust ledger sources (wire v2 §3.7), declared in discovery and served.
    pub fn ledger_sources(&mut self, sources: LedgerSources) {
        self.ledger_sources = sources;
    }

    pub fn clock(&mut self, clock: Clock) {
        self.clock = clock;
    }

    pub fn limits(&mut self, limits: Limits) {
        self.limits = limits;
    }

    /// The single owner's name on the wire; the app's name by default.
    pub fn owner_name(&mut self, name: &str) {
        self.owner_name = Some(name.into());
    }

    /// Admit a caller before protocol 3 dispatch, replacing client attribution.
    pub fn caller(
        &mut self,
        admit: impl Fn(&wire3::CallerRequest<'_>) -> Option<Value> + Send + Sync + 'static,
    ) {
        self.caller = Some(Arc::new(admit));
    }

    /// Writes at current (design §9.2): `map(op, requested_graph)` names the graph a graph
    /// operation declared `fences: none` commits on when the caller sends
    /// no fence. Its handler still reads a view and returns edits; cardo
    /// stages them against the graph as it is, last writer wins. A client
    /// never asks for this itself: a `"current"` sent over the wire is
    /// refused. A mapped operation must be declared `fences: none` and
    /// name a graph the app opens, or the start refuses.
    pub fn current(
        &mut self,
        map: impl Fn(&str, Option<&str>) -> Option<String> + Send + Sync + 'static,
    ) {
        self.current = Some(Arc::new(map));
    }

    /// Refuse wire stop when the enclosing process owns this lifecycle.
    pub fn stop_unsupported(&mut self, fix: impl Into<String>) {
        self.stop_fix = Some(fix.into());
    }

    /// The saved-file format of graphs the owner opens at run time with
    /// `graph.open`. A graph spec's format must match it.
    pub fn format(&mut self, format: Format) {
        self.format = Some(format);
    }

    /// Product migrations for the managed database.
    pub fn store(&mut self, migrations: cardo_store::Migrations) {
        self.store_migrations = Some(migrations);
    }

    /// Supply an already opened managed database when composing the parts.
    pub fn managed_store(&mut self, store: cardo_store::Store) {
        self.store = Some(store);
    }

    pub(crate) fn needs_store(&self) -> bool {
        self.store_migrations.is_some()
            || self
                .unfenced
                .iter()
                .any(|u| u.declaration.idempotency.is_some())
            || self.providers.iter().any(|p| {
                p["operations"]
                    .as_array()
                    .is_some_and(|ops| ops.iter().any(|o| !o["idempotency"].is_null()))
            })
    }

    /// Stored directories for the directory loader.
    pub fn dirs(&self) -> &[PathBuf] {
        &self.dirs
    }

    pub fn migrations(&self) -> impl Iterator<Item = (&str, &Migration)> {
        self.migrations
            .iter()
            .map(|(name, _, m)| (name.as_str(), m))
    }
}

/// Where a kernel serves and keeps its graphs.
#[derive(Clone, Debug)]
pub struct Setup {
    /// The mount, for messages and `kernel.status`.
    pub mount: String,
    /// The single owner's default name.
    pub owner: String,
    /// The directory saved graphs live in.
    pub graphs: PathBuf,
    /// The kernel's own socket, which a directory's short handler may not
    /// call (design §3.3, `reentrant_call`).
    pub socket: Option<PathBuf>,
}

/// Retires a routed owner after the wire is bound (wire v2 §15).
#[derive(Clone)]
pub struct OwnerControl {
    handle: Arc<OnceLock<RoutedHandle>>,
    keys: Arc<dyn Fn() -> Option<cardo_store::Store> + Send + Sync>,
    graphs: PathBuf,
}
impl Default for OwnerControl {
    fn default() -> Self {
        Self {
            handle: Arc::default(),
            keys: Arc::new(|| None),
            graphs: PathBuf::new(),
        }
    }
}

impl OwnerControl {
    /// Default offline-addressable storage for one routed owner.
    pub fn graphs_directory(&self, owner: &str) -> PathBuf {
        self.graphs
            .parent()
            .unwrap_or(&self.graphs)
            .join("owners")
            .join(owner)
            .join("graphs")
    }

    /// Pass this table to RuntimeOwner::start_with_keys for each routed owner.
    /// It shares the app database with unfenced calls, opening it on demand.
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

/// The owner side of a running kernel. Bind its wire with [`Kernel::bind`];
/// stop the wire before [`Kernel::shutdown`].
pub struct Kernel {
    router: Arc<AppRouter>,
    feed_wakes: crate::feed::FeedWakes,
    owner: Option<RuntimeOwner>,
    client: Option<KernelClient>,
    control: OwnerControl,
    stop_requests: Receiver<String>,
    graphs: Vec<String>,
    dirs: Option<Arc<Dirs>>,
}

impl Kernel {
    /// Starts the owner, enables the providers and opens the graphs. A
    /// refused step stops what was started and returns its failure.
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
        let mut long_names = BTreeSet::new();
        for long in &openings.long {
            long.validate()?;
            if !long_names.insert(long.declaration.name.clone())
                || openings
                    .unfenced
                    .iter()
                    .any(|h| h.declaration.name == long.declaration.name)
                || openings
                    .bindings
                    .iter()
                    .any(|h| h.name == long.declaration.name)
            {
                return Err(Failure::new(
                    "duplicate_operation",
                    format!("{} has more than one handler", long.declaration.name),
                    "give each operation exactly one handler",
                ));
            }
            let name = &long.declaration.name;
            let provider = name.split('.').next().unwrap_or(name);
            if let Some(p) = openings
                .providers
                .iter_mut()
                .find(|p| p["provider"] == provider)
            {
                if p["operations"].is_null() {
                    p["operations"] = json!([]);
                }
                let Some(ops) = p["operations"].as_array_mut() else {
                    return Err(Failure::new(
                        "invalid_provider",
                        "provider operations is not an array",
                        "declare operations as an array",
                    ));
                };
                if let Some(op) = ops.iter_mut().find(|op| op["name"] == *name) {
                    *op = serde_json::to_value(&long.declaration).unwrap();
                } else {
                    ops.push(serde_json::to_value(&long.declaration).unwrap());
                }
            } else {
                openings.providers.push(
                    json!({"provider":provider,"version":"1.0.0","operations":[long.declaration]}),
                );
            }
        }
        let calls = crate::calls::Calls::default();
        let (stop_tx, stop_requests) = crossbeam_channel::unbounded();
        check_described(&openings.providers, &openings.unfenced)?;
        check_unfenced(&openings.unfenced)?;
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
                "store_start_failed", error.to_string(), "use a binary matching the database schema or repair the named migration"))?);
        }
        let store = openings.store.clone();
        let shared = Arc::new(OnceLock::new());
        if let Some(store) = &store {
            let _ = shared.set(store.clone());
        }
        let open_lock = Mutex::new(());
        let open: Arc<dyn Fn() -> Option<cardo_store::Store> + Send + Sync> = Arc::new(move || {
            // A single shared opener prevents one table user treating another
            // user's live claims as interrupted calls during lazy activation.
            let _guard = open_lock.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(store) = shared.get() {
                return Some(store.clone());
            }
            let store = cardo_store::Store::open(&database, None).ok()?;
            let _ = shared.set(store.clone());
            Some(store)
        });
        let keys = || Keys::lazy(open.clone());
        let control = OwnerControl {
            handle: Arc::default(),
            keys: open.clone(),
            graphs: setup.graphs.clone(),
        };
        let unfenced = openings.unfenced;
        if let Some(make) = openings.owners {
            let single_only = !openings.bindings.is_empty()
                || !openings.providers.is_empty()
                || !openings.graphs.is_empty()
                || !openings.dirs.is_empty()
                || !openings.compose.is_empty()
                || !openings.feeds.is_empty()
                || openings.format.is_some()
                || openings.current.is_some()
                || openings.executor.is_some();
            if single_only {
                return Err(Failure::new(
                    "owners_exclusive",
                    "an app with an owner router also named single-owner openings",
                    "compose rules, handlers, providers, graphs and the executor inside the router's owners",
                ));
            }
            let router = AppRouter {
                caller: openings.caller,
                owners: Owners::Routed(make(control.clone())),
                unfenced,
                stop: stop_tx,
                stop_fix: openings.stop_fix,
                app_written: BTreeSet::new(),
                health,
                ingest_diagnostics: None,
                setup: setup.clone(),
                status: Mutex::new(json!({})),
                known_graphs: Mutex::new(BTreeMap::new()),
                keys: Mutex::new(keys()),
                store: store.clone(),
                dirs: None,
                calls: calls.clone(),
            };
            return Ok(Kernel {
                router: Arc::new(router),
                feed_wakes: crate::feed::FeedWakes::default(),
                owner: None,
                client: None,
                control,
                stop_requests,
                graphs: Vec::new(),
                dirs: None,
            });
        }

        let mut formats: BTreeSet<(String, u64)> = openings
            .graphs
            .iter()
            .filter_map(|spec| spec.format.as_ref())
            .chain(openings.format.as_ref())
            .map(|format| (format.identity.clone(), format.version))
            .collect();
        // An app made of directories saves their graphs in cardo's format.
        if formats.is_empty() && !openings.dirs.is_empty() {
            formats.insert((DIR_FORMAT.into(), 1));
        }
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
            crate::dir::ledger::Ledgers::new(open.clone(), openings.ledger_sources.clone())
                .map_err(|e| {
                    Failure::new(
                        "ledger_start_failed",
                        e.to_string(),
                        "check local socket permissions",
                    )
                })?,
        );
        dirs.own_requirements = openings.own_requirements.take();
        let dirs = Arc::new(dirs);
        if formats.len() > 1 {
            return Err(Failure::new(
                "format_conflict",
                format!("the graphs of one owner name {} formats", formats.len()),
                "give every graph of one owner the same format, or serve them on separate owners",
            ));
        }
        let mut adapter = CoreAdapter::<R>::new(
            {
                let rules = openings.rules.clone();
                move || rules()
            },
            {
                let decode = openings.decode.clone();
                move |wire| decode(wire)
            },
            openings.limits.worker_call,
        )
        .with_sourced_app_edits(openings.app_edits)
        .with_clock(openings.clock.clone())
        .with_batch_seconds(openings.limits.batch_seconds)
        .with_batch_cache(openings.limits.batch_cache);
        if let Some((identity, version)) = formats.into_iter().next() {
            adapter = adapter.with_format(Format::new(&identity, version));
        }
        for binding in openings.bindings {
            adapter
                .bind(binding.into_binding_with_context(store.clone(), openings.jobs.clone()))
                .map_err(|failure| {
                    Failure::new(
                        &failure.code,
                        format!("two handlers for {}", failure.message),
                        "bind one handler per operation",
                    )
                })?;
        }
        calls.connect(adapter.announcer());
        let long_client = Arc::new(OnceLock::new());
        for long in &openings.long {
            adapter.call_worker(
                long.declaration.name.clone(),
                long.worker(
                    calls.clone(),
                    long_client.clone(),
                    openings.limits.long_calls,
                ),
            );
        }
        adapter.graphs_directory(setup.graphs.clone());
        adapter.worker_source(dirs.source());
        adapter.graph_validator(dirs.rules(openings.limits.worker_call));
        adapter.registry_changed(dirs.rules_changed());
        for (type_name, from_version, migrate) in openings.migrations {
            adapter.migration_step(
                &type_name,
                from_version,
                Arc::new(move |payload| {
                    migrate(payload).map_err(|e| DispatchFailure {
                        code: e.code,
                        message: e.message,
                        details: json!({"fix": e.fix}),
                    })
                }),
            );
        }
        adapter.ledger_sources(openings.ledger_sources.clone());
        if let Some(store) = &store {
            adapter.subscriptions(store.subscriptions().clone());
        }
        for compose in openings.compose {
            compose(&mut adapter);
        }
        let mut feed_workers = BTreeMap::new();
        let mut feed_bindings = BTreeSet::new();
        for feed in &openings.feeds {
            if feed.binding.is_empty()
                || feed.interval.is_zero()
                || feed.interval.as_millis() > u64::MAX as u128
                || !openings
                    .graphs
                    .iter()
                    .any(|graph| graph.graph == feed.graph)
                || !feed_bindings.insert((feed.graph.clone(), feed.binding.clone()))
            {
                return Err(Failure::new(
                    "feed_invalid",
                    "a feed needs a declared graph, unique binding and positive interval",
                    "declare the feed graph, give each binding a distinct name and set a positive interval",
                ));
            }
            let provider = openings
                .providers
                .iter()
                .find(|provider| {
                    provider["operations"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|op| op["name"] == feed.operation && op["kind"] == "ingest")
                })
                .and_then(|provider| provider["provider"].as_str())
                .ok_or_else(|| {
                    Failure::new(
                        "feed_operation_missing",
                        "a feed operation is not declared as ingest",
                        "declare the ingest operation in the feed worker's provider",
                    )
                })?;
            if let Some(previous) = feed_workers.insert(provider.to_owned(), feed.worker.clone()) {
                if !Arc::ptr_eq(&previous, &feed.worker) {
                    return Err(Failure::new(
                        "feed_worker_conflict",
                        "feeds in one provider named different worker factories",
                        "share one worker factory with Arc::clone across the provider's feeds",
                    ));
                }
            } else {
                let factory = feed.worker.clone();
                adapter.in_process_worker(provider, move || factory());
            }
        }
        adapter.derived_directories(&openings.dirs);
        let ingest_diagnostics = adapter.ingest_diagnostics();
        let feed_waker = adapter.ingest_waker();
        let announcer = adapter.announcer();
        let owner = RuntimeOwner::start_with_keys(
            adapter,
            openings.executor.unwrap_or_else(|| Arc::new(NoWork)),
            Box::new(Idle),
            openings.limits.runtime(),
            keys(),
        );
        let client = owner.client(ClientRole::Tui);
        let _ = long_client.set(client.clone());
        let fail = |owner: RuntimeOwner, failure: Failure| {
            let _ = owner.join();
            Err(failure)
        };
        for declarations in openings.providers {
            let provider = declarations["provider"].as_str().unwrap_or("?").to_string();
            if let Err(failed) = send(&client, "registry.enable", declarations) {
                return fail(
                    owner,
                    failed.into_failure(
                        &format!("provider {provider} did not enable"),
                        "fix the declarations the refusal names",
                    ),
                );
            }
        }
        let mut graphs = Vec::new();
        for spec in &openings.graphs {
            let path = spec.path(&setup.graphs);
            if spec.existing && !path.exists() {
                return fail(
                    owner,
                    Failure::new(
                        "graph_missing",
                        format!(
                            "graph {} requires the saved file at {}",
                            spec.graph,
                            path.display()
                        ),
                        format!(
                            "restore the saved graph to {}, then start again",
                            path.display()
                        ),
                    ),
                );
            }
            let mut open = json!({"document_id": spec.graph});
            open["durability"] = match spec.durability {
                Durability::PerCommit => json!({"mode": "per_commit", "path": path}),
                Durability::ExplicitSave => json!({"mode": "explicit_save", "path": path}),
                Durability::None => json!({"mode": "none"}),
            };
            if let Some(history) = &spec.history {
                open["history"] = history.clone();
            }
            if spec.rebuildable {
                open["rebuildable"] = json!(true);
                open["ingest_only"] = json!(spec.ingest_only);
            }
            let restore = !matches!(spec.durability, Durability::None) && path.exists();
            // A new graph's initial document is opened as a file would be,
            // from a scratch copy that is removed once the graph is open.
            let mut scratch = None;
            if restore {
                open["source"] = json!(path);
            } else if let Some(initial) = &spec.initial {
                let file = setup.graphs.join(format!(".{}.initial.json", spec.graph));
                let written = std::fs::create_dir_all(&setup.graphs)
                    .and_then(|()| std::fs::write(&file, initial.to_string()));
                if let Err(error) = written {
                    return fail(
                        owner,
                        Failure::new(
                            "graph_open",
                            format!(
                                "graph {}: its initial document could not be staged at {}: {error}",
                                spec.graph,
                                file.display()
                            ),
                            format!("make {} writable, then start again", setup.graphs.display()),
                        ),
                    );
                }
                open["source"] = json!(file);
                scratch = Some(file);
            }
            let opened = send(&client, "document.open", open);
            if let Some(file) = &scratch {
                let _ = std::fs::remove_file(file);
            }
            if let Err(failed) = opened {
                let fix = if scratch.is_some() {
                    "fix the initial document the app gives this graph".into()
                } else if restore {
                    format!(
                        "repair or move aside the saved graph at {}, then start again",
                        path.display()
                    )
                } else {
                    "fix the graph's open spec the refusal names".into()
                };
                return fail(
                    owner,
                    failed.into_failure(&format!("graph {} did not open", spec.graph), &fix),
                );
            }
            graphs.push(spec.graph.clone());
        }
        for feed in &openings.feeds {
            if let Err(failed) = send(
                &client,
                "ingest.attach",
                json!({
                    "document_id":feed.graph, "binding":feed.binding, "operation":feed.operation,
                    "config":feed.config, "interval_ms":feed.interval.as_millis() as u64,
                }),
            ) {
                return fail(
                    owner,
                    failed.into_failure(
                        "a named feed did not attach",
                        "fix the feed's operation, graph or config using the refusal details",
                    ),
                );
            }
        }
        if let Some(map) = &openings.current
            && let Err(failure) = check_current(&client, map, &graphs)
        {
            return fail(owner, failure);
        }
        // An unfenced handler may not shadow an operation the owner answers.
        if !unfenced.is_empty() {
            let discovery = match send(&client, "registry.discover", json!({})) {
                Ok(discovery) => discovery,
                Err(failed) => {
                    return fail(
                        owner,
                        failed.into_failure("discovery did not answer", "report this to cardo"),
                    );
                }
            };
            let taken: BTreeSet<&str> = discovery["operations"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|op| op["name"].as_str())
                .collect();
            if let Some(clash) = unfenced
                .iter()
                .find(|u| taken.contains(u.declaration.name.as_str()))
            {
                return fail(
                    owner,
                    Failure::new(
                        "duplicate_operation",
                        format!(
                            "{} is both an unfenced handler and an operation the owner answers",
                            clash.declaration.name
                        ),
                        "give the operation one handler",
                    ),
                );
            }
        }
        dirs.host_operations(
            kernel_operations()
                .into_iter()
                .map(|op| op.name)
                .chain(unfenced.iter().map(|u| u.declaration.name.clone())),
        );
        if let Err(failure) = dirs.load_build(&client, &openings.dirs) {
            dirs.stop_all();
            return fail(owner, failure);
        }
        dirs.load_remembered(&client);
        // From here every loaded directory follows the reload contract.
        dirs.watch(client.clone(), Some(announcer));
        let owner_name = openings
            .owner_name
            .clone()
            .unwrap_or_else(|| setup.owner.clone());
        let router = AppRouter {
            caller: openings.caller,
            owners: Owners::One {
                name: owner_name,
                client: client.clone(),
                ledger: openings.ledger_sources,
                current: openings.current,
            },
            unfenced,
            stop: stop_tx,
            stop_fix: openings.stop_fix,
            app_written: openings
                .graphs
                .iter()
                .filter(|g| g.app_written)
                .map(|g| g.graph.clone())
                .collect(),
            health,
            ingest_diagnostics: Some(ingest_diagnostics),
            setup,
            status: Mutex::new(json!({})),
            known_graphs: Mutex::new(BTreeMap::new()),
            keys: Mutex::new(keys()),
            store: store.clone(),
            dirs: Some(dirs.clone()),
            calls: calls.clone(),
        };
        Ok(Kernel {
            router: Arc::new(router),
            feed_wakes: crate::feed::FeedWakes::start(openings.feeds, feed_waker),
            owner: Some(owner),
            client: Some(client),
            control,
            stop_requests,
            graphs,
            dirs: Some(dirs),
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

    /// The graphs open now: those the app opened at start, then those its
    /// directories opened.
    pub fn graphs(&self) -> Vec<String> {
        let mut graphs = self.graphs.clone();
        if let Some(dirs) = &self.dirs {
            graphs.extend(dirs.graphs());
        }
        graphs
    }

    /// Directory reloads are logged to `log` from now on (`App` passes the
    /// kernel log); before, and for an embedder that never calls this, to
    /// stderr.
    pub fn log_dirs(&self, log: crate::log::Logger) {
        if let Some(dirs) = &self.dirs {
            dirs.log_to(log);
        }
    }

    /// The directories loaded now (design §3.8, the record's `dirs`).
    pub fn dirs(&self) -> Vec<crate::record::Dir> {
        self.dirs.as_ref().map(|d| d.records()).unwrap_or_default()
    }

    /// Called with the loaded directories after each `load` and `unload`,
    /// so the embedder can rewrite the registry record (`App` does).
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

    /// Members merged into `kernel.status`'s answer (the record, for an
    /// `App`).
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
        let server = wire3::bind_routed(Shared(self.router.clone()), socket).map_err(|error| {
            Failure::new(
                "bind_failed",
                format!("bind {}: {error}", socket.display()),
                "check the socket's directory exists and its path is under 104 bytes",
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

    /// Stops the owner and joins it. Stop the wire first.
    pub fn shutdown(self) -> Result<(), Failure> {
        let Kernel {
            feed_wakes,
            owner,
            router,
            dirs,
            ..
        } = self;
        drop(feed_wakes);
        router.calls.close(None);
        // Directory programs stop before the owner (§9.1); handler
        // processes are the owner's workers and stop with it.
        if let Some(dirs) = &dirs {
            dirs.stop_all();
        }
        let owned = match owner {
            Some(owner) => owner.join().map(drop).map_err(|failure| {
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
    stop: wire::WireStop,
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
                "read the kernel log, then start the app again",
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
/// (design §6.1, `activation_refused`, rule `undescribed_argument`). The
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
        failed.into_failure("discovery did not answer", "report this to cardo")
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
                        "{name} is mapped to graph {graph:?}, which the app does not open at start"
                    ),
                    format!("open {graph} with .graph, or map {name} to a graph the app opens"),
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
    app_written: BTreeSet<String>,
    health: Health,
    ingest_diagnostics: Option<cardo_runtime::ingest::Diagnostics>,
    setup: Setup,
    status: Mutex<Value>,
    known_graphs: Mutex<BTreeMap<String, u64>>,
    /// Unfenced calls' idempotency keys (keys.rs's table).
    keys: Mutex<Keys>,
    store: Option<cardo_store::Store>,
    dirs: Option<Arc<Dirs>>,
    calls: crate::calls::Calls,
}

const KERNEL_PROVIDER: &str = "kernel";
/// The saved-graph format of an app made only of directories.
const DIR_FORMAT: &str = "cardo";

fn kernel_operations() -> Vec<OperationDeclaration> {
    let empty = json!({"kind": "object", "fields": {}});
    let load = json!({"kind": "object", "required": ["path"], "fields": {"path": {"kind": "string",
        "description": "The directory's absolute path on the kernel's filesystem."}}});
    let unload = json!({"kind": "object", "required": ["name"], "fields": {"name": {"kind": "string",
        "description": "The loaded directory's name, its app.json name."}}});
    let reload = json!({"kind": "object", "fields": {"name": {"kind": "string",
        "description": "One loaded directory's name; every loaded directory when left out."}}});
    let mut operations: Vec<OperationDeclaration> = [
        ("call.list", empty.clone(), "list the independent calls running"),
        ("call.cancel", json!({"kind":"object","required":["call"],"fields":{"call":{"kind":"string","description":"The running call id."}}}), "cancel a running independent call and wait for its worker to exit"),
        (
            "kernel.load",
            load,
            "load a directory of types, handlers, programs and guides into this app, and load it again at every start",
        ),
        (
            "kernel.unload",
            unload,
            "stop loading a directory: its calls finish, its programs stop, its operations leave discovery and its graphs close, saved",
        ),
        (
            "kernel.reload",
            reload,
            "apply what changed in the loaded directories now, as the watcher does: changed declarations, handlers and guides by one registry reload, changed programs by restarting them; nothing changed is a no-op that says so",
        ),
    ]
    .into_iter()
    .map(|(name, input, description)| {
        serde_json::from_value(json!({"name": name, "input": input, "output": {"kind": "json"},
            "fences": "none", "effect": if name == "call.list" { "read" } else { "write" }, "description": description}))
        .expect("a kernel operation declaration")
    })
    .collect();
    operations.extend(
        [
            (
                "kernel.status",
                "read",
                "this kernel's record, generation, directories, graphs and services",
            ),
            (
                "kernel.health",
                "read",
                "each service's state, the programs and feeds, and handler panics",
            ),
            (
                "kernel.stop",
                "write",
                "shut down in order; answers before the wire closes",
            ),
        ]
        .into_iter()
        .map(|(name, effect, description)| {
            serde_json::from_value(
                json!({"name": name, "input": empty, "output": {"kind": "json"},
            "fences": "none", "effect": effect, "description": description}),
            )
            .expect("a kernel operation declaration")
        }),
    );
    operations
}

impl AppRouter {
    fn unfenced(&self, name: &str) -> Option<&Unfenced> {
        self.unfenced.iter().find(|u| u.declaration.name == name)
    }

    fn default_client(&self) -> Option<KernelClient> {
        match &self.owners {
            Owners::One { client, .. } => Some(client.clone()),
            Owners::Routed(router) => {
                let name = router.default()?;
                router.select(&name, None, ConnectionId::HOST).ok()
            }
        }
    }

    fn status(&self) -> Value {
        let mut status = json!({
            "mount": self.setup.mount,
            "pid": std::process::id(),
            "protocol": {"major": wire3::PROTOCOL.0, "minor": wire3::PROTOCOL.1},
            "owners": self.list().into_iter().map(|o| o.name).collect::<Vec<_>>(),
            "dirs": self.dirs.as_ref().map_or(json!([]), |d| d.status()["loaded"].clone()),
            "dirs_failed": self.dirs.as_ref().map_or(json!([]), |d| d.status()["failed"].clone()),
            "changes": self.dirs.as_ref().map_or(json!({"hot": null, "warm": null}), |d| d.status()["changes"].clone()),
            "services": self.health.services(),
            "stop": self.stop_fix.as_ref().map_or(json!({"supported":true}),
                |fix| json!({"supported":false,"fix":fix})),
            "graphs": self.default_client().and_then(|c| c.inspect_discovery().ok().flatten())
                .map(|d| d["graphs"].as_array().into_iter().flatten().filter_map(Value::as_str)
                    .map(|g| json!({"graph":g,"app_written":self.app_written.contains(g)})).collect::<Vec<_>>())
                .unwrap_or_default(),
        });
        if let Some(client) = self.default_client() {
            status["incarnation"] = json!(client.host_incarnation());
            if let Ok(Some(discovery)) = client.inspect_discovery() {
                status["generation"] = discovery["generation"].clone();
            }
        }
        let mut unavailable = BTreeMap::<String, u64>::new();
        for owner in self.list().into_iter().filter(|owner| owner.started) {
            if let Ok(client) = self.select(&owner.name, None, ConnectionId::HOST)
                && let Ok(Some(metadata)) = client.inspect_discovery()
                && let Some(counts) = metadata["unavailable"].as_object()
            {
                for (type_name, count) in counts {
                    *unavailable.entry(type_name.clone()).or_default() +=
                        count.as_u64().unwrap_or(0);
                }
            }
        }
        status["unavailable"] = json!(unavailable);
        status["feeds"] = self.health()["feeds"].clone();
        if let Value::Object(extra) = &*self
            .status
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
        {
            for (key, value) in extra {
                status[key] = value.clone();
            }
        }
        if let (Some(dirs), Some(record)) = (&self.dirs, status.get_mut("record"))
            && record.is_object()
        {
            record["dirs"] = json!(dirs.records());
        }
        // The cold level's last change is this incarnation's start (§3.6).
        status["changes"]["cold"] = json!({"at": status["record"]["started_at"],
            "outcome": "started", "incarnation": status["incarnation"], "violations": []});
        status
    }

    fn health(&self) -> Value {
        let services = self.health.services();
        let mut feeds = self
            .default_client()
            .and_then(|client| send(&client, "ingest.status", json!({})).ok())
            .map_or(json!([]), |status| status["bindings"].clone());
        if let Some(diagnostics) = &self.ingest_diagnostics {
            diagnostics.enrich(&mut feeds);
        }
        let ok = services
            .iter()
            .all(|s| s.state != crate::service::ServiceState::Failed);
        json!({
            "ok": ok,
            "services": services,
            "programs": self.dirs.as_ref().map(|d| d.programs()).unwrap_or_default(),
            "feeds": feeds,
            "handler_panics": cardo_runtime::guard::panics(),
        })
    }
}

impl AppRouter {
    /// One unfenced call, under its declared idempotency key when it has
    /// one: a done key answers its stored result, a refusal releases the
    /// key, and a panic keeps it uncertain, since an unfenced handler's
    /// effect is unknown (design §9.1, r18).
    fn call_unfenced(
        &self,
        unfenced: &Unfenced,
        args: &Value,
        caller: Option<&Value>,
    ) -> Result<Value, wire::Refusal> {
        let name = unfenced.declaration.name.as_str();
        let key = unfenced
            .declaration
            .idempotency
            .as_ref()
            .and_then(|declared| {
                Some(IdempotencyKey {
                    scope: name.to_string(),
                    key: args.get(&declared.field)?.as_str()?.to_owned(),
                    horizon: Duration::from_secs(declared.horizon_s),
                })
            });
        let command = uuid::Uuid::new_v4();
        if let Some(key) = &key {
            let keyed = |code: &str, message: &str, fix: &str| wire::Refusal {
                code: code.into(),
                message: message.into(),
                details: json!({"operation": key.scope, "key": key.key, "violations": [{
                    "path": "", "rule": code, "message": message, "fix": fix}]}),
            };
            match self.keys().claim(key, command, Instant::now()) {
                Claim::Perform => {}
                Claim::Done(CommandOutcome::Succeeded { value }) => return Ok(value),
                Claim::Done(_) => {}
                Claim::InFlight => {
                    return Err(keyed(
                        "idempotency_in_flight",
                        "a live call holds this idempotency key",
                        "wait for that call to answer, then repeat",
                    ));
                }
                Claim::Uncertain => {
                    return Err(keyed(
                        "idempotency_uncertain",
                        "this idempotency key's call has an unknown outcome",
                        "read back what the call would have changed before deciding to call again with a new key",
                    ));
                }
            }
        }
        let client = self.default_client();
        cardo_store::managed::begin_call();
        let call_store = self.store.as_ref().map(cardo_store::Store::for_call);
        let (answer, outcome) = match guard::guarded(name, || {
            let registry = client
                .as_ref()
                .map(KernelClient::inspect_registry)
                .transpose()
                .map_err(|failure| wire::Refusal {
                    code: failure.code,
                    message: failure.message,
                    details: failure.details,
                })?
                .flatten();
            let call = Call {
                caller,
                args,
                client: client.as_ref(),
                store: call_store.as_ref(),
                registry,
            };
            (unfenced.handler)(&call).map_err(|failure| failure_refusal(&failure, ""))
        }) {
            Ok(Ok(value)) => (Ok(value.clone()), CommandOutcome::Succeeded { value }),
            Ok(Err(mut refusal)) => {
                if cardo_store::managed::call_wrote() {
                    refusal.details["effect"] = json!("unknown");
                }
                (
                    Err(refusal.clone()),
                    CommandOutcome::Refused { failure: refusal },
                )
            }
            Err(panic) => {
                let refusal = panic.refusal(name, Effect::Unknown);
                (
                    Err(refusal.clone()),
                    CommandOutcome::Uncertain { failure: refusal },
                )
            }
        };
        if let Some(key) = &key {
            self.keys().settle(key, command, &outcome, Instant::now());
        }
        answer
    }

    /// `kernel.load` and `kernel.unload` (design §3.8).
    fn directory(&self, name: &str, args: &Value) -> Result<Value, wire::Refusal> {
        let (Some(dirs), Owners::One { client, .. }) = (&self.dirs, &self.owners) else {
            return Err(failure_refusal(
                &Failure::new(
                    "load_unsupported",
                    "an app with an owner router does not load directories",
                    "load the directory into an app with one owner",
                ),
                "",
            ));
        };
        let kernel = wire::Refusal {
            code: "invalid_input".into(),
            message: format!("{name} takes one string argument"),
            details: json!({}),
        };
        let answer = if name == "kernel.load" {
            let Some(path) = args["path"].as_str() else {
                return Err(kernel);
            };
            dirs.load_at_run_time(client, std::path::Path::new(path))
        } else if name == "kernel.reload" {
            dirs.reload(client, args["name"].as_str())
        } else {
            let Some(dir) = args["name"].as_str() else {
                return Err(kernel);
            };
            dirs.unload(client, dir)
        };
        answer.map_err(crate::dir::Refused::into_wire)
    }

    fn keys(&self) -> std::sync::MutexGuard<'_, Keys> {
        self.keys
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }
}

impl OwnerRouter for AppRouter {
    fn list(&self) -> Vec<OwnerInfo> {
        match &self.owners {
            Owners::One { name, .. } => vec![OwnerInfo {
                name: name.clone(),
                started: true,
                attached: None,
            }],
            Owners::Routed(router) => router.list(),
        }
    }

    fn select(
        &self,
        name: &str,
        label: Option<&str>,
        conn: ConnectionId,
    ) -> Result<KernelClient, wire::Refusal> {
        let client = match &self.owners {
            Owners::One {
                name: own, client, ..
            } if own == name => Ok(client.clone()),
            Owners::One { name: own, .. } => Err(wire::Refusal {
                code: "owner_unknown".into(),
                message: format!("unknown owner {name}"),
                details: json!({"owners": [own]}),
            }),
            Owners::Routed(router) => router.select(name, label, conn),
        }?;
        let mut known = self.known_graphs.lock().unwrap_or_else(|p| p.into_inner());
        if known.get(name) != Some(&client.host_incarnation()) {
            if let Ok(Some(discovery)) = client.inspect_discovery()
                && let Some(directory) = discovery["graphs_directory"].as_str()
            {
                crate::graph_layout::remember(
                    self.setup.graphs.parent().unwrap_or(&self.setup.graphs),
                    matches!(&self.owners, Owners::One { .. }),
                    name,
                    Path::new(directory),
                )
                .map_err(|e| DispatchFailure {
                    code: "graph_layout_write_failed".into(),
                    message: e.to_string(),
                    details: json!({"fix":"make the instance state directory writable"}),
                })?;
            }
            known.insert(name.into(), client.host_incarnation());
        }
        Ok(client)
    }

    fn release(&self, conn: ConnectionId) {
        if let Owners::Routed(router) = &self.owners {
            router.release(conn);
        }
    }

    fn default(&self) -> Option<String> {
        match &self.owners {
            Owners::One { name, .. } => Some(name.clone()),
            Owners::Routed(router) => router.default(),
        }
    }

    fn provider_name(&self) -> &str {
        KERNEL_PROVIDER
    }

    fn host_operations(&self) -> Vec<OperationDeclaration> {
        let mut operations = kernel_operations();
        operations.extend(self.unfenced.iter().map(|u| u.declaration.clone()));
        if let Owners::Routed(router) = &self.owners {
            operations.extend(router.host_operations());
        }
        operations
    }

    fn host_provider(&self, name: &str) -> String {
        if name.starts_with("kernel.") || name.starts_with("call.") {
            return KERNEL_PROVIDER.into();
        }
        if let Some(unfenced) = self.unfenced(name) {
            return unfenced.provider.clone();
        }
        match &self.owners {
            Owners::Routed(router) => router.host_provider(name),
            Owners::One { .. } => KERNEL_PROVIDER.into(),
        }
    }

    fn host_op(
        &self,
        conn: ConnectionId,
        name: &str,
        args: &Value,
    ) -> Result<Value, wire::Refusal> {
        self.host_op_with_caller(conn, name, args, None)
    }

    fn caller(&self, request: &wire3::CallerRequest<'_>) -> Option<Value> {
        self.caller.as_ref().map_or_else(
            || request.envelope.get("caller").cloned(),
            |admit| admit(request),
        )
    }

    fn host_op_with_caller(
        &self,
        conn: ConnectionId,
        name: &str,
        args: &Value,
        caller: Option<&Value>,
    ) -> Result<Value, wire::Refusal> {
        match name {
            "call.list" => return Ok(self.calls.list()),
            "call.cancel" => return self.calls.cancel(args["call"].as_str().unwrap_or("")),
            "kernel.status" => return Ok(self.status()),
            "kernel.health" => return Ok(self.health()),
            "kernel.stop" => {
                return match &self.stop_fix {
                    Some(fix) => Err(Failure::new(
                        "stop_unsupported",
                        "this kernel cannot be stopped over the wire",
                        fix,
                    )
                    .refusal("")),
                    None => Ok(json!({"stopping": true})),
                };
            }
            "kernel.load" | "kernel.unload" | "kernel.reload" => {
                return self.directory(name, args);
            }
            _ => {}
        }
        if let Some(unfenced) = self.unfenced(name) {
            if let Err(violations) = unfenced.declaration.input.check(args, "input") {
                let violations: Vec<Value> = violations
                    .iter()
                    .map(|v| json!({"path": v.path, "rule": v.rule, "message": v.message,
                        "fix": v.fix.clone().unwrap_or_else(|| json!(
                            "send input that matches the operation's input schema in registry.discover"))}))
                    .collect();
                return Err(wire::Refusal {
                    code: "invalid_input".into(),
                    message: format!("{name}'s input does not match its schema"),
                    details: json!({"violations": violations}),
                });
            }
            return self.call_unfenced(unfenced, args, caller);
        }
        match &self.owners {
            Owners::Routed(router) => router.host_op_with_caller(conn, name, args, caller),
            Owners::One { .. } => Err(wire::Refusal {
                code: "unknown_operation".into(),
                message: name.into(),
                details: json!({}),
            }),
        }
    }

    fn host_answered(&self, conn: ConnectionId, name: &str) {
        if name == "kernel.stop" && self.stop_fix.is_none() {
            self.calls.close(None);
            let _ = self.stop.send("kernel.stop".into());
        } else if let Owners::Routed(router) = &self.owners {
            router.host_answered(conn, name);
        }
    }

    fn selection_required(&self) -> Option<Value> {
        match &self.owners {
            Owners::Routed(router) => router.selection_required(),
            Owners::One { .. } => None,
        }
    }

    fn graph_metadata(&self, owner: &str) -> Value {
        let mut metadata = match &self.owners {
            Owners::Routed(router) => router.graph_metadata(owner),
            Owners::One { .. } => json!({}),
        };
        for graph in &self.app_written {
            metadata[graph] = json!({"app_written":true});
        }
        metadata
    }
    fn admit_graph_write(&self, owner: &str, graph: &str) -> Result<(), wire::Refusal> {
        if self.app_written.contains(graph) {
            return Err(Failure::new(
                "graph_read_only",
                format!("{graph} is app-written"),
                "the app writes this graph itself; use its declared app operations",
            )
            .refusal("graph"));
        }
        match &self.owners {
            Owners::Routed(router) => router.admit_graph_write(owner, graph),
            Owners::One { .. } => Ok(()),
        }
    }
    fn current_graph(&self, name: &str) -> Option<Current> {
        match &self.owners {
            Owners::Routed(router) => router.current_graph(name),
            Owners::One { current, .. } => current.clone(),
        }
    }

    fn ledger_sources(&self, name: &str) -> LedgerSources {
        match &self.owners {
            Owners::Routed(router) => router.ledger_sources(name),
            Owners::One { ledger, .. } => ledger.clone(),
        }
    }
}

/// A refusal on the wire from a [`Failure`], with its fix as the one
/// violation's fix (§6.2).
fn failure_refusal(failure: &Failure, path: &str) -> wire::Refusal {
    failure.refusal(path)
}

/// The router as `wire3::bind_routed` takes it, shared with the kernel.
struct Shared(Arc<AppRouter>);

impl OwnerRouter for Shared {
    fn list(&self) -> Vec<OwnerInfo> {
        self.0.list()
    }
    fn select(
        &self,
        name: &str,
        label: Option<&str>,
        conn: ConnectionId,
    ) -> Result<KernelClient, wire::Refusal> {
        self.0.select(name, label, conn)
    }
    fn release(&self, conn: ConnectionId) {
        self.0.release(conn)
    }
    fn default(&self) -> Option<String> {
        OwnerRouter::default(&*self.0)
    }
    fn provider_name(&self) -> &str {
        KERNEL_PROVIDER
    }
    fn host_operations(&self) -> Vec<OperationDeclaration> {
        self.0.host_operations()
    }
    fn host_provider(&self, name: &str) -> String {
        self.0.host_provider(name)
    }
    fn caller(&self, request: &wire3::CallerRequest<'_>) -> Option<Value> {
        self.0.caller(request)
    }
    fn host_op_with_caller(
        &self,
        conn: ConnectionId,
        name: &str,
        args: &Value,
        caller: Option<&Value>,
    ) -> Result<Value, wire::Refusal> {
        self.0.host_op_with_caller(conn, name, args, caller)
    }
    fn host_op(
        &self,
        conn: ConnectionId,
        name: &str,
        args: &Value,
    ) -> Result<Value, wire::Refusal> {
        self.0.host_op(conn, name, args)
    }
    fn host_answered(&self, conn: ConnectionId, name: &str) {
        self.0.host_answered(conn, name)
    }
    fn selection_required(&self) -> Option<Value> {
        self.0.selection_required()
    }
    fn graph_metadata(&self, owner: &str) -> Value {
        self.0.graph_metadata(owner)
    }
    fn admit_graph_write(&self, owner: &str, graph: &str) -> Result<(), wire::Refusal> {
        self.0.admit_graph_write(owner, graph)
    }
    fn current_graph(&self, name: &str) -> Option<Current> {
        self.0.current_graph(name)
    }
    fn ledger_sources(&self, name: &str) -> LedgerSources {
        OwnerRouter::ledger_sources(&*self.0, name)
    }
}
