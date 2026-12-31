//! What a product declares and configures before a kernel starts
//! (`docs/cardo-lattice-v1.md` §9.2).

use super::*;

/// An unfenced Rust handler: no graph, no fence, answered on the calling
/// connection's thread, never on the owner. It may block; each connection
/// runs its own calls one at a time and connections run side by side. It
/// can't be cancelled and isn't told when its caller disconnects: a handler
/// that must stop or clean up then is a [`Long`](crate::Long).
#[derive(Clone)]
pub struct Unfenced {
    pub(crate) declaration: OperationDeclaration,
    pub(crate) provider: String,
    pub(crate) handler: Arc<dyn Fn(&Call) -> Result<Value, Failure> + Send + Sync>,
}

/// One call of an [`Unfenced`] handler.
pub struct Call<'a> {
    /// Who is calling, as the kernel admitted it.
    pub caller: Option<&'a Value>,
    /// The arguments, checked against the input schema.
    pub args: &'a Value,
    /// The in-process client of the owner the request names, or of the default
    /// owner; `None` when there is neither.
    pub client: Option<&'a KernelClient>,
    /// The managed store; `None` when the kernel started without one.
    pub store: Option<&'a cardo_store::Store>,
    /// The kernel's registry as it was when this call began. A kernel started
    /// by this crate always gives one, with or without a default owner.
    pub registry: Option<Arc<cardo_core::RegistrySnapshot>>,
}

impl Unfenced {
    /// `declaration`'s provider is the part of its name before the first `.`;
    /// its fences are forced to `none`.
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
    /// An operation on a graph.
    Graph(GraphHandler<R>),
    /// An operation with no graph.
    Unfenced(Unfenced),
    /// An independent call with its own deadline.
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

/// How a graph is kept on disk (`docs/cardo-wire-v3.md` §8).
#[derive(Clone, Debug)]
pub enum Durability {
    /// Every commit is written before it is acknowledged.
    PerCommit,
    /// Written on `graph.save`.
    ExplicitSave,
    /// Never written or restored. The graph must be rebuildable, and opens
    /// empty or with its initial content.
    None,
}

/// A graph the app opens at start. Its file is
/// `<root>/state/<app>/<instance>/graphs/<graph>.doms.json`, or the file
/// named by [`GraphSpec::at`], restored when it exists. The format names
/// the saved file's identity: a file saved in another format refuses
/// `format_unsupported`, and one that is not a saved graph `codec_invalid`.
#[derive(Clone, Debug)]
pub struct GraphSpec {
    /// The graph's name.
    pub graph: String,
    /// The saved file's format.
    pub format: Option<Format>,
    /// When commits reach the disk.
    pub durability: Durability,
    /// The undo history policy, as `graph.open` takes it.
    pub history: Option<Value>,
    /// Whether the graph is a projection that can be built again.
    pub rebuildable: bool,
    /// Whether only ingest may write it; needs `rebuildable`.
    pub ingest_only: bool,
    /// Whether wire clients are refused writes.
    pub app_written: bool,
    /// Whether a missing file refuses the start.
    pub existing: bool,
    /// The file set with [`GraphSpec::at`].
    pub file: Option<PathBuf>,
    /// The content set with [`GraphSpec::initial`].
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

    /// Sets when commits reach the disk.
    pub fn durability(mut self, durability: Durability) -> GraphSpec {
        self.durability = durability;
        self
    }

    /// The graph's history policy, as `graph.open` takes it.
    pub fn history(mut self, history: Value) -> GraphSpec {
        self.history = Some(history);
        self
    }

    /// Marks the graph as a projection that can be built again. With
    /// `ingest_only`, only its ingest bindings may write it.
    pub fn rebuildable(mut self, ingest_only: bool) -> GraphSpec {
        self.rebuildable = true;
        self.ingest_only = ingest_only;
        self
    }

    /// Only in-process code writes this graph; wire clients may read it.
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

/// A pure payload rewrite for a changed type (§3.9), applied during a reload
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
    pub(super) app_edits: bool,
    pub(crate) providers: Vec<Value>,
    pub(crate) feeds: Vec<crate::Feed>,
    pub(crate) bindings: Vec<GraphHandler<R>>,
    pub(crate) unfenced: Vec<Unfenced>,
    pub(crate) long: Vec<crate::Long>,
    pub(crate) graphs: Vec<GraphSpec>,
    pub(crate) dirs: Vec<PathBuf>,
    pub(crate) module_roots: crate::dir::ModuleRoots,
    pub(crate) shipped_only_modules: std::collections::BTreeSet<String>,
    pub(crate) module_watch_interval: Duration,
    pub(crate) own_dirs: Vec<PathBuf>,
    pub(crate) own_requirements: Option<PathBuf>,
    /// Where graph locks live; the user's shared directory when unset.
    pub(crate) graph_locks: Option<PathBuf>,
    /// Kernel variables a module's command bindings may name (§3.5.1).
    pub(crate) command_vars: std::collections::BTreeMap<String, String>,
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
    #[cfg(feature = "store")]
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
    /// Openings with nothing filled: core edits only.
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
    /// Openings with Rust rules, and the decoder for edits a worker proposes.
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
            module_roots: Default::default(),
            shipped_only_modules: Default::default(),
            module_watch_interval: crate::dir::DEFAULT_MODULE_WATCH_INTERVAL,
            own_dirs: Vec::new(),
            own_requirements: None,
            graph_locks: None,
            command_vars: Default::default(),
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
            #[cfg(feature = "store")]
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
            module_roots: self.module_roots,
            shipped_only_modules: self.shipped_only_modules,
            module_watch_interval: self.module_watch_interval,
            own_dirs: self.own_dirs,
            own_requirements: self.own_requirements,
            graph_locks: self.graph_locks,
            command_vars: self.command_vars,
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
            #[cfg(feature = "store")]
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

    /// One Rust handler. Give each operation one.
    pub fn handler(&mut self, handler: Handler<R>) {
        match handler {
            Handler::Graph(binding) => self.bindings.push(binding),
            Handler::Unfenced(unfenced) => self.unfenced.push(unfenced),
            Handler::Long(long) => self.long.push(long),
        }
    }

    /// A graph opened at start.
    pub fn graph(&mut self, spec: GraphSpec) {
        self.graphs.push(spec);
    }

    /// Keeps graph locks in `path` (see [`crate::App::private_graph_locks`]).
    pub fn graph_locks(&mut self, path: impl Into<PathBuf>) {
        self.graph_locks = Some(path.into());
    }

    /// See [`App::modules_dir`](crate::App::modules_dir).
    pub fn modules_dir(&mut self, path: impl Into<PathBuf>) {
        self.module_roots = crate::dir::ModuleRoots::Single(path.into());
    }

    /// A module loaded at every start (§3.8). A module that does not
    /// load refuses the start.
    pub fn module(&mut self, path: PathBuf) {
        self.dir(path);
    }

    /// The earlier name for [`Self::module`].
    pub fn dir(&mut self, path: PathBuf) {
        self.dirs.push(path);
    }

    /// Lists a module as the host kernel's own. This does not load it.
    pub fn own_module(&mut self, path: PathBuf) {
        self.own_dir(path);
    }

    /// The earlier name for [`Self::own_module`].
    pub fn own_dir(&mut self, path: PathBuf) {
        self.own_dirs.push(path);
    }

    /// The installer's requirements records for own modules (§3.7.1).
    pub fn own_requirements(&mut self, path: PathBuf) {
        self.own_requirements = Some(path);
    }

    /// A kernel variable every module's command bindings may name.
    pub fn command_var(&mut self, name: String, value: String) {
        self.command_vars.insert(name, value);
    }

    /// The interpreter modules' handler processes and programs start
    /// from. By default `<prefix>/lib/<binary>/runtime.json` beside the
    /// running binary (`docs/cardo-programs-v1.md` §3), or `CARDO_PYTHON` with
    /// `CARDO_PYTHON_PACKAGE` for a build tree.
    pub fn python(&mut self, pin: cardo_execution::interpreter::Pin) {
        self.python = Some(Python::Pin(pin));
    }

    /// Rewrites a stored payload from the version just before the type's
    /// declared one into the declared one (§3.9).
    pub fn migration(&mut self, type_name: &str, migration: Migration) {
        self.migrations.push((type_name.into(), None, migration));
    }

    /// Rewrites a stored payload from `from_version` to the next version.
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

    /// See [`App::derived`](crate::App::derived).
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

    /// See [`App::derived_with`](crate::App::derived_with).
    pub fn derived_with<D, P>(&mut self, domain: D, plan: P)
    where
        D: crate::derived::ExecutionDomain,
        P: crate::derived::Derivation<R, D>,
    {
        self.provider_json(crate::derived::declarations());
        let service =
            crate::derived::Derived::<R, D, crate::derived::LegacySchedule<R, D>>::with_plan(
                domain,
                plan,
                self.jobs.clone(),
                self.limits.worker_call,
            );
        self.compose(move |adapter| adapter.derived(service));
    }

    /// See [`App::executor`](crate::App::executor).
    pub fn executor(&mut self, executor: Arc<dyn WorkExecutor>) {
        self.executor = Some(executor);
    }

    /// Several owners behind the product's router (§5.4). Each owner then takes
    /// openings of its own, so graph handlers, graphs, feeds, compose, the
    /// format, the current map and the executor refuse the start here
    /// (`owners_exclusive`).
    pub fn owners<O: OwnerRouter + 'static>(
        &mut self,
        router: impl FnOnce(OwnerControl) -> O + Send + 'static,
    ) {
        self.owners = Some(Box::new(move |control| Box::new(router(control))));
    }

    /// Rust ledger sources (`docs/cardo-wire-v3.md` §13), declared in discovery and served.
    pub fn ledger_sources(&mut self, sources: LedgerSources) {
        self.ledger_sources = sources;
    }

    /// See [`App::clock`](crate::App::clock).
    pub fn clock(&mut self, clock: Clock) {
        self.clock = clock;
    }

    /// See [`App::limits`](crate::App::limits).
    pub fn limits(&mut self, limits: Limits) {
        self.limits = limits;
    }

    /// The single owner's name on the wire; the app's name by default.
    pub fn owner_name(&mut self, name: &str) {
        self.owner_name = Some(name.into());
    }

    /// See [`App::caller`](crate::App::caller).
    pub fn caller(
        &mut self,
        admit: impl Fn(&wire3::CallerRequest<'_>) -> Option<Value> + Send + Sync + 'static,
    ) {
        self.caller = Some(Arc::new(admit));
    }

    /// Writes at current (§9.2): `map(op, requested_graph)` names the graph a
    /// graph operation declared `fences: none` commits on when the caller
    /// sends no fence. Its handler still reads a view and returns edits; cardo
    /// stages them against the graph as it is, last writer wins. A client
    /// never asks for this itself: a `"current"` sent over the wire is
    /// refused. A mapped operation must be declared `fences: none` and name a
    /// graph the app opens at start, or the start refuses.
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
    #[cfg(feature = "store")]
    pub fn store(&mut self, migrations: cardo_store::Migrations) {
        self.store_migrations = Some(migrations);
    }

    /// Supply an already opened managed database when composing the parts.
    #[cfg(feature = "store")]
    pub fn managed_store(&mut self, store: cardo_store::Store) {
        self.store = Some(store);
    }

    pub(crate) fn needs_store(&self) -> bool {
        #[cfg(feature = "store")]
        if self.store_migrations.is_some() {
            return true;
        }
        self.unfenced
            .iter()
            .any(|u| u.declaration.idempotency.is_some())
            || self.providers.iter().any(|p| {
                p["operations"]
                    .as_array()
                    .is_some_and(|ops| ops.iter().any(|o| !o["idempotency"].is_null()))
            })
    }

    /// The modules named for loading at start.
    pub fn dirs(&self) -> &[PathBuf] {
        &self.dirs
    }

    /// Each migration's type name and function, in the order given.
    pub fn migrations(&self) -> impl Iterator<Item = (&str, &Migration)> {
        self.migrations
            .iter()
            .map(|(name, _, m)| (name.as_str(), m))
    }
}
