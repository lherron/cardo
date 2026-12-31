//! The module host shared by App and kernels that build their own adapter
//! (`docs/cardo-lattice-v1.md` §9.6).
use super::{CoreAdapter, Openings, Rules, Setup, Value, composition::AppShared};
use crate::dir::{Dirs, LoadGate, ModuleOptions, ModuleRoots, Python};
use crate::parts::{DirectoryCommands, Failure, Limits};
use cardo_runtime::core_adapter::{Announcement, Announcer};
use cardo_runtime::service::{
    AdapterChange, DispatchAdapter, DispatchFailure, KernelClient, RegistryPhase,
};
use cardo_runtime::wire3::CredentialResolver;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// A checked module, as [`ModulesConfig::gate`] sees it before it starts.
#[derive(Debug)]
pub struct Candidate {
    /// The module's name.
    pub name: String,
    /// The module's directory.
    pub path: PathBuf,
    /// Its manifest, as parsed.
    pub manifest: Value,
    /// Whether the directory has a `manifest.json`, which a derived-work worker
    /// reads.
    pub derived: bool,
}

/// What a kernel's policy says about a [`Candidate`].
#[derive(Debug)]
pub enum Gate {
    /// Load it.
    Start,
    /// Do not load it yet. The watcher asks again for a module it watches; a
    /// `load` by path is refused `waiting`.
    Wait,
    /// Refuse it, with this message.
    Refuse(String),
}

/// Files, interpreter and policy for one kernel's module host.
pub struct ModulesConfig {
    setup: Setup,
    python: Python,
    limits: Limits,
    dirs: Vec<PathBuf>,
    own_dirs: Vec<PathBuf>,
    vars: BTreeMap<String, String>,
    options: ModuleOptions,
    state_root: Option<PathBuf>,
}

impl ModulesConfig {
    /// A host for the kernel `setup` describes, with no module to load yet.
    pub fn new(setup: Setup, python: Python, limits: Limits) -> Self {
        let options = ModuleOptions {
            worker_call: limits.worker_call,
            ..ModuleOptions::default()
        };
        Self {
            setup,
            python,
            limits,
            dirs: Vec::new(),
            own_dirs: Vec::new(),
            vars: BTreeMap::new(),
            options,
            state_root: None,
        }
    }

    /// Loads each subdirectory of `path` that has a manifest as an own module,
    /// and watches `path` for modules added, changed or removed.
    pub fn modules_dir(mut self, path: impl Into<PathBuf>) -> Self {
        self.options.roots = ModuleRoots::Single(directory_path(path.into()));
        self
    }

    /// Watches own modules in ascending precedence order, with the shipped root first.
    /// Calling this or `modules_dir` replaces the previous root configuration.
    pub fn module_roots(mut self, roots: impl IntoIterator<Item = impl Into<PathBuf>>) -> Self {
        self.options.roots = ModuleRoots::Ordered(
            roots
                .into_iter()
                .map(|path| directory_path(path.into()))
                .collect(),
        );
        self
    }

    /// Allows these discovered module names only in the first ordered root.
    pub fn shipped_only_modules(
        mut self,
        names: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.options.shipped_only = names.into_iter().map(Into::into).collect();
        self
    }

    /// Sets the interval between automatic module scans. Defaults to one
    /// second. A zero duration is refused by [`Modules::new`].
    pub fn module_watch_interval(mut self, interval: Duration) -> Self {
        self.options.watch_interval = interval;
        self
    }

    /// Load this own module at every kernel start.
    pub fn own_module(self, path: impl Into<PathBuf>) -> Self {
        self.own_dir(path)
    }

    /// The earlier name for [`Self::own_module`].
    pub fn own_dir(mut self, path: impl Into<PathBuf>) -> Self {
        let path = path.into();
        self.dirs.push(path.clone());
        self.own_dirs.push(path);
        self
    }

    /// The directory under which each module's environment lives
    /// (`<root>/state/<module>/`). Required unless `Setup::graphs` has App's
    /// layout, `<root>/state/<kernel>/<instance>/graphs`.
    pub fn state_root(mut self, path: impl Into<PathBuf>) -> Self {
        self.state_root = Some(path.into());
        self
    }

    /// A kernel variable command bindings may name as `{name}`. `module` is the
    /// module's own directory, and setting it is ignored.
    pub fn command_var(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        let name = name.into();
        if name != "module" {
            self.vars.insert(name, value.into());
        }
        self
    }

    /// A policy asked about each checked module before it loads.
    pub fn gate(mut self, gate: impl Fn(&Candidate) -> Gate + Send + Sync + 'static) -> Self {
        self.options.gate = Some(Arc::new(gate) as LoadGate);
        self
    }

    /// More interface names no module may define, beside cardo's own.
    pub fn reserved_interfaces<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.options
            .reserved
            .extend(names.into_iter().map(Into::into));
        self
    }

    /// How long a module's program may stay silent before it is killed and
    /// restarted; unlimited by default.
    pub fn alive_within(mut self, duration: Duration) -> Self {
        self.options.alive_within = Some(duration);
        self
    }

    /// How long a program has to exit once its stdin closes, before it is
    /// killed; 2 s by default.
    pub fn stop_grace(mut self, duration: Duration) -> Self {
        self.options.stop_grace = duration;
        self
    }
}

pub(super) fn directory_path(path: PathBuf) -> PathBuf {
    let path = std::path::absolute(&path).unwrap_or(path);
    // A watched root can be created later. Normalize its existing ancestor
    // so discovered paths still match their canonical registry origins.
    for ancestor in path.ancestors() {
        if let Ok(canonical) = ancestor.canonicalize()
            && let Ok(suffix) = path.strip_prefix(ancestor)
        {
            return if suffix.as_os_str().is_empty() {
                canonical
            } else {
                canonical.join(suffix)
            };
        }
    }
    path
}

/// A module host for a kernel that builds its own adapter. Attach it before
/// starting the owner, and stop it from the kernel's main thread while the
/// owner can still answer commands.
pub struct Modules {
    shared: Arc<AppShared>,
    announce: OnceLock<Announcer>,
    fatal: Option<crossbeam_channel::Receiver<String>>,
    build: Vec<PathBuf>,
}

impl Modules {
    /// A host for `config`. It refuses a zero watch interval, and graphs
    /// outside App's layout with no [`ModulesConfig::state_root`]. It loads
    /// nothing.
    pub fn new(config: ModulesConfig) -> Result<Self, Failure> {
        crate::dir::validate_module_watch_interval(config.options.watch_interval)?;
        #[cfg(feature = "store")]
        let keys: Arc<dyn Fn() -> Option<cardo_store::Store> + Send + Sync> = {
            let state = config
                .setup
                .graphs
                .parent()
                .unwrap_or(&config.setup.graphs)
                .to_owned();
            let db = state.with_extension("db");
            let store = OnceLock::new();
            Arc::new(move || {
                store
                    .get_or_init(|| cardo_store::Store::open(&db, None).ok())
                    .clone()
            })
        };
        #[cfg(not(feature = "store"))]
        let keys: Arc<dyn Fn() -> Option<cardo_store::Store> + Send + Sync> = Arc::new(|| None);
        let mut openings = Openings::new();
        openings.limits = config.limits;
        openings.dirs = config.dirs.clone();
        let calls = crate::calls::Calls::default();
        let ledgers = crate::dir::ledger::Ledgers::new(
            keys.clone(),
            openings.ledger_sources.clone(),
            config.setup.socket.as_deref(),
        );
        let mut dirs = Dirs::new(
            &config.setup.mount,
            &config.own_dirs,
            config.setup.socket.clone(),
            &config.setup.graphs,
            config.python,
            calls.clone(),
            ledgers,
        );
        dirs.root = match config.state_root.clone() {
            Some(root) => root,
            None => crate::dir::derived_root(&config.setup.graphs).ok_or_else(|| {
                Failure::new(
                    "state_root_required",
                    format!(
                        "graphs {} is not <root>/state/<kernel>/<instance>/graphs, so the modules' environment root cannot be derived",
                        config.setup.graphs.display()
                    ),
                    "pass ModulesConfig::state_root(<the kernel's state root>)",
                )
            })?,
        };
        dirs.options = config.options;
        dirs.vars = config.vars;
        let (stop, fatal) = crossbeam_channel::unbounded();
        let shared = AppShared::new(
            &openings,
            config.setup,
            Arc::new(dirs),
            calls,
            None,
            keys,
            stop,
        );
        Ok(Self {
            shared,
            announce: OnceLock::new(),
            fatal: Some(fatal),
            build: config.dirs,
        })
    }

    pub(super) fn from_shared(shared: Arc<AppShared>) -> Self {
        Self {
            shared,
            announce: OnceLock::new(),
            fatal: None,
            build: Vec::new(),
        }
    }

    /// Connects this host to the kernel's adapter, before the owner starts.
    pub fn attach<R: Rules + Send + 'static>(
        &self,
        adapter: &mut CoreAdapter<R>,
    ) -> Result<(), Failure>
    where
        R::Edit: Send,
    {
        self.shared.attach_external(adapter)?;
        let _ = self.announce.set(adapter.announcer());
        Ok(())
    }

    /// Passes a registry phase to the adapter a wrapper holds. A wrapping
    /// adapter calls it so that declarations and workers change together.
    pub fn forward_phase(
        inner: &mut impl DispatchAdapter,
        phase: RegistryPhase,
    ) -> Result<Vec<AdapterChange>, DispatchFailure> {
        inner.registry_phase(phase)
    }

    /// Start with the client of the owner serving the attached adapter,
    /// including when that owner serves a wrapper.
    pub fn start(&self, owner: KernelClient) -> Result<(), Failure> {
        self.shared.enroll_external(owner.clone());
        self.load_start(&owner, &self.build)?;
        let announce = self.announce.get().cloned().map(|announce| {
            Arc::new(move |kind, detail| announce.announce(kind, detail))
                as Arc<dyn Fn(Announcement, Value) + Send + Sync>
        });
        self.watch(Arc::new(owner), announce);
        Ok(())
    }

    pub(super) fn load_start(
        &self,
        client: &dyn DirectoryCommands,
        build: &[PathBuf],
    ) -> Result<(), Failure> {
        self.shared.dirs.load_build(client, build)?;
        self.shared.dirs.load_remembered(client);
        Ok(())
    }

    pub(super) fn watch(
        &self,
        client: Arc<dyn DirectoryCommands>,
        announce: Option<Arc<dyn Fn(Announcement, Value) + Send + Sync>>,
    ) {
        self.shared.dirs.watch(client, announce);
    }

    /// Stops the watcher, the calls in flight, and the modules' programs and
    /// handler processes.
    pub fn stop(&self) {
        self.shared.dirs.stop_all();
    }

    /// Resolves a module process's credential to its identity, for
    /// `wire3::bind_with_credentials`.
    pub fn resolver(&self) -> CredentialResolver {
        self.shared.dirs.credentials.resolver()
    }

    /// Receives a reason when a registry change failed after it began to
    /// commit. The kernel must then stop. `None` for a host an `App` made.
    pub fn stop_requests(&self) -> Option<&crossbeam_channel::Receiver<String>> {
        self.fatal.as_ref()
    }

    /// One row per module, each listing every operation it provides.
    pub fn status(&self) -> Vec<Value> {
        let mut rows = self.shared.dirs.module_status();
        super::list_provided_rows(&mut rows, &self.shared.catalog());
        rows
    }

    /// Watched subdirectories that are not loaded, for want of a manifest or
    /// because [`ModulesConfig::shipped_only_modules`] excludes them.
    pub fn ignored(&self) -> Vec<Value> {
        self.shared.dirs.ignored()
    }

    /// `kernel.load`: loads the module at `path` and remembers it for later
    /// starts.
    pub fn load(&self, owner: &KernelClient, path: &Path) -> Result<Value, DispatchFailure> {
        self.shared
            .dirs
            .load_at_run_time(owner, path)
            .map_err(crate::dir::Refused::into_wire)
    }

    /// `kernel.unload`: stops the named module, closes its graphs and forgets
    /// it.
    pub fn unload(&self, owner: &KernelClient, name: &str) -> Result<Value, DispatchFailure> {
        self.shared
            .dirs
            .unload(owner, name)
            .map_err(crate::dir::Refused::into_wire)
    }

    /// `kernel.reload`: applies what changed in the named module, or in all of
    /// them.
    pub fn reload(
        &self,
        owner: &KernelClient,
        name: Option<&str>,
    ) -> Result<Value, DispatchFailure> {
        self.shared
            .dirs
            .reload(owner, name)
            .map_err(crate::dir::Refused::into_wire)
    }
}
