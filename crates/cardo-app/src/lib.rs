//! Build a cardo kernel into your own binary.
//!
//! A kernel is one process that holds typed graphs, answers operations on
//! them over a local socket and describes itself to its callers. This crate
//! runs the kernel's lifecycle. You name the kernel with [`App::new`], fill
//! the openings you need (types, handlers, graphs, modules, your own
//! threads) and return [`App::run`] from `main`.
//!
//! # When to use it
//!
//! - **Use `cardo serve DIR` instead** when types, Python handlers and
//!   commands are enough. It serves a module directory and needs no Rust.
//! - **Use this crate** when the kernel needs Rust: handlers, rules, or
//!   threads that share memory with it.
//! - **Use [`parts`]** when your process must keep its own lifecycle, such as
//!   a daemon that outlives its kernel. It has the pieces `run` is made of.
//! - **Use `cardo-runtime` underneath** only to build the owner thread and
//!   the wire yourself. You then also write the lock, the registry record and
//!   the shutdown.
//!
//! # Example
//!
//! A kernel with one operation, `greeter.hello`:
//!
//! ```
//! use cardo_app::{App, Call, Unfenced};
//! use serde_json::json;
//!
//! fn app() -> App {
//!     let hello = serde_json::from_value(json!({
//!         "name": "greeter.hello", "effect": "read", "fences": "none",
//!         "description": "Greet someone by name.",
//!         "input": {"kind": "object", "required": ["name"], "fields": {
//!             "name": {"kind": "string", "description": "Who to greet."}}},
//!         "output": {"kind": "string"}
//!     }))
//!     .expect("a valid declaration");
//!     App::new("greeter").handlers([Unfenced::new(hello, |call: &Call| {
//!         let name = call.args["name"].as_str().unwrap_or_default();
//!         Ok(json!(format!("Hello, {name}.")))
//!     })])
//! }
//!
//! // The binary's `main` returns `app().run()`. A test serves the same app
//! // in its own process, on a scratch root:
//! let running = cardo_app::test::start(app()).ok().expect("it serves");
//! assert_eq!(running.mount, "greeter");
//! assert_eq!(running.stop().0, 0);
//! ```
//!
//! While the binary runs, `cardo greeter op greeter.hello '{"name": "Ada"}'`
//! calls the operation.
//!
//! # What `run` does
//!
//! [`App::run`] parses the standard arguments, takes the single-instance
//! lock, opens the log and writes the registry record. It then starts the
//! owner, opens the graphs, loads the modules, starts the services in
//! declaration order, binds the protocol 3 wire and prints the ready line.
//!
//! It stops on SIGTERM, SIGINT, `kernel.stop`, a service asking to stop or an
//! essential service failing. It stops the wire, then the services in reverse
//! order, then the modules' programs and the owner, all under one watchdog.
//! A clean stop removes the record; a failure leaves it with the reason.
//!
//! `docs/cardo-app-guide.md` is the guide to this crate.
//! `docs/cardo-lattice-v1.md` §1 defines the terms and §9 is the design.

pub mod args;
pub mod authoring;
mod calls;
mod feed;
pub use feed::Feed;
pub mod derived;
mod dir;
mod long;
pub use calls::Cancel;
pub use long::{Long, LongCall};
pub mod environment;
pub mod graph_layout;
mod kernel;
mod lifecycle;
pub(crate) use lifecycle::Mode;
pub mod log;
pub mod parts;
pub use dir::manifest_path;
pub mod process;
pub mod record;
mod service;
pub mod test;

pub use args::{Args, Paths};
pub use cardo_core::Nodes;
pub use cardo_runtime::core_adapter::OperationResult;
pub use cardo_runtime::operation::{GraphHandler, GraphView};
pub use cardo_runtime::wire3::{Caller, CallerRequest};
#[cfg(feature = "store")]
pub use cardo_store::Migrations as StoreMigrations;
pub use cardo_store::Store;
pub use kernel::{
    Call, Durability, GraphSpec, Handler, Migration, OwnerControl, Unfenced, decode_core_edits,
};
pub use lifecycle::RunOptions;
pub use parts::Limits;
pub use service::{Context, Failure, Service, ServiceState, StopSignal};

use crate::args::mount;
use crate::kernel::{Kernel, Openings, Setup};
use crate::log::{Logger, now};
use crate::parts::{Lock, LockError};
use crate::record::{Record, RecordFailure, Start, State, kernels_dir};
use crate::service::{Health, Inner, Trigger, panic_message};
use cardo_core::graph::Rules;
use cardo_core::graph_data::Node;
use cardo_core::{CoreRules, ProviderDeclarations, Refusal};
use cardo_runtime::clock::Clock;
use cardo_runtime::core_adapter::CoreAdapter;
use cardo_runtime::core_adapter::resources::Attachment;
use cardo_runtime::ledger::LedgerSources;
use cardo_runtime::service::{DispatchFailure, WorkExecutor};
use cardo_runtime::wire3::OwnerRouter;
use crossbeam_channel::{Receiver, Sender};
use serde_json::{Value, json};
use std::path::PathBuf;
use std::process::{ExitCode, Termination};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// The cardo revision this library was built from, shared with registry records.
pub const REVISION: &str = env!("CARDO_APP_GIT_SHA");

/// Names no kernel or module may take: the `cardo` CLI's commands, the verbs
/// that follow a mount, and words kept for later (`docs/cardo-lattice-v1.md`
/// §5.2). A kernel with one of these names refuses its start
/// `name_reserved`.
pub const RESERVED_NAMES: &[&str] = &[
    // Top-level commands.
    "ls",
    "help",
    "graphs",
    "map",
    "apps",
    "new",
    "serve",
    "check",
    "deps",
    "run",
    "version",
    "manifest",
    // Base verbs after a mount.
    "card",
    "describe",
    "query",
    "get",
    "op",
    "request",
    "batch",
    "set",
    "patch",
    "link",
    "unlink",
    "remove",
    "undo",
    "redo",
    "watch",
    "wait",
    "follow",
    "diff",
    "status",
    "reload",
    "calls",
    "cancel",
    "load",
    "unload",
    "resolve",
    "check-addresses",
    "stop",
    "restart",
    "log",
    "perf",
    "conform",
    "start",
    // The install step that pins the `cardo` binary's interpreter.
    "install-python",
    // Deferred by §5.2, reserved so they can land without a rename.
    "tools",
    "python",
    "stubs",
];

/// Exit codes: 0 a clean stop, 1 a refused or failed start or a failure
/// while serving, 2 usage, 75 another instance holds the lock or the mount.
pub struct Exit(
    /// The process's exit code, clamped to 0..=255 when `main` returns it.
    pub i32,
);

impl Exit {
    /// A clean stop: 0.
    pub const OK: Exit = Exit(0);
    /// A refused or failed start, or a failure while serving: 1.
    pub const FAILED: Exit = Exit(1);
    /// Arguments that do not parse: 2.
    pub const USAGE: Exit = Exit(2);
    /// Another instance holds the lock or the mount: 75.
    pub const LOCKED: Exit = Exit(parts::EXIT_LOCKED);
}

impl Termination for Exit {
    fn report(self) -> ExitCode {
        ExitCode::from(self.0.clamp(0, 255) as u8)
    }
}

struct Entry {
    service: Box<dyn Service>,
    essential: bool,
}

type MainThread = Box<dyn FnOnce(Context) -> Result<(), Failure> + Send>;

/// One kernel: its name and the openings it fills
/// (`docs/cardo-lattice-v1.md` §9.2).
pub struct App<R: Rules + Send + 'static = CoreRules>
where
    R::Edit: Send,
{
    name: String,
    build: Option<String>,
    openings: Openings<R>,
    services: Vec<Entry>,
    main_thread: Option<MainThread>,
    main_thread_twice: bool,
    args: Option<Args>,
    default_root: Option<PathBuf>,
    argv: Vec<String>,
    watchdog: Duration,
    private_graph_locks: bool,
}

/// The default bound on teardown.
const WATCHDOG: Duration = Duration::from_secs(10);
const MAIN_THREAD: &str = "main-thread";

impl App<CoreRules> {
    /// An app named `name` with no opening filled: core edits only.
    pub fn new(name: &str) -> Self {
        App {
            name: name.into(),
            build: None,
            openings: Openings::default(),
            services: Vec::new(),
            main_thread: None,
            main_thread_twice: false,
            args: None,
            default_root: None,
            argv: Vec::new(),
            watchdog: WATCHDOG,
            private_graph_locks: false,
        }
    }

    /// [`App::new`] for a product with arguments of its own. The standard
    /// arguments are taken out of the process's arguments and `parse` gets the
    /// rest, in order, positionals included. A parse error prints `usage` and
    /// exits 2. The parsed value is the product's, for its graph specs,
    /// services and handlers.
    pub fn with_arguments<T>(
        name: &str,
        usage: &str,
        parse: impl FnOnce(&[String]) -> Result<T, String>,
    ) -> (Self, T) {
        let argv: Vec<String> = std::env::args().collect();
        Self::with_argv(name, usage, &argv[1..], parse)
    }

    /// Like [`App::with_arguments`], with the arguments remaining after
    /// the binary's own parsing. `argv` excludes the executable and anything
    /// already consumed. The record retains the original process invocation.
    pub fn with_argv<T>(
        name: &str,
        usage: &str,
        argv: &[String],
        parse: impl FnOnce(&[String]) -> Result<T, String>,
    ) -> (Self, T) {
        let usage_exit = |problem: &str| -> ! {
            eprintln!("{name}: {problem}");
            eprintln!(
                "usage: {} {usage} {}",
                process::program(),
                args::STANDARD_USAGE
            );
            std::process::exit(Exit::USAGE.0);
        };
        let (args, rest) = Args::parse(argv).unwrap_or_else(|problem| usage_exit(&problem));
        let parsed = parse(&rest).unwrap_or_else(|problem| usage_exit(&problem));
        let mut app = App::new(name);
        app.args = Some(args);
        app.argv = std::env::args().collect();
        (app, parsed)
    }
}

impl<R: Rules + Send + 'static> App<R>
where
    R::Edit: Send,
{
    /// The standard arguments, given rather than parsed from the process
    /// (an embedding test, `cardo_app::test::start`).
    pub fn args(mut self, args: Args) -> Self {
        self.args = Some(args);
        self
    }

    /// The product's default root, used when a start is given no `--root`
    /// and `CARDO_ROOT` is unset; otherwise the platform's
    /// ([`args::platform_root`]).
    pub fn default_root(mut self, root: impl Into<PathBuf>) -> Self {
        self.default_root = Some(root.into());
        self
    }

    /// The standard arguments with the root resolved: `--root`, then
    /// `CARDO_ROOT`, then this app's [`default_root`](Self::default_root);
    /// [`Paths`] falls back to the platform's.
    fn resolve_root(&self, mut args: Args) -> Args {
        if args.root.is_none() {
            args.root = args::env_root().or_else(|| self.default_root.clone());
        }
        args
    }

    /// Keeps graph file locks under this app's root, in `run/cardo/locks`,
    /// for an app that must create nothing outside its root. By default they
    /// live in the user's shared directory (`~/.cache/cardo/locks`), where
    /// every kernel of the user and `cardo graphs move` find them. Kernels of
    /// this root still exclude each other; one of another root, or
    /// `cardo graphs move`, does not see these locks, so use this only when
    /// nothing else opens the app's graph files.
    pub fn private_graph_locks(mut self) -> Self {
        self.private_graph_locks = true;
        self
    }

    /// Names the host build in the record and `kernel.status`.
    pub fn build(mut self, identity: &str) -> Self {
        self.build = Some(identity.into());
        self
    }

    /// Rust rules: whole-graph validation on the owner thread, and the
    /// decoder for edits a worker proposes. Call it before `.handlers`.
    pub fn rules<R2: Rules + Send + 'static>(
        self,
        rules: impl Fn() -> R2 + Send + Sync + 'static,
        decode: impl Fn(Value) -> Result<Vec<R2::Edit>, Refusal> + Send + Sync + 'static,
    ) -> App<R2>
    where
        R2::Edit: Send,
    {
        App {
            name: self.name,
            build: self.build,
            openings: self.openings.rules(rules, decode),
            services: self.services,
            main_thread: self.main_thread,
            main_thread_twice: self.main_thread_twice,
            args: self.args,
            default_root: self.default_root,
            argv: self.argv,
            watchdog: self.watchdog,
            private_graph_locks: self.private_graph_locks,
        }
    }

    /// Types, hierarchies and operation declarations, as a provider.
    pub fn provider(mut self, declarations: &ProviderDeclarations) -> Self {
        self.openings.provider(declarations);
        self
    }

    /// [`provider`](Self::provider) from JSON, as `registry.enable` takes it.
    pub fn provider_json(mut self, declarations: Value) -> Self {
        self.openings.provider_json(declarations);
        self
    }

    /// Rust handlers: a [`GraphHandler`] works on a graph, an [`Unfenced`]
    /// handler has none, and a [`Long`] handler runs as an independent call.
    /// Give each operation one handler.
    pub fn handlers<H: Into<Handler<R>>>(mut self, handlers: impl IntoIterator<Item = H>) -> Self {
        for handler in handlers {
            self.openings.handler(handler.into());
        }
        self
    }

    /// A module of types, Python handlers, programs and guides (§3.8),
    /// loaded at every start; one that does not load refuses the start.
    /// Modules are also loaded at run time by `kernel.load` (`cardo
    /// <mount> load DIR`), and those are loaded again at the next start.
    pub fn module(self, path: impl Into<PathBuf>) -> Self {
        self.dir(path)
    }

    /// The earlier name for [`Self::module`].
    pub fn dir(mut self, path: impl Into<PathBuf>) -> Self {
        self.openings.dir(path.into());
        self
    }

    /// Loads each subdirectory of `path` that has a manifest as this kernel's
    /// own module, and watches `path` for modules added, changed or removed.
    pub fn modules_dir(mut self, path: impl Into<PathBuf>) -> Self {
        self.openings.modules_dir(path);
        self
    }

    /// Watches own modules in ascending precedence order, with the shipped root first.
    /// Calling this or `modules_dir` replaces the previous root configuration.
    pub fn module_roots(mut self, roots: impl IntoIterator<Item = impl Into<PathBuf>>) -> Self {
        self.openings.module_roots =
            crate::dir::ModuleRoots::Ordered(roots.into_iter().map(Into::into).collect());
        self
    }

    /// Allows these discovered module names only in the first ordered root.
    pub fn shipped_only_modules(
        mut self,
        names: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.openings.shipped_only_modules = names.into_iter().map(Into::into).collect();
        self
    }

    /// Sets the interval between automatic module scans. Defaults to one
    /// second. A zero duration refuses startup.
    pub fn module_watch_interval(mut self, interval: Duration) -> Self {
        self.openings.module_watch_interval = interval;
        self
    }

    /// Lists a module as this kernel's own without loading it. Own modules
    /// use `<kernel>.<module>` as provider and may declare `<kernel>.*` names.
    pub fn own_module(self, path: impl Into<PathBuf>) -> Self {
        self.own_dir(path)
    }

    /// The earlier name for [`Self::own_module`].
    pub fn own_dir(mut self, path: impl Into<PathBuf>) -> Self {
        self.openings.own_dir(path.into());
        self
    }

    /// The installer's directory of `<module name>.txt` requirements records
    /// for own modules (`docs/cardo-lattice-v1.md` §3.7.1). Defaults to
    /// `own-requirements/` beside this binary's `runtime.json`. The kernel
    /// only reads it.
    pub fn own_requirements(mut self, path: impl Into<PathBuf>) -> Self {
        self.openings.own_requirements(path.into());
        self
    }

    /// A kernel variable `name` with `value`, which every module's command
    /// bindings may name as `{name}` (`docs/cardo-lattice-v1.md` §3.5.1).
    /// `module` is the module's own directory and is not settable.
    pub fn command_var(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.openings.command_var(name.into(), value.into());
        self
    }

    /// The interpreter a module's handler process and programs start from;
    /// `<prefix>/lib/<binary>/runtime.json` by default
    /// (`docs/cardo-programs-v1.md` §3), or `CARDO_PYTHON` with
    /// `CARDO_PYTHON_PACKAGE`.
    pub fn python(mut self, pin: cardo_execution::interpreter::Pin) -> Self {
        self.openings.python(pin);
        self
    }

    /// Rewrites a stored payload of `type_name` from the version just before
    /// its declared `schema_version` into the declared one.
    pub fn migration(
        mut self,
        type_name: &str,
        migration: impl Fn(Value) -> Result<Value, Failure> + Send + Sync + 'static,
    ) -> Self {
        self.openings.migration(type_name, Arc::new(migration));
        self
    }

    /// Rewrites a stored payload of `type_name` from `from_version` to the
    /// next version. Several steps form a chain.
    pub fn migration_from(
        mut self,
        type_name: &str,
        from_version: u64,
        migration: impl Fn(Value) -> Result<Value, Failure> + Send + Sync + 'static,
    ) -> Self {
        self.openings
            .migration_from(type_name, from_version, Arc::new(migration));
        self
    }

    /// Open the instance database and apply these product migrations after
    /// cardo-store's schema. Handlers and services share its handle.
    #[cfg(feature = "store")]
    pub fn store(mut self, migrations: cardo_store::Migrations) -> Self {
        self.openings.store(migrations);
        self
    }

    /// A graph opened at start, zero or more times.
    pub fn graph(mut self, spec: GraphSpec) -> Self {
        self.openings.graph(spec);
        self
    }

    /// Several owners behind the product's router
    /// (`docs/cardo-lattice-v1.md` §5.4). `router` gets the control that
    /// starts owners, and retires one once the wire is bound.
    pub fn owners<O: OwnerRouter + 'static>(
        mut self,
        router: impl FnOnce(OwnerControl) -> O + Send + 'static,
    ) -> Self {
        self.openings.owners(router);
        self
    }

    /// The `resource.attach` answer for an attachable type (`docs/cardo-wire-v3.md` §29).
    pub fn attacher(
        mut self,
        type_name: &str,
        attacher: impl Fn(&Node, &str) -> Result<Attachment, DispatchFailure> + Send + Sync + 'static,
    ) -> Self {
        let type_name = type_name.to_string();
        self.openings
            .compose(move |adapter| adapter.attacher(type_name, attacher));
        self
    }

    /// One evaluation service per owner. Automatic and explicit starts call
    /// the same schedule hook (`docs/cardo-lattice-v1.md` §9.5).
    pub fn derived<D, F>(mut self, domain: D, schedule: F) -> Self
    where
        D: derived::ExecutionDomain,
        F: Fn(
                &cardo_core::Graph<R>,
                &derived::RegistryView,
                &Value,
            ) -> Result<Option<derived::JobInput<D::Submission>>, Refusal>
            + Send
            + 'static,
    {
        self.openings.derived(domain, schedule);
        self
    }

    /// [`derived`](Self::derived) with a [`derived::Derivation`]: it decides
    /// whether to evaluate, prepares the input and checks the job's resources.
    pub fn derived_with<D, P>(mut self, domain: D, plan: P) -> Self
    where
        D: derived::ExecutionDomain,
        P: derived::Derivation<R, D>,
    {
        self.openings.derived_with(domain, plan);
        self
    }

    /// Passes an existing command executor to the owner unchanged.
    /// Derived work uses [`Self::derived`].
    pub fn executor(mut self, executor: Arc<dyn WorkExecutor>) -> Self {
        self.openings.executor(executor);
        self
    }

    /// A Rust ingest binding, attached at start once its graph is open.
    pub fn feed(mut self, feed: Feed) -> Self {
        self.openings.feed(feed);
        self
    }

    /// The owner's composition beyond the named openings: Rust workers and
    /// ingest sources, cursored subscriptions.
    pub fn compose(mut self, compose: impl FnOnce(&mut CoreAdapter<R>) + Send + 'static) -> Self {
        self.openings.compose(compose);
        self
    }

    /// Rust ledger sources (`docs/cardo-wire-v3.md` §13), declared and served.
    pub fn ledger_sources(mut self, sources: LedgerSources) -> Self {
        self.openings.ledger_sources(sources);
        self
    }

    /// The clock given to the kernel's owner; the system's by default.
    pub fn clock(mut self, clock: Clock) -> Self {
        self.openings.clock(clock);
        self
    }

    /// Owner and event ring sizes, the poll interval and the call bounds.
    pub fn limits(mut self, limits: Limits) -> Self {
        self.openings.limits(limits);
        self
    }

    /// Decides who is calling, from the request and its connection. The answer
    /// replaces the caller the request names; `None` leaves it with none.
    pub fn caller(
        mut self,
        admit: impl Fn(&CallerRequest<'_>) -> Option<Value> + Send + Sync + 'static,
    ) -> Self {
        self.openings.caller(admit);
        self
    }

    /// Writes at current (§9.2): `map(op)` names the graph a graph
    /// operation declared `fences: none` commits on, with no fence from the
    /// caller. A mapped operation that is fenced, or that names a graph the
    /// app does not open at start, refuses the start.
    pub fn current(
        mut self,
        map: impl Fn(&str, Option<&str>) -> Option<String> + Send + Sync + 'static,
    ) -> Self {
        self.openings.current(map);
        self
    }

    /// Refuse `kernel.stop` with the enclosing lifecycle's own fix line.
    pub fn stop_unsupported(mut self, fix: impl Into<String>) -> Self {
        self.openings.stop_unsupported(fix);
        self
    }

    /// The saved-file format of graphs opened at run time (`graph.open`).
    pub fn format(mut self, format: cardo_core::Format) -> Self {
        self.openings.format(format);
        self
    }

    /// The paths this app will use, from its standard arguments.
    pub fn paths(&self) -> Paths {
        Paths::new(
            &self.name,
            &self.resolve_root(self.args.clone().unwrap_or_default()),
        )
    }

    /// The single owner's name on the wire; the app's name by default.
    pub fn owner_name(mut self, name: &str) -> Self {
        self.openings.owner_name(name);
        self
    }

    /// An essential service: its failure stops the app with the reason in
    /// its record.
    pub fn service(mut self, service: impl Service) -> Self {
        self.services.push(Entry {
            service: Box::new(service),
            essential: true,
        });
        self
    }

    /// An optional service: its failure is logged and shown by
    /// `kernel.health`, and the app keeps serving.
    pub fn optional_service(mut self, service: impl Service) -> Self {
        self.services.push(Entry {
            service: Box::new(service),
            essential: false,
        });
        self
    }

    /// The main-thread service, for a window toolkit that must own the main
    /// thread. There is one: with a second, the start refuses
    /// `main_thread_conflict`. It runs once the app serves; cardo's own work
    /// is on other threads. Its return is a request to stop; it should
    /// return once its context's stop signal is set.
    pub fn main_thread(
        mut self,
        body: impl FnOnce(Context) -> Result<(), Failure> + Send + 'static,
    ) -> Self {
        self.main_thread_twice |= self.main_thread.replace(Box::new(body)).is_some();
        self
    }

    /// The bound on teardown; 10 s by default. Past it the process exits 1.
    pub fn watchdog(mut self, bound: Duration) -> Self {
        self.watchdog = bound;
        self
    }
}

fn usage(name: &str, problem: &str) -> Exit {
    eprintln!("{name}: {problem}");
    eprintln!("usage: {} {}", process::program(), args::STANDARD_USAGE);
    Exit::USAGE
}
