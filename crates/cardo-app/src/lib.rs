//! `cardo-app`: apps extend cardo (design `cardo-lattice-v1.md` §9,
//! `docs/cardo-app-guide.md`). cardo owns an app's lifecycle; a product
//! fills named openings and its `main` is one expression:
//!
//! ```no_run
//! fn main() -> cardo_app::Exit {
//!     cardo_app::App::new("notes").run()
//! }
//! ```
//!
//! [`App::run`] parses the standard arguments, takes the single-instance
//! lock, writes the registry record, sets up the log, starts the owner,
//! enables providers, opens graphs, starts services in declaration order,
//! binds the protocol 3 wire and prints the ready line. On SIGTERM, SIGINT,
//! `kernel.stop`, a service asking to stop or an essential service failing,
//! it stops the wire, the services in reverse order, the programs and the
//! owner, and removes the record, all under one watchdog. The pieces are
//! public in [`parts`] for a product that keeps its own lifecycle.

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
pub mod log;
pub mod parts;
pub use dir::manifest_path;
pub mod process;
pub mod record;
mod service;
pub mod test;

pub use args::{Args, Paths};
pub use cardo_runtime::core_adapter::OperationResult;
pub use cardo_runtime::operation::{GraphHandler, GraphView};
pub use cardo_runtime::wire3::{Caller, CallerRequest};
pub use cardo_store::{Migrations as StoreMigrations, Store};
pub use kernel::{
    Call, Durability, GraphSpec, Handler, Migration, OwnerControl, Unfenced, decode_core_edits,
};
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

/// Names no app or directory may take: the `cardo` CLI's top-level commands
/// and the base verbs that follow a mount (design §3.1, §5.2), with the
/// verbs §5.2 defers. An app with one of these names refuses its start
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
pub struct Exit(pub i32);

impl Exit {
    pub const OK: Exit = Exit(0);
    pub const FAILED: Exit = Exit(1);
    pub const USAGE: Exit = Exit(2);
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

/// One app: its name and the openings it fills (design §9.2).
pub struct App<R: Rules + Send + 'static = CoreRules>
where
    R::Edit: Send,
{
    name: String,
    openings: Openings<R>,
    services: Vec<Entry>,
    main_thread: Option<MainThread>,
    args: Option<Args>,
    argv: Vec<String>,
    watchdog: Duration,
}

/// The bound on teardown, as Arris uses.
const WATCHDOG: Duration = Duration::from_secs(10);
const MAIN_THREAD: &str = "main-thread";

impl App<CoreRules> {
    /// An app named `name` with no opening filled: core edits only.
    pub fn new(name: &str) -> Self {
        App {
            name: name.into(),
            openings: Openings::default(),
            services: Vec::new(),
            main_thread: None,
            args: None,
            argv: Vec::new(),
            watchdog: WATCHDOG,
        }
    }

    /// [`App::new`] for a product with arguments of its own (design §5.5,
    /// r16 G2). The standard arguments are taken out of the process's
    /// arguments and `parse` gets the rest, in order, positionals included.
    /// A parse error prints `usage` and exits 2. The parsed value is the
    /// product's, for its graph specs, services and handlers.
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
            openings: self.openings.rules(rules, decode),
            services: self.services,
            main_thread: self.main_thread,
            args: self.args,
            argv: self.argv,
            watchdog: self.watchdog,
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

    /// Rust handlers: [`GraphHandler`]s on a graph and [`Unfenced`]
    /// handlers with none. One handler per operation.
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

    /// Watches an explicit directory of own modules.
    pub fn modules_dir(mut self, path: impl Into<PathBuf>) -> Self {
        self.openings.modules_dir(path);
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

    /// The installer's directory of `<directory name>.txt` requirements
    /// records for own directories (§37). Defaults to `own-requirements/`
    /// beside this binary's `runtime.json`. The kernel only reads it.
    pub fn own_requirements(mut self, path: impl Into<PathBuf>) -> Self {
        self.openings.own_requirements(path.into());
        self
    }

    /// A kernel variable `name` with `value`, which every module's command
    /// bindings may name as `{name}` (lattice §3.5.1). `module` is the
    /// module's own directory and is not settable.
    pub fn command_var(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.openings.command_var(name.into(), value.into());
        self
    }

    /// The interpreter a directory's handler process and programs start
    /// from; `<prefix>/lib/<binary>/runtime.json` by default (programs v1
    /// §3), or `CARDO_PYTHON` with `CARDO_PYTHON_PACKAGE`.
    pub fn python(mut self, pin: cardo_execution::interpreter::Pin) -> Self {
        self.openings.python(pin);
        self
    }

    /// Rewrite from the preceding version into the declared schema version.
    pub fn migration(
        mut self,
        type_name: &str,
        migration: impl Fn(Value) -> Result<Value, Failure> + Send + Sync + 'static,
    ) -> Self {
        self.openings.migration(type_name, Arc::new(migration));
        self
    }

    /// One step of a retained migration chain, from this version to the next.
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
    pub fn store(mut self, migrations: cardo_store::Migrations) -> Self {
        self.openings.store(migrations);
        self
    }

    /// A graph opened at start, zero or more times.
    pub fn graph(mut self, spec: GraphSpec) -> Self {
        self.openings.graph(spec);
        self
    }

    /// Several owners behind the product's router (§5.4). `router` gets the
    /// control that retires an owner once the wire is bound.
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
    /// the same schedule hook (lattice v1 §9.5).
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

    /// Attach a named Rust ingest binding when its graph opens.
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

    /// The clock everything in the kernel reads time from; the system's by
    /// default (r16 G6).
    pub fn clock(mut self, clock: Clock) -> Self {
        self.openings.clock(clock);
        self
    }

    /// Owner and ring sizes, the poll interval and the worker-call bound
    /// (r16 G5).
    pub fn limits(mut self, limits: Limits) -> Self {
        self.openings.limits(limits);
        self
    }

    /// Set the admitted caller from the original request and connection.
    pub fn caller(
        mut self,
        admit: impl Fn(&CallerRequest<'_>) -> Option<Value> + Send + Sync + 'static,
    ) -> Self {
        self.openings.caller(admit);
        self
    }

    /// Writes at current (design §9.2): `map(op)` names the graph a graph
    /// operation declared `fences: none` commits on, with no fence from the
    /// caller. A mapped operation that is fenced, or that names a graph the
    /// app does not open, refuses the start.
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
        Paths::new(&self.name, &self.args.clone().unwrap_or_default())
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

    /// The main-thread service, at most one: for a window toolkit that must
    /// own the main thread. It runs once the app serves; cardo's own work
    /// is on other threads. Its return is a request to stop; it should
    /// return once its context's stop signal is set.
    pub fn main_thread(
        mut self,
        body: impl FnOnce(Context) -> Result<(), Failure> + Send + 'static,
    ) -> Self {
        self.main_thread = Some(Box::new(body));
        self
    }

    /// The bound on teardown; 10 s by default. Past it the process exits 1.
    pub fn watchdog(mut self, bound: Duration) -> Self {
        self.watchdog = bound;
        self
    }

    /// Runs the app in the foreground until it stops (§9.1).
    pub fn run(mut self) -> Exit {
        let args = match self.args.take() {
            Some(args) => args,
            None => {
                let argv: Vec<String> = std::env::args().collect();
                match Args::parse(&argv[1..]) {
                    Ok((args, rest)) if rest.is_empty() => {
                        self.argv = argv;
                        args
                    }
                    Ok((_, rest)) => {
                        return usage(&self.name, &format!("unknown argument {:?}", rest[0]));
                    }
                    Err(problem) => return usage(&self.name, &problem),
                }
            }
        };
        if self.argv.is_empty() {
            self.argv = std::env::args().collect();
        }
        let triggers = crossbeam_channel::unbounded();
        self.serve(
            args,
            Mode {
                process: true,
                triggers,
                ready: None,
            },
        )
    }

    /// The whole lifecycle; [`run`](Self::run) and [`test::start`] differ
    /// only in `mode`.
    pub(crate) fn serve(self, args: Args, mode: Mode) -> Exit {
        let App {
            name,
            mut openings,
            services,
            main_thread,
            argv,
            watchdog,
            ..
        } = self;
        let Mode {
            process,
            triggers: (trigger_tx, triggers),
            ready,
        } = mode;
        let ready_with = |exit: &Exit| {
            if let Some(ready) = &ready {
                let _ = ready.send(Err(exit.0));
            }
        };
        let mount = mount(&name, args.instance.as_deref());
        if let Some(refusal) = name_refusal(&name) {
            eprintln!("{refusal}");
            ready_with(&Exit::FAILED);
            return Exit::FAILED;
        }
        let paths = Paths::new(&name, &args);
        let say = |message: &str| eprintln!("{mount}: {message}");
        let socket_dir = paths.socket.parent().map(PathBuf::from).unwrap_or_default();
        for dir in [
            &paths.run,
            &kernels_dir(&paths.root),
            &paths.graphs,
            &paths.logs,
            &socket_dir,
        ] {
            if let Err(error) = std::fs::create_dir_all(dir) {
                say(&format!("create {}: {error}", dir.display()));
                ready_with(&Exit::FAILED);
                return Exit::FAILED;
            }
        }
        // The lock first: a start that does not get it writes nothing.
        let lock = match Lock::acquire(&paths.socket) {
            Ok(lock) => lock,
            Err(error) => {
                let held = matches!(error, LockError::Held(_));
                say(&format!(
                    "{error}; {}",
                    if held { "not starting" } else { "cannot start" }
                ));
                let exit = Exit(error.exit_code());
                ready_with(&exit);
                return exit;
            }
        };
        if let Ok(live) = Record::read(&paths.record)
            && live.socket != paths.socket
            && live.is_live()
        {
            say(&format!(
                "mount {mount} is live at pid {} on {}; not starting",
                live.pid,
                live.socket.display()
            ));
            drop(lock);
            ready_with(&Exit::LOCKED);
            return Exit::LOCKED;
        }
        let logger = match Logger::open(&paths.log, &mount) {
            Ok(logger) => logger,
            Err(error) => {
                say(&format!("open the log {}: {error}", paths.log.display()));
                ready_with(&Exit::FAILED);
                return Exit::FAILED;
            }
        };
        let record = Record::new(
            &name,
            args.instance.clone(),
            paths.socket.clone(),
            Vec::new(),
            Vec::new(),
            Start {
                by: args.started_by,
                argv,
                cwd: std::env::current_dir().unwrap_or_default(),
            },
        );
        let record = Kept::new(record, paths.record.clone(), paths.log.clone(), process);
        if let Err(error) = record.write() {
            say(&format!(
                "write the record {}: {error}",
                paths.record.display()
            ));
            ready_with(&Exit::FAILED);
            return Exit::FAILED;
        }
        logger.route_runtime();
        logger.info(
            "kernel.starting",
            json!({"mount": mount, "pid": std::process::id(), "socket": paths.socket}),
        );
        let failed_start = |failure: Failure| {
            record.fail(&failure, &paths.log);
            say(&format!("start refused: {failure}"));
            logger.error("kernel.start_refused", failure.to_json());
            ready_with(&Exit::FAILED);
            Exit::FAILED
        };

        let health = Health::default();
        for entry in &services {
            health.register(&entry.service.name(), entry.essential, false);
        }
        if main_thread.is_some() {
            health.register(MAIN_THREAD, true, true);
        }
        if openings.store.is_none() && openings.needs_store() {
            match Store::open(&paths.database, openings.store_migrations) {
                Ok(store) => openings.managed_store(store),
                Err(error) => {
                    return failed_start(Failure::new(
                        "store_start_failed",
                        format!("{}: {error}", paths.database.display()),
                        "use a binary that knows this database schema; repair a failed migration before starting again (do not delete the database)",
                    ));
                }
            }
        }
        let store = openings.store.clone();
        let setup = Setup {
            mount: mount.clone(),
            owner: name.clone(),
            graphs: paths.graphs.clone(),
            socket: Some(paths.socket.clone()),
        };
        let kernel = match Kernel::start(openings, setup, health.clone()) {
            Ok(kernel) => kernel,
            Err(failure) => return failed_start(failure),
        };
        let client = kernel.client();
        kernel.log_dirs(logger.component(&format!("{mount}.dirs")));
        record.update(|r| {
            r.graphs = kernel.graphs().to_vec();
            r.graph_locations = kernel.graph_locations();
            r.dirs = kernel.dirs();
            r.incarnation = client.as_ref().map(|c| c.host_incarnation());
        });
        {
            // A load or unload rewrites the record's `dirs` (§4).
            let (held, path) = (record.record.clone(), record.path.clone());
            kernel.on_dirs(move |dirs| {
                let mut record = held.lock().unwrap_or_else(|poison| poison.into_inner());
                record.dirs = dirs;
                if let Err(error) = record.write(&path) {
                    eprintln!("cardo-app: rewrite the record {}: {error}", path.display());
                    return false;
                }
                true
            });
        }

        if process {
            let (signal_tx, signals) = crossbeam_channel::bounded::<String>(1);
            (process::Shutdown::on_signal().arm)(signal_tx);
            forward(signals, trigger_tx.clone(), Trigger::Stop);
        }
        forward(kernel.stop_requests(), trigger_tx.clone(), |reason| {
            Trigger::Stop(format!("{reason} over the wire"))
        });

        let context = |service: &str| Context {
            inner: Arc::new(Inner {
                app: name.clone(),
                mount: mount.clone(),
                service: service.into(),
                paths: paths.clone(),
                client: client.clone(),
                store: store.clone(),
                log: logger.component(&format!("{name}.{service}")),
                stop: StopSignal::default(),
                triggers: trigger_tx.clone(),
                health: health.clone(),
                threads: Mutex::default(),
            }),
        };
        let mut started: Vec<(Box<dyn Service>, Context)> = Vec::new();
        for Entry {
            mut service,
            essential,
        } in services
        {
            let service_name = service.name();
            let ctx = context(&service_name);
            match service.start(&ctx) {
                Ok(()) => {
                    health.set(&service_name, ServiceState::Running, None);
                    started.push((service, ctx));
                }
                Err(failure) if !essential => {
                    health.set(&service_name, ServiceState::Failed, Some(failure.clone()));
                    logger.warn(
                        "service.start_failed",
                        json!({"service": service_name, "essential": false, "failure": failure.to_json()}),
                    );
                    ctx.inner.stop.set();
                    ctx.join_threads();
                }
                Err(failure) => {
                    health.set(&service_name, ServiceState::Failed, Some(failure.clone()));
                    ctx.inner.stop.set();
                    ctx.join_threads();
                    stop_services(&mut started, &health);
                    let _ = kernel.shutdown();
                    return failed_start(Failure::new(
                        &failure.code,
                        format!("service {service_name} did not start: {}", failure.message),
                        failure.fix,
                    ));
                }
            }
        }
        let wire = match kernel.bind(&paths.socket) {
            Ok(wire) => wire,
            Err(failure) => {
                stop_services(&mut started, &health);
                let _ = kernel.shutdown();
                return failed_start(failure);
            }
        };
        forward(wire.ended(), trigger_tx.clone(), |()| {
            Trigger::Stop("the wire ended".into())
        });
        record.update(|r| r.state = State::Serving);
        if let Err(error) = record.write() {
            logger.error("kernel.record_failed", json!({"error": error.to_string()}));
        }
        kernel.set_status(json!({"record": record.snapshot().to_json()}));
        if process {
            process::ready_line(
                &paths.socket,
                json!({"mount": mount, "protocol": record.snapshot().protocol,
                    "graphs": kernel.graphs()}),
            );
        }
        logger.info("kernel.serving", json!({"graphs": kernel.graphs()}));
        if let Some(ready) = &ready {
            let _ = ready.send(Ok(()));
        }

        let lifecycle = Lifecycle {
            mount: mount.clone(),
            triggers,
            health: health.clone(),
            logger: logger.clone(),
            watchdog,
            wire,
            kernel,
            started,
            record,
            lock,
        };
        let Some(main) = main_thread else {
            return lifecycle.wait(None);
        };
        // The main-thread service takes this thread; the wait moves.
        let ctx = context(MAIN_THREAD);
        health.set(MAIN_THREAD, ServiceState::Running, None);
        let (done_tx, done) = crossbeam_channel::bounded(1);
        let stop = ctx.inner.stop.clone();
        let waiting = std::thread::Builder::new()
            .name("cardo-app-lifecycle".into())
            .spawn(move || lifecycle.wait(Some((stop, done))));
        let Ok(waiting) = waiting else {
            eprintln!("cardo-app: could not spawn the lifecycle thread");
            return Exit::FAILED;
        };
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| main(ctx.clone())));
        let trigger = match outcome {
            Ok(Ok(())) => Trigger::Stop("the main-thread service returned".into()),
            Ok(Err(failure)) => Trigger::Service {
                name: MAIN_THREAD.into(),
                failure,
            },
            Err(payload) => Trigger::Service {
                name: MAIN_THREAD.into(),
                failure: Failure::new(
                    "service_panicked",
                    format!(
                        "the main-thread service panicked: {}",
                        panic_message(&*payload)
                    ),
                    "fix the panic the kernel log names, then start the kernel again",
                ),
            },
        };
        let _ = trigger_tx.send(trigger);
        let _ = done_tx.send(());
        waiting.join().unwrap_or(Exit::FAILED)
    }
}

fn usage(name: &str, problem: &str) -> Exit {
    eprintln!("{name}: {problem}");
    eprintln!("usage: {} {}", process::program(), args::STANDARD_USAGE);
    Exit::USAGE
}

/// The refusal for a name no app may take, as one JSON line (§6.2).
fn name_refusal(name: &str) -> Option<Value> {
    let valid = name.chars().next().is_some_and(|c| c.is_ascii_lowercase())
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_');
    let (code, message, fix) = if RESERVED_NAMES.contains(&name) {
        (
            "name_reserved",
            format!("{name:?} is a cardo command or base verb, so it cannot name a kernel"),
            "rename the kernel, for example by adding a word: \"my-run\"".to_string(),
        )
    } else if !valid {
        (
            "name_invalid",
            format!("{name:?} is not a kernel name"),
            "name the kernel with lowercase letters, digits, '-' and '_', starting with a letter"
                .to_string(),
        )
    } else {
        return None;
    };
    Some(
        json!({"ok": false, "error": {"code": code, "message": message,
        "details": {"violations": [{"path": "name", "rule": code, "message": message, "fix": fix}]}}}),
    )
}

/// Forwards each value from `from` as a trigger, on a thread of its own.
fn forward<T: Send + 'static>(
    from: Receiver<T>,
    to: Sender<Trigger>,
    wrap: impl Fn(T) -> Trigger + Send + 'static,
) {
    let _ = std::thread::Builder::new()
        .name("cardo-app-trigger".into())
        .spawn(move || {
            while let Ok(value) = from.recv() {
                if to.send(wrap(value)).is_err() {
                    return;
                }
            }
        });
}

/// Stops started services in reverse order, joining their threads.
fn stop_services(started: &mut Vec<(Box<dyn Service>, Context)>, health: &Health) {
    while let Some((mut service, ctx)) = started.pop() {
        let name = ctx.service().to_string();
        health.set(&name, ServiceState::Stopping, None);
        ctx.inner.stop.set();
        service.stop();
        ctx.join_threads();
        health.set(&name, ServiceState::Stopped, None);
    }
}

pub(crate) struct Mode {
    /// The real process: signals, the ready line, the panic hook.
    pub(crate) process: bool,
    pub(crate) triggers: (Sender<Trigger>, Receiver<Trigger>),
    /// Told once the app serves (`Ok`) or its start ended (`Err(code)`).
    pub(crate) ready: Option<Sender<Result<(), i32>>>,
}

/// The serving app, waiting for a reason to stop.
struct Lifecycle {
    mount: String,
    triggers: Receiver<Trigger>,
    health: Health,
    logger: Logger,
    watchdog: Duration,
    wire: kernel::Wire,
    kernel: Kernel,
    started: Vec<(Box<dyn Service>, Context)>,
    record: Kept,
    lock: Lock,
}

impl Lifecycle {
    fn wait(mut self, main: Option<(StopSignal, Receiver<()>)>) -> Exit {
        let reason: Result<String, Failure> = loop {
            match self.triggers.recv() {
                Ok(Trigger::Stop(reason)) => break Ok(reason),
                Ok(Trigger::Service { name, failure }) if self.health.essential(&name) => {
                    break Err(Failure::new(
                        &failure.code,
                        format!("essential service {name} failed: {}", failure.message),
                        failure.fix,
                    ));
                }
                Ok(Trigger::Service { name, failure }) => {
                    self.logger.warn(
                        "service.failed",
                        json!({"service": name, "essential": false, "failure": failure.to_json()}),
                    );
                }
                Err(_) => break Ok("every trigger ended".into()),
            }
        };
        let said = match &reason {
            Ok(reason) => reason.clone(),
            Err(failure) => failure.to_string(),
        };
        eprintln!("{}: stopping: {said}", self.mount);
        self.logger.info("kernel.stopping", json!({"reason": said}));
        let guard = process::watchdog(said, self.watchdog);
        self.wire.stop();
        let wire = self.wire.join();
        if let Some((stop, done)) = main {
            self.health.set(MAIN_THREAD, ServiceState::Stopping, None);
            stop.set();
            let _ = done.recv();
            self.health.set(MAIN_THREAD, ServiceState::Stopped, None);
        }
        stop_services(&mut self.started, &self.health);
        let owner = self.kernel.shutdown();
        drop(guard);
        let failure = reason.err().or(wire.err()).or(owner.err());
        let exit = match failure {
            None => {
                if let Err(error) = std::fs::remove_file(&self.record.path) {
                    self.logger.warn(
                        "kernel.record_remove_failed",
                        json!({"error": error.to_string()}),
                    );
                }
                self.logger.info("kernel.stopped", json!({}));
                Exit::OK
            }
            Some(failure) => {
                self.record.fail(&failure, self.logger.path());
                self.logger.error("kernel.failed", failure.to_json());
                eprintln!("{}: failed: {failure}", self.mount);
                Exit::FAILED
            }
        };
        // The record is settled before another start can take the lock.
        drop(self.lock);
        exit
    }
}

/// The record this process holds, and the copy the panic hook writes.
struct Kept {
    record: Arc<Mutex<Record>>,
    path: PathBuf,
}

static PANIC_RECORD: Mutex<Option<(Arc<Mutex<Record>>, PathBuf, PathBuf)>> = Mutex::new(None);

impl Kept {
    fn new(record: Record, path: PathBuf, log: PathBuf, process: bool) -> Kept {
        let record = Arc::new(Mutex::new(record));
        if process {
            *PANIC_RECORD
                .lock()
                .unwrap_or_else(|poison| poison.into_inner()) =
                Some((record.clone(), path.clone(), log));
            install_panic_hook();
        }
        Kept { record, path }
    }

    fn snapshot(&self) -> Record {
        self.record
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
    }

    fn update(&self, change: impl FnOnce(&mut Record)) {
        change(
            &mut self
                .record
                .lock()
                .unwrap_or_else(|poison| poison.into_inner()),
        );
    }

    fn write(&self) -> std::io::Result<()> {
        self.snapshot().write(&self.path)
    }

    fn fail(&self, failure: &Failure, log: &std::path::Path) {
        self.update(|r| {
            r.state = State::Failed;
            r.failure = Some(RecordFailure {
                at: now(),
                code: failure.code.clone(),
                message: failure.message.clone(),
                fix: failure.fix.clone(),
                log: log.to_path_buf(),
            });
        });
        if let Err(error) = self.write() {
            eprintln!(
                "cardo-app: write the failed record {}: {error}",
                self.path.display()
            );
        }
    }
}

/// A panic on the owner thread outside the handler boundary ends the
/// process (the runtime exits); this writes the reason into the record
/// first. Chains the hook that was there before.
fn install_panic_hook() {
    static INSTALLED: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    INSTALLED.get_or_init(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let owner = std::thread::current().name() == Some("cardo-owner");
            if owner && !cardo_runtime::guard::in_guarded() {
                let held = PANIC_RECORD
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .clone();
                if let Some((record, path, log)) = held {
                    let payload = panic_message(info.payload());
                    let at = info
                        .location()
                        .map(|at| format!(" at {}:{}:{}", at.file(), at.line(), at.column()))
                        .unwrap_or_default();
                    let mut record = record
                        .lock()
                        .unwrap_or_else(|poison| poison.into_inner())
                        .clone();
                    record.state = State::Failed;
                    record.failure = Some(RecordFailure {
                        at: now(),
                        code: "owner_panicked".into(),
                        message: format!("the owner thread panicked{at}: {payload}"),
                        fix:
                            "read the kernel log for the panic, fix it, then start the kernel again"
                                .into(),
                        log,
                    });
                    let _ = record.write(&path);
                }
            }
            previous(info);
        }));
    });
}
