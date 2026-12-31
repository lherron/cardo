//! Application startup, runtime ownership, and terminal records.

use super::*;

/// Process policies for [`App::run_with`]. Default values match [`App::run`].
#[derive(Default)]
pub struct RunOptions {
    /// Wait for a held instance lock for up to this long.
    pub lock_wait: Option<Duration>,
    /// Print the ready line to stderr instead of stdout.
    pub ready_on_stderr: bool,
    /// Deliver SIGINT or SIGTERM to this receiver instead of triggering a
    /// kernel stop. The recipient is responsible for requesting shutdown.
    pub signal: Option<Sender<String>>,
}

impl<R: Rules + Send + 'static> App<R>
where
    R::Edit: Send,
{
    /// Runs the app in the foreground until it stops
    /// (`docs/cardo-lattice-v1.md` §9.1).
    pub fn run(self) -> Exit {
        self.run_with(RunOptions::default())
    }

    /// Runs the same foreground lifecycle with custom process policies.
    pub fn run_with(self, options: RunOptions) -> Exit {
        self.run_reporting_start(options, None)
    }

    /// As [`run_with`](Self::run_with), calling `report` with the exit code and
    /// the error, `{code, message, details}`, of a start that fails before it
    /// serves. A usage error is printed and not reported.
    pub fn run_reporting_start(
        mut self,
        options: RunOptions,
        report: Option<&dyn Fn(i32, Value)>,
    ) -> Exit {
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
        let args = self.resolve_root(args);
        if self.argv.is_empty() {
            self.argv = std::env::args().collect();
        }
        let triggers = crossbeam_channel::unbounded();
        self.serve(
            args,
            Mode {
                process: Some(options),
                triggers,
                ready: None,
            },
            report,
        )
    }

    /// The whole lifecycle; [`run`](Self::run) and [`test::start`] differ
    /// only in `mode`.
    pub(crate) fn serve(self, args: Args, mode: Mode, report: Option<&dyn Fn(i32, Value)>) -> Exit {
        let App {
            name,
            build,
            mut openings,
            services,
            main_thread,
            main_thread_twice,
            argv,
            watchdog,
            private_graph_locks,
            ..
        } = self;
        let Mode {
            mut process,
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
            if let Some(report) = report {
                let error = refusal["error"].clone();
                eprintln!(
                    "{}: {}",
                    error["code"].as_str().unwrap_or_default(),
                    error["message"].as_str().unwrap_or_default()
                );
                report(Exit::FAILED.0, error);
            } else {
                eprintln!("{refusal}");
            }
            ready_with(&Exit::FAILED);
            return Exit::FAILED;
        }
        let say = |message: &str| eprintln!("{mount}: {message}");
        let fail = |exit: Exit, failure: Failure| {
            if let Some(report) = report {
                let refusal = failure.refusal("mount");
                report(
                    exit.0,
                    json!({
                        "code": refusal.code,
                        "message": refusal.message,
                        "details": refusal.details,
                    }),
                );
            }
            ready_with(&exit);
            exit
        };
        let io_failure = |message: String| {
            say(&message);
            fail(
                Exit::FAILED,
                Failure::new(
                    "start_unavailable",
                    message,
                    "check permissions and free space at the kernel root",
                ),
            )
        };
        let paths = match Paths::for_start(&name, &args) {
            Ok(paths) => paths,
            Err(failure) => {
                say(&format!("start refused: {failure}"));
                return fail(Exit::FAILED, failure);
            }
        };
        let socket_dir = paths.socket.parent().map(PathBuf::from).unwrap_or_default();
        for dir in [
            &paths.run,
            &kernels_dir(&paths.root),
            &paths.graphs,
            &paths.logs,
            &socket_dir,
        ] {
            if let Err(error) = std::fs::create_dir_all(dir) {
                return io_failure(format!("create {}: {error}", dir.display()));
            }
        }
        // The lock first: a start that does not get it writes nothing.
        let lock_wait = process.as_ref().and_then(|options| options.lock_wait);
        let acquired = match lock_wait {
            Some(bound) => Lock::acquire_wait(&paths.socket, bound),
            None => Lock::acquire(&paths.socket),
        };
        let lock = match acquired {
            Ok(lock) => lock,
            Err(error) => {
                let held = matches!(error, LockError::Held(_));
                let message = if held && lock_wait.is_some() {
                    match Record::read(&paths.record) {
                        Ok(record) if record.socket == paths.socket && record.is_live() => {
                            format!("{error} (pid {}); not starting", record.pid)
                        }
                        _ => format!("{error} (holder pid unavailable); not starting"),
                    }
                } else {
                    format!(
                        "{error}; {}",
                        if held { "not starting" } else { "cannot start" }
                    )
                };
                say(&message);
                let failure = Failure::new(
                    if held {
                        "mount_locked"
                    } else {
                        "lock_unavailable"
                    },
                    format!("{mount} at {}: {message}", paths.socket.display()),
                    "inspect the instance lock and registry record",
                );
                return fail(Exit(error.exit_code()), failure);
            }
        };
        // Until the lock is acquired there is nothing to shut down. A signal
        // can interrupt the wait with its default process behavior.
        let custom_signal = process.as_mut().and_then(|options| options.signal.take());
        let forward_signals = process.is_some() && custom_signal.is_none();
        if let Some(signal) = custom_signal {
            (process::Shutdown::on_signal().arm)(signal);
        }
        if let Ok(live) = Record::read(&paths.record)
            && live.socket != paths.socket
            && live.is_live()
        {
            let message = format!(
                "mount {mount} is live at pid {} on {}; not starting",
                live.pid,
                live.socket.display()
            );
            say(&message);
            drop(lock);
            return fail(
                Exit::LOCKED,
                Failure::new("mount_locked", message, "choose a different instance name"),
            );
        }
        let logger = match Logger::open(&paths.log, &mount) {
            Ok(logger) => logger,
            Err(error) => {
                return io_failure(format!("open the log {}: {error}", paths.log.display()));
            }
        };
        let mut record = Record::new(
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
        record.build = build;
        record.log = Some(paths.log.clone());
        let record = Kept::new(
            record,
            paths.record.clone(),
            paths.log.clone(),
            process.is_some(),
        );
        if let Err(error) = record.write() {
            return io_failure(format!(
                "write the record {}: {error}",
                paths.record.display()
            ));
        }
        logger.route_runtime();
        // Only for a process this app owns, never one that embeds a test host.
        if process.is_some()
            && let Some((from, to)) = crate::process::raise_open_file_limit()
        {
            logger.info("open_file_limit.raised", json!({"from": from, "to": to}));
        }
        logger.info(
            "kernel.starting",
            json!({"mount": mount, "pid": std::process::id(), "socket": paths.socket}),
        );
        let failed_start = |failure: Failure| {
            record.fail(&failure, &paths.log);
            say(&format!("start refused: {failure}"));
            logger.error("kernel.start_refused", failure.to_json());
            fail(Exit::FAILED, failure)
        };

        if main_thread_twice {
            return failed_start(Failure::new(
                "main_thread_conflict",
                "the app declares two main-thread services",
                "call .main_thread once; run other work in a service or on Context::spawn",
            ));
        }

        let health = Health::default();
        for entry in &services {
            health.register(&entry.service.name(), entry.essential, false);
        }
        if main_thread.is_some() {
            health.register(MAIN_THREAD, true, true);
        }
        #[cfg(feature = "store")]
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
        if private_graph_locks {
            openings.graph_locks(paths.root.join("run/cardo/locks"));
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

        if forward_signals {
            let (signal_tx, signals) = crossbeam_channel::bounded::<String>(1);
            (process::Shutdown::on_signal().arm)(signal_tx);
            forward(signals, trigger_tx.clone(), Trigger::Stop);
        }
        if process.is_some() && args.stop_on_stdin_eof {
            let (stdin_tx, stdin) = crossbeam_channel::bounded(1);
            (process::Shutdown::on_stdin_eof().arm)(stdin_tx);
            forward(stdin, trigger_tx.clone(), Trigger::Stop);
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
        if let Some(options) = process {
            let extra = json!({"mount": mount, "protocol": record.snapshot().protocol,
                "graphs": kernel.graphs()});
            if options.ready_on_stderr {
                process::write_ready_line(std::io::stderr().lock(), &paths.socket, extra);
            } else {
                process::ready_line(&paths.socket, extra);
            }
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
        // The trigger sets the stop signal, and the watchdog bounds the join.
        ctx.join_threads();
        let _ = done_tx.send(());
        waiting.join().unwrap_or(Exit::FAILED)
    }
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
    pub(crate) process: Option<RunOptions>,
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
