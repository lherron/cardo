use super::*;
use cardo_runtime::service::*;
use std::sync::Weak;

fn construct<R: Rules + Send + 'static>(
    mut openings: Openings<R>,
    shared: &Arc<AppShared>,
    name: &str,
    bundle: Arc<Bundle>,
) -> Result<OwnerInstance, Failure>
where
    R::Edit: Send,
{
    let mut setup = shared.setup.clone();
    if shared.routed {
        setup.graphs = shared.graphs_directory(name);
    }
    setup.owner = name.into();
    let calls = shared.calls.clone();
    let store = shared.store.clone();
    let keys = || Keys::lazy(shared.keys.clone());
    normalize_long(&mut openings)?;
    shared.check_openings(&openings, &bundle)?;
    for handler in &shared.long {
        if openings
            .long
            .iter()
            .any(|child| child.declaration.name == handler.declaration.name)
            || openings
                .bindings
                .iter()
                .any(|child| child.name == handler.declaration.name)
        {
            return Err(Failure::new(
                "duplicate_operation",
                &handler.declaration.name,
                "provide one implementation per owner",
            ));
        }
        openings.long.push(handler.clone());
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
    let owner_calls = calls.for_owner(name, adapter.announcer());
    let long_client = Arc::new(OnceLock::new());
    for long in &openings.long {
        adapter.call_worker(
            long.declaration.name.clone(),
            long.worker(
                owner_calls.clone(),
                long_client.clone(),
                openings.limits.long_calls,
            ),
        );
    }
    adapter.owner_name(name);
    adapter.graphs_directory(setup.graphs.clone());
    if let Some(locks) = &shared.graph_locks {
        adapter.graph_locks(locks);
    }
    shared.attach_registry(&mut adapter, &bundle, openings.limits.worker_call)?;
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
    shared.attach_workers(&mut adapter)?;
    let announcer = adapter.announcer();
    let ingest_diagnostics = adapter.ingest_diagnostics();
    let feed_waker = adapter.ingest_waker();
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
    let app_written = openings
        .graphs
        .iter()
        .filter(|graph| graph.app_written)
        .map(|graph| graph.graph.clone())
        .collect();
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
        if restore {
            open["source"] = json!(path);
        } else if let Some(initial) = &spec.initial {
            open["initial"] = initial.clone();
        }
        let opened = send(&client, "document.open", open);
        if let Err(failed) = opened {
            let fix = if !restore && spec.initial.is_some() {
                "fix the initial document the kernel gives this graph".into()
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

    let instance = OwnerInstance(Arc::new(OwnerState {
        owner: Mutex::new(Some(owner)),
        announcer,
        client,
        shared: Arc::downgrade(shared),
        report: Mutex::new(None),
        feeds: Mutex::new(Some(crate::feed::FeedWakes::start(
            openings.feeds,
            feed_waker,
        ))),
        graphs,
        app_written,
        ingest_diagnostics,
    }));
    Ok(instance)
}

pub(super) fn normalize_long<R: Rules + Send + 'static>(
    openings: &mut Openings<R>,
) -> Result<(), Failure>
where
    R::Edit: Send,
{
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
    Ok(())
}

fn dispatch_failure(failure: DispatchFailure) -> Failure {
    Failure::new(
        &failure.code,
        failure.message,
        "read the named refusal and correct the owner composition",
    )
}

/// One running owner. Clones are handles on the same owner; it stops when
/// [`shutdown`](Self::shutdown) is called or the last handle is dropped.
#[derive(Clone)]
pub struct OwnerInstance(pub(super) Arc<OwnerState>);
pub(super) struct OwnerState {
    owner: Mutex<Option<RuntimeOwner>>,
    announcer: cardo_runtime::core_adapter::Announcer,
    shared: Weak<AppShared>,
    client: KernelClient,
    report: Mutex<Option<Result<ShutdownReport, Failure>>>,
    feeds: Mutex<Option<crate::feed::FeedWakes>>,
    pub(super) graphs: Vec<String>,
    pub(super) app_written: BTreeSet<String>,
    pub(super) ingest_diagnostics: cardo_runtime::ingest::Diagnostics,
}
impl OwnerState {
    fn stop(&self) -> Result<ShutdownReport, Failure> {
        let mut report = self.report.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(report) = &*report {
            return report.clone();
        }
        self.feeds.lock().unwrap_or_else(|p| p.into_inner()).take();
        let owner = self
            .owner
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .expect("owner joined once");
        let result = owner
            .join()
            .map_err(|e| Failure::new("owner_shutdown_failed", e.message, "read the owner log"));
        *report = Some(result.clone());
        result
    }
    fn active(&self) -> bool {
        self.owner
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some()
    }
}
impl Drop for OwnerState {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}
impl OwnerInstance {
    /// An in-process client of this owner.
    pub fn client(&self, role: ClientRole) -> KernelClient {
        self.0
            .owner
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map_or_else(|| self.0.client.clone(), |owner| owner.client(role))
    }
    /// Stops the owner and joins it. A later call on another handle answers the
    /// same report.
    pub fn shutdown(self) -> Result<ShutdownReport, Failure> {
        let shared = self.0.shared.upgrade();
        let _gate = shared
            .as_ref()
            .map(|shared| shared.gate.lock().unwrap_or_else(|p| p.into_inner()));
        self.0.stop()
    }
}

pub(super) struct Bundle {
    registry: cardo_core::Registry,
    declarations: BTreeMap<String, ProviderDeclarations>,
    processes: BTreeMap<String, Arc<crate::dir::process::HandlerProcess>>,
    endpoints: BTreeMap<String, cardo_runtime::core_adapter::WorkerFactory>,
}
impl Bundle {
    fn endpoints(&self) -> BTreeMap<String, cardo_runtime::core_adapter::WorkerFactory> {
        self.endpoints.clone()
    }
}
pub(super) struct AppShared {
    gate: Mutex<()>,
    bundle: Mutex<Arc<Bundle>>,
    candidate: Mutex<Option<Arc<Bundle>>>,
    owners: Mutex<BTreeMap<String, Weak<OwnerState>>>,
    pub(super) setup: Setup,
    pub(super) dirs: Arc<Dirs>,
    external: Mutex<Option<KernelClient>>,
    calls: crate::calls::Calls,
    store: Option<cardo_store::Store>,
    keys: Arc<dyn Fn() -> Option<cardo_store::Store> + Send + Sync>,
    stop: Sender<String>,
    routed: bool,
    limits: Limits,
    build_directories: Vec<PathBuf>,
    graph_locks: Option<PathBuf>,
    ledger_sources: cardo_runtime::ledger::LedgerSources,
    long: Vec<crate::Long>,
    stopped: std::sync::atomic::AtomicBool,
}
impl AppShared {
    pub(super) fn new<R: Rules + Send + 'static>(
        openings: &Openings<R>,
        setup: Setup,
        dirs: Arc<Dirs>,
        calls: crate::calls::Calls,
        store: Option<cardo_store::Store>,
        keys: Arc<dyn Fn() -> Option<cardo_store::Store> + Send + Sync>,
        stop: Sender<String>,
    ) -> Arc<Self>
    where
        R::Edit: Send,
    {
        let routed = openings.owners.is_some();
        let limits = openings.limits.clone();
        let long = if routed {
            openings.long.clone()
        } else {
            Vec::new()
        };
        let registry =
            CoreAdapter::<CoreRules>::new(|| CoreRules, decode_core_edits, limits.worker_call)
                .registry_catalog();
        Arc::new(Self {
            gate: Mutex::new(()),
            bundle: Mutex::new(Arc::new(Bundle {
                registry,
                declarations: BTreeMap::new(),
                processes: BTreeMap::new(),
                endpoints: BTreeMap::new(),
            })),
            candidate: Mutex::new(None),
            owners: Mutex::new(BTreeMap::new()),
            setup,
            dirs,
            external: Mutex::default(),
            calls,
            store,
            keys,
            stop,
            routed,
            limits,
            build_directories: openings.dirs.clone(),
            graph_locks: openings.graph_locks.clone(),
            ledger_sources: openings.ledger_sources.clone(),
            long,
            stopped: std::sync::atomic::AtomicBool::new(false),
        })
    }
    pub(super) fn attach_external<R: Rules + Send + 'static>(
        self: &Arc<Self>,
        adapter: &mut CoreAdapter<R>,
    ) -> Result<(), Failure>
    where
        R::Edit: Send,
    {
        let mut bundle = self.bundle.lock().unwrap_or_else(|p| p.into_inner());
        *bundle = Arc::new(Bundle {
            registry: adapter.registry_catalog(),
            declarations: BTreeMap::new(),
            processes: BTreeMap::new(),
            endpoints: BTreeMap::new(),
        });
        let bundle = bundle.clone();
        self.attach_registry(adapter, &bundle, self.limits.worker_call)?;
        self.attach_workers(adapter)
    }

    pub(super) fn enroll_external(&self, client: KernelClient) {
        *self.external.lock().unwrap_or_else(|p| p.into_inner()) = Some(client);
    }

    fn attach_registry<R: Rules + Send + 'static>(
        self: &Arc<Self>,
        adapter: &mut CoreAdapter<R>,
        bundle: &Bundle,
        worker_call: Duration,
    ) -> Result<(), Failure>
    where
        R::Edit: Send,
    {
        let shared = self.clone();
        adapter.provider_reads(Arc::new(move |snapshot| shared.provider_reads(snapshot)));
        let coordinator = self.clone();
        adapter.app_registry(
            bundle.registry.clone(),
            Arc::new(move |command| coordinator.activate(command)),
        );
        adapter
            .app_endpoints(&bundle.endpoints())
            .map_err(dispatch_failure)?;
        adapter.graph_validator(self.rules(worker_call));
        let dirs = self.dirs.clone();
        adapter.pending_programs(Arc::new(move || dirs.pending_programs()));
        Ok(())
    }

    fn attach_workers<R: Rules + Send + 'static>(
        &self,
        adapter: &mut CoreAdapter<R>,
    ) -> Result<(), Failure>
    where
        R::Edit: Send,
    {
        adapter
            .ready_app_workers(self.routed)
            .map_err(dispatch_failure)?;
        let directories: BTreeSet<_> = self
            .build_directories
            .iter()
            .cloned()
            .chain(self.dirs.records().into_iter().map(|dir| dir.path))
            .collect();
        adapter.derived_directories(&directories.into_iter().collect::<Vec<_>>());
        Ok(())
    }

    fn current(&self) -> Arc<Bundle> {
        self.bundle
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }
    pub(super) fn announce(&self, kind: cardo_runtime::core_adapter::Announcement, detail: Value) {
        let owners: Vec<_> = self
            .owners
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .filter_map(Weak::upgrade)
            .filter(|owner| owner.active())
            .collect();
        for owner in owners {
            owner.announcer.announce(kind, detail.clone());
        }
    }
    pub(super) fn snapshot(&self) -> Arc<cardo_core::RegistrySnapshot> {
        self.current().registry.snapshot()
    }
    fn graphs_directory(&self, owner: &str) -> PathBuf {
        self.setup
            .graphs
            .parent()
            .unwrap_or(&self.setup.graphs)
            .join("owners")
            .join(owner)
            .join("graphs")
    }
    pub(super) fn enable_initial(&self, declarations: Value) -> Result<(), Failure> {
        self.activate(KernelCommand {
            provider_directory: None,
            connection: None,
            caller: None,
            operation: "registry.enable".into(),
            arguments: declarations,
            persistence: None,
            cause: None,
        })
        .map(drop)
        .map_err(dispatch_failure)
    }
    fn check_openings<R: Rules + Send + 'static>(
        &self,
        openings: &Openings<R>,
        bundle: &Bundle,
    ) -> Result<(), Failure>
    where
        R::Edit: Send,
    {
        if self.routed
            && (!openings.dirs.is_empty()
                || !openings.own_dirs.is_empty()
                || openings.python.is_some()
                || openings.own_requirements.is_some()
                || !openings.command_vars.is_empty()
                || openings.owners.is_some()
                || openings.store.is_some())
        {
            return Err(Failure::new(
                "invalid_input",
                "owner Openings introduces App-owned configuration",
                "declare modules, Python, store and routing on the App",
            ));
        }
        for value in &openings.providers {
            let declarations = ProviderDeclarations::from_json(value)
                .map_err(|e| dispatch_failure(cardo_runtime::core_adapter::refused(e)))?;
            if bundle.declarations.get(&declarations.provider) != Some(&declarations) {
                return Err(Failure::new(
                    "invalid_input",
                    format!(
                        "owner declarations do not match App provider {}",
                        declarations.provider
                    ),
                    "admit matching declarations through the App provider opening before starting owners",
                ));
            }
        }
        Ok(())
    }
    pub(super) fn start_owner<R: Rules + Send + 'static>(
        self: &Arc<Self>,
        name: &str,
        openings: Openings<R>,
    ) -> Result<OwnerInstance, Failure>
    where
        R::Edit: Send,
    {
        if name.trim().is_empty() || name.contains('/') || name == "." || name == ".." {
            return Err(Failure::new(
                "invalid_input",
                "owner name must be a nonblank address",
                "give the owner a stable name without path separators",
            ));
        }
        let _gate = self.gate.lock().unwrap_or_else(|p| p.into_inner());
        if self
            .owners
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(name)
            .and_then(Weak::upgrade)
            .is_some_and(|owner| owner.active())
        {
            return Err(Failure::new(
                "invalid_input",
                format!("owner {name} is already active"),
                "reuse its instance or stop it before revival",
            ));
        }
        if self.stopped.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(Failure::new(
                "owner_unavailable",
                "App is stopping",
                "start a fresh App",
            ));
        }
        let instance = construct(openings, self, name, self.current())?;
        self.owners
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(name.into(), Arc::downgrade(&instance.0));
        Ok(instance)
    }
    /// The owner that `client` speaks to, whatever name a router gives it.
    pub(super) fn owner_of(&self, client: &KernelClient) -> Option<Arc<OwnerState>> {
        self.owners
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .filter_map(Weak::upgrade)
            .find(|owner| owner.client.host_incarnation() == client.host_incarnation())
    }
    pub(super) fn shutdown_owners(&self) -> Result<(), Failure> {
        let _gate = self.gate.lock().unwrap_or_else(|p| p.into_inner());
        self.stopped
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let owners: Vec<_> = self
            .owners
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .filter_map(Weak::upgrade)
            .collect();
        for owner in owners {
            owner.stop()?;
        }
        Ok(())
    }
    pub(super) fn commands(
        self: &Arc<Self>,
        single: Option<&OwnerInstance>,
    ) -> Arc<dyn crate::parts::DirectoryCommands> {
        match single {
            Some(instance) => Arc::new(instance.client(ClientRole::Owner)),
            None => self.clone(),
        }
    }
    fn for_snapshot(&self, snapshot: &Arc<cardo_core::RegistrySnapshot>) -> Option<Arc<Bundle>> {
        let serving = self.current();
        if Arc::ptr_eq(&serving.registry.snapshot(), snapshot) {
            return Some(serving);
        }
        self.candidate
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .filter(|candidate| Arc::ptr_eq(&candidate.registry.snapshot(), snapshot))
            .cloned()
    }
    fn provider_reads(
        &self,
        snapshot: Arc<cardo_core::RegistrySnapshot>,
    ) -> cardo_runtime::derived::ProviderReads {
        match self.for_snapshot(&snapshot) {
            Some(bundle) => Dirs::reads_from(snapshot, bundle.processes.clone()),
            None => cardo_runtime::derived::ProviderReads::default(),
        }
    }
    fn rules(self: &Arc<Self>, timeout: Duration) -> cardo_core::graph::GraphValidator {
        let shared = self.clone();
        Dirs::rules_from(
            Arc::new(move |context| {
                shared
                    .for_snapshot(context.snapshot())
                    .map(|bundle| bundle.processes.clone())
                    .unwrap_or_default()
            }),
            timeout,
        )
    }
    pub(super) fn catalog(&self) -> Value {
        let snapshot = self.snapshot();
        let mut catalog = cardo_runtime::core_adapter::discovery::project(
            &snapshot,
            cardo_runtime::core_adapter::discovery::RingBound {
                events: self.limits.ring_events,
                bytes: self.limits.ring_bytes,
            },
        );
        cardo_runtime::core_adapter::discovery::protocol3(
            &mut catalog,
            &snapshot,
            self.limits.batch_seconds,
        );
        catalog["sources"] = self.ledger_sources.discovery(&catalog["ring"]);
        catalog["feeds"] = json!([]);
        catalog
    }
    pub(super) fn activate(&self, command: KernelCommand) -> Result<Value, DispatchFailure> {
        let _gate = self.gate.lock().unwrap_or_else(|p| p.into_inner());
        if self.stopped.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(DispatchFailure {
                code: "owner_unavailable".into(),
                message: "App is stopping".into(),
                details: json!({}),
            });
        }
        let before = self.current();
        let mut registry = before.registry.clone();
        let mut declarations = before.declarations.clone();
        let mut processes = before.processes.clone();
        let mut endpoints = before.endpoints.clone();
        let enabled = command.operation != "registry.disable";
        let provider = if enabled {
            let declaration =
                ProviderDeclarations::from_json(&command.arguments).map_err(|error| {
                    cardo_runtime::core_adapter::activation_rooted(
                        cardo_runtime::core_adapter::refused(error),
                        &command.arguments,
                    )
                })?;
            cardo_runtime::core_adapter::refuse_built_in_names(&declaration)?;
            let provider = declaration.provider.clone();
            if command.operation == "registry.reload" {
                registry
                    .reload_with_directory(declaration.clone(), command.provider_directory)
                    .map_err(|error| {
                        cardo_runtime::core_adapter::activation_rooted(
                            cardo_runtime::core_adapter::refused(error),
                            &command.arguments,
                        )
                    })?;
            } else {
                registry
                    .enable_with_directory(declaration.clone(), command.provider_directory)
                    .map_err(|error| {
                        cardo_runtime::core_adapter::activation_rooted(
                            cardo_runtime::core_adapter::refused(error),
                            &command.arguments,
                        )
                    })?;
            }
            declarations.insert(provider.clone(), declaration);
            if let Some(endpoint) = self.dirs.staged_endpoint(&provider) {
                endpoints.insert(provider.clone(), endpoint);
            } else {
                endpoints.remove(&provider);
            }

            if let Some(process) = self.dirs.candidate_process(&provider) {
                processes.insert(provider.clone(), process);
            } else {
                processes.remove(&provider);
            }
            provider
        } else {
            let provider = command.arguments["provider"]
                .as_str()
                .ok_or_else(|| DispatchFailure {
                    code: "invalid_input".into(),
                    message: "provider required".into(),
                    details: json!({}),
                })?
                .to_owned();
            registry
                .disable(&provider)
                .map_err(cardo_runtime::core_adapter::refused)?;
            declarations.remove(&provider);
            processes.remove(&provider);
            endpoints.remove(&provider);
            provider
        };
        let candidate = Arc::new(Bundle {
            registry,
            declarations,
            processes,
            endpoints,
        });
        let worker = candidate.endpoints().remove(&provider);
        let update = Arc::new(RegistryUpdate {
            cause: command
                .cause
                .as_ref()
                .and_then(|value| serde_json::from_value(value.clone()).ok())
                .unwrap_or_else(uuid::Uuid::new_v4),
            registry: candidate.registry.clone(),
            provider: provider.clone(),
            worker,
            enabled,
            reload: command.operation == "registry.reload",
            deadline: Instant::now() + self.limits.worker_call,
            abandoned: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        });
        *self.candidate.lock().unwrap_or_else(|p| p.into_inner()) = Some(candidate.clone());
        let mut owners: Vec<_> = self
            .owners
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter_map(|(name, owner)| {
                owner
                    .upgrade()
                    .filter(|owner| owner.active())
                    .map(|owner| (name.clone(), owner.client.clone()))
            })
            .collect();
        if let Some(client) = self
            .external
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        {
            owners.push((self.setup.owner.clone(), client));
        }
        for (name, owner) in &owners {
            if let Err(mut failure) =
                owner.registry_phase(RegistryPhase::Prepare(Arc::new(RegistryUpdate {
                    deadline: Instant::now() + self.limits.worker_call,
                    ..(*update).clone()
                })))
            {
                failure.details["owner"] = json!(name);
                update
                    .abandoned
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                for (_, owner) in &owners {
                    owner.abort_registry();
                }
                *self.candidate.lock().unwrap_or_else(|p| p.into_inner()) = None;
                return Err(failure);
            }
        }
        for (name, owner) in &owners {
            if let Err(mut failure) = owner.registry_phase(RegistryPhase::Check) {
                failure.details["owner"] = json!(name);
                update
                    .abandoned
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                for (_, owner) in &owners {
                    owner.abort_registry();
                }
                *self.candidate.lock().unwrap_or_else(|p| p.into_inner()) = None;
                return Err(failure);
            }
        }
        // The existing sequential persistence semantics are fatal after commit starts.
        for (_, owner) in &owners {
            if let Err(failure) = owner.registry_phase(RegistryPhase::Commit) {
                let _ = self.stop.send(format!(
                    "fatal registry migration persistence: {}",
                    failure.message
                ));
                return Err(failure);
            }
        }
        *self.bundle.lock().unwrap_or_else(|p| p.into_inner()) = candidate.clone();
        for (_, owner) in &owners {
            if let Err(failure) = owner.registry_phase(RegistryPhase::Publish) {
                let _ = self
                    .stop
                    .send(format!("fatal registry publication: {}", failure.message));
                return Err(failure);
            }
        }
        *self.candidate.lock().unwrap_or_else(|p| p.into_inner()) = None;
        for (_, owner) in &owners {
            owner.registry_phase(RegistryPhase::Release)?;
        }
        Ok(json!({"generation":candidate.registry.generation()}))
    }
}
impl crate::parts::DirectoryCommands for AppShared {
    fn command(&self, command: KernelCommand) -> Result<Value, crate::parts::Failed> {
        if command.operation == "registry.discover" {
            return Ok(self.catalog());
        }
        self.activate(command).map_err(|failure| {
            crate::parts::Failed::Outcome(RequestOutcome::Command(CommandOutcome::Refused {
                failure,
            }))
        })
    }
    fn routed(&self) -> bool {
        self.routed
    }
}
impl OwnerControl {
    /// Starts an owner named `name` with openings of its own: graphs, rules,
    /// format, feeds, derived work. The kernel's providers, modules and store
    /// are shared, so `openings` may not introduce any
    /// (`docs/cardo-lattice-v1.md` §9.2.2).
    pub fn start_owner<R: Rules + Send + 'static>(
        &self,
        name: &str,
        openings: Openings<R>,
    ) -> Result<OwnerInstance, Failure>
    where
        R::Edit: Send,
    {
        self.shared
            .as_ref()
            .ok_or_else(|| {
                Failure::new(
                    "invalid_input",
                    "OwnerControl has no running App",
                    "use the control provided to App::owners",
                )
            })?
            .start_owner(name, openings)
    }
}
