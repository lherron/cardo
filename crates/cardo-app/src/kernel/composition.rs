use super::*;
use cardo_runtime::service::*;
use std::sync::Weak;

mod registry;
use registry::Bundle;

fn construct<R: Rules + Send + 'static>(
    mut openings: Openings<R>,
    shared: &Arc<AppShared>,
    name: &str,
    bundle: Arc<Bundle>,
) -> Result<OwnerInstance, Failure>
where
    R::Edit: Send,
{
    let graphs_dir = if shared.routed {
        owner_graphs_directory(&shared.setup.graphs, name)
    } else {
        shared.setup.graphs.clone()
    };
    prepare_openings(&mut openings)?;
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
            .bind(binding.into_binding_with_context(shared.store.clone(), openings.jobs.clone()))
            .map_err(|failure| {
                Failure::new(
                    &failure.code,
                    format!("two handlers for {}", failure.message),
                    "bind one handler per operation",
                )
            })?;
    }
    let owner_calls = shared.calls.for_owner(name, adapter.announcer());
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
    adapter.graphs_directory(graphs_dir.clone());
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
    #[cfg(feature = "store")]
    if let Some(store) = &shared.store {
        adapter.subscriptions(store.subscriptions().clone());
    }
    for compose in openings.compose {
        compose(&mut adapter);
    }
    bind_feeds(
        &mut adapter,
        &openings.feeds,
        &openings.graphs,
        &openings.providers,
    )?;
    shared.attach_workers(&mut adapter)?;
    let announcer = adapter.announcer();
    let ingest_diagnostics = adapter.ingest_diagnostics();
    let feed_waker = adapter.ingest_waker();
    let owner = RuntimeOwner::start_with_keys(
        adapter,
        openings.executor.unwrap_or_else(|| Arc::new(NoWork)),
        Box::new(Idle),
        openings.limits.runtime(),
        Keys::lazy(shared.keys.clone()),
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
        let path = spec.path(&graphs_dir);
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

    Ok(OwnerInstance(Arc::new(OwnerState {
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
    })))
}

fn bind_feeds<R: Rules + Send + 'static>(
    adapter: &mut CoreAdapter<R>,
    feeds: &[crate::Feed],
    graphs: &[GraphSpec],
    providers: &[Value],
) -> Result<(), Failure>
where
    R::Edit: Send,
{
    let mut feed_workers = BTreeMap::new();
    let mut feed_bindings = BTreeSet::new();
    for feed in feeds {
        if feed.binding.is_empty()
            || feed.interval.is_zero()
            || feed.interval.as_millis() > u64::MAX as u128
            || !graphs.iter().any(|graph| graph.graph == feed.graph)
            || !feed_bindings.insert((feed.graph.clone(), feed.binding.clone()))
        {
            return Err(Failure::new(
                "feed_invalid",
                "a feed needs a declared graph, unique binding and positive interval",
                "declare the feed graph, give each binding a distinct name and set a positive interval",
            ));
        }
        let provider = providers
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
    Ok(())
}

pub(super) fn prepare_openings<R: Rules + Send + 'static>(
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
            let declaration = json!(long.declaration);
            if let Some(op) = ops.iter_mut().find(|op| op["name"] == *name) {
                *op = declaration;
            } else {
                ops.push(declaration);
            }
        } else {
            openings.providers.push(
                json!({"provider":provider,"version":"1.0.0","operations":[long.declaration]}),
            );
        }
    }
    #[cfg(not(feature = "store"))]
    if openings.needs_store() {
        return Err(Failure::new(
            "store_start_failed",
            "declared idempotency requires a durable store",
            "enable the cardo-app store feature",
        ));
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
            bundle: Mutex::new(Arc::new(Bundle::new(registry))),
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
