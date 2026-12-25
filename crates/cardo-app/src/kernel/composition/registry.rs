//! Registry snapshots and coordinated provider updates across owners.
use super::*;

#[derive(Clone)]
pub(super) struct Bundle {
    registry: cardo_core::Registry,
    declarations: BTreeMap<String, ProviderDeclarations>,
    processes: BTreeMap<String, Arc<crate::dir::process::HandlerProcess>>,
    endpoints: BTreeMap<String, cardo_runtime::core_adapter::WorkerFactory>,
}
impl Bundle {
    pub(super) fn new(registry: cardo_core::Registry) -> Self {
        Self {
            registry,
            declarations: BTreeMap::new(),
            processes: BTreeMap::new(),
            endpoints: BTreeMap::new(),
        }
    }

    fn stage(&mut self, dirs: &Dirs, command: &KernelCommand) -> Result<String, DispatchFailure> {
        if command.operation == "registry.disable" {
            let provider = command.arguments["provider"]
                .as_str()
                .ok_or_else(|| DispatchFailure {
                    code: "invalid_input".into(),
                    message: "provider required".into(),
                    details: json!({}),
                })?
                .to_owned();
            self.registry
                .disable(&provider)
                .map_err(cardo_runtime::core_adapter::refused)?;
            self.declarations.remove(&provider);
            self.processes.remove(&provider);
            self.endpoints.remove(&provider);
            return Ok(provider);
        }

        let rooted = |error| {
            cardo_runtime::core_adapter::activation_rooted(
                cardo_runtime::core_adapter::refused(error),
                &command.arguments,
            )
        };
        let declaration = ProviderDeclarations::from_json(&command.arguments).map_err(rooted)?;
        cardo_runtime::core_adapter::refuse_built_in_names(&declaration)?;
        let provider = declaration.provider.clone();
        let change = if command.operation == "registry.reload" {
            cardo_core::Registry::reload_with_directory
        } else {
            cardo_core::Registry::enable_with_directory
        };
        change(
            &mut self.registry,
            declaration.clone(),
            command.provider_directory.clone(),
        )
        .map_err(rooted)?;
        self.declarations.insert(provider.clone(), declaration);
        if let Some(endpoint) = dirs.staged_endpoint(&provider) {
            self.endpoints.insert(provider.clone(), endpoint);
        } else {
            self.endpoints.remove(&provider);
        }

        if let Some(process) = dirs.candidate_process(&provider) {
            self.processes.insert(provider.clone(), process);
        } else {
            self.processes.remove(&provider);
        }
        Ok(provider)
    }
}

impl AppShared {
    pub(in crate::kernel) fn attach_external<R: Rules + Send + 'static>(
        self: &Arc<Self>,
        adapter: &mut CoreAdapter<R>,
    ) -> Result<(), Failure>
    where
        R::Edit: Send,
    {
        let mut bundle = self.bundle.lock().unwrap_or_else(|p| p.into_inner());
        *bundle = Arc::new(Bundle::new(adapter.registry_catalog()));
        let bundle = bundle.clone();
        self.attach_registry(adapter, &bundle, self.limits.worker_call)?;
        self.attach_workers(adapter)
    }

    pub(in crate::kernel) fn enroll_external(&self, client: KernelClient) {
        *self.external.lock().unwrap_or_else(|p| p.into_inner()) = Some(client);
    }

    pub(super) fn attach_registry<R: Rules + Send + 'static>(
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
            .app_endpoints(&bundle.endpoints)
            .map_err(dispatch_failure)?;
        adapter.graph_validator(self.rules(worker_call));
        let dirs = self.dirs.clone();
        adapter.pending_programs(Arc::new(move || dirs.pending_programs()));
        Ok(())
    }

    pub(super) fn current(&self) -> Arc<Bundle> {
        self.bundle
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }
    pub(in crate::kernel) fn snapshot(&self) -> Arc<cardo_core::RegistrySnapshot> {
        self.current().registry.snapshot()
    }
    pub(in crate::kernel) fn enable_initial(&self, declarations: Value) -> Result<(), Failure> {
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
    pub(super) fn check_openings<R: Rules + Send + 'static>(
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
    pub(in crate::kernel) fn catalog(&self) -> Value {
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
    fn activate(&self, command: KernelCommand) -> Result<Value, DispatchFailure> {
        let _gate = self.gate.lock().unwrap_or_else(|p| p.into_inner());
        if self.stopped.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(DispatchFailure {
                code: "owner_unavailable".into(),
                message: "App is stopping".into(),
                details: json!({}),
            });
        }
        let mut candidate = (*self.current()).clone();
        let provider = candidate.stage(&self.dirs, &command)?;
        let candidate = Arc::new(candidate);
        let worker = candidate.endpoints.get(&provider).cloned();
        let update = Arc::new(RegistryUpdate {
            cause: command
                .cause
                .as_ref()
                .and_then(|value| serde_json::from_value(value.clone()).ok())
                .unwrap_or_else(uuid::Uuid::new_v4),
            registry: candidate.registry.clone(),
            provider,
            worker,
            enabled: command.operation != "registry.disable",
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
        let preflight = |phase: &dyn Fn() -> RegistryPhase| {
            for (name, owner) in &owners {
                if let Err(mut failure) = owner.registry_phase(phase()) {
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
            Ok(())
        };
        preflight(&|| {
            RegistryPhase::Prepare(Arc::new(RegistryUpdate {
                deadline: Instant::now() + self.limits.worker_call,
                ..(*update).clone()
            }))
        })?;
        preflight(&|| RegistryPhase::Check)?;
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
