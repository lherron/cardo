//! The service owner hooks for CoreAdapter.

use super::*;

impl<D: Rules + Send + 'static> DispatchAdapter for CoreAdapter<D>
where
    D::Edit: Send,
{
    fn configure(&mut self, config: &RuntimeConfig) {
        self.ring = discovery::RingBound {
            events: config.ring_events,
            bytes: config.ring_bytes,
        };
    }
    fn set_owner_waker(&mut self, waker: OwnerWaker) {
        *self.waker.lock().unwrap_or_else(|p| p.into_inner()) = Some(waker.clone());
        self.ingest.set_owner_waker(waker.clone());
        if let Some(service) = &mut self.derived {
            service.set_owner_waker(waker);
        }
    }
    fn next_deadline(&self) -> Option<std::time::Instant> {
        self.ingest.next_deadline(
            std::time::Instant::now(),
            crate::clock::millis((self.clock)()),
        )
    }
    fn live_subscribers(&mut self, count: usize) {
        self.live_subscribers = count;
    }
    fn emits_settlement(&self, command: &KernelCommand) -> bool {
        !(command.operation == batch::OPERATION && command.arguments["dry_run"] == true)
    }
    /// The effect discovery advertises: the registry's declaration, else
    /// the built-in's (`ingest.status` and the other base reads).
    fn reads(&mut self, command: &KernelCommand) -> bool {
        self.registry
            .snapshot()
            .operations()
            .get(&command.operation)
            .map(|entry| entry.declaration.effect)
            .or_else(|| discovery::built_in_effect(&command.operation))
            == Some(cardo_core::registry::OperationEffect::Read)
    }
    fn holds(&self, command: &KernelCommand) -> bool {
        self.registry
            .snapshot()
            .operations()
            .get(&command.operation)
            .is_some_and(|entry| {
                entry.declaration.holds
                    && !(entry.declaration.long && crate::redproof::broken("long_serial"))
            })
    }
    fn registry_phase(
        &mut self,
        phase: RegistryPhase,
    ) -> Result<Vec<AdapterChange>, DispatchFailure> {
        match phase {
            RegistryPhase::Prepare(update) => {
                if self.registry_prepared.is_some() {
                    return Err(failure("invalid_input", "activation already prepared"));
                }
                let mut replacement = update
                    .worker
                    .as_ref()
                    .map(|factory| {
                        let mut call = factory();
                        if let Some(name) = &self.owner_name {
                            call.owner_context(name, self.announcer());
                        }
                        call.registry(update.registry.snapshot(), self.timeout)?;
                        Ok(WorkerInstance {
                            fork: call.contextual_fork_factory(),
                            queue: call.queued_calls(),
                            abort: call.abort_handle(),
                            call: Arc::new(Mutex::new(call)),
                        })
                    })
                    .transpose()?;
                if update.enabled && update.worker.is_none() {
                    // Reuse the owner's configured native/backend opening. Staging
                    // must not change its serving sourced/native classification.
                    let sourced = self.sourced.contains(&update.provider);
                    let started = self.start_worker(&update.provider);
                    if sourced {
                        self.sourced.insert(update.provider.clone());
                    } else {
                        self.sourced.remove(&update.provider);
                    }
                    replacement = started?;
                }
                let prepared = if update.enabled {
                    self.prepare_migrations(
                        &update.registry.context(),
                        Some(&update.provider),
                        replacement.as_ref(),
                    )?
                } else {
                    Vec::new()
                };
                if update.enabled {
                    for (id, graph) in &self.graphs {
                        if prepared.iter().any(|(prepared_id, _)| prepared_id == id) {
                            continue;
                        }
                        crate::guard::guarded("registry.preflight", || {
                            graph.validate_current(&update.registry.context())
                        })
                        .map_err(|panic| {
                            panic.refusal("registry.preflight", crate::guard::Effect::None)
                        })?
                        .map_err(|error| {
                            let mut failure = refused(error);
                            failure.details["graph"] = json!(id);
                            failure
                        })?;
                    }
                }
                self.registry_prepared = Some((
                    update,
                    replacement,
                    prepared,
                    Vec::new(),
                    self.graphs
                        .iter()
                        .map(|(id, graph)| (id.clone(), graph.fence()))
                        .collect(),
                ));
                Ok(Vec::new())
            }
            RegistryPhase::Check => {
                let (_, _, _, _, fences) = self
                    .registry_prepared
                    .as_ref()
                    .ok_or_else(|| failure("invalid_input", "activation not prepared"))?;
                if *fences
                    != self
                        .graphs
                        .iter()
                        .map(|(id, graph)| (id.clone(), graph.fence()))
                        .collect()
                {
                    return Err(failure(
                        "invalid_input",
                        "owner graph scope moved during registry preparation",
                    ));
                }
                Ok(Vec::new())
            }
            RegistryPhase::Commit => {
                let (update, replacement, prepared, mut changes, fences) = self
                    .registry_prepared
                    .take()
                    .ok_or_else(|| failure("invalid_input", "activation not prepared"))?;
                self.commit_migrations(prepared, &update.registry.context(), &mut changes)?;
                self.registry_prepared = Some((update, replacement, Vec::new(), changes, fences));
                Ok(Vec::new())
            }
            RegistryPhase::Publish => {
                let (update, replacement, _, mut changes, _) = self
                    .registry_prepared
                    .take()
                    .ok_or_else(|| failure("invalid_input", "activation not prepared"))?;
                self.registry = update.registry.clone();
                self.invalidate_batch_prefixes(None);
                if update.enabled {
                    if let Some(worker) = replacement {
                        if update.worker.is_some() {
                            self.sourced.insert(update.provider.clone());
                        } else {
                            self.sourced.remove(&update.provider);
                        }
                        if let Some(old) = self.workers.insert(update.provider.clone(), worker) {
                            Self::retire_worker(old);
                        }
                    }
                } else {
                    self.sourced.remove(&update.provider);
                    if let Some(old) = self.workers.remove(&update.provider) {
                        Self::retire_worker(old);
                    }
                    self.stop_provider_sources(&update.provider);
                }
                // Every worker the owner holds sees the new generation, as on the
                // paths without a coordinator: an in-process worker reads
                // module data when its registry moves (lattice §3.5.1,
                // `data/`).
                self.publish_registry();
                changes.push(Self::change(
                    ChangeKind::RegistryChanged,
                    None,
                    None,
                    Some(self.registry.generation()),
                ));
                self.wake_ingest(
                    update.reload.then_some(update.provider.as_str()),
                    &mut changes,
                );
                let _frame = self.derived_frame();
                self.derived_changes(&mut changes);
                Ok(changes)
            }
            RegistryPhase::Release => Ok(Vec::new()),
            RegistryPhase::Abort => {
                self.registry_prepared = None;
                Ok(Vec::new())
            }
        }
    }
    fn idempotency(&self, command: &KernelCommand) -> Option<IdempotencyKey> {
        let snapshot = self.registry.snapshot();
        let declared = snapshot
            .operations()
            .get(&command.operation)?
            .declaration
            .idempotency
            .as_ref()?;
        Some(IdempotencyKey {
            scope: command.operation.clone(),
            key: command.arguments.get(&declared.field)?.as_str()?.to_owned(),
            horizon: Duration::from_secs(declared.horizon_s),
        })
    }
    fn cancelled_command_outcome(&self) -> CommandOutcome {
        CommandOutcome::Refused {
            failure: failure("cancelled", "worker call cancelled"),
        }
    }
    fn start_work(
        &mut self,
        work: WorkRequest,
        completion: Sender<WorkCompletion>,
        _: &dyn WorkExecutor,
    ) -> Result<(), ExecutorFailure> {
        self.completion = Some(completion.clone());
        if work.kind == "app.registry" {
            let coordinator = self.registry_coordinator.clone().expect("App coordinator");
            let command = match self.pending.get(&work.work_id) {
                Some(Pending::Registry { command }) => command.clone(),
                _ => unreachable!("pending App registry command"),
            };
            thread::Builder::new()
                .name("cardo-registry-call".into())
                .spawn(move || {
                    let result = coordinator(command);
                    let _ = completion.send(WorkCompletion {
                        command_id: work.command_id,
                        work_id: work.work_id,
                        result,
                    });
                })
                .map_err(|e| ExecutorFailure {
                    code: "worker_start_failed".into(),
                    message: e.to_string(),
                })?;
            return Ok(());
        }
        if work.kind == QUEUED_WORK_KIND {
            return Ok(());
        }
        let provider = work.input["provider"].as_str().expect("internal provider");
        let operation = work.input["operation"]
            .as_str()
            .expect("internal operation")
            .to_owned();
        let input = work.input["input"].clone();
        let instance = self
            .call_workers
            .get(&operation)
            .or_else(|| self.workers.get(provider))
            .expect("checked worker");
        // A batch's call is bounded by what is left of its deadline too.
        let timeout = work.input["timeout_ms"]
            .as_u64()
            .map_or(self.timeout, Duration::from_millis);
        if let Some(queue) = &instance.queue {
            queue(
                operation,
                input,
                timeout,
                Box::new(move |result| {
                    let _ = completion.send(WorkCompletion {
                        work_id: work.work_id,
                        command_id: work.command_id,
                        result,
                    });
                }),
            );
            return Ok(());
        }
        let worker = instance.call.clone();
        let independent = instance
            .fork
            .as_ref()
            .map(|fork| fork(&operation, &work.input["caller"], work.command_id))
            .transpose();
        let independent = match independent {
            Ok(value) => value.flatten(),
            Err(error) => {
                self.pending.remove(&work.work_id);
                return Err(ExecutorFailure {
                    code: error.code,
                    message: error.message,
                });
            }
        };

        let call_cancels = self.call_cancels.clone();
        let worker = independent.map_or(worker, |call| {
            if let Some(cancel) = call.call_cancel() {
                call_cancels
                    .lock()
                    .expect("call cancels")
                    .insert(work.command_id, cancel);
            }
            Arc::new(Mutex::new(call))
        });
        let registry = self.registry.snapshot();
        let active = self.active_call.clone();
        // Its command waits on this thread's completion, so a panic here
        // ends the process rather than leave the command pending forever.
        let call = thread::Builder::new().name("cardo-worker-call".into());
        call.spawn(move || {
            fatal_on_panic("a worker call", || {
                let mut worker = worker.lock().expect("worker lock");
                let cancelled = Arc::new(AtomicBool::new(false));
                if let Some(abort) = worker.abort_handle() {
                    active
                        .lock()
                        .expect("active call lock")
                        .insert(work.command_id, (abort, cancelled.clone()));
                }
                let started = std::time::Instant::now();
                let mut result = worker.registry(registry, timeout).and_then(|()| {
                    let left = timeout.saturating_sub(started.elapsed());
                    if left.is_zero() {
                        Err(failure(
                            "call_timeout",
                            "registry update exhausted the provider call deadline",
                        ))
                    } else {
                        worker.call(&operation, input, left)
                    }
                });
                if cancelled.load(Ordering::SeqCst) {
                    result = Err(failure("cancelled", "worker call cancelled"));
                }
                active
                    .lock()
                    .expect("active call lock")
                    .remove(&work.command_id);
                let _ = completion.send(WorkCompletion {
                    work_id: work.work_id,
                    command_id: work.command_id,
                    result,
                });
                worker.finished();
            })
        })
        .expect("spawn a worker call thread");
        Ok(())
    }
    fn interrupt_handle(&self) -> Option<Arc<dyn Fn(CommandId) -> bool + Send + Sync>> {
        let active = self.active_call.clone();
        Some(Arc::new(move |id| {
            let active = active.lock().expect("active call lock");
            if let Some((abort, cancelled)) = active.get(&id) {
                cancelled.store(true, Ordering::SeqCst);
                let _ = abort.kill();
                return true;
            }
            false
        }))
    }
    fn apply_shutdown_policy(
        &mut self,
        _: CommandId,
        policy: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let outcome = match self.shutdown_refusal(&policy) {
            Some(failure) => CommandOutcome::Refused { failure },
            None => CommandOutcome::Succeeded { value: json!({}) },
        };
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(outcome),
            changes: vec![],
            shutdown_persistence: Some(ShutdownPersistence::NotSaved),
        })
    }
    fn dispatch(
        &mut self,
        id: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.dispatch_inner(id, None, command)
    }
    fn dispatch_guarded(
        &mut self,
        id: CommandId,
        fence: TargetFence,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.dispatch_inner(id, Some(fence), command)
    }
    fn complete_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let _frame = self.derived_frame();
        self.call_cancels
            .lock()
            .expect("call cancels")
            .remove(&completion.command_id);
        // A parked command resumes through dispatch, which owns its lane.
        let lane = if self.lanes.is_parked(&completion.work_id) {
            None
        } else {
            match self.pending.get(&completion.work_id) {
                Some(pending) => pending.graph_id().map(str::to_owned),
                None => return Err(failure("unexpected_work", "work is no longer pending")),
            }
        };
        let mut result = self.complete_core_work(completion);
        if let Ok(report) = &mut result {
            self.derived_report(report);
        }
        if let Some(id) = lane
            && !matches!(
                result,
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Pending(_),
                    ..
                })
            )
        {
            self.release_lane(&id);
        }
        Ok(match result {
            Ok(report) => report,
            Err(failure) => AdapterDispatchReport {
                disposition: AdapterDisposition::Complete(CommandOutcome::Refused { failure }),
                changes: vec![],
                shutdown_persistence: None,
            },
        })
    }
    fn cancel_work(&mut self, work_id: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
        if let Some((parked, resume)) = self.lanes.cancel(&work_id) {
            if let Some(resume) = resume {
                self.resume_lane(&parked.graph_id, resume);
            }
        } else if let Some(pending) = self.pending.remove(&work_id) {
            if let Pending::Sourced(sourced) = &pending {
                if let Some(cancel) = self
                    .call_cancels
                    .lock()
                    .expect("call cancels")
                    .remove(&sourced.command_id)
                {
                    return Ok(AdapterCancelReport {
                        disposition: AdapterCancelDisposition::AlreadyTerminal {
                            outcome: CommandOutcome::Refused { failure: cancel() },
                        },
                        changes: vec![],
                    });
                }
                let active = self.active_call.lock().expect("active call lock");
                if let Some((abort, cancelled)) = active.get(&sourced.command_id) {
                    cancelled.store(true, Ordering::SeqCst);
                    let _ = abort.kill();
                }
                return Ok(AdapterCancelReport {
                    disposition: AdapterCancelDisposition::Suppressed,
                    changes: vec![],
                });
            }
            let id = pending.graph_id().unwrap_or_default().to_owned();
            if let Some(command_id) = self.lanes.holder(&id).as_ref()
                && let Some((abort, cancelled)) = self
                    .active_call
                    .lock()
                    .expect("active call lock")
                    .get(command_id)
            {
                cancelled.store(true, Ordering::SeqCst);
                let _ = abort.kill();
            }
            self.release_lane(&id);
        }
        Ok(AdapterCancelReport {
            disposition: AdapterCancelDisposition::Suppressed,
            changes: vec![],
        })
    }
    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
        let _frame = self.derived_frame();
        let mut changes = self.poll_ingest();
        while let Ok((kind, detail)) = self.announced.1.try_recv() {
            let kind = match kind {
                Announcement::RegistryReloaded => ChangeKind::RegistryReloaded,
                Announcement::CallStarted => ChangeKind::CallStarted,
                Announcement::CallProgress => ChangeKind::CallProgress,
                Announcement::CallEnded => ChangeKind::CallEnded,
                Announcement::ProgramRestarted => ChangeKind::ProgramRestarted,
            };
            let generation = detail["generation"].as_u64();
            changes.push(Self::change(kind, None, Some(detail), generation));
        }
        let _current_frame = self.derived_frame();
        self.derived_changes(&mut changes);
        if let Some(service) = &mut self.derived {
            changes.extend(service.poll());
        }
        self.project_persistence(&mut changes);
        self.invalidate_batch_changes(&changes);
        Ok(AdapterPollReport { changes })
    }
    fn inspect_registry(
        &mut self,
    ) -> Result<Option<Arc<cardo_core::RegistrySnapshot>>, DispatchFailure> {
        Ok(Some(self.registry.snapshot()))
    }

    fn inspect_discovery(&mut self) -> Result<Option<Value>, DispatchFailure> {
        let mut metadata = self.wire_discovery(true);
        metadata["unavailable"] = self.unavailable();
        metadata["graphs_directory"] = json!(self.graphs_directory);
        Ok(Some(metadata))
    }

    fn before_snapshot(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        let _frame = self.derived_frame();
        if let Some(service) = &mut self.derived {
            service.observe(crate::derived::Which::All)
        } else {
            Ok(Vec::new())
        }
    }
    fn before_graph_snapshot(
        &mut self,
        graph: &str,
    ) -> Result<Vec<AdapterChange>, DispatchFailure> {
        let _frame = self.derived_frame();
        if let Some(service) = &mut self.derived {
            service.observe(crate::derived::Which::Graph(graph.into()))
        } else {
            Ok(Vec::new())
        }
    }
    fn after_dispatch(&mut self) -> Vec<AdapterChange> {
        self.derived
            .as_mut()
            .map_or_else(Vec::new, |service| service.drain_changes())
    }
    fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        self.read_snapshot(ReadbackExtent::Full)
    }
    fn snapshot_without_nodes(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        self.read_snapshot(ReadbackExtent::Changed)
    }
    fn graph_snapshot(&mut self, graph: &str) -> Result<GraphSnapshot, DispatchFailure> {
        let graph = self.graphs.get_key_value(graph);
        let readback = graph.map(|(id, doc)| {
            let mut readback = self.snapshot_readback(id, doc, ReadbackExtent::Changed);
            readback.extent = ReadbackExtent::Full;
            if let Ok(Value::Object(authored)) = &mut readback.authored {
                authored.remove("changed");
            }
            readback
        });
        Ok(GraphSnapshot {
            readback,
            nodes: graph.map(|(_, doc)| doc.graph_data().nodes().clone()),
            registry_generation: self.registry.generation(),
        })
    }
    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        if let Some(service) = &mut self.derived {
            service.shutdown();
        }
        self.sources.clear();
        for (_, worker) in std::mem::take(&mut self.workers) {
            Self::retire_worker(worker);
        }
        for (_, worker) in std::mem::take(&mut self.call_workers) {
            Self::retire_worker(worker);
        }
        Ok(vec![])
    }
}

impl<D: Rules + Send + 'static> CoreAdapter<D>
where
    D::Edit: Send,
{
    /// A snapshot's readback also names the declared node types and
    /// hierarchies, which `document.query` checks `type` against and reports
    /// `links` for (`docs/cardo-wire-v3.md` §10). Change readbacks omit them.
    fn snapshot_readback(&self, id: &str, doc: &Graph<D>, extent: ReadbackExtent) -> GraphReadback {
        let mut readback = Self::readback(doc, extent);
        if let Ok(Value::Object(authored)) = &mut readback.authored {
            let registry = self.registry.snapshot();
            let node_types: Vec<_> = registry.node_types().keys().collect();
            let hierarchies: Vec<_> = registry.hierarchies().keys().collect();
            authored.insert("node_types".into(), json!(node_types));
            authored.insert("hierarchies".into(), json!(hierarchies));
            // `resync` and `document.query` carry it (projections v1 §5).
            if let Some(flag) = self.bootstrapping(id) {
                authored.insert("bootstrapping".into(), json!(flag));
            }
        }
        readback.persistence = self.persistence(id);
        readback
    }
    /// Every open graph at `extent`: `Full` for a snapshot, or `Changed` for
    /// one that lists no nodes.
    fn read_snapshot(&self, extent: ReadbackExtent) -> Result<AdapterSnapshot, DispatchFailure> {
        Ok(AdapterSnapshot {
            graphs: self
                .graphs
                .iter()
                .map(|(id, doc)| (id.clone(), self.snapshot_readback(id, doc, extent)))
                .collect(),
            registry_generation: self.registry.generation(),
            jobs: self
                .derived
                .as_ref()
                .map_or_else(Vec::new, |service| service.snapshot()),
        })
    }
}
