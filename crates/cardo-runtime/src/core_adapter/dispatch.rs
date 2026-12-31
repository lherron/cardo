//! Admission on the graph lane and routing of kernel commands.

use super::*;

impl<D: Rules + Send + 'static> CoreAdapter<D>
where
    D::Edit: Send,
{
    pub(super) fn dispatch_inner(
        &mut self,
        command_id: CommandId,
        fence: Option<TargetFence>,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let _frame = self.derived_frame();
        // Waking, detaching and reading status never write, so they do not
        // wait for the lane.
        // A sourced handler's call takes no lane; its commit does.
        let laneless = matches!(
            command.operation.as_str(),
            "ingest.wake" | "ingest.detach" | "ingest.status"
        ) || self.sourced_operation(&command.operation);
        let graph_id = fence
            .as_ref()
            .and_then(|f| f.graph_id.clone())
            .or_else(|| {
                command
                    .arguments
                    .get("document_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .filter(|_| !laneless);
        if let Some(id) = graph_id.as_ref()
            && self.lanes.blocks(id, command_id)
        {
            let work = self
                .lanes
                .park(id, command_id, LaneWork::Command(fence, command));
            return Ok(AdapterDispatchReport {
                disposition: AdapterDisposition::Pending(work),
                changes: vec![],
                shutdown_persistence: None,
            });
        }
        let mut result = self.dispatch_command(command_id, fence, command);
        if let Ok(report) = &mut result {
            self.derived_report(report);
        }
        if let Some(id) = graph_id {
            match &result {
                Ok(AdapterDispatchReport {
                    disposition: AdapterDisposition::Pending(_),
                    ..
                }) => {
                    self.lanes.hold(&id, command_id);
                }
                _ if self.lanes.holder(&id) == Some(command_id) => self.release_lane(&id),
                _ => {}
            }
        }
        result
    }
    fn dispatch_command(
        &mut self,
        command_id: CommandId,
        fence: Option<TargetFence>,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        if self.registry_coordinator.is_some()
            && matches!(
                command.operation.as_str(),
                "registry.enable" | "registry.reload" | "registry.disable"
            )
        {
            if fence.is_some() {
                return Err(failure("invalid_target", "registry change is not guarded"));
            }
            let work = WorkRequest {
                work_id: uuid::Uuid::new_v4(),
                command_id,
                kind: "app.registry".into(),
                input: Value::Null,
                fence: None,
            };
            let mut command = command;
            command.cause = Some(json!(command_id));
            self.pending
                .insert(work.work_id, Pending::Registry { command });
            return Ok(AdapterDispatchReport {
                disposition: AdapterDisposition::Pending(work),
                changes: Vec::new(),
                shutdown_persistence: None,
            });
        }
        if let Some(pending) = &self.pending_programs
            && !self
                .registry
                .snapshot()
                .operations()
                .contains_key(&command.operation)
            && pending().contains(&command.operation)
        {
            return Err(crate::wire3::program_unavailable());
        }
        let KernelCommand {
            provider_directory,
            connection,
            caller,
            operation,
            mut arguments,
            persistence: _,
            cause,
        } = command;
        if provider_directory.is_some()
            && !matches!(operation.as_str(), "registry.enable" | "registry.reload")
        {
            return Err(failure(
                "invalid_input",
                "provider directory is only accepted for registry activation",
            ));
        }
        if matches!(
            operation.as_str(),
            "registry.reload" | "registry.enable" | "registry.disable"
        ) {
            self.invalidate_batch_prefixes(None);
        } else if operation != batch::OPERATION {
            // A handler can reserve ids even when its write later refuses.
            // Drop previews before any independent graph command can touch
            // that allocator, without depending on a receipt or revision.
            let id = fence
                .as_ref()
                .and_then(|f| f.graph_id.as_deref())
                .or_else(|| arguments["document_id"].as_str());
            if let Some(id) = id {
                self.invalidate_batch_prefixes(Some(id));
            }
        }
        let mut changes = Vec::new();
        let value = match operation.as_str() {
            "document.open" => self.open_graph(fence.as_ref(), arguments, &mut changes)?,
            "document.close" => self.close_graph(fence.as_ref(), arguments, &mut changes)?,
            "registry.enable" | "registry.reload" => {
                if fence.is_some() {
                    return Err(failure("invalid_target", "registry change is not guarded"));
                }
                let declarations = ProviderDeclarations::from_json(&arguments).map_err(refused)?;
                refuse_built_in_names(&declarations)?;
                let provider = declarations.provider.clone();
                let unbound = declarations.operations.iter().any(|operation| {
                    if self.derived.is_some()
                        && provider == "job"
                        && matches!(
                            operation.name.as_str(),
                            "job.start" | "job.status" | "job.result" | "job.cancel"
                        )
                    {
                        return false;
                    }
                    self.bindings
                        .get(&operation.name)
                        .is_none_or(|binding| binding.provider != provider)
                        && !self.call_workers.contains_key(&operation.name)
                });
                // Start before publishing the new generation. A failed start
                // leaves the old declarations and worker intact.
                let mut proposed = self.registry.clone();
                let snapshot = if operation == "registry.enable" {
                    proposed.enable_with_directory(declarations, provider_directory)
                } else {
                    proposed.reload_with_directory(declarations, provider_directory)
                }
                .map_err(|error| activation_rooted(refused(error), &arguments))?;
                let was_sourced = self.sourced.contains(&provider);
                let replacement = self.start_worker(&provider)?;
                if unbound && replacement.is_none() {
                    if was_sourced {
                        self.sourced.insert(provider.clone());
                    }
                    return Err(failure("worker_configuration_missing", &provider));
                }
                let migrated = if operation == "registry.reload" {
                    match self.prepare_migrations(
                        &proposed.context(),
                        Some(provider.as_str()),
                        replacement.as_ref(),
                    ) {
                        Ok(prepared) => prepared,
                        Err(error) => {
                            if was_sourced {
                                self.sourced.insert(provider.clone());
                            } else {
                                self.sourced.remove(&provider);
                            }
                            return Err(error);
                        }
                    }
                } else {
                    Vec::new()
                };
                self.commit_migrations(migrated, &proposed.context(), &mut changes)?;
                self.registry = proposed;
                if let Some(changed) = &self.registry_changed {
                    changed(&provider, true, snapshot.generation());
                }
                if let Some(replacement) = replacement
                    && let Some(old) = self.workers.insert(provider.clone(), replacement)
                {
                    Self::retire_worker(old);
                }
                self.publish_registry();
                changes.push(Self::change(
                    ChangeKind::RegistryChanged,
                    None,
                    None,
                    Some(snapshot.generation()),
                ));
                self.wake_ingest(
                    (operation == "registry.reload").then_some(provider.as_str()),
                    &mut changes,
                );
                let ids: Vec<String> = self.graphs.keys().cloned().collect();
                for id in ids {
                    self.update_bootstrapping(&id, &mut changes);
                }
                json!({"generation": snapshot.generation()})
            }
            "ingest.attach" | "ingest.detach" | "ingest.wake" | "ingest.status" => {
                if fence.is_some() {
                    return Err(failure("invalid_target", "ingest operations take no fence"));
                }
                self.dispatch_ingest(&operation, arguments, &mut changes)?
            }
            "registry.disable" => {
                if fence.is_some() {
                    return Err(failure("invalid_target", "registry change is not guarded"));
                }
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Disable {
                    provider: String,
                }
                let args: Disable = serde_json::from_value(arguments)
                    .map_err(|e| failure("invalid_input", &e.to_string()))?;
                let snapshot = self.registry.disable(&args.provider).map_err(refused)?;
                if let Some(changed) = &self.registry_changed {
                    changed(&args.provider, false, snapshot.generation());
                }
                self.sourced.remove(&args.provider);
                if let Some(old) = self.workers.remove(&args.provider) {
                    Self::retire_worker(old);
                }
                self.stop_provider_sources(&args.provider);
                self.publish_registry();
                changes.push(Self::change(
                    ChangeKind::RegistryChanged,
                    None,
                    None,
                    Some(snapshot.generation()),
                ));
                self.wake_ingest(None, &mut changes);
                json!({"generation": snapshot.generation()})
            }
            discovery::RESOURCE_ATTACH if discovery::attaches(&self.registry.snapshot()) => {
                if fence.is_some() {
                    return Err(failure("invalid_target", "resource.attach takes no fence"));
                }
                let id = arguments
                    .as_object_mut()
                    .and_then(|map| map.remove("document_id"))
                    .and_then(|v| v.as_str().map(str::to_owned))
                    .ok_or_else(|| failure("invalid_input", "resource.attach needs document_id"))?;
                let graph_data = self.graph(&id)?.graph_data();
                resources::attach(graph_data, &self.context(), &self.attachers, arguments)?
            }
            #[cfg(feature = "store")]
            SUBSCRIPTIONS_STATUS if self.subscriptions.is_some() => {
                if fence.is_some() {
                    return Err(failure(
                        "invalid_target",
                        "subscriptions.status takes no fence",
                    ));
                }
                let registry = self.subscriptions.as_ref().expect("matched above");
                subscriptions::status(registry, arguments)?
            }
            "job.start" | "job.status" | "job.result" | "job.cancel" if self.derived.is_some() => {
                let registry = self.registry.snapshot();
                let entry = registry.require_operation(&operation).map_err(refused)?;
                let graph_id = if operation == "job.start" {
                    let (id, target) = Self::target(fence.as_ref(), &mut arguments)?;
                    self.check_target(&id, &target)?;
                    Some(id)
                } else {
                    if fence.is_some() {
                        return Err(failure("invalid_target", "job read/cancel takes no fence"));
                    }
                    None
                };
                entry
                    .declaration
                    .input
                    .check(&arguments, "input")
                    .map_err(|v| input_refused(&v, "input."))?;
                let graph = graph_id.as_ref().and_then(|id| self.graphs.get(id));
                let (value, emitted) = self
                    .derived
                    .as_mut()
                    .expect("matched")
                    .dispatch(&operation, arguments, graph, &registry)?;
                changes.extend(emitted);
                value
            }
            "registry.discover" => {
                // `{"protocol": 3}` is protocol 3's wire asking for the card's
                // inputs as well (wire v3 §4): the guides and the open graphs.
                let protocol3 = arguments == json!({"protocol": 3});
                if fence.is_some() || (arguments != json!({}) && !protocol3) {
                    return Err(failure(
                        "invalid_input",
                        "discovery takes no arguments or fence",
                    ));
                }
                self.wire_discovery(protocol3)
            }
            batch::OPERATION => {
                return self
                    .dispatch_batch(command_id, fence, arguments, cause, caller, connection);
            }
            "document.save" => self.save_graph(fence.as_ref(), arguments, &mut changes)?,
            _ => {
                // Name the operation before reading a target, so an unknown
                // name refuses as unknown rather than as a missing graph.
                let built_in = matches!(
                    operation.as_str(),
                    "ids.provision" | "document.undo" | "document.redo"
                ) || node_verbs::is_verb(&operation);
                if !built_in {
                    self.context()
                        .registry()
                        .require_operation(&operation)
                        .map_err(refused)?;
                    if self.sourced_operation(&operation) {
                        return self.dispatch_sourced(
                            command_id,
                            &operation,
                            connection.as_ref().is_some_and(|c| c.protocol3),
                            fence.as_ref(),
                            arguments,
                            cause,
                            caller,
                        );
                    }
                }
                let (id, target) = if connection.as_ref().is_some_and(|c| c.input_target_current) {
                    let id = arguments
                        .as_object_mut()
                        .and_then(|map| map.remove("document_id"))
                        .and_then(|id| id.as_str().map(str::to_owned))
                        .ok_or_else(|| {
                            failure("document_id_required", "current target needs document_id")
                        })?;
                    (id, Target::Current)
                } else {
                    Self::target(fence.as_ref(), &mut arguments)?
                };
                self.check_target(&id, &target)?;
                // Everything but provisioning ids and a read-only operation
                // writes the graph.
                let reads = operation == "ids.provision"
                    || self
                        .context()
                        .registry()
                        .operations()
                        .get(&operation)
                        .is_some_and(|entry| !entry.declaration.effect.is_write());
                if !reads {
                    self.writable(&id)?;
                }
                if operation == "ids.provision" {
                    #[derive(Deserialize)]
                    #[serde(deny_unknown_fields)]
                    struct Provision {
                        count: usize,
                        #[serde(default)]
                        prefix: Option<String>,
                    }
                    let args: Provision = serde_json::from_value(arguments)
                        .map_err(|e| failure("invalid_input", &e.to_string()))?;
                    if args.count > MAX_PROVISION {
                        return Err(failure(
                            "invalid_input",
                            &format!("count is at most {MAX_PROVISION}"),
                        ));
                    }
                    let ids = self
                        .graphs
                        .get_mut(&id)
                        .expect("checked document")
                        .provision(args.count, args.prefix.as_deref());
                    json!({"ids": ids})
                } else if node_verbs::is_verb(&operation) {
                    let context = self.context();
                    let doc = self.graph(&id)?;
                    let edits =
                        node_verbs::edits(&operation, arguments, doc.graph_data(), &context)?;
                    let stage = crate::guard::guarded(&operation, || {
                        doc.stage_core(
                            &target,
                            edits,
                            Origin::new(&operation, "runtime").with_cause(cause),
                            &context,
                        )
                    })
                    .map_err(|panic| panic.refusal(&operation, crate::guard::graph_call_effect()))?
                    .map_err(refused)?;
                    return self.commit_stage(command_id, &id, stage, None);
                } else if operation == "document.undo" || operation == "document.redo" {
                    if matches!(target, Target::Fence(Fence::NodeScoped(_))) {
                        return Err(failure(
                            "invalid_argument",
                            "undo and redo restore the whole document; use a whole_document fence",
                        ));
                    }
                    if arguments != json!({}) {
                        return Err(failure("invalid_input", "unknown history arguments"));
                    }
                    let context = self.context();
                    let doc = self.graphs.get_mut(&id).expect("checked document");
                    let mut receipt = if operation == "document.undo" {
                        doc.undo(&target, "runtime", &context)
                    } else {
                        doc.redo(&target, "runtime", &context)
                    }
                    .map_err(refused)?;
                    // The undo command's own cause (`docs/cardo-wire-v3.md` §18).
                    receipt.cause = cause;
                    changes.push(Self::change(
                        ChangeKind::Receipt,
                        Some(doc),
                        Some(json!(receipt)),
                        None,
                    ));
                    json!(receipt)
                } else {
                    let mut context = self.context();
                    context.caller = caller;
                    let entry = context
                        .registry()
                        .require_operation(&operation)
                        .map_err(refused)?;
                    let provider = entry.provider.clone();
                    if !entry.declaration.kind.is_command() {
                        return Err(failure(
                            "invalid_argument",
                            "an ingest operation runs through ingest.attach, not as a command",
                        ));
                    }
                    entry
                        .declaration
                        .input
                        .check(&arguments, "input")
                        .map_err(|v| input_refused(&v, "input."))?;
                    if let Some(binding) = self.bindings.get(&operation) {
                        if binding.provider != provider {
                            return Err(failure("provider_mismatch", &operation));
                        }
                        let graph = self
                            .graphs
                            .get_mut(&id)
                            .ok_or_else(|| failure("document_not_open", &id))?;
                        let wire_edits = arguments.get("edits").cloned().unwrap_or_default();
                        // The handler reads the committed graph and returns
                        // edits; a panic in it stages nothing (guard.rs).
                        let result = crate::guard::guarded(&operation, || {
                            (binding.handler)(graph, &context, arguments)
                        })
                        .map_err(|panic| {
                            handler_failure(
                                panic.refusal(&operation, crate::guard::graph_call_effect()),
                                entry.declaration.effect.is_write(),
                            )
                        })?
                        .map_err(|error| rooted(refused(error), &wire_edits))?;
                        entry
                            .declaration
                            .output
                            .check(&result.value, "output")
                            .map_err(|v| {
                                invalid_handler_output(v, entry.declaration.effect.is_write())
                            })?;
                        if !entry.declaration.effect.is_write() {
                            if result.edits.is_some() {
                                return Err(failure(
                                    "invalid_input",
                                    "a read operation cannot propose edits",
                                ));
                            }
                            return Ok(AdapterDispatchReport {
                                disposition: AdapterDisposition::Complete(CommandOutcome::Read {
                                    value: result.value,
                                    fence: graph.fence(),
                                }),
                                changes: vec![],
                                shutdown_persistence: None,
                            });
                        }
                        if let Some(edits) = result.edits {
                            return self
                                .stage_edits(
                                    command_id,
                                    &id,
                                    target,
                                    edits,
                                    &operation,
                                    cause,
                                    result.value,
                                )
                                .map_err(|failure| rooted(failure, &wire_edits));
                        }
                        result.value
                    } else {
                        // A worker reads a whole snapshot, so read
                        // predicates are not its complete premise (ingest
                        // spec §3.4 excepts ingest calls only).
                        if matches!(target, Target::Fence(Fence::NodeScoped(_))) {
                            return Err(failure(
                                "invalid_argument",
                                "a provider operation takes a whole_document fence",
                            ));
                        }
                        let doc = self.graph(&id)?;
                        let snapshot = Snapshot {
                            fence: doc.fence(),
                            generation: context.generation(),
                            nodes: doc
                                .graph_data()
                                .nodes()
                                .values()
                                .map(AsRef::as_ref)
                                .collect(),
                            history: HistoryReadback::of(doc),
                        };
                        return self.worker_request(
                            command_id,
                            &provider,
                            &operation,
                            json!({"snapshot": snapshot, "arguments": arguments}),
                            Pending::Operation {
                                graph_id: id,
                                target,
                                operation: operation.clone(),
                                generation: context.generation(),
                                output: entry.declaration.output.clone(),
                                read_fence: (!entry.declaration.effect.is_write())
                                    .then(|| doc.fence()),
                                cause,
                            },
                        );
                    }
                }
            }
        };
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded { value }),
            changes,
            shutdown_persistence: None,
        })
    }
}
