//! Extension work, stage validation, and completion on the graph lane.

use super::*;

impl<D: Rules + Send + 'static> CoreAdapter<D>
where
    D::Edit: Send,
{
    pub(super) fn start_worker(
        &mut self,
        provider: &str,
    ) -> Result<Option<WorkerInstance>, DispatchFailure> {
        self.sourced.remove(provider);
        if let Some(factory) = self.in_process.get(provider) {
            return Ok(Some(WorkerInstance {
                fork: None,
                queue: None,
                call: Arc::new(Mutex::new(factory())),
                abort: None,
            }));
        }
        let Some(config) = self.worker_configs.get(provider) else {
            let Some(call) = self
                .worker_source
                .as_ref()
                .and_then(|source| source(provider))
            else {
                return Ok(None);
            };
            self.sourced.insert(provider.into());
            return Ok(Some(WorkerInstance {
                fork: call.contextual_fork_factory(),
                queue: call.queued_calls(),
                abort: call.abort_handle(),
                call: Arc::new(Mutex::new(call)),
            }));
        };
        let (worker, _) = WorkerRuntime::start(config, &[]).map_err(|error| DispatchFailure {
            code: error.code,
            message: error.message,
            details: error.details,
        })?;
        Ok(Some(WorkerInstance {
            fork: None,
            queue: None,
            abort: Some(worker.abort_handle()),
            call: Arc::new(Mutex::new(Box::new(worker))),
        }))
    }
    pub(super) fn retire_worker(worker: WorkerInstance) {
        // A call may hold the lock. Kill it now so the owner never waits for
        // the old generation, then reap on a separate thread after it exits.
        // An in-process call can't be killed; its thread waits it out.
        if let Some(abort) = &worker.abort {
            let _ = abort.kill();
        }
        thread::Builder::new()
            .name("cardo-worker-retire".into())
            .spawn(move || {
                worker.call.lock().expect("worker lock").shutdown();
            })
            .expect("spawn a worker retire thread");
    }

    pub(super) fn publish_registry(&self) {
        let registry = self.registry.snapshot();
        for instance in self.workers.values() {
            let call = instance.call.clone();
            let registry = registry.clone();
            let timeout = self.timeout;
            thread::spawn(move || {
                let _ = call
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .registry(registry, timeout);
            });
        }
    }

    pub(super) fn worker_request(
        &mut self,
        command_id: CommandId,
        provider: &str,
        operation: &str,
        input: Value,
        pending: Pending<D::Edit>,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        if !self.workers.contains_key(provider) && !self.call_workers.contains_key(operation) {
            return Err(failure("worker_unknown", provider));
        }
        let work = WorkRequest {
            work_id: uuid::Uuid::new_v4(),
            command_id,
            kind: "core.worker".into(),
            input: json!({"provider": provider, "operation": operation, "input": input}),
            fence: None,
        };
        self.pending.insert(work.work_id, pending);
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Pending(work),
            changes: vec![],
            shutdown_persistence: None,
        })
    }
    #[allow(clippy::too_many_arguments)]
    fn check_request(
        &mut self,
        command_id: CommandId,
        graph_id: String,
        stage: Stage<D::Edit>,
        checks: Vec<StageCheck>,
        violations: Vec<Value>,
        index: usize,
        value: Option<Value>,
        dry_run: bool,
        preview: Option<batch::Preview<D::Edit>>,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let check = &checks[index];
        let provider = check.provider.clone();
        let input = if check.by_type {
            json!({"document_id": graph_id, "generation": stage.generation(), "node":check.value})
        } else {
            json!({"generation":stage.generation(),"check":check.check,"value":check.value})
        };
        let operation = if check.by_type {
            "validate"
        } else {
            "checks.run"
        };
        self.worker_request(
            command_id,
            &provider,
            operation,
            input,
            Pending::Check {
                graph_id,
                stage,
                checks,
                violations,
                index,
                value,
                dry_run,
                preview,
            },
        )
    }
    pub(super) fn commit_stage(
        &mut self,
        command_id: CommandId,
        id: &str,
        stage: Stage<D::Edit>,
        value: Option<Value>,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.finish_stage(command_id, id, stage, value, false, None)
    }
    pub(super) fn finish_stage(
        &mut self,
        command_id: CommandId,
        id: &str,
        mut stage: Stage<D::Edit>,
        value: Option<Value>,
        dry_run: bool,
        preview: Option<batch::Preview<D::Edit>>,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        if !dry_run {
            self.invalidate_batch_prefixes(Some(id));
        }
        let registry = self.registry.snapshot();
        let mut checks: Vec<StageCheck> = stage
            .extension_checks()
            .iter()
            .filter_map(|id| {
                stage.candidate().get(id).map(|node| StageCheck {
                    provider: node.provider.clone(),
                    check: node.type_name.clone(),
                    value: json!(node.as_ref()),
                    path: id.clone(),
                    by_type: true,
                    named: registry
                        .checks()
                        .get(&node.type_name)
                        .is_some_and(|c| c.provider == node.provider),
                })
            })
            .collect();
        checks.extend(stage.prepared_checks().iter().map(|c| StageCheck {
            provider: c.provider.clone(),
            check: c.check.clone(),
            value: c.value.clone(),
            path: c.path.clone(),
            by_type: false,
            named: true,
        }));
        for check in &checks {
            if check.named
                && (!registry.providers().contains_key(&check.provider)
                    || registry
                        .checks()
                        .get(&check.check)
                        .is_none_or(|c| c.provider != check.provider))
            {
                return Err(DispatchFailure {
                    code: "check_missing".into(),
                    message: format!(
                        "provider {:?} does not declare check {:?}",
                        check.provider, check.check
                    ),
                    details: json!({"provider":check.provider,"check":check.check,"violations":[{
                        "path":check.path,"rule":"check_missing","message":format!("provider {:?} does not declare check {:?}",check.provider,check.check),
                        "fix":"load the provider declaring the check, or correct the prepared check"}]}),
                });
            }
        }
        if !checks.is_empty() {
            return self.check_request(
                command_id,
                id.into(),
                stage,
                checks,
                vec![],
                0,
                value,
                dry_run,
                preview,
            );
        }
        stage.extension_checks_passed();
        if dry_run {
            let candidate = stage.candidate();
            let changes = candidate.changes();
            let nodes = |ids: &std::collections::BTreeSet<String>| -> Vec<Value> {
                ids.iter()
                    .filter_map(|id| candidate.get(id))
                    .map(|node| json!(node))
                    .collect()
            };
            let mut value = value.unwrap_or_else(|| json!({}));
            value["changed"] = json!({"created": nodes(&changes.created),
                "changed": nodes(&changes.changed), "deleted": changes.deleted});
            self.keep_batch_preview(preview);
            return Ok(AdapterDispatchReport {
                disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded { value }),
                changes: vec![],
                shutdown_persistence: None,
            });
        }
        let context = self.context();
        let graph = self.graphs.get_mut(id).expect("checked document");
        if let Some(fence) = stage.no_edit_batch_fence() {
            graph
                .check_target(&Target::Fence(Fence::WholeGraph(fence)))
                .map_err(refused)?;
            if stage.generation() != context.generation() {
                return Err(failure(
                    "registry_generation_moved",
                    "provider generation changed during operation",
                ));
            }
            return Ok(AdapterDispatchReport {
                disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                    value: value.unwrap_or_else(|| json!({})),
                }),
                changes: vec![],
                shutdown_persistence: None,
            });
        }
        let stage = rebase_guarded(graph, stage, &context)?;
        let receipt =
            crate::perf::span("commit", || graph.commit(stage, &context)).map_err(refused)?;
        let receipt_value = json!(receipt);
        let change = Self::change(
            ChangeKind::Receipt,
            Some(self.graph(id)?),
            Some(receipt_value.clone()),
            None,
        );
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: value.unwrap_or(receipt_value),
            }),
            changes: vec![change],
            shutdown_persistence: None,
        })
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn stage_edits(
        &mut self,
        command_id: CommandId,
        id: &str,
        target: Target,
        edits: Vec<D::Edit>,
        operation: &str,
        cause: Option<Value>,
        value: Value,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let context = self.context();
        let origin = Origin::new(operation, "runtime").with_cause(cause);
        let graph = self.graph(id)?;
        // Rules run on the candidate inside the panic boundary (guard.rs).
        let stage =
            crate::guard::guarded(operation, || graph.stage(&target, edits, origin, &context))
                .map_err(|panic| panic.refusal(operation, crate::guard::graph_call_effect()))?
                .map_err(refused)?;
        self.commit_stage(command_id, id, stage, Some(value))
    }

    pub(super) fn release_lane(&mut self, id: &str) {
        if let Some(resume) = self.lanes.release(id) {
            self.resume_lane(id, resume);
        }
    }
    /// Hand the lane on: resume a parked command through the owner, or keep
    /// the lane for a parked ingest commit, which the next poll makes.
    pub(super) fn resume_lane(&mut self, id: &str, resume: WorkCompletion) {
        if self.ingest_turns.remove(&resume.work_id) {
            if let Some(parked) = self.lanes.take(&resume.work_id)
                && let LaneWork::Ingest(run) = parked.command
            {
                self.ingest_holding.push((id.into(), run));
                self.ingest.waker().notify_owner();
            }
        } else if let Some(sender) = &self.completion {
            let _ = sender.send(resume);
        }
    }
    pub(super) fn complete_core_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        if let Some(parked) = self.lanes.take(&completion.work_id) {
            return match parked.command {
                LaneWork::Command(fence, command) => {
                    self.dispatch_inner(completion.command_id, fence, command)
                }
                LaneWork::Proposal(proposal) => {
                    self.commit_proposal(completion.command_id, proposal)
                }
                LaneWork::Ingest(_) => Err(failure(
                    "unexpected_work",
                    "an ingest commit is not resumed",
                )),
            };
        }
        let pending = self
            .pending
            .remove(&completion.work_id)
            .ok_or_else(|| failure("unexpected_work", "work is no longer pending"))?;
        match pending {
            Pending::Registry { .. } => Ok(AdapterDispatchReport {
                disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                    value: completion.result?,
                }),
                changes: Vec::new(),
                shutdown_persistence: None,
            }),
            Pending::Batch { run, output } => self.complete_batch_worker(completion, run, output),
            Pending::Sourced(sourced) => {
                self.complete_sourced(completion.command_id, sourced, completion.result)
            }
            Pending::Operation {
                graph_id,
                target,
                operation,
                generation,
                output,
                read_fence,
                cause,
                ..
            } => {
                if generation != self.registry.generation() {
                    return Err(failure(
                        "registry_generation_moved",
                        "provider generation changed during operation",
                    ));
                }
                let write = read_fence.is_none();
                let reply = completion.result.map_err(|f| handler_failure(f, write))?;
                let proposed: ProposedBatch = serde_json::from_value(reply)
                    .map_err(|e| failure("worker_result_invalid", &e.to_string()))?;
                output
                    .check(&proposed.value, "output")
                    .map_err(|v| invalid_handler_output(v, write))?;
                if proposed.generation != generation {
                    return Err(failure(
                        "registry_generation_moved",
                        "worker proposal generation differs",
                    ));
                }
                let proposal_target = Target::Fence(proposed.fence);
                if matches!(target, Target::Fence(_)) && proposal_target != target {
                    return Err(failure("stale_target", "worker proposal fence differs"));
                }
                self.check_target(&graph_id, &proposal_target)?;
                if let Some(fence) = read_fence {
                    if !proposed.edits.as_array().is_some_and(Vec::is_empty) {
                        return Err(failure(
                            "invalid_input",
                            "a read operation cannot propose edits",
                        ));
                    }
                    return Ok(AdapterDispatchReport {
                        disposition: AdapterDisposition::Complete(CommandOutcome::Read {
                            value: proposed.value,
                            fence,
                        }),
                        changes: vec![],
                        shutdown_persistence: None,
                    });
                }
                let wire_edits = proposed.edits.clone();
                let edits = (self.decode_edits)(proposed.edits)
                    .map_err(|error| rooted(refused(error), &wire_edits))?;
                self.stage_edits(
                    completion.command_id,
                    &graph_id,
                    proposal_target,
                    edits,
                    &operation,
                    cause,
                    proposed.value,
                )
                .map_err(|failure| rooted(failure, &wire_edits))
            }
            Pending::Check {
                graph_id,
                mut stage,
                checks,
                mut violations,
                index,
                value,
                dry_run,
                preview,
            } => {
                if stage.generation() != self.registry.generation() {
                    return Err(failure(
                        "registry_generation_moved",
                        "provider generation changed during operation",
                    ));
                }
                let reply = completion.result?;
                let check = &checks[index];
                if check.named {
                    #[derive(Deserialize)]
                    #[serde(deny_unknown_fields)]
                    struct CheckViolation {
                        path: String,
                        rule: String,
                        message: String,
                        fix: String,
                    }
                    #[derive(Deserialize)]
                    #[serde(deny_unknown_fields)]
                    struct Answer {
                        violations: Vec<CheckViolation>,
                    }
                    let answer: Answer = serde_json::from_value(reply)
                        .map_err(|e| failure("worker_result_invalid", &e.to_string()))?;
                    for v in answer.violations {
                        let path = match (check.path.is_empty(), v.path.is_empty()) {
                            (true, _) => v.path,
                            (_, true) => check.path.clone(),
                            _ => format!("{}.{}", check.path, v.path),
                        };
                        violations.push(
                            json!({"path":path,"rule":v.rule,"message":v.message,"fix":v.fix}),
                        );
                    }
                } else {
                    #[derive(Deserialize)]
                    #[serde(deny_unknown_fields)]
                    struct Check {
                        valid: bool,
                    }
                    let answer: Check = serde_json::from_value(reply)
                        .map_err(|e| failure("worker_result_invalid", &e.to_string()))?;
                    if !answer.valid {
                        return Err(failure("extension_validation_refused", &check.path));
                    }
                }
                if index + 1 < checks.len() {
                    return self.check_request(
                        completion.command_id,
                        graph_id,
                        stage,
                        checks,
                        violations,
                        index + 1,
                        value,
                        dry_run,
                        preview,
                    );
                }
                if !violations.is_empty() {
                    return Err(DispatchFailure {
                        code: "extension_validation_refused".into(),
                        message: "the stage failed its checks".into(),
                        details: json!({"violations":violations}),
                    });
                }
                stage.extension_checks_passed();
                self.finish_stage(
                    completion.command_id,
                    &graph_id,
                    stage,
                    value,
                    dry_run,
                    preview,
                )
            }
        }
    }
}

/// A node-scoped stage's rebase re-runs the rules on live state; it runs
/// inside the panic boundary (guard.rs), before commit changes anything.
fn rebase_guarded<D: Rules>(
    graph: &Graph<D>,
    stage: Stage<D::Edit>,
    context: &Context,
) -> Result<Stage<D::Edit>, DispatchFailure> {
    let operation = stage.origin().operation.clone();
    crate::guard::guarded(&operation, || graph.rebase_for_commit(stage, context))
        .map_err(|panic| panic.refusal(&operation, crate::guard::graph_call_effect()))?
        .map_err(refused)
}
