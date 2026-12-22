//! Admission, dispatch, cancellation, and terminal replies for accepted commands.

use super::*;

impl<A: DispatchAdapter> OwnerLoop<A> {
    pub(super) fn admit(
        &mut self,
        client: ClientId,
        request: &Request,
        permit: Permit,
    ) -> Result<SubmissionReceipt, AdmissionRefusal> {
        if self.availability != Availability::Running {
            return Err(refusal("unavailable", "runtime admission is closed"));
        }
        let command_id = Uuid::new_v4();
        let admitted = self.next_seq();
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        let graph = match request {
            Request::Command(CommandRequest::Guarded { fence, command }) => {
                fence.graph_id.clone().or_else(|| addressed_graph(command))
            }
            Request::Command(CommandRequest::Unguarded(command)) => addressed_graph(command),
            _ => None,
        };
        let kind = match request {
            Request::Command(_) => LiveKind::Command,
            Request::Cancel(_) => LiveKind::Cancel,
            Request::ActorReset | Request::Shutdown(_) => LiveKind::Lifecycle,
        };
        let (emits_settlement, read) = match request {
            Request::Command(
                CommandRequest::Guarded { command, .. } | CommandRequest::Unguarded(command),
            ) => (
                self.adapter.emits_settlement(command),
                // Pinned before the key claim and kept until the command
                // settles, so a keyed replay and work that settles after
                // the registry moved keep the effect they were admitted with.
                self.adapter.reads(command),
            ),
            _ => (true, false),
        };
        self.live.insert(
            command_id,
            LiveCommand {
                emits_settlement,
                client,
                admitted,
                reply: reply_tx,
                _permit: permit,
                pending: None,
                kind,
                graph,
                key: None,
                receipt: None,
                store_writes: Default::default(),
                read,
            },
        );
        self.active_clients
            .lock()
            .expect("active clients lock")
            .insert(command_id, client);
        let holds = match request {
            Request::Command(
                CommandRequest::Guarded { command, .. } | CommandRequest::Unguarded(command),
            ) => self.adapter.holds(command),
            _ => false,
        };
        let receipt = SubmissionReceipt {
            holds,
            command_id,
            reply: ReplyWaiter { receiver: reply_rx },
        };
        Ok(receipt)
    }
    pub(super) fn process_admitted(
        &mut self,
        command_id: CommandId,
        client: ClientId,
        role: ClientRole,
        request: Request,
    ) {
        match request {
            Request::Command(command) => self.dispatch(command_id, command),
            Request::Cancel(cancel) => self.cancel(command_id, client, role, cancel),
            Request::ActorReset => {
                if role != ClientRole::Owner {
                    self.terminalize(
                        command_id,
                        RequestOutcome::Lifecycle(LifecycleOutcome::Refused {
                            failure: dispatch_failure("unauthorized", "only owner may reset"),
                        }),
                    );
                } else {
                    self.begin_lifecycle(command_id, LifecycleRequest::ResetActor);
                }
            }
            Request::Shutdown(request) => {
                if role != ClientRole::Owner {
                    self.terminalize(
                        command_id,
                        RequestOutcome::Lifecycle(LifecycleOutcome::Refused {
                            failure: dispatch_failure("unauthorized", "only owner may shutdown"),
                        }),
                    );
                } else {
                    self.begin_shutdown(command_id, request);
                }
            }
        }
    }
    fn dispatch(&mut self, id: CommandId, request: CommandRequest) {
        if !self.claim(id, &request) {
            return;
        }
        if let Some(live) = self.live.get(&id) {
            cardo_store::managed::enter_call(&live.store_writes);
        }
        let result = match request {
            CommandRequest::Unguarded(command) => self.adapter.dispatch(id, command),
            CommandRequest::Guarded { fence, command } => {
                if fence.host_incarnation != self.incarnation {
                    Err(dispatch_failure(
                        "host_incarnation_conflict",
                        "guard belongs to a prior host incarnation",
                    ))
                } else {
                    self.adapter.dispatch_guarded(id, fence, command)
                }
            }
        };
        let finalized = self.adapter.after_dispatch();
        self.capture_all(finalized, Some(id));
        match result {
            Ok(report) => {
                self.capture_all(report.changes, Some(id));
                match report.disposition {
                    AdapterDisposition::Complete(outcome) => {
                        self.terminalize(id, RequestOutcome::Command(outcome))
                    }
                    AdapterDisposition::Pending(work) => {
                        if let Some(live) = self.live.get_mut(&id) {
                            live.pending = Some(work.work_id);
                        }
                        if let Err(error) = self.adapter.start_work(
                            work,
                            self.work_tx.clone(),
                            self.executor.as_ref(),
                        ) {
                            self.terminalize(
                                id,
                                RequestOutcome::Command(CommandOutcome::Unavailable {
                                    failure: dispatch_failure(&error.code, &error.message),
                                }),
                            );
                        }
                    }
                }
            }
            Err(failure) => {
                self.terminalize(
                    id,
                    RequestOutcome::Command(CommandOutcome::Refused { failure }),
                );
            }
        }
    }
    /// Claims the command's idempotency key ahead of every other check
    /// (`docs/cardo-wire-v3.md` §16). False when the claim answered the command.
    fn claim(&mut self, id: CommandId, request: &CommandRequest) -> bool {
        let command = match request {
            CommandRequest::Unguarded(command) | CommandRequest::Guarded { command, .. } => command,
        };
        let Some(key) = self.adapter.idempotency(command) else {
            return true;
        };
        let refused = |code: &str, message: &str| CommandOutcome::Refused {
            failure: DispatchFailure {
                code: code.into(),
                message: message.into(),
                details: json!({"operation": key.scope, "key": key.key}),
            },
        };
        let answer = match self.keys.claim(&key, id, Instant::now()) {
            Claim::Perform => {
                if let Some(live) = self.live.get_mut(&id) {
                    live.key = Some(key);
                }
                return true;
            }
            Claim::Done(outcome) => outcome,
            Claim::InFlight => refused(
                "idempotency_in_flight",
                "a live command holds this idempotency key",
            ),
            Claim::Uncertain => refused(
                "idempotency_uncertain",
                "this idempotency key's call has an unknown outcome",
            ),
        };
        self.terminalize(id, RequestOutcome::Command(answer));
        false
    }
    fn cancel(
        &mut self,
        cancel_id: CommandId,
        client: ClientId,
        role: ClientRole,
        request: CancelRequest,
    ) {
        let target = request.target_command_id;
        let Some(target_live) = self.live.get(&target) else {
            let outcome = self
                .tombstones
                .iter()
                .find(|t| t.client == client && t.command_id == target)
                .map(|t| {
                    if request.preempted {
                        CancelOutcome::Suppressed {
                            command_id: target,
                            execution: ExecutionCancel::Requested,
                        }
                    } else {
                        CancelOutcome::AlreadyTerminal {
                            command_id: target,
                            terminal_seq: t.terminal,
                        }
                    }
                })
                .unwrap_or(CancelOutcome::UnknownOrExpired { command_id: target });
            self.terminalize(cancel_id, RequestOutcome::Cancel(outcome));
            return;
        };
        if target_live.client != client && role != ClientRole::Owner {
            self.terminalize(
                cancel_id,
                RequestOutcome::Cancel(CancelOutcome::Refused {
                    command_id: target,
                    failure: dispatch_failure(
                        "unauthorized",
                        "only origin client or owner may cancel",
                    ),
                }),
            );
            return;
        }
        if !matches!(target_live.kind, LiveKind::Command) {
            self.terminalize(
                cancel_id,
                RequestOutcome::Cancel(CancelOutcome::Refused {
                    command_id: target,
                    failure: dispatch_failure(
                        "target_not_cancellable",
                        "only ordinary commands are cancellation targets",
                    ),
                }),
            );
            return;
        }
        let work = target_live.pending;
        match work {
            Some(work_id) => match self.adapter.cancel_work(work_id) {
                Ok(report) => {
                    self.capture_all(report.changes, Some(cancel_id));
                    match report.disposition {
                        AdapterCancelDisposition::Suppressed => {
                            let execution = self
                                .executor
                                .cancel(work_id)
                                .unwrap_or_else(|error| ExecutionCancel::Failed { failure: error });
                            self.terminalize(
                                target,
                                RequestOutcome::Command(self.adapter.cancelled_command_outcome()),
                            );
                            self.terminalize(
                                cancel_id,
                                RequestOutcome::Cancel(CancelOutcome::Suppressed {
                                    command_id: target,
                                    execution,
                                }),
                            );
                        }
                        AdapterCancelDisposition::AlreadyTerminal { outcome } => {
                            self.terminalize(target, RequestOutcome::Command(outcome));
                            self.terminalize(
                                cancel_id,
                                RequestOutcome::Cancel(CancelOutcome::AlreadyTerminal {
                                    command_id: target,
                                    terminal_seq: self.seq,
                                }),
                            );
                        }
                    }
                }
                Err(failure) => self.terminalize(
                    cancel_id,
                    RequestOutcome::Cancel(CancelOutcome::Uncertain { failure }),
                ),
            },
            None => self.terminalize(
                cancel_id,
                RequestOutcome::Cancel(CancelOutcome::Refused {
                    command_id: target,
                    failure: dispatch_failure(
                        "target_not_cancellable",
                        "target is not pending external work",
                    ),
                }),
            ),
        }
    }

    pub(super) fn drain_work(&mut self) {
        while let Ok(completion) = self.work_rx.try_recv() {
            self.complete_work(completion);
        }
    }
    pub(super) fn complete_work(&mut self, completion: WorkCompletion) {
        let command_id = completion.command_id;
        if !self.live.contains_key(&command_id) {
            return;
        }
        cardo_store::managed::enter_call(&self.live[&command_id].store_writes);
        let result = self.adapter.complete_work(completion);
        let finalized = self.adapter.after_dispatch();
        self.capture_all(finalized, Some(command_id));
        match result {
            Ok(report) => {
                self.capture_all(report.changes, Some(command_id));
                if self
                    .pending_shutdown_policy
                    .as_ref()
                    .is_some_and(|policy| policy.command_id == command_id)
                {
                    self.pending_shutdown_policy = None;
                    match report.disposition {
                        AdapterDisposition::Complete(outcome) => self.finish_shutdown_policy(
                            command_id,
                            outcome,
                            report.shutdown_persistence,
                        ),
                        AdapterDisposition::Pending(_) => self.terminalize(
                            command_id,
                            RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain {
                                failure: dispatch_failure(
                                    "shutdown_policy_pending_twice",
                                    "shutdown policy completion remained pending",
                                ),
                            }),
                        ),
                    }
                    return;
                }
                match report.disposition {
                    AdapterDisposition::Complete(outcome) => {
                        self.terminalize(command_id, RequestOutcome::Command(outcome))
                    }
                    AdapterDisposition::Pending(work) => {
                        if let Some(live) = self.live.get_mut(&command_id) {
                            live.pending = Some(work.work_id);
                        }
                        if let Err(error) = self.adapter.start_work(
                            work,
                            self.work_tx.clone(),
                            self.executor.as_ref(),
                        ) {
                            self.terminalize(
                                command_id,
                                RequestOutcome::Command(CommandOutcome::Unavailable {
                                    failure: dispatch_failure(&error.code, &error.message),
                                }),
                            );
                        }
                    }
                }
            }
            Err(failure) => {
                if self
                    .pending_shutdown_policy
                    .as_ref()
                    .is_some_and(|policy| policy.command_id == command_id)
                {
                    self.pending_shutdown_policy = None;
                    self.terminalize(
                        command_id,
                        RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain { failure }),
                    );
                } else {
                    self.terminalize(
                        command_id,
                        RequestOutcome::Command(CommandOutcome::Uncertain { failure }),
                    );
                }
            }
        }
    }

    pub(super) fn terminalize(&mut self, id: CommandId, mut outcome: RequestOutcome) {
        if let Some(live) = self.live.remove(&id) {
            if let RequestOutcome::Command(
                CommandOutcome::Refused { failure } | CommandOutcome::Unavailable { failure },
            ) = &mut outcome
            {
                if live.store_writes.wrote() {
                    failure.details["effect"] = json!("unknown");
                }
                // A declared read that wrote the store stays unknown.
                if live.read && !live.store_writes.wrote() && failure.details["effect"] == "unknown"
                {
                    failure.details["effect"] = json!("none");
                    // A tracked read may have run. Its old fix describes
                    // replay of a write whose effect is unknown.
                    if failure.details["call"].is_string()
                        && matches!(failure.code.as_str(), "call_cancelled" | "call_timeout")
                        && let Some(violations) = failure.details["violations"].as_array_mut()
                    {
                        for violation in violations.iter_mut().filter(|v| v["rule"] == failure.code)
                        {
                            violation["fix"] = json!("the read can be repeated");
                        }
                    }
                }
            }
            if let (Some(key), RequestOutcome::Command(command)) = (&live.key, &outcome) {
                self.keys.settle(key, id, command, Instant::now());
            }
            self.active_clients
                .lock()
                .expect("active clients lock")
                .remove(&id);
            if live.emits_settlement {
                self.capture_settlement(id, live.graph, live.read, &mut outcome);
            }
            let terminal = self.next_seq();
            let is_command = matches!(outcome, RequestOutcome::Command(_));
            let _ = live.reply.send(CorrelatedReply {
                client_id: live.client,
                command_id: id,
                admitted_seq: live.admitted,
                terminal_seq: terminal,
                outcome,
                receipt: live.receipt,
            });
            if is_command {
                self.tombstones.push_back(Tombstone {
                    command_id: id,
                    client: live.client,
                    terminal,
                });
                while self.tombstones.len() > self.config.terminal_tombstone_capacity.get() {
                    self.tombstones.pop_front();
                }
            }
        }
    }
}
