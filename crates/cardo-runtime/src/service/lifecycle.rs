//! Actor reset, orderly shutdown, and unexpected owner loss.

use super::*;

impl<A: DispatchAdapter> OwnerLoop<A> {
    pub(super) fn begin_lifecycle(&mut self, id: CommandId, request: LifecycleRequest) {
        if self.pending_lifecycle.is_some() {
            self.terminalize(
                id,
                RequestOutcome::Lifecycle(LifecycleOutcome::Refused {
                    failure: dispatch_failure(
                        "lifecycle_busy",
                        "another lifecycle request is active",
                    ),
                }),
            );
            return;
        }
        let result = self
            .lifecycle
            .as_mut()
            .expect("lifecycle available")
            .request(request.clone(), self.lifecycle_tx.clone());
        match result {
            Ok(()) => {
                self.pending_lifecycle = Some(PendingLifecycle {
                    command_id: id,
                    request,
                    settled: vec![],
                    cancelled: vec![],
                    saved: false,
                })
            }
            Err(failure) => {
                self.terminalize(id, RequestOutcome::Lifecycle(lifecycle_failure(failure)))
            }
        }
    }
    pub(super) fn begin_shutdown(&mut self, id: CommandId, request: ShutdownRequest) {
        let policy = request.policy;
        match self.adapter.apply_shutdown_policy(id, policy) {
            Ok(report) => {
                self.capture_all(report.changes, Some(id));
                match report.disposition {
                    AdapterDisposition::Complete(outcome) => {
                        self.finish_shutdown_policy(id, outcome, report.shutdown_persistence)
                    }
                    AdapterDisposition::Pending(work) => {
                        if let Some(live) = self.live.get_mut(&id) {
                            live.pending = Some(work.work_id);
                        }
                        self.pending_shutdown_policy =
                            Some(PendingShutdownPolicy { command_id: id });
                        if let Err(error) = self.executor.start(work, self.work_tx.clone()) {
                            self.pending_shutdown_policy = None;
                            self.terminalize(
                                id,
                                RequestOutcome::Lifecycle(LifecycleOutcome::Unavailable {
                                    failure: dispatch_failure(&error.code, &error.message),
                                }),
                            );
                        }
                    }
                }
            }
            Err(failure) => self.terminalize(
                id,
                RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain { failure }),
            ),
        }
    }
    pub(super) fn finish_shutdown_policy(
        &mut self,
        id: CommandId,
        outcome: CommandOutcome,
        attestation: Option<ShutdownPersistence>,
    ) {
        match outcome {
            CommandOutcome::Succeeded { .. } | CommandOutcome::Read { .. } => match attestation {
                Some(ShutdownPersistence::Saved { .. }) => self.proceed_shutdown(id, true),
                Some(ShutdownPersistence::NotSaved) => self.proceed_shutdown(id, false),
                None => self.terminalize(
                    id,
                    RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain {
                        failure: dispatch_failure(
                            "shutdown_unattested",
                            "successful shutdown policy carried no persistence attestation",
                        ),
                    }),
                ),
            },
            CommandOutcome::Refused { failure } => self.terminalize(
                id,
                RequestOutcome::Lifecycle(LifecycleOutcome::Refused { failure }),
            ),
            CommandOutcome::Unavailable { failure } => self.terminalize(
                id,
                RequestOutcome::Lifecycle(LifecycleOutcome::Unavailable { failure }),
            ),
            CommandOutcome::Uncertain { failure } => self.terminalize(
                id,
                RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain { failure }),
            ),
        }
    }
    fn proceed_shutdown(&mut self, id: CommandId, saved: bool) {
        self.availability = Availability::Closing;
        self.capture(
            AdapterChange {
                kind: ChangeKind::AvailabilityChanged,
                graph: None,
                detail: None,
                graph_id: None,
                registry_generation: None,
                job: None,
            },
            Some(id),
        );
        if let Some(pending) = self.pending_lifecycle.take() {
            self.terminalize(
                pending.command_id,
                RequestOutcome::Lifecycle(LifecycleOutcome::Unavailable {
                    failure: dispatch_failure(
                        "shutdown_cancelled",
                        "shutdown superseded the active lifecycle request",
                    ),
                }),
            );
        }
        let ids: Vec<_> = self
            .live
            .keys()
            .copied()
            .filter(|other| *other != id)
            .collect();
        let mut settled = vec![];
        let mut cancelled = vec![];
        for other in ids {
            if let Some(live) = self.live.get(&other)
                && let Some(work) = live.pending
            {
                let _ = self.adapter.cancel_work(work);
                let _ = self.executor.cancel(work);
            }
            let kind = self
                .live
                .get(&other)
                .map(|live| live.kind)
                .expect("live command");
            match kind {
                LiveKind::Command => {
                    cancelled.push(other);
                    self.terminalize(
                        other,
                        RequestOutcome::Command(CommandOutcome::Unavailable {
                            failure: dispatch_failure(
                                "shutdown_cancelled",
                                "accepted command cancelled by shutdown",
                            ),
                        }),
                    );
                }
                LiveKind::Cancel => {
                    settled.push(other);
                    self.terminalize(
                        other,
                        RequestOutcome::Cancel(CancelOutcome::Uncertain {
                            failure: dispatch_failure(
                                "shutdown_cancelled",
                                "cancellation control interrupted by shutdown",
                            ),
                        }),
                    );
                }
                LiveKind::Lifecycle => {
                    settled.push(other);
                    self.terminalize(
                        other,
                        RequestOutcome::Lifecycle(LifecycleOutcome::Unavailable {
                            failure: dispatch_failure(
                                "shutdown_cancelled",
                                "lifecycle control interrupted by shutdown",
                            ),
                        }),
                    );
                }
            }
        }
        let result = self
            .lifecycle
            .as_mut()
            .expect("lifecycle available")
            .request(
                LifecycleRequest::Stop {
                    reason: CloseReason::Graceful,
                },
                self.lifecycle_tx.clone(),
            );
        match result {
            Ok(()) => {
                self.pending_lifecycle = Some(PendingLifecycle {
                    command_id: id,
                    request: LifecycleRequest::Stop {
                        reason: CloseReason::Graceful,
                    },
                    settled,
                    cancelled,
                    saved,
                })
            }
            Err(failure) => {
                self.terminalize(id, RequestOutcome::Lifecycle(lifecycle_failure(failure)))
            }
        }
    }

    pub(super) fn drain_lifecycle(&mut self) -> Result<(), OwnerFailure> {
        while let Ok(result) = self.lifecycle_rx.try_recv() {
            self.complete_lifecycle(result)?;
        }
        Ok(())
    }
    pub(super) fn complete_lifecycle(
        &mut self,
        result: Result<LifecycleCompletion, LifecycleFailure>,
    ) -> Result<(), OwnerFailure> {
        let Some(pending) = self.pending_lifecycle.take() else {
            return Ok(());
        };
        match (pending.request, result) {
            (LifecycleRequest::ResetActor, Ok(LifecycleCompletion::Reset(report))) => {
                self.capture(
                    AdapterChange {
                        kind: ChangeKind::ActorReset,
                        graph: None,
                        detail: None,
                        graph_id: None,
                        registry_generation: None,
                        job: None,
                    },
                    Some(pending.command_id),
                );
                self.terminalize(
                    pending.command_id,
                    RequestOutcome::Lifecycle(LifecycleOutcome::Reset(report)),
                );
            }
            (LifecycleRequest::Stop { .. }, Ok(LifecycleCompletion::Stopped(stopped))) => {
                let changes = self.adapter.shutdown().map_err(|error| OwnerFailure {
                    message: error.message,
                })?;
                self.capture_all(changes, Some(pending.command_id));
                let lifecycle = self.lifecycle.take().expect("lifecycle available");
                lifecycle.join().map_err(|error| OwnerFailure {
                    message: error.message,
                })?;
                let mut settled = pending.settled;
                settled.extend(stopped.settled);
                let mut cancelled = pending.cancelled;
                cancelled.extend(stopped.cancelled);
                let report = ShutdownReport {
                    settled,
                    cancelled,
                    uncertain: stopped.uncertain,
                    saved: pending.saved,
                    resident_stopped: true,
                    adapter_stopped: true,
                };
                self.terminalize(
                    pending.command_id,
                    RequestOutcome::Lifecycle(LifecycleOutcome::Shutdown(report.clone())),
                );
                self.broadcast_closed(CloseReason::Graceful);
                self.shutdown = Some(report);
            }
            (_, Err(failure)) => self.terminalize(
                pending.command_id,
                RequestOutcome::Lifecycle(lifecycle_failure(failure)),
            ),
            (_, Ok(_)) => self.terminalize(
                pending.command_id,
                RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain {
                    failure: dispatch_failure(
                        "lifecycle_protocol",
                        "participant returned mismatched lifecycle completion",
                    ),
                }),
            ),
        }
        Ok(())
    }

    pub(super) fn force_owner_loss(&mut self) -> Result<(), OwnerFailure> {
        self.availability = Availability::Unavailable;
        let ids: Vec<_> = self.live.keys().copied().collect();
        for id in ids {
            let kind = self
                .live
                .get(&id)
                .map(|live| live.kind)
                .expect("live command");
            let failure = dispatch_failure("owner_lost", "runtime owner input was disconnected");
            match kind {
                LiveKind::Command => self.terminalize(
                    id,
                    RequestOutcome::Command(CommandOutcome::Uncertain { failure }),
                ),
                LiveKind::Cancel => self.terminalize(
                    id,
                    RequestOutcome::Cancel(CancelOutcome::Uncertain { failure }),
                ),
                LiveKind::Lifecycle => self.terminalize(
                    id,
                    RequestOutcome::Lifecycle(LifecycleOutcome::Uncertain { failure }),
                ),
            }
        }
        if let Some(mut lifecycle) = self.lifecycle.take() {
            let _ = lifecycle.request(
                LifecycleRequest::Stop {
                    reason: CloseReason::OwnerLost,
                },
                self.lifecycle_tx.clone(),
            );
            let _ = self.adapter.shutdown();
            let _ = lifecycle.join();
        }
        self.broadcast_closed(CloseReason::OwnerLost);
        Err(OwnerFailure {
            message: "all runtime clients disconnected without orderly shutdown".into(),
        })
    }
}
