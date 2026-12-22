//! Consume, complete and abandon an externally dispatched capability.

use super::*;

impl DelegatedExecution for DelegatedExecutionHost {
    fn admit(&self, proposal: Proposal) -> HostResult<AdmissionOutcome> {
        self.admit_correlated(proposal, None)
    }

    fn readmit(
        &self,
        action_id: &ActionId,
        expected_record_version: u64,
    ) -> HostResult<AdmissionOutcome> {
        let record = self.require(action_id)?;
        if record.status != ActionStatus::Deferred
            || record.record_version != expected_record_version
        {
            return Err(HostError::new(
                "stale_action_record",
                "deferred action/version no longer current",
            ));
        }
        if record.deferred_owner.as_deref() != Some(RESUMED_OWNER) {
            return Err(HostError::new(
                "deferred_not_resumed",
                "only HostControl resume_deferred may release a deferred action",
            ));
        }
        let record = self.journal().for_use(record);
        let decision = record.decision.clone().ok_or_else(|| {
            HostError::new("deferred_not_resumed", "resume recorded no new decision")
        })?;
        self.decide(record, Some(decision))
    }

    fn consume(&self, authorization: &DispatchAuthorization) -> HostResult<ConsumeOutcome> {
        if let Err(refusal) = self.slot.check(authorization, false) {
            return Ok(ConsumeOutcome::Refused { refusal });
        }
        let record = self.require(&authorization.action_id)?;
        if record.status != ActionStatus::DispatchPrepared
            || record.record_version != authorization.record_version
        {
            return self.refuse_dispatch(
                record,
                refusal(
                    "stale_action_record",
                    "the authorized record version is no longer current",
                ),
            );
        }
        let mut record = self.journal().for_use(record);
        let bound = record.final_request.clone().ok_or_else(|| {
            HostError::new("missing_final_request", "prepared dispatch has no request")
        })?;
        let final_proposal = Proposal {
            input: bound.final_input.clone(),
            ..bound.proposal.clone()
        };
        // Rule 7 once more, at the last point before the transport call.
        if let Err(error) = rules::resolve_checks(
            self.catalog.as_ref(),
            &self.state,
            &final_proposal,
            &mut record,
            true,
        ) {
            return self.refuse_dispatch(record, refusal(error.code, error.message));
        }
        if bound.provider != authorization.provider
            || !self.state.binding_is_current(&bound.provider)
        {
            return self.refuse_dispatch(
                record,
                refusal(
                    "stale_provider_binding",
                    "the authorized provider generation is not current",
                ),
            );
        }
        // Spending the token and marking Running happen together, so a second
        // consume of the same authorization can never reach a provider.
        if !self.slot.spend(authorization) {
            return Ok(ConsumeOutcome::Refused {
                refusal: refusal(
                    "dispatch_token_spent",
                    "the one-use dispatch authorization was already spent",
                ),
            });
        }
        self.transition(record, ActionStatus::Running)?;
        Ok(ConsumeOutcome::Ready {
            final_input: bound.final_input,
        })
    }

    fn complete(
        &self,
        authorization: &DispatchAuthorization,
        outcome: DelegatedCallOutcome,
    ) -> HostResult<JournalAck> {
        if let Err(refusal) = self.slot.check(authorization, true) {
            return Err(HostError::new(refusal.code, refusal.message));
        }
        let mut record = self.require(&authorization.action_id)?;
        if record.status != ActionStatus::Running {
            return Err(HostError::new(
                "not_running",
                "only a consumed dispatch completes",
            ));
        }
        let descriptor = self
            .catalog
            .get(&record.original_proposal.capability)?
            .ok_or_else(|| {
                HostError::new(
                    "unknown_capability",
                    &record.original_proposal.capability.name,
                )
            })?;
        let (provider_outcome, status) = match outcome {
            DelegatedCallOutcome::Completed { value, is_error } => {
                let effect_observed = !is_error
                    && matches!(
                        descriptor.effect_kind,
                        EffectKind::NativeMutation
                            | EffectKind::NativeSave
                            | EffectKind::ExternalEffect
                    );
                (
                    ProviderOutcome {
                        value,
                        receipt: None,
                        effect_observed,
                    },
                    ActionStatus::OutcomeKnown,
                )
            }
            // The transport failed after the one-use token was spent, so the
            // provider may or may not have acted. That is uncertainty, not a
            // known failure, and it never becomes a model-visible success.
            DelegatedCallOutcome::TransportFailed { code, message } => (
                ProviderOutcome {
                    value: json!({"status":"failed", "code":code, "message":message}),
                    receipt: None,
                    effect_observed: false,
                },
                ActionStatus::OutcomeUncertain,
            ),
        };
        if provider_outcome.effect_observed {
            crate::record_effect_fact(&mut record.facts, descriptor.effect_kind);
        }
        record.provider_outcome = Some(provider_outcome.clone());
        let projection = if status == ActionStatus::OutcomeUncertain {
            record.reconciliation = Some(Reconciliation {
                disposition: "required_after_transport_failure".into(),
                evidence: None,
            });
            DeliveredProjection {
                value: json!({"status":"uncertain", "code":"outcome_uncertain",
                              "action_id":record.action_id.as_str()}),
                capture_id: None,
                truncated: false,
            }
        } else if descriptor.provider != authorization.provider
            || !self.state.binding_is_current(&descriptor.provider)
            || rules::check_fence(&self.state, &record.original_proposal.caller).is_err()
        {
            DeliveredProjection {
                value: json!({"status":"suppressed", "code":"retired_binding_after_effect"}),
                capture_id: None,
                truncated: false,
            }
        } else if let Err(error) = crate::schema::validate_closed(
            &descriptor.output_schema,
            &provider_outcome.value,
            descriptor.max_output_bytes,
        ) {
            DeliveredProjection {
                value: json!({"status":if provider_outcome.effect_observed && serde_json::to_vec(&provider_outcome.value).map(|bytes| bytes.len() as u64 > CAPTURE_LIMIT).unwrap_or(true) { "effect_known_capture_omitted" } else if provider_outcome.effect_observed { "effect_known_output_invalid" } else { "refused" }, "code":error.code, "message":error.message}),
                capture_id: None,
                truncated: false,
            }
        } else {
            crate::action::projected(
                self.projector.as_ref(),
                provider_outcome,
                descriptor.max_output_bytes,
            )
        };
        // The outcome and the bounded projection become durable together, so
        // there is never a persisted outcome without the projection the ack
        // names.
        record.delivered_projection = Some(projection.clone());
        let record = self.transition(record, status)?;
        let outcome_sequence = record.sequence;
        let record = if status == ActionStatus::OutcomeUncertain {
            record
        } else {
            self.transition(record, ActionStatus::DeliveryPending)?
        };
        // The durable acknowledgment releases the slot; only now may the
        // caller expose the projection.
        self.slot.release_action(&authorization.action_id);
        Ok(JournalAck {
            action_id: record.action_id,
            outcome_sequence,
            projection,
        })
    }

    fn delivered(&self, action_id: &ActionId, outcome_sequence: u64) -> HostResult<ActionRecord> {
        let mut record = self.require(action_id)?;
        if record.status != ActionStatus::DeliveryPending {
            return Err(HostError::new(
                "not_delivery_pending",
                "only an acknowledged outcome can be delivered",
            ));
        }
        if record.outcome_sequence != Some(outcome_sequence) {
            return Err(HostError::new(
                "stale_outcome_sequence",
                "the acknowledged outcome sequence is not this action's",
            ));
        }
        record.delivery_attempts.push(DeliveryAttempt {
            attempt: record.delivery_attempts.len() as u8 + 1,
            timestamp_ms: now_ms(),
            scheduled_delay_ms: None,
            error: None,
        });
        record.facts.delivered = true;
        self.transition(record, ActionStatus::Delivered)
    }

    fn abandon(&self, action_id: &ActionId, reason: AbandonReason) -> HostResult<ActionRecord> {
        let mut record = self.require(action_id)?;
        match reason {
            AbandonReason::NotDispatched => {
                if matches!(
                    record.status,
                    ActionStatus::Refused
                        | ActionStatus::Delivered
                        | ActionStatus::OutcomeUncertain
                ) {
                    return Ok(record);
                }
                if record.status == ActionStatus::Running {
                    return Err(HostError::new(
                        "dispatch_already_consumed",
                        "a consumed dispatch cannot be abandoned as undispatched",
                    ));
                }
                record.decision = Some(Decision::Refuse {
                    refusal: refusal(
                        "abandoned_before_dispatch",
                        "the delegated call was abandoned before it crossed consume",
                    ),
                });
                let record = self.transition(record, ActionStatus::Refused)?;
                self.slot.release_action(action_id);
                Ok(record)
            }
            AbandonReason::DispatchUncertain => {
                if record.status != ActionStatus::Running {
                    return Err(HostError::new(
                        "not_running",
                        "only a consumed dispatch becomes uncertain",
                    ));
                }
                record.reconciliation = Some(Reconciliation {
                    disposition: "required_after_unacknowledged_dispatch".into(),
                    evidence: None,
                });
                record.delivered_projection = Some(DeliveredProjection {
                    value: json!({"status":"uncertain", "code":"outcome_uncertain",
                                  "action_id":record.action_id.as_str()}),
                    capture_id: None,
                    truncated: false,
                });
                let record = self.transition(record, ActionStatus::OutcomeUncertain)?;
                self.slot.release_action(action_id);
                Ok(record)
            }
        }
    }
}

impl DelegatedExecutionHost {
    fn refuse_dispatch(
        &self,
        mut record: ActionRecord,
        refusal: Refusal,
    ) -> HostResult<ConsumeOutcome> {
        record.decision = Some(Decision::Refuse {
            refusal: refusal.clone(),
        });
        // A refused consume makes no call and frees the slot immediately.
        let action_id = record.action_id.clone();
        self.transition(record, ActionStatus::Refused)?;
        self.slot.release_action(&action_id);
        Ok(ConsumeOutcome::Refused { refusal })
    }
}
