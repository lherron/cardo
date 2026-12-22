//! Ordinary action execution, known effects, and recovery and delivery.

use super::*;
use crate::journal::is_marker;

/// The projection for an `OutcomeKnown` record whose provider bytes were
/// omitted over the capture limit: the effect is known, its output is not.
fn capture_omitted_projection() -> DeliveredProjection {
    DeliveredProjection {
        value: json!({"status":"effect_known_capture_omitted", "code":"capture_omitted",
                      "message":"the provider output exceeded the capture limit and was not retained"}),
        capture_id: None,
        truncated: false,
    }
}

/// The outcome value of a provider call that returned an error.
fn provider_failure(code: &str, message: &str) -> Value {
    json!({"status":"failed", "code":code, "message":message})
}

fn is_provider_failure(value: &Value) -> bool {
    match (value["code"].as_str(), value["message"].as_str()) {
        (Some(code), Some(message)) => value == &provider_failure(code, message),
        _ => false,
    }
}

/// The projector's result, or `delivery_failed` with its error. The effect has
/// happened by now, so a projector that fails must not leave the action open.
pub(crate) fn projected(
    projector: &dyn ResultProjector,
    outcome: ProviderOutcome,
    limit: u64,
) -> DeliveredProjection {
    projector
        .project(outcome, limit)
        .unwrap_or_else(|error| DeliveredProjection {
            value: json!({"status":"delivery_failed", "code":error.code, "message":error.message}),
            capture_id: None,
            truncated: false,
        })
}

impl HostExecutor {
    /// Runs one proposal to the end on this thread and returns its record. A
    /// refusal is a record with status `Refused`, not an error.
    pub fn invoke(
        &self,
        proposal: Proposal,
        delivery: DeliveryDirective,
    ) -> HostResult<ActionRecord> {
        self.invoke_correlated(proposal, None, delivery)
    }

    /// `invoke`, recording the caller's correlation in the same transaction
    /// as the `Proposed` append. A correlation another live action holds
    /// refuses `correlation_conflict` before anything is admitted.
    pub fn invoke_correlated(
        &self,
        proposal: Proposal,
        correlation: Option<Correlation>,
        delivery: DeliveryDirective,
    ) -> HostResult<ActionRecord> {
        let action_id = fresh_action_id()?;
        let timestamp = now_ms();
        let record = ActionRecord {
            action_id,
            record_version: 1,
            sequence: 0,
            created_at_ms: timestamp,
            updated_at_ms: timestamp,
            status: ActionStatus::Proposed,
            original_proposal: proposal,
            decision: None,
            rule_observations: Vec::new(),
            final_request: None,
            provider_outcome: None,
            reconciliation: None,
            delivered_projection: None,
            delivery_attempts: Vec::new(),
            cancellation_observations: Vec::new(),
            deferred_owner: None,
            facts: ActionFacts::default(),
            payload_facts: Vec::new(),
            correlation,
            outcome_sequence: None,
        };
        let record = self.persist(record)?;
        self.decide_and_dispatch(record, None, delivery)
    }

    /// Settles a deferred action with `decision` and, if that is to proceed,
    /// runs it. Every check runs again. Refused `stale_action_record` if the
    /// action is not deferred at this version.
    pub fn resume_deferred_with(
        &self,
        action_id: &ActionId,
        expected_record_version: u64,
        decision: Decision,
        delivery: DeliveryDirective,
    ) -> HostResult<ActionRecord> {
        let mut record = require_live(&self.journal(), action_id)?;
        if record.status != ActionStatus::Deferred
            || record.record_version != expected_record_version
        {
            return Err(HostError::new(
                "stale_action_record",
                "deferred action/version no longer current",
            ));
        }
        record.decision = Some(decision);
        let record = self.journal().for_use(record);
        let decision = record.decision.clone();
        self.decide_and_dispatch(record, decision, delivery)
    }

    /// Retries delivery with a fixed result: `Deliver` succeeds at the first
    /// attempt and `Fail` fails every one. The other directives are refused.
    pub fn retry_delivery_with(
        &self,
        action_id: &ActionId,
        delivery: DeliveryDirective,
    ) -> HostResult<ActionRecord> {
        match delivery {
            DeliveryDirective::Deliver => self.retry_delivery_cycle(action_id, |_| Ok(())),
            DeliveryDirective::Fail(message) => self.retry_delivery_cycle(action_id, |_| {
                Err(HostError::new("delivery_failed", message.clone()))
            }),
            DeliveryDirective::CrashAfterProvider | DeliveryDirective::Await => {
                Err(HostError::new(
                    "invalid_delivery_directive",
                    "redelivery needs a delivery outcome",
                ))
            }
        }
    }

    /// Calls `deliver` with the stored projection until it succeeds, sleeping
    /// for [`DELIVERY_RETRY_DELAYS_MS`] before each attempt. Every attempt is
    /// recorded. A projection the journal did not keep is delivered as
    /// `effect_known_capture_omitted`. If all fail the action stays `DeliveryPending`. The effect is
    /// never run again.
    pub fn retry_delivery_cycle<F>(
        &self,
        action_id: &ActionId,
        mut deliver: F,
    ) -> HostResult<ActionRecord>
    where
        F: FnMut(&DeliveredProjection) -> HostResult<()>,
    {
        let mut record = require_live(&self.journal(), action_id)?;
        if record.status != ActionStatus::DeliveryPending {
            return Err(HostError::new(
                "not_delivery_pending",
                "delivery retry cannot re-enter dispatch",
            ));
        }
        let projection = self.projection_for_use(&record).ok_or_else(|| {
            HostError::new(
                "missing_projection",
                "delivery pending record has no projection",
            )
        })?;
        for (index, delay_ms) in DELIVERY_RETRY_DELAYS_MS.into_iter().enumerate() {
            thread::sleep(Duration::from_millis(delay_ms));
            let error = deliver(&projection).err().map(|error| error.message);
            record.delivery_attempts.push(DeliveryAttempt {
                attempt: record.delivery_attempts.len() as u8 + 1,
                timestamp_ms: now_ms(),
                scheduled_delay_ms: Some(delay_ms),
                error: error.clone(),
            });
            if error.is_none() {
                record.facts.delivered = true;
                return self.transition(record, ActionStatus::Delivered);
            }
            record = self.transition(record, ActionStatus::DeliveryPending)?;
            if index == DELIVERY_RETRY_DELAYS_MS.len() - 1 {
                return Ok(record);
            }
        }
        Ok(record)
    }

    /// A stored record's projection with its value read back, or the
    /// capture-omitted one when that value was not kept.
    pub(crate) fn projection_for_use(&self, record: &ActionRecord) -> Option<DeliveredProjection> {
        let record = self.journal().for_use(record.clone());
        let projection = record.delivered_projection.clone()?;
        Some(if is_marker(&record, &projection.value) {
            capture_omitted_projection()
        } else {
            projection
        })
    }

    /// Asks the provider whether an uncertain effect happened.
    /// `effect_confirmed` moves the action to `DeliveryPending`; any other
    /// answer is recorded and the action stays `OutcomeUncertain`.
    pub fn reconcile_uncertain(&self, action_id: &ActionId) -> HostResult<ActionRecord> {
        let mut record = require_live(&self.journal(), action_id)?;
        if record.status != ActionStatus::OutcomeUncertain {
            return Err(HostError::new(
                "not_uncertain",
                "only uncertain outcomes reconcile",
            ));
        }
        let reconciliation = self.provider.reconcile(
            action_id,
            record
                .provider_outcome
                .as_ref()
                .and_then(|outcome| outcome.receipt.clone()),
        )?;
        record.reconciliation = Some(reconciliation.clone());
        if reconciliation.disposition == "effect_confirmed" {
            let outcome = reconciliation
                .evidence
                .as_ref()
                .and_then(|value| value.get("outcome"))
                .cloned()
                .ok_or_else(|| {
                    HostError::new(
                        "reconciliation_evidence",
                        "confirmed effect omitted outcome",
                    )
                })?;
            record.provider_outcome =
                Some(serde_json::from_value(outcome).map_err(|error| {
                    HostError::new("reconciliation_evidence", error.to_string())
                })?);
            let descriptor = self
                .catalog
                .get(&record.original_proposal.capability)?
                .ok_or_else(|| HostError::new("capability_missing", "reconciled capability"))?;
            // A confirmed effect establishes the fact its descriptor
            // declares, exactly as ordinary execution does (spec §3.5).
            record_effect_fact(&mut record.facts, descriptor.effect_kind);
            record = self.transition(record, ActionStatus::OutcomeKnown)?;
            let outcome = record.provider_outcome.clone().ok_or_else(|| {
                HostError::new(
                    "reconciliation_evidence",
                    "confirmed effect omitted outcome",
                )
            })?;
            record.delivered_projection = Some(projected(
                self.projector.as_ref(),
                outcome,
                descriptor.max_output_bytes,
            ));
            record = self.transition(record, ActionStatus::DeliveryPending)?;
        } else {
            // The reconciliation attempt itself is durable evidence. Keep the
            // action uncertain and require an explicit later retry/abandon
            // decision; reopening must not erase that provider answer.
            record = self.transition(record, ActionStatus::OutcomeUncertain)?;
        }
        Ok(record)
    }

    fn decide_and_dispatch(
        &self,
        mut record: ActionRecord,
        resumed_decision: Option<Decision>,
        delivery: DeliveryDirective,
    ) -> HostResult<ActionRecord> {
        let proposal = record.original_proposal.clone();
        let descriptor = match self.resolve_checks(&proposal, &mut record, false) {
            Ok(descriptor) => descriptor,
            Err(error) => return self.refuse(record, error),
        };
        let decision = match resumed_decision {
            Some(decision) => {
                record
                    .rule_observations
                    .push(rules::rule(5, "product_rule", "host_resume"));
                decision
            }
            None => match self.admission.decide(
                &proposal,
                &descriptor,
                SteeringGeneration(self.state.steering.load(Ordering::Acquire)),
            ) {
                Ok(decision) => {
                    record.rule_observations.push(rules::rule(
                        5,
                        "product_rule",
                        rules::decision_name(&decision),
                    ));
                    decision
                }
                Err(error) => {
                    return self.refuse(record, HostError::new("rule_error", error.message));
                }
            },
        };
        record.decision = Some(decision.clone());
        match decision {
            Decision::Refuse { refusal } => self.refuse_with(record, refusal),
            Decision::Defer { reason } => {
                record.deferred_owner = Some("host".into());
                record.decision = Some(Decision::Defer { reason });
                self.transition(record, ActionStatus::Deferred)
            }
            Decision::Proceed {
                final_input,
                intervention,
            } => {
                if let Some(intervention) = intervention {
                    record.rule_observations.push(rules::rule(
                        5,
                        &intervention.source,
                        &intervention.reason,
                    ));
                }
                let decision_status = record.status;
                record = self.transition(record, decision_status)?;
                if let Err(error) = schema::validate_closed(
                    &descriptor.input_schema,
                    &final_input,
                    descriptor.max_input_bytes,
                ) {
                    return self.refuse(record, error);
                }
                record.rule_observations.push(rules::rule(
                    6,
                    "transformed_closed_schema",
                    "proceed",
                ));
                let final_proposal = Proposal {
                    input: final_input.clone(),
                    ..proposal.clone()
                };
                if let Err(error) = self.resolve_checks(&final_proposal, &mut record, true) {
                    return self.refuse(record, error);
                }
                let bound = BoundRequest {
                    action_id: record.action_id.clone(),
                    proposal: proposal.clone(),
                    final_input,
                    provider: descriptor.provider.clone(),
                };
                record.final_request = Some(bound.clone());
                record.facts.accepted = true;
                record = self.transition(record, ActionStatus::DispatchPrepared)?;
                // No dispatch slot is held across the provider call.
                // Serialization lives in the durable
                // per-action version chain and the journal mutex, not in
                // occupying the dispatch thread: independent providers run on
                // their own worker while this pipeline records Running before
                // the call and the outcome after it. The delegated route's
                // one-use authorizations keep their own slot checks.
                record = self.transition(record, ActionStatus::Running)?;
                // A provider panic is caught inside the pipeline, where the
                // ActionId and record exist: after durable Running the action
                // is terminalized live as OutcomeUncertain and the terminal
                // record resolves the waiter. Failed is never claimed when an
                // effect may have occurred, and reconcile_uncertain stays
                // eligible. The worker survives; anything outside provider
                // execution is caught per command by the worker loop instead.
                let outcome = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    self.provider.execute(bound)
                })) {
                    Ok(Ok(outcome)) => outcome,
                    Ok(Err(error)) => ProviderOutcome {
                        value: provider_failure(&error.code, &error.message),
                        receipt: None,
                        effect_observed: false,
                    },
                    Err(_) => {
                        record = self.transition(record, ActionStatus::OutcomeUncertain)?;
                        return Ok(record);
                    }
                };
                if delivery == DeliveryDirective::CrashAfterProvider {
                    return Err(HostError::new(
                        "injected_crash_window",
                        record.action_id.as_str(),
                    ));
                }
                // Contract 6.1 keeps committed, saved, and externally effected
                // as separate facts. The descriptor already declares which one
                // an observed effect establishes, so the host reads it there
                // rather than assuming every effect is external.
                if outcome.effect_observed {
                    record_effect_fact(&mut record.facts, descriptor.effect_kind);
                }
                record.provider_outcome = Some(outcome.clone());
                record = self.transition(record, ActionStatus::OutcomeKnown)?;
                let (projection, output_invalid) =
                    self.project_known(&proposal, &descriptor, outcome);
                record.delivered_projection = Some(projection);
                record = self.transition(record, ActionStatus::DeliveryPending)?;
                if output_invalid {
                    return self.attempt_delivery(
                        record,
                        DeliveryDirective::Fail(
                            "provider output failed descriptor validation".into(),
                        ),
                        false,
                    );
                }
                self.attempt_delivery(record, delivery, false)
            }
        }
    }

    /// The ordinary projection of a known outcome: suppressed when the
    /// binding or a resident caller's steering retired during the effect,
    /// a durable status when the output fails its descriptor, otherwise the
    /// projector's. The flag is true for the descriptor-validation case,
    /// whose delivery attempt is recorded as failed.
    fn project_known(
        &self,
        proposal: &Proposal,
        descriptor: &CapabilityDescriptor,
        outcome: ProviderOutcome,
    ) -> (DeliveredProjection, bool) {
        let binding_still_current = self.state.binding_is_current(&descriptor.provider);
        let generation_still_current = proposal.caller.steering_generation
            == SteeringGeneration(self.state.steering.load(Ordering::Acquire));
        let resident_binding_retired = proposal.caller.has_complete_resident_context()
            && (self.state.stopped.load(Ordering::Acquire) || !generation_still_current);
        if !binding_still_current || resident_binding_retired {
            return (
                DeliveredProjection {
                    value: json!({"status":"suppressed", "code":"retired_binding_after_effect"}),
                    capture_id: None,
                    truncated: false,
                },
                false,
            );
        }
        if let Err(error) = schema::validate_closed(
            &descriptor.output_schema,
            &outcome.value,
            descriptor.max_output_bytes,
        ) {
            // A provider that refused has no output to check. The caller gets
            // the provider's own code, not what the schema says about it.
            if !outcome.effect_observed && is_provider_failure(&outcome.value) {
                return (
                    DeliveredProjection {
                        value: outcome.value,
                        capture_id: None,
                        truncated: false,
                    },
                    false,
                );
            }
            let capture_omitted = serde_json::to_vec(&outcome.value)
                .map(|bytes| bytes.len() as u64 > CAPTURE_LIMIT)
                .unwrap_or(true);
            let durable_status = if outcome.effect_observed && capture_omitted {
                "effect_known_capture_omitted"
            } else if outcome.effect_observed {
                "effect_known_output_invalid"
            } else {
                "delivery_failed"
            };
            return (
                DeliveredProjection {
                    value: json!({"status":durable_status, "code":error.code, "message":error.message}),
                    capture_id: None,
                    truncated: false,
                },
                true,
            );
        }
        let projection = projected(
            self.projector.as_ref(),
            outcome,
            descriptor.max_output_bytes,
        );
        (projection, false)
    }

    /// Spec §3.5 on store reopen: the journal applies every disposition that
    /// needs no projector (`Proposed`/`DispatchPrepared` → `Refused`,
    /// `Running` → `OutcomeUncertain`), then each `OutcomeKnown` record keeps
    /// its known effect and moves to `DeliveryPending` with its projection
    /// rebuilt from the original provider bytes (inline, or rehydrated from
    /// its capture). An omitted output gets the capture-omitted projection;
    /// a storage marker is never projected as provider output, and a missing
    /// or corrupt capture is projected as omitted. Returns every non-terminal
    /// record afterwards.
    ///
    /// Each record is recovered on its own. One that cannot be is left
    /// parked with the reason and counted in `JournalStats::recovery_failures`;
    /// the error is not returned.
    pub fn reopen(&self) -> HostResult<Vec<ActionRecord>> {
        let pending = self.journal().reopen().unwrap_or_default();
        for record in pending
            .into_iter()
            .filter(|record| record.status == ActionStatus::OutcomeKnown)
        {
            if !matches!(self.rebuild_known(record), Ok(true)) {
                self.journal().note_recovery_failure();
            }
        }
        Ok(self.journal().list_pending().unwrap_or_default())
    }

    /// Moves an `OutcomeKnown` record to `DeliveryPending` with its
    /// projection rebuilt. `Ok(false)`: parked with a `delivery_failed`
    /// projection naming why the catalog could not be read.
    fn rebuild_known(&self, mut record: ActionRecord) -> HostResult<bool> {
        let original = self
            .journal()
            .rehydrate_provider_output(&record)
            .unwrap_or(None);
        let failed = |code: &str, message: &str| DeliveredProjection {
            value: json!({"status":"delivery_failed", "code":code, "message":message}),
            capture_id: None,
            truncated: false,
        };
        let (projection, rebuilt) = match self.catalog.get(&record.original_proposal.capability) {
            Err(error) => (failed(&error.code, &error.message), false),
            Ok(descriptor) => {
                let projection = match (original, descriptor, record.provider_outcome.clone()) {
                    (Some(value), Some(descriptor), Some(outcome)) => {
                        let outcome = ProviderOutcome { value, ..outcome };
                        self.project_known(&record.original_proposal, &descriptor, outcome)
                            .0
                    }
                    (None, _, _) => capture_omitted_projection(),
                    (Some(_), None, _) | (Some(_), _, None) => failed(
                        "capability_missing",
                        "the capability is no longer in the catalog",
                    ),
                };
                (projection, true)
            }
        };
        record.delivered_projection = Some(projection);
        self.transition(record, ActionStatus::DeliveryPending)?;
        Ok(rebuilt)
    }

    /// Reopen, then reconcile each `OutcomeUncertain` record whose descriptor
    /// declares a reconciliation, once, before new proposals are served
    /// (spec §3.5). A record that does not confirm stays uncertain as
    /// durable evidence; one whose reconciliation fails stays uncertain with
    /// the failure as its reconciliation and is counted. Never returns an
    /// error. Returns every non-terminal record afterwards.
    pub fn recover(&self) -> HostResult<Vec<ActionRecord>> {
        for record in self.reopen()? {
            if record.status != ActionStatus::OutcomeUncertain {
                continue;
            }
            let failure = match self.reconcilable(&record) {
                Ok(false) => continue,
                Ok(true) => match self.reconcile_uncertain(&record.action_id) {
                    Ok(_) => continue,
                    Err(error) => error,
                },
                Err(error) => error,
            };
            self.journal().note_recovery_failure();
            if let Ok(Some(mut current)) = self.inspect_ledger(&record.action_id)
                && current.status == ActionStatus::OutcomeUncertain
            {
                current.reconciliation = Some(Reconciliation {
                    disposition: "recovery_failed".into(),
                    evidence: Some(json!({"code": failure.code, "message": failure.message})),
                });
                let _ = self.transition(current, ActionStatus::OutcomeUncertain);
            }
        }
        Ok(self.journal().list_pending().unwrap_or_default())
    }

    /// Whether a record's descriptor declares a reconciliation other than
    /// `None`; only those are handed to the provider's receipt lookup.
    pub fn reconcilable(&self, record: &ActionRecord) -> HostResult<bool> {
        Ok(self
            .catalog
            .get(&record.original_proposal.capability)?
            .is_some_and(|descriptor| descriptor.reconciliation != ReconciliationKind::None))
    }

    /// The live record a caller correlation names, if any (spec §3.2).
    pub fn lookup_correlation(
        &self,
        correlation: &Correlation,
    ) -> HostResult<Option<ActionRecord>> {
        let journal = self.journal();
        match journal.lookup_correlation(correlation)? {
            Some(action_id) => journal.inspect(&action_id),
            None => Ok(None),
        }
    }

    /// Every non-terminal record: exactly the journal's pending list.
    pub fn unresolved(&self) -> HostResult<Vec<ActionRecord>> {
        self.journal().list_pending()
    }

    fn resolve_checks(
        &self,
        proposal: &Proposal,
        record: &mut ActionRecord,
        redispatch: bool,
    ) -> HostResult<CapabilityDescriptor> {
        rules::resolve_checks(
            self.catalog.as_ref(),
            &self.state,
            proposal,
            record,
            redispatch,
        )
    }

    fn refuse(&self, record: ActionRecord, error: HostError) -> HostResult<ActionRecord> {
        self.refuse_with(record, refusal(error.code, error.message))
    }

    fn refuse_with(&self, mut record: ActionRecord, refusal: Refusal) -> HostResult<ActionRecord> {
        record.decision = Some(Decision::Refuse { refusal });
        self.transition(record, ActionStatus::Refused)
    }

    fn attempt_delivery(
        &self,
        mut record: ActionRecord,
        delivery: DeliveryDirective,
        retry: bool,
    ) -> HostResult<ActionRecord> {
        let attempt = record.delivery_attempts.len() as u8 + 1;
        let scheduled_delay_ms = if retry {
            let retry_index = record
                .delivery_attempts
                .iter()
                .filter(|attempt| attempt.scheduled_delay_ms.is_some())
                .count()
                .min(7);
            Some(DELIVERY_RETRY_DELAYS_MS[retry_index])
        } else {
            None
        };
        match delivery {
            DeliveryDirective::Deliver => {
                record.delivery_attempts.push(DeliveryAttempt {
                    attempt,
                    timestamp_ms: now_ms(),
                    scheduled_delay_ms,
                    error: None,
                });
                record.facts.delivered = true;
                self.transition(record, ActionStatus::Delivered)
            }
            DeliveryDirective::Fail(error) => {
                record.delivery_attempts.push(DeliveryAttempt {
                    attempt,
                    timestamp_ms: now_ms(),
                    scheduled_delay_ms,
                    error: Some(error),
                });
                self.transition(record, ActionStatus::DeliveryPending)
            }
            DeliveryDirective::CrashAfterProvider => Err(HostError::new(
                "invalid_delivery_directive",
                "crash injection is only valid after provider execution",
            )),
            DeliveryDirective::Await => Ok(record),
        }
    }

    fn transition(
        &self,
        mut record: ActionRecord,
        status: ActionStatus,
    ) -> HostResult<ActionRecord> {
        record.record_version += 1;
        record.updated_at_ms = now_ms();
        record.status = status;
        self.persist(record)
    }

    fn persist(&self, record: ActionRecord) -> HostResult<ActionRecord> {
        // Lock order is journal-then-events everywhere; no path locks
        // events-then-journal, so concurrent pipelines cannot deadlock.
        let mut journal = self.journal();
        let record = journal.append(record)?;
        let mut events = self.events.lock().expect("events mutex");
        let event = events.next_action_event(record.action_id.clone(), record.status);
        events.publish_durable(&mut journal, event)?;
        Ok(record)
    }
}
