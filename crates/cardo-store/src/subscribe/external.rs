//! External mode (docs/cardo-subscriptions-v1.md §5.5). The order is always:
//! the intent exists, then the attempt is recorded, then the effect, then the
//! settlement with the cursor. The cursor stays at or below an `in_flight`
//! row's event until that row settles, so a crash anywhere leaves either an
//! `in_flight` row that replay checks for evidence, or a settlement.

use super::cause::{cause, scoped};
use super::driver::{Core, Effects, Fault, advance, commit_cursor, immediate};
use super::status::EffectMode;
use super::step::Reset;
use super::{Evidence, ExternalHandler, HandlerError, Intend};
use crate::cursors::Cursor;
use crate::idempotency::{self, Claim, IntentState, Origin, Row};
use crate::ledger::LedgerRow;
use crate::redproof::broken;
use rusqlite::Transaction;
use serde_json::{Map, Value};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub(super) struct ExternalEffects<H: ExternalHandler> {
    handler: H,
}

impl<H: ExternalHandler> ExternalEffects<H> {
    pub fn new(handler: H) -> Self {
        Self { handler }
    }
}

enum Plan<I> {
    /// Skipped by `intend`, or already settled: advance.
    Advance,
    Perform {
        key: String,
        intent: I,
    },
    Check {
        key: String,
        intent: I,
    },
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as i64)
}

fn settle_by(ttl: Duration) -> i64 {
    now_ms().saturating_add(ttl.as_millis() as i64)
}

/// The intent's correlation with the intent itself under `intent`.
fn correlation<I: serde::Serialize>(correlation: Value, intent: &I) -> Result<Value, Fault> {
    let mut object = match correlation {
        Value::Object(object) => object,
        Value::Null => Map::new(),
        other => {
            return Err(Fault::new(
                "invalid_correlation",
                format!("an intent's correlation must be a JSON object, not {other}"),
            ));
        }
    };
    let intent = serde_json::to_value(intent)
        .map_err(|error| Fault::new("invalid_intent", error.to_string()))?;
    object.insert("intent".into(), intent);
    Ok(Value::Object(object))
}

impl<H: ExternalHandler + 'static> ExternalEffects<H> {
    /// Records the attempt, committed before the perform.
    fn attempt(&self, core: &mut Core, key: &str) -> Result<(), Fault> {
        if broken("no_claim") {
            return Ok(());
        }
        let tx = immediate(&mut core.store)?;
        idempotency::begin_attempt(&tx, &core.spec.consumer, key)?;
        tx.commit()?;
        Ok(())
    }

    fn deadline(core: &Core) -> Instant {
        Instant::now() + core.spec.effect_timeout
    }

    /// A perform in the cause scope of the row it is for (`docs/cardo-wire-v3.md` §18), or
    /// in none when the intent has no origin.
    fn perform(&mut self, core: &Core, intent: &H::Intent, origin: Option<&Origin>) -> Evidence {
        let deadline = Self::deadline(core);
        match origin {
            Some(origin) => scoped(cause(&origin.source, &origin.at), || {
                self.handler.perform(intent, deadline)
            }),
            None => self.handler.perform(intent, deadline),
        }
    }

    /// Phase 2's settlement of one row with the cursor at its event. A
    /// `NotWritten` after a perform settles nothing: the row stays
    /// `in_flight` and the batch is retried, starting with evidence.
    fn settle(
        &self,
        core: &mut Core,
        key: &str,
        evidence: Evidence,
        at: Cursor,
    ) -> Result<(), Fault> {
        let uncertain = match &evidence {
            Evidence::NotWritten => {
                return Err(Fault::new(
                    "not_written",
                    format!("the target answered not written after performing {key}"),
                ));
            }
            Evidence::Unknown(_) => true,
            Evidence::Landed(_) => false,
        };
        let tx = immediate(&mut core.store)?;
        if !broken("no_claim") {
            match evidence {
                Evidence::Landed(result) => {
                    idempotency::complete(&tx, &core.spec.consumer, key, &result)?
                }
                Evidence::Unknown(reason) => idempotency::uncertain(
                    &tx,
                    &core.spec.consumer,
                    key,
                    &reason,
                    settle_by(core.spec.uncertain_ttl),
                )?,
                Evidence::NotWritten => unreachable!(),
            }
        }
        advance(
            &tx,
            &core.spec.consumer,
            &*core.source,
            &core.position.cursor,
            &at,
        )?;
        tx.commit()?;
        core.committed(at);
        if uncertain {
            self.count_open(core);
        }
        Ok(())
    }

    fn count_open(&self, core: &Core) {
        let source = core.source.source();
        if let Ok(open) =
            idempotency::open(&core.store, &core.spec.consumer, IntentState::Uncertain)
        {
            let owned = open
                .into_iter()
                .filter(|row| {
                    row.origin
                        .as_ref()
                        .is_some_and(|origin| origin.source == source)
                })
                .count() as u64;
            core.update(|status| status.uncertain.open = owned);
        }
    }

    /// One row behind the cursor, through evidence first.
    fn reconcile_row(&mut self, core: &mut Core, row: Row) -> Result<(), Fault> {
        let scope = core.spec.consumer.clone();
        let intent: H::Intent = row
            .correlation
            .get("intent")
            .cloned()
            .ok_or_else(|| Fault::new("invalid_intent", format!("{} has no intent", row.key)))
            .and_then(|intent| {
                serde_json::from_value(intent)
                    .map_err(|error| Fault::new("invalid_intent", error.to_string()))
            })?;
        let key = row.key.as_str();
        match self.handler.evidence(&intent, Self::deadline(core)) {
            Evidence::Landed(result) => {
                let tx = immediate(&mut core.store)?;
                idempotency::complete(&tx, &scope, key, &result)?;
                tx.commit()?;
            }
            Evidence::NotWritten => {
                let tx = immediate(&mut core.store)?;
                idempotency::rearm(&tx, &scope, key)?;
                idempotency::begin_attempt(&tx, &scope, key)?;
                tx.commit()?;
                core.update(|status| status.uncertain.redone += 1);
                match self.perform(core, &intent, row.origin.as_ref()) {
                    Evidence::Landed(result) => {
                        let tx = immediate(&mut core.store)?;
                        idempotency::complete(&tx, &scope, key, &result)?;
                        tx.commit()?;
                    }
                    Evidence::Unknown(reason) => {
                        // The original bound stands, so every uncertain
                        // intent still ends.
                        let bound = row
                            .settle_by_ms
                            .unwrap_or_else(|| settle_by(core.spec.uncertain_ttl));
                        let tx = immediate(&mut core.store)?;
                        idempotency::uncertain(&tx, &scope, key, &reason, bound)?;
                        tx.commit()?;
                    }
                    // Still in flight behind the cursor: the next pass.
                    Evidence::NotWritten => {}
                }
            }
            Evidence::Unknown(reason) => match row.state {
                IntentState::InFlight => {
                    let tx = immediate(&mut core.store)?;
                    idempotency::uncertain(
                        &tx,
                        &scope,
                        key,
                        &reason,
                        settle_by(core.spec.uncertain_ttl),
                    )?;
                    tx.commit()?;
                }
                _ if row.settle_by_ms.is_some_and(|bound| now_ms() >= bound) => {
                    let tx = immediate(&mut core.store)?;
                    idempotency::expire(&tx, &scope, key, &reason)?;
                    self.handler.expired(&tx, &intent, &reason)?;
                    tx.commit()?;
                    core.update(|status| status.uncertain.expired += 1);
                }
                _ => {}
            },
        }
        Ok(())
    }
}

impl<H: ExternalHandler + 'static> Effects for ExternalEffects<H> {
    const MODE: EffectMode = EffectMode::External;

    fn reset(&mut self, tx: &Transaction<'_>, reset: &Reset) -> Result<(), HandlerError> {
        self.handler.reset(tx, reset)
    }

    fn batch(
        &mut self,
        core: &mut Core,
        rows: Vec<LedgerRow>,
        through: Cursor,
    ) -> Result<bool, Fault> {
        // The batch's incarnation: next_step resets on any other.
        let incarnation = through.incarnation.clone();
        // Phase 1: the claims, and not the cursor.
        let tx = immediate(&mut core.store)?;
        let mut plans = Vec::with_capacity(rows.len());
        for row in &rows {
            let at = Cursor::new(incarnation.clone(), row.seq);
            let (key, correlation_, intent) = match self.handler.intend(&tx, row, &at)? {
                Intend::Skip => {
                    plans.push(Plan::Advance);
                    continue;
                }
                Intend::Effect {
                    key,
                    correlation,
                    intent,
                } => (key, correlation, intent),
            };
            if broken("no_claim") {
                plans.push(Plan::Perform { key, intent });
                continue;
            }
            let source = core.source.source();
            if let Some(existing) = idempotency::get(&tx, &core.spec.consumer, &key)?
                && existing
                    .origin
                    .as_ref()
                    .map(|origin| origin.source.as_str())
                    != Some(source)
            {
                let owner = match existing.origin.as_ref() {
                    Some(origin) => format!("source {:?}", origin.source),
                    None => "a foreign non-ledger claim".to_owned(),
                };
                return Err(Fault::new(
                    "intent_state",
                    format!(
                        "key {key:?} in scope {:?} is owned by {owner} (state {}), not source {source:?}",
                        core.spec.consumer, existing.state
                    ),
                ));
            }
            let origin = Origin {
                source: source.to_owned(),
                at,
            };
            let stored = correlation(correlation_, &intent)?;
            plans.push(
                match idempotency::claim(&tx, &core.spec.consumer, &key, &stored, Some(&origin))? {
                    Claim::Fresh => Plan::Perform { key, intent },
                    Claim::InFlight(_) => Plan::Check { key, intent },
                    // The reconciler owns an uncertain row.
                    Claim::Done(_) | Claim::Expired(_) | Claim::Uncertain(_) => Plan::Advance,
                },
            );
        }
        tx.commit()?;
        // Phase 2, per row in order.
        let mut handled = core.position.cursor.clone();
        let mut progressed = false;
        let source = core.source.source().to_owned();
        for (row, plan) in rows.into_iter().zip(plans) {
            if core.stop_requested() {
                break;
            }
            let at = Cursor::new(incarnation.clone(), row.seq);
            let origin = Origin {
                source: source.clone(),
                at: at.clone(),
            };
            let outcome = match plan {
                Plan::Advance => Ok(()),
                Plan::Perform { key, intent } => self.attempt(core, &key).and_then(|()| {
                    let evidence = self.perform(core, &intent, Some(&origin));
                    self.settle(core, &key, evidence, at.clone())
                }),
                Plan::Check { key, intent } => {
                    match self.handler.evidence(&intent, Self::deadline(core)) {
                        Evidence::NotWritten => self.attempt(core, &key).and_then(|()| {
                            let evidence = self.perform(core, &intent, Some(&origin));
                            self.settle(core, &key, evidence, at.clone())
                        }),
                        evidence => self.settle(core, &key, evidence, at.clone()),
                    }
                }
            };
            if let Err(fault) = outcome {
                // Commit the rows handled before this one; the cursor stays
                // below its event.
                if handled != core.position.cursor {
                    commit_cursor(core, handled)?;
                }
                return Err(fault);
            }
            handled = at;
            progressed = true;
        }
        if core.stopping {
            if handled != core.position.cursor {
                commit_cursor(core, handled)?;
            }
            return Ok(true);
        }
        if through != core.position.cursor {
            commit_cursor(core, through)?;
        }
        Ok(progressed)
    }

    fn reconcile(&mut self, core: &mut Core) -> Result<(), Fault> {
        let scope = core.spec.consumer.clone();
        let source = core.source.source().to_owned();
        let cursor = core.position.cursor.clone();
        let mut rows: Vec<Row> = idempotency::open(&core.store, &scope, IntentState::Uncertain)?
            .into_iter()
            .filter(|row| {
                row.origin
                    .as_ref()
                    .is_some_and(|origin| origin.source == source)
            })
            .collect();
        // A same-source in_flight row behind the cursor (or from a past
        // incarnation) was left by a crashed reconcile pass or passed over by
        // skip_through; one at or above it belongs to the next batch.
        rows.extend(
            idempotency::open(&core.store, &scope, IntentState::InFlight)?
                .into_iter()
                .filter(|row| {
                    row.origin.as_ref().is_some_and(|origin| {
                        origin.source == source
                            && (origin.at.incarnation != cursor.incarnation
                                || origin.at.seq <= cursor.seq)
                    })
                }),
        );
        let mut first = None;
        for row in rows {
            if core.stop_requested() {
                break;
            }
            if let Err(fault) = self.reconcile_row(core, row) {
                first.get_or_insert(fault);
            }
        }
        self.count_open(core);
        first.map_or(Ok(()), Err)
    }
}
