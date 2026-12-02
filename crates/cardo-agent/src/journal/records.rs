//! The action records: the versioned append with its transition and
//! correlation rules, the reads, the status-to-column tables, and the
//! per-caller accounting rows kept in the append's transaction.

use super::{Fault, Inner, Op, captures, refusal};
use cardo_agent_contracts::{
    ActionId, ActionRecord, ActionStatus, ActionTransition, CORRELATION_PART_LIMIT, Correlation,
    HostError,
};
use rusqlite::{OptionalExtension, Transaction, params};
use std::collections::BTreeSet;

impl Inner {
    pub(super) fn inspect(&self, id: &ActionId) -> Op<Option<ActionRecord>> {
        let encoded: Option<String> = self
            .actions
            .connection
            .query_row(
                "SELECT record_json FROM actions WHERE action_id = ?1",
                [id.as_str()],
                |r| r.get(0),
            )
            .optional()?;
        Ok(encoded.map(|v| serde_json::from_str(&v)).transpose()?)
    }

    pub(super) fn list_pending(&self) -> Op<Vec<ActionRecord>> {
        self.actions
            .decode_all("SELECT record_json FROM actions WHERE grp < 2 ORDER BY sequence")
    }

    pub(super) fn lookup_correlation(&self, correlation: &Correlation) -> Op<Option<ActionId>> {
        let id: Option<String> = self
            .actions
            .connection
            .query_row(
                "SELECT action_id FROM actions WHERE conversation = ?1 AND turn = ?2 AND call = ?3",
                params![
                    correlation.conversation,
                    correlation.turn.as_deref().unwrap_or(""),
                    correlation.call
                ],
                |row| row.get(0),
            )
            .optional()?;
        id.map(|id| {
            ActionId::parse(id).map_err(|error| {
                Fault::Store(HostError::new("journal_identity", error.to_string()))
            })
        })
        .transpose()
    }

    pub(super) fn history(&self, id: &ActionId) -> Op<Vec<ActionTransition>> {
        let encoded: Option<String> = self
            .actions
            .connection
            .query_row(
                "SELECT transitions_json FROM actions WHERE action_id = ?1",
                [id.as_str()],
                |r| r.get(0),
            )
            .optional()?;
        Ok(encoded
            .map(|v| serde_json::from_str(&v))
            .transpose()?
            .unwrap_or_default())
    }

    pub(super) fn append(&mut self, mut r: ActionRecord) -> Op<ActionRecord> {
        let now = crate::now_ms();
        let old = self.inspect(&r.action_id)?;
        match old {
            None => {
                if r.status != ActionStatus::Proposed || r.record_version != 1 {
                    return Err(refusal(
                        "invalid_transition",
                        format!(
                            "{} is not in the journal; a new action must start at Proposed version 1",
                            r.action_id.as_str()
                        ),
                    ));
                }
                if let Some(correlation) = r.correlation.as_ref() {
                    let parts = [
                        correlation.conversation.as_str(),
                        correlation.turn.as_deref().unwrap_or(""),
                        correlation.call.as_str(),
                    ];
                    if parts.iter().any(|part| part.len() > CORRELATION_PART_LIMIT) {
                        return Err(refusal(
                            "invalid_input",
                            "a correlation's conversation, turn and call are each at most 1 KiB",
                        ));
                    }
                }
                self.age(now)?;
                self.evict_under_pressure(now)?;
            }
            Some(ref o)
                if r.record_version != o.record_version + 1
                    || !valid_transition(o.status, r.status) =>
            {
                return Err(refusal(
                    "invalid_transition",
                    format!(
                        "invalid {:?} v{} -> {:?} v{}",
                        o.status, o.record_version, r.status, r.record_version
                    ),
                ));
            }
            Some(_) => {}
        }
        let mut durable = r.clone();
        let captured = captures::sanitize_action(&self.captures, &mut durable);
        let tx = self.actions.connection.transaction()?;
        let sequence: i64 = tx.query_row(
            "UPDATE meta SET value = value + 1 WHERE key = 'sequence' RETURNING value",
            [],
            |row| row.get(0),
        )?;
        r.sequence = sequence as u64;
        durable.sequence = r.sequence;
        if r.status == ActionStatus::OutcomeKnown {
            r.outcome_sequence = Some(r.sequence);
            durable.outcome_sequence = r.outcome_sequence;
        }
        let previous: Option<(String, i64, i64, String)> = tx
            .query_row(
                "SELECT caller, grp, bytes, transitions_json FROM actions WHERE action_id = ?1",
                [r.action_id.as_str()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?;
        let mut transitions: Vec<ActionTransition> = match previous.as_ref() {
            Some((_, _, _, log)) => serde_json::from_str(log)?,
            None => Vec::new(),
        };
        transitions.push(ActionTransition {
            record_version: r.record_version,
            status: r.status,
            sequence: r.sequence,
            at_ms: r.updated_at_ms,
        });
        let record_json = serde_json::to_string(&durable)?;
        let transitions_json = serde_json::to_string(&transitions)?;
        let caller = r.original_proposal.caller.caller_id.as_str().to_owned();
        let capability = format!(
            "{}@{}",
            r.original_proposal.capability.name, r.original_proposal.capability.version
        );
        let correlation = r.correlation.as_ref().map(|c| {
            (
                c.conversation.as_str(),
                c.turn.as_deref().unwrap_or(""),
                c.call.as_str(),
            )
        });
        let bytes = (record_json.len()
            + transitions_json.len()
            + caller.len()
            + capability.len()
            + correlation.map_or(0, |(a, b, c)| a.len() + b.len() + c.len())
            + 64) as i64;
        let grp = group(r.status);
        let rank = evict_rank(r.status);
        match previous.as_ref() {
            None => {
                tx.execute(
                    "INSERT INTO actions(action_id, caller, capability, status, grp, evict_rank, bytes,
                       sequence, created_at_ms, updated_at_ms, conversation, turn, call, record_json,
                       transitions_json)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
                    params![
                        r.action_id.as_str(),
                        caller,
                        capability,
                        status_name(r.status),
                        grp,
                        rank,
                        bytes,
                        sequence,
                        r.created_at_ms as i64,
                        r.updated_at_ms as i64,
                        correlation.map(|c| c.0),
                        correlation.map(|c| c.1),
                        correlation.map(|c| c.2),
                        record_json,
                        transitions_json
                    ],
                )
                .map_err(|error| match error {
                    // Same transaction as the Proposed record: a correlation
                    // never names an action the journal does not hold, and
                    // a second live proposal under one correlation cannot
                    // commit.
                    rusqlite::Error::SqliteFailure(failure, _)
                        if failure.code == rusqlite::ErrorCode::ConstraintViolation =>
                    {
                        refusal(
                            "correlation_conflict",
                            "another live action already holds this correlation",
                        )
                    }
                    other => Fault::from(other),
                })?;
            }
            Some((old_caller, old_grp, old_bytes, _)) => {
                tx.execute(
                    "UPDATE actions SET status = ?2, grp = ?3, evict_rank = ?4, bytes = ?5,
                       sequence = ?6, updated_at_ms = ?7, record_json = ?8, transitions_json = ?9
                     WHERE action_id = ?1",
                    params![
                        r.action_id.as_str(),
                        status_name(r.status),
                        grp,
                        rank,
                        bytes,
                        sequence,
                        r.updated_at_ms as i64,
                        record_json,
                        transitions_json
                    ],
                )?;
                adjust_caller(&tx, old_caller, *old_grp, -1, -old_bytes)?;
            }
        }
        adjust_caller(&tx, &caller, grp, 1, bytes)?;
        let before = capture_refs(&tx, r.action_id.as_str())?;
        tx.execute(
            "DELETE FROM captures WHERE action_id = ?1",
            [r.action_id.as_str()],
        )?;
        for sha in &captured {
            tx.execute(
                "INSERT OR IGNORE INTO captures(sha256, action_id) VALUES (?1, ?2)",
                params![sha, r.action_id.as_str()],
            )?;
        }
        tx.commit()?;
        if previous.is_none() {
            self.counters.note_new_action(&caller, now);
        }
        captures::collect_unreferenced(
            &self.actions.connection,
            &self.captures,
            before.difference(&captured),
        );
        Ok(r)
    }
}

pub(super) fn adjust_caller(
    tx: &Transaction<'_>,
    caller: &str,
    grp: i64,
    count: i64,
    bytes: i64,
) -> Op<()> {
    tx.prepare_cached(
        "INSERT INTO callers(caller, grp, count, bytes) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(caller, grp) DO UPDATE SET count = count + excluded.count,
           bytes = bytes + excluded.bytes",
    )?
    .execute(params![caller, grp, count, bytes])?;
    Ok(())
}

pub(super) fn capture_refs(tx: &Transaction<'_>, action_id: &str) -> Op<BTreeSet<String>> {
    let mut s = tx.prepare_cached("SELECT sha256 FROM captures WHERE action_id = ?1")?;
    let refs = s
        .query_map([action_id], |r| r.get(0))?
        .collect::<Result<_, _>>()?;
    Ok(refs)
}

fn group(status: ActionStatus) -> i64 {
    use ActionStatus::*;
    match status {
        Proposed | DispatchPrepared | Running | OutcomeKnown => 0,
        Deferred | DeliveryPending | OutcomeUncertain => 1,
        Refused | Delivered => 2,
    }
}

fn evict_rank(status: ActionStatus) -> Option<i64> {
    use ActionStatus::*;
    match status {
        Refused | Delivered => Some(0),
        DeliveryPending => Some(1),
        Deferred => Some(2),
        OutcomeUncertain => Some(3),
        Proposed | DispatchPrepared | Running | OutcomeKnown => None,
    }
}

fn status_name(s: ActionStatus) -> &'static str {
    match s {
        ActionStatus::Proposed => "Proposed",
        ActionStatus::Refused => "Refused",
        ActionStatus::Deferred => "Deferred",
        ActionStatus::DispatchPrepared => "DispatchPrepared",
        ActionStatus::Running => "Running",
        ActionStatus::OutcomeKnown => "OutcomeKnown",
        ActionStatus::OutcomeUncertain => "OutcomeUncertain",
        ActionStatus::DeliveryPending => "DeliveryPending",
        ActionStatus::Delivered => "Delivered",
    }
}

fn valid_transition(a: ActionStatus, b: ActionStatus) -> bool {
    use ActionStatus::*;
    matches!(
        (a, b),
        (Proposed, Proposed | Refused | Deferred | DispatchPrepared)
            | (Deferred, Deferred | Refused | DispatchPrepared)
            | (DispatchPrepared, Running | Refused)
            | (Running, OutcomeKnown | OutcomeUncertain)
            | (OutcomeKnown, DeliveryPending)
            | (OutcomeUncertain, OutcomeKnown | OutcomeUncertain)
            | (DeliveryPending, DeliveryPending | Delivered)
    )
}
