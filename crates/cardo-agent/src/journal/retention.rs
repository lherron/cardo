//! Retention (spec §3.1): finished and `DeliveryPending` records age out a
//! week after their last change, and past 90% of the cap an eviction pass
//! takes from the largest holder. Both run before a new action's append.

use super::records::{adjust_caller, capture_refs};
use super::{Inner, Op, captures};
use cardo_agent_contracts::{ACTION_RETENTION_MS, PARKED_IDLE_MS};
use rusqlite::{Transaction, params};
use std::collections::{BTreeSet, HashMap, HashSet};

/// Aged records removed per new action, so no append pays for a backlog.
const AGE_BATCH: i64 = 256;
/// Candidate rows read per query during an eviction pass.
const EVICTION_BATCH: i64 = 64;

/// A record leaving the journal.
pub(super) struct Victim {
    action_id: String,
    pub(super) caller: String,
    grp: i64,
    pub(super) status: String,
    bytes: i64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Reason {
    Age,
    Pressure,
}

impl Inner {
    /// Retires finished and `DeliveryPending` records a week after their
    /// last change, a bounded batch per new action.
    pub(super) fn age(&mut self, now: u64) -> Op<()> {
        let cutoff = now.saturating_sub(ACTION_RETENTION_MS) as i64;
        let victims = {
            let mut s = self.actions.connection.prepare_cached(
                "SELECT action_id, caller, grp, status, bytes FROM actions
                 WHERE evict_rank IN (0, 1) AND updated_at_ms <= ?1
                 ORDER BY updated_at_ms LIMIT ?2",
            )?;
            s.query_map(params![cutoff, AGE_BATCH], victim)?
                .collect::<Result<Vec<_>, _>>()?
        };
        if victims.is_empty() {
            return Ok(());
        }
        let tx = self.actions.connection.transaction()?;
        let mut orphans = BTreeSet::new();
        for v in &victims {
            remove(&tx, v, &mut orphans)?;
        }
        tx.commit()?;
        self.counters.count(&victims, Reason::Age, now);
        captures::collect_unreferenced(&self.actions.connection, &self.captures, orphans.iter());
        Ok(())
    }

    /// Spec §3.1: past 90% of the cap, free up to 16 MiB in one
    /// transaction, always from the caller holding the most bytes, oldest
    /// first: its finished records, then `DeliveryPending`, `Deferred` and
    /// `OutcomeUncertain`. A parked record goes only after an hour
    /// unchanged; in-flight records never go.
    pub(super) fn evict_under_pressure(&mut self, now: u64) -> Op<()> {
        let cap = self.cap();
        if self.actions.used_bytes()?.saturating_mul(10) <= cap.saturating_mul(9) {
            return Ok(());
        }
        let idle = now.saturating_sub(PARKED_IDLE_MS) as i64;
        let tx = self.actions.connection.transaction()?;
        let mut held: HashMap<String, i64> = {
            let mut s = tx.prepare(
                "SELECT caller, SUM(bytes) FROM callers GROUP BY caller HAVING SUM(bytes) > 0",
            )?;
            s.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<Result<_, _>>()?
        };
        let mut exhausted = HashSet::new();
        let mut victims = Vec::new();
        let mut orphans = BTreeSet::new();
        let mut freed = 0i64;
        'pass: while freed < self.pass_bytes as i64 {
            let mut ranked: Vec<(&String, i64)> = held
                .iter()
                .filter(|(caller, _)| !exhausted.contains(*caller))
                .map(|(caller, bytes)| (caller, *bytes))
                .collect();
            ranked.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
            let Some((caller, _)) = ranked.first().map(|(c, b)| ((*c).clone(), *b)) else {
                break;
            };
            let runner_up = ranked.get(1).map_or(0, |(_, bytes)| *bytes);
            let batch = {
                let mut s = tx.prepare_cached(
                    "SELECT action_id, caller, grp, status, bytes FROM actions
                     WHERE caller = ?1 AND evict_rank IS NOT NULL
                       AND (evict_rank = 0 OR updated_at_ms <= ?2)
                     ORDER BY evict_rank, updated_at_ms LIMIT ?3",
                )?;
                s.query_map(params![caller, idle, EVICTION_BATCH], victim)?
                    .collect::<Result<Vec<_>, _>>()?
            };
            if batch.is_empty() {
                exhausted.insert(caller);
                continue;
            }
            for v in batch {
                remove(&tx, &v, &mut orphans)?;
                freed += v.bytes;
                let left = held.entry(caller.clone()).or_default();
                *left -= v.bytes;
                let left = *left;
                victims.push(v);
                if freed >= self.pass_bytes as i64 {
                    break 'pass;
                }
                if left < runner_up {
                    break;
                }
            }
        }
        tx.commit()?;
        self.counters.count(&victims, Reason::Pressure, now);
        captures::collect_unreferenced(&self.actions.connection, &self.captures, orphans.iter());
        Ok(())
    }
}

fn victim(row: &rusqlite::Row<'_>) -> rusqlite::Result<Victim> {
    Ok(Victim {
        action_id: row.get(0)?,
        caller: row.get(1)?,
        grp: row.get(2)?,
        status: row.get(3)?,
        bytes: row.get(4)?,
    })
}

/// Deletes one record, its correlation (the same row) and its capture
/// references, and debits its caller.
fn remove(tx: &Transaction<'_>, v: &Victim, orphans: &mut BTreeSet<String>) -> Op<()> {
    tx.execute("DELETE FROM actions WHERE action_id = ?1", [&v.action_id])?;
    adjust_caller(tx, &v.caller, v.grp, -1, -v.bytes)?;
    orphans.extend(capture_refs(tx, &v.action_id)?);
    tx.execute("DELETE FROM captures WHERE action_id = ?1", [&v.action_id])?;
    Ok(())
}
