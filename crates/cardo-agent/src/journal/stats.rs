//! What the journal holds and has done since start (spec §3.5, §3.6): the
//! in-memory counters that outlive evicted records, and the `JournalStats`
//! query that combines them with the stored per-caller rows.

use super::retention::{Reason, Victim};
use super::{Inner, Op};
use cardo_agent_contracts::{CallerJournalStats, EvictionCounts, GroupUsage, JournalStats};
use rusqlite::params;
use std::collections::{BTreeMap, HashMap, VecDeque};

/// Counts kept in memory since start.
#[derive(Default)]
pub(super) struct Counters {
    evictions: EvictionCounts,
    /// Per caller: records evicted under pressure, and when last.
    pressure: BTreeMap<String, (u64, u64)>,
    /// Per caller: new actions per minute over the last hour, counted at
    /// their first append, so records evicted since still count.
    recent: HashMap<String, VecDeque<(u64, u64)>>,
    pub(super) recovery_failures: u64,
}

impl Counters {
    pub(super) fn note_new_action(&mut self, caller: &str, now: u64) {
        let minute = now / 60_000;
        let buckets = self.recent.entry(caller.to_owned()).or_default();
        match buckets.back_mut() {
            Some((at, count)) if *at == minute => *count += 1,
            _ => buckets.push_back((minute, 1)),
        }
        while buckets.front().is_some_and(|(at, _)| *at + 60 <= minute) {
            buckets.pop_front();
        }
    }

    pub(super) fn count(&mut self, victims: &[Victim], reason: Reason, now: u64) {
        for v in victims {
            match reason {
                Reason::Age => self.evictions.age += 1,
                Reason::Pressure => {
                    self.evictions.pressure += 1;
                    let entry = self.pressure.entry(v.caller.clone()).or_default();
                    entry.0 += 1;
                    entry.1 = now;
                }
            }
            match v.status.as_str() {
                "DeliveryPending" => self.evictions.delivery_pending += 1,
                "Deferred" => self.evictions.deferred += 1,
                "OutcomeUncertain" => self.evictions.outcome_uncertain += 1,
                _ => self.evictions.finished += 1,
            }
        }
    }
}

impl Inner {
    pub(super) fn stats(&self) -> Op<JournalStats> {
        let now = crate::now_ms();
        let c = &self.actions.connection;
        let counters = &self.counters;
        let mut callers: BTreeMap<String, CallerJournalStats> = BTreeMap::new();
        let mut totals = [0u64; 3];
        {
            let mut s =
                c.prepare("SELECT caller, grp, count, bytes FROM callers WHERE count > 0")?;
            let rows = s.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                ))
            })?;
            for row in rows {
                let (caller, grp, count, bytes) = row?;
                let entry = callers
                    .entry(caller.clone())
                    .or_insert_with(|| empty_caller(caller));
                let usage = GroupUsage {
                    count: count as u64,
                    bytes: bytes.max(0) as u64,
                };
                match grp {
                    0 => entry.in_flight = usage,
                    1 => entry.parked = usage,
                    _ => entry.finished = usage,
                }
                totals[grp.clamp(0, 2) as usize] += count as u64;
            }
        }
        for (caller, (count, at)) in &counters.pressure {
            let entry = callers
                .entry(caller.clone())
                .or_insert_with(|| empty_caller(caller.clone()));
            entry.evicted_under_pressure = *count;
            entry.last_pressure_eviction_at_ms = Some(*at);
        }
        let hour_ago = now.saturating_sub(60 * 60 * 1000) as i64;
        let minute = now / 60_000;
        for (caller, buckets) in &counters.recent {
            if buckets.iter().any(|(at, _)| *at + 60 > minute) {
                callers
                    .entry(caller.clone())
                    .or_insert_with(|| empty_caller(caller.clone()));
            }
        }
        for (caller, entry) in callers.iter_mut() {
            // Retained records survive a restart; the in-memory count also
            // covers records evicted since.
            let retained = c.query_row(
                "SELECT COUNT(*) FROM actions WHERE caller = ?1 AND created_at_ms > ?2",
                params![caller, hour_ago],
                |r| r.get::<_, i64>(0),
            )? as u64;
            let counted: u64 = counters.recent.get(caller).map_or(0, |buckets| {
                buckets
                    .iter()
                    .filter(|(at, _)| *at + 60 > minute)
                    .map(|(_, count)| count)
                    .sum()
            });
            entry.actions_last_hour = retained.max(counted);
            entry.oldest_retained_at_ms = c
                .query_row(
                    "SELECT MIN(created_at_ms) FROM actions WHERE caller = ?1",
                    [caller],
                    |r| r.get::<_, Option<i64>>(0),
                )?
                .map(|v| v as u64);
        }
        let oldest_finished: Option<i64> = c.query_row(
            "SELECT MIN(updated_at_ms) FROM actions WHERE evict_rank = 0",
            [],
            |r| r.get(0),
        )?;
        let (file_bytes, wal_bytes) = self.actions.file_sizes();
        Ok(JournalStats {
            used_bytes: self.actions.used_bytes()?,
            file_bytes,
            wal_bytes,
            in_flight: totals[0],
            parked: totals[1],
            finished: totals[2],
            oldest_finished_age_ms: oldest_finished.map(|at| now.saturating_sub(at as u64)),
            callers: callers.into_values().collect(),
            ..self.empty_stats()
        })
    }

    /// The stats that need no read of the action journal.
    pub(super) fn empty_stats(&self) -> JournalStats {
        JournalStats {
            durability: self.actions.durability,
            event_durability: self.events.db.durability,
            replacements: self.replacements.clone(),
            cap_bytes: self.cap(),
            used_bytes: 0,
            file_bytes: 0,
            wal_bytes: 0,
            in_flight: 0,
            parked: 0,
            finished: 0,
            oldest_finished_age_ms: None,
            evictions: self.counters.evictions,
            recovery_failures: self.counters.recovery_failures,
            event_writes_dropped: self.events.dropped,
            callers: Vec::new(),
        }
    }
}

fn empty_caller(caller: String) -> CallerJournalStats {
    CallerJournalStats {
        caller,
        in_flight: GroupUsage::default(),
        parked: GroupUsage::default(),
        finished: GroupUsage::default(),
        actions_last_hour: 0,
        evicted_under_pressure: 0,
        last_pressure_eviction_at_ms: None,
        oldest_retained_at_ms: None,
    }
}
