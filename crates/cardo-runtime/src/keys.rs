//! The kernel's idempotency table (wire v2 §10): C4's rules over a map that
//! lives as long as the host incarnation.
//!
//! The key is the identity. A done key answers its stored outcome and never
//! performs again; nothing compares request contents. Open rows (in flight,
//! uncertain) are never pruned, and a done row is dropped `horizon` after it
//! settled. A refused or unavailable command committed nothing, so it
//! releases its key and the next claim performs.
//!
//! Public for `cardo-app`, which claims an unfenced Rust handler's declared
//! key in a table of this type on its wire router (design §9.1, r18).

use crate::service::{CommandId, CommandOutcome};
use std::collections::HashMap;
use std::time::{Duration, Instant};

/// A keyed call: its operation (the scope), its key and the scope's horizon.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdempotencyKey {
    pub scope: String,
    pub key: String,
    pub horizon: Duration,
}

/// What [`Keys::claim`] found.
pub enum Claim {
    /// The key is now held by the claiming command.
    Perform,
    InFlight,
    Done(CommandOutcome),
    Uncertain,
}

enum Row {
    InFlight(CommandId),
    Done {
        outcome: CommandOutcome,
        expires: Instant,
    },
    Uncertain,
}

impl Row {
    fn expired(&self, now: Instant) -> bool {
        matches!(self, Row::Done { expires, .. } if *expires <= now)
    }
}

/// How often a claim sweeps expired done rows out of the map.
const SWEEP: Duration = Duration::from_secs(1);

#[derive(Default)]
pub struct Keys {
    rows: HashMap<(String, String), Row>,
    next_sweep: Option<Instant>,
}

impl Keys {
    pub fn claim(&mut self, key: &IdempotencyKey, command: CommandId, now: Instant) -> Claim {
        if self.next_sweep.is_none_or(|at| at <= now) {
            self.rows.retain(|_, row| !row.expired(now));
            self.next_sweep = Some(now + SWEEP);
        }
        let id = (key.scope.clone(), key.key.clone());
        match self.rows.get(&id) {
            Some(Row::InFlight(_)) => Claim::InFlight,
            Some(Row::Uncertain) => Claim::Uncertain,
            Some(row @ Row::Done { outcome, .. }) if !row.expired(now) => {
                Claim::Done(outcome.clone())
            }
            _ => {
                self.rows.insert(id, Row::InFlight(command));
                Claim::Perform
            }
        }
    }

    /// Settles the row `command` claimed with its terminal outcome.
    pub fn settle(
        &mut self,
        key: &IdempotencyKey,
        command: CommandId,
        outcome: &CommandOutcome,
        now: Instant,
    ) {
        let id = (key.scope.clone(), key.key.clone());
        if !matches!(self.rows.get(&id), Some(Row::InFlight(holder)) if *holder == command) {
            return;
        }
        match outcome {
            CommandOutcome::Succeeded { .. } => {
                self.rows.insert(
                    id,
                    Row::Done {
                        outcome: outcome.clone(),
                        expires: now + key.horizon,
                    },
                );
            }
            CommandOutcome::Refused { .. } | CommandOutcome::Unavailable { .. } => {
                self.rows.remove(&id);
            }
            CommandOutcome::Uncertain { .. } => {
                self.rows.insert(id, Row::Uncertain);
            }
        }
    }
}
