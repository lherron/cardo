//! The kernel's idempotency table. `Keys::durable` and `Keys::lazy` delegate
//! to the managed store's single table for owner and unfenced calls
//! (`docs/cardo-wire-v3.md` §16). The default is an in-memory table that lasts
//! as long as its owner.
//! A done key answers the stored outcome; unknown effects retain an uncertain
//! claim. Only a refusal known to have landed nothing releases a key.

use crate::service::{CommandId, CommandOutcome};
use std::collections::HashMap;
use std::time::{Duration, Instant};

/// A keyed call: its operation (the scope), its key and the scope's horizon.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdempotencyKey {
    /// The operation's name. The same key under another operation is a
    /// different call.
    pub scope: String,
    /// The caller's key, from the argument the operation declares.
    pub key: String,
    /// How long after the call settles its stored outcome is replayed.
    pub horizon: Duration,
}

/// What [`Keys::claim`] found.
pub enum Claim {
    /// The key is now held by the claiming command.
    Perform,
    /// A live command holds the key.
    InFlight,
    /// The call already ended with this outcome, and its horizon has not
    /// passed.
    Done(CommandOutcome),
    /// An earlier call's outcome is unknown, or the table could not be read.
    /// The call must not run.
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

/// The table of claimed idempotency keys. The default keeps it in memory for as
/// long as the owner lives.
#[derive(Default)]
pub struct Keys {
    store: Option<cardo_store::Store>,
    lazy: Option<std::sync::Arc<dyn Fn() -> Option<cardo_store::Store> + Send + Sync>>,
    rows: HashMap<(String, String), Row>,
    next_sweep: Option<Instant>,
}

impl Keys {
    /// Keys kept in the store that `open` returns on the first claim. A kernel
    /// that declares no store thus creates its database only if an operation
    /// claims a key. If `open` returns `None`, the claim is uncertain.
    pub fn lazy(
        open: std::sync::Arc<dyn Fn() -> Option<cardo_store::Store> + Send + Sync>,
    ) -> Self {
        Self {
            lazy: Some(open),
            ..Self::default()
        }
    }
    /// Keys kept in `store`, so finished calls replay after a restart.
    #[cfg(feature = "store")]
    pub fn durable(store: cardo_store::Store) -> Self {
        Self {
            store: Some(store),
            ..Self::default()
        }
    }

    /// Claims `key` for `command`, or says why the command must not run.
    pub fn claim(&mut self, key: &IdempotencyKey, command: CommandId, now: Instant) -> Claim {
        // A lazy opener promises durable replay. Never fall back to rows,
        // even when another dependency enables SQLite on cardo-store alone.
        #[cfg(not(feature = "store"))]
        if self.lazy.is_some() {
            return Claim::Uncertain;
        }
        if self.store.is_none()
            && let Some(open) = &self.lazy
        {
            self.store = open();
            if self.store.is_none() {
                return Claim::Uncertain;
            }
        }
        #[cfg(feature = "store")]
        if let Some(store) = &self.store {
            return durable_claim(store, key, command).unwrap_or(Claim::Uncertain);
        }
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
        let uncertain;
        let outcome = if matches!(outcome, CommandOutcome::Refused { failure } | CommandOutcome::Unavailable { failure } if failure.details["effect"] == "unknown")
        {
            let failure = match outcome {
                CommandOutcome::Refused { failure } | CommandOutcome::Unavailable { failure } => {
                    failure.clone()
                }
                _ => unreachable!(),
            };
            uncertain = CommandOutcome::Uncertain { failure };
            &uncertain
        } else {
            outcome
        };
        #[cfg(feature = "store")]
        if let Some(store) = &self.store {
            durable_settle(store, key, command, outcome).expect("persist idempotency outcome");
            return;
        }
        let id = (key.scope.clone(), key.key.clone());
        if !matches!(self.rows.get(&id), Some(Row::InFlight(holder)) if *holder == command) {
            return;
        }
        match outcome {
            CommandOutcome::Succeeded { .. } | CommandOutcome::Read { .. } => {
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

#[cfg(feature = "store")]
fn durable_claim(
    store: &cardo_store::Store,
    key: &IdempotencyKey,
    command: CommandId,
) -> cardo_store::error::Result<Claim> {
    Ok(
        match store.claim_call(&key.scope, &key.key, &command.to_string(), key.horizon)? {
            cardo_store::managed::CallClaim::Perform => Claim::Perform,
            cardo_store::managed::CallClaim::InFlight => Claim::InFlight,
            cardo_store::managed::CallClaim::Uncertain => Claim::Uncertain,
            cardo_store::managed::CallClaim::Done(value) => serde_json::from_value(value)
                .map(Claim::Done)
                .unwrap_or(Claim::Uncertain),
        },
    )
}
#[cfg(feature = "store")]
fn durable_settle(
    store: &cardo_store::Store,
    key: &IdempotencyKey,
    command: CommandId,
    outcome: &CommandOutcome,
) -> cardo_store::error::Result<()> {
    let state = match outcome {
        CommandOutcome::Succeeded { .. } | CommandOutcome::Read { .. } => "done",
        CommandOutcome::Uncertain { .. } => "uncertain",
        _ => "release",
    };
    store.settle_call(
        &key.scope,
        &key.key,
        &command.to_string(),
        state,
        &serde_json::to_value(outcome).expect("outcome JSON"),
    )
}
