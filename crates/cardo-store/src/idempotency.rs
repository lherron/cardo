//! Idempotency keys and intents (docs/cardo-subscriptions-v1.md §4).
//!
//! **The key is the identity.** A reused key answers from its row, and
//! nothing compares request contents. A key derived from a ledger event
//! includes the ledger's incarnation, because a replaced ledger may reuse
//! seqs.
//!
//! A row is `in_flight` from its [`claim`] until it settles: [`complete`]
//! makes it `done`; [`uncertain`] records an unknown outcome, which ends
//! either `done` or, past its `settle_by`, [`expire`]d. [`begin_attempt`] is
//! committed before every perform, so a perform never starts without a durable
//! record that it may have happened. [`rearm`] returns an `uncertain` row to
//! `in_flight` on evidence that nothing was written; it never removes the
//! row, so the key keeps owning its event.
//!
//! Only terminal rows (`done`, `expired`) are ever pruned, and only when no
//! supported replay can claim them again: ledger-event keys through
//! [`prune_ledger_keys`], every other key through [`prune`] past its scope's
//! declared horizon.

use crate::cursors::{Cursor, NOW, bad_column, load};
use crate::error::{Error, Result};
use crate::redproof::broken;
use crate::retention::{delete_chunked, require_write};
use crate::schema::{CURSORS, require};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::Value;
use std::fmt;
use std::time::Duration;

/// Where a key's row stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IntentState {
    /// Claimed and not yet settled. The effect may have been attempted.
    InFlight,
    /// Settled with a stored result.
    Done,
    /// The outcome is unknown. It ends `Done` or `Expired`, or returns to
    /// `InFlight` through [`rearm`].
    Uncertain,
    /// Given up on while uncertain.
    Expired,
}

impl IntentState {
    /// The stored text, such as `in_flight`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InFlight => "in_flight",
            Self::Done => "done",
            Self::Uncertain => "uncertain",
            Self::Expired => "expired",
        }
    }

    /// Whether the row is settled for good: `Done` or `Expired`.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Done | Self::Expired)
    }

    fn parse(text: &str) -> Option<Self> {
        match text {
            "in_flight" => Some(Self::InFlight),
            "done" => Some(Self::Done),
            "uncertain" => Some(Self::Uncertain),
            "expired" => Some(Self::Expired),
            _ => None,
        }
    }
}

impl fmt::Display for IntentState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The ledger event a key was derived from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Origin {
    /// The ledger source's name.
    pub source: String,
    /// The event's position in that source.
    pub at: Cursor,
}

/// One stored key.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    /// The namespace the key belongs to. A subscription uses its consumer
    /// name.
    pub scope: String,
    /// The key, unique within `scope`.
    pub key: String,
    /// Where the row stands.
    pub state: IntentState,
    /// A JSON object that identifies the work, merged into by [`correlate`].
    pub correlation: Value,
    /// The stored result; set only when `state` is `Done`.
    pub result: Option<Value>,
    /// Why the row is `Uncertain` or `Expired`; `None` in the other states.
    pub reason: Option<String>,
    /// When the key was claimed: UTC, as `YYYY-MM-DDTHH:MM:SS.mmmZ`.
    pub created_at: String,
    /// When the row was last written, in the same form.
    pub updated_at: String,
    /// When an `uncertain` row may expire, in Unix milliseconds.
    pub settle_by_ms: Option<i64>,
    /// Performs started under this key.
    pub attempts: u32,
    /// The ledger event the key was derived from, or `None` for any other
    /// key.
    pub origin: Option<Origin>,
}

/// What [`claim`] found.
#[derive(Debug, Clone, PartialEq)]
pub enum Claim {
    /// The key was new; its row is now `in_flight` with no attempts.
    Fresh,
    /// The key is claimed and has not settled.
    InFlight(Row),
    /// The key is settled; this is its stored result.
    Done(Value),
    /// The key's outcome is unknown.
    Uncertain(Row),
    /// The key expired while uncertain.
    Expired(Row),
}

const COLUMNS: &str = "scope, key, state, correlation, result, reason, created_at, updated_at,
     CAST(round((julianday(settle_by) - 2440587.5) * 86400000.0) AS INTEGER),
     attempts, source, incarnation, seq";

/// Writes `(scope, key)` as `in_flight` if it is new; otherwise answers from
/// the row it has, unchanged.
pub fn claim(
    tx: &Transaction<'_>,
    scope: &str,
    key: &str,
    correlation: &Value,
    origin: Option<&Origin>,
) -> Result<Claim> {
    if let Some(row) = get(tx, scope, key)? {
        return Ok(match row.state {
            IntentState::InFlight => Claim::InFlight(row),
            IntentState::Done => Claim::Done(row.result.unwrap_or(Value::Null)),
            IntentState::Uncertain => Claim::Uncertain(row),
            IntentState::Expired => Claim::Expired(row),
        });
    }
    tx.execute(
        &format!(
            "INSERT INTO cardo_idempotency
                 (scope, key, state, correlation, created_at, updated_at, attempts,
                  source, incarnation, seq)
             VALUES (?1, ?2, 'in_flight', ?3, {NOW}, {NOW}, 0, ?4, ?5, ?6)"
        ),
        params![
            scope,
            key,
            correlation.to_string(),
            origin.map(|origin| &origin.source),
            origin.map(|origin| &origin.at.incarnation),
            origin.map(|origin| origin.at.seq)
        ],
    )?;
    Ok(Claim::Fresh)
}

/// The row for `(scope, key)`, or `None` when the key was never claimed or
/// has been pruned.
pub fn get(conn: &Connection, scope: &str, key: &str) -> Result<Option<Row>> {
    require(conn, CURSORS)?;
    Ok(conn
        .query_row(
            &format!("SELECT {COLUMNS} FROM cardo_idempotency WHERE scope = ?1 AND key = ?2"),
            params![scope, key],
            intent_row,
        )
        .optional()?)
}

/// Merges `patch` into the row's correlation (JSON merge patch, RFC 7396), as
/// soon as the ids are known.
pub fn correlate(tx: &Transaction<'_>, scope: &str, key: &str, patch: &Value) -> Result<()> {
    existing(tx, scope, key)?;
    tx.execute(
        &format!(
            "UPDATE cardo_idempotency
             SET correlation = json_patch(correlation, ?3), updated_at = {NOW}
             WHERE scope = ?1 AND key = ?2"
        ),
        params![scope, key, patch.to_string()],
    )?;
    Ok(())
}

/// Settles the row `done` with `result`, from `in_flight` or `uncertain`.
pub fn complete(tx: &Transaction<'_>, scope: &str, key: &str, result: &Value) -> Result<()> {
    transition(
        tx,
        scope,
        key,
        "complete",
        &[IntentState::InFlight, IntentState::Uncertain],
    )?;
    tx.execute(
        &format!(
            "UPDATE cardo_idempotency
             SET state = 'done', result = ?3, reason = NULL, settle_by = NULL,
                 updated_at = {NOW}
             WHERE scope = ?1 AND key = ?2"
        ),
        params![scope, key, result.to_string()],
    )?;
    Ok(())
}

/// Records an unknown outcome on an `in_flight` row. `settle_by_ms` (Unix
/// milliseconds) bounds how long it may stay uncertain.
pub fn uncertain(
    tx: &Transaction<'_>,
    scope: &str,
    key: &str,
    reason: &str,
    settle_by_ms: i64,
) -> Result<()> {
    transition(tx, scope, key, "uncertain", &[IntentState::InFlight])?;
    tx.execute(
        &format!(
            "UPDATE cardo_idempotency
             SET state = 'uncertain', reason = ?3,
                 settle_by = strftime('%Y-%m-%dT%H:%M:%fZ', ?4 / 1000.0, 'unixepoch'),
                 updated_at = {NOW}
             WHERE scope = ?1 AND key = ?2"
        ),
        params![scope, key, reason, settle_by_ms],
    )?;
    Ok(())
}

/// Counts a perform about to start on an `in_flight` row; returns the new
/// count. Commit it before the perform.
pub fn begin_attempt(tx: &Transaction<'_>, scope: &str, key: &str) -> Result<u32> {
    transition(tx, scope, key, "begin_attempt", &[IntentState::InFlight])?;
    Ok(tx.query_row(
        &format!(
            "UPDATE cardo_idempotency SET attempts = attempts + 1, updated_at = {NOW}
             WHERE scope = ?1 AND key = ?2 RETURNING attempts"
        ),
        params![scope, key],
        |row| row.get(0),
    )?)
}

/// On positive evidence that nothing was written, returns an `uncertain` row
/// to `in_flight`; an `in_flight` row stays as it is. The row is never
/// removed: whoever finds it `in_flight` checks evidence before performing.
pub fn rearm(tx: &Transaction<'_>, scope: &str, key: &str) -> Result<()> {
    transition(
        tx,
        scope,
        key,
        "rearm",
        &[IntentState::InFlight, IntentState::Uncertain],
    )?;
    if broken("clear_on_rearm") {
        tx.execute(
            "DELETE FROM cardo_idempotency WHERE scope = ?1 AND key = ?2",
            params![scope, key],
        )?;
        return Ok(());
    }
    tx.execute(
        &format!(
            "UPDATE cardo_idempotency
             SET state = 'in_flight', reason = NULL, settle_by = NULL, updated_at = {NOW}
             WHERE scope = ?1 AND key = ?2 AND state = 'uncertain'"
        ),
        params![scope, key],
    )?;
    Ok(())
}

/// Ends an `uncertain` row as `expired`. The caller decides that its
/// `settle_by` has passed; this call doesn't check it.
pub fn expire(tx: &Transaction<'_>, scope: &str, key: &str, reason: &str) -> Result<()> {
    transition(tx, scope, key, "expire", &[IntentState::Uncertain])?;
    tx.execute(
        &format!(
            "UPDATE cardo_idempotency SET state = 'expired', reason = ?3, updated_at = {NOW}
             WHERE scope = ?1 AND key = ?2"
        ),
        params![scope, key, reason],
    )?;
    Ok(())
}

/// Every row of `scope` in `state`, ordered by incarnation, seq, creation
/// time and key.
pub fn open(conn: &Connection, scope: &str, state: IntentState) -> Result<Vec<Row>> {
    require(conn, CURSORS)?;
    let mut statement = conn.prepare(&format!(
        "SELECT {COLUMNS} FROM cardo_idempotency WHERE scope = ?1 AND state = ?2
         ORDER BY incarnation, seq, created_at, key"
    ))?;
    let rows = statement
        .query_map(params![scope, state.as_str()], intent_row)?
        .collect::<rusqlite::Result<_>>()?;
    Ok(rows)
}

/// Fixed internal row selectors shared by [`prune`] and managed wire-call pruning.
pub(crate) enum PruneSelector {
    NonLedger,
    WireCall,
}

impl PruneSelector {
    fn sql(self) -> &'static str {
        match self {
            Self::NonLedger => "source IS NULL",
            Self::WireCall => crate::managed::WIRE_ROW_SQL,
        }
    }
}

/// Removes terminal keys of `scope` that no ledger event derived and that
/// settled at least `horizon` ago, the replay lifetime the scope promises.
/// Runs through [`delete_chunked`]; the connection must be in autocommit.
pub fn prune(conn: &mut Connection, scope: &str, horizon: Duration, chunk: usize) -> Result<usize> {
    prune_selected(conn, scope, PruneSelector::NonLedger, horizon, chunk)
}

pub(crate) fn prune_selected(
    conn: &mut Connection,
    scope: &str,
    selector: PruneSelector,
    horizon: Duration,
    chunk: usize,
) -> Result<usize> {
    require(conn, CURSORS)?;
    let horizon = format!("-{} seconds", horizon.as_secs_f64());
    let sql = format!(
        "DELETE FROM cardo_idempotency WHERE rowid IN (
             SELECT rowid FROM cardo_idempotency
             WHERE scope = ?1 AND {} AND state IN ('done', 'expired')
               AND updated_at <= strftime('%Y-%m-%dT%H:%M:%fZ', 'now', ?2)
             LIMIT ?3)",
        selector.sql()
    );
    delete_chunked(conn, chunk, PRUNE_HOLD, |tx, chunk| {
        Ok(tx.execute(&sql, params![scope, horizon, chunk as i64])?)
    })
}

/// How long one [`prune`] chunk may hold the write lock.
pub const PRUNE_HOLD: Duration = Duration::from_millis(50);

/// Removes at most `chunk` terminal keys that `consumer` (the scope) derived
/// from `source` events and that no supported replay can claim again. In this
/// write transaction it reads the consumer's committed cursor; with none,
/// nothing is removed. A terminal key goes when either
///
/// - (a) its incarnation differs from the cursor's: the consumer committed a
///   reset onto a newer ledger; or
/// - (b) its incarnation, the cursor's and `observed_floor`'s are the same,
///   and its seq is at or below both the cursor and the floor.
///
/// `observed_floor` is the source's floor with the incarnation it was read
/// at. A floor from another incarnation authorizes nothing under (b), because
/// a replaced ledger may reuse seqs. Returns the number removed.
pub fn prune_ledger_keys(
    tx: &Transaction<'_>,
    consumer: &str,
    source: &str,
    observed_floor: &Cursor,
    chunk: usize,
) -> Result<usize> {
    require_write(tx)?;
    let Some(stored) = load(tx, consumer, source)? else {
        return Ok(0);
    };
    let cursor = stored.cursor;
    // ?3, ?4: the cursor; ?5, ?6: the observed floor.
    let eligible = if broken("prune_by_floor_only") {
        "incarnation = ?5 AND seq <= ?6"
    } else if broken("unqualified_floor") {
        "incarnation <> ?3 OR (incarnation = ?3 AND seq <= ?4 AND seq <= ?6)"
    } else {
        "incarnation <> ?3 OR (incarnation = ?3 AND ?3 = ?5 AND seq <= ?4 AND seq <= ?6)"
    };
    Ok(tx.execute(
        &format!(
            "DELETE FROM cardo_idempotency WHERE rowid IN (
                 SELECT rowid FROM cardo_idempotency
                 WHERE scope = ?1 AND source = ?2 AND state IN ('done', 'expired')
                   AND ({eligible})
                 ORDER BY incarnation, seq
                 LIMIT ?7)"
        ),
        params![
            consumer,
            source,
            cursor.incarnation,
            cursor.seq,
            observed_floor.incarnation,
            observed_floor.seq,
            chunk as i64
        ],
    )?)
}

fn existing(conn: &Connection, scope: &str, key: &str) -> Result<Row> {
    get(conn, scope, key)?.ok_or_else(|| Error::UnknownKey {
        scope: scope.to_owned(),
        key: key.to_owned(),
    })
}

fn transition(
    conn: &Connection,
    scope: &str,
    key: &str,
    op: &'static str,
    from: &[IntentState],
) -> Result<Row> {
    let row = existing(conn, scope, key)?;
    if !from.contains(&row.state) {
        return Err(Error::IntentState {
            scope: scope.to_owned(),
            key: key.to_owned(),
            state: row.state,
            op,
        });
    }
    Ok(row)
}

fn intent_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Row> {
    let state: String = row.get(2)?;
    let correlation: String = row.get(3)?;
    let result: Option<String> = row.get(4)?;
    let source: Option<String> = row.get(10)?;
    let incarnation: Option<String> = row.get(11)?;
    let seq: Option<i64> = row.get(12)?;
    Ok(Row {
        scope: row.get(0)?,
        key: row.get(1)?,
        state: IntentState::parse(&state)
            .ok_or_else(|| bad_column(2, format!("state {state:?}")))?,
        correlation: serde_json::from_str(&correlation).map_err(|error| bad_column(3, error))?,
        result: result
            .map(|text| serde_json::from_str(&text))
            .transpose()
            .map_err(|error| bad_column(4, error))?,
        reason: row.get(5)?,
        created_at: row.get(6)?,
        updated_at: row.get(7)?,
        settle_by_ms: row.get(8)?,
        attempts: row.get(9)?,
        origin: match (source, incarnation, seq) {
            (Some(source), Some(incarnation), Some(seq)) => Some(Origin {
                source,
                at: Cursor { incarnation, seq },
            }),
            _ => None,
        },
    })
}
