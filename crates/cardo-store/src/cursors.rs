//! Consumer cursors and the durable retention fence
//! (docs/cardo-subscriptions-v1.md §3).
//!
//! There is one cursor per `(consumer, source)`: the last position the
//! consumer has committed, `{incarnation, seq}`, with the filter it read under
//! and its declared start and reset policy. A consumer that needs two filters
//! uses two consumer names.
//!
//! **The fence is durable.** A must-see consumer's row holds the source's
//! retention fence ([`min_consumer_cursor`]) whether or not the consumer is
//! running. [`register`] runs in a transaction that holds the write lock, and
//! a new consumer's row is written at the position it read inside that same
//! transaction. Every fence-protected delete reads the fence inside its own
//! write transaction (`retention::fenced_bound`). SQLite runs one writer at a
//! time, so either the delete sees the new row and stops below it, or the
//! registration sees the floor the delete moved and starts there.

#[cfg(feature = "sqlite")]
use crate::error::{Error, Result};
#[cfg(feature = "sqlite")]
use crate::retention::require_write;
#[cfg(feature = "sqlite")]
use crate::schema::{CURSORS, require};
#[cfg(feature = "sqlite")]
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::Value;
use std::fmt;

/// A position in a ledger source: `seq` within one `incarnation`. Seqs are
/// comparable only within one incarnation (docs/cardo-subscriptions-v1.md §2).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Cursor {
    /// The ledger's incarnation. It changes only when the ledger is replaced.
    pub incarnation: String,
    /// The sequence number. A consumer at `seq` has passed that row, and its
    /// next read starts above it.
    pub seq: i64,
}

impl Cursor {
    /// The position `seq` in `incarnation`.
    pub fn new(incarnation: impl Into<String>, seq: i64) -> Self {
        Self {
            incarnation: incarnation.into(),
            seq,
        }
    }
}

impl fmt::Display for Cursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.incarnation, self.seq)
    }
}

/// Where a consumer with no cursor starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Start {
    /// At the source's floor: every retained row.
    Earliest,
    /// At the source's head: only rows appended after registration.
    Head,
}

/// What the subscription does when its cursor can no longer resume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnReset {
    /// Restart at the source's floor: every retained row is read.
    FromFloor,
    /// Restart at the source's head: rows already in the source are skipped.
    FromHead,
    /// Don't restart. The driver stops with the failure `reset_required`.
    Fail,
}

impl Start {
    /// The stored text: `earliest` or `head`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Earliest => "earliest",
            Self::Head => "head",
        }
    }

    #[cfg(feature = "sqlite")]
    fn parse(text: &str) -> Option<Self> {
        match text {
            "earliest" => Some(Self::Earliest),
            "head" => Some(Self::Head),
            _ => None,
        }
    }
}

impl OnReset {
    /// The stored text: `from_floor`, `from_head` or `fail`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FromFloor => "from_floor",
            Self::FromHead => "from_head",
            Self::Fail => "fail",
        }
    }

    #[cfg(feature = "sqlite")]
    fn parse(text: &str) -> Option<Self> {
        match text {
            "from_floor" => Some(Self::FromFloor),
            "from_head" => Some(Self::FromHead),
            "fail" => Some(Self::Fail),
            _ => None,
        }
    }
}

/// What [`register`] declares for a consumer.
#[derive(Debug, Clone, PartialEq)]
pub struct Registration {
    /// The consumer's name, unique per source.
    pub consumer: String,
    /// The name of the source it reads.
    pub source: String,
    /// Source-defined and opaque; written only with a new row. A changed
    /// filter on an existing row is a reset, never a register.
    pub filter: Value,
    /// Whether the row holds the source's retention fence
    /// ([`min_consumer_cursor`]).
    pub must_see: bool,
    /// Where a consumer with no row starts.
    pub start: Start,
    /// What the subscription does when the cursor can't resume.
    pub on_reset: OnReset,
}

/// A consumer's committed cursor row.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredCursor {
    /// The consumer's name.
    pub consumer: String,
    /// The name of the source it reads.
    pub source: String,
    /// The last position the consumer committed.
    pub cursor: Cursor,
    /// The filter the cursor was read under.
    pub filter: Value,
    /// Whether the row holds the source's retention fence.
    pub must_see: bool,
    /// The start policy from the latest [`register`].
    pub start: Start,
    /// The reset policy from the latest [`register`].
    pub on_reset: OnReset,
    /// When the row was last written: UTC, as `YYYY-MM-DDTHH:MM:SS.mmmZ`.
    pub updated_at: String,
}

/// The UTC time SQLite writes into every `updated_at`, to the millisecond.
#[cfg(feature = "sqlite")]
pub(crate) const NOW: &str = "strftime('%Y-%m-%dT%H:%M:%fZ', 'now')";

#[cfg(feature = "sqlite")]
const COLUMNS: &str =
    "consumer, source, incarnation, seq, filter, must_see, start, on_reset, updated_at";

/// The consumer's cursor on `source`, or `None` when it has no row.
#[cfg(feature = "sqlite")]
pub fn load(conn: &Connection, consumer: &str, source: &str) -> Result<Option<StoredCursor>> {
    require(conn, CURSORS)?;
    Ok(conn
        .query_row(
            &format!(
                "SELECT {COLUMNS} FROM cardo_consumer_cursors WHERE consumer = ?1 AND source = ?2"
            ),
            params![consumer, source],
            stored_row,
        )
        .optional()?)
}

/// Writes the consumer's row, or updates `must_see`, `start` and `on_reset`
/// on the row it already has. It never moves an existing cursor.
///
/// A new row is written at the cursor `initial` returns, which the product
/// computes from `start` inside this transaction: `Earliest` is the source's
/// floor, `Head` its head, both at its current incarnation. `tx` must already
/// hold the write lock (`BEGIN IMMEDIATE`), so no delete can move the floor
/// between that read and this write.
#[cfg(feature = "sqlite")]
pub fn register<E: From<Error>>(
    tx: &Transaction<'_>,
    registration: &Registration,
    initial: impl FnOnce(&Transaction<'_>, Start) -> std::result::Result<Cursor, E>,
) -> std::result::Result<StoredCursor, E> {
    require(tx, CURSORS)?;
    require_write(tx)?;
    let Registration {
        consumer,
        source,
        filter,
        must_see,
        start,
        on_reset,
    } = registration;
    let updated = tx
        .execute(
            &format!(
                "UPDATE cardo_consumer_cursors
                 SET must_see = ?3, start = ?4, on_reset = ?5, updated_at = {NOW}
                 WHERE consumer = ?1 AND source = ?2"
            ),
            params![
                consumer,
                source,
                must_see,
                start.as_str(),
                on_reset.as_str()
            ],
        )
        .map_err(Error::from)?;
    if updated == 0 {
        let cursor = initial(tx, *start)?;
        tx.execute(
            &format!(
                "INSERT INTO cardo_consumer_cursors ({COLUMNS})
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, {NOW})"
            ),
            params![
                consumer,
                source,
                cursor.incarnation,
                cursor.seq,
                filter.to_string(),
                must_see,
                start.as_str(),
                on_reset.as_str()
            ],
        )
        .map_err(Error::from)?;
    }
    Ok(load(tx, consumer, source)?.expect("the row was just written"))
}

/// Moves the cursor forward within its incarnation. Refuses
/// [`Error::CursorBackwards`] for a lower seq or another incarnation.
#[cfg(feature = "sqlite")]
pub fn advance(tx: &Transaction<'_>, consumer: &str, source: &str, to: &Cursor) -> Result<()> {
    let stored = load(tx, consumer, source)?.ok_or_else(|| unknown(consumer, source))?;
    if stored.cursor.incarnation != to.incarnation || to.seq < stored.cursor.seq {
        return Err(Error::CursorBackwards {
            consumer: consumer.to_owned(),
            source: source.to_owned(),
            from: stored.cursor,
            to: to.clone(),
        });
    }
    tx.execute(
        &format!(
            "UPDATE cardo_consumer_cursors SET seq = ?3, updated_at = {NOW}
             WHERE consumer = ?1 AND source = ?2"
        ),
        params![consumer, source, to.seq],
    )?;
    Ok(())
}

/// Moves the cursor anywhere, across incarnations included, and replaces its
/// filter. The subscription calls it only after telling its handler.
#[cfg(feature = "sqlite")]
pub fn reset(
    tx: &Transaction<'_>,
    consumer: &str,
    source: &str,
    to: &Cursor,
    filter: &Value,
) -> Result<()> {
    require(tx, CURSORS)?;
    let updated = tx.execute(
        &format!(
            "UPDATE cardo_consumer_cursors
             SET incarnation = ?3, seq = ?4, filter = ?5, updated_at = {NOW}
             WHERE consumer = ?1 AND source = ?2"
        ),
        params![consumer, source, to.incarnation, to.seq, filter.to_string()],
    )?;
    if updated == 0 {
        return Err(unknown(consumer, source));
    }
    Ok(())
}

/// Removes the consumer's row and with it its hold on the fence; `false` when
/// it had none.
#[cfg(feature = "sqlite")]
pub fn forget(tx: &Transaction<'_>, consumer: &str, source: &str) -> Result<bool> {
    require(tx, CURSORS)?;
    Ok(tx.execute(
        "DELETE FROM cardo_consumer_cursors WHERE consumer = ?1 AND source = ?2",
        params![consumer, source],
    )? > 0)
}

/// Every cursor on `source`, by consumer.
#[cfg(feature = "sqlite")]
pub fn list(conn: &Connection, source: &str) -> Result<Vec<StoredCursor>> {
    require(conn, CURSORS)?;
    let mut statement = conn.prepare(&format!(
        "SELECT {COLUMNS} FROM cardo_consumer_cursors WHERE source = ?1 ORDER BY consumer"
    ))?;
    let rows = statement
        .query_map([source], stored_row)?
        .collect::<rusqlite::Result<_>>()?;
    Ok(rows)
}

/// The retention fence: the lowest seq among must-see cursors on `source` at
/// `incarnation`. `None` means nothing fences the source. Cursors at another
/// incarnation never fence, because the ledger they referred to is gone.
#[cfg(feature = "sqlite")]
pub fn min_consumer_cursor(
    conn: &Connection,
    source: &str,
    incarnation: &str,
) -> Result<Option<i64>> {
    require(conn, CURSORS)?;
    Ok(conn.query_row(
        "SELECT min(seq) FROM cardo_consumer_cursors
         WHERE source = ?1 AND incarnation = ?2 AND must_see = 1",
        params![source, incarnation],
        |row| row.get(0),
    )?)
}

#[cfg(feature = "sqlite")]
fn unknown(consumer: &str, source: &str) -> Error {
    Error::UnknownCursor {
        consumer: consumer.to_owned(),
        source: source.to_owned(),
    }
}

#[cfg(feature = "sqlite")]
fn stored_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredCursor> {
    let filter: String = row.get(4)?;
    let start: String = row.get(6)?;
    let on_reset: String = row.get(7)?;
    Ok(StoredCursor {
        consumer: row.get(0)?,
        source: row.get(1)?,
        cursor: Cursor {
            incarnation: row.get(2)?,
            seq: row.get(3)?,
        },
        filter: serde_json::from_str(&filter).map_err(|error| bad_column(4, error))?,
        must_see: row.get(5)?,
        start: Start::parse(&start).ok_or_else(|| bad_column(6, format!("start {start:?}")))?,
        on_reset: OnReset::parse(&on_reset)
            .ok_or_else(|| bad_column(7, format!("on_reset {on_reset:?}")))?,
        updated_at: row.get(8)?,
    })
}

#[cfg(feature = "sqlite")]
pub(crate) fn bad_column(
    index: usize,
    error: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(index, rusqlite::types::Type::Text, error.into())
}
