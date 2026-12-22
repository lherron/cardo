//! The reference ledger and its post-commit hub
//! (docs/cardo-subscriptions-v1.md §2.4).
//!
//! Every ledger in a database shares one `AUTOINCREMENT` sequence, so a
//! ledger's seqs have holes whenever another ledger appended in between, and
//! no consumer can come to depend on a dense seq. `head` is that sequence's
//! `sqlite_sequence` value: it never moves backwards and is at least every
//! ledger's highest seq.

use super::{LedgerRow, LedgerSource, ReadBatch, SourceError, Wake, Waker};
use crate::cursors::Cursor;
use crate::error::{Error, Result};
use crate::migrate::MigrateError;
use crate::redproof::broken;
use crate::retention::{delete_chunked, fenced_bound};
use crate::schema::{LEDGER, require};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde_json::{Map, Value};
use std::cell::RefCell;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

/// A handle on one named ledger. It holds no connection: every call takes
/// the product's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ledger {
    name: String,
}

impl Ledger {
    /// A handle on the ledger called `name`. It creates nothing; see
    /// [`open`](Self::open).
    pub fn new(name: impl Into<String>) -> Self {
        Self { name: name.into() }
    }

    /// The ledger's name, which is also its [`LedgerSource::source`].
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Mints the ledger's incarnation the first time it is opened, and returns
    /// it. Every write below opens the ledger too; a reader of a ledger that
    /// was never opened answers `source_unavailable`.
    pub fn open(&self, conn: &Connection) -> Result<String> {
        require(conn, LEDGER)?;
        conn.execute(
            "INSERT INTO cardo_ledgers (ledger, incarnation) VALUES (?1, ?2)
             ON CONFLICT (ledger) DO NOTHING",
            params![self.name, uuid::Uuid::new_v4().to_string()],
        )?;
        self.incarnation(conn)
    }

    /// Appends a row inside the caller's transaction, so it commits with the
    /// product's own state change. Inside [`LedgerHub::transact`] the seq is
    /// announced once the transaction commits; anywhere else it never is,
    /// and the reader's poll covers it.
    pub fn append(
        &self,
        tx: &Transaction<'_>,
        kind: &str,
        identity: &Map<String, Value>,
        payload: &Value,
    ) -> Result<i64> {
        self.open(tx)?;
        tx.execute(
            "INSERT INTO cardo_ledger_rows (ledger, kind, identity, payload)
             VALUES (?1, ?2, ?3, ?4)",
            params![
                self.name,
                kind,
                Value::Object(identity.clone()).to_string(),
                payload.to_string()
            ],
        )?;
        let seq = tx.last_insert_rowid();
        record_append(&self.name, seq);
        Ok(seq)
    }

    /// An interior delete. It refuses [`Error::Fenced`] when `seq` is above
    /// the lowest must-see consumer cursor, read in this same transaction.
    /// `false` when no such row existed.
    pub fn delete(&self, tx: &Transaction<'_>, seq: i64) -> Result<bool> {
        let incarnation = self.open(tx)?;
        let fence = fenced_bound(tx, &self.name, &incarnation, seq)?;
        if fence < seq {
            return Err(Error::Fenced {
                source: self.name.clone(),
                seq,
                fence,
            });
        }
        Ok(tx.execute(
            "DELETE FROM cardo_ledger_rows WHERE ledger = ?1 AND seq = ?2",
            params![self.name, seq],
        )? > 0)
    }

    /// Replaces a row's payload in place; `seq`, `kind` and `identity` stay.
    /// `false` when no such row exists.
    pub fn compact(&self, tx: &Transaction<'_>, seq: i64, payload: &Value) -> Result<bool> {
        require(tx, LEDGER)?;
        Ok(tx.execute(
            "UPDATE cardo_ledger_rows SET payload = ?3 WHERE ledger = ?1 AND seq = ?2",
            params![self.name, seq, payload.to_string()],
        )? > 0)
    }

    /// Deletes the rows at or below `seq` in chunks, never past the fence.
    /// Each chunk is its own `BEGIN IMMEDIATE` transaction that reads the
    /// fence, deletes at most `chunk` rows at or below it, and moves the
    /// floor to the highest seq it deleted, so `floor()` is accurate after
    /// every chunk. Returns the rows deleted. `conn` must be in autocommit.
    pub fn prune_through(
        &self,
        conn: &mut Connection,
        seq: i64,
        chunk: usize,
        max_hold: Duration,
    ) -> Result<usize> {
        self.open(conn)?;
        delete_chunked(conn, chunk, max_hold, |tx, chunk| {
            // The incarnation too is read in the chunk's own transaction, so
            // a replace between chunks can't leave the fence on a dead one.
            let incarnation = self.incarnation(tx)?;
            let bound = fenced_bound(tx, &self.name, &incarnation, seq)?;
            let highest: Option<i64> = tx.query_row(
                "SELECT MAX(seq) FROM (SELECT seq FROM cardo_ledger_rows
                  WHERE ledger = ?1 AND seq <= ?2 ORDER BY seq LIMIT ?3)",
                params![self.name, bound, chunk as i64],
                |row| row.get(0),
            )?;
            let Some(highest) = highest else {
                return Ok(0);
            };
            let deleted = tx.execute(
                "DELETE FROM cardo_ledger_rows WHERE ledger = ?1 AND seq <= ?2",
                params![self.name, highest],
            )?;
            tx.execute(
                "UPDATE cardo_ledgers SET floor = MAX(floor, ?2) WHERE ledger = ?1",
                params![self.name, highest],
            )?;
            Ok(deleted)
        })
    }

    /// Mints a new incarnation and deletes every row. For tests and restores.
    pub fn replace(&self, tx: &Transaction<'_>) -> Result<String> {
        self.open(tx)?;
        let incarnation = uuid::Uuid::new_v4().to_string();
        tx.execute(
            "DELETE FROM cardo_ledger_rows WHERE ledger = ?1",
            params![self.name],
        )?;
        tx.execute(
            "UPDATE cardo_ledgers SET incarnation = ?2, floor = 0 WHERE ledger = ?1",
            params![self.name, incarnation],
        )?;
        Ok(incarnation)
    }

    /// The ledger as a [`LedgerSource`], reading on its own connection from
    /// `connect`: one read transaction per call. The connection is opened
    /// now, and again after a read that SQLite failed. The filter is `{}` or
    /// `{"kinds": [..]}`, and the fence database is the connection's file.
    pub fn source(
        &self,
        connect: impl Fn() -> rusqlite::Result<Connection> + Send + Sync + 'static,
    ) -> Result<LedgerReader> {
        let conn = connect()?;
        let fence_database = conn
            .path()
            .filter(|path| !path.is_empty())
            .map(PathBuf::from);
        Ok(LedgerReader {
            ledger: self.name.clone(),
            connect: Box::new(connect),
            conn: Mutex::new(Some(conn)),
            fence_database,
            hub: None,
        })
    }

    /// The ledger's incarnation and head, read on the caller's connection and
    /// so inside its transaction: a projector reads its state and this cursor
    /// from one snapshot (docs/cardo-projections-v1.md §2). It writes
    /// nothing; a ledger that was never opened is an error.
    pub fn position(&self, conn: &Connection) -> Result<Cursor> {
        require(conn, LEDGER)?;
        Ok(Cursor::new(self.incarnation(conn)?, head(conn)?))
    }

    fn incarnation(&self, conn: &Connection) -> Result<String> {
        Ok(conn.query_row(
            "SELECT incarnation FROM cardo_ledgers WHERE ledger = ?1",
            params![self.name],
            |row| row.get(0),
        )?)
    }
}

type Connect = Box<dyn Fn() -> rusqlite::Result<Connection> + Send + Sync>;

/// The reference ledger's [`LedgerSource`], from [`Ledger::source`].
pub struct LedgerReader {
    ledger: String,
    connect: Connect,
    conn: Mutex<Option<Connection>>,
    fence_database: Option<PathBuf>,
    hub: Option<LedgerHub>,
}

impl LedgerReader {
    /// Wakes come from `hub`'s announcements for this ledger.
    pub fn announced_by(mut self, hub: &LedgerHub) -> Self {
        self.hub = Some(hub.clone());
        self
    }

    /// Runs `read` in one read transaction on the reader's connection.
    fn read<T>(
        &self,
        read: impl FnOnce(&Transaction<'_>) -> std::result::Result<T, SourceError>,
    ) -> std::result::Result<T, SourceError> {
        let mut slot = self
            .conn
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if slot.is_none() {
            *slot = Some((self.connect)()?);
        }
        let conn = slot.as_mut().expect("reader connection");
        let outcome = (|| {
            require(conn, LEDGER)?;
            let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
            let value = read(&tx)?;
            tx.commit()?;
            Ok(value)
        })();
        // SQLite can fail in the schema check, which wraps the error, as well
        // as in the read. Either way the connection may be the broken part.
        if matches!(
            &outcome,
            Err(SourceError::Store(
                Error::Sqlite(_) | Error::Migrate(MigrateError::Sqlite { .. })
            ))
        ) {
            *slot = None;
        }
        outcome
    }

    fn ledger_row(&self, tx: &Transaction<'_>) -> std::result::Result<(String, i64), SourceError> {
        tx.query_row(
            "SELECT incarnation, floor FROM cardo_ledgers WHERE ledger = ?1",
            params![self.ledger],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?
        .ok_or_else(|| SourceError::Unavailable(format!("ledger {} was never opened", self.ledger)))
    }
}

fn head(conn: &Connection) -> rusqlite::Result<i64> {
    Ok(conn
        .query_row(
            "SELECT seq FROM sqlite_sequence WHERE name = 'cardo_ledger_rows'",
            [],
            |row| row.get(0),
        )
        .optional()?
        .unwrap_or(0))
}

/// `None` matches every kind.
fn kinds(filter: &Value) -> std::result::Result<Option<Vec<String>>, SourceError> {
    let Some(object) = filter.as_object() else {
        return Err(SourceError::Filter(format!("{filter} is not an object")));
    };
    if let Some(key) = object.keys().find(|key| *key != "kinds") {
        return Err(SourceError::Filter(format!("unknown filter key {key}")));
    }
    let Some(kinds) = object.get("kinds") else {
        return Ok(None);
    };
    kinds
        .as_array()
        .and_then(|kinds| {
            kinds
                .iter()
                .map(|kind| kind.as_str().map(str::to_owned))
                .collect::<Option<Vec<_>>>()
        })
        .map(Some)
        .ok_or_else(|| SourceError::Filter(format!("kinds {kinds} is not an array of strings")))
}

impl LedgerSource for LedgerReader {
    fn source(&self) -> &str {
        &self.ledger
    }

    fn incarnation(&self) -> std::result::Result<String, SourceError> {
        self.read(|tx| Ok(self.ledger_row(tx)?.0))
    }

    fn head(&self) -> std::result::Result<i64, SourceError> {
        self.read(|tx| {
            self.ledger_row(tx)?;
            Ok(head(tx)?)
        })
    }

    fn floor(&self) -> std::result::Result<i64, SourceError> {
        self.read(|tx| Ok(self.ledger_row(tx)?.1))
    }

    fn read_after(
        &self,
        after: i64,
        filter: &Value,
        limit: usize,
    ) -> std::result::Result<ReadBatch, SourceError> {
        let kinds = kinds(filter)?;
        self.read(|tx| {
            let (incarnation, floor) = self.ledger_row(tx)?;
            let head = head(tx)?;
            let mut sql = String::from(
                "SELECT seq, kind, identity, payload FROM cardo_ledger_rows
                 WHERE ledger = ?1 AND seq > ?2",
            );
            let mut values: Vec<rusqlite::types::Value> = vec![
                self.ledger.clone().into(),
                after.into(),
                // One past the limit says whether the batch was truncated.
                (limit as i64).saturating_add(1).into(),
            ];
            if let Some(kinds) = &kinds {
                let marks = (0..kinds.len())
                    .map(|index| format!("?{}", index + 4))
                    .collect::<Vec<_>>();
                sql.push_str(&format!(" AND kind IN ({})", marks.join(", ")));
                values.extend(kinds.iter().cloned().map(Into::into));
            }
            sql.push_str(" ORDER BY seq LIMIT ?3");
            let mut statement = tx.prepare(&sql)?;
            let mut rows = statement
                .query_map(rusqlite::params_from_iter(values), |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                    ))
                })?
                .map(|row| {
                    let (seq, kind, identity, payload) = row?;
                    let identity = match serde_json::from_str(&identity) {
                        Ok(Value::Object(identity)) => identity,
                        _ => {
                            return Err(SourceError::Unavailable(format!(
                                "row {seq} has an identity that is not a JSON object"
                            )));
                        }
                    };
                    let payload = serde_json::from_str(&payload).map_err(|error| {
                        SourceError::Unavailable(format!("row {seq} has a bad payload: {error}"))
                    })?;
                    Ok(LedgerRow {
                        seq,
                        kind,
                        identity,
                        payload,
                    })
                })
                .collect::<std::result::Result<Vec<_>, SourceError>>()?;
            let truncated = rows.len() > limit;
            rows.truncate(limit);
            let mut scanned_through = if truncated {
                rows.last().map_or(after, |row| row.seq)
            } else {
                head
            };
            if broken("dense_scan") {
                scanned_through = after + rows.len() as i64;
            }
            if broken("overscan") && truncated {
                scanned_through = head;
            }
            Ok(ReadBatch {
                incarnation,
                floor,
                rows,
                scanned_through,
            })
        })
    }

    fn wake(&self) -> Wake {
        match &self.hub {
            Some(hub) => hub.wake(&self.ledger),
            None => Wake::never(),
        }
    }

    fn fence_database(&self) -> Option<PathBuf> {
        self.fence_database.clone()
    }
}

/// Announces committed rows to every [`Wake`] on their ledger.
///
/// A product commits through [`transact`](Self::transact). Each
/// [`Ledger::append`] inside it records its seq with the hub. After `COMMIT`
/// returns, the hub confirms which of those seqs exist (a rolled-back append
/// left none) and sends each ledger's highest to that ledger's wakes. It
/// never announces before commit, and per ledger its announcements never
/// decrease.
#[derive(Clone, Default)]
pub struct LedgerHub {
    state: Arc<Mutex<HubState>>,
}

#[derive(Default)]
struct HubState {
    wakers: HashMap<String, Vec<Waker>>,
    announced: HashMap<String, i64>,
    panic_after_commit: bool,
}

impl LedgerHub {
    /// A hub with no wakes.
    pub fn new() -> Self {
        Self::default()
    }

    /// A wake for `ledger`'s announcements from now on.
    pub fn wake(&self, ledger: &str) -> Wake {
        let (waker, wake) = Wake::pair();
        self.lock()
            .wakers
            .entry(ledger.to_owned())
            .or_default()
            .push(waker);
        wake
    }

    /// Runs `body` in one `BEGIN IMMEDIATE` transaction on `conn` and
    /// commits it when `body` returns `Ok`, then announces the rows it
    /// appended. An `Err` or a panic rolls the transaction back, and nothing
    /// is announced.
    pub fn transact<T, E>(
        &self,
        conn: &mut Connection,
        body: impl FnOnce(&Transaction<'_>) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E>
    where
        E: From<Error>,
    {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(Error::from)?;
        let recording = Recording::begin(self);
        let value = body(&tx);
        let appended = recording.finish();
        let value = value?;
        tx.commit().map_err(Error::from)?;
        if std::mem::take(&mut self.lock().panic_after_commit) {
            panic!("cardo-store hub: injected panic between commit and announce");
        }
        self.announce(conn, appended);
        Ok(value)
    }

    /// Test seam: the next [`transact`](Self::transact) panics after its
    /// `COMMIT` returns and before it announces.
    #[doc(hidden)]
    pub fn panic_after_next_commit(&self) {
        self.lock().panic_after_commit = true;
    }

    fn announce(&self, conn: &Connection, appended: Vec<(String, i64)>) {
        let mut by_ledger: HashMap<String, Vec<i64>> = HashMap::new();
        for (ledger, seq) in appended {
            by_ledger.entry(ledger).or_default().push(seq);
        }
        for (ledger, mut seqs) in by_ledger {
            seqs.sort_unstable_by(|left, right| right.cmp(left));
            // The highest seq this transaction left committed; a confirm
            // error only costs the hint.
            let committed = seqs.into_iter().find(|seq| {
                conn.query_row(
                    "SELECT 1 FROM cardo_ledger_rows WHERE seq = ?1 AND ledger = ?2",
                    params![seq, ledger],
                    |_| Ok(()),
                )
                .optional()
                .is_ok_and(|found| found.is_some())
            });
            if let Some(seq) = committed {
                self.notify(&ledger, seq);
            }
        }
    }

    /// Sends `seq` to `ledger`'s wakes unless the hub already announced as
    /// high, so announcements never decrease.
    fn notify(&self, ledger: &str, seq: i64) {
        let mut state = self.lock();
        let announced = state.announced.entry(ledger.to_owned()).or_insert(0);
        if seq <= *announced {
            return;
        }
        *announced = seq;
        if let Some(wakers) = state.wakers.get_mut(ledger) {
            wakers.retain(|waker| waker.notify(seq));
        }
    }

    fn lock(&self) -> MutexGuard<'_, HubState> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }
}

thread_local! {
    /// One frame per [`LedgerHub::transact`] running on this thread.
    static RECORDING: RefCell<Vec<Frame>> = const { RefCell::new(Vec::new()) };
}

struct Frame {
    hub: LedgerHub,
    appended: Vec<(String, i64)>,
}

/// Pops its frame when dropped, so a panicking body leaves no frame behind.
struct Recording {
    depth: usize,
}

impl Recording {
    fn begin(hub: &LedgerHub) -> Self {
        RECORDING.with(|frames| {
            let mut frames = frames.borrow_mut();
            frames.push(Frame {
                hub: hub.clone(),
                appended: Vec::new(),
            });
            Self {
                depth: frames.len(),
            }
        })
    }

    fn finish(self) -> Vec<(String, i64)> {
        let appended = self.pop();
        std::mem::forget(self);
        appended
    }

    fn pop(&self) -> Vec<(String, i64)> {
        RECORDING.with(|frames| {
            let mut frames = frames.borrow_mut();
            frames.truncate(self.depth);
            frames.pop().map(|frame| frame.appended).unwrap_or_default()
        })
    }
}

impl Drop for Recording {
    fn drop(&mut self) {
        self.pop();
    }
}

fn record_append(ledger: &str, seq: i64) {
    let hub = RECORDING.with(|frames| {
        let mut frames = frames.borrow_mut();
        let frame = frames.last_mut()?;
        frame.appended.push((ledger.to_owned(), seq));
        Some(frame.hub.clone())
    });
    // redproof announce_on_append: announce from append, before commit.
    if let Some(hub) = hub
        && broken("announce_on_append")
    {
        hub.notify(ledger, seq);
    }
}
