//! Retention helpers over the product's connection
//! (docs/cardo-subscriptions-v1.md §6).
//!
//! - [`fenced_bound`] caps a delete at the retention fence, read inside the
//!   delete's own write transaction. A bound read in one transaction and used
//!   in another is a fence violation: a must-see consumer may register in
//!   between.
//! - [`delete_chunked`] runs the product's delete as a series of short
//!   `BEGIN IMMEDIATE` transactions, so the write lock is never held long.
//!   The SQL is the product's; cardo supplies only the loop.
//! - [`vacuum_drain`] returns freed pages to the file system in steps.

use crate::cursors::min_consumer_cursor;
use crate::error::{Error, Result};
use crate::redproof::broken;
use crate::schema::{CURSORS, require};
use rusqlite::{Connection, MAIN_DB, Transaction, TransactionBehavior, TransactionState};
use std::time::{Duration, Instant};

/// Refuses [`Error::NotWriteTransaction`] unless `conn` is inside a
/// transaction that already holds the write lock.
pub(crate) fn require_write(conn: &Connection) -> Result<()> {
    match conn.transaction_state(Some(MAIN_DB))? {
        TransactionState::Write => Ok(()),
        _ => Err(Error::NotWriteTransaction),
    }
}

/// `min(wanted, fence)`, where the fence is [`min_consumer_cursor`] for
/// `source` at `incarnation`. Call it in the transaction that deletes, after
/// it holds the write lock, and delete only at or below what it returns.
pub fn fenced_bound(
    tx: &Transaction<'_>,
    source: &str,
    incarnation: &str,
    wanted: i64,
) -> Result<i64> {
    require(tx, CURSORS)?;
    require_write(tx)?;
    if broken("stale_bound") {
        return Ok(stale::bound(tx, source, incarnation, wanted));
    }
    Ok(match min_consumer_cursor(tx, source, incarnation)? {
        Some(fence) => fence.min(wanted),
        None => wanted,
    })
}

/// Runs `delete` in successive `BEGIN IMMEDIATE` transactions, each given the
/// current chunk size, until it deletes fewer rows than it was given. A
/// transaction that holds the lock longer than `max_hold` halves the chunk for
/// the next one. Between chunks the loop sleeps as long as the last one held
/// the lock, so writers waiting in SQLite's busy handler get their turn.
/// Returns the total `delete` reported. The connection must be in autocommit.
pub fn delete_chunked(
    conn: &mut Connection,
    chunk: usize,
    max_hold: Duration,
    mut delete: impl FnMut(&Transaction<'_>, usize) -> Result<usize>,
) -> Result<usize> {
    if !conn.is_autocommit() {
        return Err(Error::InTransaction);
    }
    let mut chunk = chunk.max(1);
    let mut total = 0;
    loop {
        let started = Instant::now();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let deleted = delete(&tx, chunk)?;
        tx.commit()?;
        let held = started.elapsed();
        total += deleted;
        if deleted < chunk {
            return Ok(total);
        }
        if held > max_hold {
            chunk = (chunk / 2).max(1);
        }
        std::thread::sleep(held.min(max_hold));
    }
}

/// Runs `PRAGMA incremental_vacuum(pages_per_step)` up to `max_steps` times,
/// stopping early once the freelist is empty. Returns the pages freed. Does
/// nothing on a file whose `auto_vacuum` is not `INCREMENTAL`.
pub fn vacuum_drain(conn: &Connection, pages_per_step: u32, max_steps: usize) -> Result<i64> {
    let mode: i64 = conn.query_row("PRAGMA auto_vacuum", [], |row| row.get(0))?;
    if mode != 2 {
        return Ok(0);
    }
    let freelist = |conn: &Connection| -> Result<i64> {
        Ok(conn.query_row("PRAGMA freelist_count", [], |row| row.get(0))?)
    };
    let before = freelist(conn)?;
    for _ in 0..max_steps {
        if freelist(conn)? == 0 {
            break;
        }
        // The pragma frees one page per step of its statement; drive it to
        // the end, or it stops after the first.
        let mut statement = conn.prepare(&format!(
            "PRAGMA incremental_vacuum({})",
            pages_per_step.max(1)
        ))?;
        let mut rows = statement.query([])?;
        while rows.next()?.is_some() {}
    }
    Ok(before.saturating_sub(freelist(conn)?))
}

/// The `stale_bound` break: the bound is computed once per
/// `(source, incarnation, wanted)` on this thread and reused, as a prune that
/// reads the fence before its chunks would.
mod stale {
    use rusqlite::Connection;
    use std::cell::RefCell;
    use std::collections::HashMap;

    thread_local! {
        static BOUNDS: RefCell<HashMap<(String, String, i64), i64>> = RefCell::new(HashMap::new());
    }

    pub(super) fn bound(conn: &Connection, source: &str, incarnation: &str, wanted: i64) -> i64 {
        BOUNDS.with(|bounds| {
            *bounds
                .borrow_mut()
                .entry((source.to_owned(), incarnation.to_owned(), wanted))
                .or_insert_with(|| {
                    crate::cursors::min_consumer_cursor(conn, source, incarnation)
                        .ok()
                        .flatten()
                        .map_or(wanted, |fence| fence.min(wanted))
                })
        })
    }
}
