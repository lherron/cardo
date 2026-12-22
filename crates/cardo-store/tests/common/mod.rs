//! A product's file for the cursor, idempotency and retention tests:
//! cardo-store's set beside a small ledger of the product's own (`rows`,
//! `ledger`), deleted through `cardo_store::retention`.

#![allow(dead_code)]

use cardo_store::cursors::{self, OnReset, Registration, Start};
use cardo_store::retention::{delete_chunked, fenced_bound};
use cardo_store::{Cursor, Error, Migration, Migrations, Mode, Step, schema};
use rusqlite::{Connection, Transaction, TransactionBehavior, params};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

pub const SOURCE: &str = "orders";

const PRODUCT_SET: [Migration; 1] = [Migration {
    version: 1,
    name: "ledger",
    step: Step::Sql(
        "CREATE TABLE rows (seq INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);
         CREATE TABLE ledger (incarnation TEXT NOT NULL, floor INTEGER NOT NULL);
         INSERT INTO ledger VALUES ('A', 0);",
    ),
}];
const PRODUCT: Migrations = Migrations::new("product", &PRODUCT_SET);

/// A path for a fresh database, in its own new directory.
pub fn db_path(name: &str) -> PathBuf {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "cardo-store-{}-{}-{name}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("store.sqlite3")
}

pub fn open(path: &Path) -> Connection {
    let mut conn = Connection::open(path).unwrap();
    conn.busy_timeout(Duration::from_secs(10)).unwrap();
    conn.pragma_update(None, "journal_mode", "WAL").unwrap();
    PRODUCT.migrate(&mut conn, Mode::Apply).unwrap();
    schema().migrate(&mut conn, Mode::Apply).unwrap();
    conn
}

pub fn append(conn: &Connection, count: usize) {
    for index in 0..count {
        conn.execute(
            "INSERT INTO rows (body) VALUES (?1)",
            [format!("row {index}")],
        )
        .unwrap();
    }
}

/// The ledger's floor as read in `conn`'s current transaction.
pub fn floor(conn: &Connection) -> Cursor {
    conn.query_row("SELECT incarnation, floor FROM ledger", [], |row| {
        Ok(Cursor::new(row.get::<_, String>(0)?, row.get(1)?))
    })
    .unwrap()
}

pub fn head(conn: &Connection) -> Cursor {
    let incarnation = floor(conn).incarnation;
    let seq = conn
        .query_row(
            "SELECT coalesce((SELECT seq FROM sqlite_sequence WHERE name = 'rows'), 0)",
            [],
            |row| row.get(0),
        )
        .unwrap();
    Cursor::new(incarnation, seq)
}

pub fn remaining(conn: &Connection) -> Vec<i64> {
    let mut statement = conn.prepare("SELECT seq FROM rows ORDER BY seq").unwrap();
    statement
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

pub fn registration(consumer: &str, must_see: bool, start: Start) -> Registration {
    Registration {
        consumer: consumer.into(),
        source: SOURCE.into(),
        filter: json!({}),
        must_see,
        start,
        on_reset: OnReset::FromFloor,
    }
}

/// The ledger's start rule, read inside the registering transaction.
pub fn initial(tx: &Transaction<'_>, start: Start) -> Result<Cursor, Error> {
    Ok(match start {
        Start::Earliest => floor(tx),
        Start::Head => head(tx),
    })
}

/// Registers `consumer` in its own `BEGIN IMMEDIATE` transaction.
pub fn register(conn: &mut Connection, consumer: &str, must_see: bool, start: Start) -> Cursor {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    let stored = cursors::register(&tx, &registration(consumer, must_see, start), initial).unwrap();
    tx.commit().unwrap();
    stored.cursor
}

/// The ledger's prune: chunks of at most `chunk` rows at or below the fenced
/// bound, each moving the floor in its own transaction. `each` runs inside
/// every chunk's transaction after its delete, with the chunk's index.
pub fn prune_through(
    conn: &mut Connection,
    wanted: i64,
    chunk: usize,
    mut each: impl FnMut(usize),
) -> usize {
    let mut index = 0;
    delete_chunked(conn, chunk, Duration::from_secs(5), |tx, chunk| {
        let current = floor(tx);
        let bound = fenced_bound(tx, SOURCE, &current.incarnation, wanted)?;
        let deleted: Vec<i64> = {
            let mut statement = tx.prepare(
                "DELETE FROM rows WHERE seq IN
                     (SELECT seq FROM rows WHERE seq <= ?1 ORDER BY seq LIMIT ?2)
                 RETURNING seq",
            )?;
            statement
                .query_map(params![bound, chunk as i64], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?
        };
        if let Some(highest) = deleted.iter().max() {
            tx.execute("UPDATE ledger SET floor = max(floor, ?1)", [highest])?;
        }
        index += 1;
        each(index);
        Ok(deleted.len())
    })
    .unwrap()
}

/// Replaces the ledger: a new incarnation and no rows.
pub fn replace(conn: &Connection, incarnation: &str) {
    conn.execute("DELETE FROM rows", []).unwrap();
    conn.execute(
        "UPDATE ledger SET incarnation = ?1, floor = 0",
        [incarnation],
    )
    .unwrap();
}
