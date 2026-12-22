//! Retention (docs/cardo-subscriptions-v1.md §6): the fenced bound, the
//! chunked delete loop and the vacuum drain.

mod common;

use cardo_store::cursors::Start;
use cardo_store::retention::{delete_chunked, fenced_bound, vacuum_drain};
use common::*;
use rusqlite::{Connection, TransactionBehavior};
use std::time::Duration;

#[test]
fn fenced_bound_caps_at_the_fence_inside_a_write_transaction() {
    let path = db_path("bound");
    let mut conn = open(&path);
    append(&conn, 10);

    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    assert_eq!(fenced_bound(&tx, SOURCE, "A", 8).unwrap(), 8);
    drop(tx);

    register(&mut conn, "slow", true, Start::Earliest);
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    assert_eq!(fenced_bound(&tx, SOURCE, "A", 8).unwrap(), 0);
    assert_eq!(fenced_bound(&tx, SOURCE, "B", 8).unwrap(), 8);
    drop(tx);

    // A bound read outside the delete's write transaction is refused.
    let tx = conn.transaction().unwrap();
    assert_eq!(
        fenced_bound(&tx, SOURCE, "A", 8).unwrap_err().code(),
        "not_write_transaction"
    );
}

#[test]
fn delete_chunked_stops_on_a_short_chunk_and_shrinks_an_overlong_one() {
    let path = db_path("chunked");
    let mut conn = open(&path);
    append(&conn, 23);

    let mut sizes = Vec::new();
    // Wide enough that only the first chunk, held past it on purpose, overruns:
    // a commit on a loaded Windows machine can take several milliseconds.
    let max_hold = Duration::from_millis(250);
    let total = delete_chunked(&mut conn, 8, max_hold, |tx, chunk| {
        sizes.push(chunk);
        if sizes.len() == 1 {
            std::thread::sleep(max_hold + Duration::from_millis(50));
        }
        Ok(tx.execute(
            "DELETE FROM rows WHERE seq IN (SELECT seq FROM rows ORDER BY seq LIMIT ?1)",
            [chunk as i64],
        )?)
    })
    .unwrap();
    assert_eq!(total, 23);
    // 8 overran max_hold, so the rest ran at 4: 8 + 4 * 3 + 3.
    assert_eq!(sizes, [8, 4, 4, 4, 4]);
    assert!(remaining(&conn).is_empty());

    conn.execute_batch("BEGIN").unwrap();
    let error = delete_chunked(&mut conn, 1, Duration::ZERO, |_, _| Ok(0)).unwrap_err();
    assert_eq!(error.code(), "in_transaction");
}

#[test]
fn vacuum_drain_frees_pages_only_under_incremental_auto_vacuum() {
    let path = db_path("vacuum");
    let conn = open(&path);
    conn.execute_batch(
        "CREATE TABLE blobs (body BLOB);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200)
         INSERT INTO blobs SELECT zeroblob(4000) FROM n;
         DELETE FROM blobs;",
    )
    .unwrap();
    assert_eq!(vacuum_drain(&conn, 10, 100).unwrap(), 0);

    let path = db_path("vacuum-incremental");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "PRAGMA auto_vacuum = INCREMENTAL;
         CREATE TABLE blobs (body BLOB);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200)
         INSERT INTO blobs SELECT zeroblob(4000) FROM n;
         DELETE FROM blobs;",
    )
    .unwrap();
    let free = |conn: &Connection| -> i64 {
        conn.query_row("PRAGMA freelist_count", [], |row| row.get(0))
            .unwrap()
    };
    let before = free(&conn);
    assert!(before > 50);
    // Bounded: three steps of ten pages.
    assert_eq!(vacuum_drain(&conn, 10, 3).unwrap(), 30);
    assert_eq!(free(&conn), before - 30);
    assert_eq!(vacuum_drain(&conn, 10, 1000).unwrap(), before - 30);
    assert_eq!(free(&conn), 0);
}
