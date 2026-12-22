//! Consumer cursors (docs/cardo-subscriptions-v1.md §3), and `register`
//! raced against a chunked, fenced delete on two connections. Assertion
//! messages use the guard names of §10: F0, a cursored consumer never skips.

mod common;

use cardo_store::cursors::{self, OnReset, Registration, Start};
use cardo_store::{Cursor, Error};
use common::*;
use rusqlite::{Connection, TransactionBehavior};
use serde_json::json;
use std::sync::mpsc;
use std::time::Duration;

#[test]
fn register_writes_once_and_never_moves_the_cursor() {
    let path = db_path("register");
    let mut conn = open(&path);
    append(&conn, 5);

    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    let stored =
        cursors::register(&tx, &registration("projector", false, Start::Head), initial).unwrap();
    tx.commit().unwrap();
    assert_eq!(stored.cursor, Cursor::new("A", 5));
    assert_eq!(stored.filter, json!({}));
    assert!(!stored.must_see);

    let tx = conn.transaction().unwrap();
    cursors::advance(&tx, "projector", SOURCE, &Cursor::new("A", 7)).unwrap();
    tx.commit().unwrap();

    // Registering again updates the policy, keeps the cursor and the filter,
    // and never asks for an initial position.
    let again = Registration {
        filter: json!({"kinds": ["other"]}),
        must_see: true,
        start: Start::Earliest,
        on_reset: OnReset::Fail,
        ..registration("projector", false, Start::Head)
    };
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    let stored = cursors::register(&tx, &again, |_, _| -> Result<Cursor, Error> {
        panic!("an existing row is never re-initialized")
    })
    .unwrap();
    tx.commit().unwrap();
    assert_eq!(stored.cursor, Cursor::new("A", 7));
    assert_eq!(stored.filter, json!({}));
    assert!(stored.must_see);
    assert_eq!(stored.start, Start::Earliest);
    assert_eq!(stored.on_reset, OnReset::Fail);
    assert_eq!(
        cursors::load(&conn, "projector", SOURCE).unwrap(),
        Some(stored)
    );
}

#[test]
fn register_refuses_a_transaction_without_the_write_lock() {
    let path = db_path("register-deferred");
    let mut conn = open(&path);
    let tx = conn.transaction().unwrap();
    let error =
        cursors::register(&tx, &registration("late", true, Start::Earliest), initial).unwrap_err();
    assert_eq!(error.code(), "not_write_transaction");
}

#[test]
fn advance_refuses_backwards_and_across_incarnations_reset_does_not() {
    let path = db_path("advance");
    let mut conn = open(&path);
    append(&conn, 3);
    register(&mut conn, "c", true, Start::Head);

    let tx = conn.transaction().unwrap();
    cursors::advance(&tx, "c", SOURCE, &Cursor::new("A", 3)).unwrap();
    let back = cursors::advance(&tx, "c", SOURCE, &Cursor::new("A", 2)).unwrap_err();
    assert_eq!(back.code(), "cursor_backwards");
    let across = cursors::advance(&tx, "c", SOURCE, &Cursor::new("B", 9)).unwrap_err();
    assert_eq!(across.code(), "cursor_backwards");
    let missing = cursors::advance(&tx, "nobody", SOURCE, &Cursor::new("A", 1)).unwrap_err();
    assert_eq!(missing.code(), "unknown_cursor");

    let filter = json!({"kinds": ["x"]});
    cursors::reset(&tx, "c", SOURCE, &Cursor::new("B", 0), &filter).unwrap();
    tx.commit().unwrap();
    let stored = cursors::load(&conn, "c", SOURCE).unwrap().unwrap();
    assert_eq!(stored.cursor, Cursor::new("B", 0));
    assert_eq!(stored.filter, filter);
}

#[test]
fn the_fence_is_the_lowest_must_see_cursor_at_the_incarnation() {
    let path = db_path("fence");
    let mut conn = open(&path);
    append(&conn, 10);
    assert_eq!(
        cursors::min_consumer_cursor(&conn, SOURCE, "A").unwrap(),
        None
    );

    register(&mut conn, "live-ish", false, Start::Earliest); // seq 0, not must-see
    register(&mut conn, "late", true, Start::Head); // seq 10
    assert_eq!(
        cursors::min_consumer_cursor(&conn, SOURCE, "A").unwrap(),
        Some(10)
    );

    register(&mut conn, "early", true, Start::Earliest); // seq 0
    assert_eq!(
        cursors::min_consumer_cursor(&conn, SOURCE, "A").unwrap(),
        Some(0)
    );

    // A cursor left on a replaced incarnation holds nothing.
    let tx = conn.transaction().unwrap();
    cursors::reset(&tx, "early", SOURCE, &Cursor::new("old", 0), &json!({})).unwrap();
    tx.commit().unwrap();
    assert_eq!(
        cursors::min_consumer_cursor(&conn, SOURCE, "A").unwrap(),
        Some(10)
    );
    assert_eq!(
        cursors::min_consumer_cursor(&conn, SOURCE, "old").unwrap(),
        Some(0)
    );

    // The fence is the row, not a running consumer: a fresh connection sees it,
    // and only forget releases it.
    let other = open(&path);
    assert_eq!(
        cursors::min_consumer_cursor(&other, SOURCE, "A").unwrap(),
        Some(10)
    );
    let tx = conn.transaction().unwrap();
    assert!(cursors::forget(&tx, "late", SOURCE).unwrap());
    tx.commit().unwrap();
    assert_eq!(
        cursors::min_consumer_cursor(&other, SOURCE, "A").unwrap(),
        None
    );
    let consumers: Vec<String> = cursors::list(&other, SOURCE)
        .unwrap()
        .into_iter()
        .map(|stored| stored.consumer)
        .collect();
    assert_eq!(consumers, ["early", "live-ish"]);
}

#[test]
fn calls_refuse_schema_behind_before_the_set_is_applied() {
    let path = db_path("behind");
    let conn = Connection::open(&path).unwrap();
    let error = cursors::load(&conn, "c", SOURCE).unwrap_err();
    assert_eq!(error.code(), "schema_behind");
}

#[test]
fn a_dormant_must_see_consumer_stops_a_prune() {
    let path = db_path("dormant");
    let mut conn = open(&path);
    append(&conn, 20);
    prune_through(&mut conn, 5, 100, |_| {});
    register(&mut conn, "behind", true, Start::Earliest); // at the floor, 5
    drop(conn);

    // A later process, with the consumer not running, prunes everything.
    let mut conn = open(&path);
    prune_through(&mut conn, 20, 4, |_| {});
    assert_eq!(remaining(&conn), (6..=20).collect::<Vec<_>>());
    assert_eq!(floor(&conn), Cursor::new("A", 5));
}

const ROWS: i64 = 40;
const CHUNK: usize = 5;
const CHUNKS: usize = ROWS as usize / CHUNK;

/// The fence race in the store (docs/cardo-subscriptions-v1.md §10): a
/// must-see consumer registers `earliest` on one connection while another
/// prunes everything in fenced chunks. Registration commits before the first
/// chunk, between each pair of chunks, or after the last. Whatever the
/// ordering, the consumer starts at the floor it read, and no row above its
/// cursor is ever deleted.
#[test]
fn register_against_chunked_delete_at_every_ordering() {
    for after_chunks in 0..=CHUNKS {
        race(after_chunks);
    }
}

fn race(after_chunks: usize) {
    let path = db_path(&format!("race-{after_chunks}"));
    let mut pruner = open(&path);
    append(&pruner, ROWS as usize);
    let (go, wait) = mpsc::channel::<()>();
    let (registered, cursor) = mpsc::channel::<Cursor>();

    let registrar = {
        let path = path.clone();
        std::thread::spawn(move || {
            let mut conn = open(&path);
            if wait.recv().is_ok() {
                registered
                    .send(register(&mut conn, "late", true, Start::Earliest))
                    .unwrap();
            }
        })
    };

    let mut registered = None;
    if after_chunks == 0 {
        go.send(()).unwrap();
        registered = Some(cursor.recv().unwrap());
    }
    // A fresh thread for every prune, so a bound cached on one thread by the
    // stale_bound break never leaks into another ordering.
    let pruned = std::thread::scope(|scope| {
        scope
            .spawn(|| {
                prune_through(&mut pruner, ROWS, CHUNK, |index| {
                    if index == after_chunks && index < CHUNKS {
                        // Inside chunk `index`'s transaction: the registrar
                        // starts and blocks on the write lock, then gets it
                        // in the pause after this commit, which lasts as
                        // long as this transaction was held. SQLite's
                        // busy-handler backoff reaches tens of milliseconds
                        // per retry, so the pause must outlast several.
                        go.send(()).unwrap();
                        std::thread::sleep(Duration::from_millis(250));
                    }
                })
            })
            .join()
            .unwrap()
    });
    if after_chunks >= CHUNKS {
        go.send(()).unwrap();
    }
    let registered = registered.unwrap_or_else(|| cursor.recv().unwrap());
    drop(go);
    registrar.join().unwrap();

    // The ordering this run was for.
    let expected = (after_chunks.min(CHUNKS) * CHUNK) as i64;
    assert_eq!(
        registered,
        Cursor::new("A", expected),
        "ordering {after_chunks}: registration did not land after chunk {after_chunks}"
    );

    let left = remaining(&pruner);
    let above: Vec<i64> = ((registered.seq + 1)..=ROWS).collect();
    assert!(
        above.iter().all(|seq| left.contains(seq)),
        "F0 fence race: ordering {after_chunks} deleted rows above the registered must-see cursor {registered}; {} of {} remain (pruned {pruned})",
        above.iter().filter(|seq| left.contains(seq)).count(),
        above.len(),
    );
    assert_eq!(
        left, above,
        "ordering {after_chunks}: the prune stops at the fence, not short of it"
    );
    assert_eq!(floor(&pruner).seq, registered.seq);
}
