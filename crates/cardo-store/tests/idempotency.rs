//! Idempotency keys (docs/cardo-subscriptions-v1.md §4), with
//! `prune_ledger_keys` against a cursor reset under a buffered batch, and
//! against a floor observed before a replacement. Assertion messages use the
//! guard names of §10: F1, a crash between effect and cursor redelivers, and
//! the key stops a repeat.

mod common;

use cardo_store::Cursor;
use cardo_store::cursors::{self, Start};
use cardo_store::idempotency::{self, Claim, IntentState, Origin};
use common::*;
use rusqlite::{Connection, TransactionBehavior};
use serde_json::{Value, json};
use std::time::Duration;

const SCOPE: &str = "injector";

fn origin(incarnation: &str, seq: i64) -> Origin {
    Origin {
        source: SOURCE.into(),
        at: Cursor::new(incarnation, seq),
    }
}

/// The key a consumer derives from an event: the incarnation is part of it.
fn key(at: &Cursor) -> String {
    format!("{}:{}", at.incarnation, at.seq)
}

fn claim(conn: &mut Connection, at: Option<&Origin>, name: &str) -> Claim {
    let tx = conn.transaction().unwrap();
    let claim = idempotency::claim(&tx, SCOPE, name, &json!({"intent": name}), at).unwrap();
    tx.commit().unwrap();
    claim
}

/// Claims and settles an event's key `done`, as a consumer that handled it.
fn done(conn: &mut Connection, incarnation: &str, seq: i64) -> String {
    let at = origin(incarnation, seq);
    let name = key(&at.at);
    assert_eq!(claim(conn, Some(&at), &name), Claim::Fresh);
    let tx = conn.transaction().unwrap();
    idempotency::begin_attempt(&tx, SCOPE, &name).unwrap();
    idempotency::complete(&tx, SCOPE, &name, &json!({"landed": seq})).unwrap();
    tx.commit().unwrap();
    name
}

fn prune_keys(conn: &mut Connection, observed_floor: &Cursor) -> usize {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    let pruned = idempotency::prune_ledger_keys(&tx, SCOPE, SOURCE, observed_floor, 100).unwrap();
    tx.commit().unwrap();
    pruned
}

fn exists(conn: &Connection, name: &str) -> bool {
    idempotency::get(conn, SCOPE, name).unwrap().is_some()
}

#[test]
fn a_key_moves_through_its_states_and_answers_from_its_row() {
    let path = db_path("lifecycle");
    let mut conn = open(&path);

    assert_eq!(claim(&mut conn, None, "k"), Claim::Fresh);
    let Claim::InFlight(row) = claim(&mut conn, None, "k") else {
        panic!("a second claim answers from the row");
    };
    assert_eq!(row.attempts, 0);
    assert_eq!(row.correlation, json!({"intent": "k"}));

    let tx = conn.transaction().unwrap();
    idempotency::correlate(&tx, SCOPE, "k", &json!({"envelope": "EN-1"})).unwrap();
    assert_eq!(idempotency::begin_attempt(&tx, SCOPE, "k").unwrap(), 1);
    assert_eq!(idempotency::begin_attempt(&tx, SCOPE, "k").unwrap(), 2);
    idempotency::complete(&tx, SCOPE, "k", &json!({"id": 7})).unwrap();
    tx.commit().unwrap();

    let row = idempotency::get(&conn, SCOPE, "k").unwrap().unwrap();
    assert_eq!(row.state, IntentState::Done);
    assert_eq!(row.attempts, 2);
    assert_eq!(row.correlation, json!({"intent": "k", "envelope": "EN-1"}));
    // The key is the identity: a replay answers the stored result, whatever
    // it carries now.
    let tx = conn.transaction().unwrap();
    let replay = idempotency::claim(&tx, SCOPE, "k", &json!({"other": true}), None).unwrap();
    assert_eq!(replay, Claim::Done(json!({"id": 7})));
    for refused in [
        idempotency::begin_attempt(&tx, SCOPE, "k").map(|_| ()),
        idempotency::uncertain(&tx, SCOPE, "k", "late", 0),
        idempotency::rearm(&tx, SCOPE, "k"),
        idempotency::expire(&tx, SCOPE, "k", "late"),
    ] {
        assert_eq!(refused.unwrap_err().code(), "intent_state");
    }
    let missing = idempotency::complete(&tx, SCOPE, "nope", &Value::Null).unwrap_err();
    assert_eq!(missing.code(), "unknown_key");
}

#[test]
fn an_uncertain_key_settles_by_its_bound_or_expires() {
    let path = db_path("uncertain");
    let mut conn = open(&path);
    let settle_by = 1_900_000_000_123;

    assert_eq!(claim(&mut conn, None, "u"), Claim::Fresh);
    let tx = conn.transaction().unwrap();
    idempotency::begin_attempt(&tx, SCOPE, "u").unwrap();
    idempotency::uncertain(&tx, SCOPE, "u", "timed out", settle_by).unwrap();
    tx.commit().unwrap();

    let open = idempotency::open(&conn, SCOPE, IntentState::Uncertain).unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].settle_by_ms, Some(settle_by));
    assert_eq!(open[0].reason.as_deref(), Some("timed out"));
    assert!(matches!(claim(&mut conn, None, "u"), Claim::Uncertain(_)));

    let tx = conn.transaction().unwrap();
    idempotency::expire(&tx, SCOPE, "u", "settle_by passed").unwrap();
    tx.commit().unwrap();
    let Claim::Expired(row) = claim(&mut conn, None, "u") else {
        panic!("an expired key answers expired");
    };
    assert_eq!(row.reason.as_deref(), Some("settle_by passed"));
    assert_eq!(row.attempts, 1);
}

/// `rearm` on not-written evidence keeps the row, so the key still owns its
/// event and the attempt count survives.
#[test]
fn rearm_keeps_the_row_in_flight() {
    let path = db_path("rearm");
    let mut conn = open(&path);
    let at = origin("A", 4);
    assert_eq!(claim(&mut conn, Some(&at), "A:4"), Claim::Fresh);
    let tx = conn.transaction().unwrap();
    idempotency::begin_attempt(&tx, SCOPE, "A:4").unwrap();
    idempotency::uncertain(&tx, SCOPE, "A:4", "unknown", 0).unwrap();
    idempotency::rearm(&tx, SCOPE, "A:4").unwrap();
    tx.commit().unwrap();

    let claimed = claim(&mut conn, Some(&at), "A:4");
    let Claim::InFlight(row) = claimed else {
        panic!("F1 rearm: the rearmed key no longer owns its event; claim answered {claimed:?}");
    };
    assert_eq!(row.attempts, 1);
    assert_eq!(row.origin, Some(at));
    assert_eq!(row.settle_by_ms, None);

    // An in-flight row stays as it is.
    let tx = conn.transaction().unwrap();
    idempotency::rearm(&tx, SCOPE, "A:4").unwrap();
    assert_eq!(idempotency::begin_attempt(&tx, SCOPE, "A:4").unwrap(), 2);
    tx.commit().unwrap();
}

#[test]
fn prune_takes_only_old_terminal_keys_not_from_a_ledger() {
    let path = db_path("horizon");
    let mut conn = open(&path);
    for name in ["done", "expired", "open", "uncertain"] {
        assert_eq!(claim(&mut conn, None, name), Claim::Fresh);
    }
    done(&mut conn, "A", 1);
    let tx = conn.transaction().unwrap();
    idempotency::complete(&tx, SCOPE, "done", &json!(1)).unwrap();
    idempotency::uncertain(&tx, SCOPE, "expired", "?", 0).unwrap();
    idempotency::expire(&tx, SCOPE, "expired", "late").unwrap();
    idempotency::uncertain(&tx, SCOPE, "uncertain", "?", 0).unwrap();
    tx.commit().unwrap();

    assert_eq!(
        idempotency::prune(&mut conn, SCOPE, Duration::from_secs(3600), 1).unwrap(),
        0
    );
    conn.execute(
        "UPDATE cardo_idempotency SET updated_at = '2000-01-01T00:00:00.000Z'",
        [],
    )
    .unwrap();
    assert_eq!(
        idempotency::prune(&mut conn, SCOPE, Duration::from_secs(3600), 1).unwrap(),
        2
    );
    for (name, kept) in [
        ("done", false),
        ("expired", false),
        ("open", true),
        ("uncertain", true),
        ("A:1", true),
    ] {
        assert_eq!(exists(&conn, name), kept, "{name}");
    }
}

/// Builds the ledger, the consumer and its keys for the prune tests: rows
/// 1..=50 at incarnation A, the floor at 10, and a non-must-see consumer whose
/// committed cursor is at 50.
fn consumer_at_head(path: &std::path::Path) -> Connection {
    let mut conn = open(path);
    append(&conn, 50);
    prune_through(&mut conn, 10, 100, |_| {});
    register(&mut conn, SCOPE, false, Start::Head);
    conn
}

/// The prune race: the consumer resets back to the floor on a
/// filter change and reads a batch holding an event whose key is terminal.
/// Before it handles the batch, another connection prunes the source past the
/// event and prunes ledger keys at that floor. The key survives, because it
/// is above the consumer's committed cursor, so the buffered event's claim
/// answers from it instead of performing again.
#[test]
fn prune_ledger_keys_spares_a_key_above_the_committed_cursor() {
    let path = db_path("buffered");
    let mut driver = consumer_at_head(&path);
    let handled = done(&mut driver, "A", 30);
    let behind = done(&mut driver, "A", 8);
    let open_key = key(&Cursor::new("A", 5));
    assert_eq!(
        claim(&mut driver, Some(&origin("A", 5)), &open_key),
        Claim::Fresh
    );

    // filter_changed: reset to the floor with the new filter, committed.
    let tx = driver.transaction().unwrap();
    let at_floor = floor(&tx);
    cursors::reset(&tx, SCOPE, SOURCE, &at_floor, &json!({"kinds": ["new"]})).unwrap();
    tx.commit().unwrap();
    // The read after the reset, held but not yet handled.
    let buffered: Vec<i64> = remaining(&driver)
        .into_iter()
        .filter(|seq| *seq > at_floor.seq)
        .take(25)
        .collect();
    assert!(buffered.contains(&30));

    // Meanwhile, on another connection.
    let mut other = open(&path);
    prune_through(&mut other, 40, 7, |_| {});
    let observed = floor(&other);
    assert_eq!(observed, Cursor::new("A", 40));
    prune_keys(&mut other, &observed);

    // The driver handles its batch.
    let tx = driver.transaction().unwrap();
    let replay =
        idempotency::claim(&tx, SCOPE, &handled, &json!({}), Some(&origin("A", 30))).unwrap();
    assert!(
        matches!(replay, Claim::Done(_) | Claim::Expired(_)),
        "F1 prune race: the buffered event's terminal key was pruned under the reset cursor; claim answered {replay:?}"
    );
    drop(tx);

    // At or below both the cursor and the floor, a terminal key goes; an open
    // one never does.
    assert!(!exists(&driver, &behind));
    assert!(exists(&driver, &open_key));
}

/// The replaced ledger: a floor observed at incarnation A
/// authorizes nothing once the consumer has moved to B, even where B reuses
/// A's seqs.
#[test]
fn prune_ledger_keys_ignores_a_floor_from_another_incarnation() {
    let path = db_path("replaced");
    let mut conn = consumer_at_head(&path);
    let old = done(&mut conn, "A", 35);
    prune_through(&mut conn, 40, 100, |_| {});
    let observed = floor(&conn);
    assert_eq!(observed, Cursor::new("A", 40));

    replace(&conn, "B");
    let tx = conn.transaction().unwrap();
    cursors::reset(&tx, SCOPE, SOURCE, &Cursor::new("B", 0), &json!({})).unwrap();
    tx.commit().unwrap();
    let reused = done(&mut conn, "B", 5);
    let tx = conn.transaction().unwrap();
    cursors::advance(&tx, SCOPE, SOURCE, &Cursor::new("B", 20)).unwrap();
    tx.commit().unwrap();

    prune_keys(&mut conn, &observed);

    assert!(
        exists(&conn, &reused),
        "F1 replacement: a floor observed at incarnation A pruned incarnation B's key {reused}"
    );
    // Clause (a): the consumer committed a reset onto B, so A's keys go.
    assert!(!exists(&conn, &old));

    // With B's own floor, B's key goes once both cursor and floor pass it.
    prune_keys(&mut conn, &Cursor::new("B", 6));
    assert!(!exists(&conn, &reused));
}

#[test]
fn prune_ledger_keys_needs_a_cursor_and_the_write_lock() {
    let path = db_path("no-cursor");
    let mut conn = open(&path);
    let name = done(&mut conn, "A", 3);
    assert_eq!(prune_keys(&mut conn, &Cursor::new("A", 100)), 0);
    assert!(exists(&conn, &name));

    let tx = conn.transaction().unwrap();
    let error =
        idempotency::prune_ledger_keys(&tx, SCOPE, SOURCE, &Cursor::new("A", 100), 10).unwrap_err();
    assert_eq!(error.code(), "not_write_transaction");
}
