//! The reference ledger (docs/cardo-subscriptions-v1.md §2): the conformance
//! kit over it with holes, its hub's announcements and its fenced deletes.
//! Assertion messages use the guard names of §10: F4, the hub never announces
//! an uncommitted row or out of order.

use cardo_store::cursors::{self, OnReset, Registration, Start};
use cardo_store::ledger::conformance::{self, KitError, Mutator};
use cardo_store::ledger::{Ledger, LedgerHub, LedgerReader, LedgerSource, Wake};
use cardo_store::{Cursor, Error, Mode, schema};
use rusqlite::{Connection, OpenFlags, Transaction, TransactionBehavior, params};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

fn db_path(name: &str) -> PathBuf {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "cardo-ledger-{}-{}-{name}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("store.sqlite3")
}

fn open(path: &Path) -> Connection {
    let mut conn = Connection::open(path).unwrap();
    conn.busy_timeout(Duration::from_secs(10)).unwrap();
    conn.pragma_update(None, "journal_mode", "WAL").unwrap();
    schema().migrate(&mut conn, Mode::Apply).unwrap();
    conn
}

fn reader(ledger: &Ledger, path: &Path) -> LedgerReader {
    let path = path.to_owned();
    ledger
        .source(move || {
            let conn = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            conn.busy_timeout(Duration::from_secs(10))?;
            Ok(conn)
        })
        .unwrap()
}

fn identity(n: i64) -> Map<String, Value> {
    let Value::Object(identity) = json!({"n": n}) else {
        unreachable!()
    };
    identity
}

fn immediate(conn: &mut Connection) -> Transaction<'_> {
    conn.transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap()
}

/// The reference ledger as the kit's mutator. A hole is an append to a sibling
/// ledger in the same database, which shares the one sequence.
struct S2 {
    conn: Connection,
    ledger: Ledger,
    sibling: Ledger,
}

impl S2 {
    fn write<T>(
        &mut self,
        write: impl FnOnce(&Transaction<'_>, &Ledger, &Ledger) -> cardo_store::error::Result<T>,
    ) -> Result<T, KitError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let value = write(&tx, &self.ledger, &self.sibling)?;
        tx.commit()?;
        Ok(value)
    }
}

impl Mutator for S2 {
    fn append(
        &mut self,
        kind: &str,
        identity: &Map<String, Value>,
        payload: &Value,
    ) -> Result<i64, KitError> {
        self.write(|tx, ledger, _| ledger.append(tx, kind, identity, payload))
    }

    fn hole(&mut self) -> Result<(), KitError> {
        self.write(|tx, _, sibling| {
            sibling.append(tx, "hole", &Map::new(), &Value::Null)?;
            Ok(())
        })
    }

    fn delete(&mut self, seq: i64) -> Result<(), KitError> {
        self.write(|tx, ledger, _| ledger.delete(tx, seq).map(drop))
    }

    fn compact(&mut self, seq: i64, payload: &Value) -> Result<(), KitError> {
        self.write(|tx, ledger, _| ledger.compact(tx, seq, payload).map(drop))
    }

    fn prune_through(&mut self, seq: i64) -> Result<(), KitError> {
        self.ledger
            .prune_through(&mut self.conn, seq, 4, Duration::from_secs(1))?;
        Ok(())
    }

    fn replace(&mut self) -> Result<(), KitError> {
        self.write(|tx, ledger, _| ledger.replace(tx).map(drop))
    }

    fn filter(&self, kinds: Option<&[&str]>) -> Value {
        match kinds {
            Some(kinds) => json!({ "kinds": kinds }),
            None => json!({}),
        }
    }
}

/// The conformance kit over the reference ledger, whose seqs have holes from
/// the sibling ledger.
/// Red: `CARDO_STORE_BREAK=dense_scan` and `=overscan`.
#[test]
fn s1_conformance_kit_over_s2_with_holes() {
    conformance::run(|| {
        let path = db_path("kit");
        let conn = open(&path);
        let ledger = Ledger::new("orders");
        ledger.open(&conn).unwrap();
        let source = reader(&ledger, &path);
        (
            source,
            S2 {
                conn,
                ledger,
                sibling: Ledger::new("sibling"),
            },
        )
    });
}

/// A deterministic generator, so a failing seed replays exactly.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

const LEDGERS: [&str; 2] = ["alpha", "beta"];

/// Every wake the hub property watches, with what each last received.
struct Watch {
    wakes: Vec<(&'static str, Wake, i64)>,
    verify: Connection,
}

impl Watch {
    /// Takes whatever each wake holds and grades it: the seq is a committed
    /// row of that ledger, seen from another connection, and no wake ever
    /// goes backwards. Returns each wake's new value, if any.
    fn drain(&mut self, context: &str) -> Vec<Option<i64>> {
        let mut taken = Vec::new();
        for (ledger, wake, last) in &mut self.wakes {
            let value = wake.try_take();
            if let Some(seq) = value {
                let committed: bool = self
                    .verify
                    .query_row(
                        "SELECT EXISTS (SELECT 1 FROM cardo_ledger_rows WHERE seq = ?1 AND ledger = ?2)",
                        params![seq, *ledger],
                        |row| row.get(0),
                    )
                    .unwrap();
                assert!(
                    committed,
                    "F4: the hub announced {ledger} seq {seq} {context}, and no committed row has it"
                );
                assert!(
                    seq >= *last,
                    "F4: the hub announced {ledger} seq {seq} {context} after announcing {last}"
                );
                *last = seq;
            }
            taken.push(value);
        }
        taken
    }

    /// After an operation that should announce `expected` per ledger (the
    /// highest seq it committed there), each wake holds exactly that, or
    /// nothing when the ledger has no entry.
    fn expect(&mut self, context: &str, expected: &HashMap<&'static str, i64>) {
        let taken = self.drain(context);
        for ((ledger, _, _), value) in self.wakes.iter().zip(taken) {
            assert_eq!(
                value,
                expected.get(ledger).copied(),
                "F4: after {context}, a wake on {ledger} held {value:?}"
            );
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Op {
    /// `hub.transact` that commits.
    Commit,
    /// `hub.transact` whose body returns an error.
    Rollback,
    /// `hub.transact` whose body panics after appending.
    BodyPanic,
    /// `hub.transact` that panics between `COMMIT` and the announce.
    PanicAfterCommit,
    /// An append committed outside the hub: never announced.
    Outside,
}

/// The hub property: random batches of appends, committed, rolled back,
/// panicking in the body or between commit and announce, and outside the hub.
/// Every announced seq is a committed row when it is announced (checked from
/// inside the still-open transaction too), announcements never decrease, and
/// each committed transaction announces its highest seq per ledger.
/// Red: `CARDO_STORE_BREAK=announce_on_append`.
#[test]
fn f4_hub_announces_only_committed_rows_in_order() {
    for seed in 0..40 {
        let path = db_path("f4");
        let mut conn = open(&path);
        let hub = LedgerHub::new();
        let ledgers: Vec<Ledger> = LEDGERS.iter().map(|name| Ledger::new(*name)).collect();
        for ledger in &ledgers {
            ledger.open(&conn).unwrap();
        }
        let mut watch = Watch {
            wakes: LEDGERS
                .iter()
                .flat_map(|name| [(*name, hub.wake(name), 0), (*name, hub.wake(name), 0)])
                .collect(),
            verify: open(&path),
        };
        let mut rng = Rng(seed);
        let mut n = 0;
        for step in 0..40 {
            let op = match rng.below(10) {
                0..=3 => Op::Commit,
                4 | 5 => Op::Rollback,
                6 => Op::BodyPanic,
                7 => Op::PanicAfterCommit,
                _ => Op::Outside,
            };
            let appends: Vec<usize> = (0..1 + rng.below(5))
                .map(|_| rng.below(LEDGERS.len() as u64) as usize)
                .collect();
            let context = format!("seed {seed} step {step} {op:?}");
            let mut committed: HashMap<&'static str, i64> = HashMap::new();
            let mut body = |tx: &Transaction<'_>| -> Result<(), Error> {
                for &index in &appends {
                    n += 1;
                    let seq = ledgers[index].append(tx, "event", &identity(n), &json!({}))?;
                    let max = committed.entry(LEDGERS[index]).or_insert(seq);
                    *max = (*max).max(seq);
                    watch.drain(&format!("{context}, inside the open transaction"));
                }
                Ok(())
            };
            match op {
                Op::Commit => hub.transact(&mut conn, body).unwrap(),
                Op::Rollback => {
                    let outcome = hub.transact::<(), Error>(&mut conn, |tx| {
                        body(tx)?;
                        Err(Error::InTransaction)
                    });
                    assert!(outcome.is_err());
                }
                Op::BodyPanic => {
                    let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| {
                        hub.transact(&mut conn, |tx| -> Result<(), Error> {
                            body(tx)?;
                            panic!("F4 test: body panics after appending");
                        })
                    }));
                    assert!(outcome.is_err());
                }
                Op::PanicAfterCommit => {
                    hub.panic_after_next_commit();
                    let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| {
                        hub.transact(&mut conn, &mut body)
                    }));
                    assert!(outcome.is_err());
                }
                Op::Outside => {
                    let tx = immediate(&mut conn);
                    body(&tx).unwrap();
                    tx.commit().unwrap();
                }
            }
            let expected = match op {
                Op::Commit => committed,
                _ => HashMap::new(),
            };
            watch.expect(&context, &expected);
        }
    }
}

/// Writers on four connections commit through one hub while a watcher
/// grades each wake as it arrives: committed, and never decreasing. The last
/// announcement is the highest seq committed.
#[test]
fn f4_concurrent_writers_never_see_a_decrease() {
    let path = db_path("f4-concurrent");
    let hub = LedgerHub::new();
    let ledger = Ledger::new("alpha");
    ledger.open(&open(&path)).unwrap();
    let wake = hub.wake("alpha");
    let done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            let verify = open(&path);
            let mut last = 0;
            loop {
                let finished = done.load(Ordering::SeqCst);
                if let Some(seq) = wake.wait(Duration::from_millis(20)) {
                    let committed: bool = verify
                        .query_row(
                            "SELECT EXISTS (SELECT 1 FROM cardo_ledger_rows WHERE seq = ?1)",
                            [seq],
                            |row| row.get(0),
                        )
                        .unwrap();
                    assert!(committed, "F4: announced seq {seq} has no committed row");
                    assert!(seq >= last, "F4: announced {seq} after {last}");
                    last = seq;
                } else if finished {
                    return last;
                }
            }
        });
        let writers: Vec<_> = (0..4)
            .map(|writer| {
                let hub = hub.clone();
                let ledger = ledger.clone();
                let path = path.clone();
                scope.spawn(move || {
                    let mut conn = open(&path);
                    for n in 0..50 {
                        hub.transact(&mut conn, |tx| {
                            ledger.append(tx, "event", &identity(writer * 100 + n), &json!({}))
                        })
                        .unwrap();
                    }
                })
            })
            .collect();
        for writer in writers {
            writer.join().unwrap();
        }
        done.store(true, Ordering::SeqCst);
        let last = watcher.join().unwrap();
        let head: i64 = open(&path)
            .query_row("SELECT MAX(seq) FROM cardo_ledger_rows", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(
            last, head,
            "F4: the last announcement is the highest commit"
        );
    });
}

fn must_see(tx: &Transaction<'_>, consumer: &str, at: Cursor) {
    cursors::register(
        tx,
        &Registration {
            consumer: consumer.into(),
            source: "orders".into(),
            filter: json!({}),
            must_see: true,
            start: Start::Earliest,
            on_reset: OnReset::FromFloor,
        },
        |_, _| Ok::<_, Error>(at),
    )
    .unwrap();
}

/// The ledger's delete and prune honour the fence, read in their own
/// transaction: a must-see consumer at seq 5 keeps every row above 5.
#[test]
fn s2_delete_and_prune_stop_at_the_fence() {
    let path = db_path("fence");
    let mut conn = open(&path);
    let ledger = Ledger::new("orders");
    let incarnation = ledger.open(&conn).unwrap();
    let tx = immediate(&mut conn);
    let seqs: Vec<i64> = (0..10)
        .map(|n| {
            ledger
                .append(&tx, "event", &identity(n), &json!({}))
                .unwrap()
        })
        .collect();
    must_see(&tx, "projector", Cursor::new(&incarnation, seqs[4]));
    tx.commit().unwrap();

    let tx = immediate(&mut conn);
    match ledger.delete(&tx, seqs[7]) {
        Err(Error::Fenced { source, seq, fence }) => {
            assert_eq!((source.as_str(), seq, fence), ("orders", seqs[7], seqs[4]));
        }
        other => panic!("a delete above the fence answered {other:?}"),
    }
    assert!(ledger.delete(&tx, seqs[2]).unwrap());
    tx.commit().unwrap();

    let deleted = ledger
        .prune_through(&mut conn, seqs[9], 2, Duration::from_secs(1))
        .unwrap();
    assert_eq!(deleted, 4, "rows 0, 1, 3 and 4 go; 2 was already deleted");
    let source = reader(&ledger, &path);
    assert_eq!(source.floor().unwrap(), seqs[4]);
    let batch = source.read_after(0, &json!({}), 100).unwrap();
    let left: Vec<i64> = batch.rows.iter().map(|row| row.seq).collect();
    assert_eq!(left, seqs[5..].to_vec());
    let fence_database = source.fence_database().expect("S2 names its own file");
    assert_eq!(
        fence_database.canonicalize().unwrap(),
        path.canonicalize().unwrap()
    );
}

/// A replaced ledger answers a new incarnation, and head comes from the one
/// shared sequence, so it never moves back.
#[test]
fn s2_replace_mints_an_incarnation_and_keeps_the_head() {
    let path = db_path("replace");
    let mut conn = open(&path);
    let ledger = Ledger::new("orders");
    let first = ledger.open(&conn).unwrap();
    let tx = immediate(&mut conn);
    let seq = ledger
        .append(&tx, "event", &identity(1), &json!({}))
        .unwrap();
    let second = ledger.replace(&tx).unwrap();
    tx.commit().unwrap();
    assert_ne!(first, second);
    let source = reader(&ledger, &path);
    assert_eq!(source.incarnation().unwrap(), second);
    assert_eq!(source.head().unwrap(), seq);
    assert_eq!(source.floor().unwrap(), 0);
    assert!(
        source
            .read_after(0, &json!({}), 10)
            .unwrap()
            .rows
            .is_empty()
    );
}

/// Before `schema()` is applied, the ledger refuses `schema_behind`, as a
/// write and as a source.
#[test]
fn s2_refuses_schema_behind() {
    let path = db_path("behind");
    let conn = Connection::open(&path).unwrap();
    let ledger = Ledger::new("orders");
    let error = ledger.open(&conn).unwrap_err();
    assert_eq!(error.code(), "schema_behind");
    let source = ledger
        .source({
            let path = path.clone();
            move || Connection::open(&path)
        })
        .unwrap();
    assert_eq!(source.head().unwrap_err().code(), "schema_behind");
    assert_eq!(
        source.read_after(0, &json!({}), 1).unwrap_err().code(),
        "schema_behind"
    );
}

/// A filter the source doesn't define refuses; a never-opened ledger is
/// unavailable rather than inventing an incarnation.
#[test]
fn s2_source_refusals() {
    let path = db_path("refusals");
    let conn = open(&path);
    let ledger = Ledger::new("orders");
    let source = reader(&ledger, &path);
    assert_eq!(
        source.incarnation().unwrap_err().code(),
        "source_unavailable"
    );
    ledger.open(&conn).unwrap();
    for filter in [json!([]), json!({"kind": "a"}), json!({"kinds": "a"})] {
        assert_eq!(
            source.read_after(0, &filter, 1).unwrap_err().code(),
            "invalid_filter",
            "{filter}"
        );
    }
    assert!(Wake::never().wait(Duration::from_millis(1)).is_none());
}

/// A reader connection that fails before its transaction starts, in the schema
/// check, is reopened for the next read like one that fails inside it.
#[test]
fn a_reader_reopens_a_connection_that_fails_the_schema_check() {
    unsafe extern "C" fn interrupt(_: *mut std::ffi::c_void) -> std::ffi::c_int {
        1
    }
    let path = db_path("reopen");
    let conn = open(&path);
    let ledger = Ledger::new("orders");
    ledger.open(&conn).unwrap();
    let opened = std::sync::Arc::new(AtomicUsize::new(0));
    let count = opened.clone();
    let source = ledger
        .source(move || {
            let conn = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            if count.fetch_add(1, Ordering::Relaxed) == 0 {
                // SAFETY: the handle is this live connection, and the callback
                // keeps no state. Every statement on it now fails.
                unsafe {
                    rusqlite::ffi::sqlite3_progress_handler(
                        conn.handle(),
                        1,
                        Some(interrupt),
                        std::ptr::null_mut(),
                    );
                }
            }
            Ok(conn)
        })
        .unwrap();
    source.head().expect_err("the first connection is broken");
    assert_eq!(source.head().unwrap(), 0);
    assert_eq!(opened.load(Ordering::Relaxed), 2);
}
