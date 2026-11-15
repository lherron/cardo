//! S3 (docs/cardo-subscriptions-v1.md §5) and its guards: F0 (a cursored
//! consumer never skips), F1 (a crash between effect and cursor redelivers,
//! and the key stops a repeat) and F3 (a reset is never silent). The kill legs
//! SIGKILL a child process that is this test binary re-run as [`child`]
//! (a real process boundary; subscriptions v1 §5.1).
//!
//! F0's fence race is `cursors::register_against_chunked_delete_at_every_ordering`
//! and its coverage leg the S1 kit's; F1's race and replacement legs are
//! `idempotency::prune_ledger_keys_*`.

use cardo_store::cursors::{OnReset, Start};
use cardo_store::idempotency::{self, IntentState};
use cardo_store::ledger::{Ledger, LedgerHub, LedgerReader, LedgerRow, LedgerSource, ReadBatch};
use cardo_store::ledger::{SourceError, Wake};
use cardo_store::subscribe::{
    Cursored, CursoredHandle, DbHandler, EffectMode, Evidence, ExternalHandler, HandlerError,
    Intend, Outcome, Position, Reset, ResetReason, Step, StepSpec, SubscribeError,
    SubscriptionClass, SubscriptionState, SubscriptionStatus, next_step, subscribe_db,
    subscribe_external,
};
use cardo_store::{Cursor, Mode, schema};
use rusqlite::{Connection, OpenFlags, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

const ORDERS: &str = "orders";
const OTHER: &str = "other";
const CHILD: &str = "CARDO_SUBSCRIBE_CHILD";
const CHILD_DIR: &str = "CARDO_SUBSCRIBE_DIR";
const DEADLINE: Duration = Duration::from_secs(20);

fn db_dir(name: &str) -> PathBuf {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "cardo-sub-{}-{}-{name}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn store_path(dir: &Path) -> PathBuf {
    dir.join("store.sqlite3")
}

/// The product's file: cardo-store's set and the product's effect tables.
fn open(path: &Path) -> Connection {
    let mut conn = Connection::open(path).unwrap();
    conn.busy_timeout(Duration::from_secs(10)).unwrap();
    conn.pragma_update(None, "journal_mode", "WAL").unwrap();
    schema().migrate(&mut conn, Mode::Apply).unwrap();
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS handled (
             n INTEGER PRIMARY KEY AUTOINCREMENT, consumer TEXT NOT NULL,
             incarnation TEXT NOT NULL, seq INTEGER NOT NULL, payload TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS resets (
             n INTEGER PRIMARY KEY AUTOINCREMENT, consumer TEXT NOT NULL,
             reason TEXT NOT NULL, incarnation TEXT NOT NULL, seq INTEGER NOT NULL);",
    )
    .unwrap();
    conn
}

fn reader(ledger: &str, path: &Path, hub: &LedgerHub) -> Arc<LedgerReader> {
    let path = path.to_owned();
    Arc::new(
        Ledger::new(ledger)
            .source(move || {
                let conn = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
                conn.busy_timeout(Duration::from_secs(10))?;
                Ok(conn)
            })
            .unwrap()
            .announced_by(hub),
    )
}

fn identity(n: i64) -> Map<String, Value> {
    let Value::Object(identity) = json!({"n": n}) else {
        unreachable!()
    };
    identity
}

/// Appends `count` rows to `ledger`, each in its own announced transaction,
/// with a row of the sibling ledger before each, so the ledger's seqs have
/// holes.
fn append(hub: &LedgerHub, conn: &mut Connection, ledger: &str, count: usize) -> Vec<i64> {
    let (ledger, other) = (Ledger::new(ledger), Ledger::new(OTHER));
    (0..count)
        .map(|n| {
            hub.transact(conn, |tx| {
                other.append(tx, "noise", &identity(-1), &json!({}))?;
                ledger.append(tx, "order", &identity(n as i64), &json!({"n": n}))
            })
            .unwrap()
        })
        .collect()
}

/// A burst: `commits` transactions of `rows` orders each, so each wake
/// announces only its commit's highest seq.
fn burst(hub: &LedgerHub, conn: &mut Connection, commits: usize, rows: usize) {
    let (ledger, other) = (Ledger::new(ORDERS), Ledger::new(OTHER));
    for _ in 0..commits {
        hub.transact(conn, |tx| {
            for n in 0..rows {
                other.append(tx, "noise", &identity(-1), &json!({}))?;
                ledger.append(tx, "order", &identity(n as i64), &json!({"n": n}))?;
            }
            Ok::<_, cardo_store::Error>(())
        })
        .unwrap();
    }
}

fn write<T>(conn: &mut Connection, body: impl FnOnce(&Transaction<'_>) -> T) -> T {
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    let value = body(&tx);
    tx.commit().unwrap();
    value
}

fn existing(conn: &Connection, ledger: &str, after: i64) -> Vec<i64> {
    let mut statement = conn
        .prepare("SELECT seq FROM cardo_ledger_rows WHERE ledger = ?1 AND seq > ?2 ORDER BY seq")
        .unwrap();
    statement
        .query_map(params![ledger, after], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn handled(conn: &Connection, consumer: &str) -> Vec<(String, i64)> {
    let mut statement = conn
        .prepare("SELECT incarnation, seq FROM handled WHERE consumer = ?1 ORDER BY n")
        .unwrap();
    statement
        .query_map([consumer], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn handled_seqs(conn: &Connection, consumer: &str) -> Vec<i64> {
    handled(conn, consumer)
        .into_iter()
        .map(|(_, seq)| seq)
        .collect()
}

fn resets(conn: &Connection, consumer: &str) -> Vec<(String, Cursor)> {
    let mut statement = conn
        .prepare("SELECT reason, incarnation, seq FROM resets WHERE consumer = ?1 ORDER BY n")
        .unwrap();
    statement
        .query_map([consumer], |row| {
            Ok((
                row.get(0)?,
                Cursor::new(row.get::<_, String>(1)?, row.get(2)?),
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// The ledger's incarnation in `conn`'s file; empty in a file that doesn't
/// hold the ledger (a consumer whose cursor lives elsewhere).
fn incarnation(conn: &Connection, ledger: &str) -> String {
    conn.query_row(
        "SELECT incarnation FROM cardo_ledgers WHERE ledger = ?1",
        [ledger],
        |row| row.get(0),
    )
    .optional()
    .unwrap()
    .unwrap_or_default()
}

fn head(conn: &Connection) -> i64 {
    conn.query_row(
        "SELECT coalesce((SELECT seq FROM sqlite_sequence WHERE name = 'cardo_ledger_rows'), 0)",
        [],
        |row| row.get(0),
    )
    .unwrap()
}

/// Polls `handle`'s status until `done` holds or `within` passes, and returns
/// the last status either way: the caller asserts on it.
fn wait_for(
    handle: &CursoredHandle,
    within: Duration,
    done: impl Fn(&SubscriptionStatus) -> bool,
) -> SubscriptionStatus {
    let until = Instant::now() + within;
    loop {
        let status = handle.status();
        if done(&status) || Instant::now() >= until {
            return status;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn at_head(path: &Path) -> impl Fn(&SubscriptionStatus) -> bool {
    let path = path.to_owned();
    move |status| {
        let head = head(&open(&path));
        status
            .cursor
            .as_ref()
            .is_some_and(|cursor| cursor.seq >= head)
    }
}

fn spec(consumer: &str) -> Cursored {
    Cursored {
        poll: Duration::from_millis(20),
        reconcile_every: Duration::from_millis(50),
        effect_timeout: Duration::from_secs(5),
        backoff: Duration::from_millis(20),
        backoff_max: Duration::from_millis(200),
        ..Cursored::new(consumer)
    }
}

/// Dies by SIGKILL, as a crash would.
fn sigkill_self() -> ! {
    let _ = Command::new("kill")
        .args(["-KILL", &std::process::id().to_string()])
        .status();
    loop {
        std::thread::sleep(Duration::from_secs(1));
    }
}

/// A DB-only consumer that records every row it handles, and every reset,
/// in the transaction it is given.
struct Recorder {
    consumer: String,
    delay: Duration,
    /// Dies by SIGKILL inside this batch (1-based), after recording it.
    kill_in_batch: Option<usize>,
    /// Fails every batch that contains this seq.
    poison: Option<i64>,
    batches: usize,
}

impl Recorder {
    fn new(consumer: &str) -> Self {
        Self {
            consumer: consumer.into(),
            delay: Duration::ZERO,
            kill_in_batch: None,
            poison: None,
            batches: 0,
        }
    }
}

impl DbHandler for Recorder {
    fn handle(
        &mut self,
        tx: &Transaction<'_>,
        rows: &[LedgerRow],
        _: &str,
    ) -> Result<Vec<Outcome>, HandlerError> {
        self.batches += 1;
        std::thread::sleep(self.delay);
        let incarnation = incarnation(tx, ORDERS);
        let mut outcomes = Vec::new();
        for row in rows {
            if self.poison == Some(row.seq) {
                if outcomes.is_empty() {
                    return Err(HandlerError::new("poison", format!("row {}", row.seq)));
                }
                return Ok(outcomes);
            }
            tx.execute(
                "INSERT INTO handled (consumer, incarnation, seq, payload) VALUES (?1, ?2, ?3, ?4)",
                params![self.consumer, incarnation, row.seq, row.payload.to_string()],
            )?;
            outcomes.push(Outcome::Advance);
        }
        if self.kill_in_batch == Some(self.batches) {
            sigkill_self();
        }
        Ok(outcomes)
    }

    fn reset(&mut self, tx: &Transaction<'_>, reset: &Reset) -> Result<(), HandlerError> {
        tx.execute(
            "INSERT INTO resets (consumer, reason, incarnation, seq) VALUES (?1, ?2, ?3, ?4)",
            params![
                self.consumer,
                reset.reason.as_str(),
                reset.from.incarnation,
                reset.from.seq
            ],
        )?;
        Ok(())
    }
}

/// The external target: it dedupes on the key and counts every perform
/// attempt that reaches it, per key.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Answer {
    /// Writes the effect and answers `Landed`.
    Land,
    /// Writes the effect, then the process dies before it settles.
    LandThenDie,
    /// The process dies before the perform reaches the target.
    DieBefore,
    /// Writes the effect and answers `Unknown`.
    LandUnknown,
    /// Writes nothing and answers `Unknown`.
    LoseUnknown,
}

#[derive(Serialize, Deserialize)]
struct Mail {
    key: String,
    seq: i64,
}

struct Target {
    path: PathBuf,
    /// The answer for each perform this process makes, in order; `Land`
    /// once the script runs out.
    script: Vec<Answer>,
    performs: usize,
}

fn target(path: &Path) -> Connection {
    let conn = Connection::open(path).unwrap();
    conn.busy_timeout(Duration::from_secs(10)).unwrap();
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS attempts (key TEXT PRIMARY KEY, n INTEGER NOT NULL);
         CREATE TABLE IF NOT EXISTS effects (key TEXT PRIMARY KEY, n INTEGER NOT NULL);",
    )
    .unwrap();
    conn
}

fn attempts(path: &Path, key: &str) -> i64 {
    target(path)
        .query_row("SELECT n FROM attempts WHERE key = ?1", [key], |row| {
            row.get(0)
        })
        .optional()
        .unwrap()
        .unwrap_or(0)
}

fn effects(path: &Path, key: &str) -> i64 {
    target(path)
        .query_row("SELECT n FROM effects WHERE key = ?1", [key], |row| {
            row.get(0)
        })
        .optional()
        .unwrap()
        .unwrap_or(0)
}

impl Target {
    fn new(path: &Path, script: Vec<Answer>) -> Self {
        Self {
            path: path.to_owned(),
            script,
            performs: 0,
        }
    }

    fn land(&self, key: &str) {
        target(&self.path)
            .execute(
                "INSERT INTO effects (key, n) VALUES (?1, 1) ON CONFLICT (key) DO NOTHING",
                [key],
            )
            .unwrap();
    }
}

impl ExternalHandler for Target {
    type Intent = Mail;

    fn intend(
        &mut self,
        _tx: &Transaction<'_>,
        row: &LedgerRow,
        at: &Cursor,
    ) -> Result<Intend<Mail>, HandlerError> {
        let key = format!("{}:{}", at.incarnation, at.seq);
        Ok(Intend::Effect {
            correlation: json!({"seq": row.seq}),
            intent: Mail {
                key: key.clone(),
                seq: row.seq,
            },
            key,
        })
    }

    fn perform(&mut self, intent: &Mail, _deadline: Instant) -> Evidence {
        let answer = self
            .script
            .get(self.performs)
            .copied()
            .unwrap_or(Answer::Land);
        self.performs += 1;
        if answer == Answer::DieBefore {
            sigkill_self();
        }
        target(&self.path)
            .execute(
                "INSERT INTO attempts (key, n) VALUES (?1, 1)
                 ON CONFLICT (key) DO UPDATE SET n = n + 1",
                [&intent.key],
            )
            .unwrap();
        match answer {
            Answer::Land => {
                self.land(&intent.key);
                Evidence::Landed(json!({"seq": intent.seq}))
            }
            Answer::LandThenDie => {
                self.land(&intent.key);
                sigkill_self();
            }
            Answer::LandUnknown => {
                self.land(&intent.key);
                Evidence::Unknown("the target timed out".into())
            }
            Answer::LoseUnknown => Evidence::Unknown("the target timed out".into()),
            Answer::DieBefore => unreachable!(),
        }
    }

    fn evidence(&mut self, intent: &Mail, _deadline: Instant) -> Evidence {
        if effects(&self.path, &intent.key) > 0 {
            Evidence::Landed(json!({"seq": intent.seq}))
        } else {
            Evidence::NotWritten
        }
    }

    fn expired(
        &mut self,
        _tx: &Transaction<'_>,
        _intent: &Mail,
        _reason: &str,
    ) -> Result<(), HandlerError> {
        Ok(())
    }

    fn reset(&mut self, _tx: &Transaction<'_>, _reset: &Reset) -> Result<(), HandlerError> {
        Ok(())
    }
}

/// Runs this binary's [`child`] with `role` over `dir` and waits for it to
/// die. Returns its exit status.
fn run_child(role: &str, dir: &Path) -> std::process::ExitStatus {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child", "--nocapture", "--test-threads", "1"])
        .env(CHILD, role)
        .env(CHILD_DIR, dir)
        .spawn()
        .unwrap();
    let until = Instant::now() + DEADLINE;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if Instant::now() >= until {
            let _ = child.kill();
            return child.wait().unwrap();
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The child half of the kill legs. A no-op unless run by [`run_child`].
#[test]
fn child() {
    let (Ok(role), Ok(dir)) = (std::env::var(CHILD), std::env::var(CHILD_DIR)) else {
        return;
    };
    let dir = PathBuf::from(dir);
    let path = store_path(&dir);
    let hub = LedgerHub::new();
    let source = reader(ORDERS, &path, &hub);
    let handle = match role.as_str() {
        "f0-kill" => subscribe_db(
            source,
            open(&path),
            Cursored {
                batch: 10,
                ..spec("projector")
            },
            Recorder {
                kill_in_batch: Some(3),
                ..Recorder::new("projector")
            },
            None,
        ),
        "f1-land-then-die" => external(&dir, source, vec![Answer::LandThenDie]),
        "f1-die-before" => external(&dir, source, vec![Answer::DieBefore]),
        "f1-reconciler-dies" => {
            external(&dir, source, vec![Answer::LoseUnknown, Answer::DieBefore])
        }
        other => panic!("unknown child role {other}"),
    }
    .unwrap();
    // The kill comes from inside the driver; this only bounds a child whose
    // kill point never came.
    std::thread::sleep(DEADLINE);
    drop(handle);
}

fn external(
    dir: &Path,
    source: Arc<LedgerReader>,
    script: Vec<Answer>,
) -> Result<CursoredHandle, SubscribeError> {
    subscribe_external(
        source,
        open(&store_path(dir)),
        spec("injector"),
        Target::new(&dir.join("target.sqlite3"), script),
        None,
    )
}

/// A store with `count` orders (with holes, an interior delete and a
/// compaction) and its hub.
fn history(dir: &Path, count: usize) -> (Connection, LedgerHub) {
    let mut conn = open(&store_path(dir));
    let hub = LedgerHub::new();
    let seqs = append(&hub, &mut conn, ORDERS, count);
    let orders = Ledger::new(ORDERS);
    write(&mut conn, |tx| {
        if count > 4 {
            assert!(orders.delete(tx, seqs[2]).unwrap());
            assert!(orders.compact(tx, seqs[4], &json!("compacted")).unwrap());
        }
    });
    (conn, hub)
}

#[test]
fn f0_never_skips_across_a_burst_a_stop_and_a_restart() {
    let dir = db_dir("f0-burst");
    let path = store_path(&dir);
    let (mut conn, hub) = history(&dir, 30);
    let start = Cursored {
        batch: 20,
        ..spec("projector")
    };
    let slow = || Recorder {
        delay: Duration::from_millis(5),
        ..Recorder::new("projector")
    };
    let handle = subscribe_db(
        reader(ORDERS, &path, &hub),
        open(&path),
        start.clone(),
        slow(),
        None,
    )
    .unwrap();
    wait_for(&handle, DEADLINE, at_head(&path));
    // A burst of ten batches against the slow handler, then a stop mid-way
    // through the next one and a restart on a new connection.
    burst(&hub, &mut conn, 10, 20);
    std::thread::sleep(Duration::from_millis(30));
    handle.stop();
    append(&hub, &mut conn, ORDERS, 50);
    let handle = subscribe_db(
        reader(ORDERS, &path, &hub),
        open(&path),
        start,
        slow(),
        None,
    )
    .unwrap();
    append(&hub, &mut conn, ORDERS, 50);
    wait_for(&handle, DEADLINE, at_head(&path));
    let expected = existing(&conn, ORDERS, 0);
    assert_eq!(
        handled_seqs(&conn, "projector"),
        expected,
        "F0 burst: the recorded seqs are every existing row after the start cursor, in order, each once"
    );
    let status = wait_for(&handle, DEADLINE, |status| {
        status.state == SubscriptionState::Waiting
    });
    assert_eq!(status.state, SubscriptionState::Waiting);
    assert!(!status.catching_up);
    assert_eq!(status.resets.count, 0);
}

#[test]
fn f0_a_sigkilled_child_mid_batch_is_redelivered_exactly_once() {
    let dir = db_dir("f0-kill");
    let path = store_path(&dir);
    let (conn, hub) = history(&dir, 60);
    let status = run_child("f0-kill", &dir);
    assert_eq!(
        status.signal(),
        Some(9),
        "the child died by SIGKILL mid-batch"
    );
    // Two batches committed before the kill; the third rolled back with it.
    assert_eq!(handled_seqs(&conn, "projector").len(), 20);
    let handle = subscribe_db(
        reader(ORDERS, &path, &hub),
        open(&path),
        Cursored {
            batch: 10,
            ..spec("projector")
        },
        Recorder::new("projector"),
        None,
    )
    .unwrap();
    wait_for(&handle, DEADLINE, at_head(&path));
    assert_eq!(
        handled_seqs(&conn, "projector"),
        existing(&conn, ORDERS, 0),
        "F0 kill: across the SIGKILL and restart, every existing row is recorded in order, each once"
    );
}

#[test]
fn f0_a_prune_leaves_a_behind_must_see_consumers_rows() {
    let dir = db_dir("f0-prune");
    let path = store_path(&dir);
    let (mut conn, hub) = history(&dir, 20);
    let must_see = Cursored {
        must_see: true,
        ..spec("follower")
    };
    let handle = subscribe_db(
        reader(ORDERS, &path, &hub),
        open(&path),
        must_see.clone(),
        Recorder::new("follower"),
        None,
    )
    .unwrap();
    let behind = wait_for(&handle, DEADLINE, at_head(&path)).cursor.unwrap();
    assert!(
        handle.stop().holds_fence,
        "the only must-see consumer holds the fence"
    );
    // Dormant and behind: the prune stops at its cursor.
    append(&hub, &mut conn, ORDERS, 20);
    let unconsumed = existing(&conn, ORDERS, behind.seq);
    let top = head(&conn);
    Ledger::new(ORDERS)
        .prune_through(&mut conn, top, 5, Duration::from_secs(1))
        .unwrap();
    assert_eq!(
        existing(&conn, ORDERS, behind.seq),
        unconsumed,
        "F0 prune: a prune leaves a behind must-see consumer's unconsumed rows in place"
    );
    let handle = subscribe_db(
        reader(ORDERS, &path, &hub),
        open(&path),
        must_see,
        Recorder::new("follower"),
        None,
    )
    .unwrap();
    let status = wait_for(&handle, DEADLINE, at_head(&path));
    assert_eq!(status.resets.count, 0);
    let mut recorded = handled_seqs(&conn, "follower");
    assert_eq!(
        recorded.split_off(recorded.len() - unconsumed.len()),
        unconsumed
    );
}

#[test]
fn a_must_see_subscription_refuses_a_store_that_is_not_the_fence_database() {
    let dir = db_dir("cross");
    let path = store_path(&dir);
    let (_conn, hub) = history(&dir, 3);
    let other = open(&dir.join("other.sqlite3"));
    let refused = subscribe_db(
        reader(ORDERS, &path, &hub),
        other,
        Cursored {
            must_see: true,
            ..spec("shadow")
        },
        Recorder::new("shadow"),
        None,
    )
    .err()
    .unwrap();
    assert_eq!(refused.code(), "must_see_cross_database");
    // Without must_see the cursor may live in another file.
    let other_path = dir.join("other.sqlite3");
    let handle = subscribe_db(
        reader(ORDERS, &path, &hub),
        open(&other_path),
        spec("shadow"),
        Recorder::new("shadow"),
        None,
    )
    .unwrap();
    wait_for(&handle, DEADLINE, at_head(&path));
    assert_eq!(
        handled_seqs(&open(&other_path), "shadow"),
        existing(&open(&path), ORDERS, 0)
    );
}

#[test]
fn f3_replace_resets_from_floor_with_incarnation_changed() {
    let dir = db_dir("f3-replace");
    let path = store_path(&dir);
    let (mut conn, hub) = history(&dir, 10);
    let handle = subscribe_db(
        reader(ORDERS, &path, &hub),
        open(&path),
        spec("projector"),
        Recorder::new("projector"),
        None,
    )
    .unwrap();
    let before = wait_for(&handle, DEADLINE, at_head(&path)).cursor.unwrap();
    let old = handled(&conn, "projector").len();
    let replaced = hub
        .transact(&mut conn, |tx| Ledger::new(ORDERS).replace(tx))
        .unwrap();
    let fresh = append(&hub, &mut conn, ORDERS, 5);
    let status = wait_for(&handle, Duration::from_secs(3), |status| {
        status.resets.count > 0
    });
    assert_eq!(
        (
            resets(&conn, "projector"),
            status.resets.count,
            status.resets.last_reason
        ),
        (
            vec![(
                "incarnation_changed".into(),
                Cursor::new(replaced.clone(), 0)
            )],
            1,
            Some(ResetReason::IncarnationChanged)
        ),
        "F3 replace: the handler is told incarnation_changed and status counts the reset"
    );
    wait_for(&handle, DEADLINE, at_head(&path));
    let after: Vec<_> = handled(&conn, "projector").split_off(old);
    assert_eq!(
        after,
        fresh
            .iter()
            .map(|seq| (replaced.clone(), *seq))
            .collect::<Vec<_>>(),
        "F3 replace: after the reset only the new ledger's rows are delivered"
    );
    assert_ne!(before.incarnation, replaced);
    // next_step itself, from the old position.
    let step = next_step(
        &*reader(ORDERS, &path, &hub),
        Some(&Position {
            cursor: before,
            filter: json!({}),
        }),
        &StepSpec {
            filter: json!({}),
            start: Start::Earliest,
            on_reset: OnReset::FromFloor,
            limit: 10,
        },
    )
    .unwrap();
    assert_eq!(
        step,
        Step::Reset {
            reason: ResetReason::IncarnationChanged,
            from: Cursor::new(replaced, 0)
        },
        "F3 replace: next_step resets an old incarnation's position"
    );
}

#[test]
fn f3_a_prune_past_a_consumer_that_is_not_must_see_resets_below_floor() {
    let dir = db_dir("f3-floor");
    let path = store_path(&dir);
    let (mut conn, hub) = history(&dir, 10);
    let handle = subscribe_db(
        reader(ORDERS, &path, &hub),
        open(&path),
        spec("shadow"),
        Recorder::new("shadow"),
        None,
    )
    .unwrap();
    wait_for(&handle, DEADLINE, at_head(&path));
    handle.stop();
    let old = handled(&conn, "shadow").len();
    append(&hub, &mut conn, ORDERS, 10);
    let top = head(&conn);
    Ledger::new(ORDERS)
        .prune_through(&mut conn, top - 6, 4, Duration::from_secs(1))
        .unwrap();
    let floor: i64 = conn
        .query_row(
            "SELECT floor FROM cardo_ledgers WHERE ledger = ?1",
            [ORDERS],
            |row| row.get(0),
        )
        .unwrap();
    let handle = subscribe_db(
        reader(ORDERS, &path, &hub),
        open(&path),
        spec("shadow"),
        Recorder::new("shadow"),
        None,
    )
    .unwrap();
    let status = wait_for(&handle, DEADLINE, at_head(&path));
    let inc = incarnation(&conn, ORDERS);
    assert_eq!(
        (resets(&conn, "shadow"), status.resets.last_reason),
        (
            vec![("below_floor".into(), Cursor::new(inc, floor))],
            Some(ResetReason::BelowFloor)
        ),
        "F3 below_floor: the handler is told below_floor and status counts the reset"
    );
    assert_eq!(
        handled_seqs(&conn, "shadow").split_off(old),
        existing(&conn, ORDERS, floor),
        "F3 below_floor: the restart delivers the rows after the floor and none from the old position"
    );
}

#[test]
fn f3_fail_stops_the_driver_with_reset_required() {
    let dir = db_dir("f3-fail");
    let path = store_path(&dir);
    let (mut conn, hub) = history(&dir, 5);
    let failing = Cursored {
        on_reset: OnReset::Fail,
        ..spec("strict")
    };
    let handle = subscribe_db(
        reader(ORDERS, &path, &hub),
        open(&path),
        failing.clone(),
        Recorder::new("strict"),
        None,
    )
    .unwrap();
    wait_for(&handle, DEADLINE, at_head(&path));
    let old = handled(&conn, "strict");
    hub.transact(&mut conn, |tx| Ledger::new(ORDERS).replace(tx))
        .unwrap();
    append(&hub, &mut conn, ORDERS, 3);
    let status = wait_for(&handle, Duration::from_secs(3), |status| {
        status.state == SubscriptionState::Failed
    });
    let failure = status
        .failure
        .clone()
        .map(|failed| (failed.code, failed.reason));
    assert_eq!(
        (status.state, failure),
        (
            SubscriptionState::Failed,
            Some((
                "reset_required".into(),
                Some(ResetReason::IncarnationChanged)
            ))
        ),
        "F3 fail: on_reset fail stops the driver with reset_required"
    );
    assert_eq!(
        handled(&conn, "strict"),
        old,
        "F3 fail: nothing is delivered past it"
    );
    assert!(resets(&conn, "strict").is_empty());
    // A restart fails the same way at start, before any row.
    handle.stop();
    let handle = subscribe_db(
        reader(ORDERS, &path, &hub),
        open(&path),
        failing,
        Recorder::new("strict"),
        None,
    )
    .unwrap();
    let status = wait_for(&handle, Duration::from_secs(3), |status| {
        status.state == SubscriptionState::Failed
    });
    assert_eq!(
        status.last_error.map(|error| error.code),
        Some("reset_required".into())
    );
    assert_eq!(handled(&conn, "strict"), old);
}

#[test]
fn next_step_checks_the_floor_the_head_and_the_filter() {
    let dir = db_dir("step");
    let path = store_path(&dir);
    let (mut conn, hub) = history(&dir, 10);
    let source = reader(ORDERS, &path, &hub);
    let inc = incarnation(&conn, ORDERS);
    let at = |seq: i64, filter: Value| Position {
        cursor: Cursor::new(inc.clone(), seq),
        filter,
    };
    let rule = StepSpec {
        filter: json!({}),
        start: Start::Earliest,
        on_reset: OnReset::FromHead,
        limit: 3,
    };
    // Coverage: a limit below the matching rows returns a prefix and a
    // through at its last row.
    let rows = existing(&conn, ORDERS, 0);
    let Step::Rows { rows: got, through } =
        next_step(&*source, Some(&at(0, json!({}))), &rule).unwrap()
    else {
        panic!("rows expected")
    };
    assert_eq!(got.iter().map(|row| row.seq).collect::<Vec<_>>(), rows[..3]);
    assert_eq!(through, Cursor::new(inc.clone(), rows[2]));
    // No position: from the start.
    assert!(matches!(
        next_step(&*source, None, &rule).unwrap(),
        Step::Rows { .. }
    ));
    let head = head(&conn);
    assert_eq!(
        next_step(&*source, Some(&at(head, json!({}))), &rule).unwrap(),
        Step::Idle {
            through: Cursor::new(inc.clone(), head)
        }
    );
    assert_eq!(
        next_step(&*source, Some(&at(head + 5, json!({}))), &rule).unwrap(),
        Step::Reset {
            reason: ResetReason::AheadOfHead,
            from: Cursor::new(inc.clone(), head)
        }
    );
    assert_eq!(
        next_step(&*source, Some(&at(0, json!({"kinds": ["other"]}))), &rule).unwrap(),
        Step::Reset {
            reason: ResetReason::FilterChanged,
            from: Cursor::new(inc.clone(), head)
        }
    );
    Ledger::new(ORDERS)
        .prune_through(&mut conn, rows[5], 10, Duration::from_secs(1))
        .unwrap();
    assert_eq!(
        next_step(
            &*source,
            Some(&at(rows[1], json!({}))),
            &StepSpec {
                on_reset: OnReset::Fail,
                ..rule
            }
        )
        .unwrap(),
        Step::Fail {
            reason: ResetReason::BelowFloor
        }
    );
}

#[test]
fn status_reports_catch_up_and_the_driver_never_gates_its_caller() {
    struct Slow(Arc<LedgerReader>);
    impl LedgerSource for Slow {
        fn source(&self) -> &str {
            self.0.source()
        }
        fn incarnation(&self) -> Result<String, SourceError> {
            std::thread::sleep(Duration::from_millis(300));
            self.0.incarnation()
        }
        fn head(&self) -> Result<i64, SourceError> {
            self.0.head()
        }
        fn floor(&self) -> Result<i64, SourceError> {
            self.0.floor()
        }
        fn read_after(
            &self,
            after: i64,
            filter: &Value,
            limit: usize,
        ) -> Result<ReadBatch, SourceError> {
            self.0.read_after(after, filter, limit)
        }
        fn wake(&self) -> Wake {
            self.0.wake()
        }
        fn fence_database(&self) -> Option<PathBuf> {
            self.0.fence_database()
        }
    }
    let dir = db_dir("status");
    let path = store_path(&dir);
    let (conn, hub) = history(&dir, 40);
    let started = Instant::now();
    let handle = subscribe_db(
        Arc::new(Slow(reader(ORDERS, &path, &hub))),
        open(&path),
        Cursored {
            batch: 5,
            ..spec("projector")
        },
        Recorder {
            delay: Duration::from_millis(10),
            ..Recorder::new("projector")
        },
        None,
    )
    .unwrap();
    assert!(
        started.elapsed() < Duration::from_millis(150),
        "C7: subscribe returns before the start transaction and catch-up"
    );
    let catching = wait_for(&handle, DEADLINE, |status| status.catch_up_target.is_some());
    assert!(catching.catching_up);
    assert_eq!(catching.state, SubscriptionState::CatchingUp);
    assert_eq!(catching.catch_up_target.as_ref().unwrap().seq, head(&conn));
    assert_eq!(
        (catching.class, catching.mode, catching.must_see),
        (SubscriptionClass::Cursored, EffectMode::Db, false)
    );
    let caught = wait_for(&handle, DEADLINE, |status| !status.catching_up);
    assert!(caught.cursor.unwrap().seq >= head(&conn));
    let waiting = wait_for(&handle, DEADLINE, |status| {
        status.state == SubscriptionState::Waiting
    });
    assert_eq!(waiting.behind, Some(0));
    assert_eq!(handle.stop().state, SubscriptionState::Stopped);
}

#[test]
fn a_poison_row_blocks_until_skip_through() {
    let dir = db_dir("poison");
    let path = store_path(&dir);
    let (conn, hub) = history(&dir, 10);
    let rows = existing(&conn, ORDERS, 0);
    let poison = rows[5];
    let handle = subscribe_db(
        reader(ORDERS, &path, &hub),
        open(&path),
        spec("projector"),
        Recorder {
            poison: Some(poison),
            ..Recorder::new("projector")
        },
        None,
    )
    .unwrap();
    let blocked = wait_for(&handle, DEADLINE, |status| status.retries >= 2);
    assert_eq!(
        blocked.last_error.map(|error| error.code),
        Some("poison".into())
    );
    assert_eq!(handled_seqs(&conn, "projector"), rows[..5]);
    assert_eq!(
        handle.skip_through(poison, "operator skipped").unwrap(),
        vec![poison]
    );
    let status = wait_for(&handle, DEADLINE, at_head(&path));
    assert_eq!(status.uncertain.reported, 1);
    assert_eq!(status.last_skip.unwrap().seqs, vec![poison]);
    let mut expected = rows.clone();
    expected.remove(5);
    assert_eq!(handled_seqs(&conn, "projector"), expected);
}

fn key(conn: &Connection, seq: i64) -> String {
    format!("{}:{}", incarnation(conn, ORDERS), seq)
}

fn external_in_process(dir: &Path, hub: &LedgerHub, script: Vec<Answer>) -> CursoredHandle {
    external(dir, reader(ORDERS, &store_path(dir), hub), script).unwrap()
}

fn intent_state(conn: &Connection, key: &str) -> Option<IntentState> {
    idempotency::get(conn, "injector", key)
        .unwrap()
        .map(|row| row.state)
}

#[test]
fn f1_kill_after_perform_redelivers_without_a_second_attempt() {
    let dir = db_dir("f1-after");
    let path = store_path(&dir);
    let target = dir.join("target.sqlite3");
    let (conn, hub) = history(&dir, 3);
    let seqs = existing(&conn, ORDERS, 0);
    let killed = key(&conn, seqs[0]);
    let status = run_child("f1-land-then-die", &dir);
    assert_eq!(
        status.signal(),
        Some(9),
        "the child died by SIGKILL after its perform"
    );
    assert_eq!(effects(&target, &killed), 1);
    let handle = external_in_process(&dir, &hub, vec![]);
    wait_for(&handle, DEADLINE, at_head(&path));
    assert_eq!(
        attempts(&target, &killed),
        1,
        "F1 first run: after the restart the target saw exactly one perform attempt for the key"
    );
    for seq in &seqs {
        assert_eq!(effects(&target, &key(&conn, *seq)), 1);
        assert_eq!(
            intent_state(&conn, &key(&conn, *seq)),
            Some(IntentState::Done)
        );
    }
}

#[test]
fn f1_kill_before_perform_performs_once() {
    let dir = db_dir("f1-before");
    let path = store_path(&dir);
    let target = dir.join("target.sqlite3");
    let (conn, hub) = history(&dir, 3);
    let killed = key(&conn, existing(&conn, ORDERS, 0)[0]);
    let status = run_child("f1-die-before", &dir);
    assert_eq!(
        status.signal(),
        Some(9),
        "the child died by SIGKILL before its perform"
    );
    assert_eq!(intent_state(&conn, &killed), Some(IntentState::InFlight));
    assert_eq!(attempts(&target, &killed), 0);
    let handle = external_in_process(&dir, &hub, vec![]);
    wait_for(&handle, DEADLINE, at_head(&path));
    assert_eq!(
        (attempts(&target, &killed), effects(&target, &killed)),
        (1, 1),
        "F1 second run: evidence answers not written, and the effect happens exactly once"
    );
    assert_eq!(intent_state(&conn, &killed), Some(IntentState::Done));
}

#[test]
fn f1_unknown_settles_uncertain_and_the_reconciler_finds_it_landed() {
    let dir = db_dir("f1-unknown");
    let path = store_path(&dir);
    let target = dir.join("target.sqlite3");
    let (conn, hub) = history(&dir, 3);
    let unsure = key(&conn, existing(&conn, ORDERS, 0)[0]);
    let handle = external_in_process(&dir, &hub, vec![Answer::LandUnknown]);
    wait_for(&handle, DEADLINE, at_head(&path));
    let status = wait_for(&handle, DEADLINE, |status| {
        intent_state(&conn, &unsure) == Some(IntentState::Done) && status.uncertain.open == 0
    });
    assert_eq!(
        (
            intent_state(&conn, &unsure),
            attempts(&target, &unsure),
            effects(&target, &unsure)
        ),
        (Some(IntentState::Done), 1, 1),
        "F1 third run: the uncertain row is found landed and no second attempt is made"
    );
    assert_eq!(status.uncertain.open, 0);
    assert_eq!(status.uncertain.redone, 0);
}

#[test]
fn f1_reconciler_killed_between_rearm_and_perform_performs_at_most_once_more() {
    let dir = db_dir("f1-rearm");
    let target = dir.join("target.sqlite3");
    // One row, so the second perform is the reconciler's.
    let (conn, hub) = history(&dir, 1);
    let lost = key(&conn, existing(&conn, ORDERS, 0)[0]);
    let status = run_child("f1-reconciler-dies", &dir);
    assert_eq!(
        status.signal(),
        Some(9),
        "the child died by SIGKILL in its reconciler"
    );
    let before = attempts(&target, &lost);
    assert_eq!((before, effects(&target, &lost)), (1, 0));
    let handle = external_in_process(&dir, &hub, vec![]);
    wait_for(&handle, DEADLINE, |_| {
        intent_state(&conn, &lost) == Some(IntentState::Done)
    });
    assert_eq!(
        (
            effects(&target, &lost),
            attempts(&target, &lost) - before <= 1
        ),
        (1, true),
        "F1 fourth run: the next pass finds the row in flight and performs at most once more"
    );
    assert_eq!(handle.stop().uncertain.redone, 1);
}
