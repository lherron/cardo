//! Cursored subscriptions (docs/cardo-subscriptions-v1.md §5) and their
//! guards. Test names and assertion messages use the guard names of §10: F0
//! (a cursored consumer never skips), F1 (a crash between effect and cursor
//! redelivers, and the key stops a repeat) and F3 (a reset is never silent).
//! The kill tests SIGKILL a child process that is this test binary re-run as
//! [`child`], so the crash crosses a real process boundary.
//!
//! The fence race is
//! `cursors::register_against_chunked_delete_at_every_ordering`, and the
//! conformance kit in `ledger` covers scanned ranges. The prune races are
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
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

#[path = "subscribe/fixtures.rs"]
mod fixtures;
use fixtures::*;

/// The child half of the kill tests. A no-op unless run by [`run_child`].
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
    assert!(
        died_by_kill(status),
        "the child died by SIGKILL mid-batch: {status}"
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

#[test]
fn f1_kill_after_perform_redelivers_without_a_second_attempt() {
    let dir = db_dir("f1-after");
    let path = store_path(&dir);
    let target = dir.join("target.sqlite3");
    let (conn, hub) = history(&dir, 3);
    let seqs = existing(&conn, ORDERS, 0);
    let killed = key(&conn, seqs[0]);
    let status = run_child("f1-land-then-die", &dir);
    assert!(
        died_by_kill(status),
        "the child died by SIGKILL after its perform: {status}"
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
    assert!(
        died_by_kill(status),
        "the child died by SIGKILL before its perform: {status}"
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
    assert!(
        died_by_kill(status),
        "the child died by SIGKILL in its reconciler: {status}"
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

/// A forced kill: SIGKILL on Unix; on Windows, TerminateProcess with exit
/// code 1 (`Child::kill`, `taskkill /F`).
fn died_by_kill(status: std::process::ExitStatus) -> bool {
    #[cfg(unix)]
    let killed = std::os::unix::process::ExitStatusExt::signal(&status) == Some(9);
    #[cfg(windows)]
    let killed = status.code() == Some(1);
    killed
}
