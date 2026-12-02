use super::*;

// Spec §3.2: one live action per correlation; once its record is gone a
// re-presentation is a new proposal.
#[test]
fn a_correlation_lives_exactly_as_long_as_its_record() {
    let path = root("correlation");
    let mut store = SqliteActionStore::open(&path);
    let now = crate::now_ms();
    let first = put(
        &mut store,
        record("caller:a", now, 0, Some(correlation("c1"))),
        ActionStatus::Refused,
    );
    let error = store
        .append(record("caller:a", now, 0, Some(correlation("c1"))))
        .unwrap_err();
    assert_eq!(error.code, "correlation_conflict");
    assert_eq!(
        store.lookup_correlation(&correlation("c1")).unwrap(),
        Some(first.clone())
    );
    // A week after its last change the record retires on the next new
    // action, and its correlation with it.
    store
        .inner
        .get_mut()
        .actions
        .connection
        .execute("UPDATE actions SET updated_at_ms = 0", [])
        .unwrap();
    let second = put(
        &mut store,
        record("caller:a", now, 0, Some(correlation("c1"))),
        ActionStatus::Proposed,
    );
    assert!(store.inspect(&first).unwrap().is_none());
    assert_eq!(
        store.lookup_correlation(&correlation("c1")).unwrap(),
        Some(second)
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn a_correlation_part_over_one_kib_is_refused_before_the_first_append() {
    let path = root("correlation-bound");
    let mut store = SqliteActionStore::open(&path);
    let long = "x".repeat(CORRELATION_PART_LIMIT + 1);
    for c in [
        Correlation {
            conversation: long.clone(),
            turn: None,
            call: "c".into(),
        },
        Correlation {
            conversation: "v".into(),
            turn: Some(long.clone()),
            call: "c".into(),
        },
        Correlation {
            conversation: "v".into(),
            turn: None,
            call: long.clone(),
        },
    ] {
        let error = store
            .append(record("caller:a", crate::now_ms(), 0, Some(c)))
            .unwrap_err();
        assert_eq!(error.code, "invalid_input");
    }
    assert!(store.list_pending().unwrap().is_empty());
    assert!(
        store.stats().replacements.is_empty(),
        "a refusal is not a store error"
    );
    let exact = "x".repeat(CORRELATION_PART_LIMIT);
    put(
        &mut store,
        record("caller:a", crate::now_ms(), 0, Some(correlation(&exact))),
        ActionStatus::Proposed,
    );
    fs::remove_dir_all(path).unwrap();
}

// Spec §3.1: past 90% of the cap a pass takes from the largest holder,
// oldest first, finished before parked; a parked record only after an
// hour unchanged; in-flight never. Nothing is refused.
#[test]
fn pressure_takes_from_the_largest_holder_and_never_from_in_flight() {
    let path = root("pressure");
    let mut store = SqliteActionStore::open(&path);
    let now = crate::now_ms();
    let hour = PARKED_IDLE_MS;
    let mut big_finished = Vec::new();
    for i in 0..40 {
        big_finished.push(put(
            &mut store,
            record("caller:big", now - 3 * hour + i * 1000, 4000, None),
            ActionStatus::Refused,
        ));
    }
    let big_idle_deferred: Vec<_> = (0..2)
        .map(|i| {
            put(
                &mut store,
                record("caller:big", now - 2 * hour + i, 4000, None),
                ActionStatus::Deferred,
            )
        })
        .collect();
    let big_idle_uncertain = put(
        &mut store,
        record("caller:big", now - 2 * hour, 4000, None),
        ActionStatus::OutcomeUncertain,
    );
    let big_busy_deferred = put(
        &mut store,
        record("caller:big", now, 4000, None),
        ActionStatus::Deferred,
    );
    let big_in_flight: Vec<_> = (0..3)
        .map(|_| {
            put(
                &mut store,
                record("caller:big", now - 3 * hour, 4000, None),
                ActionStatus::Proposed,
            )
        })
        .collect();
    let small: Vec<_> = (0..5)
        .map(|i| {
            put(
                &mut store,
                record("caller:small", now - 4 * hour + i, 4000, None),
                ActionStatus::Refused,
            )
        })
        .collect();

    // At the cap, a pass of 50 KB: only the big caller's oldest finished
    // records go.
    let used = store.stats().used_bytes;
    store.shrink_for_test(used, 50 * 1024, HOST_EVENT_RING);
    put(
        &mut store,
        record("caller:small", now, 0, None),
        ActionStatus::Proposed,
    );
    let stats = store.stats();
    let evicted = stats.evictions.pressure as usize;
    assert!((8..40).contains(&evicted), "evicted {evicted}");
    assert_eq!(stats.evictions.finished as usize, evicted);
    assert!(
        big_finished[..evicted]
            .iter()
            .all(|id| store.inspect(id).unwrap().is_none()),
        "oldest first"
    );
    assert_eq!(live(&store, &big_finished[evicted..]), 40 - evicted);
    assert_eq!(
        live(&store, &small),
        5,
        "a small caller is untouched while a larger one exists"
    );
    let big = stats
        .callers
        .iter()
        .find(|c| c.caller == "caller:big")
        .unwrap();
    assert_eq!(big.evicted_under_pressure as usize, evicted);
    assert!(big.last_pressure_eviction_at_ms.is_some());
    assert_eq!(big.actions_last_hour, 47, "evicted records still count");

    // An unbounded pass takes everything evictable from everyone, in
    // turn, and still nothing in flight or parked within the hour.
    store.shrink_for_test(used / 4, u64::MAX / 4, HOST_EVENT_RING);
    let newest = put(
        &mut store,
        record("caller:small", now, 0, None),
        ActionStatus::Proposed,
    );
    assert_eq!(live(&store, &big_finished), 0);
    assert_eq!(live(&store, &small), 0);
    assert_eq!(live(&store, &big_idle_deferred), 0);
    assert!(store.inspect(&big_idle_uncertain).unwrap().is_none());
    assert!(
        store.inspect(&big_busy_deferred).unwrap().is_some(),
        "changed within the hour"
    );
    assert_eq!(
        live(&store, &big_in_flight),
        3,
        "in flight is never evicted"
    );
    assert!(store.inspect(&newest).unwrap().is_some());
    let stats = store.stats();
    assert_eq!(stats.evictions.deferred, 2);
    assert_eq!(stats.evictions.outcome_uncertain, 1);
    assert_eq!((stats.in_flight, stats.parked, stats.finished), (5, 1, 0));
    fs::remove_dir_all(path).unwrap();
}
