use super::*;
use crate::journal::file::BROKEN_KEPT;
use rusqlite::Connection;
use std::time::Duration;

// Spec §3.2: a store error sets the file aside and the next call
// proceeds on a fresh one; with no file to be had, memory stands in.
#[test]
fn a_store_error_replaces_the_file_and_the_next_call_proceeds() {
    let path = root("replace");
    let mut store = SqliteActionStore::open(&path);
    let now = crate::now_ms();
    let before = put(
        &mut store,
        record("caller:a", now, 0, None),
        ActionStatus::Proposed,
    );
    store.break_for_test();
    let error = store.append(record("caller:a", now, 0, None)).unwrap_err();
    assert_eq!(error.code, "journal_sqlite");
    let after = put(
        &mut store,
        record("caller:a", now, 0, None),
        ActionStatus::Refused,
    );
    assert!(
        store.inspect(&before).unwrap().is_none(),
        "the old file's records are set aside"
    );
    assert!(store.inspect(&after).unwrap().is_some());
    let stats = store.stats();
    assert_eq!(stats.durability, JournalDurability::File);
    let [replacement] = stats.replacements.as_slice() else {
        panic!("one replacement: {:?}", stats.replacements)
    };
    assert_eq!(replacement.journal, "action");
    assert!(replacement.reason.contains("no such table: meta"));
    let aside = PathBuf::from(replacement.set_aside.as_ref().unwrap());
    assert!(
        aside
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("action-journal.broken-")
    );
    let old = Connection::open(&aside).unwrap();
    let count: i64 = old
        .query_row("SELECT COUNT(*) FROM actions", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 1, "the set-aside file stays readable");

    // No file can be created in the directory: the store moves to
    // memory and keeps taking writes. Mode 0555 refuses new files only
    // under Unix permissions, and never to root (a container's usual user).
    #[cfg(unix)]
    {
        let host = path.join("host");
        let mut permissions = fs::metadata(&host).unwrap().permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o555);
        fs::set_permissions(&host, permissions.clone()).unwrap();
        let probe = host.join("probe");
        if fs::write(&probe, b"").is_ok() {
            eprintln!("skipped the memory fallback: this user ignores directory modes");
            fs::remove_file(probe).unwrap();
            crate::remove_scratch_dir(path);
            return;
        }
        store.break_for_test();
        assert!(store.append(record("caller:a", now, 0, None)).is_err());
        let in_memory = put(
            &mut store,
            record("caller:a", now, 0, None),
            ActionStatus::Refused,
        );
        assert!(store.inspect(&in_memory).unwrap().is_some());
        let stats = store.stats();
        assert_eq!(stats.durability, JournalDurability::Memory);
        assert_eq!(stats.cap_bytes, MEMORY_JOURNAL_LIMIT);
        assert_eq!(stats.replacements.len(), 2);
        assert_eq!(stats.replacements[1].set_aside, None);
        std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
        fs::set_permissions(&host, permissions).unwrap();
    }
    crate::remove_scratch_dir(path);
}

// Spec §3.2/§3.7: at start, an unopenable file or one in another format is
// set aside, and a fresh one serves.
#[test]
fn a_corrupt_or_old_format_file_is_set_aside_at_start() {
    let path = root("set-aside-at-start");
    let host = path.join("host");
    fs::create_dir_all(&host).unwrap();
    fs::write(host.join("action-journal.sqlite3"), vec![7u8; 8192]).unwrap();
    let old_events = Connection::open(host.join("host-event-journal.sqlite3")).unwrap();
    old_events
        .execute_batch("CREATE TABLE host_events (sequence INTEGER PRIMARY KEY, event_json TEXT NOT NULL, terminal INTEGER NOT NULL, created_at_ms INTEGER NOT NULL); INSERT INTO host_events VALUES (9, '{}', 1, 0);")
        .unwrap();
    drop(old_events);
    let mut store = SqliteActionStore::open(&path);
    put(
        &mut store,
        record("caller:a", crate::now_ms(), 0, None),
        ActionStatus::Refused,
    );
    assert_eq!(store.next_event_sequence(), 1);
    let stats = store.stats();
    assert_eq!(stats.durability, JournalDurability::File);
    let reasons: Vec<(&str, &str)> = stats
        .replacements
        .iter()
        .map(|r| (r.journal.as_str(), r.reason.as_str()))
        .collect();
    assert_eq!(reasons.len(), 2);
    assert_eq!(reasons[0].0, "action");
    assert!(reasons[0].1.starts_with("open_failed"), "{reasons:?}");
    assert_eq!(reasons[1], ("host_event", "format_v0"));
    let aside = PathBuf::from(stats.replacements[1].set_aside.as_ref().unwrap());
    assert!(
        aside
            .file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with("host-event-journal.v0-")
    );
    let old = Connection::open(&aside).unwrap();
    let kept: i64 = old
        .query_row("SELECT sequence FROM host_events", [], |r| r.get(0))
        .unwrap();
    assert_eq!(kept, 9);
    // Reopening the fresh files finds them current: nothing more is set
    // aside.
    drop(store);
    assert!(
        SqliteActionStore::open(&path)
            .stats()
            .replacements
            .is_empty()
    );
    crate::remove_scratch_dir(path);
}

#[test]
fn only_the_newest_three_broken_files_are_kept() {
    let path = root("broken-kept");
    let mut store = SqliteActionStore::open(&path);
    for _ in 0..5 {
        store.break_for_test();
        assert!(
            store
                .append(record("caller:a", crate::now_ms(), 0, None))
                .is_err()
        );
        std::thread::sleep(Duration::from_millis(2));
    }
    let broken = fs::read_dir(path.join("host"))
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            name.starts_with("action-journal.broken-") && name.ends_with(".sqlite3")
        })
        .count();
    assert_eq!(broken, BROKEN_KEPT);
    assert_eq!(store.stats().replacements.len(), 5);
    crate::remove_scratch_dir(path);
}
