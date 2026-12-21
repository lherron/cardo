//! B7 (docs/cardo-projections-v1.md §6, §8): a foreign store's missing file
//! and zero-length decoy are refused and never created, a long read is bounded
//! and reported, and a live-looking root is refused under test isolation.

use cardo_store::foreign::{ForeignError, Isolation, OpenOptions, ReadOnlyStore, open_readonly};
use rusqlite::Connection;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// A fresh state root under the temp directory, laid out like HRC's: the real
/// `state.sqlite` beside a 0-byte `hrc.sqlite` decoy.
fn state_root(name: &str) -> PathBuf {
    root_in(&std::env::temp_dir(), name)
}

fn root_in(parent: &Path, name: &str) -> PathBuf {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = parent.join(format!(
        "cardo-foreign-{}-{}-{name}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let conn = Connection::open(dir.join("state.sqlite")).unwrap();
    conn.execute_batch(
        "CREATE TABLE runs (id INTEGER PRIMARY KEY, state TEXT NOT NULL);
         INSERT INTO runs (state) VALUES ('live'), ('done');",
    )
    .unwrap();
    std::fs::File::create(dir.join("hrc.sqlite")).unwrap();
    dir
}

fn entries(dir: &Path) -> BTreeSet<String> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

fn names(list: &[&str]) -> BTreeSet<String> {
    list.iter().map(|name| name.to_string()).collect()
}

fn code<T>(result: Result<T, ForeignError>) -> &'static str {
    match result {
        Ok(_) => "ok",
        Err(error) => error.code(),
    }
}

fn states(store: &mut ReadOnlyStore) -> Result<Vec<String>, ForeignError> {
    store.read(|tx| {
        let mut statement = tx.prepare("SELECT state FROM runs ORDER BY id")?;
        statement.query_map([], |row| row.get(0))?.collect()
    })
}

#[test]
fn a_missing_file_is_refused_and_never_created() {
    let root = state_root("missing");
    let before = entries(&root);
    let result = open_readonly(&root, Path::new("other.sqlite"), OpenOptions::test());

    assert_eq!(
        entries(&root),
        before,
        "the refused open created a file (other.sqlite or the literal other.sqlite?mode=ro)"
    );
    assert_eq!(code(result), "store_missing");
}

#[test]
fn the_zero_length_decoy_is_refused_and_never_created() {
    let root = state_root("decoy");
    let result = open_readonly(&root, Path::new("hrc.sqlite"), OpenOptions::test());

    assert_eq!(
        entries(&root),
        names(&["hrc.sqlite", "state.sqlite"]),
        "the refused open created a file beside the decoy"
    );
    assert_eq!(std::fs::metadata(root.join("hrc.sqlite")).unwrap().len(), 0);
    assert_eq!(code(result), "store_empty");

    // The product names the real store, and it opens.
    let mut store = open_readonly(&root, Path::new("state.sqlite"), OpenOptions::test()).unwrap();
    assert_eq!(states(&mut store).unwrap(), ["live", "done"]);
}

#[test]
fn a_path_out_of_the_state_root_is_refused_before_the_open() {
    let root = state_root("paths");
    let before = entries(&root);
    let absolute = root.join("state.sqlite");
    for relative in [
        absolute.as_path(),
        Path::new("../state.sqlite"),
        Path::new("sub/../state.sqlite"),
        Path::new(""),
        Path::new("."),
    ] {
        let result = open_readonly(&root, relative, OpenOptions::test());
        assert_eq!(
            code(result),
            "foreign_path_invalid",
            "{}",
            relative.display()
        );
    }
    assert_eq!(entries(&root), before);
}

#[test]
fn a_uri_special_character_stays_part_of_the_filename() {
    let root = state_root("uri");
    // `?` cannot appear in a Windows filename; `#` and `%` can.
    let name = if cfg!(windows) {
        "a#b%c.sqlite"
    } else {
        "a?b#c%d.sqlite"
    };
    std::fs::copy(root.join("state.sqlite"), root.join(name)).unwrap();
    let mut store = open_readonly(&root, Path::new(name), OpenOptions::test()).unwrap();
    assert_eq!(states(&mut store).unwrap(), ["live", "done"]);
}

#[test]
fn the_open_is_read_only() {
    let root = state_root("read-only");
    let mut store = open_readonly(&root, Path::new("state.sqlite"), OpenOptions::test()).unwrap();
    let write = store.read(|tx| tx.execute("DELETE FROM runs", []));
    assert_eq!(code(write), "sqlite");
    assert_eq!(states(&mut store).unwrap(), ["live", "done"]);
}

#[test]
fn a_long_statement_is_bounded_and_reported() {
    let root = state_root("long-statement");
    let max_read = Duration::from_millis(50);
    let opts = OpenOptions {
        max_read,
        ..OpenOptions::test()
    };
    let mut store = open_readonly(&root, Path::new("state.sqlite"), opts).unwrap();

    // Unbounded, this runs for seconds.
    let started = Instant::now();
    let result = store.read(|tx| {
        tx.query_row(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100000000)
             SELECT count(*) FROM n",
            [],
            |row| row.get::<_, i64>(0),
        )
    });
    let elapsed = started.elapsed();

    assert!(
        elapsed < max_read + Duration::from_millis(500),
        "SQLite ran {elapsed:?} past a max_read of {max_read:?}"
    );
    assert_eq!(code(result), "read_overrun");
    assert_eq!(store.status().overruns, 1);

    // The handler is per read: the next short read runs and answers.
    assert_eq!(states(&mut store).unwrap(), ["live", "done"]);
    assert_eq!(store.status().reads, 2);
    assert_eq!(store.status().overruns, 1);
}

#[test]
fn a_closure_that_holds_the_read_past_max_read_is_reported() {
    let root = state_root("long-closure");
    let opts = OpenOptions {
        max_read: Duration::from_millis(30),
        ..OpenOptions::test()
    };
    let mut store = open_readonly(&root, Path::new("state.sqlite"), opts).unwrap();

    // Rust between statements can't be preempted; the overrun is still
    // answered, though the closure returned a value.
    let result = store.read(|tx| {
        let count: i64 = tx.query_row("SELECT count(*) FROM runs", [], |row| row.get(0))?;
        std::thread::sleep(Duration::from_millis(100));
        Ok(count)
    });

    assert_eq!(code(result), "read_overrun");
    assert_eq!(store.status().overruns, 1);
}

#[test]
fn a_reader_does_not_wait_on_a_wal_writer() {
    let root = state_root("wal");
    let writer = Connection::open(root.join("state.sqlite")).unwrap();
    writer.pragma_update(None, "journal_mode", "WAL").unwrap();
    writer
        .execute_batch("BEGIN IMMEDIATE; UPDATE runs SET state = 'pending';")
        .unwrap();

    let mut store = open_readonly(&root, Path::new("state.sqlite"), OpenOptions::test()).unwrap();
    assert_eq!(states(&mut store).unwrap(), ["live", "done"]);

    writer.execute_batch("COMMIT").unwrap();
    assert_eq!(states(&mut store).unwrap(), ["pending", "pending"]);
}

#[test]
fn a_live_root_is_refused_under_test_isolation() {
    // The target directory stands in for a live root such as
    // ~/.local/share/cardo/state: a real store, outside the temp directory.
    let live = PathBuf::from(env!("CARGO_TARGET_TMPDIR"));
    std::fs::create_dir_all(&live).unwrap();
    let root = root_in(&live, "live");
    assert!(
        !std::fs::canonicalize(&root)
            .unwrap()
            .starts_with(std::fs::canonicalize(std::env::temp_dir()).unwrap()),
        "setup: the stand-in live root must be outside the temp directory"
    );

    let result = open_readonly(&root, Path::new("state.sqlite"), OpenOptions::test());
    assert_eq!(code(result), "live_root_refused");

    // The same root opens in production, or once it is an allowed fixture.
    let production = OpenOptions {
        isolation: Isolation::Production,
        ..OpenOptions::default()
    };
    let mut store = open_readonly(&root, Path::new("state.sqlite"), production).unwrap();
    assert_eq!(states(&mut store).unwrap(), ["live", "done"]);
    let fixture = OpenOptions {
        fixture_dirs: vec![live.clone()],
        ..OpenOptions::test()
    };
    assert!(open_readonly(&root, Path::new("state.sqlite"), fixture).is_ok());
    drop(store);
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn a_foreign_refusal_keeps_its_code_as_a_store_error() {
    let root = state_root("code");
    let error = open_readonly(&root, Path::new("hrc.sqlite"), OpenOptions::test())
        .err()
        .unwrap();
    let wrapped = cardo_store::Error::from(error);
    assert_eq!(wrapped.code(), "store_empty");
}
