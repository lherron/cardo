use cardo_store::{LEDGER_TABLE, MigrateError, Migration, Migrations, Mode, Report, Step};
use rusqlite::{Connection, OpenFlags};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

const V3: [Migration; 3] = [
    Migration {
        version: 1,
        name: "seats",
        step: Step::Sql("CREATE TABLE seats (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"),
    },
    Migration {
        version: 2,
        name: "seat_kind",
        step: Step::Sql("ALTER TABLE seats ADD COLUMN kind TEXT"),
    },
    Migration {
        version: 3,
        name: "events",
        step: Step::Sql("CREATE TABLE events (seq INTEGER PRIMARY KEY, seat INTEGER)"),
    },
];
const V2: [Migration; 2] = [V3[0], V3[1]];
const V1: [Migration; 1] = [V3[0]];

const PRODUCT_V3: Migrations = Migrations::new("product", &V3);
const PRODUCT_V2: Migrations = Migrations::new("product", &V2);
const PRODUCT_V1: Migrations = Migrations::new("product", &V1);

const BROKEN: [Migration; 3] = [
    V3[0],
    V3[1],
    Migration {
        version: 3,
        name: "events",
        step: Step::Sql("CREATE TABLE events (seq INTEGER PRIMARY KEY, seat INTEGER) nonsense"),
    },
];

const PARENT_CHILD: Migration = Migration {
    version: 1,
    name: "parent_child",
    step: Step::Sql(
        "CREATE TABLE parent (id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE child (
             id INTEGER PRIMARY KEY,
             parent INTEGER NOT NULL REFERENCES parent(id) ON DELETE CASCADE
         );
         INSERT INTO parent (id, name) VALUES (1, 'a'), (2, NULL);
         INSERT INTO child (id, parent) VALUES (10, 1), (11, 2);",
    ),
};

/// Rebuilds `parent` with a NOT NULL name and a new column. With foreign keys
/// on, `DROP TABLE parent` would cascade and delete every child row.
const REBUILD: [Migration; 2] = [
    PARENT_CHILD,
    Migration {
        version: 2,
        name: "parent_rebuild",
        step: Step::Rebuild {
            table: "parent",
            sql: "CREATE TABLE parent_new (
                      id INTEGER PRIMARY KEY,
                      name TEXT NOT NULL DEFAULT '',
                      created_ms INTEGER NOT NULL DEFAULT 0
                  );
                  INSERT INTO parent_new (id, name) SELECT id, coalesce(name, '') FROM parent;
                  DROP TABLE parent;
                  ALTER TABLE parent_new RENAME TO parent;",
        },
    },
];

/// A rebuild that loses parent 2 and leaves child 11 dangling.
const DANGLING: [Migration; 2] = [
    PARENT_CHILD,
    Migration {
        version: 2,
        name: "parent_rebuild",
        step: Step::Rebuild {
            table: "parent",
            sql: "CREATE TABLE parent_new (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
                  INSERT INTO parent_new (id, name) SELECT id, name FROM parent WHERE id = 1;
                  DROP TABLE parent;
                  ALTER TABLE parent_new RENAME TO parent;",
        },
    },
];

fn db_path(name: &str) -> PathBuf {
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

fn read_only(path: &PathBuf) -> Connection {
    Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
}

fn ledger(conn: &Connection) -> Vec<(String, u32, String)> {
    let mut statement = conn
        .prepare(&format!(
            "SELECT component, version, name FROM {LEDGER_TABLE} ORDER BY component, version"
        ))
        .unwrap();
    statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn schema(conn: &Connection) -> Vec<(String, Option<String>)> {
    let mut statement = conn
        .prepare("SELECT name, sql FROM sqlite_master ORDER BY name")
        .unwrap();
    statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn foreign_keys(conn: &Connection) -> bool {
    conn.pragma_query_value(None, "foreign_keys", |row| row.get(0))
        .unwrap()
}

fn entry(component: &str, version: u32, name: &str) -> (String, u32, String) {
    (component.into(), version, name.into())
}

#[test]
fn apply_lands_every_migration_in_the_ledger_and_a_failed_batch_lands_none() {
    let path = db_path("apply");
    let mut conn = Connection::open(&path).unwrap();

    let report = PRODUCT_V3.migrate(&mut conn, Mode::Apply);
    assert_eq!(
        report.map_err(|error| error.to_string()),
        Ok(Report {
            applied_now: vec![1, 2, 3],
            held_back: vec![],
            version: 3,
        })
    );
    assert_eq!(
        ledger(&conn),
        vec![
            entry("product", 1, "seats"),
            entry("product", 2, "seat_kind"),
            entry("product", 3, "events"),
        ]
    );
    conn.execute("INSERT INTO seats (name, kind) VALUES ('s', 'k')", [])
        .unwrap();

    // A second run applies nothing; another component numbers from 1 beside it.
    let again = PRODUCT_V3.migrate(&mut conn, Mode::Apply).unwrap();
    assert_eq!(again.applied_now, Vec::<u32>::new());
    const STORE: [Migration; 1] = [Migration {
        version: 1,
        name: "cursors",
        step: Step::Sql("CREATE TABLE store_cursors (consumer TEXT PRIMARY KEY)"),
    }];
    Migrations::new("cardo-store", &STORE)
        .migrate(&mut conn, Mode::Apply)
        .unwrap();
    assert_eq!(ledger(&conn)[0], entry("cardo-store", 1, "cursors"));
    assert_eq!(ledger(&conn).len(), 4);

    // One batch under BEGIN IMMEDIATE: migration 3 fails, so 1 and 2 roll back too.
    let path = db_path("apply-broken");
    let mut conn = Connection::open(&path).unwrap();
    let result = Migrations::new("product", &BROKEN).migrate(&mut conn, Mode::Apply);
    assert!(
        matches!(
            result,
            Err(MigrateError::Sqlite {
                version: Some(3),
                ..
            })
        ),
        "{result:?}"
    );
    assert_eq!(schema(&conn), vec![], "a failed batch left schema behind");
}

#[test]
fn a_binary_behind_the_schema_refuses_and_only_the_owner_migrates() {
    let path = db_path("behind");
    let mut owner = Connection::open(&path).unwrap();
    PRODUCT_V3.migrate(&mut owner, Mode::Apply).unwrap();

    let reader = read_only(&path);
    let refused = PRODUCT_V2.check_reader(&reader);
    assert!(
        matches!(
            refused,
            Err(MigrateError::BehindSchema {
                component: "product",
                applied: 3,
                known: 2,
            })
        ),
        "a reader behind the schema did not refuse: {refused:?}"
    );
    // An old owner refuses too, whether it would apply or hold back.
    for mode in [Mode::Apply, Mode::HoldBack] {
        let mut old_owner = Connection::open(&path).unwrap();
        let refused = PRODUCT_V2.migrate(&mut old_owner, mode);
        assert!(
            matches!(
                refused,
                Err(MigrateError::BehindSchema {
                    applied: 3,
                    known: 2,
                    ..
                })
            ),
            "an owner behind the schema did not refuse under {mode:?}: {refused:?}"
        );
    }
    let current = PRODUCT_V3.check_reader(&reader).unwrap();
    assert!(current.is_current());

    // A reader ahead of the file sees it pending and writes nothing.
    let path = db_path("reader-ahead");
    let mut owner = Connection::open(&path).unwrap();
    PRODUCT_V1.migrate(&mut owner, Mode::Apply).unwrap();
    let before = schema(&owner);
    let status = PRODUCT_V3.check_reader(&read_only(&path)).unwrap();
    assert_eq!((status.applied, status.known), (1, 3));
    assert_eq!(schema(&owner), before);
    assert_eq!(ledger(&owner), vec![entry("product", 1, "seats")]);
}

#[test]
fn a_table_rebuild_runs_with_foreign_keys_off_and_checks_them_before_commit() {
    let path = db_path("rebuild");
    let mut conn = Connection::open(&path).unwrap();
    conn.execute_batch("PRAGMA foreign_keys = ON").unwrap();

    let report = Migrations::new("product", &REBUILD)
        .migrate(&mut conn, Mode::Apply)
        .unwrap();
    assert_eq!(report.applied_now, vec![1, 2]);
    let children: i64 = conn
        .query_row("SELECT count(*) FROM child", [], |row| row.get(0))
        .unwrap();
    assert_eq!(children, 2, "dropping the old parent cascaded into child");
    let name: String = conn
        .query_row("SELECT name FROM parent WHERE id = 2", [], |row| row.get(0))
        .unwrap();
    assert_eq!(name, "");
    assert!(foreign_keys(&conn), "foreign_keys was not restored");

    // A rebuild that leaves a dangling reference rolls back whole.
    let path = db_path("rebuild-dangling");
    let mut conn = Connection::open(&path).unwrap();
    conn.execute_batch("PRAGMA foreign_keys = ON").unwrap();
    let result = Migrations::new("product", &DANGLING).migrate(&mut conn, Mode::Apply);
    assert!(
        matches!(
            result,
            Err(MigrateError::ForeignKeyViolation {
                version: 2,
                table: "parent",
                violations: 1,
            })
        ),
        "a dangling rebuild committed: {result:?}"
    );
    assert_eq!(ledger(&conn), vec![entry("product", 1, "parent_child")]);
    let parents: i64 = conn
        .query_row("SELECT count(*) FROM parent", [], |row| row.get(0))
        .unwrap();
    assert_eq!(parents, 2);
    assert!(foreign_keys(&conn), "foreign_keys was not restored");
}

#[test]
fn hold_back_defers_every_pending_migration_and_writes_nothing() {
    // A fresh file: not even the ledger table is created.
    let path = db_path("hold-fresh");
    let mut conn = Connection::open(&path).unwrap();
    let report = PRODUCT_V3.migrate(&mut conn, Mode::HoldBack).unwrap();
    assert_eq!(
        report,
        Report {
            applied_now: vec![],
            held_back: vec![1, 2, 3],
            version: 0,
        }
    );
    assert_eq!(schema(&conn), vec![], "hold-back wrote schema");

    // A file an older binary shares at version 1.
    let path = db_path("hold-shared");
    let mut conn = Connection::open(&path).unwrap();
    PRODUCT_V1.migrate(&mut conn, Mode::Apply).unwrap();
    let before = schema(&conn);
    let report = PRODUCT_V3.migrate(&mut conn, Mode::HoldBack).unwrap();
    assert_eq!(
        report,
        Report {
            applied_now: vec![],
            held_back: vec![2, 3],
            version: 1,
        }
    );
    assert_eq!(schema(&conn), before, "hold-back changed the shared schema");
    assert_eq!(ledger(&conn), vec![entry("product", 1, "seats")]);

    // Once the older binary is retired, the owner applies what it held back.
    let report = PRODUCT_V3.migrate(&mut conn, Mode::Apply).unwrap();
    assert_eq!(report.applied_now, vec![2, 3]);
}
