//! cardo-store's own tables, as one [`Migrations`] component
//! (docs/cardo-subscriptions-v1.md §1). A product runs [`schema()`] with its
//! own runner, in its own file, beside its own component, and may hold it back
//! like any other set. New migrations are appended; none is renumbered.

use crate::error::{Error, Result};
use crate::migrate::{Migration, Migrations, Step};
use rusqlite::Connection;

/// The component name cardo-store's migrations are recorded under.
pub const COMPONENT: &str = "cardo-store";

/// The migration that creates `cardo_timers` and `cardo_periodic`
/// (docs/cardo-store-v1.md §4).
pub const TIMERS: u32 = 1;

/// The migration that creates `cardo_consumer_cursors` and
/// `cardo_idempotency` (docs/cardo-subscriptions-v1.md §3, §4).
pub const CURSORS: u32 = 2;

/// The migration that creates the reference ledger's `cardo_ledger_rows` and
/// `cardo_ledgers` (docs/cardo-subscriptions-v1.md §2.4).
pub const LEDGER: u32 = 3;

const MIGRATIONS: [Migration; 4] = [
    Migration {
        version: TIMERS,
        name: "timers",
        step: Step::Sql(
            "CREATE TABLE cardo_timers (
             kind        TEXT NOT NULL,
             key         TEXT NOT NULL,
             fire_at_ms  INTEGER NOT NULL,
             payload     TEXT NOT NULL,
             revision    INTEGER NOT NULL,
             attempts    INTEGER NOT NULL DEFAULT 0,
             last_error  TEXT,
             PRIMARY KEY (kind, key)
         );
         CREATE INDEX cardo_timers_fire_at ON cardo_timers (fire_at_ms);
         CREATE TABLE cardo_periodic (
             name           TEXT PRIMARY KEY,
             interval_ms    INTEGER NOT NULL,
             next_due_ms    INTEGER NOT NULL,
             runs           INTEGER NOT NULL DEFAULT 0,
             failures       INTEGER NOT NULL DEFAULT 0,
             last_run_ms    INTEGER,
             last_ok_ms     INTEGER,
             last_error     TEXT,
             last_error_ms  INTEGER
         );",
        ),
    },
    Migration {
        version: CURSORS,
        name: "cursors",
        step: Step::Sql(
            "CREATE TABLE cardo_consumer_cursors (
                 consumer    TEXT NOT NULL,
                 source      TEXT NOT NULL,
                 incarnation TEXT NOT NULL,
                 seq         INTEGER NOT NULL,
                 filter      TEXT NOT NULL,
                 must_see    INTEGER NOT NULL,
                 start       TEXT NOT NULL,
                 on_reset    TEXT NOT NULL,
                 updated_at  TEXT NOT NULL,
                 PRIMARY KEY (consumer, source)
             );
             CREATE INDEX cardo_consumer_cursors_fence
                 ON cardo_consumer_cursors (source, incarnation, must_see, seq);
             CREATE TABLE cardo_idempotency (
                 scope        TEXT NOT NULL,
                 key          TEXT NOT NULL,
                 state        TEXT NOT NULL,
                 correlation  TEXT NOT NULL,
                 result       TEXT,
                 reason       TEXT,
                 created_at   TEXT NOT NULL,
                 updated_at   TEXT NOT NULL,
                 settle_by    TEXT,
                 attempts     INTEGER NOT NULL,
                 source       TEXT,
                 incarnation  TEXT,
                 seq          INTEGER,
                 PRIMARY KEY (scope, key)
             );
             CREATE INDEX cardo_idempotency_by_state ON cardo_idempotency (scope, state);
             CREATE INDEX cardo_idempotency_by_event
                 ON cardo_idempotency (scope, source, incarnation, seq);",
        ),
    },
    Migration {
        version: LEDGER,
        name: "ledger",
        step: Step::Sql(
            "CREATE TABLE cardo_ledger_rows (
                 seq      INTEGER PRIMARY KEY AUTOINCREMENT,
                 ledger   TEXT NOT NULL,
                 kind     TEXT NOT NULL,
                 identity TEXT NOT NULL,
                 payload  TEXT NOT NULL
             );
             CREATE INDEX cardo_ledger_rows_by_ledger ON cardo_ledger_rows (ledger, seq);
             CREATE TABLE cardo_ledgers (
                 ledger      TEXT PRIMARY KEY,
                 incarnation TEXT NOT NULL,
                 floor       INTEGER NOT NULL DEFAULT 0
             );",
        ),
    },
    Migration {
        version: 4,
        name: "directory-ledger-schemas",
        step: Step::Sql(
            "CREATE TABLE cardo_ledger_schemas (ledger TEXT PRIMARY KEY, row_schema TEXT NOT NULL);",
        ),
    },
];

/// cardo-store's migrations, component [`COMPONENT`].
pub fn schema() -> Migrations {
    Migrations::new(COMPONENT, &MIGRATIONS)
}

/// Refuses [`Error::SchemaBehind`] unless migration `needed` is applied.
/// Never writes.
pub fn require(conn: &Connection, needed: u32) -> Result<()> {
    let status = schema().check_reader(conn)?;
    if status.applied < needed {
        return Err(Error::SchemaBehind {
            applied: status.applied,
            needed,
        });
    }
    Ok(())
}
