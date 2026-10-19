//! cardo-store's own tables, as one C1 [`Migrations`] component
//! (docs/cardo-subscriptions-v1.md §1). A product runs [`schema()`] with its
//! own runner, in its own file, beside its own component, and may hold it back
//! like any other set. Later primitives append migrations; none is renumbered.

use crate::error::{Error, Result};
use crate::migrate::{Migration, Migrations, Step};
use rusqlite::Connection;

/// The component name cardo-store's migrations are recorded under.
pub const COMPONENT: &str = "cardo-store";

/// The migration that creates C5's `cardo_timers` and `cardo_periodic`.
pub const TIMERS: u32 = 1;

const MIGRATIONS: [Migration; 1] = [Migration {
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
}];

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
