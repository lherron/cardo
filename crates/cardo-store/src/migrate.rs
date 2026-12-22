//! A numbered migrations runner over the product's connection
//! (docs/cardo-store-v1.md §2).
//!
//! A product declares one [`Migrations`] set per component, numbered `1..=n`.
//! The ledger table [`LEDGER_TABLE`] records each applied migration under its
//! component, so several sets (a product's own tables and cardo-store's) share
//! one file without sharing numbers.
//!
//! Only the owner migrates: [`Migrations::migrate`] is the owner's call, and
//! [`Migrations::check_reader`] never writes. A binary behind the schema (the
//! ledger holds a migration it does not know) refuses either way, so an old
//! binary never reads or writes a schema it cannot understand.
//!
//! Consecutive [`Step::Sql`] migrations run as one batch under
//! `BEGIN IMMEDIATE`: the batch lands whole or not at all. A [`Step::Rebuild`]
//! runs alone, with `foreign_keys` off for the whole transaction (SQLite
//! ignores the pragma inside one), and must pass `PRAGMA foreign_key_check`
//! before it commits and the pragma is restored.
//!
//! [`Mode::HoldBack`] defers every pending migration while an older binary
//! still shares the file; it writes nothing, not even the ledger table.

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

/// The one ledger table every component's migrations are recorded in.
pub const LEDGER_TABLE: &str = "cardo_migrations";

/// One numbered step of a component's schema.
#[derive(Debug, Clone, Copy)]
pub struct Migration {
    /// The migration's number: its position in the set, from 1.
    pub version: u32,
    /// The name recorded with it. A file whose recorded name differs is
    /// refused.
    pub name: &'static str,
    /// What the migration runs.
    pub step: Step,
}

/// How a migration changes the schema.
#[derive(Debug, Clone, Copy)]
pub enum Step {
    /// Statements run inside the batch transaction.
    Sql(&'static str),
    /// One table rebuilt (create the new table, copy, drop the old, rename)
    /// with foreign keys off; `sql` holds the whole procedure for `table`.
    Rebuild {
        /// The table being rebuilt. It can't be empty, and errors name it.
        table: &'static str,
        /// The whole rebuild procedure.
        sql: &'static str,
    },
}

/// Whether [`Migrations::migrate`] applies what is pending.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Apply every pending migration.
    Apply,
    /// Apply nothing and write nothing; report what is pending.
    HoldBack,
}

/// What a reader or a held-back owner sees.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaStatus {
    /// The highest version applied to the file.
    pub applied: u32,
    /// The highest version this binary knows.
    pub known: u32,
}

impl SchemaStatus {
    /// Whether the file has every migration this binary knows.
    pub fn is_current(&self) -> bool {
        self.applied == self.known
    }
}

/// What [`Migrations::migrate`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    /// Versions this call applied, in order.
    pub applied_now: Vec<u32>,
    /// Versions still pending because the call held them back.
    pub held_back: Vec<u32>,
    /// The highest version applied to the file when the call returned.
    pub version: u32,
}

/// Why a migration or a schema check refused or failed.
#[derive(Debug)]
pub enum MigrateError {
    /// The declared set is not numbered `1..=n` or names an empty table.
    InvalidSet(String),
    /// The file holds migrations this binary does not know.
    BehindSchema {
        /// The component whose migrations were checked.
        component: &'static str,
        /// The highest version recorded in the file.
        applied: u32,
        /// The highest version this binary knows.
        known: u32,
    },
    /// The ledger disagrees with the declared set at `version`.
    Divergent {
        /// The component whose migrations were checked.
        component: &'static str,
        /// The first version that disagrees.
        version: u32,
        /// What disagrees, for a person to read.
        detail: String,
    },
    /// The connection is inside a transaction; batches and rebuilds need
    /// autocommit to begin their own and to switch `foreign_keys`.
    InTransaction,
    /// A rebuild left foreign keys that `foreign_key_check` reports.
    ForeignKeyViolation {
        /// The rebuild's version.
        version: u32,
        /// The table it rebuilt.
        table: &'static str,
        /// How many violations the check reported.
        violations: usize,
    },
    /// Any other SQLite error.
    Sqlite {
        /// The migration that was running, or `None` outside one.
        version: Option<u32>,
        /// The error SQLite returned.
        source: rusqlite::Error,
    },
}

impl fmt::Display for MigrateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidSet(detail) => write!(f, "invalid migration set: {detail}"),
            Self::BehindSchema {
                component,
                applied,
                known,
            } => write!(
                f,
                "{component}: file is at migration {applied}, this binary knows only {known}"
            ),
            Self::Divergent {
                component,
                version,
                detail,
            } => write!(
                f,
                "{component}: ledger diverges at migration {version}: {detail}"
            ),
            Self::InTransaction => write!(f, "migrations need a connection in autocommit"),
            Self::ForeignKeyViolation {
                version,
                table,
                violations,
            } => write!(
                f,
                "migration {version} rebuilding {table} left {violations} foreign key violation(s)"
            ),
            Self::Sqlite {
                version: Some(version),
                source,
            } => write!(f, "migration {version}: {source}"),
            Self::Sqlite {
                version: None,
                source,
            } => write!(f, "{source}"),
        }
    }
}

impl std::error::Error for MigrateError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Sqlite { source, .. } => Some(source),
            _ => None,
        }
    }
}

impl From<rusqlite::Error> for MigrateError {
    fn from(source: rusqlite::Error) -> Self {
        Self::Sqlite {
            version: None,
            source,
        }
    }
}

/// The result of a migration call.
pub type Result<T> = std::result::Result<T, MigrateError>;

/// One component's migrations, numbered `1..=n` in order.
#[derive(Debug, Clone, Copy)]
pub struct Migrations {
    component: &'static str,
    migrations: &'static [Migration],
}

impl Migrations {
    /// Declares `component`'s migrations. The numbering is checked when the
    /// set is used, not here.
    pub const fn new(component: &'static str, migrations: &'static [Migration]) -> Self {
        Self {
            component,
            migrations,
        }
    }

    /// The component name the migrations are recorded under.
    pub fn component(&self) -> &'static str {
        self.component
    }

    /// The highest version this binary knows.
    pub fn known(&self) -> u32 {
        self.migrations.len() as u32
    }

    /// The reader's check: never writes. Refuses when the file is ahead of
    /// this binary or its ledger diverges; a file behind this binary is
    /// reported, since only the owner may move it forward.
    pub fn check_reader(&self, conn: &Connection) -> Result<SchemaStatus> {
        self.validate()?;
        Ok(SchemaStatus {
            applied: self.applied(conn)?,
            known: self.known(),
        })
    }

    /// The owner's call. Under [`Mode::Apply`] every pending migration lands:
    /// consecutive SQL migrations as one `BEGIN IMMEDIATE` batch, each rebuild
    /// alone with foreign keys off. Under [`Mode::HoldBack`] nothing is written.
    pub fn migrate(&self, conn: &mut Connection, mode: Mode) -> Result<Report> {
        self.validate()?;
        if !conn.is_autocommit() {
            return Err(MigrateError::InTransaction);
        }
        let mut applied_now = Vec::new();
        loop {
            let applied = self.applied(conn)?;
            let pending = &self.migrations[applied as usize..];
            if pending.is_empty() || mode == Mode::HoldBack {
                return Ok(Report {
                    applied_now,
                    held_back: pending.iter().map(|m| m.version).collect(),
                    version: applied,
                });
            }
            let batch = match pending[0].step {
                Step::Rebuild { .. } => &pending[..1],
                Step::Sql(_) => {
                    let end = pending
                        .iter()
                        .position(|m| matches!(m.step, Step::Rebuild { .. }))
                        .unwrap_or(pending.len());
                    &pending[..end]
                }
            };
            // `false` means another connection moved the ledger between the
            // plan and the write lock; plan again from what it left.
            if self.apply(conn, applied, batch)? {
                applied_now.extend(batch.iter().map(|m| m.version));
            }
        }
    }

    fn apply(&self, conn: &mut Connection, applied: u32, batch: &[Migration]) -> Result<bool> {
        if !matches!(batch[0].step, Step::Rebuild { .. }) {
            return self.apply_batch(conn, applied, batch);
        }
        let restore = foreign_keys(conn)?;
        if restore {
            conn.execute_batch("PRAGMA foreign_keys = OFF")?;
        }
        let result = self.apply_batch(conn, applied, batch);
        if restore {
            conn.execute_batch("PRAGMA foreign_keys = ON")?;
        }
        result
    }

    fn apply_batch(
        &self,
        conn: &mut Connection,
        applied: u32,
        batch: &[Migration],
    ) -> Result<bool> {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS {LEDGER_TABLE} (
                component TEXT NOT NULL,
                version INTEGER NOT NULL,
                name TEXT NOT NULL,
                applied_at_ms INTEGER NOT NULL,
                PRIMARY KEY (component, version)
            )"
        ))?;
        if self.applied(&tx)? != applied {
            return Ok(false);
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_millis() as i64)
            .unwrap_or(0);
        for migration in batch {
            let version = migration.version;
            let at = |source| MigrateError::Sqlite {
                version: Some(version),
                source,
            };
            match migration.step {
                Step::Sql(sql) => tx.execute_batch(sql).map_err(at)?,
                Step::Rebuild { table, sql } => {
                    tx.execute_batch(sql).map_err(at)?;
                    let violations: i64 = tx
                        .query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |row| {
                            row.get(0)
                        })
                        .map_err(at)?;
                    if violations > 0 {
                        return Err(MigrateError::ForeignKeyViolation {
                            version,
                            table,
                            violations: violations as usize,
                        });
                    }
                }
            }
            tx.execute(
                &format!(
                    "INSERT INTO {LEDGER_TABLE} (component, version, name, applied_at_ms)
                     VALUES (?1, ?2, ?3, ?4)"
                ),
                params![self.component, version, migration.name, now],
            )
            .map_err(at)?;
        }
        tx.commit()?;
        Ok(true)
    }

    /// The applied version, after checking the ledger is a prefix of the set.
    fn applied(&self, conn: &Connection) -> Result<u32> {
        let ledger_exists = conn
            .query_row(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
                [LEDGER_TABLE],
                |_| Ok(()),
            )
            .optional()?
            .is_some();
        if !ledger_exists {
            return Ok(0);
        }
        let mut statement = conn.prepare(&format!(
            "SELECT version, name FROM {LEDGER_TABLE} WHERE component = ?1 ORDER BY version"
        ))?;
        let rows = statement
            .query_map([self.component], |row| {
                Ok((row.get::<_, u32>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let known = self.known();
        if let Some(&(last, _)) = rows.last()
            && last > known
        {
            return Err(MigrateError::BehindSchema {
                component: self.component,
                applied: last,
                known,
            });
        }
        for (index, (version, name)) in rows.iter().enumerate() {
            let expected = &self.migrations[index];
            if *version != expected.version {
                return Err(self.divergent(expected.version, "missing from the ledger".into()));
            }
            if name != expected.name {
                return Err(self.divergent(
                    *version,
                    format!("ledger names it {name:?}, this binary {:?}", expected.name),
                ));
            }
        }
        Ok(rows.len() as u32)
    }

    fn divergent(&self, version: u32, detail: String) -> MigrateError {
        MigrateError::Divergent {
            component: self.component,
            version,
            detail,
        }
    }

    fn validate(&self) -> Result<()> {
        if self.component.is_empty() {
            return Err(MigrateError::InvalidSet("empty component".into()));
        }
        for (index, migration) in self.migrations.iter().enumerate() {
            if migration.version as usize != index + 1 {
                return Err(MigrateError::InvalidSet(format!(
                    "{}: migration {} sits at position {}; versions run 1..=n",
                    self.component,
                    migration.version,
                    index + 1
                )));
            }
            if let Step::Rebuild { table: "", .. } = migration.step {
                return Err(MigrateError::InvalidSet(format!(
                    "{}: rebuild {} names no table",
                    self.component, migration.version
                )));
            }
        }
        Ok(())
    }
}

fn foreign_keys(conn: &Connection) -> Result<bool> {
    Ok(conn.pragma_query_value(None, "foreign_keys", |row| row.get(0))?)
}
