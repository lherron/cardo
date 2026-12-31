//! The managed database shared by a kernel's handlers and services
//! (docs/cardo-store-v1.md §1), and the durable keys of its wire calls (§3).
//!
//! A runtime uses the call markers here ([`CallWrites`], [`enter_call`],
//! [`call_wrote`]) to know whether a call that failed may have written.
#[cfg(feature = "sqlite")]
use crate::ledger::{Ledger, LedgerHub, LedgerReader};
#[cfg(feature = "sqlite")]
use crate::{Migrations, Mode, error::Result};
#[cfg(feature = "sqlite")]
use rusqlite::{Connection, Transaction};
use std::{
    cell::RefCell,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
#[cfg(feature = "sqlite")]
use std::{
    path::{Path, PathBuf},
    sync::Mutex,
    time::Duration,
};

/// With no SQLite backend the optional handle in a call context is always None.
#[cfg(not(feature = "sqlite"))]
#[derive(Clone)]
pub enum Store {}

#[cfg(not(feature = "sqlite"))]
impl Store {
    pub fn for_call(&self) -> Self {
        match *self {}
    }
}

/// Whether one call attempted a managed write. Clones share the marker, so it
/// survives a parked call and handles sent to other threads.
#[derive(Clone, Default)]
pub struct CallWrites(Arc<AtomicBool>);
impl CallWrites {
    /// Whether a managed write was attempted under this marker.
    pub fn wrote(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
    #[cfg(feature = "sqlite")]
    fn mark(&self) {
        self.0.store(true, Ordering::Release);
    }
}
thread_local! { static WROTE: RefCell<CallWrites> = RefCell::new(CallWrites::default()); }
/// Makes `writes` the current call's marker on this thread, when a call
/// starts or resumes.
pub fn enter_call(writes: &CallWrites) {
    WROTE.with(|v| *v.borrow_mut() = writes.clone());
}
/// Starts a call with a fresh marker on this thread.
pub fn begin_call() {
    enter_call(&CallWrites::default());
}
/// Whether this thread's current call attempted a managed write.
pub fn call_wrote() -> bool {
    WROTE.with(|v| v.borrow().wrote())
}

/// A managed database: one shared writer connection with its [`LedgerHub`]
/// and subscription registry. Clones share all three.
///
/// Most kernels get one from `cardo_app::App::store` rather than opening it.
#[cfg(feature = "sqlite")]
#[derive(Clone)]
pub struct Store(Arc<Inner>, Option<CallWrites>);
#[cfg(feature = "sqlite")]
struct Inner {
    path: PathBuf,
    conn: Mutex<Connection>,
    hub: LedgerHub,
    subscriptions: crate::subscribe::SubscriptionRegistry,
}
#[cfg(feature = "sqlite")]
impl Store {
    /// Opens or creates the database at `path`, with its parent directories.
    /// It sets WAL, full synchronous writes, foreign keys and a five-second
    /// busy timeout. It then applies [`schema()`](crate::schema()) and after
    /// it `migrations`.
    ///
    /// Wire calls left in flight by a stopped kernel become uncertain here,
    /// so call this only while no other process serves the same file.
    pub fn open(
        path: impl AsRef<Path>,
        migrations: Option<Migrations>,
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut conn = Connection::open(path)?;
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;",
        )?;
        crate::schema().migrate(&mut conn, Mode::Apply)?;
        if let Some(migrations) = migrations {
            migrations.migrate(&mut conn, Mode::Apply)?;
        }
        // Only complete wire-call rows (all origin columns NULL, JSON boolean
        // `cardo_call: true`, and JSON string `command`) belong to kernel
        // startup recovery (`docs/cardo-store-v1.md` §3).
        if crate::redproof::broken("forget_call_rows") {
            conn.execute(
                &format!("DELETE FROM cardo_idempotency WHERE {WIRE_ROW_SQL}"),
                [],
            )?;
        }
        conn.execute(
            &format!(
                "UPDATE cardo_idempotency
                 SET state='uncertain', reason='kernel stopped before outcome'
                 WHERE state='in_flight' AND {WIRE_ROW_SQL}"
            ),
            [],
        )?;
        Ok(Self(
            Arc::new(Inner {
                path: path.into(),
                conn: Mutex::new(conn),
                hub: LedgerHub::new(),
                subscriptions: crate::subscribe::SubscriptionRegistry::new(),
            }),
            None,
        ))
    }
    /// A handle for the current call: a write through it or any clone, on any
    /// thread, marks that call as having written.
    pub fn for_call(&self) -> Self {
        Self(self.0.clone(), Some(WROTE.with(|v| v.borrow().clone())))
    }
    fn mark_write(&self) {
        WROTE.with(|v| v.borrow().mark());
        if let Some(marker) = &self.1 {
            marker.mark();
        }
    }
    /// The path the database was opened at.
    pub fn path(&self) -> &Path {
        &self.0.path
    }
    /// Runs `body` on a separate read-only connection opened for this call, so
    /// SQL cannot bypass write accounting and a read never holds the writer
    /// mutex.
    pub fn read<T>(&self, body: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let conn =
            Connection::open_with_flags(self.path(), rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.execute_batch("PRAGMA query_only=ON;")?;
        body(&conn)
    }
    /// Runs `body` in one `BEGIN IMMEDIATE` transaction, commits it when `body`
    /// returns `Ok`, and then announces the ledger rows it appended. A graph
    /// commit is a separate transaction. `body` must not write through this
    /// store again: it holds the writer mutex.
    pub fn write<T>(&self, body: impl FnOnce(&Transaction<'_>) -> Result<T>) -> Result<T> {
        // Mark before entering: even a panic after commit cannot lose the signal.
        self.mark_write();
        let mut conn = self.0.conn.lock().unwrap_or_else(|p| p.into_inner());
        self.0.hub.transact(&mut conn, body)
    }
    /// Internal key bookkeeping does not count as a product effect.
    fn bookkeeping<T>(&self, body: impl FnOnce(&mut Connection) -> Result<T>) -> Result<T> {
        let mut conn = self.0.conn.lock().unwrap_or_else(|p| p.into_inner());
        body(&mut conn)
    }
    /// A reader of the ledger `name`, woken by this store's committed
    /// appends. It creates the ledger when it doesn't exist, which counts as
    /// a write.
    pub fn ledger(&self, name: &str) -> Result<LedgerReader> {
        let ledger = Ledger::new(name);
        self.write(|tx| ledger.open(tx).map(|_| ()))?;
        let path = self.path().to_path_buf();
        Ok(ledger
            .source(move || {
                Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            })?
            .announced_by(&self.0.hub))
    }
    /// The registry that lists this store's subscriptions.
    pub fn subscriptions(&self) -> &crate::subscribe::SubscriptionRegistry {
        &self.0.subscriptions
    }
    /// Ticks a scheduler against this database with the caller's clock, in Unix
    /// milliseconds. It counts as a write.
    pub fn tick(
        &self,
        scheduler: &mut crate::timers::Scheduler,
        now_ms: i64,
    ) -> Result<crate::timers::Tick> {
        self.mark_write();
        let mut conn = self.0.conn.lock().unwrap_or_else(|p| p.into_inner());
        scheduler.tick(&mut conn, now_ms)
    }
}

/// SQL predicate matching the reserved persisted wire-call signature
/// (`docs/cardo-store-v1.md` §3): all three origin columns NULL, plus JSON
/// boolean `cardo_call: true` and JSON string `command`.
#[cfg(feature = "sqlite")]
pub(crate) const WIRE_ROW_SQL: &str = "source IS NULL AND incarnation IS NULL AND seq IS NULL
    AND json_type(correlation, '$.cardo_call') = 'true'
    AND json_type(correlation, '$.command') = 'text'";

#[cfg(feature = "sqlite")]
enum Slot {
    Empty,
    Wire { state: String, command: String },
    Foreign,
}

#[cfg(feature = "sqlite")]
fn inspect_slot(tx: &Transaction<'_>, scope: &str, key: &str) -> Result<Slot> {
    use rusqlite::OptionalExtension;
    crate::schema::require(tx, crate::schema::CURSORS)?;
    let sql = format!(
        "SELECT state,
                CASE WHEN {WIRE_ROW_SQL} THEN json_extract(correlation, '$.command') ELSE NULL END
         FROM cardo_idempotency
         WHERE scope = ?1 AND key = ?2"
    );
    Ok(
        match tx
            .query_row(&sql, rusqlite::params![scope, key], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
            })
            .optional()?
        {
            None => Slot::Empty,
            Some((state, Some(command))) => Slot::Wire { state, command },
            Some((_, None)) => Slot::Foreign,
        },
    )
}

/// What [`Store::claim_call`] found.
#[cfg(feature = "sqlite")]
pub enum CallClaim {
    /// The key was free and is now claimed. Perform the call.
    Perform,
    /// Another call holds the key and has not settled.
    InFlight,
    /// The key's call finished; this is its stored outcome.
    Done(serde_json::Value),
    /// The key's outcome is unknown, or the key belongs to a row that isn't a
    /// wire call. Don't perform.
    Uncertain,
}
#[cfg(feature = "sqlite")]
impl Store {
    /// Claims `(scope, key)` for the wire call `command` and commits the
    /// claim. It first prunes the scope's settled calls older than `horizon`.
    /// This doesn't count as a write by the call.
    pub fn claim_call(
        &self,
        scope: &str,
        key: &str,
        command: &str,
        horizon: Duration,
    ) -> Result<CallClaim> {
        use crate::idempotency as intent;
        self.bookkeeping(|conn| {
            intent::prune_selected(conn, scope, intent::PruneSelector::WireCall, horizon, 256)?;
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            if matches!(inspect_slot(&tx, scope, key)?, Slot::Foreign) {
                return Ok(CallClaim::Uncertain);
            }
            let found = intent::claim(
                &tx,
                scope,
                key,
                &serde_json::json!({"cardo_call": true, "command": command}),
                None,
            )?;
            let claim = match found {
                intent::Claim::Fresh => {
                    intent::begin_attempt(&tx, scope, key)?;
                    CallClaim::Perform
                }
                intent::Claim::InFlight(_) => CallClaim::InFlight,
                intent::Claim::Done(value) => CallClaim::Done(value),
                _ => CallClaim::Uncertain,
            };
            tx.commit()?;
            Ok(claim)
        })
    }
    /// Settles the wire call that `command` claimed. The state `done` stores
    /// `outcome`, `uncertain` keeps the key with an unknown outcome, and any
    /// other state releases the key. It does nothing unless the row is in
    /// flight and claimed by `command`.
    pub fn settle_call(
        &self,
        scope: &str,
        key: &str,
        command: &str,
        state: &str,
        outcome: &serde_json::Value,
    ) -> Result<()> {
        use crate::idempotency as intent;
        self.bookkeeping(|conn| {
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            if let Slot::Wire {
                state: row_state,
                command: row_command,
            } = inspect_slot(&tx, scope, key)?
                && row_state == intent::IntentState::InFlight.as_str()
                && row_command == command
            {
                match state {
                    "done" => intent::complete(&tx, scope, key, outcome)?,
                    "uncertain" => {
                        tx.execute(
                            "UPDATE cardo_idempotency SET state='uncertain', reason='call outcome unknown' WHERE scope=?1 AND key=?2",
                            [scope, key],
                        )?;
                    }
                    _ => {
                        tx.execute(
                            "DELETE FROM cardo_idempotency WHERE scope=?1 AND key=?2",
                            [scope, key],
                        )?;
                    }
                }
            }
            tx.commit()?;
            Ok(())
        })
    }
}

#[cfg(feature = "sqlite")]
impl Store {
    fn driver_connection(&self) -> Result<Connection> {
        let conn = Connection::open(self.path())?;
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.execute_batch("PRAGMA foreign_keys=ON; PRAGMA synchronous=FULL;")?;
        Ok(conn)
    }
    /// Starts a [DB-only subscription](crate::subscribe::subscribe_db) on a
    /// new connection to this database, listed in
    /// [`subscriptions`](Self::subscriptions). It counts as a write.
    pub fn subscribe_db<
        S: crate::ledger::LedgerSource + 'static,
        H: crate::subscribe::DbHandler + 'static,
    >(
        &self,
        source: Arc<S>,
        spec: crate::subscribe::Cursored,
        handler: H,
    ) -> std::result::Result<crate::subscribe::CursoredHandle, crate::subscribe::SubscribeError>
    {
        self.mark_write();
        crate::subscribe::subscribe_db(
            source,
            self.driver_connection().map_err(|e| {
                crate::subscribe::SubscribeError::Source(crate::ledger::SourceError::Store(e))
            })?,
            spec,
            handler,
            Some(self.0.subscriptions.clone()),
        )
    }
    /// Starts an [external-mode
    /// subscription](crate::subscribe::subscribe_external) on a new
    /// connection to this database, listed in
    /// [`subscriptions`](Self::subscriptions). It counts as a write.
    pub fn subscribe_external<
        S: crate::ledger::LedgerSource + 'static,
        H: crate::subscribe::ExternalHandler + 'static,
    >(
        &self,
        source: Arc<S>,
        spec: crate::subscribe::Cursored,
        handler: H,
    ) -> std::result::Result<crate::subscribe::CursoredHandle, crate::subscribe::SubscribeError>
    {
        self.mark_write();
        crate::subscribe::subscribe_external(
            source,
            self.driver_connection().map_err(|e| {
                crate::subscribe::SubscribeError::Source(crate::ledger::SourceError::Store(e))
            })?,
            spec,
            handler,
            Some(self.0.subscriptions.clone()),
        )
    }
    /// Starts a [`Driver`](crate::timers::Driver) for `scheduler` on a new
    /// connection to this database. It counts as a write.
    pub fn timers(
        &self,
        scheduler: crate::timers::Scheduler,
        max_sleep: Duration,
    ) -> Result<crate::timers::Driver> {
        self.mark_write();
        Ok(crate::timers::Driver::spawn(
            scheduler,
            self.driver_connection()?,
            max_sleep,
        ))
    }
}
