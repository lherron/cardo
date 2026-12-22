//! Durable timers and periodic tasks over the product's connection
//! (docs/cardo-store-v1.md §4).
//!
//! A timer is a `cardo_timers` row, `(kind, key)` with a `fire_at_ms` and an
//! opaque payload. [`schedule`] writes it on whatever connection or
//! transaction the product passes, so a timer scheduled in the product's
//! transaction commits or rolls back with the state it belongs to.
//!
//! A periodic task is a `cardo_periodic` row registered with an interval. Its
//! last run, last error and next due are durable, and [`status`] reads them on
//! any connection, a read-only one in another process included.
//!
//! Nothing here owns a thread. The product calls [`Scheduler::tick`] with its
//! clock; [`Driver`] is the optional thread that calls it for the product.
//! Every fire runs in its own `BEGIN IMMEDIATE` transaction: the handler
//! writes its effect into that transaction, and the row's removal or re-arm
//! commits with it. A crash before the commit loses both, so the row fires
//! again on the next start; a crash after loses neither. Overdue rows fire
//! once, on the first tick, however long they waited.
//!
//! A handler error rolls its effect back. The timer stays, its attempt is
//! recorded and it is retried after [`Scheduler::retry_after`]. A periodic
//! task records the error and runs again after its interval.

use crate::error::{Error, Result};
use crate::schema::{TIMERS, require};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use std::collections::HashMap;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Milliseconds since the Unix epoch, the clock [`Scheduler::tick`] takes.
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or(0)
}

/// One armed timer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Timer {
    /// Which handler fires it (see [`Scheduler::on_timer`]).
    pub kind: String,
    /// The timer's key, unique within `kind`.
    pub key: String,
    /// When it is due, in Unix milliseconds.
    pub fire_at_ms: i64,
    /// The text given to [`schedule`]. cardo doesn't interpret it.
    pub payload: String,
    /// Bumped by every [`schedule`] and re-arm. A fire removes or re-arms only
    /// the revision it fired, so a handler that reschedules its own key wins.
    pub revision: i64,
    /// Failed fires since the timer was last armed.
    pub attempts: u32,
    /// The error from the latest failed fire since the timer was last armed.
    pub last_error: Option<String>,
}

/// What a timer handler asks for once its effect is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fire {
    /// Remove the row.
    Done,
    /// Keep the row and fire it again at this time, in Unix milliseconds.
    Rearm(i64),
}

/// What a timer or periodic handler fails with. Its text is stored as the
/// row's `last_error`.
pub type HandlerError = Box<dyn std::error::Error + Send + Sync>;

type TimerHandler = Box<dyn FnMut(&Transaction<'_>, &Timer) -> HandlerResult<Fire> + Send>;
type TaskHandler = Box<dyn FnMut(&Transaction<'_>) -> HandlerResult<()> + Send>;
type HandlerResult<T> = std::result::Result<T, HandlerError>;

/// Arms `(kind, key)` to fire at `fire_at_ms`, replacing any timer already
/// armed under it. Pass the product's transaction to commit the timer with
/// its state.
pub fn schedule(
    conn: &Connection,
    kind: &str,
    key: &str,
    fire_at_ms: i64,
    payload: &str,
) -> Result<()> {
    require(conn, TIMERS)?;
    conn.execute(
        "INSERT INTO cardo_timers (kind, key, fire_at_ms, payload, revision)
         VALUES (?1, ?2, ?3, ?4, 1)
         ON CONFLICT (kind, key) DO UPDATE SET
             fire_at_ms = excluded.fire_at_ms,
             payload = excluded.payload,
             revision = revision + 1,
             attempts = 0,
             last_error = NULL",
        params![kind, key, fire_at_ms, payload],
    )?;
    Ok(())
}

/// Disarms `(kind, key)`; `false` when nothing was armed.
pub fn cancel(conn: &Connection, kind: &str, key: &str) -> Result<bool> {
    require(conn, TIMERS)?;
    Ok(conn.execute(
        "DELETE FROM cardo_timers WHERE kind = ?1 AND key = ?2",
        params![kind, key],
    )? > 0)
}

/// The timer armed under `(kind, key)`, or `None`.
pub fn get(conn: &Connection, kind: &str, key: &str) -> Result<Option<Timer>> {
    require(conn, TIMERS)?;
    Ok(conn
        .query_row(
            &format!("SELECT {TIMER_COLUMNS} FROM cardo_timers WHERE kind = ?1 AND key = ?2"),
            params![kind, key],
            timer_row,
        )
        .optional()?)
}

/// Every armed timer, earliest first.
pub fn list(conn: &Connection) -> Result<Vec<Timer>> {
    require(conn, TIMERS)?;
    let mut statement = conn.prepare(&format!(
        "SELECT {TIMER_COLUMNS} FROM cardo_timers ORDER BY fire_at_ms, kind, key"
    ))?;
    let timers = statement
        .query_map([], timer_row)?
        .collect::<rusqlite::Result<_>>()?;
    Ok(timers)
}

const TIMER_COLUMNS: &str = "kind, key, fire_at_ms, payload, revision, attempts, last_error";

fn timer_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Timer> {
    Ok(Timer {
        kind: row.get(0)?,
        key: row.get(1)?,
        fire_at_ms: row.get(2)?,
        payload: row.get(3)?,
        revision: row.get(4)?,
        attempts: row.get(5)?,
        last_error: row.get(6)?,
    })
}

/// A periodic task's durable record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeriodicStatus {
    /// The task's name.
    pub name: String,
    /// The time from one run to the next, in milliseconds.
    pub interval_ms: i64,
    /// When it is next due, in Unix milliseconds.
    pub next_due_ms: i64,
    /// Every run so far, failed ones included.
    pub runs: u32,
    /// Failed runs since the last successful one.
    pub failures: u32,
    /// The latest run's time in Unix milliseconds; `None` before the first.
    pub last_run_ms: Option<i64>,
    /// The latest successful run's time in Unix milliseconds.
    pub last_ok_ms: Option<i64>,
    /// The most recent error, kept after a later success; `failures` says
    /// whether the task is failing now.
    pub last_error: Option<String>,
    /// When `last_error` happened, in Unix milliseconds.
    pub last_error_ms: Option<i64>,
}

impl PeriodicStatus {
    /// Whether the latest run failed.
    pub fn is_failing(&self) -> bool {
        self.failures > 0
    }
}

/// Every periodic task ever registered in the file, by name. Never writes.
pub fn status(conn: &Connection) -> Result<Vec<PeriodicStatus>> {
    require(conn, TIMERS)?;
    let mut statement = conn.prepare(
        "SELECT name, interval_ms, next_due_ms, runs, failures, last_run_ms, last_ok_ms,
                last_error, last_error_ms
         FROM cardo_periodic ORDER BY name",
    )?;
    let rows = statement
        .query_map([], |row| {
            Ok(PeriodicStatus {
                name: row.get(0)?,
                interval_ms: row.get(1)?,
                next_due_ms: row.get(2)?,
                runs: row.get(3)?,
                failures: row.get(4)?,
                last_run_ms: row.get(5)?,
                last_ok_ms: row.get(6)?,
                last_error: row.get(7)?,
                last_error_ms: row.get(8)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    Ok(rows)
}

/// What one [`Scheduler::tick`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Tick {
    /// `(kind, key)` of each timer whose fire committed.
    pub fired: Vec<(String, String)>,
    /// `(kind, key, error)` of each timer whose handler failed.
    pub failed: Vec<(String, String, String)>,
    /// Periodic tasks whose run committed.
    pub ran: Vec<String>,
    /// `(name, error)` of each periodic task whose run failed.
    pub run_failed: Vec<(String, String)>,
}

struct Task {
    name: String,
    interval_ms: i64,
    handler: TaskHandler,
}

/// The in-process half: handlers for timer kinds and the periodic tasks this
/// binary runs. The rows it acts on are durable; the handlers are not.
pub struct Scheduler {
    timers: HashMap<String, TimerHandler>,
    tasks: Vec<Task>,
    retry_ms: i64,
    registered: bool,
}

impl Default for Scheduler {
    fn default() -> Self {
        Self::new()
    }
}

impl Scheduler {
    /// A scheduler with no handlers, retrying a failed timer after one
    /// second.
    pub fn new() -> Self {
        Self {
            timers: HashMap::new(),
            tasks: Vec::new(),
            retry_ms: 1_000,
            registered: false,
        }
    }

    /// How long a timer whose handler failed waits before its next attempt.
    /// The default is one second.
    pub fn retry_after(mut self, delay: Duration) -> Self {
        self.retry_ms = delay.as_millis() as i64;
        self
    }

    /// Handles every timer of `kind`. Timers of a kind no handler claims stay
    /// armed and never fire here.
    pub fn on_timer(
        &mut self,
        kind: &str,
        handler: impl FnMut(&Transaction<'_>, &Timer) -> HandlerResult<Fire> + Send + 'static,
    ) -> &mut Self {
        self.timers.insert(kind.to_owned(), Box::new(handler));
        self
    }

    /// Registers a periodic task. It first runs on the first tick after its
    /// row is written, then `interval` after each run, whatever its result.
    pub fn periodic(
        &mut self,
        name: &str,
        interval: Duration,
        handler: impl FnMut(&Transaction<'_>) -> HandlerResult<()> + Send + 'static,
    ) -> &mut Self {
        self.tasks.retain(|task| task.name != name);
        self.tasks.push(Task {
            name: name.to_owned(),
            interval_ms: interval.as_millis() as i64,
            handler: Box::new(handler),
        });
        self.registered = false;
        self
    }

    /// Fires every timer due at `now_ms` and runs every periodic task due,
    /// each in its own transaction. The connection must be in autocommit.
    pub fn tick(&mut self, conn: &mut Connection, now_ms: i64) -> Result<Tick> {
        require(conn, TIMERS)?;
        if !conn.is_autocommit() {
            return Err(Error::InTransaction);
        }
        if !self.registered {
            self.register(conn, now_ms)?;
        }
        let mut tick = Tick::default();
        for (kind, key) in self.due_timers(conn, now_ms)? {
            self.fire(conn, &kind, &key, now_ms, &mut tick)?;
        }
        for index in 0..self.tasks.len() {
            self.run(conn, index, now_ms, &mut tick)?;
        }
        Ok(tick)
    }

    /// The earliest time anything this scheduler handles is due, if any.
    pub fn next_due(&self, conn: &Connection) -> Result<Option<i64>> {
        require(conn, TIMERS)?;
        let mut statement =
            conn.prepare("SELECT kind, min(fire_at_ms) FROM cardo_timers GROUP BY kind")?;
        let timers = statement
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut next = timers
            .into_iter()
            .filter(|(kind, _)| self.timers.contains_key(kind))
            .map(|(_, at)| at)
            .min();
        for task in &self.tasks {
            let due: Option<i64> = conn
                .query_row(
                    "SELECT next_due_ms FROM cardo_periodic WHERE name = ?1",
                    [&task.name],
                    |row| row.get(0),
                )
                .optional()?;
            // A task without a row yet is due on the next tick.
            next = next.into_iter().chain([due.unwrap_or(i64::MIN)]).min();
        }
        Ok(next)
    }

    /// Writes each task's row: new tasks are due now; an existing task keeps
    /// its record, takes the new interval and is never due later than one
    /// new interval from now.
    fn register(&mut self, conn: &mut Connection, now_ms: i64) -> Result<()> {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        for task in &self.tasks {
            tx.execute(
                "INSERT INTO cardo_periodic (name, interval_ms, next_due_ms)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT (name) DO UPDATE SET
                     interval_ms = excluded.interval_ms,
                     next_due_ms = min(next_due_ms, ?3 + excluded.interval_ms)",
                params![task.name, task.interval_ms, now_ms],
            )?;
        }
        tx.commit()?;
        self.registered = true;
        Ok(())
    }

    fn due_timers(&self, conn: &Connection, now_ms: i64) -> Result<Vec<(String, String)>> {
        let mut statement = conn.prepare(
            "SELECT kind, key FROM cardo_timers WHERE fire_at_ms <= ?1
             ORDER BY fire_at_ms, kind, key",
        )?;
        let due = statement
            .query_map([now_ms], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<Vec<(String, String)>>>()?;
        Ok(due
            .into_iter()
            .filter(|(kind, _)| self.timers.contains_key(kind))
            .collect())
    }

    fn fire(
        &mut self,
        conn: &mut Connection,
        kind: &str,
        key: &str,
        now_ms: i64,
        tick: &mut Tick,
    ) -> Result<()> {
        let handler = self
            .timers
            .get_mut(kind)
            .expect("due_timers keeps handled kinds");
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        // Read again under the write lock: another ticker may have fired or
        // rescheduled the row since the scan.
        let Some(timer) = tx
            .query_row(
                &format!("SELECT {TIMER_COLUMNS} FROM cardo_timers WHERE kind = ?1 AND key = ?2"),
                params![kind, key],
                timer_row,
            )
            .optional()?
            .filter(|timer| timer.fire_at_ms <= now_ms)
        else {
            return Ok(());
        };
        match handler(&tx, &timer) {
            Ok(fire) => {
                match fire {
                    Fire::Done => tx.execute(
                        "DELETE FROM cardo_timers WHERE kind = ?1 AND key = ?2 AND revision = ?3",
                        params![kind, key, timer.revision],
                    )?,
                    Fire::Rearm(at) => tx.execute(
                        "UPDATE cardo_timers
                         SET fire_at_ms = ?4, revision = revision + 1, attempts = 0,
                             last_error = NULL
                         WHERE kind = ?1 AND key = ?2 AND revision = ?3",
                        params![kind, key, timer.revision, at],
                    )?,
                };
                tx.commit()?;
                tick.fired.push((kind.to_owned(), key.to_owned()));
            }
            Err(error) => {
                tx.rollback()?;
                let error = error.to_string();
                conn.execute(
                    "UPDATE cardo_timers
                     SET attempts = attempts + 1, last_error = ?4, fire_at_ms = ?5
                     WHERE kind = ?1 AND key = ?2 AND revision = ?3",
                    params![kind, key, timer.revision, error, now_ms + self.retry_ms],
                )?;
                tick.failed.push((kind.to_owned(), key.to_owned(), error));
            }
        }
        Ok(())
    }

    fn run(
        &mut self,
        conn: &mut Connection,
        index: usize,
        now_ms: i64,
        tick: &mut Tick,
    ) -> Result<()> {
        let task = &mut self.tasks[index];
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let due: Option<i64> = tx
            .query_row(
                "SELECT next_due_ms FROM cardo_periodic WHERE name = ?1",
                [&task.name],
                |row| row.get(0),
            )
            .optional()?;
        if !due.is_some_and(|due| due <= now_ms) {
            return Ok(());
        }
        let next_due = now_ms + task.interval_ms;
        match (task.handler)(&tx) {
            Ok(()) => {
                tx.execute(
                    "UPDATE cardo_periodic
                     SET runs = runs + 1, failures = 0, last_run_ms = ?2, last_ok_ms = ?2,
                         next_due_ms = ?3
                     WHERE name = ?1",
                    params![task.name, now_ms, next_due],
                )?;
                tx.commit()?;
                tick.ran.push(task.name.clone());
            }
            Err(error) => {
                tx.rollback()?;
                let error = error.to_string();
                conn.execute(
                    "UPDATE cardo_periodic
                     SET runs = runs + 1, failures = failures + 1, last_run_ms = ?2,
                         last_error = ?3, last_error_ms = ?2, next_due_ms = ?4
                     WHERE name = ?1",
                    params![task.name, now_ms, error, next_due],
                )?;
                tick.run_failed.push((task.name.clone(), error));
            }
        }
        Ok(())
    }
}

enum Signal {
    Wake,
    Stop,
}

/// The optional thread that ticks a [`Scheduler`] on a connection the product
/// opened and hands over. It sleeps until the next due time, at most
/// `max_sleep`, or until [`Driver::wake`].
pub struct Driver {
    signals: mpsc::Sender<Signal>,
    last_error: Arc<Mutex<Option<String>>>,
    thread: JoinHandle<(Scheduler, Connection)>,
}

impl Driver {
    /// Starts the thread, which ticks at once. Dropping the driver ends the
    /// thread without waiting for it; [`stop`](Self::stop) waits.
    pub fn spawn(mut scheduler: Scheduler, mut conn: Connection, max_sleep: Duration) -> Self {
        let (signals, inbox) = mpsc::channel();
        let last_error = Arc::new(Mutex::new(None));
        let errors = Arc::clone(&last_error);
        let thread = std::thread::spawn(move || {
            loop {
                let outcome = scheduler
                    .tick(&mut conn, now_ms())
                    .and_then(|_| scheduler.next_due(&conn));
                let sleep = match outcome {
                    Ok(next) => {
                        *errors.lock().unwrap() = None;
                        next.map_or(max_sleep, |at| {
                            Duration::from_millis(at.saturating_sub(now_ms()).max(0) as u64)
                                .min(max_sleep)
                        })
                    }
                    Err(error) => {
                        *errors.lock().unwrap() = Some(error.to_string());
                        max_sleep
                    }
                };
                match inbox.recv_timeout(sleep) {
                    Ok(Signal::Wake) | Err(RecvTimeoutError::Timeout) => {}
                    Ok(Signal::Stop) | Err(RecvTimeoutError::Disconnected) => {
                        return (scheduler, conn);
                    }
                }
            }
        });
        Self {
            signals,
            last_error,
            thread,
        }
    }

    /// Ticks now, for a product that just armed something earlier than the
    /// driver's next due time.
    pub fn wake(&self) {
        let _ = self.signals.send(Signal::Wake);
    }

    /// The error from the last tick, if it failed. The driver keeps ticking.
    pub fn last_error(&self) -> Option<String> {
        self.last_error.lock().unwrap().clone()
    }

    /// Stops the thread after its current tick and hands back the scheduler
    /// and the connection.
    pub fn stop(self) -> (Scheduler, Connection) {
        let _ = self.signals.send(Signal::Stop);
        self.thread.join().expect("timer driver panicked")
    }
}
