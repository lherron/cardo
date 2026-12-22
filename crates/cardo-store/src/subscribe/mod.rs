//! Cursored subscriptions (docs/cardo-subscriptions-v1.md §5).
//!
//! A cursored subscription reads a [`LedgerSource`] from its stored cursor and
//! never skips: every row comes through `read_after`, the wake is only a
//! hint, and a burst only means the following reads return full batches. Its
//! driver runs on its own thread and owns the product's store connection, so
//! neither its start nor its catch-up holds up the rest of the product's
//! start (§5.1). The product registers it again at every start; it resumes
//! from its stored cursor, whose incarnation is the ledger's.
//!
//! Two effect modes:
//! - [`subscribe_db`]: the handler's effect and the cursor commit in one
//!   transaction (§5.3).
//! - [`subscribe_external`]: claim, then a recorded attempt, then perform,
//!   then settle each row with the cursor (§5.5), with a reconciler for the
//!   intents behind the cursor.
//!
//! The cursor rule itself is [`next_step`], which ledger-backed ingest calls
//! with its own cursor.
//!
//! A [`SubscriptionRegistry`] given to either constructor lists the
//! subscription while it runs (§7); its [`report`](SubscriptionRegistry::report)
//! is what a kernel's `subscriptions.status` answers.

mod cause;
mod driver;
mod external;
mod registry;
mod status;
mod step;

pub use cause::{cause, current_cause};
pub use registry::{Dormant, Entry, Fence, HolderState, Report, SubscriptionRegistry, Watched};
pub use status::{
    EffectMode, Failed, LastError, Resets, Skipped, SubscriptionClass, SubscriptionState,
    SubscriptionStatus, UncertainCounts,
};
pub use step::{Position, Reset, ResetReason, Step, StepSpec, next_step};

use crate::cursors::{Cursor, OnReset, Start};
use crate::ledger::{LedgerRow, LedgerSource, SourceError};
use crossbeam_channel::Sender;
use rusqlite::{Connection, Transaction};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// A cursored subscription's declaration (docs/cardo-subscriptions-v1.md
/// §5.1).
#[derive(Debug, Clone, PartialEq)]
pub struct Cursored {
    /// The consumer's name. With the source's, it names the stored cursor.
    pub consumer: String,
    /// Source-defined; a change from the stored filter is a reset.
    pub filter: Value,
    /// Holds the source's retention fence (docs/cardo-subscriptions-v1.md §3).
    /// Needs the store to be the source's fence database.
    pub must_see: bool,
    /// Where a consumer with no stored cursor starts.
    pub start: Start,
    /// What to do when the cursor can't resume.
    pub on_reset: OnReset,
    /// The most rows per read, at least 1; default 200.
    pub batch: usize,
    /// The safety net when no wake arrives; default 1 s.
    pub poll: Duration,
    /// External mode: the bound on each perform or evidence; default 30 s.
    pub effect_timeout: Duration,
    /// External mode: the reconciler's interval; default 60 s.
    pub reconcile_every: Duration,
    /// External mode: how long an intent may stay uncertain; default 24 h.
    pub uncertain_ttl: Duration,
    /// The first retry delay after an error, doubling to `backoff_max`; a
    /// wake resets it. Default 1 s.
    pub backoff: Duration,
    /// The longest retry delay; default 60 s.
    pub backoff_max: Duration,
}

impl Cursored {
    /// Every field at its default: filter `{}`, not must-see, from the
    /// earliest retained row, resetting from the floor.
    pub fn new(consumer: impl Into<String>) -> Self {
        Self {
            consumer: consumer.into(),
            filter: json!({}),
            must_see: false,
            start: Start::Earliest,
            on_reset: OnReset::FromFloor,
            batch: 200,
            poll: Duration::from_secs(1),
            effect_timeout: Duration::from_secs(30),
            reconcile_every: Duration::from_secs(60),
            uncertain_ttl: Duration::from_secs(24 * 60 * 60),
            backoff: Duration::from_secs(1),
            backoff_max: Duration::from_secs(60),
        }
    }

    pub(crate) fn step_spec(&self) -> StepSpec {
        StepSpec {
            filter: self.filter.clone(),
            start: self.start,
            on_reset: self.on_reset,
            limit: self.batch,
        }
    }
}

/// A handler's refusal: the transaction rolls back and the batch is retried
/// with backoff.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandlerError {
    /// The product's code, reported as `last_error.code`.
    pub code: String,
    /// What went wrong, for a person to read.
    pub message: String,
}

impl HandlerError {
    /// An error with this code and message.
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
}

impl fmt::Display for HandlerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for HandlerError {}

impl From<crate::Error> for HandlerError {
    fn from(error: crate::Error) -> Self {
        Self::new(error.code(), error.to_string())
    }
}

impl From<rusqlite::Error> for HandlerError {
    fn from(error: rusqlite::Error) -> Self {
        crate::Error::from(error).into()
    }
}

/// What a DB-only handler did with one row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// The row was handled.
    Advance,
    /// The row needed nothing. The cursor moves past it as for `Advance`.
    Skip,
    /// The handler wrote down an ambiguity it found in the source. The cursor
    /// moves past the row, and status counts it.
    Uncertain {
        /// What was ambiguous. The driver doesn't store it.
        reason: String,
    },
}

/// The handler of a DB-only subscription (docs/cardo-subscriptions-v1.md
/// §5.3): effect and cursor commit together.
pub trait DbHandler: Send {
    /// One outcome per row, for a prefix of `rows`, in order. A shorter
    /// vector is an early return: the cursor stops at the last handled row.
    /// An empty one commits nothing, and the batch is read again after the
    /// next wake or poll.
    /// `incarnation` is the batch's, so a row the handler writes can carry
    /// its row's ledger-form [`cause`] (`docs/cardo-wire-v3.md` §18).
    fn handle(
        &mut self,
        tx: &Transaction<'_>,
        rows: &[LedgerRow],
        incarnation: &str,
    ) -> Result<Vec<Outcome>, HandlerError>;
    /// The consumer is about to restart from `reset.from`; in the transaction
    /// that moves its cursor.
    fn reset(&mut self, tx: &Transaction<'_>, reset: &Reset) -> Result<(), HandlerError>;
}

/// What an external-mode handler wants done with one row.
pub enum Intend<I> {
    /// No effect: the cursor moves past the row.
    Skip,
    /// Perform an effect. `key` is derived from the row and includes the
    /// ledger's incarnation (docs/cardo-subscriptions-v1.md §4); `correlation`
    /// is a JSON object.
    Effect {
        /// The idempotency key the target dedupes on.
        key: String,
        /// Ids that identify the work, stored with the key.
        correlation: Value,
        /// What `perform` and `evidence` will be given.
        intent: I,
    },
}

/// What is known about an effect after it was performed or looked up.
#[derive(Debug, Clone, PartialEq)]
pub enum Evidence {
    /// It happened. The value is stored as the key's result.
    Landed(Value),
    /// It didn't happen, so performing it is safe.
    NotWritten,
    /// It can't be told, for this reason. The row becomes uncertain.
    Unknown(String),
}

/// The handler of an external-mode subscription
/// (docs/cardo-subscriptions-v1.md §5.5), for a target that answers promptly
/// and dedupes on the key. Its idempotency scope is the consumer name, and
/// each intent is stored in its row's correlation under `intent`.
pub trait ExternalHandler: Send {
    /// What the handler needs to perform one effect. It is stored as JSON.
    type Intent: Serialize + DeserializeOwned;
    /// In the transaction: skip the row, or an intent keyed from it. `at` is
    /// the row's position, `{incarnation, seq}` of the batch it was read in,
    /// so a key derived from it can include the incarnation.
    fn intend(
        &mut self,
        tx: &Transaction<'_>,
        row: &LedgerRow,
        at: &Cursor,
    ) -> Result<Intend<Self::Intent>, HandlerError>;
    /// Performs the effect, outside any transaction. The driver sets
    /// `deadline` but can't enforce it, so the handler must return by then. It
    /// runs in its row's cause scope ([`current_cause`]), so a kernel command
    /// it sends on this thread carries the row as its cause
    /// (`docs/cardo-wire-v3.md` §18).
    fn perform(&mut self, intent: &Self::Intent, deadline: Instant) -> Evidence;
    /// Finds out whether an effect happened, by `deadline`: for an intent
    /// found in flight on replay, or by the reconciler.
    fn evidence(&mut self, intent: &Self::Intent, deadline: Instant) -> Evidence;
    /// An uncertain intent reached its terminal; tell the sender.
    fn expired(
        &mut self,
        tx: &Transaction<'_>,
        intent: &Self::Intent,
        reason: &str,
    ) -> Result<(), HandlerError>;
    /// The consumer is about to restart from `reset.from`; in the transaction
    /// that moves its cursor.
    fn reset(&mut self, tx: &Transaction<'_>, reset: &Reset) -> Result<(), HandlerError>;
}

/// Why a subscription, a watch or a `skip_through` refused or failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum SubscribeError {
    /// A must-see subscription whose store isn't the source's fence database
    /// (docs/cardo-subscriptions-v1.md §3).
    MustSeeCrossDatabase {
        /// The store connection's main file; `None` for a database with no
        /// file.
        store: Option<PathBuf>,
        /// The source's fence database, if it has one.
        fence_database: Option<PathBuf>,
    },
    /// The store connection is inside a transaction.
    InTransaction,
    /// The declaration has a zero batch, or the source is already watched.
    InvalidSpec(String),
    /// The driver isn't running.
    Stopped,
    /// A `skip_through` the driver refused.
    Refused {
        /// The stable code, such as `ahead_of_head`.
        code: String,
        /// What was refused, for a person to read.
        message: String,
    },
    /// The source could not answer a `skip_through`, or
    /// [`Store`](crate::Store) could not open the driver's connection.
    Source(SourceError),
    /// The driver or watcher thread could not start.
    Spawn(std::io::Error),
}

impl SubscribeError {
    /// The stable code for this error, such as `must_see_cross_database`.
    pub fn code(&self) -> &str {
        match self {
            Self::MustSeeCrossDatabase { .. } => "must_see_cross_database",
            Self::InTransaction => "in_transaction",
            Self::InvalidSpec(_) => "invalid_spec",
            Self::Stopped => "stopped",
            Self::Refused { code, .. } => code,
            Self::Source(source) => source.code(),
            Self::Spawn(_) => "spawn",
        }
    }
}

impl fmt::Display for SubscribeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MustSeeCrossDatabase {
                store,
                fence_database,
            } => write!(
                f,
                "a must-see subscription needs its store ({store:?}) to be the source's fence database ({fence_database:?})"
            ),
            Self::InTransaction => write!(f, "the store connection must be in autocommit"),
            Self::InvalidSpec(message) => write!(f, "invalid subscription: {message}"),
            Self::Stopped => write!(f, "the subscription's driver is not running"),
            Self::Refused { code, message } => write!(f, "{code}: {message}"),
            Self::Source(source) => write!(f, "{source}"),
            Self::Spawn(source) => write!(f, "could not start the driver thread: {source}"),
        }
    }
}

impl std::error::Error for SubscribeError {}

/// Starts a DB-only subscription on its own driver thread, which owns
/// `store`. `registry` lists it while it runs.
pub fn subscribe_db<S: LedgerSource + 'static, H: DbHandler + 'static>(
    source: Arc<S>,
    store: Connection,
    spec: Cursored,
    handler: H,
    registry: Option<SubscriptionRegistry>,
) -> Result<CursoredHandle, SubscribeError> {
    driver::spawn(source, store, spec, driver::DbEffects(handler), registry)
}

/// Starts an external-mode subscription on its own driver thread,
/// which owns `store`. `registry` lists it while it runs.
pub fn subscribe_external<S: LedgerSource + 'static, H: ExternalHandler + 'static>(
    source: Arc<S>,
    store: Connection,
    spec: Cursored,
    handler: H,
    registry: Option<SubscriptionRegistry>,
) -> Result<CursoredHandle, SubscribeError> {
    driver::spawn(
        source,
        store,
        spec,
        external::ExternalEffects::new(handler),
        registry,
    )
}

pub(crate) enum Control {
    Stop,
    SkipThrough {
        seq: i64,
        reason: String,
        reply: Sender<Result<Vec<i64>, SubscribeError>>,
    },
}

/// A running cursored subscription. Dropping it stops the driver.
pub struct CursoredHandle {
    status: Arc<Mutex<SubscriptionStatus>>,
    control: Sender<Control>,
    thread: Option<JoinHandle<()>>,
}

impl CursoredHandle {
    /// What the driver last reported.
    pub fn status(&self) -> SubscriptionStatus {
        driver::lock(&self.status).clone()
    }

    /// Finishes or rolls back the current batch, then joins the driver.
    pub fn stop(mut self) -> SubscriptionStatus {
        self.join();
        self.status()
    }

    /// The way past a row whose handler always fails
    /// (docs/cardo-subscriptions-v1.md §5.4): commits the cursor at `seq` and
    /// returns the seqs of the matching rows it passed over. Status counts
    /// them under `uncertain.reported` and keeps `reason` in `last_skip`. A
    /// `seq` at or below the cursor does nothing.
    pub fn skip_through(&self, seq: i64, reason: &str) -> Result<Vec<i64>, SubscribeError> {
        let (reply, answer) = crossbeam_channel::bounded(1);
        self.control
            .send(Control::SkipThrough {
                seq,
                reason: reason.to_owned(),
                reply,
            })
            .map_err(|_| SubscribeError::Stopped)?;
        answer.recv().map_err(|_| SubscribeError::Stopped)?
    }

    fn join(&mut self) {
        if let Some(thread) = self.thread.take() {
            let _ = self.control.send(Control::Stop);
            let _ = thread.join();
        }
    }
}

impl Drop for CursoredHandle {
    fn drop(&mut self) {
        self.join();
    }
}
