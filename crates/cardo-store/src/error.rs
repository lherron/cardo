//! The error the cardo-store primitives return. [`migrate`](crate::migrate)
//! and [`foreign`](crate::foreign) have their own, and both convert into this
//! one. Each variant has a stable [`Error::code`]
//! (docs/cardo-subscriptions-v1.md §9).

use crate::cursors::Cursor;
use crate::foreign::ForeignError;
use crate::idempotency::IntentState;
use crate::migrate::MigrateError;
use std::fmt;

/// Why a cardo-store call refused or failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The call needs migration `needed` of [`crate::schema()`], and the file
    /// is at `applied`: the product has not run the set, or holds it back.
    SchemaBehind {
        /// The migration version the file is at.
        applied: u32,
        /// The migration version the call needs.
        needed: u32,
    },
    /// The call begins its own transactions and needs a connection in
    /// autocommit.
    InTransaction,
    /// The call must run in a transaction that already holds the write lock
    /// (`BEGIN IMMEDIATE`), so what it reads cannot go stale before it writes.
    NotWriteTransaction,
    /// `cursors::advance` would move a cursor back within its incarnation, or
    /// across incarnations. Only `cursors::reset` may.
    CursorBackwards {
        /// The consumer whose cursor it is.
        consumer: String,
        /// The source the cursor is on.
        source: String,
        /// The stored position.
        from: Cursor,
        /// The refused position.
        to: Cursor,
    },
    /// A delete of `seq` from `source` refused: it is above the retention
    /// fence, the lowest must-see consumer cursor.
    Fenced {
        /// The ledger the row belongs to.
        source: String,
        /// The row that was to be deleted.
        seq: i64,
        /// The highest seq a delete may reach.
        fence: i64,
    },
    /// No cursor is stored for `(consumer, source)`.
    UnknownCursor {
        /// The consumer that was looked up.
        consumer: String,
        /// The source that was looked up.
        source: String,
    },
    /// No idempotency row is stored for `(scope, key)`.
    UnknownKey {
        /// The scope that was looked up.
        scope: String,
        /// The key that was looked up.
        key: String,
    },
    /// The idempotency row is in a state `op` does not apply to.
    IntentState {
        /// The row's scope.
        scope: String,
        /// The row's key.
        key: String,
        /// The state the row is in.
        state: IntentState,
        /// The [`idempotency`](crate::idempotency) call that refused.
        op: &'static str,
    },
    /// The schema check refused: the file is ahead of this binary or its
    /// ledger diverges.
    Migrate(MigrateError),
    /// A read-only open or read of another process's store refused; the code
    /// is the [`ForeignError`]'s own.
    Foreign(ForeignError),
    /// Any other SQLite error.
    Sqlite(rusqlite::Error),
}

impl Error {
    /// The stable code for this error, such as `schema_behind`.
    pub fn code(&self) -> &'static str {
        match self {
            Self::SchemaBehind { .. } => "schema_behind",
            Self::InTransaction => "in_transaction",
            Self::NotWriteTransaction => "not_write_transaction",
            Self::CursorBackwards { .. } => "cursor_backwards",
            Self::Fenced { .. } => "fenced",
            Self::UnknownCursor { .. } => "unknown_cursor",
            Self::UnknownKey { .. } => "unknown_key",
            Self::IntentState { .. } => "intent_state",
            Self::Migrate(_) => "schema_refused",
            Self::Foreign(source) => source.code(),
            Self::Sqlite(_) => "sqlite",
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SchemaBehind { applied, needed } => write!(
                f,
                "cardo-store schema is at migration {applied}; this call needs {needed}"
            ),
            Self::InTransaction => write!(f, "this call needs a connection in autocommit"),
            Self::NotWriteTransaction => write!(
                f,
                "this call needs a transaction that holds the write lock (BEGIN IMMEDIATE)"
            ),
            Self::CursorBackwards {
                consumer,
                source,
                from,
                to,
            } => write!(
                f,
                "cursor {consumer}@{source} cannot advance from {from} to {to}; only a reset moves it back or across incarnations"
            ),
            Self::Fenced { source, seq, fence } => write!(
                f,
                "{source} seq {seq} is above the retention fence at {fence}"
            ),
            Self::UnknownCursor { consumer, source } => {
                write!(f, "no cursor is stored for {consumer}@{source}")
            }
            Self::UnknownKey { scope, key } => {
                write!(f, "no idempotency key {key} in scope {scope}")
            }
            Self::IntentState {
                scope,
                key,
                state,
                op,
            } => write!(f, "{op} does not apply to {scope}/{key} in state {state}"),
            Self::Migrate(source) => write!(f, "{source}"),
            Self::Foreign(source) => write!(f, "{source}"),
            Self::Sqlite(source) => write!(f, "{source}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Migrate(source) => Some(source),
            Self::Foreign(source) => Some(source),
            Self::Sqlite(source) => Some(source),
            _ => None,
        }
    }
}

impl From<rusqlite::Error> for Error {
    fn from(source: rusqlite::Error) -> Self {
        Self::Sqlite(source)
    }
}

impl From<MigrateError> for Error {
    fn from(source: MigrateError) -> Self {
        Self::Migrate(source)
    }
}

impl From<ForeignError> for Error {
    fn from(source: ForeignError) -> Self {
        Self::Foreign(source)
    }
}

/// The result of a cardo-store call.
pub type Result<T> = std::result::Result<T, Error>;
