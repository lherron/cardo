//! The error every cardo-store primitive past C1 returns. Each variant has a
//! stable [`Error::code`] (docs/cardo-subscriptions-v1.md §9).

use crate::cursors::Cursor;
use crate::foreign::ForeignError;
use crate::idempotency::IntentState;
use crate::migrate::MigrateError;
use std::fmt;

#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The call needs migration `needed` of [`crate::schema()`], and the file
    /// is at `applied`: the product has not run the set, or holds it back.
    SchemaBehind {
        applied: u32,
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
        consumer: String,
        source: String,
        from: Cursor,
        to: Cursor,
    },
    /// A delete of `seq` from `source` refused: it is above the retention
    /// fence, the lowest must-see consumer cursor.
    Fenced {
        source: String,
        seq: i64,
        fence: i64,
    },
    /// No C3 cursor is stored for `(consumer, source)`.
    UnknownCursor {
        consumer: String,
        source: String,
    },
    /// No C4 row is stored for `(scope, key)`.
    UnknownKey {
        scope: String,
        key: String,
    },
    /// The C4 row is in a state `op` does not apply to.
    IntentState {
        scope: String,
        key: String,
        state: IntentState,
        op: &'static str,
    },
    /// The schema check refused: the file is ahead of this binary or its
    /// ledger diverges.
    Migrate(MigrateError),
    /// A B7 open or read of a store the product doesn't own refused; the code
    /// is the [`ForeignError`]'s own.
    Foreign(ForeignError),
    Sqlite(rusqlite::Error),
}

impl Error {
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

pub type Result<T> = std::result::Result<T, Error>;
