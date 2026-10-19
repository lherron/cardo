//! The error every cardo-store primitive past C1 returns. Each variant has a
//! stable [`Error::code`] (docs/cardo-subscriptions-v1.md §9).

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
    /// The schema check refused: the file is ahead of this binary or its
    /// ledger diverges.
    Migrate(MigrateError),
    Sqlite(rusqlite::Error),
}

impl Error {
    pub fn code(&self) -> &'static str {
        match self {
            Self::SchemaBehind { .. } => "schema_behind",
            Self::InTransaction => "in_transaction",
            Self::Migrate(_) => "schema_refused",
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
            Self::Migrate(source) => write!(f, "{source}"),
            Self::Sqlite(source) => write!(f, "{source}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Migrate(source) => Some(source),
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

pub type Result<T> = std::result::Result<T, Error>;
