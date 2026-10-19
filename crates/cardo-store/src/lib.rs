//! Product-neutral SQLite primitives over a connection the product supplies
//! (docs/explorations/pre-hrc-cardo-gaps.md §5). The crate never opens or owns
//! a database: every primitive takes the product's `rusqlite::Connection` or
//! `Transaction`.
//!
//! - [`migrate`] (C1): the numbered migrations runner.

pub mod migrate;

pub use migrate::{
    LEDGER_TABLE, MigrateError, Migration, Migrations, Mode, Report, SchemaStatus, Step,
};
