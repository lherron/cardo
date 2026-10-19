//! Product-neutral SQLite primitives over a connection the product supplies
//! (docs/explorations/pre-hrc-cardo-gaps.md §5). The crate never opens or owns
//! a database: every primitive takes the product's `rusqlite::Connection` or
//! `Transaction`.
//!
//! - [`migrate`] (C1): the numbered migrations runner.
//! - [`schema()`]: cardo-store's own tables, as one C1 component.
//! - [`timers`] (C5): durable timers and periodic tasks with status.

pub mod error;
pub mod migrate;
pub mod schema;
pub mod timers;

pub use error::Error;
pub use migrate::{
    LEDGER_TABLE, MigrateError, Migration, Migrations, Mode, Report, SchemaStatus, Step,
};
pub use schema::schema;
