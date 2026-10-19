//! Product-neutral SQLite primitives over a connection the product supplies
//! (docs/explorations/pre-hrc-cardo-gaps.md §5). The crate never opens or owns
//! a database: every primitive takes the product's `rusqlite::Connection` or
//! `Transaction`.
//!
//! - [`migrate`] (C1): the numbered migrations runner.
//! - [`schema()`]: cardo-store's own tables, as one C1 component.
//! - [`timers`] (C5): durable timers and periodic tasks with status.
//! - [`cursors`] (C3): consumer cursors and the durable retention fence.
//! - [`idempotency`] (C4): idempotency keys and intents.
//! - [`retention`] (C7): fenced bounds, chunked deletes and the vacuum drain.

pub mod cursors;
pub mod error;
pub mod idempotency;
pub mod migrate;
mod redproof;
pub mod retention;
pub mod schema;
pub mod timers;

pub use cursors::Cursor;
pub use error::Error;
pub use migrate::{
    LEDGER_TABLE, MigrateError, Migration, Migrations, Mode, Report, SchemaStatus, Step,
};
pub use schema::schema;
