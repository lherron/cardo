//! Product-neutral SQLite primitives over a connection the product supplies
//! (docs/cardo-subscriptions-v1.md §1). The crate never opens or owns
//! the product's database unless asked through [`Store`]: primitives take the product's
//! `rusqlite::Connection` or `Transaction`. [`foreign`] opens another store,
//! read-only, of a store another process owns.
//!
//! - [`migrate`] (C1): the numbered migrations runner.
//! - [`schema()`]: cardo-store's own tables, as one C1 component.
//! - [`timers`] (C5): durable timers and periodic tasks with status.
//! - [`cursors`] (C3): consumer cursors and the durable retention fence.
//! - [`idempotency`] (C4): idempotency keys and intents.
//! - [`retention`] (C7): fenced bounds, chunked deletes and the vacuum drain.
//! - [`foreign`] (B7): the safe read-only open of a store the product doesn't
//!   own.
//! - [`ledger`] (S1, S2): the `LedgerSource` interface and its conformance
//!   kit, and the reference ledger with its post-commit hub.
//! - [`subscribe`] (S3): cursored subscriptions in their two effect modes,
//!   and [`next_step`](subscribe::next_step), the one cursor rule.

pub mod cursors;
pub mod error;
pub mod foreign;
pub mod idempotency;
pub mod ledger;
pub mod managed;
pub mod migrate;
pub use managed::Store;
mod redproof;
pub mod retention;
pub mod schema;
pub mod subscribe;
pub mod timers;

pub use cursors::Cursor;
pub use error::Error;
pub use migrate::{
    LEDGER_TABLE, MigrateError, Migration, Migrations, Mode, Report, SchemaStatus, Step,
};
pub use schema::schema;
pub use subscribe::SubscriptionClass;
