//! Durable SQLite primitives for programs that must not lose or repeat work:
//! consumer cursors, idempotency keys, timers, an append-only ledger and the
//! subscriptions that read it.
//!
//! Most products don't need this crate directly. `cardo-app` opens a managed
//! [`Store`] for a kernel and hands it to its handlers and services. Use
//! `cardo-store` itself when you own the SQLite connection, or when you want
//! these primitives without running a kernel: it doesn't depend on one.
//!
//! The primitives work on the `rusqlite` connection or transaction you pass,
//! so their rows commit with your own. They need cardo-store's tables, which
//! [`schema()`] creates beside yours. Two parts open files themselves:
//! [`Store`], and [`foreign`], which reads a store another process owns.
//!
//! # Example
//!
//! An idempotency key stops a retried request from charging twice. A claim is
//! committed before the effect, and its result after.
//!
//! ```
//! use cardo_store::idempotency::{self, Claim};
//! use cardo_store::{Mode, schema};
//! use rusqlite::Connection;
//! use serde_json::json;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let mut conn = Connection::open_in_memory()?;
//! schema().migrate(&mut conn, Mode::Apply)?;
//!
//! // The first request claims the key and records that it is about to act.
//! let tx = conn.transaction()?;
//! let claim = idempotency::claim(&tx, "charges", "order-17", &json!({}), None)?;
//! assert_eq!(claim, Claim::Fresh);
//! idempotency::begin_attempt(&tx, "charges", "order-17")?;
//! tx.commit()?;
//!
//! // Charge the card here, outside any transaction. Then store the result.
//! let tx = conn.transaction()?;
//! idempotency::complete(&tx, "charges", "order-17", &json!({"cents": 1200}))?;
//! tx.commit()?;
//!
//! // A retry gets the stored result and charges nothing.
//! let tx = conn.transaction()?;
//! let claim = idempotency::claim(&tx, "charges", "order-17", &json!({}), None)?;
//! assert_eq!(claim, Claim::Done(json!({"cents": 1200})));
//! # Ok(())
//! # }
//! ```
//!
//! # Modules
//!
//! - [`migrate`]: the numbered migrations runner.
//! - [`schema()`]: cardo-store's own tables, as one component for that runner.
//! - [`managed`]: [`Store`], one database shared by a kernel's handlers.
//! - [`idempotency`]: idempotency keys and intents.
//! - [`timers`]: durable timers and periodic tasks with status.
//! - [`ledger`]: the [`LedgerSource`](ledger::LedgerSource) interface with its
//!   conformance kit, and the reference ledger with its post-commit hub.
//! - [`cursors`]: consumer cursors and the durable retention fence.
//! - [`subscribe`]: cursored subscriptions in their two effect modes, and
//!   [`next_step`](subscribe::next_step), the one cursor rule.
//! - [`retention`]: fenced bounds, chunked deletes and the vacuum drain.
//! - [`foreign`]: the safe read-only open of a store another process owns.
//!
//! The rules are in `docs/cardo-store-v1.md` and
//! `docs/cardo-subscriptions-v1.md`.

pub mod cursors;
#[cfg(feature = "sqlite")]
pub mod error;
#[cfg(feature = "sqlite")]
pub mod foreign;
#[cfg(feature = "sqlite")]
pub mod idempotency;
pub mod ledger;
pub mod managed;
#[cfg(feature = "sqlite")]
pub mod migrate;
pub use managed::Store;
mod redproof;
#[cfg(feature = "sqlite")]
pub mod retention;
#[cfg(feature = "sqlite")]
pub mod schema;
#[cfg(feature = "sqlite")]
pub mod subscribe;
/// Cursor advancement and cause propagation also serve non-SQLite sources.
#[cfg(not(feature = "sqlite"))]
pub mod subscribe {
    mod cause;
    mod status;
    mod step;
    pub use cause::{cause, current_cause};
    pub use status::*;
    pub use step::{Position, Reset, ResetReason, Step, StepSpec, next_step};
}
#[cfg(feature = "sqlite")]
pub mod timers;

pub use cursors::Cursor;
#[cfg(feature = "sqlite")]
pub use error::Error;
#[cfg(feature = "sqlite")]
pub use migrate::{
    LEDGER_TABLE, MigrateError, Migration, Migrations, Mode, Report, SchemaStatus, Step,
};
#[cfg(feature = "sqlite")]
pub use schema::schema;
pub use subscribe::SubscriptionClass;
