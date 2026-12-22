//! Find running cardo kernels and call their operations from Rust.
//!
//! Use this crate when your program is a client of a kernel in another
//! process: a product's own command line, a test, or a tool that lists the
//! kernels on a machine. The `cardo` CLI is built on it. Code that runs inside
//! a kernel doesn't need it: a handler or a service gets its graphs from
//! `cardo-app`.
//!
//! Every function takes the root whose kernel registry it reads and the
//! [`Address`] of a kernel, opens its own connection, and returns a value or a
//! [`Failure`]. Nothing is printed. [`exit_code`] maps a failure to the `cardo`
//! CLI's exit status, for a command line that wants the same codes.
//!
//! ```
//! use cardo_client::{Address, Failure};
//! use std::time::Duration;
//!
//! // A kernel to talk to, on a scratch root. Yours is already running.
//! let kernel = cardo_app::test::start(cardo_app::App::new("notes")).ok().unwrap();
//! let root = &kernel.paths.root;
//!
//! let notes = Address::parse("notes")?;
//! assert_eq!(cardo_client::mounts(root, false)[0].mount, "notes");
//! assert_eq!(cardo_client::status(root, &notes)?["live"], true);
//!
//! // `call` takes any operation the kernel declares; `describe` shows one.
//! let health = cardo_client::call(root, &notes, "kernel.health", Default::default(), None)?;
//! assert_eq!(health.reply.result["ok"], true);
//!
//! cardo_client::stop(root, &notes, Duration::from_secs(10))?;
//! assert!(matches!(cardo_client::status(root, &notes), Err(Failure::NotLive { .. })));
//! # Ok::<(), Failure>(())
//! ```

mod address;
mod failure;
mod fence;
mod operations;
mod registry;
mod session;
mod wire;

pub use address::Address;
pub use failure::{Failure, Refusal, Violation, exit_code};
pub use fence::Fence;
pub use operations::{
    CallResult, Card, Declaration, GraphRead, Mount, MountOwner, Stopped, call, card, describe,
    get, mounts, query, status, stop,
};
pub use wire::Reply;

use session::Session;

/// The pieces the `cardo` binary shares with this crate. Not a stable API.
#[doc(hidden)]
pub mod cli {
    pub use super::failure::{
        EXIT_NOT_LIVE, EXIT_REFUSED, EXIT_TIME, EXIT_UNKNOWN, EXIT_USAGE, refusal, unknown_effect,
    };
    pub use super::operations::{
        execute_call, log_path, paths, prepare_call, session_card, session_describe, session_get,
        session_query, stop_kernel,
    };
    pub use super::registry::{list, not_live, read};
    pub use super::session::Session;
    pub use super::wire::{Conn, DEFAULT_WAIT, HOLD_GRACE, Lost, Reply, hold_wait, split};
}
