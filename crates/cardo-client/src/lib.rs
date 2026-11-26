//! The cardo developer CLI's live-kernel operations for Rust products.
//!
//! Functions take an explicit registry root and address and return values
//! without printing. Use exit_code only to adopt cardo's CLI codes.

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

/// Shared implementation used by the cardo binary, including its other verbs.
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
