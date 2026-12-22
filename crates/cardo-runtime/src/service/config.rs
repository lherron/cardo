//! The owner's sizes and bounds, and their defaults.

use serde::{Deserialize, Serialize};
use std::num::NonZeroUsize;

/// The default bound on the event lines in one ring lane
/// (`docs/cardo-wire-v3.md` §11).
pub const DEFAULT_RING_EVENTS: usize = 4096;
/// The default bound on one ring lane's serialised bytes: 32 MiB.
pub const DEFAULT_RING_BYTES: usize = 32 * 1024 * 1024;
/// Maximum serialized payload bytes queued by one live subscriber.
pub const DEFAULT_SUBSCRIPTION_BYTES: usize = 32 * 1024 * 1024;

/// The owner's sizes and bounds, fixed when it starts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeConfig {
    /// The most commands admitted and not yet answered, and the length of the
    /// owner's input queue. At the bound a request is refused
    /// `command_capacity`.
    pub command_capacity: usize,
    /// The most changes queued per subscriber; 0 is treated as 1.
    pub subscription_capacity: usize,
    /// Serialized payload bytes queued per subscriber, in addition to the
    /// event count bound. Query queues charge attached old nodes as well as
    /// the event line. Exceeding either bound ends the live stream.
    pub subscription_bytes: usize,
    /// How many finished commands the owner remembers, so that a late cancel is
    /// answered [`CancelOutcome::AlreadyTerminal`](super::CancelOutcome::AlreadyTerminal).
    pub terminal_tombstone_capacity: NonZeroUsize,
    /// Milliseconds between polls of the adapter when no wake or adapter
    /// deadline comes first; 0 is treated as 1.
    pub control_poll_millis: u64,
    /// The most event lines kept in one lane of the event ring
    /// (`docs/cardo-wire-v3.md` §11). The oldest line is evicted at either bound.
    pub ring_events: usize,
    /// The most serialised bytes kept in one ring lane.
    pub ring_bytes: usize,
}
