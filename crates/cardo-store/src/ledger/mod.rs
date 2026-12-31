//! The [`LedgerSource`] interface every cursored subscription reads
//! (docs/cardo-subscriptions-v1.md §2), with the reference ledger and its
//! post-commit hub (§2.4), and the conformance kit any implementation runs
//! against itself (§2.3).
//!
//! A source is an append-only, seq-ordered ledger whose seqs are not dense.
//! Every row is read through [`LedgerSource::read_after`]; [`Wake`] is only a
//! hint that new rows may be there, so a missed, coalesced or duplicated wake
//! costs latency and never an event.

pub mod conformance;
#[cfg(feature = "sqlite")]
mod reference;

pub use crate::cursors::Cursor;
#[cfg(feature = "sqlite")]
pub use reference::{Ledger, LedgerHub, LedgerReader};

use crossbeam_channel::{Receiver, Sender, TryRecvError, TrySendError};
use serde_json::{Map, Value};
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Weak};
use std::time::Duration;

/// One row of a ledger.
#[derive(Debug, Clone, PartialEq)]
pub struct LedgerRow {
    /// The row's sequence number.
    pub seq: i64,
    /// The product's name for what the row records.
    pub kind: String,
    /// A JSON object that says what the row is about. It never changes.
    pub identity: Map<String, Value>,
    /// The row's content. It may be compacted in place.
    pub payload: Value,
}

/// One [`LedgerSource::read_after`], answered from one snapshot (invariant 2).
#[derive(Debug, Clone, PartialEq)]
pub struct ReadBatch {
    /// The ledger's incarnation in this snapshot.
    pub incarnation: String,
    /// Exclusive: rows at or below it may be gone (invariant 4).
    pub floor: i64,
    /// Seq-ascending, every seq above `after`.
    pub rows: Vec<LedgerRow>,
    /// Every matching row with `after < seq <= scanned_through` is in `rows`,
    /// and none can become visible later (invariant 3). A subscription may
    /// move its cursor here even when no row was returned.
    pub scanned_through: i64,
}

/// A source the subscription can read, through any process or store.
///
/// The invariants (docs/cardo-subscriptions-v1.md §2.1), which
/// [`conformance::run`] checks:
/// 1. seq strictly increases in commit order, is never reused, and is not
///    dense;
/// 2. `read_after` answers from one consistent snapshot;
/// 3. the batch covers its whole scanned range, and nothing at or below
///    `scanned_through` becomes visible after the read;
/// 4. `floor` is exclusive and never moves backwards within an incarnation;
/// 5. `head` is the highest seq ever allocated and never moves backwards;
/// 6. a payload may be compacted, but `seq`, `kind` and `identity` never
///    change;
/// 7. the incarnation changes only when the ledger is replaced;
/// 8. the filter is source-defined JSON, compared only for equality;
/// 9. [`fence_database`](LedgerSource::fence_database) names the file whose
///    consumer cursors the source's deletes honour.
pub trait LedgerSource: Send + Sync {
    /// The source's stable name. Cursors are stored under it.
    fn source(&self) -> &str;
    /// The ledger's current incarnation (invariant 7).
    fn incarnation(&self) -> Result<String, SourceError>;
    /// The highest seq ever allocated (invariant 5).
    fn head(&self) -> Result<i64, SourceError>;
    /// The exclusive lower bound of retained rows (invariant 4).
    fn floor(&self) -> Result<i64, SourceError>;
    /// Reads the rows above `after` that match `filter`, at most `limit`,
    /// from one snapshot.
    fn read_after(
        &self,
        after: i64,
        filter: &Value,
        limit: usize,
    ) -> Result<ReadBatch, SourceError>;
    /// A coalescing hint; [`Wake::never`] when the source has no push.
    fn wake(&self) -> Wake;
    /// `None`: the source has no delete authority that honours a fence, so it
    /// admits no must-see consumers.
    fn fence_database(&self) -> Option<PathBuf>;
}

/// Why a source could not answer.
#[derive(Debug)]
#[non_exhaustive]
pub enum SourceError {
    /// The source can't answer now; a subscription retries with backoff.
    Unavailable(String),
    /// The filter isn't one this source defines.
    Filter(String),
    /// A cardo-store refusal, such as `schema_behind`.
    #[cfg(feature = "sqlite")]
    Store(crate::Error),
}

impl SourceError {
    /// The stable code: `source_unavailable`, `invalid_filter`, or the store
    /// error's own.
    pub fn code(&self) -> &'static str {
        match self {
            Self::Unavailable(_) => "source_unavailable",
            Self::Filter(_) => "invalid_filter",
            #[cfg(feature = "sqlite")]
            Self::Store(source) => source.code(),
        }
    }
}

impl fmt::Display for SourceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(message) => write!(f, "ledger source unavailable: {message}"),
            Self::Filter(message) => write!(f, "invalid ledger filter: {message}"),
            #[cfg(feature = "sqlite")]
            Self::Store(source) => write!(f, "{source}"),
        }
    }
}

impl std::error::Error for SourceError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            #[cfg(feature = "sqlite")]
            Self::Store(source) => Some(source),
            _ => None,
        }
    }
}

#[cfg(feature = "sqlite")]
impl From<crate::Error> for SourceError {
    fn from(source: crate::Error) -> Self {
        Self::Store(source)
    }
}

#[cfg(feature = "sqlite")]
impl From<rusqlite::Error> for SourceError {
    fn from(source: rusqlite::Error) -> Self {
        Self::Store(source.into())
    }
}

/// "Rows through this seq are committed": a hint of capacity 1 that holds
/// only the latest value (docs/cardo-subscriptions-v1.md §2.2).
pub struct Wake {
    receiver: Receiver<i64>,
    _alive: Option<Arc<()>>,
}

impl Wake {
    /// A pair whose [`Waker`] side the source keeps.
    pub fn pair() -> (Waker, Wake) {
        let (sender, receiver) = crossbeam_channel::bounded(1);
        let alive = Arc::new(());
        let waker = Waker {
            sender,
            drain: receiver.clone(),
            alive: Arc::downgrade(&alive),
        };
        (
            waker,
            Wake {
                receiver,
                _alive: Some(alive),
            },
        )
    }

    /// For a source that has no push; the subscription's poll carries it.
    pub fn never() -> Self {
        Self {
            receiver: crossbeam_channel::never(),
            _alive: None,
        }
    }

    /// For `crossbeam_channel::select!` beside other channels.
    pub fn receiver(&self) -> &Receiver<i64> {
        &self.receiver
    }

    /// The latest announced seq, if one is waiting.
    pub fn try_take(&self) -> Option<i64> {
        self.receiver.try_recv().ok()
    }

    /// Waits up to `timeout` for an announcement.
    pub fn wait(&self, timeout: Duration) -> Option<i64> {
        self.receiver.recv_timeout(timeout).ok()
    }
}

/// The source's side of a [`Wake`].
pub struct Waker {
    sender: Sender<i64>,
    drain: Receiver<i64>,
    alive: Weak<()>,
}

impl Waker {
    /// Replaces a waiting value with `seq`, or with the waiting value when it
    /// is higher, so a coalesced wake never goes backwards. `false` once the
    /// [`Wake`] is dropped.
    pub fn notify(&self, seq: i64) -> bool {
        if self.alive.strong_count() == 0 {
            return false;
        }
        let mut value = seq;
        loop {
            match self.sender.try_send(value) {
                Ok(()) => return true,
                Err(TrySendError::Full(_)) => match self.drain.try_recv() {
                    Ok(waiting) => value = value.max(waiting),
                    Err(TryRecvError::Empty) => {}
                    Err(TryRecvError::Disconnected) => return false,
                },
                Err(TrySendError::Disconnected(_)) => return false,
            }
        }
    }

    /// Whether the [`Wake`] still exists.
    pub fn is_alive(&self) -> bool {
        self.alive.strong_count() > 0
    }
}
