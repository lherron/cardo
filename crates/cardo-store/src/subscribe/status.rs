//! What a running cursored subscription reports (docs/cardo-subscriptions-v1.md
//! §7): the fields its driver owns. The registry projects these into a
//! kernel's discovery and `subscriptions.status`.

use super::step::ResetReason;
use crate::cursors::Cursor;
use serde_json::Value;
use std::time::SystemTime;

/// The two subscription classes (docs/cardo-subscriptions-v1.md §7). The
/// kernel's `subscribe`, `resume` and the wire's `events.subscribe` are
/// [`Live`](Self::Live): a bounded queue that ends with one `Lagged` on
/// overflow. A [`Cursored`](Self::Cursored) subscription resumes from its
/// committed cursor and never skips.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SubscriptionClass {
    /// The kernel's own change stream, which is lossy by design.
    Live,
    /// A subscription that resumes a ledger from its committed cursor.
    Cursored,
}

impl SubscriptionClass {
    /// The stable text: `live` or `cursored`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Cursored => "cursored",
        }
    }
}

/// The effect mode a cursored subscription was started in
/// (docs/cardo-subscriptions-v1.md §5.3, §5.5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EffectMode {
    /// The effect and the cursor commit in one transaction.
    Db,
    /// The effect happens outside the store, under an idempotency key.
    External,
}

impl EffectMode {
    /// The stable text: `db` or `external`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Db => "db",
            Self::External => "external",
        }
    }
}

/// What a driver is doing now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SubscriptionState {
    /// From start until the cursor reaches `catch_up_target`.
    CatchingUp,
    /// Handling a batch.
    Running,
    /// Caught up, waiting on the wake or the poll.
    Waiting,
    /// Retrying after `last_error`.
    Backoff,
    /// Stopped by the driver itself; `SubscriptionStatus::failure` says why.
    Failed,
    /// Stopped by its handle.
    Stopped,
}

impl SubscriptionState {
    /// The stable text, such as `catching_up`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CatchingUp => "catching_up",
            Self::Running => "running",
            Self::Waiting => "waiting",
            Self::Backoff => "backoff",
            Self::Failed => "failed",
            Self::Stopped => "stopped",
        }
    }
}

/// The latest error a driver recorded.
#[derive(Debug, Clone, PartialEq)]
pub struct LastError {
    /// The stable code: a handler's own, a source's or a store's.
    pub code: String,
    /// The error's text.
    pub message: String,
    /// When it was recorded.
    pub at: SystemTime,
}

/// The resets a driver has applied since it started.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Resets {
    /// How many there were.
    pub count: u64,
    /// Why the latest one was needed.
    pub last_reason: Option<ResetReason>,
}

/// Effects whose outcome is or was unknown.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct UncertainCounts {
    /// External mode: this driver's idempotency rows now `uncertain`.
    pub open: u64,
    /// External mode: uncertain intents the reconciler expired.
    pub expired: u64,
    /// External mode: effects the reconciler performed again, out of order,
    /// on evidence that nothing was written.
    pub redone: u64,
    /// `Outcome::Uncertain` from a DB-only handler, and rows passed over by
    /// `skip_through`.
    pub reported: u64,
}

/// Why a driver stopped itself.
#[derive(Debug, Clone, PartialEq)]
pub struct Failed {
    /// `reset_required` under `on_reset: Fail`, or `panicked`.
    pub code: String,
    /// Why the cursor needed a reset; `None` when the driver panicked.
    pub reason: Option<ResetReason>,
}

/// The last `CursoredHandle::skip_through`.
#[derive(Debug, Clone, PartialEq)]
pub struct Skipped {
    /// The position the cursor was moved to.
    pub through: Cursor,
    /// The reason the caller gave.
    pub reason: String,
    /// The seqs of the matching rows passed over.
    pub seqs: Vec<i64>,
}

/// What a running cursored subscription reports.
#[derive(Debug, Clone, PartialEq)]
pub struct SubscriptionStatus {
    /// The consumer's name.
    pub consumer: String,
    /// The name of the source it reads.
    pub source: String,
    /// Always [`Cursored`](SubscriptionClass::Cursored).
    pub class: SubscriptionClass,
    /// The effect mode it was started in.
    pub mode: EffectMode,
    /// The filter it was declared with.
    pub filter: Value,
    /// Whether it was declared must-see.
    pub must_see: bool,
    /// The committed cursor, once the start transaction has committed.
    pub cursor: Option<Cursor>,
    /// The source's head when last observed; `None` before that, or when the
    /// source could not answer.
    pub head: Option<i64>,
    /// The source's floor, under the same rule as `head`.
    pub floor: Option<i64>,
    /// `head - cursor.seq`, when `head` is known: a seq distance, not a row
    /// count.
    pub behind: Option<i64>,
    /// What the driver is doing now.
    pub state: SubscriptionState,
    /// Why the driver stopped itself; `None` unless `state` is `Failed`.
    pub failure: Option<Failed>,
    /// True from the start or a reset until the cursor reaches
    /// `catch_up_target`.
    pub catching_up: bool,
    /// The source's head sampled at the start and again after each reset.
    pub catch_up_target: Option<Cursor>,
    /// When the driver last committed its position: at the start, after a
    /// batch, or for a reset or a cursor-only move.
    pub last_batch_at: Option<SystemTime>,
    /// The latest error. It stays after the driver recovers.
    pub last_error: Option<LastError>,
    /// How many errors the driver has recorded and carried on from since it
    /// started.
    pub retries: u64,
    /// The resets applied since the driver started.
    pub resets: Resets,
    /// Counts of effects with an unknown outcome.
    pub uncertain: UncertainCounts,
    /// This consumer's seq is the source's retention fence.
    pub holds_fence: bool,
    /// The latest `skip_through`, if there was one.
    pub last_skip: Option<Skipped>,
}

#[cfg(feature = "sqlite")]
impl SubscriptionStatus {
    pub(super) fn new(
        consumer: &str,
        source: &str,
        mode: EffectMode,
        filter: &Value,
        must_see: bool,
    ) -> Self {
        Self {
            consumer: consumer.to_owned(),
            source: source.to_owned(),
            class: SubscriptionClass::Cursored,
            mode,
            filter: filter.clone(),
            must_see,
            cursor: None,
            head: None,
            floor: None,
            behind: None,
            state: SubscriptionState::CatchingUp,
            failure: None,
            catching_up: true,
            catch_up_target: None,
            last_batch_at: None,
            last_error: None,
            retries: 0,
            resets: Resets::default(),
            uncertain: UncertainCounts::default(),
            holds_fence: false,
            last_skip: None,
        }
    }
}
