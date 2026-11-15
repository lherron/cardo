//! What a running cursored subscription reports (docs/cardo-subscriptions-v1.md
//! §7): the fields its driver owns. S6's registry (1d) projects these into
//! discovery and `subscriptions.status`.

use super::step::ResetReason;
use crate::cursors::Cursor;
use serde_json::Value;
use std::time::SystemTime;

/// The two subscription classes (§7). The kernel's `subscribe`, `resume` and
/// the wire's `events.subscribe` are [`Live`](Self::Live): a bounded queue
/// that ends with one `Lagged` on overflow. A [`Cursored`](Self::Cursored)
/// subscription resumes from its committed cursor and never skips.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SubscriptionClass {
    Live,
    Cursored,
}

impl SubscriptionClass {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Cursored => "cursored",
        }
    }
}

/// The effect mode a cursored subscription was started in (§5.3, §5.5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EffectMode {
    Db,
    External,
}

impl EffectMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Db => "db",
            Self::External => "external",
        }
    }
}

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

#[derive(Debug, Clone, PartialEq)]
pub struct LastError {
    pub code: String,
    pub message: String,
    pub at: SystemTime,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Resets {
    pub count: u64,
    pub last_reason: Option<ResetReason>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct UncertainCounts {
    /// External mode: C4 rows of this consumer now `uncertain`.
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
    pub reason: Option<ResetReason>,
}

/// The last `CursoredHandle::skip_through`.
#[derive(Debug, Clone, PartialEq)]
pub struct Skipped {
    pub through: Cursor,
    pub reason: String,
    pub seqs: Vec<i64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SubscriptionStatus {
    pub consumer: String,
    pub source: String,
    pub class: SubscriptionClass,
    pub mode: EffectMode,
    pub filter: Value,
    pub must_see: bool,
    /// The committed C3 cursor, once the start transaction has committed.
    pub cursor: Option<Cursor>,
    pub head: Option<i64>,
    pub floor: Option<i64>,
    /// `head - cursor.seq`: a seq distance, not a row count.
    pub behind: Option<i64>,
    pub state: SubscriptionState,
    /// Why the driver failed: `reset_required` with its reason under
    /// `on_reset: Fail`, or the code of what stopped it.
    pub failure: Option<Failed>,
    pub catching_up: bool,
    /// The `head()` sampled at start (subscriptions v1 §5.1).
    pub catch_up_target: Option<Cursor>,
    pub last_batch_at: Option<SystemTime>,
    pub last_error: Option<LastError>,
    pub retries: u64,
    pub resets: Resets,
    pub uncertain: UncertainCounts,
    /// This consumer's seq is the source's retention fence.
    pub holds_fence: bool,
    pub last_skip: Option<Skipped>,
}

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
