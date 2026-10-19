//! The one cursor rule (docs/cardo-subscriptions-v1.md §5.1, §5.2): the start
//! and reset checks and invariant 3's advance, as a pure function over a
//! [`LedgerSource`] and a position. It touches no store, so S3's driver calls
//! it with its C3 cursor and spec 2's ledger-backed ingest with the cursor in
//! its document.

use crate::cursors::{Cursor, OnReset, Start, StoredCursor};
use crate::ledger::{LedgerRow, LedgerSource, SourceError};
use crate::redproof::broken;
use serde_json::Value;
use std::fmt;

/// A committed position and the filter it was read under.
#[derive(Debug, Clone, PartialEq)]
pub struct Position {
    pub cursor: Cursor,
    pub filter: Value,
}

impl From<&StoredCursor> for Position {
    fn from(stored: &StoredCursor) -> Self {
        Self {
            cursor: stored.cursor.clone(),
            filter: stored.filter.clone(),
        }
    }
}

/// What [`next_step`] reads with, and what it does without a position.
#[derive(Debug, Clone, PartialEq)]
pub struct StepSpec {
    pub filter: Value,
    pub start: Start,
    pub on_reset: OnReset,
    pub limit: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ResetReason {
    /// The ledger was replaced.
    IncarnationChanged,
    /// The source pruned past the cursor.
    BelowFloor,
    /// The cursor is above anything the source ever allocated.
    AheadOfHead,
    /// The declared filter is not the one the cursor was read under.
    FilterChanged,
}

impl ResetReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::IncarnationChanged => "incarnation_changed",
            Self::BelowFloor => "below_floor",
            Self::AheadOfHead => "ahead_of_head",
            Self::FilterChanged => "filter_changed",
        }
    }
}

impl fmt::Display for ResetReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What a handler's reset hook is told: why, where the consumer restarts, and
/// the position it left.
#[derive(Debug, Clone, PartialEq)]
pub struct Reset {
    pub reason: ResetReason,
    /// The position the consumer restarts after.
    pub from: Cursor,
    /// The committed position the reset abandons; `None` for a consumer that
    /// had none.
    pub previous: Option<Cursor>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Step {
    /// Rows to handle. `through` is the batch's `scanned_through`, where the
    /// cursor may go once every row is handled.
    Rows {
        rows: Vec<LedgerRow>,
        through: Cursor,
    },
    /// Nothing new; `through` may still be past the cursor (invariant 3).
    Idle { through: Cursor },
    /// The position can't resume; restart after `from` once the consumer has
    /// been told.
    Reset { reason: ResetReason, from: Cursor },
    /// The position can't resume and the policy is `Fail`.
    Fail { reason: ResetReason },
}

/// One read from `position`, or from `spec.start` when there is none, checked
/// against the snapshot it came from.
///
/// A reset is due when the batch's incarnation is not the position's, the
/// position is below the batch's floor, an empty read finds the position
/// above the head, or the position's filter is not `spec.filter`, in that
/// order. `on_reset` then picks the step: `Fail`, or a restart at the floor
/// or the head of the batch's incarnation.
pub fn next_step(
    source: &dyn LedgerSource,
    position: Option<&Position>,
    spec: &StepSpec,
) -> Result<Step, SourceError> {
    let start;
    let position = match position {
        Some(position) => position,
        None => {
            let incarnation = source.incarnation()?;
            let seq = match spec.start {
                Start::Earliest => source.floor()?,
                Start::Head => source.head()?,
            };
            start = Position {
                cursor: Cursor::new(incarnation, seq),
                filter: spec.filter.clone(),
            };
            &start
        }
    };
    let at = &position.cursor;
    let batch = source.read_after(at.seq, &spec.filter, spec.limit)?;
    let reason = if batch.incarnation != at.incarnation && !broken("ignore_incarnation") {
        Some(ResetReason::IncarnationChanged)
    } else if at.seq < batch.floor {
        Some(ResetReason::BelowFloor)
    } else if batch.rows.is_empty() && at.seq > batch.scanned_through && at.seq > source.head()? {
        // The head never moves backwards, so one read after the batch that
        // is still below the position means the snapshot's was too.
        Some(ResetReason::AheadOfHead)
    } else if position.filter != spec.filter {
        Some(ResetReason::FilterChanged)
    } else {
        None
    };
    if let Some(reason) = reason {
        return Ok(match spec.on_reset {
            OnReset::Fail => Step::Fail { reason },
            OnReset::FromFloor => Step::Reset {
                reason,
                from: Cursor::new(batch.incarnation, batch.floor),
            },
            OnReset::FromHead => Step::Reset {
                reason,
                from: Cursor::new(batch.incarnation, source.head()?),
            },
        });
    }
    let through = Cursor::new(batch.incarnation, batch.scanned_through.max(at.seq));
    Ok(if batch.rows.is_empty() {
        Step::Idle { through }
    } else {
        Step::Rows {
            rows: batch.rows,
            through,
        }
    })
}
