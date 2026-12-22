//! Ledger-backed ingest (`docs/cardo-projections-v1.md` §2, §3).
//!
//! [`LedgerIngest`] is a [`WorkerCall`] for one ingest operation, registered
//! with [`CoreAdapter::in_process_worker`](crate::core_adapter::CoreAdapter::in_process_worker).
//! It follows the same cursor rule as a cursored subscription, run by the
//! ingest scheduler: the cursor lives in the graph's `cardo.ingest_cursor`
//! node, and every step past the bootstrap goes through [`next_step`]. A
//! [`Projector`] never folds deltas: each row names keys, and the projector
//! re-reads their current state.

use super::{BindingKey, IngestWaker};
use crate::core_adapter::WorkerCall;
use crate::service::DispatchFailure;
use cardo_store::cursors::{OnReset, Start};
use cardo_store::ledger::{Cursor, LedgerRow, LedgerSource, SourceError};
use cardo_store::subscribe::{Position, Step, StepSpec, cause, next_step};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// A projection's two reads (§2). Both read the product's store at call
/// time, each in its own short read transaction.
pub trait Projector: Send {
    /// One page of the projection's current state, read at call time in its
    /// own short read transaction. The first page (`page` is `None`) also
    /// returns the ledger cursor `at` read in that same transaction. Later
    /// pages are fresh reads, never a held snapshot.
    fn bootstrap(
        &mut self,
        page: Option<Value>,
        limit: usize,
    ) -> Result<BootstrapPage, ProjectorError>;
    /// Steady state: rows after the cursor. For each row it re-reads the
    /// state of the keys the row names and emits upserts of that state, or
    /// removes for keys that no longer exist, at most `limit` edits, for a
    /// prefix of `rows`.
    fn apply(&mut self, rows: &[LedgerRow], limit: usize) -> Result<Applied, ProjectorError>;
}

/// One bootstrap page: ingest edits, the next page's token, and the ledger
/// position the state was read at.
#[derive(Debug, Clone, PartialEq)]
pub struct BootstrapPage {
    /// The page's edits, in an ingest operation's answer format
    /// (`docs/cardo-ingest-v1.md` §3.1).
    pub edits: Vec<Value>,
    /// The next page's token; `None` on the last page.
    pub next: Option<Value>,
    /// The ledger position the state was read at. Only a bootstrap's first
    /// page supplies the cursor; later pages' values are ignored.
    pub at: Cursor,
}

/// What [`Projector::apply`] did: ingest edits, and how many of the rows, a
/// prefix, they cover.
#[derive(Debug, Clone, PartialEq)]
pub struct Applied {
    /// The edits for the rows handled, in the same format as
    /// [`BootstrapPage::edits`].
    pub edits: Vec<Value>,
    /// How many rows, counted from the first, the edits cover. At least one.
    pub handled: usize,
}

/// A projector's refusal. The run settles as an error and the binding backs
/// off; the cursor stays.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectorError {
    /// The error code the run settles with.
    pub code: String,
    /// What went wrong, in words.
    pub message: String,
}

impl ProjectorError {
    /// A refusal with this code and message.
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
}

impl fmt::Display for ProjectorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for ProjectorError {}

/// Ledger-backed ingest for one operation (§2). The cursor it stores is
/// `{"bootstrap": {"at", "page"}}` while bootstrapping and `{incarnation,
/// seq}` afterwards. A cursor that can't resume answers `{"reset": true,
/// "reason"}`, and the runtime rebuilds the binding from state (§3).
pub struct LedgerIngest<S: LedgerSource, P: Projector> {
    operation: String,
    source: Arc<S>,
    projector: P,
    filter: Value,
    batch: usize,
    idle_every: Duration,
    /// When each stream definition (a binding's config) last committed an
    /// idle advance.
    idle_advanced: HashMap<String, Instant>,
}

impl<S: LedgerSource, P: Projector> LedgerIngest<S, P> {
    /// Reads `source` with filter `{}`, 200 rows a read, and commits an idle
    /// advance at most once a minute, the default scheduler interval.
    pub fn new(operation: impl Into<String>, source: Arc<S>, projector: P) -> Self {
        Self {
            operation: operation.into(),
            source,
            projector,
            filter: json!({}),
            batch: 200,
            idle_every: Duration::from_millis(super::DEFAULT_INTERVAL_MS),
            idle_advanced: HashMap::new(),
        }
    }

    /// The source-defined filter rows are read under. A product that changes
    /// it also changes the binding's config, so attach resets the binding.
    pub fn filter(mut self, filter: Value) -> Self {
        self.filter = filter;
        self
    }

    /// Rows per read.
    pub fn batch(mut self, batch: usize) -> Self {
        self.batch = batch.max(1);
        self
    }

    /// How often an idle filter may move the cursor to `through` (§2, the
    /// `Idle` row): at most once per scheduler interval, so a wake that
    /// finds nothing doesn't commit.
    pub fn idle_every(mut self, every: Duration) -> Self {
        self.idle_every = every;
        self
    }

    fn step(&mut self, input: &Value) -> Result<Value, DispatchFailure> {
        let limit = input["limit"]
            .as_u64()
            .map_or(super::INGEST_LIMIT, |limit| limit as usize);
        if let Some(resync) = input.get("resync") {
            // A resync pass's page (§2.1): the same paged state read as a
            // bootstrap, at call time, against the live graph. The
            // cursor doesn't move, so its `at` is unused.
            let page = resync["page"].clone();
            let page = self
                .projector
                .bootstrap((!page.is_null()).then_some(page), limit)
                .map_err(projector)?;
            return Ok(json!({"edits": page.edits, "next": page.next}));
        }
        match stored(&input["cursor"])? {
            Stored::None => {
                let page = self.projector.bootstrap(None, limit).map_err(projector)?;
                Ok(self.paged(page.edits, page.at, page.next))
            }
            Stored::Bootstrap { at, page } => {
                // A fresh read of the next key range. `at` stays: replay
                // from it covers every event since the first page.
                let page = self
                    .projector
                    .bootstrap(Some(page), limit)
                    .map_err(projector)?;
                Ok(self.paged(page.edits, at, page.next))
            }
            Stored::Ledger(cursor) => {
                self.replay(cursor, &input["config"], limit, input.get("catch_up"))
            }
        }
    }

    /// A bootstrap page's answer. After the last page the cursor is `at`,
    /// and `more` asks for the replay from it at once. The last page is
    /// caught up (§5): its state is current as of `at`, so nothing before
    /// `at` is unread.
    fn paged(&self, edits: Vec<Value>, at: Cursor, next: Option<Value>) -> Value {
        let caught_up = next.is_none();
        let cursor = match next {
            Some(page) => json!({"bootstrap": {"at": cursor_json(&at), "page": page}}),
            None => cursor_json(&at),
        };
        json!({"edits": edits, "cursor": cursor, "more": true, "caught_up": caught_up})
    }

    /// Replay from a ledger cursor. While the runtime says the binding is
    /// catching up (`catch_up: {target}`), the answer is caught up once its
    /// cursor is at or past the target; a resumed binding with no target
    /// yet samples the head once and reports it (§5).
    fn replay(
        &mut self,
        cursor: Cursor,
        config: &Value,
        limit: usize,
        catch_up: Option<&Value>,
    ) -> Result<Value, DispatchFailure> {
        let mut sampled = None;
        let target = match catch_up {
            None => None,
            Some(catch_up) => match catch_up.get("target").and_then(parse_cursor) {
                Some(target) => Some(target),
                None => {
                    let target = Cursor::new(
                        self.source.incarnation().map_err(source)?,
                        self.source.head().map_err(source)?,
                    );
                    sampled = Some(cursor_json(&target));
                    Some(target)
                }
            },
        };
        let reached = |cursor: &Cursor| {
            target.as_ref().is_none_or(|target| {
                cursor.incarnation == target.incarnation && cursor.seq >= target.seq
            })
        };
        let mut answer = self.replay_step(cursor, config, limit, &reached)?;
        if answer.get("reset").is_none() {
            let committed = parse_cursor(&answer["cursor"]).expect("a replay answers a cursor");
            answer["caught_up"] = json!(reached(&committed));
            if let Some(sampled) = sampled {
                answer["catch_up_target"] = sampled;
            }
        }
        Ok(answer)
    }

    fn replay_step(
        &mut self,
        cursor: Cursor,
        config: &Value,
        limit: usize,
        reached: &dyn Fn(&Cursor) -> bool,
    ) -> Result<Value, DispatchFailure> {
        let position = Position {
            cursor,
            filter: self.filter.clone(),
        };
        let spec = StepSpec {
            filter: self.filter.clone(),
            // Unused: a ledger cursor always has a position.
            start: Start::Earliest,
            on_reset: OnReset::FromFloor,
            limit: self.batch,
        };
        match next_step(self.source.as_ref(), Some(&position), &spec).map_err(source)? {
            Step::Rows { rows, through } => {
                let applied = self.projector.apply(&rows, limit).map_err(projector)?;
                if applied.handled == 0 || applied.handled > rows.len() {
                    return Err(failure(
                        "projector_result_invalid",
                        &format!(
                            "apply handled {} of {} rows; it handles at least one, at most all",
                            applied.handled,
                            rows.len()
                        ),
                    ));
                }
                // The newest row the commit applies (`docs/cardo-wire-v3.md` §18).
                let newest =
                    Cursor::new(through.incarnation.clone(), rows[applied.handled - 1].seq);
                let cause = cause(self.source.source(), &newest);
                let cursor = if applied.handled == rows.len() {
                    through
                } else {
                    newest
                };
                let more = rows.len() >= self.batch || applied.handled < rows.len();
                Ok(
                    json!({"edits": applied.edits, "cursor": cursor_json(&cursor), "more": more,
                          "cause": cause}),
                )
            }
            Step::Idle { through } => {
                let key = config.to_string();
                // Catching up overrides the throttle: an idle read that
                // reaches the target commits it.
                let due = self
                    .idle_advanced
                    .get(&key)
                    .is_none_or(|at| at.elapsed() >= self.idle_every)
                    || (!reached(&position.cursor) && reached(&through));
                let cursor = if through != position.cursor && due {
                    self.idle_advanced.insert(key, Instant::now());
                    through
                } else {
                    position.cursor
                };
                Ok(json!({"edits": [], "cursor": cursor_json(&cursor), "more": false}))
            }
            Step::Reset { reason, .. } | Step::Fail { reason } => {
                Ok(json!({"reset": true, "reason": reason.as_str()}))
            }
        }
    }
}

impl<S: LedgerSource, P: Projector> WorkerCall for LedgerIngest<S, P> {
    /// One ingest call (§2's table). The answer is discarded for
    /// `worker_timeout` once the call has outlived `timeout`.
    fn call(
        &mut self,
        operation: &str,
        input: Value,
        timeout: Duration,
    ) -> Result<Value, DispatchFailure> {
        let started = Instant::now();
        if operation != self.operation {
            return Err(failure(
                "operation_unknown",
                &format!("this worker answers {}, not {operation}", self.operation),
            ));
        }
        let answer = self.step(&input)?;
        let elapsed = started.elapsed();
        if elapsed > timeout {
            return Err(failure(
                "worker_timeout",
                &format!("the call took {elapsed:?}, past its {timeout:?} timeout"),
            ));
        }
        Ok(answer)
    }

    fn shutdown(&mut self) {}
}

/// Forwards `source`'s wake to `ingest.wake` for one binding (§2.1 Wake), on
/// its own thread, until the runtime stops or the source drops its waker.
/// The binding's scheduler interval stays the safety net.
pub fn forward_wake(
    source: &dyn LedgerSource,
    waker: IngestWaker,
    binding: BindingKey,
) -> std::io::Result<JoinHandle<()>> {
    let wake = source.wake();
    std::thread::Builder::new()
        .name(format!("cardo-ingest-wake:{}", binding.1))
        .spawn(move || {
            while wake.receiver().recv().is_ok() {
                if !waker.wake(&binding.0, &binding.1) {
                    break;
                }
            }
        })
}

enum Stored {
    None,
    Bootstrap { at: Cursor, page: Value },
    Ledger(Cursor),
}

fn stored(cursor: &Value) -> Result<Stored, DispatchFailure> {
    if cursor.is_null() {
        return Ok(Stored::None);
    }
    if let Some(bootstrap) = cursor.get("bootstrap") {
        let at = bootstrap.get("at").and_then(parse_cursor);
        return match (at, bootstrap.get("page")) {
            (Some(at), Some(page)) if bootstrap.as_object().is_some_and(|b| b.len() == 2) => {
                Ok(Stored::Bootstrap {
                    at,
                    page: page.clone(),
                })
            }
            _ => Err(cursor_invalid(cursor)),
        };
    }
    parse_cursor(cursor)
        .map(Stored::Ledger)
        .ok_or_else(|| cursor_invalid(cursor))
}

fn parse_cursor(value: &Value) -> Option<Cursor> {
    let object = value.as_object()?;
    if object.len() != 2 {
        return None;
    }
    Some(Cursor::new(
        object.get("incarnation")?.as_str()?,
        object.get("seq")?.as_i64()?,
    ))
}

fn cursor_json(cursor: &Cursor) -> Value {
    json!({"incarnation": cursor.incarnation, "seq": cursor.seq})
}

fn cursor_invalid(cursor: &Value) -> DispatchFailure {
    failure(
        "cursor_invalid",
        &format!("{cursor} is not a ledger ingest cursor"),
    )
}

fn projector(error: ProjectorError) -> DispatchFailure {
    failure(&error.code, &error.message)
}

fn source(error: SourceError) -> DispatchFailure {
    failure(error.code(), &error.to_string())
}

fn failure(code: &str, message: &str) -> DispatchFailure {
    DispatchFailure {
        code: code.into(),
        message: message.into(),
        details: json!({}),
    }
}
