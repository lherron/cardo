//! The subscription driver (docs/cardo-subscriptions-v1.md §5.2–§5.4): one
//! thread per subscription, owning the store connection.
//!
//! Every row is claimed from a read taken after the last committed cursor
//! change. A batch that errors is dropped and read again; a reset drops every
//! row read but not committed. `prune_ledger_keys` depends on this (§4).

use super::status::{
    EffectMode, Failed, LastError, Skipped, SubscriptionState, SubscriptionStatus,
};
use super::step::{Position, Reset, ResetReason, Step, StepSpec, next_step};
use super::{
    Control, Cursored, CursoredHandle, DbHandler, HandlerError, Outcome, SubscribeError,
    SubscriptionRegistry,
};
use crate::cursors::{self, Cursor, Registration, Start};
use crate::ledger::{LedgerRow, LedgerSource, SourceError, Wake};
use crate::redproof::broken;
use crossbeam_channel::{Receiver, select};
use rusqlite::{Connection, Transaction, TransactionBehavior};
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime};

/// A code and message for `status.last_error`.
#[derive(Debug, Clone)]
pub(super) struct Fault {
    pub code: String,
    pub message: String,
}

impl Fault {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
}

impl From<crate::Error> for Fault {
    fn from(error: crate::Error) -> Self {
        Self::new(error.code(), error.to_string())
    }
}

impl From<rusqlite::Error> for Fault {
    fn from(error: rusqlite::Error) -> Self {
        crate::Error::from(error).into()
    }
}

impl From<SourceError> for Fault {
    fn from(error: SourceError) -> Self {
        Self::new(error.code(), error.to_string())
    }
}

impl From<HandlerError> for Fault {
    fn from(error: HandlerError) -> Self {
        Self::new(error.code, error.message)
    }
}

/// What an effect mode does with a batch, a reset and its idle time.
pub(super) trait Effects: Send + 'static {
    const MODE: EffectMode;
    fn reset(&mut self, tx: &Transaction<'_>, reset: &Reset) -> Result<(), HandlerError>;
    /// Handles `rows`, committing the cursor as it goes. `false` when the
    /// handler made no progress.
    fn batch(
        &mut self,
        core: &mut Core,
        rows: Vec<LedgerRow>,
        through: Cursor,
    ) -> Result<bool, Fault>;
    /// Every `reconcile_every`, between batches.
    fn reconcile(&mut self, _core: &mut Core) -> Result<(), Fault> {
        Ok(())
    }
}

pub(super) struct DbEffects<H>(pub H);

impl<H: DbHandler + 'static> Effects for DbEffects<H> {
    const MODE: EffectMode = EffectMode::Db;

    fn reset(&mut self, tx: &Transaction<'_>, reset: &Reset) -> Result<(), HandlerError> {
        self.0.reset(tx, reset)
    }

    fn batch(
        &mut self,
        core: &mut Core,
        rows: Vec<LedgerRow>,
        through: Cursor,
    ) -> Result<bool, Fault> {
        let tx = immediate(&mut core.store)?;
        let outcomes = self.0.handle(&tx, &rows, &through.incarnation)?;
        if outcomes.len() > rows.len() {
            return Err(Fault::new(
                "handler_outcomes",
                format!(
                    "the handler returned {} outcomes for {} rows",
                    outcomes.len(),
                    rows.len()
                ),
            ));
        }
        let Some(last) = outcomes.len().checked_sub(1) else {
            return Ok(false);
        };
        let to = if outcomes.len() == rows.len() {
            through
        } else {
            Cursor::new(through.incarnation, rows[last].seq)
        };
        advance(
            &tx,
            &core.spec.consumer,
            &*core.source,
            &core.position.cursor,
            &to,
        )?;
        tx.commit()?;
        core.committed(to);
        let uncertain = outcomes
            .iter()
            .filter(|outcome| matches!(outcome, Outcome::Uncertain { .. }))
            .count() as u64;
        core.update(|status| status.uncertain.reported += uncertain);
        Ok(true)
    }
}

/// The driver's state outside its effect mode.
pub(super) struct Core {
    pub source: Arc<dyn LedgerSource>,
    pub store: Connection,
    pub spec: Cursored,
    step: StepSpec,
    /// The committed position.
    pub position: Position,
    status: Arc<Mutex<SubscriptionStatus>>,
    control: Receiver<Control>,
    deferred: VecDeque<Control>,
    pub stopping: bool,
    target: Option<Cursor>,
    observed: Option<Instant>,
}

impl Core {
    pub fn update(&self, change: impl FnOnce(&mut SubscriptionStatus)) {
        change(&mut lock(&self.status));
    }

    /// Records a committed cursor move.
    pub fn committed(&mut self, to: Cursor) {
        self.position.cursor = to;
        let cursor = self.position.cursor.clone();
        let caught_up = self.target.as_ref().is_some_and(|target| {
            target.incarnation == cursor.incarnation && cursor.seq >= target.seq
        });
        self.update(|status| {
            status.cursor = Some(cursor);
            status.last_batch_at = Some(SystemTime::now());
            if caught_up {
                status.catching_up = false;
            }
        });
        if self
            .observed
            .is_none_or(|at| at.elapsed() >= self.spec.poll)
        {
            self.observe();
        }
    }

    /// Whether a stop has arrived; other control messages wait for the loop.
    pub fn stop_requested(&mut self) -> bool {
        while let Ok(message) = self.control.try_recv() {
            match message {
                Control::Stop => self.stopping = true,
                other => self.deferred.push_back(other),
            }
        }
        self.stopping
    }

    /// Refreshes head, floor, behind and the fence for status; a source error
    /// leaves the values it could not read as `None`.
    fn observe(&mut self) {
        self.observed = Some(Instant::now());
        let head = self.source.head().ok();
        let floor = self.source.floor().ok();
        let cursor = self.position.cursor.clone();
        let holds_fence = self.spec.must_see
            && cursors::min_consumer_cursor(&self.store, self.source.source(), &cursor.incarnation)
                .ok()
                .flatten()
                == Some(cursor.seq);
        self.update(|status| {
            status.head = head;
            status.floor = floor;
            status.behind = head.map(|head| (head - cursor.seq).max(0));
            status.holds_fence = holds_fence;
        });
    }

    fn state(&self, state: SubscriptionState) {
        self.update(|status| {
            status.state = match state {
                SubscriptionState::Running | SubscriptionState::Waiting if status.catching_up => {
                    SubscriptionState::CatchingUp
                }
                state => state,
            }
        });
    }

    /// Records `fault` and refreshes head and behind, so a stalled consumer
    /// shows how far behind it is falling.
    fn error(&mut self, fault: &Fault) {
        self.observe();
        self.update(|status| {
            status.last_error = Some(LastError {
                code: fault.code.clone(),
                message: fault.message.clone(),
                at: SystemTime::now(),
            });
            status.retries += 1;
        });
    }

    fn fail(&self, code: &str, reason: Option<ResetReason>) {
        self.update(|status| {
            status.state = SubscriptionState::Failed;
            status.failure = Some(Failed {
                code: code.to_owned(),
                reason,
            });
            if let Some(reason) = reason {
                status.last_error = Some(LastError {
                    code: code.to_owned(),
                    message: format!("the cursor needs a reset ({reason}) and on_reset is fail"),
                    at: SystemTime::now(),
                });
            }
        });
    }
}

pub(super) fn lock(status: &Mutex<SubscriptionStatus>) -> MutexGuard<'_, SubscriptionStatus> {
    status.lock().unwrap_or_else(|poison| poison.into_inner())
}

pub(super) fn immediate(store: &mut Connection) -> Result<Transaction<'_>, Fault> {
    Ok(store.transaction_with_behavior(TransactionBehavior::Immediate)?)
}

/// The file a connection's main database is, resolved through symlinks.
fn main_file(path: Option<&str>) -> Option<PathBuf> {
    let path = Path::new(path.filter(|path| !path.is_empty())?);
    Some(std::fs::canonicalize(path).unwrap_or_else(|_| path.to_owned()))
}

pub(super) fn spawn<S: LedgerSource + 'static, E: Effects>(
    source: Arc<S>,
    store: Connection,
    spec: Cursored,
    effects: E,
    registry: Option<SubscriptionRegistry>,
) -> Result<CursoredHandle, SubscribeError> {
    if spec.batch == 0 {
        return Err(SubscribeError::InvalidSpec(
            "batch must be at least 1".into(),
        ));
    }
    if !store.is_autocommit() {
        return Err(SubscribeError::InTransaction);
    }
    if spec.must_see {
        let store_file = main_file(store.path());
        let fence_database = source
            .fence_database()
            .map(|path| std::fs::canonicalize(&path).unwrap_or(path));
        if store_file.is_none() || store_file != fence_database {
            return Err(SubscribeError::MustSeeCrossDatabase {
                store: store_file,
                fence_database,
            });
        }
    }
    let status = Arc::new(Mutex::new(SubscriptionStatus::new(
        &spec.consumer,
        source.source(),
        E::MODE,
        &spec.filter,
        spec.must_see,
    )));
    let (control, receiver) = crossbeam_channel::unbounded();
    let source: Arc<dyn LedgerSource> = source;
    let core = Core {
        step: spec.step_spec(),
        position: Position {
            cursor: Cursor::new("", 0),
            filter: spec.filter.clone(),
        },
        source,
        store,
        spec,
        status: status.clone(),
        control: receiver,
        deferred: VecDeque::new(),
        stopping: false,
        target: None,
        observed: None,
    };
    let thread = std::thread::Builder::new()
        .name(format!("cardo-subscribe-{}", core.spec.consumer))
        .spawn(move || run(core, effects))
        .map_err(SubscribeError::Spawn)?;
    if let Some(registry) = registry {
        registry.add(&status);
    }
    Ok(CursoredHandle {
        status,
        control,
        thread: Some(thread),
    })
}

fn run<E: Effects>(mut core: Core, mut effects: E) {
    let status = core.status.clone();
    let outcome = catch_unwind(AssertUnwindSafe(|| drive(&mut core, &mut effects)));
    let mut status = lock(&status);
    match outcome {
        Ok(()) if status.state == SubscriptionState::Failed => {}
        Ok(()) => status.state = SubscriptionState::Stopped,
        Err(_) => {
            status.state = SubscriptionState::Failed;
            status.failure = Some(Failed {
                code: "panicked".into(),
                reason: None,
            });
        }
    }
}

enum Waited {
    Woke(i64),
    Elapsed,
    Control,
}

fn drive<E: Effects>(core: &mut Core, effects: &mut E) {
    let mut backoff = core.spec.backoff;
    // Start (§5.2): register, then the reset check, in one transaction. The
    // hub starts empty, so start never waits for a wake: it pulls.
    loop {
        match check(core, effects, true) {
            Ok(true) => break,
            Ok(false) => return,
            Err(fault) => {
                core.error(&fault);
                core.state(SubscriptionState::Backoff);
                if matches!(wait(core, &Wake::never(), backoff), Waited::Control) && core.stopping {
                    return;
                }
                backoff = (backoff * 2).min(core.spec.backoff_max);
            }
        }
    }
    sample_target(core);
    let wake = core.source.wake();
    backoff = core.spec.backoff;
    let mut reconciled: Option<Instant> = None;
    let mut idle_committed: Option<Instant> = None;
    let mut woke: Option<i64> = None;
    loop {
        if drain(core) {
            return;
        }
        if E::MODE == EffectMode::External
            && reconciled.is_none_or(|at| at.elapsed() >= core.spec.reconcile_every)
        {
            reconciled = Some(Instant::now());
            if let Err(fault) = effects.reconcile(core) {
                core.error(&fault);
            }
            if core.stopping {
                return;
            }
        }
        let mut at = core.position.clone();
        // redproof wake_only: take the next row from the wake value, so a
        // burst the wake coalesced is never pulled.
        if broken("wake_only")
            && let Some(seq) = woke.take().or_else(|| wake.try_take())
        {
            at.cursor.seq = at.cursor.seq.max(seq - 1);
        }
        let fault = match next_step(&*core.source, Some(&at), &core.step) {
            Err(error) => Fault::from(error),
            Ok(Step::Rows { rows, through }) => {
                core.state(SubscriptionState::Running);
                match effects.batch(core, rows, through) {
                    Ok(true) => {
                        backoff = core.spec.backoff;
                        continue;
                    }
                    Ok(false) => {
                        if let Waited::Woke(seq) = wait(core, &wake, core.spec.poll) {
                            woke = Some(seq);
                        }
                        continue;
                    }
                    Err(fault) => fault,
                }
            }
            Ok(Step::Idle { through }) => {
                backoff = core.spec.backoff;
                // Cursor-only commits are coalesced to one per poll.
                if through != core.position.cursor
                    && idle_committed.is_none_or(|at| at.elapsed() >= core.spec.poll)
                {
                    idle_committed = Some(Instant::now());
                    if let Err(fault) = commit_cursor(core, through) {
                        core.error(&fault);
                    }
                }
                core.observe();
                core.state(SubscriptionState::Waiting);
                if let Waited::Woke(seq) = wait(core, &wake, core.spec.poll) {
                    woke = Some(seq);
                }
                continue;
            }
            Ok(Step::Reset { .. }) => match check(core, effects, false) {
                Ok(true) => {
                    sample_target(core);
                    continue;
                }
                Ok(false) => return,
                Err(fault) => fault,
            },
            Ok(Step::Fail { reason }) => {
                core.fail("reset_required", Some(reason));
                return;
            }
        };
        core.error(&fault);
        core.state(SubscriptionState::Backoff);
        match wait(core, &wake, backoff) {
            Waited::Woke(seq) => {
                woke = Some(seq);
                backoff = core.spec.backoff;
            }
            Waited::Elapsed | Waited::Control => {
                backoff = (backoff * 2).min(core.spec.backoff_max);
            }
        }
    }
}

/// Moves the stored cursor from `from` to `to` in `tx`, unless it is already
/// there. The caller commits `tx`, then calls [`Core::committed`].
pub(super) fn advance(
    tx: &Transaction<'_>,
    consumer: &str,
    source: &dyn LedgerSource,
    from: &Cursor,
    to: &Cursor,
) -> Result<(), Fault> {
    if to != from {
        cursors::advance(tx, consumer, source.source(), to)?;
    }
    Ok(())
}

/// Commits the cursor alone at `to`.
pub(super) fn commit_cursor(core: &mut Core, to: Cursor) -> Result<(), Fault> {
    let tx = immediate(&mut core.store)?;
    advance(
        &tx,
        &core.spec.consumer,
        &*core.source,
        &core.position.cursor,
        &to,
    )?;
    tx.commit()?;
    core.committed(to);
    Ok(())
}

/// The start or reset check (§5.2), in one `BEGIN IMMEDIATE` transaction that
/// reads the source while it holds the write lock, so no fenced delete can
/// commit between the read and the cursor write. `false` when the policy is
/// `Fail`.
fn check<E: Effects>(core: &mut Core, effects: &mut E, register: bool) -> Result<bool, Fault> {
    let source = core.source.clone();
    let spec = core.spec.clone();
    let tx = immediate(&mut core.store)?;
    let position = if register {
        let registration = Registration {
            consumer: spec.consumer.clone(),
            source: source.source().to_owned(),
            filter: spec.filter.clone(),
            must_see: spec.must_see,
            start: spec.start,
            on_reset: spec.on_reset,
        };
        let stored =
            cursors::register(&tx, &registration, |_, start| start_cursor(&*source, start))?;
        Position::from(&stored)
    } else {
        core.position.clone()
    };
    let probe = StepSpec {
        limit: 1,
        ..spec.step_spec()
    };
    match next_step(&*source, Some(&position), &probe)? {
        Step::Fail { reason } => {
            drop(tx);
            core.position = position;
            core.fail("reset_required", Some(reason));
            Ok(false)
        }
        Step::Reset { reason, from } => {
            let reset = Reset {
                reason,
                from: from.clone(),
                previous: Some(position.cursor.clone()),
            };
            effects.reset(&tx, &reset)?;
            cursors::reset(&tx, &spec.consumer, source.source(), &from, &spec.filter)?;
            tx.commit()?;
            core.position = Position {
                cursor: from.clone(),
                filter: spec.filter.clone(),
            };
            core.update(|status| {
                status.resets.count += 1;
                status.resets.last_reason = Some(reason);
                status.catching_up = true;
            });
            core.committed(from);
            Ok(true)
        }
        Step::Rows { .. } | Step::Idle { .. } => {
            tx.commit()?;
            core.position = position.clone();
            core.committed(position.cursor);
            Ok(true)
        }
    }
}

fn start_cursor(source: &dyn LedgerSource, start: Start) -> Result<Cursor, Fault> {
    let incarnation = source.incarnation()?;
    let seq = match start {
        Start::Earliest => source.floor()?,
        Start::Head => source.head()?,
    };
    Ok(Cursor::new(incarnation, seq))
}

/// The catch-up point (docs/cardo-subscriptions-v1.md §7): the head sampled
/// now.
fn sample_target(core: &mut Core) {
    let target = core
        .source
        .head()
        .ok()
        .map(|head| Cursor::new(core.position.cursor.incarnation.clone(), head));
    let cursor = core.position.cursor.clone();
    let caught_up = target
        .as_ref()
        .is_none_or(|target| cursor.seq >= target.seq);
    core.target = target.clone();
    core.update(|status| {
        status.catch_up_target = target;
        status.catching_up = !caught_up;
    });
    core.observe();
}

/// Handles waiting control messages; `true` once a stop has arrived.
fn drain(core: &mut Core) -> bool {
    core.stop_requested();
    while let Some(message) = core.deferred.pop_front() {
        handle(core, message);
    }
    core.stopping
}

fn handle(core: &mut Core, message: Control) {
    match message {
        Control::Stop => core.stopping = true,
        Control::SkipThrough { seq, reason, reply } => {
            let _ = reply.send(skip_through(core, seq, &reason));
        }
    }
}

/// Waits for the wake, a control message or `timeout`.
fn wait(core: &mut Core, wake: &Wake, timeout: Duration) -> Waited {
    if core.stopping {
        return Waited::Control;
    }
    let control = core.control.clone();
    select! {
        recv(wake.receiver()) -> seq => match seq {
            Ok(seq) => Waited::Woke(seq),
            Err(_) => Waited::Elapsed,
        },
        recv(control) -> message => {
            match message {
                Ok(message) => handle(core, message),
                Err(_) => core.stopping = true,
            }
            Waited::Control
        },
        default(timeout) => Waited::Elapsed,
    }
}

fn skip_through(core: &mut Core, seq: i64, reason: &str) -> Result<Vec<i64>, SubscribeError> {
    let refused = |fault: Fault| SubscribeError::Refused {
        code: fault.code,
        message: fault.message,
    };
    let at = core.position.cursor.clone();
    if seq <= at.seq {
        return Ok(Vec::new());
    }
    let head = core.source.head().map_err(SubscribeError::Source)?;
    if seq > head {
        return Err(refused(Fault::new(
            "ahead_of_head",
            format!("seq {seq} is above the source's head {head}"),
        )));
    }
    let mut seqs = Vec::new();
    let mut after = at.seq;
    while after < seq {
        let batch = core
            .source
            .read_after(after, &core.spec.filter, core.spec.batch)
            .map_err(SubscribeError::Source)?;
        if batch.incarnation != at.incarnation {
            return Err(refused(Fault::new(
                "incarnation_changed",
                "the ledger was replaced; the next read resets",
            )));
        }
        seqs.extend(
            batch
                .rows
                .iter()
                .map(|row| row.seq)
                .filter(|row| *row <= seq),
        );
        if batch.scanned_through <= after {
            break;
        }
        after = batch.scanned_through;
    }
    let to = Cursor::new(at.incarnation, seq);
    commit_cursor(core, to.clone()).map_err(refused)?;
    let skipped = Skipped {
        through: to,
        reason: reason.to_owned(),
        seqs: seqs.clone(),
    };
    core.update(|status| {
        status.uncertain.reported += skipped.seqs.len() as u64;
        status.last_skip = Some(skipped);
    });
    Ok(seqs)
}
