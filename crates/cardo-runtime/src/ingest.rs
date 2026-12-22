//! The run state of ingest bindings (`docs/cardo-ingest-v1.md` §4, §6, §7):
//! wake coalescing, backoff and the safety-net schedule. A binding is what the
//! docs call a feed: a named link from a source to a graph through an ingest
//! operation. The owner drives this state; a provider never sees it. Runs
//! themselves are started and committed by the adapter that owns the graphs
//! ([`crate::core_adapter`]).
//!
//! [`LedgerIngest`] is the ledger-backed ingest provider over a
//! [`Projector`] (docs/cardo-projections-v1.md §2).

mod ledger;

pub use ledger::{Applied, BootstrapPage, LedgerIngest, Projector, ProjectorError, forward_wake};

use crate::clock::now_ms;
use crossbeam_channel::{Receiver, Sender};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// The most edits one ingest call may return; `more` asks for another run.
pub const INGEST_LIMIT: usize = 1000;
/// The safety-net interval, in ms, of a binding attached without `interval_ms`
/// (ingest spec §6).
pub const DEFAULT_INTERVAL_MS: u64 = 60_000;
/// The smallest `interval_ms` or `resync_every_ms` an attach accepts.
pub const MIN_INTERVAL_MS: u64 = 1_000;
const BACKOFF_MIN: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(60);

/// The fixed id of a binding's cursor node (ingest spec §3.2).
pub fn cursor_id(binding: &str) -> String {
    format!("ingest-cursor:{binding}")
}

/// A graph's id and a binding's name, which is unique within that graph.
pub type BindingKey = (String, String);

/// Wakes a binding from outside the owner: a source supervisor, a hook, a
/// test. A wake carries no payload and coalesces (ingest spec §4).
#[derive(Clone)]
pub struct IngestWaker {
    sender: Sender<BindingKey>,
    owner: Arc<Mutex<Option<crate::service::OwnerWaker>>>,
}

impl IngestWaker {
    /// False once the runtime has stopped. An unknown binding is ignored.
    pub fn wake(&self, graph_id: &str, binding: &str) -> bool {
        let sent = self.sender.send((graph_id.into(), binding.into())).is_ok();
        if sent {
            self.notify_owner();
        }
        sent
    }

    /// Status changes and run answers wake the owner without asking for
    /// another ingest run. Shared with handles cloned before owner start.
    pub(crate) fn notify_owner(&self) {
        if let Some(waker) = self.owner.lock().expect("ingest owner waker").as_ref() {
            waker.wake();
        }
    }
}

/// Whether a binding is running, and whether it must run again (ingest
/// spec §4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunState {
    /// No run is in flight.
    Idle,
    /// A run is in flight.
    Running,
    /// A run is in flight and a wake arrived during it, so another follows.
    RunningDirty,
}

impl RunState {
    fn name(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Running => "running",
            Self::RunningDirty => "running_dirty",
        }
    }
}

/// How a run ended.
#[derive(Clone, Debug)]
pub enum Settled {
    /// Edits and the cursor committed.
    Committed {
        /// The commit's receipt.
        receipt_id: String,
        /// The receipt's cause (`docs/cardo-wire-v3.md` §18).
        cause: Option<Value>,
        /// How many edits committed, not counting the cursor's own.
        edits: usize,
        /// How many nodes this run newly refused or refused again (ingest
        /// spec §3.3).
        quarantined: usize,
        /// Whether the commit moved the cursor.
        cursor_changed: bool,
        /// Whether the provider asked for another run at once.
        more: bool,
    },
    /// Nothing new: no edits and the same cursor, so no commit.
    Unchanged,
    /// The provider could not read its cursor; the binding was reset and
    /// bootstraps next.
    Reset {
        /// The reset commit's receipt; `None` when there was nothing to
        /// remove.
        receipt_id: Option<String>,
    },
    /// The cursor moved, the graph was reset or the registry changed
    /// during the call: the batch was dropped and the binding runs again.
    Discarded {
        /// What changed during the call, in words.
        reason: String,
    },
    /// The provider failed or the batch was refused. Nothing committed.
    Error {
        /// The refusal's code.
        code: String,
        /// The refusal's message.
        message: String,
    },
}

impl Settled {
    fn name(&self) -> &'static str {
        match self {
            Self::Committed { .. } => "committed",
            Self::Unchanged => "unchanged",
            Self::Reset { .. } => "reset",
            Self::Discarded { .. } => "discarded",
            Self::Error { .. } => "error",
        }
    }

    fn receipt_id(&self) -> Option<&str> {
        match self {
            Self::Committed { receipt_id, .. } => Some(receipt_id),
            Self::Reset { receipt_id } => receipt_id.as_deref(),
            _ => None,
        }
    }

    fn edits(&self) -> usize {
        match self {
            Self::Committed { edits, .. } => *edits,
            _ => 0,
        }
    }

    fn cursor_changed(&self) -> bool {
        matches!(
            self,
            Self::Committed {
                cursor_changed: true,
                ..
            } | Self::Reset { .. }
        )
    }

    fn error(&self) -> Option<Value> {
        match self {
            Self::Error { code, message } => Some(json!({"code": code, "message": message})),
            Self::Discarded { reason } => Some(json!({"code": "discarded", "message": reason})),
            _ => None,
        }
    }

    /// The `ingest.settled` event body (ingest spec §7).
    pub fn event(&self, graph_id: &str, binding: &str) -> Value {
        let mut event = json!({
            "document_id": graph_id,
            "binding": binding,
            "result": self.name(),
            "edits": self.edits(),
            "cursor_changed": self.cursor_changed(),
        });
        if let Some(id) = self.receipt_id() {
            event["receipt_id"] = json!(id);
        }
        if let Self::Committed {
            cause: Some(cause), ..
        } = self
        {
            event["cause"] = cause.clone();
        }
        if let Self::Committed { quarantined, .. } = self
            && *quarantined != 0
        {
            event["quarantined"] = json!(quarantined);
        }
        if let Some(error) = self.error() {
            event["error"] = error;
        }
        event
    }
}

/// What one run of a binding calls its provider for.
#[derive(Clone, Debug, PartialEq)]
pub enum RunKind {
    /// A steady-state call from the binding's cursor.
    Step,
    /// One page of a resync pass (projections v1 §2.1), from `page`'s token
    /// (`null` for the first page). The cursor doesn't move.
    Page(Value),
}

/// A resync pass in progress (projections v1 §2.1).
#[derive(Debug)]
pub struct Pass {
    /// The next page's token; `null` before the first page.
    pub page: Value,
    /// When the pass started, in ms since the epoch.
    pub started_at_ms: u64,
    /// How many of its pages have settled.
    pub pages: u64,
    /// Every `(type, key)` an upsert of this binding committed since the
    /// pass started, by a page or a steady-state call.
    pub recorded: BTreeSet<(String, String)>,
    /// Upserts whose key the graph didn't hold.
    pub added: u64,
}

/// One attached binding and its run state.
pub struct Binding {
    /// The ingest operation its runs call.
    pub operation: String,
    /// The `config` it was attached with, passed to every call.
    pub config: Value,
    /// How long after its last settled run it runs again without a wake.
    pub interval: Duration,
    /// How often a resync pass runs; `None` is off, the default.
    pub resync_every: Option<Duration>,
    resync_due: Option<Instant>,
    pass: Option<Pass>,
    /// The last finished pass: `{started_at_ms, finished_at_ms, pages, added,
    /// removed}`.
    last_resync: Option<Value>,
    /// A wake or a full batch asked for a steady-state call, which runs
    /// between a pass's pages.
    step_wanted: bool,
    last_was_page: bool,
    /// The operation declares `reports_catch_up` (projections v1 §5).
    reports_catch_up: bool,
    /// It answered `caught_up: true` since its last attach or reset.
    caught_up: bool,
    /// The ledger position a resumed binding catches up to, sampled once.
    catch_up_target: Option<Value>,
    /// The earliest pending `live_until` among its nodes, in ms since the
    /// epoch by the runtime's clock (projections v1 §4).
    sweep_at: Option<i64>,
    /// Bumped by every attach and reset. A run started under another epoch
    /// is dropped when it settles.
    pub epoch: u64,
    state: RunState,
    backoff: Duration,
    retry_at: Option<Instant>,
    next_tick: Instant,
    consecutive_resets: u32,
    runs_started: u64,
    runs_settled: u64,
    /// The in-flight run's start, until it settles.
    started_at_ms: Option<u64>,
    started: Option<Instant>,
    run_cpu: Option<Duration>,
    last_duration: Option<Duration>,
    last_cpu: Option<Duration>,
    /// The last settled run: its start, its settle and its outcome.
    last: Option<(Option<u64>, u64, Settled)>,
    last_error: Option<Value>,
    /// Why the binding was last reset: a provider's reason (projections v1
    /// §3), `provider` when it gave none, or `config_changed` on attach.
    last_reset_reason: Option<String>,
    generation: Option<u64>,
    source: Value,
    source_retry_at: Option<Instant>,
}

/// Each binding's last failed run and its number of failed runs, for a
/// kernel's health view. `ingest.status` does not carry them.
#[derive(Clone, Default)]
pub struct Diagnostics {
    failures: Arc<Mutex<BTreeMap<BindingKey, (Value, u64)>>>,
}
impl Diagnostics {
    /// Add `last_failure` (`{at_ms, code, message}` or `null`) and
    /// `failed_runs` to each binding status in the array `feeds`.
    pub fn enrich(&self, feeds: &mut Value) {
        let failures = self.failures.lock().unwrap_or_else(|p| p.into_inner());
        for feed in feeds.as_array_mut().into_iter().flatten() {
            let graph = feed["graph"]
                .as_str()
                .or_else(|| feed["document_id"].as_str())
                .unwrap_or("");
            let key = (
                graph.to_owned(),
                feed["binding"].as_str().unwrap_or("").to_owned(),
            );
            let (last, count) = failures.get(&key).cloned().unwrap_or((Value::Null, 0));
            feed["last_failure"] = last;
            feed["failed_runs"] = json!(count);
        }
    }
}

/// Every attached binding and its coalescing state.
pub struct Bindings {
    bindings: BTreeMap<BindingKey, Binding>,
    epochs: u64,
    diagnostics: Diagnostics,
    wakes: (Sender<BindingKey>, Receiver<BindingKey>),
    owner: Arc<Mutex<Option<crate::service::OwnerWaker>>>,
}

impl Default for Bindings {
    fn default() -> Self {
        Self {
            bindings: BTreeMap::new(),
            epochs: 0,
            diagnostics: Diagnostics::default(),
            wakes: crossbeam_channel::unbounded(),
            owner: Arc::new(Mutex::new(None)),
        }
    }
}

impl Bindings {
    /// A handle to these bindings' recorded failures. Clones share them.
    pub fn diagnostics(&self) -> Diagnostics {
        self.diagnostics.clone()
    }

    /// A handle that wakes these bindings from any thread.
    pub fn waker(&self) -> IngestWaker {
        IngestWaker {
            sender: self.wakes.0.clone(),
            owner: self.owner.clone(),
        }
    }

    pub(crate) fn set_owner_waker(&mut self, waker: crate::service::OwnerWaker) {
        // Always poll once after installation: producers may have posted
        // work before the owner existed and before they could signal it.
        waker.wake();
        *self.owner.lock().expect("ingest owner waker") = Some(waker);
    }

    /// Wakes posted through an [`IngestWaker`] since the last drain.
    pub fn posted_wakes(&self) -> Vec<BindingKey> {
        self.wakes.1.try_iter().collect()
    }

    /// Attach, or replace an attached binding of the same name. Returns its
    /// epoch. A replaced binding's run in flight is dropped when it settles.
    pub fn attach(
        &mut self,
        key: BindingKey,
        operation: String,
        config: Value,
        interval: Duration,
        resync_every: Option<Duration>,
        reports_catch_up: bool,
    ) -> u64 {
        self.epochs += 1;
        let previous = self.bindings.remove(&key);
        self.bindings.insert(
            key,
            Binding {
                operation,
                config,
                interval,
                resync_every,
                resync_due: resync_every.map(|every| Instant::now() + every),
                pass: None,
                last_resync: previous.as_ref().and_then(|b| b.last_resync.clone()),
                step_wanted: false,
                last_was_page: false,
                reports_catch_up,
                caught_up: false,
                catch_up_target: None,
                sweep_at: None,
                epoch: self.epochs,
                state: RunState::Idle,
                backoff: Duration::ZERO,
                retry_at: None,
                next_tick: Instant::now() + interval,
                consecutive_resets: 0,
                runs_started: previous.as_ref().map_or(0, |b| b.runs_started),
                runs_settled: previous.as_ref().map_or(0, |b| b.runs_settled),
                started_at_ms: None,
                started: None,
                run_cpu: None,
                last_duration: None,
                last_cpu: None,
                last: None,
                last_error: None,
                last_reset_reason: previous.and_then(|b| b.last_reset_reason),
                generation: None,
                source: json!({"state": "none", "restarts": 0}),
                source_retry_at: None,
            },
        );
        self.epochs
    }

    /// A new epoch for a binding about to be reset, so a run in flight
    /// cannot commit into the half-reset stream. The reset binding catches
    /// up again from its bootstrap, and a pass in progress is abandoned.
    pub fn bump_epoch(&mut self, key: &BindingKey) -> Option<u64> {
        self.epochs += 1;
        let binding = self.bindings.get_mut(key)?;
        binding.epoch = self.epochs;
        binding.caught_up = false;
        binding.catch_up_target = None;
        binding.pass = None;
        Some(binding.epoch)
    }

    /// Whether the binding has answered `caught_up: true` since its last
    /// attach or reset; `None` when its operation doesn't report catch-up.
    pub fn caught_up(&self, key: &BindingKey) -> Option<bool> {
        self.bindings
            .get(key)
            .and_then(|binding| binding.reports_catch_up.then_some(binding.caught_up))
    }

    /// The catch-up target the provider sampled, if any.
    pub fn catch_up_target(&self, key: &BindingKey) -> Option<&Value> {
        self.bindings.get(key)?.catch_up_target.as_ref()
    }

    /// A reporting run's answer: the target it sampled, kept only the first
    /// time, and whether its committed cursor reached the target.
    pub fn report_catch_up(&mut self, key: &BindingKey, target: Option<Value>, caught_up: bool) {
        if let Some(binding) = self.bindings.get_mut(key) {
            if binding.catch_up_target.is_none() {
                binding.catch_up_target = target;
            }
            binding.caught_up |= caught_up;
        }
    }

    /// The pass in progress.
    pub fn pass(&self, key: &BindingKey) -> Option<&Pass> {
        self.bindings.get(key)?.pass.as_ref()
    }

    /// The pass in progress, for its page commits and for steady-state
    /// commits to record their keys in.
    pub fn pass_mut(&mut self, key: &BindingKey) -> Option<&mut Pass> {
        self.bindings.get_mut(key)?.pass.as_mut()
    }

    /// The pass's last page committed: record it and schedule the next.
    pub fn finish_pass(&mut self, key: &BindingKey, removed: usize) {
        let Some(binding) = self.bindings.get_mut(key) else {
            return;
        };
        let Some(pass) = binding.pass.take() else {
            return;
        };
        binding.last_resync = Some(json!({
            "started_at_ms": pass.started_at_ms,
            "finished_at_ms": now_ms(),
            "pages": pass.pages,
            "added": pass.added,
            "removed": removed,
        }));
        binding.resync_due = binding.resync_every.map(|every| Instant::now() + every);
    }

    /// Set the earliest pending `live_until` of the binding's nodes.
    pub fn sweep_at(&mut self, key: &BindingKey, at: Option<i64>) {
        if let Some(binding) = self.bindings.get_mut(key) {
            binding.sweep_at = at;
        }
    }

    /// Record why a binding is being reset (projections v1 §3).
    pub fn reset_reason(&mut self, key: &BindingKey, reason: &str) {
        if let Some(binding) = self.bindings.get_mut(key) {
            binding.last_reset_reason = Some(reason.into());
        }
    }

    /// Remove a binding and its recorded failures; false when it wasn't
    /// attached. A run in flight is dropped when it answers.
    pub fn detach(&mut self, key: &BindingKey) -> bool {
        self.diagnostics
            .failures
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(key);
        self.bindings.remove(key).is_some()
    }

    /// Remove every binding of a graph, and their recorded failures.
    pub fn detach_graph(&mut self, graph_id: &str) {
        self.diagnostics
            .failures
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|(graph, _), _| graph != graph_id);
        self.bindings.retain(|(graph, _), _| graph != graph_id);
    }

    /// The binding attached under `key`.
    pub fn get(&self, key: &BindingKey) -> Option<&Binding> {
        self.bindings.get(key)
    }

    /// Record the state of a binding's source process, which `ingest.status`
    /// reports as `source`. A nonzero `backoff_ms` counts down from now.
    pub fn source_state(&mut self, key: &BindingKey, source: Value) {
        if let Some(binding) = self.bindings.get_mut(key) {
            binding.source_retry_at = source["backoff_ms"]
                .as_u64()
                .filter(|delay| *delay > 0)
                .map(|delay| Instant::now() + Duration::from_millis(delay));
            binding.source = source;
        }
    }

    /// The key of every attached binding, sorted.
    pub fn keys(&self) -> impl Iterator<Item = &BindingKey> {
        self.bindings.keys()
    }

    /// A wake. Returns true when a run must start now (the binding was idle).
    /// A running binding becomes dirty and runs once more when it settles.
    /// Any wake resets the backoff.
    pub fn wake(&mut self, key: &BindingKey) -> bool {
        let Some(binding) = self.bindings.get_mut(key) else {
            return false;
        };
        binding.backoff = Duration::ZERO;
        binding.retry_at = None;
        binding.step_wanted = true;
        match binding.state {
            RunState::Idle => true,
            RunState::Running => {
                binding.state = RunState::RunningDirty;
                false
            }
            RunState::RunningDirty => false,
        }
    }

    /// A binding `due` named: its retry, safety-net tick, resync pass or
    /// expiry sweep came round. Returns true when a run must start now.
    ///
    /// Unlike [`Bindings::wake`] it keeps the backoff, so a failing binding's
    /// retries double up to BACKOFF_MAX, and it asks for no step, so a failed
    /// resync page is retried as that page. `due` names only idle
    /// bindings. The retry itself is consumed; the next settle sets a new one.
    pub fn due_wake(&mut self, key: &BindingKey) -> bool {
        let Some(binding) = self.bindings.get_mut(key) else {
            return false;
        };
        if binding.state != RunState::Idle {
            return false;
        }
        binding.retry_at = None;
        true
    }

    /// The owner starts a run for a binding the last wake or settle said to
    /// run. Returns its epoch and what the run calls for.
    ///
    /// A due resync pass starts once the binding has caught up, when its
    /// operation reports catch-up. While a pass runs, its pages and wanted
    /// steady-state calls alternate, so neither starves the other.
    pub fn start(
        &mut self,
        key: &BindingKey,
        generation: u64,
        reports_catch_up: bool,
    ) -> Option<(u64, RunKind)> {
        let binding = self.bindings.get_mut(key)?;
        binding.reports_catch_up = reports_catch_up;
        if binding.pass.is_none() && binding.resync_ready(Instant::now()) {
            binding.pass = Some(Pass {
                page: Value::Null,
                started_at_ms: now_ms(),
                pages: 0,
                recorded: BTreeSet::new(),
                added: 0,
            });
        }
        let kind = match &binding.pass {
            Some(pass) if !(binding.step_wanted && binding.last_was_page) => {
                RunKind::Page(pass.page.clone())
            }
            _ => {
                binding.step_wanted = false;
                RunKind::Step
            }
        };
        binding.last_was_page = matches!(kind, RunKind::Page(_));
        binding.state = RunState::Running;
        binding.runs_started += 1;
        binding.started_at_ms = Some(now_ms());
        binding.started = Some(Instant::now());
        binding.run_cpu = None;
        binding.generation = Some(generation);
        Some((binding.epoch, kind))
    }

    /// A run of an earlier epoch ended after its binding was re-attached:
    /// its batch is dropped, but it still counts as settled.
    pub fn dropped(&mut self, key: &BindingKey) {
        if let Some(binding) = self.bindings.get_mut(key) {
            binding.runs_settled += 1;
            if binding.runs_settled == binding.runs_started {
                binding.started_at_ms = None;
            }
        }
    }

    /// Whether the binding's last settled run was a reset, so a second reset
    /// in a row is an error rather than another reset commit.
    pub fn reset_again(&self, key: &BindingKey) -> bool {
        self.bindings
            .get(key)
            .is_some_and(|binding| binding.consecutive_resets > 0)
    }

    /// Supply measured worker-call plus owner-commit CPU for the active run.
    pub fn run_cpu(&mut self, key: &BindingKey, cpu: Option<Duration>) {
        if let Some(binding) = self.bindings.get_mut(key) {
            binding.run_cpu = cpu;
        }
    }

    /// Record a settled run. Returns true when the binding must run again
    /// now: it was woken while running, or asked for more, or was reset.
    pub fn settle(&mut self, key: &BindingKey, settled: Settled) -> bool {
        let Some(binding) = self.bindings.get_mut(key) else {
            return false;
        };
        let now = Instant::now();
        binding.runs_settled += 1;
        binding.next_tick = now + binding.interval;
        let dirty = binding.state == RunState::RunningDirty;
        // A pass keeps running its pages until the last one commits.
        let passing = binding.pass.is_some();
        let again = match &settled {
            Settled::Committed { more, .. } => {
                binding.backoff = Duration::ZERO;
                binding.retry_at = None;
                binding.last_error = None;
                if *more && !binding.last_was_page {
                    binding.step_wanted = true;
                }
                *more || dirty || passing
            }
            Settled::Unchanged => {
                binding.backoff = Duration::ZERO;
                binding.retry_at = None;
                binding.last_error = None;
                dirty || passing
            }
            Settled::Reset { .. } => true,
            Settled::Discarded { .. } => true,
            Settled::Error { code, message } => {
                let last_failure = json!({"at_ms":now_ms(),"code":code,"message":message});
                {
                    let mut failures = self
                        .diagnostics
                        .failures
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    let history = failures.entry(key.clone()).or_insert((Value::Null, 0));
                    history.0 = last_failure;
                    history.1 = history.1.saturating_add(1);
                }
                crate::perf::emit_log(json!({
                    "ts":crate::clock::format_rfc3339(now_ms() as i64),
                    "level":"error", "component":"cardo-runtime", "event":"ingest.failed",
                    "data":{"graph":key.0,"binding":key.1,"operation":binding.operation,"code":code,"message":message}
                }));
                binding.last_error = settled.error();
                if dirty {
                    true
                } else {
                    binding.backoff = if binding.backoff.is_zero() {
                        BACKOFF_MIN
                    } else {
                        (binding.backoff * 2).min(BACKOFF_MAX)
                    };
                    binding.retry_at = Some(now + binding.backoff);
                    false
                }
            }
        };
        binding.consecutive_resets = match settled {
            Settled::Reset { .. } => binding.consecutive_resets + 1,
            Settled::Discarded { .. } => binding.consecutive_resets,
            _ => 0,
        };
        let sample = crate::perf::Measurement {
            wall: binding
                .started
                .take()
                .map_or(Duration::ZERO, |at| at.elapsed()),
            cpu: binding.run_cpu.take(),
        };
        binding.last_duration = Some(sample.wall);
        binding.last_cpu = sample.cpu;
        let name = format!("ingest.{}.run", key.1);
        crate::perf::record_measurement(&name, sample);
        crate::perf::warn_run(
            &name,
            &key.0,
            &key.1,
            sample,
            settled.name(),
            settled.edits(),
        );
        binding.last = Some((binding.started_at_ms.take(), now_ms(), settled));
        binding.state = if again {
            RunState::Running
        } else {
            RunState::Idle
        };
        again
    }

    /// Idle bindings whose backoff expired, whose safety-net interval since
    /// the last settled run elapsed (ingest spec §6), whose resync pass is
    /// due (projections v1 §2.1), or whose earliest `live_until` is at or
    /// before `wall`, the runtime clock's now in ms (§4). A binding in
    /// backoff waits for its retry.
    pub fn due(&self, now: Instant, wall: i64) -> Vec<BindingKey> {
        self.bindings
            .iter()
            .filter(|(_, binding)| {
                binding.state == RunState::Idle
                    && match binding.retry_at {
                        Some(retry) => retry <= now,
                        None => {
                            binding.next_tick <= now
                                || binding.resync_ready(now)
                                || binding.sweep_at.is_some_and(|at| at <= wall)
                        }
                    }
            })
            .map(|(key, _)| key.clone())
            .collect()
    }

    /// The next deadline of the same idle bindings considered by `due`.
    /// Backoff overrides every other schedule; running bindings have none.
    /// Translate expiry sweeps using the adapter's wall clock, not the
    /// process's system clock (a kernel may supply a different clock).
    pub fn next_deadline(&self, now: Instant, wall: i64) -> Option<Instant> {
        self.bindings
            .values()
            .filter(|binding| binding.state == RunState::Idle)
            .map(|binding| {
                if let Some(retry) = binding.retry_at {
                    return retry;
                }
                let sweep = binding.sweep_at.and_then(|at| {
                    now.checked_add(Duration::from_millis(at.saturating_sub(wall).max(0) as u64))
                });
                [Some(binding.next_tick), binding.resync_deadline(), sweep]
                    .into_iter()
                    .flatten()
                    .min()
                    .expect("idle binding has a safety tick")
            })
            .min()
    }

    /// `ingest.status` for one binding (ingest spec §7). A run in flight
    /// longer than `timeout` is an `overrun` (projections v1 §1): an
    /// in-process worker that can't be killed is still awaited, in view.
    pub fn status(
        &self,
        key: &BindingKey,
        provider: Option<&str>,
        cursor: Option<(&Value, u64)>,
        timeout: Duration,
    ) -> Option<Value> {
        let binding = self.bindings.get(key)?;
        let now = Instant::now();
        let last_run = binding
            .last
            .as_ref()
            .map(|(started_at_ms, settled_at_ms, settled)| {
                let mut run = settled.event(&key.0, &key.1);
                let run_map = run.as_object_mut().expect("event is an object");
                run_map.remove("document_id");
                run_map.remove("binding");
                // Quarantine is durable and lives on the cursor node, so
                // `last_run` omits it (ingest spec §7).
                run_map.remove("quarantined");
                run_map.insert("started_at_ms".into(), json!(started_at_ms));
                run_map.insert("settled_at_ms".into(), json!(settled_at_ms));
                run_map.insert(
                    "duration_ms".into(),
                    json!(
                        binding
                            .last_duration
                            .map(|wall| wall.as_secs_f64() * 1000.0)
                    ),
                );
                run_map.insert(
                    "cpu_ms".into(),
                    json!(binding.last_cpu.map(|cpu| cpu.as_secs_f64() * 1000.0)),
                );
                run
            });
        let mut source = binding.source.clone();
        if let Some(retry) = binding.source_retry_at {
            source["backoff_ms"] = json!(retry.saturating_duration_since(now).as_millis() as u64);
        }
        Some(json!({
            "document_id": key.0,
            "binding": key.1,
            "operation": binding.operation,
            "provider": provider,
            "generation": binding.generation,
            "config": binding.config,
            "interval_ms": binding.interval.as_millis() as u64,
            "state": if binding.last_error.as_ref().is_some_and(|e| e["code"] == "source_unavailable") { "source_unavailable" } else { binding.state.name() },
            "cursor": cursor.map(|(value, _)| value.clone()),
            "cursor_revision": cursor.map(|(_, revision)| revision),
            "cursor_bytes": cursor.map(|(value, _)| serde_json::to_vec(value).expect("cursor serializes").len()),
            "runs": {"started": binding.runs_started, "settled": binding.runs_settled},
            "last_run": last_run,
            "current_run": binding.started_at_ms.map(|started_at_ms| {
                let running_ms = now_ms().saturating_sub(started_at_ms);
                json!({
                    "started_at_ms": started_at_ms,
                    "running_ms": running_ms,
                    "overrun": running_ms > timeout.as_millis() as u64,
                })
            }),
            "last_error": binding.last_error,
            "last_reset_reason": binding.last_reset_reason,
            "caught_up": binding.reports_catch_up.then_some(binding.caught_up),
            "catch_up_target": binding.catch_up_target,
            "live_until_next_ms": binding.sweep_at,
            "resync": binding.resync_every.map(|every| json!({
                "every_ms": every.as_millis() as u64,
                "running": binding.pass.as_ref().map(|pass| json!({
                    "started_at_ms": pass.started_at_ms,
                    "pages": pass.pages,
                    "recorded": pass.recorded.len(),
                })),
                "last_resync_at_ms": binding.last_resync.as_ref().map(|last| last["finished_at_ms"].clone()),
                "last": binding.last_resync,
            })),
            "backoff_ms": binding
                .retry_at
                .map_or(0, |retry| retry.saturating_duration_since(now).as_millis() as u64),
            "next_tick_ms": (binding.state == RunState::Idle && binding.retry_at.is_none())
                .then(|| binding.next_tick.saturating_duration_since(now).as_millis() as u64),
            "source": source,
        }))
    }
}

impl Binding {
    /// A pass is due and may start: its interval elapsed and, when the
    /// operation reports catch-up, the binding has caught up.
    fn resync_ready(&self, now: Instant) -> bool {
        self.resync_deadline().is_some_and(|due| due <= now)
    }

    fn resync_deadline(&self) -> Option<Instant> {
        self.resync_due
            .filter(|_| self.pass.is_none() && (!self.reports_catch_up || self.caught_up))
    }
}
