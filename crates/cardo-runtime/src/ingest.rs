//! The ingest runtime's run state (ingest spec §4, §6, §7): bindings, wake
//! coalescing, backoff and the safety-net schedule. The owner drives it; a
//! provider never sees it. Runs themselves are started and committed by the
//! adapter that owns the documents ([`crate::core_adapter`]).
//!
//! [`LedgerIngest`] is the ledger-backed ingest provider over a
//! [`Projector`] (docs/cardo-projections-v1.md §2).

mod ledger;

pub use ledger::{Applied, BootstrapPage, LedgerIngest, Projector, ProjectorError, forward_wake};

use crossbeam_channel::{Receiver, Sender};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// The most edits one ingest call may return; `more` asks for another run.
pub const INGEST_LIMIT: usize = 1000;
pub const DEFAULT_INTERVAL_MS: u64 = 60_000;
pub const MIN_INTERVAL_MS: u64 = 1_000;
const BACKOFF_MIN: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(60);

/// The fixed id of a binding's cursor node (ingest spec §3.2).
pub fn cursor_id(binding: &str) -> String {
    format!("ingest-cursor:{binding}")
}

/// A binding is named per document.
pub type BindingKey = (String, String);

/// Wakes a binding from outside the owner: a source supervisor, a hook, a
/// test. A wake carries no payload and coalesces (ingest spec §4).
#[derive(Clone)]
pub struct IngestWaker {
    sender: Sender<BindingKey>,
}

impl IngestWaker {
    /// False once the runtime has stopped. An unknown binding is ignored.
    pub fn wake(&self, document_id: &str, binding: &str) -> bool {
        self.sender
            .send((document_id.into(), binding.into()))
            .is_ok()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunState {
    Idle,
    Running,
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
        receipt_id: String,
        /// The receipt's cause (wire v2 §12).
        cause: Option<Value>,
        edits: usize,
        cursor_changed: bool,
        more: bool,
    },
    /// Nothing new: no edits and the same cursor, so no commit.
    Unchanged,
    /// The provider could not read its cursor; the binding was reset and
    /// bootstraps next.
    Reset {
        receipt_id: Option<String>,
    },
    /// The cursor moved, the document was reset or the registry changed
    /// during the call: the batch was dropped and the binding runs again.
    Discarded {
        reason: String,
    },
    Error {
        code: String,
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
    pub fn event(&self, document_id: &str, binding: &str) -> Value {
        let mut event = json!({
            "document_id": document_id,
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
        if let Some(error) = self.error() {
            event["error"] = error;
        }
        event
    }
}

pub struct Binding {
    pub operation: String,
    pub config: Value,
    pub interval: Duration,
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

/// Every attached binding and its coalescing state.
pub struct Bindings {
    bindings: BTreeMap<BindingKey, Binding>,
    epochs: u64,
    wakes: (Sender<BindingKey>, Receiver<BindingKey>),
}

impl Default for Bindings {
    fn default() -> Self {
        Self {
            bindings: BTreeMap::new(),
            epochs: 0,
            wakes: crossbeam_channel::unbounded(),
        }
    }
}

impl Bindings {
    pub fn waker(&self) -> IngestWaker {
        IngestWaker {
            sender: self.wakes.0.clone(),
        }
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
    ) -> u64 {
        self.epochs += 1;
        let previous = self.bindings.remove(&key);
        self.bindings.insert(
            key,
            Binding {
                operation,
                config,
                interval,
                epoch: self.epochs,
                state: RunState::Idle,
                backoff: Duration::ZERO,
                retry_at: None,
                next_tick: Instant::now() + interval,
                consecutive_resets: 0,
                runs_started: previous.as_ref().map_or(0, |b| b.runs_started),
                runs_settled: previous.as_ref().map_or(0, |b| b.runs_settled),
                started_at_ms: None,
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
    /// cannot commit into the half-reset stream.
    pub fn bump_epoch(&mut self, key: &BindingKey) -> Option<u64> {
        self.epochs += 1;
        let binding = self.bindings.get_mut(key)?;
        binding.epoch = self.epochs;
        Some(binding.epoch)
    }

    /// Record why a binding is being reset (projections v1 §3).
    pub fn reset_reason(&mut self, key: &BindingKey, reason: &str) {
        if let Some(binding) = self.bindings.get_mut(key) {
            binding.last_reset_reason = Some(reason.into());
        }
    }

    pub fn detach(&mut self, key: &BindingKey) -> bool {
        self.bindings.remove(key).is_some()
    }

    pub fn detach_document(&mut self, document_id: &str) {
        self.bindings
            .retain(|(document, _), _| document != document_id);
    }

    pub fn get(&self, key: &BindingKey) -> Option<&Binding> {
        self.bindings.get(key)
    }

    pub fn source_state(&mut self, key: &BindingKey, source: Value) {
        if let Some(binding) = self.bindings.get_mut(key) {
            binding.source_retry_at = source["backoff_ms"]
                .as_u64()
                .filter(|delay| *delay > 0)
                .map(|delay| Instant::now() + Duration::from_millis(delay));
            binding.source = source;
        }
    }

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
        match binding.state {
            RunState::Idle => true,
            RunState::Running => {
                binding.state = RunState::RunningDirty;
                false
            }
            RunState::RunningDirty => false,
        }
    }

    /// The owner starts a run for a binding the last wake or settle said to
    /// run. Returns its epoch.
    pub fn start(&mut self, key: &BindingKey, generation: u64) -> Option<u64> {
        let binding = self.bindings.get_mut(key)?;
        binding.state = RunState::Running;
        binding.runs_started += 1;
        binding.started_at_ms = Some(now_ms());
        binding.generation = Some(generation);
        Some(binding.epoch)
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
        let again = match &settled {
            Settled::Committed { more, .. } => {
                binding.backoff = Duration::ZERO;
                binding.retry_at = None;
                binding.last_error = None;
                *more || dirty
            }
            Settled::Unchanged => {
                binding.backoff = Duration::ZERO;
                binding.retry_at = None;
                binding.last_error = None;
                dirty
            }
            Settled::Reset { .. } => true,
            Settled::Discarded { .. } => true,
            Settled::Error { .. } => {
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
        binding.last = Some((binding.started_at_ms.take(), now_ms(), settled));
        binding.state = if again {
            RunState::Running
        } else {
            RunState::Idle
        };
        again
    }

    /// Idle bindings whose backoff expired or whose safety-net interval
    /// since the last settled run elapsed (ingest spec §6). A binding in
    /// backoff waits for its retry, not its interval.
    pub fn due(&self, now: Instant) -> Vec<BindingKey> {
        self.bindings
            .iter()
            .filter(|(_, binding)| {
                binding.state == RunState::Idle
                    && match binding.retry_at {
                        Some(retry) => retry <= now,
                        None => binding.next_tick <= now,
                    }
            })
            .map(|(key, _)| key.clone())
            .collect()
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
                run_map.insert("started_at_ms".into(), json!(started_at_ms));
                run_map.insert("settled_at_ms".into(), json!(settled_at_ms));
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
            "state": binding.state.name(),
            "cursor": cursor.map(|(value, _)| value.clone()),
            "cursor_revision": cursor.map(|(_, revision)| revision),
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
            "backoff_ms": binding
                .retry_at
                .map_or(0, |retry| retry.saturating_duration_since(now).as_millis() as u64),
            "next_tick_ms": (binding.state == RunState::Idle && binding.retry_at.is_none())
                .then(|| binding.next_tick.saturating_duration_since(now).as_millis() as u64),
            "source": source,
        }))
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}
