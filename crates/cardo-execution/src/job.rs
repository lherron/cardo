//! Neutral job records and payload retention (lattice v1 §9.5).
use serde_json::{Value, json};
use std::collections::BTreeMap;

use crate::error::ExecutionError;
use cardo_core::WholeGraphFence;

/// Product-neutral execution identity: graph/session identity, source
/// revision, registry/provider generation, product context identity, and
/// applicability — without embedding product payloads.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionBinding {
    pub fence: WholeGraphFence,
    pub registry_generation: u64,
    pub provider_id: String,
    pub provider_generation: u64,
    /// Product-defined, stable context identity. It is intentionally not a
    /// page, geometry, image, or any other product payload.
    pub context_id: String,
    pub applicability: BTreeMap<String, String>,
    /// The opaque product context the job was asked under. Carried, never
    /// inspected: peer equality (supersession) is over the whole tuple,
    /// context included, so a different question keeps its own answer even
    /// when every other field agrees.
    pub context: Value,
}

/// The current product observation the shared layer compares bindings
/// against. Comparison, invalidation, obsolete state and late-result
/// suppression live here; products supply observations.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Currentness {
    pub fence: WholeGraphFence,
    pub registry_generation: u64,
    pub provider_id: String,
    pub provider_generation: u64,
    pub context_id: String,
    pub applicability: BTreeMap<String, String>,
    pub context: Value,
}

impl Currentness {
    pub fn matches(&self, binding: &ExecutionBinding) -> bool {
        self.fence == binding.fence
            && self.registry_generation == binding.registry_generation
            && self.provider_id == binding.provider_id
            && self.provider_generation == binding.provider_generation
            && self.context_id == binding.context_id
            && self.applicability == binding.applicability
            && self.context == binding.context
    }
}

/// Supplies the current product identity, revision, provider/resource
/// observations, and applicability inputs for one product context.
pub trait CurrentnessObserver<C>: Send + Sync + 'static {
    fn observe(&self, context: &C) -> Result<Currentness, ExecutionError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobState {
    Queued,
    Running,
    Succeeded,
    Failed,
    Canceled,
    Obsolete,
}

impl JobState {
    pub fn as_str(self) -> &'static str {
        match self {
            JobState::Queued => "queued",
            JobState::Running => "running",
            JobState::Succeeded => "succeeded",
            JobState::Failed => "failed",
            JobState::Canceled => "canceled",
            JobState::Obsolete => "obsolete",
        }
    }

    /// Whether the job will never change state on its own again.
    ///
    /// `Obsolete` is terminal even while its callback is still running: the
    /// result cannot become current, so there is nothing left for it to
    /// become.
    pub fn terminal(self) -> bool {
        !matches!(self, JobState::Queued | JobState::Running)
    }
}

/// One job. Product inputs stay in the domain, never in this table.
pub struct Job {
    pub job_id: String,
    pub binding: ExecutionBinding,
    pub state: JobState,
    pub result: Option<std::sync::Arc<Value>>,
    /// Immutable opaque resource witness, released with the payload.
    pub resources: Value,
    pub payload_bytes: usize,
    pub diagnostics: Vec<Value>,
    pub domain_diagnostics: Value,
    pub invalidation: Option<Value>,
    pub late_result: Option<Value>,
    pub worker_reclaimed: bool,
    pub cancel_requested: bool,
    pub cancel: std::sync::Arc<std::sync::atomic::AtomicBool>,
    pub queued_at_ns: u128,
    pub started_at_ns: Option<u128>,
    pub finished_at_ns: Option<u128>,
    pub sequence: u64,
    pub executor_retired: bool,
    pub release_pending: Option<String>,
    pub released: Option<Value>,
    pub inspection_retained: bool,
}

pub const RELEASABLE_FIELDS: [&str; 1] = ["result"];

impl ExecutionBinding {
    pub fn to_wire(&self) -> Value {
        json!({"fence": {"graph": self.fence.graph_id,
            "session": self.fence.session, "revision": self.fence.revision},
            "registry_generation": self.registry_generation, "context": self.context})
    }
}

impl Job {
    pub fn is_released(&self) -> bool {
        self.released.is_some()
    }
    pub fn release(&mut self, reason: &str, at_ns: u128, superseded_by: Option<&str>) {
        if self.is_released() {
            return;
        }
        self.result = None;
        self.resources = Value::Null;
        self.payload_bytes = 0;
        self.inspection_retained = false;
        self.released = Some(json!({"reason": reason, "at_ns": at_ns,
            "superseded_by": superseded_by, "fields": RELEASABLE_FIELDS}));
    }
    pub fn released_wire(&self) -> Option<&Value> {
        self.released.as_ref()
    }
    pub fn public_diagnostics(&self) -> Value {
        json!(self.diagnostics)
    }
    pub fn public_invalidation(&self) -> Value {
        json!(self.invalidation)
    }
    pub fn public_late_result(&self) -> Value {
        json!(self.late_result)
    }
    /// Retained for callers that compare observations explicitly. App result
    /// reads use the stored state alone, never this predicate.
    pub fn is_current(&self, current: &Currentness) -> bool {
        self.state == JobState::Succeeded && current.matches(&self.binding)
    }
    /// The single result authority used by wire and owner-thread handlers.
    pub fn result(&self, allow_stale: bool) -> Result<std::sync::Arc<Value>, ExecutionError> {
        if (self.state == JobState::Succeeded || (allow_stale && self.inspection_retained))
            && let Some(result) = &self.result
        {
            return Ok(result.clone());
        }
        Err(ExecutionError::with_details(
            "result_not_current",
            "job has no current result",
            json!({"job_id": self.job_id, "state": self.state.as_str(), "invalidation": self.invalidation,
                "payload_released": self.released, "allow_stale": true,
                "fix": "use allow_stale only for an explicitly retained inspection payload; otherwise start a new job"}),
        ))
    }

    pub fn status(&self) -> Value {
        json!({"job_id": self.job_id, "binding": self.binding.to_wire(),
            "graph": self.binding.fence.graph_id, "revision": self.binding.fence.revision,
            "state": self.state.as_str(), "finished": self.executor_retired,
            "diagnostics": self.domain_diagnostics, "errors": self.diagnostics,
            "invalidation": self.invalidation, "late_result": self.late_result,
            "payload_released": self.released, "payload_bytes": self.payload_bytes})
    }
    pub fn retained_bytes(&self) -> RetainedBytes {
        RetainedBytes {
            result: self.payload_bytes,
            account: self.status().to_string().len(),
        }
    }
}

/// The length of `value`'s compact JSON encoding, the same bytes
/// `to_string()` writes, counted without building the string.
pub(crate) fn encoded_len(value: &Value) -> usize {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    serde_json::to_writer(&mut count, value).map_or(0, |()| count.0)
}

#[derive(Default, Debug, Clone)]
pub struct RetainedBytes {
    pub result: usize,
    pub account: usize,
}
impl RetainedBytes {
    pub fn payload(&self) -> usize {
        self.result
    }
    pub fn account(&self) -> usize {
        self.account
    }
    pub fn total(&self) -> usize {
        self.payload() + self.account()
    }
}

#[derive(Default)]
pub struct Jobs {
    order: Vec<String>,
    map: BTreeMap<String, Job>,
}
impl Jobs {
    pub fn get(&self, id: &str) -> Option<&Job> {
        self.map.get(id)
    }
    pub fn get_mut(&mut self, id: &str) -> Option<&mut Job> {
        self.map.get_mut(id)
    }
    pub fn iter(&self) -> impl Iterator<Item = &Job> {
        self.order.iter().filter_map(|id| self.map.get(id))
    }
    pub fn job_ids(&self) -> Vec<String> {
        self.order.clone()
    }
    pub(crate) fn insert(&mut self, job: Job) {
        self.order.push(job.job_id.clone());
        self.map.insert(job.job_id.clone(), job);
    }
    pub fn len(&self) -> usize {
        self.map.len()
    }
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
    pub fn retained_bytes(&self) -> RetainedBytes {
        let mut total = RetainedBytes::default();
        for job in self.iter() {
            let bytes = job.retained_bytes();
            total.result += bytes.result;
            total.account += bytes.account;
        }
        total
    }
    pub(crate) fn retire(&mut self, id: &str, now: u128) {
        let Some(job) = self.map.get_mut(id) else {
            return;
        };
        job.executor_retired = true;
        let state = job.state;
        let binding = job.binding.clone();
        let sequence = job.sequence;
        if state == JobState::Succeeded {
            let older: Vec<_> = self
                .iter()
                .filter(|other| {
                    other.sequence < sequence
                        && !other.is_released()
                        && other.binding.fence.graph_id == binding.fence.graph_id
                        && other.binding.context == binding.context
                        && (!other.inspection_retained || other.binding == binding)
                })
                .map(|other| other.job_id.clone())
                .collect();
            for older_id in older {
                let older = self.map.get_mut(&older_id).expect("present");
                if older.state == JobState::Succeeded {
                    older.state = JobState::Obsolete;
                    older.invalidation =
                        Some(json!({"reason": "evaluation_superseded", "superseded_by": id}));
                }
                older.release("evaluation_superseded", now, Some(id));
            }
        } else if !job.inspection_retained {
            let reason = job
                .release_pending
                .take()
                .unwrap_or_else(|| state.as_str().into());
            job.release(&reason, now, None);
        }
    }
    pub(crate) fn active_count(&self) -> usize {
        self.iter().filter(|job| !job.state.terminal()).count()
    }
    pub(crate) fn queued_ids_except(&self, id: &str) -> Vec<String> {
        self.iter()
            .filter(|job| job.state == JobState::Queued && job.job_id != id)
            .map(|job| job.job_id.clone())
            .collect()
    }
}
