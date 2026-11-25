//! Neutral job records and payload retention (lattice v1 §9.5).
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::mpsc::{SyncSender, sync_channel};
use std::sync::{Arc, OnceLock};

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
    pub result: Option<Arc<Value>>,
    /// Immutable opaque resource witness, released with the payload.
    pub resources: Value,
    pub payload_bytes: usize,
    pub diagnostics: Vec<Value>,
    pub domain_diagnostics: Value,
    pub invalidation: Option<Value>,
    pub late_result: Option<Value>,
    pub worker_reclaimed: bool,
    pub cancel_requested: bool,
    pub cancel: Arc<std::sync::atomic::AtomicBool>,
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
        if let Some(result) = self.result.take() {
            free_off_owner(result);
        }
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
    pub fn result(&self, allow_stale: bool) -> Result<Arc<Value>, ExecutionError> {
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

/// Released results waiting for the release thread. Past this many, the
/// releasing thread frees the result itself, so a burst of releases holds at
/// most this many results plus the one being freed.
const RELEASE_BACKLOG: usize = 4;

/// Free a released result on the one long-lived release thread, so the
/// owner thread does not pay for dropping a large payload while it
/// schedules the next job. Frees it here when the thread cannot be started
/// or is behind.
fn free_off_owner(result: Arc<Value>) {
    static RELEASES: OnceLock<Option<SyncSender<Arc<Value>>>> = OnceLock::new();
    let releases = RELEASES.get_or_init(|| {
        let (tx, rx) = sync_channel::<Arc<Value>>(RELEASE_BACKLOG);
        std::thread::Builder::new()
            .name("cardo-release".into())
            .spawn(move || rx.into_iter().for_each(drop))
            .ok()
            .map(|_| tx)
    });
    if let Some(tx) = releases {
        // Refused when full: the error owns the result and frees it here.
        let _ = tx.try_send(result);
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    fn finished(result: Value) -> Job {
        Job {
            job_id: "job-1".into(),
            binding: ExecutionBinding {
                fence: WholeGraphFence {
                    graph_id: "doc".into(),
                    session: "session".into(),
                    revision: 1,
                },
                registry_generation: 1,
                provider_id: "provider".into(),
                provider_generation: 1,
                context_id: "context".into(),
                applicability: BTreeMap::new(),
                context: Value::Null,
            },
            state: JobState::Succeeded,
            result: Some(Arc::new(result)),
            resources: json!({"witness": 1}),
            payload_bytes: 10,
            diagnostics: Vec::new(),
            domain_diagnostics: Value::Null,
            invalidation: None,
            late_result: None,
            worker_reclaimed: false,
            cancel_requested: false,
            cancel: Arc::default(),
            queued_at_ns: 0,
            started_at_ns: None,
            finished_at_ns: None,
            sequence: 1,
            executor_retired: true,
            release_pending: None,
            released: None,
            inspection_retained: true,
        }
    }

    /// A burst of releases, each far faster than freeing its payload, keeps
    /// at most the backlog alive, and every payload is freed soon after.
    #[test]
    fn released_results_are_freed_promptly_without_piling_up() {
        let jobs: Vec<Job> = (0..16)
            .map(|i| {
                finished(json!(
                    (0..50_000).map(|n| format!("{i}-{n}")).collect::<Vec<_>>()
                ))
            })
            .collect();
        let freed: Vec<_> = jobs
            .iter()
            .map(|job| Arc::downgrade(job.result.as_ref().expect("result")))
            .collect();
        let mut most_alive = 0;
        for (n, mut job) in jobs.into_iter().enumerate() {
            job.release("evaluation_superseded", 5, Some("job-2"));
            assert!(job.result.is_none() && job.resources.is_null());
            assert_eq!((job.payload_bytes, job.inspection_retained), (0, false));
            assert_eq!(
                job.released,
                Some(json!({"reason": "evaluation_superseded", "at_ns": 5,
                    "superseded_by": "job-2", "fields": RELEASABLE_FIELDS}))
            );
            let alive = freed[..=n].iter().filter(|w| w.strong_count() > 0).count();
            most_alive = most_alive.max(alive);
        }
        assert!(
            most_alive <= RELEASE_BACKLOG + 1,
            "{most_alive} released results alive at once"
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        while freed.iter().any(|w| w.strong_count() > 0) {
            assert!(
                Instant::now() < deadline,
                "a released result was never freed"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}
