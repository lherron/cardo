//! Jobs, the job table, and the retention policy.
//!
//! Transferred verbatim from the host evaluation service with two
//! generalizations: the binding is the neutral [`ExecutionBinding`], and the
//! identity projection is the neutral [`IdentityMap`](crate::identity::IdentityMap)
//! with a product vocabulary. Payloads (`requested`, `inputs`, `result`,
//! `resources`, `structure`) and the presentation record are opaque product
//! values the layer counts and releases but never inspects — except the
//! dependency derivation, which reads the product's record vocabulary through
//! the same vocabulary object.
//!
//! Facade wire builders (`summary`, `status`, submit/cancel presentations)
//! are not here: projection of these records onto a product wire belongs to
//! the product composition, which also owns the presentation record stored
//! beside each job.

use serde_json::{Value, json};
use std::collections::BTreeMap;

use crate::error::ExecutionError;
use crate::identity::IdentityMap;

/// Product-neutral execution identity: document/session identity, source
/// revision, registry/provider generation, product context identity, and
/// applicability — without embedding product payloads.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionBinding {
    pub document_id: String,
    pub session_token: String,
    pub revision: u64,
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
    pub document_id: String,
    pub session_token: String,
    pub revision: u64,
    pub registry_generation: u64,
    pub provider_id: String,
    pub provider_generation: u64,
    pub context_id: String,
    pub applicability: BTreeMap<String, String>,
    pub context: Value,
}

impl Currentness {
    pub fn matches(&self, binding: &ExecutionBinding) -> bool {
        self.document_id == binding.document_id
            && self.session_token == binding.session_token
            && self.revision == binding.revision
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

/// One evaluation job, from queued to whatever it ended as.
pub struct Job {
    pub job_id: String,
    pub binding: ExecutionBinding,
    pub state: JobState,
    /// What the snapshot asked for, before anything ran.
    pub requested: Vec<Value>,
    /// Heavy product resources captured before evaluation. Opaque here;
    /// counted and released with the rest of the payload.
    pub image_resources: Value,
    /// Captured before insertion: no observable job state exists without its
    /// private-to-public identity projection.
    pub identity: IdentityMap,
    /// Opaque product presentation for facade readbacks (trial, page and
    /// context presentation). Small by contract: never counted, never
    /// released.
    pub presentation: Value,
    /// The page this job was started against, when the document has one.
    pub page: Option<Value>,
    /// Captured authored data reported back to the caller, never sent to a
    /// provider. Opaque here.
    pub structure: Option<Value>,
    /// Composed product result. Only ever set for a job that succeeded.
    pub result: Option<Value>,
    pub inputs: Vec<Value>,
    pub diagnostics: Vec<Value>,
    pub invalidation: Option<Value>,
    pub late_result: Option<Value>,
    pub worker_reclaimed: bool,
    pub cancel_requested: bool,
    pub queued_at_ns: u128,
    pub started_at_ns: Option<u128>,
    pub finished_at_ns: Option<u128>,
    /// How many objects the snapshot asked for. Its own field rather than
    /// `requested.len()` because releasing the snapshot must not silently
    /// turn every count a caller already reads into zero.
    pub object_count: usize,
    /// Submission order, monotonic within the service. Which of two equal
    /// bindings is the newer success is a fact about when they were ASKED
    /// for, not about which finished first or where the map happens to put
    /// them: an older job that completes late must not displace a newer one.
    pub sequence: u64,
    /// The executor has finished owning this job and will never write to it
    /// again.
    ///
    /// Neither `state.terminal()` nor an empty executing slot proves this.
    /// `Obsolete` is terminal while its callback is still inside the
    /// provider, and the executor clears the executing slot BEFORE it takes
    /// the job lock to publish its outcome. Releasing on either would race a
    /// writer. This flag is set by the executor itself, under the job-table
    /// lock, in both of its exit paths and only after the retained
    /// diagnostics are written.
    pub executor_retired: bool,
    /// Why this job was invalidated while its callback was still running.
    /// The release is owed and deferred to retirement, not forgotten.
    pub release_pending: Option<String>,
    /// Set once, when the heavy payload is actually released. Also the marker
    /// every reader uses to tell "this job has no result to give you" from
    /// "this job never produced any".
    pub released: Option<Value>,
    /// This succeeded snapshot was made `Obsolete` SOLELY because a packaged
    /// resource stopped matching its captured bytes, and its payload is being
    /// kept so `allow_stale` can still inspect those immutable bytes. It is
    /// never current, never an input to further work, and nothing moves it
    /// back to succeeded.
    ///
    /// This is a LIFETIME, not an exemption. The record releases when its
    /// ordinary binding stops being current, or when a newer submitted
    /// evaluation of the exact complete binding SUCCEEDS.
    pub inspection_retained: bool,
    /// Whether `diagnostics`, `invalidation` and `late_result` already hold
    /// their PUBLIC projection. Release projects them once, while the
    /// identity map is still there; this stops a later reader projecting an
    /// already-public value a second time.
    pub projected: bool,
}

/// The stable vocabulary `payload_released.fields` draws on.
///
/// Wire names where the field has one, so a caller reads back the same word
/// it would have read the data under. `dependencies` is here because it is
/// derived from `inputs` and disappears with them, and a caller who was
/// reading dependencies needs to be told so by name.
pub const RELEASABLE_FIELDS: [&str; 7] = [
    "dependencies",
    "identity_map",
    "image_resources",
    "inputs",
    "requested_objects",
    "result",
    "structure",
];

fn project_option(map: &IdentityMap, value: &Option<Value>) -> Option<Value> {
    value.as_ref().map(|inner| map.project_public(inner))
}

impl Job {
    /// Which objects each object's evaluation actually read, from the
    /// recorded inputs. Full reevaluation is what runs; this is what makes
    /// the dependencies inspectable anyway. The read edges are named by the
    /// product's record vocabulary; a job whose map carries no vocabulary
    /// derives nothing rather than something wrong.
    pub fn dependencies(&self) -> Value {
        let mut map: BTreeMap<String, Vec<String>> = BTreeMap::new();
        if let Some(vocabulary) = self.identity.vocabulary() {
            for input in &self.inputs {
                let Some(reader) = input
                    .get(vocabulary.reader_key)
                    .and_then(Value::as_str)
                else {
                    continue;
                };
                let source = match input.get("kind").and_then(Value::as_str) {
                    Some(kind) if kind == vocabulary.reference_kind => input
                        .get(vocabulary.reference_target_key)
                        .and_then(Value::as_str),
                    // A result read names the record whose OUTPUT was consumed.
                    // The structural binding edges are what scheduled the work;
                    // the authored reads explain what each computation consumed.
                    Some(kind) if kind == vocabulary.result_kind => input
                        .get(vocabulary.producer_key)
                        .and_then(Value::as_str),
                    _ => input.get(vocabulary.object_key).and_then(Value::as_str),
                };
                let Some(source) = source else { continue };
                let entry = map.entry(reader.to_string()).or_default();
                if !entry.iter().any(|id| id == source) {
                    entry.push(source.to_string());
                }
            }
        }
        self.identity.project_public(&json!(map))
    }

    pub fn is_released(&self) -> bool {
        self.released.is_some()
    }

    /// Release the heavy snapshot this job has no reader for.
    ///
    /// Called only once, and only after `executor_retired`. Every field is
    /// REPLACED with a fresh empty value rather than truncated, so the
    /// backing allocation is dropped instead of being kept as spare
    /// capacity -- clearing a `Vec` in place would leave every byte this
    /// exists to give back still held.
    ///
    /// `diagnostics`, `invalidation` and `late_result` stay. They are the
    /// record of why the job stopped mattering, and for a failed job the
    /// diagnostics are its entire readable outcome. They are projected to
    /// public HERE, once, because the identity map they are projected
    /// through is itself released a few lines below.
    pub fn release(&mut self, reason: &str, at_ns: u128, superseded_by: Option<&str>) {
        if self.released.is_some() {
            return;
        }
        debug_assert!(
            self.executor_retired,
            "a job is released only after the executor has finished owning it"
        );
        if !self.projected {
            self.diagnostics = self
                .identity
                .project_public(&json!(self.diagnostics))
                .as_array()
                .cloned()
                .unwrap_or_default();
            self.invalidation = project_option(&self.identity, &self.invalidation);
            self.late_result = project_option(&self.identity, &self.late_result);
            self.projected = true;
        }
        // Only what was actually there is named. Reporting a field as
        // released when it held nothing would tell a caller their data was
        // thrown away when it never existed.
        let mut fields: Vec<&'static str> = Vec::new();
        if !self.requested.is_empty() {
            fields.push("requested_objects");
            self.requested = Vec::new();
        }
        if !self.inputs.is_empty() {
            fields.push("inputs");
            fields.push("dependencies");
            self.inputs = Vec::new();
        }
        if self.result.take().is_some() {
            fields.push("result");
        }
        if self
            .image_resources
            .as_array()
            .is_some_and(|items| !items.is_empty())
        {
            fields.push("image_resources");
            self.image_resources = json!([]);
        }
        if self.structure.take().is_some() {
            fields.push("structure");
        }
        if !self.identity.is_empty() {
            fields.push("identity_map");
            self.identity = IdentityMap::empty();
        }
        fields.sort_unstable();
        debug_assert!(fields.iter().all(|name| RELEASABLE_FIELDS.contains(name)));
        // An inspection-retained record stops being inspection-retained the
        // moment its payload is gone.
        self.inspection_retained = false;
        let mut released = json!({
            "reason": reason,
            "at_ns": at_ns,
            "fields": fields,
        });
        // Only on the replacement path, and only ever here: `invalidation`
        // says why the result FIRST stopped being current, and this says why
        // it was finally released. Neither erases the other, which is what a
        // resource-obsolete record released by a later success needs.
        if let (Some(map), Some(replacement)) = (released.as_object_mut(), superseded_by) {
            map.insert("superseded_by".into(), json!(replacement));
        }
        self.released = Some(released);
    }

    /// The three retained diagnostics, public. One accessor each rather than
    /// a projection at every call site, because after a release they are
    /// ALREADY public and projecting them again is the mistake this exists
    /// to make impossible.
    pub fn released_wire(&self) -> Option<&Value> {
        self.released.as_ref()
    }

    pub fn public_diagnostics(&self) -> Value {
        if self.projected {
            json!(self.diagnostics)
        } else {
            self.identity.project_public(&json!(self.diagnostics))
        }
    }

    pub fn public_invalidation(&self) -> Value {
        if self.projected {
            json!(self.invalidation)
        } else {
            self.identity.project_public(&json!(self.invalidation))
        }
    }

    pub fn public_late_result(&self) -> Value {
        if self.projected {
            json!(self.late_result)
        } else {
            self.identity.project_public(&json!(self.late_result))
        }
    }

    /// Whether this job's binding still describes the world under one
    /// current observation.
    pub fn is_current(&self, current: &Currentness) -> bool {
        current.matches(&self.binding)
    }

    /// Exactly what this job is holding, for the retention tests and for
    /// anyone diagnosing a session whose heap is growing.
    pub fn retained_bytes(&self) -> RetainedBytes {
        RetainedBytes {
            requested: encoded_len_slice(&self.requested),
            inputs: encoded_len_slice(&self.inputs),
            result: self.result.as_ref().map(encoded_len).unwrap_or(0),
            image_resources: encoded_len(&self.image_resources),
            structure: self.structure.as_ref().map(encoded_len).unwrap_or(0),
            late_result: self.late_result.as_ref().map(encoded_len).unwrap_or(0),
            identity_map: self.identity.retained_bytes(),
            diagnostics: encoded_len_slice(&self.diagnostics),
            invalidation: self.invalidation.as_ref().map(encoded_len).unwrap_or(0),
        }
    }
}

/// What one job holds, field by field, measured as serialized JSON bytes.
///
/// Serialized size rather than allocator bytes on purpose. It is exact,
/// deterministic, and comparable between two runs of the same loop, and it is
/// the same quantity the retention policy either keeps or releases -- so a
/// test can assert on it without asking the allocator anything. It is NOT a
/// claim about RSS: a `Value` costs more resident than its encoding, and the
/// two move together rather than matching.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RetainedBytes {
    pub requested: usize,
    pub inputs: usize,
    pub result: usize,
    pub image_resources: usize,
    pub structure: usize,
    pub late_result: usize,
    pub identity_map: usize,
    pub diagnostics: usize,
    pub invalidation: usize,
}

impl RetainedBytes {
    /// The heavy fields: everything a superseded job has no reader for.
    pub fn payload(&self) -> usize {
        self.requested
            + self.inputs
            + self.result
            + self.image_resources
            + self.structure
            + self.late_result
            + self.identity_map
    }

    /// The record of WHY the job stopped mattering. Small, and kept.
    pub fn account(&self) -> usize {
        self.diagnostics + self.invalidation
    }

    pub fn total(&self) -> usize {
        self.payload() + self.account()
    }

    fn add(&mut self, other: &RetainedBytes) {
        self.requested += other.requested;
        self.inputs += other.inputs;
        self.result += other.result;
        self.image_resources += other.image_resources;
        self.structure += other.structure;
        self.late_result += other.late_result;
        self.identity_map += other.identity_map;
        self.diagnostics += other.diagnostics;
        self.invalidation += other.invalidation;
    }
}

pub(crate) fn encoded_len(value: &Value) -> usize {
    serde_json::to_string(value)
        .map(|text| text.len())
        .unwrap_or(0)
}

fn encoded_len_slice(values: &[Value]) -> usize {
    values.iter().map(encoded_len).sum()
}

#[derive(Default)]
pub struct Jobs {
    order: Vec<String>,
    map: BTreeMap<String, Job>,
}

impl Jobs {
    pub fn get(&self, job_id: &str) -> Option<&Job> {
        self.map.get(job_id)
    }

    pub fn get_mut(&mut self, job_id: &str) -> Option<&mut Job> {
        self.map.get_mut(job_id)
    }

    pub fn iter(&self) -> impl Iterator<Item = &Job> {
        self.order.iter().filter_map(move |id| self.map.get(id))
    }

    /// Submission order. Used by invalidation, which must visit jobs in the
    /// order they were asked for.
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

    /// Summed over every job in the table. This is the number the retention
    /// regression asserts on: it is exact and it is in-process, so it needs
    /// no allocator cooperation and no sampling.
    pub fn retained_bytes(&self) -> RetainedBytes {
        let mut total = RetainedBytes::default();
        for job in self.map.values() {
            total.add(&job.retained_bytes());
        }
        total
    }

    /// The executor has finished owning `job_id`; apply the retention policy
    /// at that exact moment.
    ///
    /// Retirement, not terminality, is the trigger. It runs on completion and
    /// on invalidation, never on a later poll: an idle session that nobody
    /// inspects again must still give the memory back.
    ///
    /// The three outcomes:
    ///
    /// * **Succeeded.** The newest success for an EXACT complete binding is
    ///   kept and every older one for that same binding is superseded and
    ///   released. "Newest" is by submission `sequence`, so an older job that
    ///   completes late is the one superseded -- both of the alternatives are
    ///   wrong: letting it evict the newer success would publish stale
    ///   results, and merely refusing it the eviction would leave two full
    ///   payloads resident, which is the defect this is here to fix.
    /// * **Failed, Canceled, Obsolete.** None can ever become current, so the
    ///   payload goes now, with the reason that made it non-current.
    /// * **Queued, Running.** Not possible here, and nothing is touched.
    pub(crate) fn retire(&mut self, job_id: &str, now: u128) {
        let Some(job) = self.map.get_mut(job_id) else {
            return;
        };
        job.executor_retired = true;
        let state = job.state;
        let pending = job.release_pending.take();
        let sequence = job.sequence;
        let binding = job.binding.clone();

        match state {
            JobState::Succeeded => {
                // Every live success for this exact binding, this one
                // included. All but the newest are superseded.
                let mut peers: Vec<(u64, String)> = self
                    .map
                    .values()
                    .filter(|other| {
                        other.state == JobState::Succeeded
                            && !other.is_released()
                            && other.binding == binding
                    })
                    .map(|other| (other.sequence, other.job_id.clone()))
                    .collect();
                peers.sort_unstable();
                let Some((_, newest)) = peers.last().cloned() else {
                    return;
                };
                for (_, id) in peers.iter().filter(|(_, id)| *id != newest) {
                    self.supersede(id, &newest, now);
                }
                // A resource-obsolete record kept for `allow_stale`
                // inspection is NOT succeeded, so the scan above cannot see
                // it. Without this it would survive every later evaluation of
                // the same binding and a remove/restore/evaluate cycle would
                // retain one full image snapshot per round. A newer SUCCESS
                // over the exact complete binding ends its lifetime; a
                // failed, queued or running replacement ends nothing.
                let retained: Vec<String> = self
                    .map
                    .values()
                    .filter(|other| {
                        other.inspection_retained
                            && !other.is_released()
                            && other.sequence < sequence
                            && other.binding == binding
                    })
                    .map(|other| other.job_id.clone())
                    .collect();
                for id in retained {
                    if let Some(job) = self.map.get_mut(&id) {
                        // The `resource_changed` invalidation stays exactly as
                        // it was written: it is why the result first stopped
                        // being current, and this release is why it is finally
                        // gone.
                        job.release("evaluation_superseded", now, Some(&newest));
                    }
                }
            }
            JobState::Failed | JobState::Canceled | JobState::Obsolete => {
                let reason = pending.unwrap_or_else(|| state.as_str().to_string());
                if let Some(job) = self.map.get_mut(job_id) {
                    job.release(&reason, now, None);
                }
            }
            JobState::Queued | JobState::Running => {}
        }
    }

    /// One succeeded job displaced by a newer success over the identical
    /// binding. It stops being publishable and gives its payload back; the
    /// invalidation says which job took its place.
    fn supersede(&mut self, job_id: &str, replacement: &str, now: u128) {
        let Some(job) = self.map.get_mut(job_id) else {
            return;
        };
        if job.is_released() {
            return;
        }
        job.state = JobState::Obsolete;
        job.finished_at_ns.get_or_insert(now);
        job.invalidation = Some(json!({
            "reason": "evaluation_superseded",
            "detail": { "superseded_by": replacement },
            "previous_state": JobState::Succeeded.as_str(),
            "callback_still_running": false,
            "at_ns": now,
        }));
        job.release("evaluation_superseded", now, Some(replacement));
    }

    pub(crate) fn active_count(&self) -> usize {
        self.map
            .values()
            .filter(|job| !job.state.terminal())
            .count()
    }

    pub(crate) fn queued_ids_except(&self, job_id: &str) -> Vec<String> {
        self.map
            .values()
            .filter(|job| job.state == JobState::Queued && job.job_id != job_id)
            .map(|job| job.job_id.clone())
            .collect()
    }
}
