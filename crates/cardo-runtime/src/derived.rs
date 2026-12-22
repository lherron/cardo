//! Derived work on the owner thread (`docs/cardo-lattice-v1.md` §9.5).
//!
//! The kernel supplies the service. The adapter delivers graph changes before
//! publishing their report, and drains completions only on owner turns.
use crate::service::{AdapterChange, DispatchFailure, JobReadback};
use cardo_core::WholeGraphFence;
use cardo_core::registry::RegistrySnapshot;
use cardo_core::{Graph, Rules};
use cardo_execution::{ExecutionBinding, JobAuthority, JobState};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// A read pinned to one registry generation. Whoever builds it owns the
/// processes it calls.
type ProviderRead =
    dyn Fn(&str, &str, Value, Instant, bool) -> Result<Value, DispatchFailure> + Send + Sync;
/// Reads providers' operations from the owner thread, against the
/// registry generation of the current owner frame. The default refuses every
/// read `provider_reads_unavailable`.
#[derive(Clone)]
pub struct ProviderReads {
    call: Arc<ProviderRead>,
    deadline: Option<Instant>,
    observation: bool,
    thread: std::thread::ThreadId,
    active: Option<Arc<std::sync::atomic::AtomicBool>>,
}
impl Default for ProviderReads {
    fn default() -> Self {
        Self::new(|_, _, _, _, _| Err(invalid("provider_reads_unavailable")))
    }
}
impl ProviderReads {
    /// Wraps `call`, which is given the provider, the operation, its arguments,
    /// the deadline, and whether the read is part of an observation. Reads work
    /// only on the thread that calls `new`.
    pub fn new(
        call: impl Fn(&str, &str, Value, Instant, bool) -> Result<Value, DispatchFailure>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self {
            call: Arc::new(call),
            deadline: None,
            observation: false,
            thread: std::thread::current().id(),
            active: None,
        }
    }
    /// The same reads under `deadline`, or under the present bound if that is
    /// earlier. `observation` marks reads made while checking a job's resource
    /// witness.
    pub fn bounded(&self, deadline: Instant, observation: bool) -> Self {
        Self {
            call: self.call.clone(),
            deadline: Some(self.deadline.map_or(deadline, |old| old.min(deadline))),
            observation,
            thread: self.thread,
            active: self.active.clone(),
        }
    }
    /// Calls one read operation. It refuses outside an active owner frame, on
    /// another thread, or when the earlier of `deadline` and the bound has
    /// passed.
    pub fn read(
        &self,
        provider: &str,
        operation: &str,
        arguments: Value,
        deadline: Instant,
    ) -> Result<Value, DispatchFailure> {
        if self.thread != std::thread::current().id() {
            return Err(invalid("wrong_owner_thread"));
        }
        if !self
            .active
            .as_ref()
            .is_some_and(|active| active.load(std::sync::atomic::Ordering::SeqCst))
        {
            return Err(invalid("owner_frame_required"));
        }
        let deadline = self.deadline.map_or(deadline, |outer| outer.min(deadline));
        if Instant::now() >= deadline {
            return Err(DispatchFailure { code:"call_timeout".into(), message:"provider read exceeded its enclosing deadline; retry preparation when the provider is available".into(), details:json!({"reason":"provider_read_deadline","fix":"retry preparation when the provider is available"}) });
        }
        let result = (self.call)(provider, operation, arguments, deadline, self.observation);
        if Instant::now() > deadline {
            return Err(DispatchFailure { code:"call_timeout".into(), message:"provider read exceeded its enclosing deadline; retry preparation when the provider is available".into(), details:json!({"reason":"provider_read_deadline","fix":"retry preparation when the provider is available"}) });
        }
        result
    }
}

/// The job whose resource witness is to be checked.
pub struct ObservationInput<'a> {
    /// The job's id.
    pub job_id: &'a str,
    /// What the job answers: its graph fence, registry generation and context.
    pub binding: &'a ExecutionBinding,
    /// The resource witness that preparation captured. cardo does not interpret
    /// it.
    pub resources: &'a Value,
}
/// Whether a job's resources still match its witness.
pub enum ResourceVerdict {
    /// They match, so the job stands.
    Unchanged,
    /// They differ, so the job becomes obsolete.
    Changed {
        /// The invalidation reason `job.status` reports.
        reason: String,
        /// Facts reported beside the reason.
        detail: Value,
        /// Whether a succeeded job keeps its result for reads that allow a
        /// stale one.
        keep_for_inspection: bool,
    },
}
/// Checks one job's resource witness before a read that must be current. An
/// error, a panic or an answer after the deadline counts as changed.
pub type ResourceObserver = Arc<
    dyn Fn(
            &ObservationInput<'_>,
            &ProviderReads,
            Instant,
        ) -> Result<ResourceVerdict, DispatchFailure>
        + Send
        + Sync,
>;
/// What one owner turn may read: the registry, the graphs' fences and
/// providers' operations.
#[derive(Clone)]
pub struct OwnerFrame {
    /// The registry snapshot serving during the turn.
    pub registry: Arc<RegistrySnapshot>,
    /// Each open graph's fence, by graph name.
    pub fences: BTreeMap<String, WholeGraphFence>,
    /// Reads of providers' operations. They refuse once the frame ends.
    pub reads: ProviderReads,
}
/// Keeps an [`OwnerFrame`] active. Dropping it ends the frame and restores the
/// one it replaced.
pub struct OwnerFrameGuard {
    jobs: Jobs,
    active: Arc<std::sync::atomic::AtomicBool>,
    previous: Option<(std::thread::ThreadId, OwnerFrame)>,
}
impl Drop for OwnerFrameGuard {
    fn drop(&mut self) {
        self.active
            .store(false, std::sync::atomic::Ordering::SeqCst);
        self.jobs.0.lock().expect("jobs frame").frame = self.previous.take();
    }
}
/// A job's binding and result, captured while they were current.
pub struct CapturedJob {
    /// The job's id.
    pub job_id: String,
    /// What the job answers: its graph fence, registry generation and context.
    pub binding: ExecutionBinding,
    /// The job's result, shared with the job table.
    pub result: Arc<Value>,
}
fn invalid(reason: &str) -> DispatchFailure {
    DispatchFailure {
        code: "invalid_target".into(),
        message: "derived read requires its active owner scope".into(),
        details: json!({"reason": reason}),
    }
}

/// The derived-work service one owner runs. The owner thread makes every call.
/// `cardo_app` supplies the usual implementation.
pub trait DerivedWork<R: Rules>: Send {
    /// Invalidates jobs that no longer match this new state, and starts a job
    /// when `schedule` is set, which is only after a receipt. A `None` graph
    /// means it was closed. A `None` id means the registry changed, which
    /// applies to every graph. Returns the scheduling answer the receipt
    /// carries and the job changes to publish.
    fn changed(
        &mut self,
        graph_id: Option<&str>,
        graph: Option<&Graph<R>>,
        registry: &RegistrySnapshot,
        reason: &str,
        schedule: bool,
    ) -> (Option<Value>, Vec<AdapterChange>);
    /// Runs a `job.*` operation and returns its result with the job changes to
    /// publish. `graph` is the open graph the command addressed, if any.
    fn dispatch(
        &mut self,
        operation: &str,
        arguments: Value,
        graph: Option<&Graph<R>>,
        registry: &RegistrySnapshot,
    ) -> Result<(Value, Vec<AdapterChange>), DispatchFailure>;
    /// Records finished jobs and returns the changes to publish.
    fn poll(&mut self) -> Vec<AdapterChange>;
    /// A row for every job in the table.
    fn snapshot(&self) -> Vec<JobReadback>;
    /// Stops the service when its owner shuts down.
    fn shutdown(&mut self);
    /// Receives the waker to signal when a job finishes.
    fn set_owner_waker(&mut self, waker: crate::service::OwnerWaker);
    /// Receives the module directories the service's worker loads.
    fn directories(&mut self, directories: &[std::path::PathBuf]);
    /// Makes `frame` active until the returned guard is dropped. The default
    /// keeps no frame.
    fn enter_frame(&self, _frame: OwnerFrame) -> Option<OwnerFrameGuard> {
        None
    }
    /// Checks the selected jobs' resource witnesses and returns the resulting
    /// changes. The default checks nothing.
    fn observe(&mut self, _which: Which) -> Result<Vec<AdapterChange>, DispatchFailure> {
        Ok(Vec::new())
    }
    /// Takes the changes not yet published, without recording finished jobs.
    /// The default has none.
    fn drain_changes(&mut self) -> Vec<AdapterChange> {
        Vec::new()
    }
}

/// Which jobs a request applies to.
#[derive(Clone, Debug)]
pub enum Which {
    /// Every job.
    All,
    /// Every job bound to the graph with this name.
    Graph(String),
    /// The job with this id.
    Job(String),
}

/// A product's request to make jobs obsolete.
#[derive(Clone, Debug)]
pub struct Invalidation {
    /// The invalidation reason `job.status` reports.
    pub reason: String,
    /// The jobs to invalidate.
    pub which: Which,
    /// Whether a succeeded job keeps its result for reads that allow a stale
    /// one.
    pub keep_for_inspection: bool,
}

/// A handler's access to its owner's derived work, `ctx.jobs` in
/// `cardo_app`. Invalidation requests are applied on the owner, in that
/// operation's change set. Clones address the same owner's service.
#[derive(Clone, Default)]
pub struct Jobs(std::sync::Arc<std::sync::Mutex<JobRequests>>);
#[derive(Default)]
struct JobRequests {
    pending: Vec<Invalidation>,
    table: Option<std::sync::Arc<std::sync::Mutex<cardo_execution::Jobs>>>,
    waker: Option<crate::service::OwnerWaker>,
    authority: Option<JobAuthority>,
    observer: Option<ResourceObserver>,
    frame: Option<(std::thread::ThreadId, OwnerFrame)>,
    observing: bool,
}
impl Jobs {
    /// Connects a job table whose jobs carry resource witnesses, and the
    /// observer that checks them. Reads then need an active owner frame.
    pub fn observed(&self, authority: JobAuthority, observer: ResourceObserver) {
        let mut state = self.0.lock().expect("jobs");
        state.table = Some(authority.jobs());
        state.authority = Some(authority);
        state.observer = Some(observer);
    }
    /// Makes `frame` active on this thread until the returned guard is dropped.
    pub fn enter_frame(&self, mut frame: OwnerFrame) -> OwnerFrameGuard {
        let active = Arc::new(std::sync::atomic::AtomicBool::new(true));
        frame.reads.active = Some(active.clone());
        let previous = self
            .0
            .lock()
            .expect("jobs frame")
            .frame
            .replace((std::thread::current().id(), frame));
        OwnerFrameGuard {
            jobs: self.clone(),
            active,
            previous,
        }
    }
    /// The active owner frame, or `None` when no observer is installed. It
    /// refuses outside a frame, on another thread, or from inside an
    /// observation.
    pub fn frame(&self) -> Result<Option<OwnerFrame>, DispatchFailure> {
        let state = self.0.lock().expect("jobs frame");
        if state.observer.is_none() {
            return Ok(None);
        }
        if state.observing {
            return Err(invalid("recursive_observation"));
        }
        let (thread, frame) = state
            .frame
            .as_ref()
            .ok_or_else(|| invalid("owner_frame_required"))?;
        if *thread != std::thread::current().id() {
            return Err(invalid("wrong_owner_thread"));
        }
        Ok(Some(frame.clone()))
    }
    /// Applies pending invalidation requests, then checks the selected jobs'
    /// resource witnesses within 100 ms per job. A job that cannot be verified
    /// becomes obsolete. Does nothing when no observer is installed.
    pub fn observe(&self, which: Which) -> Result<(), DispatchFailure> {
        let Some(frame) = self.frame()? else {
            return Ok(());
        };
        let (authority, observer, requests) = {
            let mut state = self.0.lock().expect("jobs");
            state.observing = true;
            (
                state.authority.clone().expect("observed authority"),
                state.observer.clone().expect("observer"),
                std::mem::take(&mut state.pending),
            )
        };
        struct Reset(Jobs);
        impl Drop for Reset {
            fn drop(&mut self) {
                self.0.0.lock().expect("jobs").observing = false;
            }
        }
        let _reset = Reset(self.clone());
        for request in requests {
            authority.invalidate_jobs(
                &request.reason,
                json!({}),
                request.keep_for_inspection,
                |job| selected(&request.which, job),
            );
        }
        let table = authority.jobs();
        let inputs: Vec<_> = table
            .lock()
            .expect("jobs")
            .iter()
            .filter(|job| {
                selected(&which, job) && (!job.state.terminal() || job.state == JobState::Succeeded)
            })
            .filter(|job| !job.resources.is_null())
            .map(|job| {
                (
                    job.job_id.clone(),
                    job.binding.clone(),
                    job.resources.clone(),
                )
            })
            .collect();
        for (id, binding, resources) in inputs {
            let scope_current = frame.fences.get(&binding.fence.graph_id) == Some(&binding.fence)
                && frame.registry.generation() == binding.registry_generation;
            let deadline = Instant::now() + Duration::from_millis(100);
            let reads = frame.reads.bounded(deadline, true);
            let observation = if scope_current {
                crate::guard::guarded("derived.observe", || {
                    observer(
                        &ObservationInput {
                            job_id: &id,
                            binding: &binding,
                            resources: &resources,
                        },
                        &reads,
                        deadline,
                    )
                })
                .ok()
                .and_then(Result::ok)
            } else {
                None
            };
            let observation = observation.filter(|_| Instant::now() <= deadline);
            let verdict = observation.unwrap_or_else(|| ResourceVerdict::Changed {
                reason: "resource_changed".into(),
                detail: json!({"reason":"observation_unavailable"}),
                keep_for_inspection: true,
            });
            if let ResourceVerdict::Changed {
                reason,
                detail,
                keep_for_inspection,
            } = verdict
            {
                authority.invalidate_jobs(&reason, detail, keep_for_inspection, |job| {
                    job.job_id == id && job.binding == binding && job.resources == resources
                });
            }
        }
        Ok(())
    }
    /// The newest submitted job that succeeded at exactly this fence and
    /// registry generation, whatever its context, or `None`. It refuses when
    /// a candidate's binding names a provider or a provider epoch: read such
    /// jobs by id (`docs/cardo-lattice-v1.md` §9.5.1).
    pub fn current(
        &self,
        fence: &WholeGraphFence,
        registry_generation: u64,
    ) -> Result<Option<CapturedJob>, DispatchFailure> {
        if let Some(frame) = self.frame()?
            && (frame.fences.get(&fence.graph_id) != Some(fence)
                || frame.registry.generation() != registry_generation)
        {
            return Err(invalid("scope_mismatch"));
        }
        self.observe(Which::Graph(fence.graph_id.clone()))?;
        let table = self.table()?;
        let table = table.lock().expect("jobs");
        let eligible = |job: &&cardo_execution::Job| {
            job.binding.fence == *fence
                && job.binding.registry_generation == registry_generation
                && job.state == JobState::Succeeded
                && !job.is_released()
                && job.result.is_some()
        };
        if table
            .iter()
            .filter(eligible)
            .any(|job| !job.binding.provider_id.is_empty() || job.binding.provider_generation != 0)
        {
            return Err(DispatchFailure {
                code: "invalid_target".into(),
                message: "current selection does not support manual provider identity or epochs"
                    .into(),
                details: json!({"reason":"non_neutral_provider_scope","fix":"use existing by-ID job status and result reads for manual provider bindings"}),
            });
        }
        Ok(table.iter().filter(eligible).last().map(|job| CapturedJob {
            job_id: job.job_id.clone(),
            binding: job.binding.clone(),
            result: job.result.as_ref().expect("selected result").clone(),
        }))
    }
    /// Connects the job table that reads answer from, with no observer.
    pub fn connect(&self, table: std::sync::Arc<std::sync::Mutex<cardo_execution::Jobs>>) {
        self.0.lock().expect("job requests").table = Some(table);
    }
    /// One job's result, shared rather than copied, by the same rule as
    /// `job.result`: the job must have succeeded and still be current, unless
    /// `allow_stale` and its result was kept for inspection.
    pub fn result(
        &self,
        job_id: &str,
        allow_stale: bool,
    ) -> Result<std::sync::Arc<Value>, DispatchFailure> {
        self.observe(Which::Job(job_id.into()))?;
        let table = self.table()?;
        let table = table.lock().expect("jobs");
        let job = table
            .get(job_id)
            .ok_or_else(|| job_failure(cardo_execution::unknown_job(job_id)))?;
        job.result(allow_stale).map_err(job_failure)
    }
    /// One job's full status, as `job.status` answers it. The job's resource
    /// witness is checked first.
    pub fn status(&self, job_id: &str) -> Result<Value, DispatchFailure> {
        self.observe(Which::Job(job_id.into()))?;
        let table = self.table()?;
        let table = table.lock().expect("jobs");
        table
            .get(job_id)
            .map(|job| job.status())
            .ok_or_else(|| job_failure(cardo_execution::unknown_job(job_id)))
    }
    fn table(
        &self,
    ) -> Result<std::sync::Arc<std::sync::Mutex<cardo_execution::Jobs>>, DispatchFailure> {
        self.0
            .lock()
            .expect("job requests")
            .table
            .clone()
            .ok_or_else(|| DispatchFailure {
                code: "derived_not_configured".into(),
                message: "this owner has no derived-work service".into(),
                details: serde_json::json!({}),
            })
    }
    /// Asks for these jobs to become obsolete and their results to be released.
    /// The owner applies the request before it next publishes job changes.
    pub fn invalidate(&self, reason: impl Into<String>, which: Which) {
        self.request(reason.into(), which, false);
    }
    /// Like [`invalidate`](Self::invalidate), but a succeeded job keeps its
    /// result for reads that allow a stale one.
    pub fn keep_for_inspection(&self, reason: impl Into<String>, which: Which) {
        self.request(reason.into(), which, true);
    }
    fn request(&self, reason: String, which: Which, keep_for_inspection: bool) {
        let mut state = self.0.lock().expect("job requests");
        state.pending.push(Invalidation {
            reason,
            which,
            keep_for_inspection,
        });
        if let Some(waker) = &state.waker {
            waker.wake();
        }
    }
    /// Removes and returns the requests not yet applied.
    pub fn take(&self) -> Vec<Invalidation> {
        std::mem::take(&mut self.0.lock().expect("job requests").pending)
    }
    /// Sets the waker that a new request signals.
    pub fn set_owner_waker(&self, waker: crate::service::OwnerWaker) {
        self.0.lock().expect("job requests").waker = Some(waker);
    }
}

fn job_failure(error: cardo_execution::ExecutionError) -> DispatchFailure {
    DispatchFailure {
        code: error.code,
        message: error.message,
        details: error.details,
    }
}

fn selected(which: &Which, job: &cardo_execution::Job) -> bool {
    match which {
        Which::All => true,
        Which::Graph(id) => job.binding.fence.graph_id == *id,
        Which::Job(id) => job.job_id == *id,
    }
}
