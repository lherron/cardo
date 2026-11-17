//! Owner-thread seam for derived work (lattice v1 §9.5).
//!
//! The app supplies the service. The adapter delivers graph changes before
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

/// A read-only generation-pinned process capability. The host owns its endpoints.
type ProviderRead =
    dyn Fn(&str, &str, Value, Instant, bool) -> Result<Value, DispatchFailure> + Send + Sync;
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
    pub fn bounded(&self, deadline: Instant, observation: bool) -> Self {
        Self {
            call: self.call.clone(),
            deadline: Some(self.deadline.map_or(deadline, |old| old.min(deadline))),
            observation,
            thread: self.thread,
            active: self.active.clone(),
        }
    }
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

pub struct ObservationInput<'a> {
    pub job_id: &'a str,
    pub binding: &'a ExecutionBinding,
    pub resources: &'a Value,
}
pub enum ResourceVerdict {
    Unchanged,
    Changed {
        reason: String,
        detail: Value,
        keep_for_inspection: bool,
    },
}
pub type ResourceObserver = Arc<
    dyn Fn(
            &ObservationInput<'_>,
            &ProviderReads,
            Instant,
        ) -> Result<ResourceVerdict, DispatchFailure>
        + Send
        + Sync,
>;
#[derive(Clone)]
pub struct OwnerFrame {
    pub registry: Arc<RegistrySnapshot>,
    pub fences: BTreeMap<String, WholeGraphFence>,
    pub reads: ProviderReads,
}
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
pub struct CapturedJob {
    pub job_id: String,
    pub binding: ExecutionBinding,
    pub result: Arc<Value>,
}
fn invalid(reason: &str) -> DispatchFailure {
    DispatchFailure {
        code: "invalid_target".into(),
        message: "derived read requires its active owner scope".into(),
        details: json!({"reason": reason}),
    }
}

pub trait DerivedWork<R: Rules>: Send {
    /// Invalidate against this new state; schedule only after a receipt.
    /// `None` graph means closed. Registry changes apply to every graph.
    fn changed(
        &mut self,
        graph_id: Option<&str>,
        graph: Option<&Graph<R>>,
        registry: &RegistrySnapshot,
        reason: &str,
        schedule: bool,
    ) -> (Option<Value>, Vec<AdapterChange>);
    fn dispatch(
        &mut self,
        operation: &str,
        arguments: Value,
        graph: Option<&Graph<R>>,
        registry: &RegistrySnapshot,
    ) -> Result<(Value, Vec<AdapterChange>), DispatchFailure>;
    fn poll(&mut self) -> Vec<AdapterChange>;
    fn snapshot(&self) -> Vec<JobReadback>;
    fn shutdown(&mut self);
    fn set_owner_waker(&mut self, waker: crate::service::OwnerWaker);
    fn directories(&mut self, directories: &[std::path::PathBuf]);
    fn enter_frame(&self, _frame: OwnerFrame) -> Option<OwnerFrameGuard> {
        None
    }
    fn observe(&mut self, _which: Which) -> Result<Vec<AdapterChange>, DispatchFailure> {
        Ok(Vec::new())
    }
    fn drain_changes(&mut self) -> Vec<AdapterChange> {
        Vec::new()
    }
}

/// Product-selected jobs. Selection never interprets a product payload.
#[derive(Clone, Debug)]
pub enum Which {
    All,
    Graph(String),
    Job(String),
}

#[derive(Clone, Debug)]
pub struct Invalidation {
    pub reason: String,
    pub which: Which,
    pub keep_for_inspection: bool,
}

/// A product's `ctx.jobs`: requests are drained on the owner, in that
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
    pub fn observed(&self, authority: JobAuthority, observer: ResourceObserver) {
        let mut state = self.0.lock().expect("jobs");
        state.table = Some(authority.jobs());
        state.authority = Some(authority);
        state.observer = Some(observer);
    }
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
    /// Select across opaque questions for neutral App/Derived provider bindings.
    /// Manual provider epochs require existing by-ID status/result reads.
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
    pub fn connect(&self, table: std::sync::Arc<std::sync::Mutex<cardo_execution::Jobs>>) {
        self.0.lock().expect("job requests").table = Some(table);
    }
    /// Cheap shared result read on the owner; uses the wire's same authority.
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
    pub fn invalidate(&self, reason: impl Into<String>, which: Which) {
        self.request(reason.into(), which, false);
    }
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
    pub fn take(&self) -> Vec<Invalidation> {
        std::mem::take(&mut self.0.lock().expect("job requests").pending)
    }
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
