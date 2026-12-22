//! Derived work: results computed from a graph off the owner thread
//! (`docs/cardo-lattice-v1.md` §9.5).
//!
//! One service per owner runs the jobs. A job is bound to the revision it was
//! computed from, and becomes obsolete as soon as the graph or registry moves.
pub use cardo_core::registry::RegistrySnapshot as RegistryView;
use cardo_core::{Graph, Refusal, Rules};
use cardo_execution::worker::BackendStart;
use cardo_execution::{EvaluationService, ExecutionBinding, ExecutionError, JobState};
pub use cardo_execution::{ExecutionDomain, JobContext, JobInput, JobOutput};
use cardo_runtime::derived::DerivedWork;
pub use cardo_runtime::derived::{
    CapturedJob, Jobs, ObservationInput, ProviderReads, ResourceVerdict, Which,
};
use cardo_runtime::derived::{OwnerFrame, OwnerFrameGuard};
/// What asked for a job.
#[derive(Clone, Copy, Debug)]
pub enum StartTrigger {
    /// A commit, undo or redo.
    Automatic,
    /// A `job.start` request.
    Explicit,
}
/// Whether [`Derivation::policy`] wants a job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScheduleDecision {
    /// Start no job.
    Skip,
    /// Join an equal job, or prepare and submit a new one.
    Evaluate,
}
/// What [`Derivation::prepare`] gives a job.
pub struct Prepared<S> {
    /// The input the domain evaluates.
    pub input: JobInput<S>,
    /// The outside state the input was read from, for
    /// [`Derivation::observe`] to check. Cardo does not interpret it; a null
    /// value is never observed.
    pub resources: Value,
}
/// A product's policy for derived work: when to evaluate, what to evaluate and
/// whether a job's outside resources still match (`docs/cardo-lattice-v1.md`
/// §9.5.1). Its methods run on the owner thread.
pub trait Derivation<R: Rules, D: ExecutionDomain>: Send + Sync + 'static {
    /// Decides whether this trigger should have a job, before any join.
    fn policy(
        &self,
        graph: &Graph<R>,
        registry: &RegistryView,
        context: &Value,
        trigger: StartTrigger,
    ) -> Result<ScheduleDecision, Refusal>;
    /// Builds a new job's input from the graph; `None` starts no job. `reads`
    /// calls short read operations of loaded modules.
    fn prepare(
        &self,
        graph: &Graph<R>,
        registry: &RegistryView,
        context: &Value,
        reads: &ProviderReads,
    ) -> Result<Option<Prepared<D::Submission>>, Refusal>;
    /// Checks a job's `resources` before the job is read or succeeds. An error
    /// or an answer after `deadline` makes the job obsolete.
    fn observe(
        &self,
        job: &ObservationInput<'_>,
        reads: &ProviderReads,
        deadline: std::time::Instant,
    ) -> Result<ResourceVerdict, Refusal>;
}
/// The schedule function type of a [`Derived`] built with
/// [`Derived::with_plan`], which has no schedule function.
pub type LegacySchedule<R, D> =
    fn(
        &Graph<R>,
        &RegistryView,
        &Value,
    ) -> Result<Option<JobInput<<D as ExecutionDomain>::Submission>>, Refusal>;

use cardo_runtime::service::{AdapterChange, ChangeKind, DispatchFailure, JobReadback, OwnerWaker};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

/// One owner's derived-work service. [`App::derived`](crate::App::derived)
/// and [`Openings::derived`](crate::parts::Openings::derived) install it. An
/// owner built by hand passes it to `CoreAdapter::derived` and enables
/// [`declarations`].
pub struct Derived<R: Rules, D: ExecutionDomain, F> {
    service: EvaluationService<D>,
    start: BackendStart,
    directories: Vec<std::path::PathBuf>,
    schedule: Option<F>,
    plan: Option<Arc<dyn Derivation<R, D>>>,
    preparation_budget: std::time::Duration,
    jobs: Jobs,
    pending: Vec<AdapterChange>,
    _rules: std::marker::PhantomData<fn() -> R>,
}

impl<R, D, F> Derived<R, D, F>
where
    R: Rules + 'static,
    D: ExecutionDomain,
    F: Fn(&Graph<R>, &RegistryView, &Value) -> Result<Option<JobInput<D::Submission>>, Refusal>
        + Send
        + 'static,
{
    /// A service that calls `schedule` to build each job's input. `jobs` is the
    /// handle the owner's graph handlers use.
    pub fn new(domain: D, schedule: F, jobs: Jobs) -> Self {
        let start = domain.backend_start();
        let service = EvaluationService::new(domain);
        jobs.connect(service.shared_jobs());
        Self {
            service,
            directories: Vec::new(),
            start,
            schedule: Some(schedule),
            plan: None,
            preparation_budget: std::time::Duration::from_secs(30),
            jobs,
            pending: Vec::new(),
            _rules: std::marker::PhantomData,
        }
    }
    /// A service that follows `plan`. `budget` bounds the module reads made
    /// while preparing one job.
    pub fn with_plan(
        domain: D,
        plan: impl Derivation<R, D>,
        jobs: Jobs,
        budget: std::time::Duration,
    ) -> Self {
        let start = domain.backend_start();
        let mut service = EvaluationService::new(domain);
        let plan: Arc<dyn Derivation<R, D>> = Arc::new(plan);
        let observer = plan.clone();
        jobs.observed(
            service.authority(),
            Arc::new(move |job, reads, deadline| {
                observer
                    .observe(job, reads, deadline)
                    .map_err(cardo_runtime::core_adapter::refused)
            }),
        );
        let completion_jobs = jobs.clone();
        let authority = service.authority();
        service.set_completion_observer(Arc::new(move |id| {
            if completion_jobs.observe(Which::Job(id.into())).is_err() {
                authority.invalidate_jobs(
                    "resource_changed",
                    json!({"reason":"owner_observation_unavailable"}),
                    true,
                    |job| job.job_id == id,
                );
            }
        }));
        Self {
            service,
            start,
            directories: Vec::new(),
            schedule: None,
            plan: Some(plan),
            preparation_budget: budget,
            jobs,
            pending: Vec::new(),
            _rules: std::marker::PhantomData,
        }
    }
    fn start(
        &mut self,
        graph: &Graph<R>,
        registry: &RegistryView,
        context: &Value,
        trigger: StartTrigger,
    ) -> Result<Option<Value>, DispatchFailure> {
        if let Some(plan) = &self.plan {
            let policy = cardo_runtime::guard::guarded("derived.policy", || {
                plan.policy(graph, registry, context, trigger)
            })
            .map_err(|panic| panic.refusal("derived.policy", cardo_runtime::guard::Effect::None))?
            .map_err(cardo_runtime::core_adapter::refused)?;
            if policy == ScheduleDecision::Skip {
                return Ok(None);
            }
            self.jobs.observe(Which::Graph(graph.graph_id().into()))?;
        }
        let binding = ExecutionBinding {
            fence: graph.fence(),
            registry_generation: registry.generation(),
            context: context.clone(),
            provider_id: String::new(),
            provider_generation: 0,
            context_id: String::new(),
            applicability: BTreeMap::new(),
        };
        if let Some(receipt) = self.service.join(&binding) {
            return Ok(Some(
                json!({"job_id": receipt.job_id, "binding": binding.to_wire()}),
            ));
        }
        let prepared = cardo_runtime::guard::guarded("derived.prepare", || {
            if let Some(plan) = &self.plan {
                let frame = self
                    .jobs
                    .frame()
                    .map_err(|e| Refusal::invalid(e.code, e.message))?
                    .ok_or_else(|| {
                        Refusal::invalid(
                            "invalid_target",
                            "derived preparation requires its owner frame",
                        )
                    })?;
                let deadline = std::time::Instant::now() + self.preparation_budget;
                plan.prepare(
                    graph,
                    registry,
                    context,
                    &frame.reads.bounded(deadline, false),
                )
            } else {
                (self.schedule.as_ref().expect("legacy schedule"))(graph, registry, context).map(
                    |input| {
                        input.map(|input| Prepared {
                            input,
                            resources: Value::Null,
                        })
                    },
                )
            }
        })
        .map_err(|panic| panic.refusal("derived.prepare", cardo_runtime::guard::Effect::None))?
        .map_err(|error| {
            let mut failure = cardo_runtime::core_adapter::refused(error);
            failure.details["job_created"] = json!(false);
            failure
        })?;
        let Some(prepared) = prepared else {
            return Ok(None);
        };
        if let Some(frame) = self.jobs.frame()?
            && (frame.fences.get(&binding.fence.graph_id) != Some(&binding.fence)
                || frame.registry.generation() != registry.generation())
        {
            return Err(failure(
                "invalid_target",
                "derived preparation scope moved",
                json!({"job_created":false}),
            ));
        }
        self.service
            .ensure(&self.directories_of(registry), self.start.clone())
            .map_err(execution_failure)?;
        let receipt = self
            .service
            .submit_with_resources(binding.clone(), prepared.input, prepared.resources)
            .map_err(execution_failure)?;
        Ok(Some(
            json!({"job_id": receipt.job_id, "binding": binding.to_wire()}),
        ))
    }
    fn requests(&mut self) {
        for request in self.jobs.take() {
            self.service.invalidate_jobs(
                &request.reason,
                json!({}),
                request.keep_for_inspection,
                |job| match &request.which {
                    Which::All => true,
                    Which::Graph(id) => job.binding.fence.graph_id == *id,
                    Which::Job(id) => job.job_id == *id,
                },
            );
        }
    }
    fn record(&mut self) {
        self.pending
            .extend(self.service.poll().into_iter().map(change));
    }
    fn changes(&mut self) -> Vec<AdapterChange> {
        self.record();
        std::mem::take(&mut self.pending)
    }
}

impl<R: Rules, D: ExecutionDomain, F> Derived<R, D, F> {
    /// The worker's directories at `registry`'s generation: the App's start
    /// directories plus every directory provider, so a directory loaded at
    /// run time is evaluable as one loaded at start, whether the worker is
    /// already running or starts on its first job, and an unloaded one
    /// leaves it (§9.5).
    fn directories_of(&self, registry: &RegistryView) -> Vec<std::path::PathBuf> {
        let canonical = |path: &std::path::Path| path.canonicalize().unwrap_or(path.into());
        let mut directories = self.directories.clone();
        let mut known: Vec<_> = directories.iter().map(|d| canonical(d)).collect();
        for provider in registry.providers().keys() {
            if let Some(dir) = registry.provider_directory(provider)
                && !known.contains(&canonical(dir))
            {
                known.push(canonical(dir));
                directories.push(dir.to_path_buf());
            }
        }
        directories
    }
}

impl<R, D, F> DerivedWork<R> for Derived<R, D, F>
where
    R: Rules + 'static,
    D: ExecutionDomain,
    F: Fn(&Graph<R>, &RegistryView, &Value) -> Result<Option<JobInput<D::Submission>>, Refusal>
        + Send
        + 'static,
{
    fn changed(
        &mut self,
        graph_id: Option<&str>,
        graph: Option<&Graph<R>>,
        registry: &RegistryView,
        reason: &str,
        schedule: bool,
    ) -> (Option<Value>, Vec<AdapterChange>) {
        self.requests();
        self.service.invalidate(reason, json!({}), |binding| {
            if let Some(id) = graph_id {
                if binding.fence.graph_id != id {
                    return true;
                }
                graph.is_some_and(|graph| {
                    binding.fence == graph.fence()
                        && binding.registry_generation == registry.generation()
                })
            } else {
                binding.registry_generation == registry.generation()
            }
        });
        if reason == "registry_changed" {
            self.service.reload(&self.directories_of(registry));
        }
        let scheduled = if schedule {
            graph.and_then(|graph| {
                match self.start(graph, registry, &json!({}), StartTrigger::Automatic) {
                    Ok(receipt) => receipt,
                    Err(error) => Some(json!({"error": error})),
                }
            })
        } else {
            None
        };
        (scheduled, self.changes())
    }
    fn dispatch(
        &mut self,
        operation: &str,
        arguments: Value,
        graph: Option<&Graph<R>>,
        registry: &RegistryView,
    ) -> Result<(Value, Vec<AdapterChange>), DispatchFailure> {
        // Graph changes have already invalidated before any completion can
        // be applied. This drain records results, never recomputes currentness.
        self.requests();
        self.record();
        let value = if operation == "job.start" {
            let graph = graph.ok_or_else(|| {
                failure("graph_required", "job.start needs an open graph", json!({}))
            })?;
            self.start(
                graph,
                registry,
                arguments.get("context").unwrap_or(&json!({})),
                StartTrigger::Explicit,
            )?
            .unwrap_or_else(|| json!({"scheduled": false}))
        } else {
            let id = arguments["job_id"].as_str().unwrap_or("");
            if operation != "job.cancel" {
                self.jobs.observe(Which::Job(id.into()))?;
            }
            if operation == "job.cancel" {
                let report = self.service.cancel(id).map_err(execution_failure)?;
                json!({"job_id": id, "state": report.state.as_str(), "was_executing": report.was_executing,
                    "execution_stopped": report.execution_stopped, "worker_reclaimed": report.worker_reclaimed})
            } else {
                let table = self.service.jobs();
                let job = table
                    .get(id)
                    .ok_or_else(|| execution_failure(cardo_execution::unknown_job(id)))?;
                if operation == "job.status" {
                    job.status()
                } else {
                    let result = job
                        .result(arguments["allow_stale"] == true)
                        .map_err(execution_failure)?;
                    json!({"job_id": id, "binding": job.binding.to_wire(), "result": result.as_ref(), "stale": job.state != JobState::Succeeded})
                }
            }
        };
        Ok((value, self.changes()))
    }
    fn poll(&mut self) -> Vec<AdapterChange> {
        self.requests();
        self.changes()
    }
    fn snapshot(&self) -> Vec<JobReadback> {
        self.service
            .jobs()
            .iter()
            .map(|job| JobReadback {
                job_id: job.job_id.clone(),
                graph_id: job.binding.fence.graph_id.clone(),
                session_token: job.binding.fence.session.clone(),
                revision: job.binding.fence.revision,
                epoch: job.binding.registry_generation,
                state: job.state.as_str().into(),
                current: job.state == JobState::Succeeded,
            })
            .collect()
    }
    fn set_owner_waker(&mut self, waker: OwnerWaker) {
        self.jobs.set_owner_waker(waker.clone());
        self.service.set_owner_waker(Arc::new(move || waker.wake()));
    }
    fn directories(&mut self, directories: &[std::path::PathBuf]) {
        if self.directories != directories {
            self.directories = directories.to_vec();
            self.service.reload(&self.directories);
        }
    }
    fn enter_frame(&self, frame: OwnerFrame) -> Option<OwnerFrameGuard> {
        self.plan.as_ref().map(|_| self.jobs.enter_frame(frame))
    }
    fn observe(&mut self, which: Which) -> Result<Vec<AdapterChange>, DispatchFailure> {
        self.jobs.observe(which)?;
        Ok(self.drain_changes())
    }
    fn drain_changes(&mut self) -> Vec<AdapterChange> {
        self.pending
            .extend(self.service.authority().drain().into_iter().map(change));
        std::mem::take(&mut self.pending)
    }
    fn shutdown(&mut self) {
        self.service.shutdown();
    }
}

fn execution_failure(error: ExecutionError) -> DispatchFailure {
    DispatchFailure {
        code: error.code,
        message: error.message,
        details: error.details,
    }
}
fn failure(code: &str, message: &str, details: Value) -> DispatchFailure {
    DispatchFailure {
        code: code.into(),
        message: message.into(),
        details,
    }
}
fn change(status: Value) -> AdapterChange {
    let binding = &status["binding"];
    AdapterChange {
        kind: ChangeKind::JobChanged,
        graph: None,
        registry_generation: None,
        graph_id: binding["fence"]["graph"].as_str().map(str::to_owned),
        job: Some(JobReadback {
            job_id: status["job_id"].as_str().unwrap_or("").into(),
            graph_id: binding["fence"]["graph"].as_str().unwrap_or("").into(),
            session_token: binding["fence"]["session"].as_str().unwrap_or("").into(),
            revision: binding["fence"]["revision"].as_u64().unwrap_or(0),
            epoch: binding["registry_generation"].as_u64().unwrap_or(0),
            state: status["state"].as_str().unwrap_or("").into(),
            current: status["state"] == "succeeded",
        }),
        detail: Some(status),
    }
}

/// The `job` provider, as `registry.enable` takes it: `job.start`,
/// `job.status`, `job.result` and `job.cancel`.
pub fn declarations() -> Value {
    let field = |kind: &str, description: &str| json!({"kind": kind, "description": description});
    let op = |name: &str,
              effect: &str,
              fences: &str,
              fields: Value,
              required: Value,
              description: &str,
              example: Value,
              note: &str| {
        json!({
        "name": name, "description": description, "effect": effect, "fences": fences,
        "input": {"kind": "object", "fields": fields, "required": required}, "output": {"kind": "json"},
        "examples": [{"args": example, "note": note}]})
    };
    json!({"provider": "job", "version": "1", "operations": [
        op("job.start", "read", "document", json!({"context": field("json", "Opaque question context, empty after a commit.")}), json!([]), "Schedule or join derived work for the graph's whole fence.", json!({"context": {}}), "Address an open graph and pass its current whole-graph fence from graph.inspect as target. The context is the opaque question."),
        op("job.status", "read", "none", json!({"job_id": field("string", "The job to inspect.")}), json!(["job_id"]), "Read stored state, diagnostics, invalidation and late-arrival facts.", json!({"job_id": "<from job.start>"}), "Use the actual job_id returned by job.start on this owner."),
        op("job.result", "read", "none", json!({"job_id": field("string", "The job to fetch."), "allow_stale": field("boolean", "Allow a payload explicitly retained for inspection.")}), json!(["job_id"]), "Fetch a current result or an explicitly retained stale payload.", json!({"job_id": "<from job.start>", "allow_stale": false}), "Use an actual succeeded job_id on this owner. Set allow_stale to true only to inspect an explicitly retained stale payload."),
        op("job.cancel", "write", "none", json!({"job_id": field("string", "The job to cancel.")}), json!(["job_id"]), "Signal cancellation and stop publication of a pending job.", json!({"job_id": "<from job.start>"}), "Use an actual pending job_id from job.start or the owner snapshot; inspect job.status for the terminal outcome.")
    ], "errors": [
        {"code": "result_not_current", "description": "The job has no current result; inspect job.status and start another job, or use allow_stale for a retained inspection payload."},
        {"code": "job_not_found", "description": "The job id is unknown; inspect the snapshot jobs."},
        {"code": "domain_panicked", "description": "The domain panicked; this job alone failed."}
    ]})
}

// Derived backends discover the explicit package manifest in each directory.
pub(crate) fn directory_contributes(dir: &std::path::Path) -> bool {
    dir.join("manifest.json").is_file()
}
