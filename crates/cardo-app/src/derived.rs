//! Derived work: one service per owner, one start path, eager invalidation.
pub use cardo_core::registry::RegistrySnapshot as RegistryView;
use cardo_core::{Graph, Refusal, Rules};
use cardo_execution::worker::BackendStart;
use cardo_execution::{EvaluationService, ExecutionBinding, ExecutionError, JobState};
pub use cardo_execution::{ExecutionDomain, JobContext, JobInput, JobOutput};
use cardo_runtime::derived::DerivedWork;
pub use cardo_runtime::derived::{Jobs, Which};
use cardo_runtime::service::{AdapterChange, ChangeKind, DispatchFailure, JobReadback, OwnerWaker};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

/// A parts-composed owner can install this with `CoreAdapter::derived` and
/// enable [`declarations`]. App and Openings do those steps together.
pub struct Derived<R: Rules, D: ExecutionDomain, F> {
    service: EvaluationService<D>,
    start: BackendStart,
    directories: Vec<std::path::PathBuf>,
    schedule: F,
    jobs: Jobs,
    pending: Vec<AdapterChange>,
    _rules: std::marker::PhantomData<fn() -> R>,
}

impl<R, D, F> Derived<R, D, F>
where
    R: Rules,
    D: ExecutionDomain,
    F: Fn(&Graph<R>, &RegistryView, &Value) -> Result<Option<JobInput<D::Submission>>, Refusal>
        + Send
        + 'static,
{
    pub fn new(domain: D, schedule: F, jobs: Jobs) -> Self {
        let start = domain.backend_start();
        let service = EvaluationService::new(domain);
        jobs.connect(service.shared_jobs());
        Self {
            service,
            directories: Vec::new(),
            start,
            schedule,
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
    ) -> Result<Option<Value>, DispatchFailure> {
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
        let input = cardo_runtime::guard::guarded("derived.schedule", || {
            (self.schedule)(graph, registry, context)
        })
        .map_err(|panic| panic.refusal("derived.schedule", cardo_runtime::guard::Effect::None))?
        .map_err(cardo_runtime::core_adapter::refused)?;
        let Some(input) = input else {
            return Ok(None);
        };
        self.service
            .ensure(&self.directories, self.start.clone())
            .map_err(execution_failure)?;
        let receipt = self
            .service
            .submit(binding.clone(), input)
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

impl<R, D, F> DerivedWork<R> for Derived<R, D, F>
where
    R: Rules,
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
            self.service.reload(&self.directories);
        }
        let scheduled = if schedule {
            graph.and_then(|graph| match self.start(graph, registry, &json!({})) {
                Ok(receipt) => receipt,
                Err(error) => Some(json!({"error": error})),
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
            )?
            .unwrap_or_else(|| json!({"scheduled": false}))
        } else {
            let id = arguments["job_id"].as_str().unwrap_or("");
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
        persistence: None,
        registry_generation: None,
        graph_id: None,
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

pub fn declarations() -> Value {
    let field = |kind: &str, description: &str| json!({"kind": kind, "description": description});
    let op = |name: &str,
              effect: &str,
              fences: &str,
              fields: Value,
              required: Value,
              description: &str| {
        json!({
        "name": name, "description": description, "effect": effect, "fences": fences,
        "input": {"kind": "object", "fields": fields, "required": required}, "output": {"kind": "json"}})
    };
    json!({"provider": "job", "version": "1", "operations": [
        op("job.start", "read", "document", json!({"context": field("json", "Opaque question context, empty after a commit.")}), json!([]), "Schedule or join derived work for the graph's whole fence."),
        op("job.status", "read", "none", json!({"job_id": field("string", "The job to inspect.")}), json!(["job_id"]), "Read stored state, diagnostics, invalidation and late-arrival facts."),
        op("job.result", "read", "none", json!({"job_id": field("string", "The job to fetch."), "allow_stale": field("boolean", "Allow a payload explicitly retained for inspection.")}), json!(["job_id"]), "Fetch a current result or an explicitly retained stale payload."),
        op("job.cancel", "write", "none", json!({"job_id": field("string", "The job to cancel.")}), json!(["job_id"]), "Signal cancellation and stop publication of a pending job.")
    ], "errors": [
        {"code": "result_not_current", "description": "The job has no current result; inspect job.status and start another job, or use allow_stale for a retained inspection payload."},
        {"code": "job_not_found", "description": "The job id is unknown; inspect the snapshot jobs."},
        {"code": "domain_panicked", "description": "The domain panicked; this job alone failed."}
    ]})
}
