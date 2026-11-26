//! The evaluation service: one executor thread, one backend, one queue.
//!
//! Transferred from the host evaluation service as the single reusable
//! execution/currentness authority. The state machine is unchanged:
//!
//! * evaluation callbacks never hold the command loop; one job runs at a
//!   time on the executor thread while the loop keeps answering;
//! * currentness is a binding, compared eagerly with a caller-supplied
//!   predicate that knows *why* the world moved;
//! * a late result never becomes current: cancelling does not preempt a
//!   running provider call, so the result may still arrive and is then
//!   recorded as discarded, never published;
//! * cancelling the executing job reclaims the worker (kill and replace),
//!   cancelling a queued job only marks it;
//! * the owner records completions and releases obsolete payloads; only
//!   explicit product invalidation may retain a finished payload for inspection.
//!
//! The two product seams are [`ExecutionDomain`], which runs one admitted
//! request to a composed whole, and [`WorkerBackend`](crate::worker::WorkerBackend),
//! which owns the process boundary. Neither the scheduler, the job table,
//! the currentness reducer, cancellation nor retention may be copied
//! elsewhere: both products instantiate this same service.

mod backend;

use backend::NoBackend;

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Instant;

use serde_json::{Value, json};

use crate::error::{ExecutionError, codes};
use crate::job::{ExecutionBinding, Job, JobState, Jobs, encoded_len};
use crate::worker::{BackendStart, WorkerBackend, kill};

/// Product implementation boundary. The execution layer does not persist,
/// deserialize, or branch on product request/submission payloads.
///
/// The domain snapshots admitted product state into an owned `Send`
/// submission at submit time, validates the provider response against that
/// same submission, and atomically admits all outputs against the
/// submit-time declared port/result contract: partial successful result
/// publication is forbidden. The returned value is the composed whole; the
/// service publishes the opaque result and diagnostics, or records the error
/// as a diagnostic. Associated submission types remain product-owned and never
/// enter neutral persistence or branching.
/// Immutable product input: only `worker` is sent across a worker boundary.
#[derive(Clone)]
pub struct JobInput<S> {
    pub worker: Value,
    pub private: S,
}

pub struct JobContext<'a> {
    pub job_id: &'a str,
    pub binding: &'a ExecutionBinding,
    pub cancel: &'a AtomicBool,
}

pub struct JobOutput {
    pub result: Value,
    pub diagnostics: Value,
}

pub trait ExecutionDomain: Send + Sync + 'static {
    type Submission: Clone + Send + 'static;

    fn backend_start(&self) -> BackendStart {
        Arc::new(|_| Ok((Box::new(NoBackend), json!({}))))
    }

    fn execute(
        &self,
        backend: &mut dyn WorkerBackend,
        request: &Value,
        submission: &Self::Submission,
    ) -> Result<Value, ExecutionError>;

    /// Domains needing identity, cancellation and opaque diagnostics override
    /// this entry. `execute` remains the minimal worker adapter opening.
    fn execute_job(
        &self,
        backend: &mut dyn WorkerBackend,
        _job: JobContext<'_>,
        input: &JobInput<Self::Submission>,
    ) -> Result<JobOutput, ExecutionError> {
        self.execute(backend, &input.worker, &input.private)
            .map(|result| JobOutput {
                result,
                diagnostics: Value::Null,
            })
    }
}

enum Event {
    Started(String, u128),
    Finished(String, u128, Result<JobOutput, ExecutionError>, usize),
    Skipped(String, u128),
}

enum Command<D: ExecutionDomain> {
    Evaluate {
        job_id: String,
        input: JobInput<D::Submission>,
        binding: ExecutionBinding,
        cancel: Arc<AtomicBool>,
    },
    Reload(Vec<PathBuf>),
    Shutdown,
}

/// What `submit` accepted, before any facade presentation.
#[derive(Debug, Clone)]
pub struct SubmitReceipt {
    pub job_id: String,
    pub state: JobState,
    pub queued_behind: usize,
}

/// What `cancel` did, before any facade presentation.
#[derive(Debug, Clone)]
pub struct CancelReport {
    pub job_id: String,
    /// The publication state. An obsolete job that was cancelled stays
    /// obsolete: how it stopped being publishable is more informative than
    /// the fact that somebody then cancelled it.
    pub state: JobState,
    pub was: JobState,
    pub already_terminal: bool,
    /// Truthful, not decorative: cancelling a job that already succeeded is
    /// a no-op, and claiming it stopped being publishable would be a claim
    /// the very next result read contradicts.
    pub publishable: bool,
    pub was_executing: bool,
    pub execution_stopped: bool,
    pub worker_reclaimed: bool,
    /// No orphans: jobs that were merely queued never touched the worker, so
    /// a replacement leaves them queued against the bindings they were
    /// submitted with.
    pub queued_jobs_preserved: Vec<String>,
}

/// The one owner-reduced table and ordered change outbox. Clones never copy jobs.
#[derive(Clone)]
pub struct JobAuthority {
    jobs: Arc<Mutex<Jobs>>,
    changes: Arc<Mutex<Vec<Value>>>,
    started: Instant,
}
impl JobAuthority {
    pub fn jobs(&self) -> Arc<Mutex<Jobs>> {
        self.jobs.clone()
    }
    pub fn now_ns(&self) -> u128 {
        self.started.elapsed().as_nanos()
    }
    pub fn drain(&self) -> Vec<Value> {
        std::mem::take(&mut *self.changes.lock().expect("job changes"))
    }
    pub fn invalidate_jobs<F>(
        &self,
        reason: &str,
        detail: Value,
        keep_for_inspection: bool,
        selected: F,
    ) -> Vec<Value>
    where
        F: Fn(&Job) -> bool,
    {
        let now = self.now_ns();
        let mut table = self.jobs.lock().expect("jobs");
        let mut invalidated = Vec::new();
        let mut changes = Vec::new();
        for id in table.job_ids() {
            let job = table.get_mut(&id).expect("present");
            if !selected(job) {
                continue;
            }
            if job.inspection_retained {
                job.release(reason, now, None);
                changes.push(job.status());
                continue;
            }
            if !matches!(
                job.state,
                JobState::Queued | JobState::Running | JobState::Succeeded
            ) {
                continue;
            }
            let previous = job.state;
            job.state = JobState::Obsolete;
            job.cancel_requested = true;
            job.cancel.store(true, Ordering::SeqCst);
            job.invalidation = Some(json!({"reason": reason, "detail": detail,
                "previous_state": previous.as_str(), "callback_still_running": !job.executor_retired, "at_ns": now}));
            job.inspection_retained =
                keep_for_inspection && previous == JobState::Succeeded && job.result.is_some();
            if !job.inspection_retained {
                job.release(reason, now, None);
            }
            changes.push(job.status());
            invalidated
                .push(json!({"job_id": id, "previous_state": previous.as_str(), "reason": reason}));
        }
        self.changes.lock().expect("job changes").extend(changes);
        drop(table);
        invalidated
    }
}

/// The evaluation service: one executor thread, one backend, one queue.
pub struct EvaluationService<D: ExecutionDomain> {
    jobs: Arc<Mutex<Jobs>>,
    events: (Sender<Event>, Receiver<Event>),
    changes: Arc<Mutex<Vec<Value>>>,
    completion_observer: Option<Arc<dyn Fn(&str) + Send + Sync>>,
    waker: Arc<Mutex<Option<Arc<dyn Fn() + Send + Sync>>>>,
    tx: Option<Sender<Command<D>>>,
    handle: Option<JoinHandle<()>>,
    /// The evaluation worker's pid, republished whenever the executor
    /// replaces it, so a cancel can kill a callback from outside the call
    /// that is stuck in it.
    abort: Arc<Mutex<Option<u32>>>,
    /// Set by a cancel that RECLAIMED the worker, cleared by the executor when
    /// it brings the replacement up. It lives here rather than in the cancel
    /// itself because `cancel` runs on the command thread and holds only a pid
    /// -- the backend handle belongs to the executor, which is the only place
    /// that can act on this.
    reclaimed: Arc<AtomicBool>,
    /// Which job is *actually inside a provider call* right now.
    ///
    /// Deliberately separate from the job's publication state. An edit or a
    /// provider change can make a job obsolete while its call still holds
    /// the backend, and "terminal" would then be read as "finished" --
    /// which is exactly how obsolete work strands the queue.
    executing: Arc<Mutex<Option<String>>>,
    /// Set before shutdown so the executor stops replacing backends and
    /// stops starting work while the session is going away.
    stopping: Arc<AtomicBool>,
    /// Set by the executor as it returns, so shutdown can tell "the thread is
    /// gone" from "the thread is wedged in a callback" without joining.
    finished: Arc<AtomicBool>,
    started: Instant,
    next_job: u64,
    cold: Option<crate::worker::ColdActivation>,
    adapter: Option<&'static str>,
    domain: Arc<D>,
}

impl<D: ExecutionDomain> EvaluationService<D> {
    pub fn new(domain: D) -> Self {
        EvaluationService {
            jobs: Arc::new(Mutex::new(Jobs::default())),
            events: channel(),
            changes: Arc::default(),
            completion_observer: None,
            waker: Arc::new(Mutex::new(None)),
            tx: None,
            handle: None,
            abort: Arc::new(Mutex::new(None)),
            reclaimed: Arc::new(AtomicBool::new(false)),
            executing: Arc::new(Mutex::new(None)),
            stopping: Arc::new(AtomicBool::new(false)),
            finished: Arc::new(AtomicBool::new(false)),
            started: Instant::now(),
            next_job: 0,
            cold: None,
            adapter: None,
            domain: Arc::new(domain),
        }
    }

    /// The runtime sets this before starting the owner. Hints coalesce;
    /// every event is retained until the owner drains it.
    pub fn set_owner_waker(&mut self, waker: Arc<dyn Fn() + Send + Sync>) {
        *self.waker.lock().expect("waker") = Some(waker);
    }

    /// Apply executor messages on the owner thread. Never call from a reader
    /// thread; snapshots and result reads observe the table already recorded.
    pub fn poll(&mut self) -> Vec<Value> {
        while let Ok(event) = self.events.1.try_recv() {
            let (id, now) = match &event {
                Event::Started(id, now)
                | Event::Finished(id, now, _, _)
                | Event::Skipped(id, now) => (id.clone(), *now),
            };
            if matches!(&event, Event::Finished(_, _, Ok(_), _))
                && let Some(observe) = &self.completion_observer
            {
                let needed = self
                    .jobs()
                    .get(&id)
                    .is_some_and(|job| !job.state.terminal() && !job.resources.is_null());
                if needed {
                    observe(&id);
                }
            }
            let mut table = self.jobs();
            let before: Vec<_> = table
                .iter()
                .map(|j| (j.job_id.clone(), j.state, j.is_released()))
                .collect();
            let Some(job) = table.get_mut(&id) else {
                continue;
            };
            let mut retire = false;
            match event {
                Event::Started(_, _) => {
                    job.started_at_ns = Some(now);
                    if job.state == JobState::Queued {
                        job.state = JobState::Running;
                    }
                }
                Event::Skipped(_, _) => {
                    job.late_result = Some(
                        json!({"discarded": true, "reason": job.state.as_str(), "never_started": true}),
                    );
                    job.finished_at_ns = Some(now);
                    retire = true;
                }
                Event::Finished(_, _, outcome, payload_bytes) => {
                    job.finished_at_ns = Some(now);
                    if job.state.terminal() {
                        job.late_result = Some(match outcome {
                            Ok(output) => {
                                job.domain_diagnostics = output.diagnostics;
                                json!({"discarded": true, "reason": job.state.as_str(), "arrived_after_ns": now, "succeeded": true})
                            }
                            Err(error) => {
                                json!({"discarded": true, "reason": job.state.as_str(), "arrived_after_ns": now, "failure": error.to_wire()})
                            }
                        });
                    } else {
                        match outcome {
                            Ok(output) => {
                                job.payload_bytes = payload_bytes;
                                job.result = Some(Arc::new(output.result));
                                job.domain_diagnostics = output.diagnostics;
                                job.state = JobState::Succeeded;
                            }
                            Err(error) => {
                                job.diagnostics.push(error.to_wire());
                                job.state = JobState::Failed;
                            }
                        }
                    }
                    retire = true;
                }
            }
            if retire {
                table.retire(&id, now);
            }
            let mut changes = vec![table.get(&id).expect("present").status()];
            for (other_id, state, released) in before {
                let other = table.get(&other_id).expect("present");
                if other_id != id && (state != other.state || released != other.is_released()) {
                    changes.push(other.status());
                }
            }
            self.changes.lock().expect("job changes").extend(changes);
            drop(table);
        }
        std::mem::take(&mut *self.changes.lock().expect("job changes"))
    }

    pub fn next_identity_nonce(&self) -> u64 {
        self.next_job + 1
    }

    pub fn authority(&self) -> JobAuthority {
        JobAuthority {
            jobs: self.jobs.clone(),
            changes: self.changes.clone(),
            started: self.started,
        }
    }
    /// Runs only before admitting a new successful completion, never on idle polls.
    pub fn set_completion_observer(&mut self, observer: Arc<dyn Fn(&str) + Send + Sync>) {
        self.completion_observer = Some(observer);
    }

    pub fn shared_jobs(&self) -> Arc<Mutex<Jobs>> {
        self.jobs.clone()
    }

    pub fn join(&self, binding: &ExecutionBinding) -> Option<SubmitReceipt> {
        self.jobs()
            .iter()
            .find(|job| {
                &job.binding == binding
                    && !job.is_released()
                    && matches!(
                        job.state,
                        JobState::Queued | JobState::Running | JobState::Succeeded
                    )
            })
            .map(|job| SubmitReceipt {
                job_id: job.job_id.clone(),
                state: job.state,
                queued_behind: 0,
            })
    }

    pub fn jobs(&self) -> std::sync::MutexGuard<'_, Jobs> {
        self.jobs.lock().expect("evaluation job table poisoned")
    }

    pub fn running(&self) -> bool {
        self.tx.is_some()
    }

    pub fn cold_activation(&self) -> Option<crate::worker::ColdActivation> {
        self.cold
    }

    pub fn adapter(&self) -> Option<&'static str> {
        self.adapter
    }

    /// The job whose provider call is running now, whatever its publication state.
    pub fn executing(&self) -> Option<String> {
        self.executing
            .lock()
            .expect("executing slot poisoned")
            .clone()
    }

    pub fn now_ns(&self) -> u128 {
        self.started.elapsed().as_nanos()
    }

    /// Queue one immutable product input, or join the same question.
    pub fn submit(
        &mut self,
        binding: ExecutionBinding,
        input: JobInput<D::Submission>,
    ) -> Result<SubmitReceipt, ExecutionError> {
        self.submit_with_resources(binding, input, Value::Null)
    }

    pub fn submit_with_resources(
        &mut self,
        binding: ExecutionBinding,
        input: JobInput<D::Submission>,
        resources: Value,
    ) -> Result<SubmitReceipt, ExecutionError> {
        if let Some(receipt) = self.join(&binding) {
            return Ok(receipt);
        }
        let tx = self.tx.as_ref().ok_or_else(|| {
            ExecutionError::new(codes::INTERNAL_ERROR, "evaluation service is not running")
        })?;
        self.next_job += 1;
        let id = format!("job-{}", self.next_job);
        let cancel = Arc::new(AtomicBool::new(false));
        let queued_behind;
        let status;
        {
            let mut jobs = self.jobs();
            queued_behind = jobs.active_count();
            jobs.insert(Job {
                job_id: id.clone(),
                binding: binding.clone(),
                state: JobState::Queued,
                result: None,
                resources,
                payload_bytes: 0,
                diagnostics: Vec::new(),
                domain_diagnostics: Value::Null,
                invalidation: None,
                late_result: None,
                worker_reclaimed: false,
                cancel_requested: false,
                cancel: cancel.clone(),
                queued_at_ns: self.now_ns(),
                started_at_ns: None,
                finished_at_ns: None,
                sequence: self.next_job,
                executor_retired: false,
                release_pending: None,
                released: None,
                inspection_retained: false,
            });
            status = jobs.get(&id).expect("inserted").status();
        }
        if tx
            .send(Command::Evaluate {
                job_id: id.clone(),
                input,
                binding,
                cancel,
            })
            .is_err()
        {
            let mut jobs = self.jobs();
            let job = jobs.get_mut(&id).expect("inserted");
            job.state = JobState::Failed;
            job.diagnostics
                .push(ExecutionError::new(codes::INTERNAL_ERROR, "executor stopped").to_wire());
            jobs.retire(&id, self.now_ns());
            let status = jobs.get(&id).expect("present").status();
            drop(jobs);
            self.changes.lock().expect("job changes").push(status);
            return Err(ExecutionError::new(
                codes::INTERNAL_ERROR,
                "executor stopped",
            ));
        }
        self.changes.lock().expect("job changes").push(status);
        Ok(SubmitReceipt {
            job_id: id,
            state: JobState::Queued,
            queued_behind,
        })
    }

    /// Cancel a job, and make its work stop mattering *and* stop running.
    ///
    /// One operation, no caller-facing switch. Which of the two things a
    /// cancel has to do is a fact about the job, not a preference:
    ///
    /// * A **queued** job has no provider call yet. It is marked cancelled and
    ///   never starts. The backend is untouched and every other queued
    ///   job keeps its place -- replacing a worker over a job that was not
    ///   using it would be pure damage.
    ///
    /// * An **executing** job holds the backend, and nothing in the provider
    ///   can be asked to stop. So the backend is replaced. That is the
    ///   failure boundary the worker arrangement was adopted for, and it is
    ///   the only thing that actually frees the queue.
    ///
    /// Execution is checked against the executing slot, never against the
    /// publication state: a job that an edit already made obsolete is
    /// terminal and *still inside its call*, and reading "terminal" as
    /// "finished" is exactly how obsolete work strands the queue.
    pub fn cancel(&mut self, job_id: &str) -> Result<CancelReport, ExecutionError> {
        let recorded = self.poll();
        self.changes.lock().expect("job changes").extend(recorded);
        let now = self.now_ns();
        let executing = self.executing();
        let is_executing = executing.as_deref() == Some(job_id);

        let (was, queued_before) = {
            let mut jobs = self.jobs();
            let queued = jobs.queued_ids_except(job_id);
            let job = jobs.get_mut(job_id).ok_or_else(|| unknown_job(job_id))?;
            let was = job.state;
            job.cancel_requested = true;
            job.cancel.store(true, Ordering::SeqCst);
            if !was.terminal() {
                job.state = JobState::Canceled;
                job.finished_at_ns = Some(now);
                // As invalidation does: a cancelled job is released now,
                // not when the executor reaches it. What arrives later is
                // recorded as a late fact, never as a payload.
                job.release("canceled", now, None);
            }
            (was, queued)
        };

        let mut reclaimed = false;
        if is_executing {
            if let Some(pid) = *self.abort.lock().expect("abort handle poisoned") {
                reclaimed = kill(pid);
            }
            if reclaimed {
                let mut jobs = self.jobs();
                if let Some(job) = jobs.get_mut(job_id) {
                    job.worker_reclaimed = true;
                }
                // Tell the executor the backend it holds is a corpse.
                self.reclaimed.store(true, Ordering::SeqCst);
            }
        }

        let state = self
            .jobs()
            .get(job_id)
            .map(|job| job.state)
            .unwrap_or(JobState::Canceled);
        let status = self.jobs().get(job_id).expect("present").status();
        self.changes.lock().expect("job changes").push(status);
        Ok(CancelReport {
            job_id: job_id.to_string(),
            state,
            was,
            already_terminal: was.terminal(),
            // Truthful, not decorative: cancelling a job that already
            // succeeded is a no-op, and claiming it stopped being publishable
            // would be a claim the very next result read contradicts.
            publishable: state == JobState::Succeeded,
            was_executing: is_executing,
            execution_stopped: if is_executing { reclaimed } else { true },
            worker_reclaimed: reclaimed,
            queued_jobs_preserved: queued_before,
        })
    }

    /// Every job whose binding no longer describes the world, marked with why.
    ///
    /// Eager rather than lazy on purpose: the reason a graph went dirty is
    /// known here, at the edit or the provider change, and reconstructing it
    /// later from two revision numbers would be a guess.
    pub fn invalidate<F>(&mut self, reason: &str, detail: Value, current: F) -> Vec<Value>
    where
        F: Fn(&ExecutionBinding) -> bool,
    {
        self.invalidate_with_retention(reason, detail, false, current)
    }

    /// The product explicitly elects to keep a finished payload for inspection.
    pub fn invalidate_with_retention<F>(
        &mut self,
        reason: &str,
        detail: Value,
        keep_for_inspection: bool,
        current: F,
    ) -> Vec<Value>
    where
        F: Fn(&ExecutionBinding) -> bool,
    {
        self.invalidate_jobs(reason, detail, keep_for_inspection, |job| {
            !current(&job.binding)
        })
    }

    /// Invalidate exact job selections, including a single id even when
    /// another retained record has the same binding.
    pub fn invalidate_jobs<F>(
        &mut self,
        reason: &str,
        detail: Value,
        keep_for_inspection: bool,
        selected: F,
    ) -> Vec<Value>
    where
        F: Fn(&Job) -> bool,
    {
        self.authority()
            .invalidate_jobs(reason, detail, keep_for_inspection, selected)
    }
}

pub fn unknown_job(job_id: &str) -> ExecutionError {
    ExecutionError::with_details(
        codes::JOB_NOT_FOUND,
        format!("no evaluation job {job_id:?}"),
        json!({ "job_id": job_id, "list_with": "evaluation.list" }),
    )
}

#[cfg(test)]
mod tests;
