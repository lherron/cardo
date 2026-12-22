//! The evaluation service: one executor thread, one backend, one queue.
//!
//! * The domain never holds the owner's thread. One job runs at a time on the
//!   executor thread while the owner keeps answering.
//! * A job is bound to what it was computed from. When that changes, the host
//!   says so with [`invalidate`](EvaluationService::invalidate), which records
//!   why.
//! * A late result never becomes current. A job that was cancelled or made
//!   obsolete may still finish; its outcome is recorded as discarded.
//! * Cancelling the executing job kills its worker, which is replaced before the
//!   next job. Cancelling a queued job only marks it.
//! * The owner records completions and releases obsolete results. Only an
//!   explicit invalidation can keep a finished result, for inspection.
//!
//! A product supplies two things: an [`ExecutionDomain`], which turns one input
//! into one result, and a [`WorkerBackend`], which owns the
//! process that does the work, if there is one.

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

/// One job's whole input, built at submission and never changed. The service
/// reads neither part.
#[derive(Clone)]
pub struct JobInput<S> {
    /// The request meant for the worker process.
    pub worker: Value,
    /// The domain's own part, which it keeps to shape the result.
    pub private: S,
}

/// What a domain is told about the job it is running.
pub struct JobContext<'a> {
    /// The job's id.
    pub job_id: &'a str,
    /// What the job answers.
    pub binding: &'a ExecutionBinding,
    /// Becomes true when the job is cancelled or made obsolete. Long work should
    /// check it and stop.
    pub cancel: &'a AtomicBool,
}

/// What a domain answers for one job.
pub struct JobOutput {
    /// The result. The service publishes it whole and does not read it.
    pub result: Value,
    /// Shown in the job's status; null when there is nothing to say.
    pub diagnostics: Value,
}

/// A product's derived work: how one input becomes one result.
///
/// The service calls it on the executor thread, one job at a time, and does not
/// read what passes through. It works from its input alone, since the graph may
/// have moved on. An error or a panic fails that job and nothing else. There are
/// no partial results: a domain that gathers several outputs checks them all
/// before it answers.
pub trait ExecutionDomain: Send + Sync + 'static {
    /// The private part of the input, which stays in this process.
    type Submission: Clone + Send + 'static;

    /// How to start the backend the domain works through. The default runs no
    /// process and refuses every call, for a domain that computes in Rust.
    fn backend_start(&self) -> BackendStart {
        Arc::new(|_| Ok((Box::new(NoBackend), json!({}))))
    }

    /// Computes one result from the two parts of the input.
    fn execute(
        &self,
        backend: &mut dyn WorkerBackend,
        request: &Value,
        submission: &Self::Submission,
    ) -> Result<Value, ExecutionError>;

    /// Computes one job's result, given its id, binding and cancel signal. The
    /// service calls this one. Override it to use those or to report
    /// diagnostics; by default it calls [`execute`](Self::execute).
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

/// What a submission was given: a new job, or the live one it joined.
#[derive(Debug, Clone)]
pub struct SubmitReceipt {
    /// The job to follow.
    pub job_id: String,
    /// Its state now: queued for a new job, or that of the job joined.
    pub state: JobState,
    /// How many unfinished jobs were ahead of a new job; zero for a joined one.
    pub queued_behind: usize,
}

/// What a cancel did.
#[derive(Debug, Clone)]
pub struct CancelReport {
    /// The job named in the cancel.
    pub job_id: String,
    /// The state after the cancel. An obsolete job that was cancelled stays
    /// obsolete: how it stopped being publishable is more informative than
    /// the fact that somebody then cancelled it.
    pub state: JobState,
    /// The state before the cancel.
    pub was: JobState,
    /// Whether the job had already ended, or become obsolete, before the cancel.
    pub already_terminal: bool,
    /// Whether the job's result can still be read as current. Cancelling a job
    /// that already succeeded changes nothing, so this stays true for one.
    pub publishable: bool,
    /// Whether the job was inside a domain call.
    pub was_executing: bool,
    /// Whether nothing runs for the job now: it was not executing, or its worker
    /// was killed.
    pub execution_stopped: bool,
    /// Whether the cancel killed the worker.
    pub worker_reclaimed: bool,
    /// The other jobs still queued. They never used the worker, so replacing it
    /// leaves them queued under the bindings they were submitted with.
    pub queued_jobs_preserved: Vec<String>,
}

/// The job table and its pending changes, for a host that must read or invalidate
/// jobs without the service itself. Clones share both.
#[derive(Clone)]
pub struct JobAuthority {
    jobs: Arc<Mutex<Jobs>>,
    changes: Arc<Mutex<Vec<Value>>>,
    started: Instant,
}
impl JobAuthority {
    /// The shared job table.
    pub fn jobs(&self) -> Arc<Mutex<Jobs>> {
        self.jobs.clone()
    }
    /// Nanoseconds since the service was created, the clock of every job time.
    pub fn now_ns(&self) -> u128 {
        self.started.elapsed().as_nanos()
    }
    /// Takes the status rows of the changes not yet reported.
    pub fn drain(&self) -> Vec<Value> {
        std::mem::take(&mut *self.changes.lock().expect("job changes"))
    }
    /// Makes each selected queued, running or succeeded job obsolete, signals its
    /// cancel, and returns `{job_id, previous_state, reason}` for each.
    ///
    /// Its result is released, unless `keep_for_inspection` is set and the job had
    /// succeeded. A selected job that was already kept for inspection stays as it is
    /// when `keep_for_inspection` is set, and is released otherwise.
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
                if keep_for_inspection {
                    continue;
                }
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
    /// Which job is actually inside a domain call right now.
    ///
    /// Deliberately separate from the job's recorded state. An edit or a
    /// provider change can make a job obsolete while its call still holds
    /// the backend, and "terminal" would then be read as "finished" --
    /// which is exactly how obsolete work strands the queue.
    executing: Arc<Mutex<Option<String>>>,
    /// Set before shutdown so the executor stops replacing backends and
    /// stops starting work while the service is shutting down.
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
    /// A service that is not running yet; [`ensure`](Self::ensure) starts it.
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

    /// Sets what wakes the owner when the executor has something to record. Set it
    /// before the first job. A wake is only a hint: every event is kept until
    /// [`poll`](Self::poll) takes it.
    pub fn set_owner_waker(&mut self, waker: Arc<dyn Fn() + Send + Sync>) {
        *self.waker.lock().expect("waker") = Some(waker);
    }

    /// Records what the executor has reported and returns the status row of every
    /// job that changed since the last call. Call it on the owner thread only;
    /// other readers see the table as last recorded.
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

    /// The number the next new job will have in its id.
    pub fn next_identity_nonce(&self) -> u64 {
        self.next_job + 1
    }

    /// A handle to the job table and its pending changes.
    pub fn authority(&self) -> JobAuthority {
        JobAuthority {
            jobs: self.jobs.clone(),
            changes: self.changes.clone(),
            started: self.started,
        }
    }
    /// Sets a callback given a job's id just before its success is recorded, so the
    /// host can check the job's resource witness and invalidate the job. It is not
    /// called for a job submitted without a witness.
    pub fn set_completion_observer(&mut self, observer: Arc<dyn Fn(&str) + Send + Sync>) {
        self.completion_observer = Some(observer);
    }

    /// The shared job table, for readers on other threads.
    pub fn shared_jobs(&self) -> Arc<Mutex<Jobs>> {
        self.jobs.clone()
    }

    /// The live job with an equal binding, if there is one: queued, running, or
    /// succeeded with its result still held.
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

    /// Locks the job table.
    pub fn jobs(&self) -> std::sync::MutexGuard<'_, Jobs> {
        self.jobs.lock().expect("evaluation job table poisoned")
    }

    /// Whether the executor has been started and not shut down.
    pub fn running(&self) -> bool {
        self.tx.is_some()
    }

    /// What starting the backend cost; `None` before [`ensure`](Self::ensure).
    pub fn cold_activation(&self) -> Option<crate::worker::ColdActivation> {
        self.cold
    }

    /// The backend's label; `None` before [`ensure`](Self::ensure).
    pub fn adapter(&self) -> Option<&'static str> {
        self.adapter
    }

    /// The job whose provider call is running now, whatever its recorded state.
    pub fn executing(&self) -> Option<String> {
        self.executing
            .lock()
            .expect("executing slot poisoned")
            .clone()
    }

    /// Nanoseconds since the service was created, the clock of every job time.
    pub fn now_ns(&self) -> u128 {
        self.started.elapsed().as_nanos()
    }

    /// Queues a job, or joins a live one with an equal binding.
    pub fn submit(
        &mut self,
        binding: ExecutionBinding,
        input: JobInput<D::Submission>,
    ) -> Result<SubmitReceipt, ExecutionError> {
        self.submit_with_resources(binding, input, Value::Null)
    }

    /// As [`submit`](Self::submit), with a resource witness that the completion
    /// observer can check later. The witness of a joined job is left as it was.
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

    /// Cancels a job: its result stops mattering and its work stops running.
    ///
    /// What that takes depends on the job:
    ///
    /// * A **queued** job has no provider call yet. It is marked cancelled and
    ///   never starts. The backend is untouched and every other queued
    ///   job keeps its place -- replacing a worker over a job that was not
    ///   using it would only do harm.
    ///
    /// * An **executing** job holds the backend, and nothing in the provider
    ///   can be asked to stop. So the backend is replaced. That is
    ///   the only thing that frees the queue. A backend with no process to
    ///   kill runs on, and the report says that execution did not stop.
    ///
    /// Execution is checked against the executing slot, never against the
    /// recorded state: a job that an edit already made obsolete is terminal and
    /// may still be inside its call, and treating it as finished would leave
    /// the queue waiting behind it.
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
            // A cancel changes nothing for a job that already succeeded, and
            // its result can still be read.
            publishable: state == JobState::Succeeded,
            was_executing: is_executing,
            execution_stopped: if is_executing { reclaimed } else { true },
            worker_reclaimed: reclaimed,
            queued_jobs_preserved: queued_before,
        })
    }

    /// Makes obsolete every live job whose binding `current` rejects, and returns
    /// `{job_id, previous_state, reason}` for each.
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

    /// As [`invalidate`](Self::invalidate), and with `keep_for_inspection` a job that
    /// had succeeded keeps its result for `allow_stale` reads.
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

    /// As [`JobAuthority::invalidate_jobs`]: chooses jobs rather than bindings, so it
    /// can pick one of two jobs with the same binding.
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

/// The `job_not_found` error for an id the table does not hold.
pub fn unknown_job(job_id: &str) -> ExecutionError {
    ExecutionError::with_details(
        codes::JOB_NOT_FOUND,
        format!("no evaluation job {job_id:?}"),
        json!({ "job_id": job_id, "list_with": "evaluation.list" }),
    )
}

#[cfg(test)]
mod tests;
