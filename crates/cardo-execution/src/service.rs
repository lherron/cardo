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

/// Native domains need no process backend. Worker-based domains override
/// `backend_start`; cardo owns its lifecycle and replacement.
struct NoBackend;
impl WorkerBackend for NoBackend {
    fn label(&self) -> &'static str {
        "native"
    }
    fn call(&mut self, _: &str, _: Value) -> Result<Value, ExecutionError> {
        Err(ExecutionError::new(
            "worker_not_configured",
            "the domain did not supply a backend",
        ))
    }
    fn abort_pid(&self) -> Option<u32> {
        None
    }
    fn replace(
        &mut self,
        _: &[PathBuf],
    ) -> Result<crate::worker::ReplacementReport, ExecutionError> {
        Ok(crate::worker::ReplacementReport {
            registrations_dropped: 0,
            interpreter_process_restarted: false,
            state_before: Value::Null,
            state_after: Value::Null,
            elapsed_ns: 0,
        })
    }
    fn cold_activation(&self) -> crate::worker::ColdActivation {
        Default::default()
    }
    fn shutdown(&mut self) {}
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

    /// Start the evaluation backend, once, on the caller's thread.
    ///
    /// Deliberately synchronous: a cold activation that cannot happen is an
    /// error the caller should see on start, not a job that mysteriously
    /// fails later. What must never block the loop is the *provider call*,
    /// and that runs on the executor thread below.
    pub fn ensure(&mut self, dirs: &[PathBuf], start: BackendStart) -> Result<(), ExecutionError> {
        if self.tx.is_some() {
            return Ok(());
        }
        let began = Instant::now();
        let (mut backend, _activated) = start(dirs)?;
        let cold = backend.cold_activation();
        self.adapter = Some(backend.label());
        *self.abort.lock().expect("abort handle poisoned") = backend.abort_pid();
        self.cold = Some(crate::worker::ColdActivation {
            runtime_ready_ns: cold.runtime_ready_ns,
            activate_ns: began
                .elapsed()
                .as_nanos()
                .saturating_sub(cold.runtime_ready_ns),
        });

        let (tx, rx) = channel();
        let jobs = Arc::clone(&self.jobs);
        let abort = Arc::clone(&self.abort);
        let reclaimed = Arc::clone(&self.reclaimed);
        let executing = Arc::clone(&self.executing);
        let stopping = Arc::clone(&self.stopping);
        let finished = Arc::clone(&self.finished);
        let started = self.started;
        let domain = Arc::clone(&self.domain);
        let events = self.events.0.clone();
        let waker = self.waker.clone();
        let mut dirs = dirs.to_vec();
        let handle = std::thread::Builder::new()
            .name("execution-evaluate".into())
            .spawn(move || {
                executor(
                    &mut backend,
                    rx,
                    jobs,
                    abort,
                    reclaimed,
                    executing,
                    stopping,
                    &mut dirs,
                    started,
                    start,
                    domain,
                    events,
                    waker,
                );
                backend.shutdown();
                finished.store(true, Ordering::SeqCst);
            })
            .map_err(|err| {
                ExecutionError::with_details(
                    codes::INTERNAL_ERROR,
                    "could not start the evaluation executor thread",
                    json!({ "error": err.to_string() }),
                )
            })?;
        self.tx = Some(tx);
        self.handle = Some(handle);
        Ok(())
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

    /// Re-activate the evaluation backend against a new provider set.
    pub fn reload(&self, dirs: &[PathBuf]) {
        if let Some(tx) = &self.tx {
            let _ = tx.send(Command::Reload(dirs.to_vec()));
        }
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

    /// Stop the evaluation backend without waiting for the provider.
    ///
    /// A callback that never returns must not be able to hold the session
    /// shut. So: raise the stopping flag, kill the backend if a call is
    /// actually inside one (the executor's read then fails and it unwinds),
    /// ask the thread to stop, and wait only briefly for it to say it did.
    /// If it does not, the handle is dropped rather than joined. The child
    /// process is already dead by then, which is the part that matters --
    /// a worker must never outlive its host.
    pub fn shutdown(&mut self) -> Value {
        if self.tx.is_none() && self.handle.is_none() {
            return json!({ "evaluation_worker_stopped": false, "was_running": false });
        }
        self.stopping.store(true, Ordering::SeqCst);
        let interrupted = self.executing();
        let mut killed = false;
        if interrupted.is_some()
            && let Some(pid) = *self.abort.lock().expect("abort handle poisoned")
        {
            killed = kill(pid);
        }
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Command::Shutdown);
        }
        let mut joined = false;
        if let Some(handle) = self.handle.take() {
            let deadline = Instant::now() + std::time::Duration::from_secs(5);
            while !self.finished.load(Ordering::SeqCst) && Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
            if self.finished.load(Ordering::SeqCst) {
                let _ = handle.join();
                joined = true;
            } else {
                eprintln!(
                    "[cardo-execution] the evaluation executor did not stop in time; \
                     detaching it. Its backend has been killed."
                );
            }
        }
        json!({
            "evaluation_worker_stopped": true,
            "was_running": true,
            "interrupted_job": interrupted,
            "interpreter_killed": killed,
            "executor_joined": joined,
        })
    }
}

impl<D: ExecutionDomain> Drop for EvaluationService<D> {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

pub fn unknown_job(job_id: &str) -> ExecutionError {
    ExecutionError::with_details(
        codes::JOB_NOT_FOUND,
        format!("no evaluation job {job_id:?}"),
        json!({ "job_id": job_id, "list_with": "evaluation.list" }),
    )
}

/// Bring up a replacement backend, the ONE way it is done.
///
/// Two situations leave the evaluation backend unusable -- a transport failure
/// discovered by a job, and a cancel that deliberately reclaimed it -- and they
/// leave it in the same state. Sharing this makes them impossible to drift
/// apart; a second copy would be two answers to "how do we recover", and the
/// reclaim path would be the one that rots, because it is the rarer.
fn bring_up_replacement(
    backend: &mut Box<dyn WorkerBackend>,
    dirs: &[PathBuf],
    abort: &Arc<Mutex<Option<u32>>>,
    start: &BackendStart,
    why: &str,
) {
    eprintln!("[cardo-execution] replacing the evaluation backend after {why}");
    match backend.replace(dirs) {
        Ok(_) => {
            *abort.lock().expect("abort handle poisoned") = backend.abort_pid();
        }
        Err(error) => {
            eprintln!("[cardo-execution] evaluation backend replacement failed: {error}");
            // Try a completely fresh one before giving up.
            if let Ok((fresh, _)) = start(dirs) {
                *backend = fresh;
                *abort.lock().expect("abort handle poisoned") = backend.abort_pid();
            }
        }
    }
}

/// The executor thread: one job at a time, forever, until shutdown.
#[allow(clippy::too_many_arguments)]
fn executor<D: ExecutionDomain>(
    backend: &mut Box<dyn WorkerBackend>,
    rx: Receiver<Command<D>>,
    jobs: Arc<Mutex<Jobs>>,
    abort: Arc<Mutex<Option<u32>>>,
    reclaimed: Arc<AtomicBool>,
    executing: Arc<Mutex<Option<String>>>,
    stopping: Arc<AtomicBool>,
    dirs: &mut Vec<PathBuf>,
    started: Instant,
    start: BackendStart,
    domain: Arc<D>,
    events: Sender<Event>,
    waker: Arc<Mutex<Option<Arc<dyn Fn() + Send + Sync>>>>,
) {
    let emit = |event| {
        let _ = events.send(event);
        if let Some(wake) = &*waker.lock().expect("waker") {
            wake();
        }
    };
    let mut reload_error: Option<ExecutionError> = None;
    while let Ok(command) = rx.recv() {
        if stopping.load(Ordering::SeqCst) {
            return;
        }
        match command {
            Command::Shutdown => return,
            Command::Reload(new_dirs) => {
                *dirs = new_dirs;
                reload_error = backend.replace(dirs).err();
                *abort.lock().expect("abort") = backend.abort_pid();
            }
            Command::Evaluate {
                job_id,
                input,
                binding,
                cancel,
            } => {
                if jobs
                    .lock()
                    .expect("jobs")
                    .get(&job_id)
                    .is_none_or(|job| job.state.terminal())
                {
                    emit(Event::Skipped(job_id, started.elapsed().as_nanos()));
                    continue;
                }
                *executing.lock().expect("executing") = Some(job_id.clone());
                emit(Event::Started(job_id.clone(), started.elapsed().as_nanos()));
                if reclaimed.swap(false, Ordering::SeqCst) && !stopping.load(Ordering::SeqCst) {
                    bring_up_replacement(backend, dirs, &abort, &start, "worker reclaim");
                }
                let outcome = if let Some(error) = &reload_error {
                    Err(error.clone())
                } else {
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        domain.execute_job(
                            backend.as_mut(),
                            JobContext {
                                job_id: &job_id,
                                binding: &binding,
                                cancel: &cancel,
                            },
                            &input,
                        )
                    }))
                    .unwrap_or_else(|panic| {
                        let payload = panic
                            .downcast_ref::<String>()
                            .cloned()
                            .or_else(|| panic.downcast_ref::<&str>().map(|s| s.to_string()))
                            .unwrap_or_else(|| "domain panic".into());
                        Err(ExecutionError::new("domain_panicked", payload))
                    })
                };
                let broken = matches!(&outcome, Err(error) if error.is_transport_failure());
                *executing.lock().expect("executing") = None;
                // Measure once off-owner. Obsolete/canceled payloads will
                // be dropped by the owner and need no retained-byte count.
                let payload_bytes = if cancel.load(Ordering::SeqCst) {
                    0
                } else {
                    outcome
                        .as_ref()
                        .map_or(0, |output| encoded_len(&output.result))
                };
                // A cancelled or obsolete job's result is discarded by the
                // owner. Drop it here, so an owner that does not poll again
                // holds only the small late fact, not the payload.
                let outcome = if cancel.load(Ordering::SeqCst) {
                    outcome.map(|mut output| {
                        output.result = Value::Null;
                        output
                    })
                } else {
                    outcome
                };
                emit(Event::Finished(
                    job_id,
                    started.elapsed().as_nanos(),
                    outcome,
                    payload_bytes,
                ));
                if broken && stopping.load(Ordering::SeqCst) {
                    return;
                }
                if broken {
                    bring_up_replacement(backend, dirs, &abort, &start, "transport failure");
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    //! The transferred R4 authority tests, run against the neutral service.
    //!
    //! No worker process, no product code: a scripted in-process backend and
    //! a gated domain prove the scheduler, ordering, cancellation,
    //! invalidation, late-result, retention and currentness rules that both
    //! products instantiate.

    use super::*;
    use crate::job::Currentness;
    use crate::worker::{ColdActivation, ReplacementReport, TransferBytes};
    use std::collections::BTreeMap;
    use std::time::Duration;

    struct ScriptBackend {
        calls: Arc<Mutex<Vec<(String, Value)>>>,
    }

    impl WorkerBackend for ScriptBackend {
        fn label(&self) -> &'static str {
            "test"
        }

        fn call(&mut self, op: &str, args: Value) -> Result<Value, ExecutionError> {
            self.calls
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push((op.to_string(), args));
            Ok(json!({}))
        }

        fn abort_pid(&self) -> Option<u32> {
            None
        }

        fn replace(&mut self, _dirs: &[PathBuf]) -> Result<ReplacementReport, ExecutionError> {
            Ok(ReplacementReport {
                registrations_dropped: 0,
                interpreter_process_restarted: false,
                state_before: json!({}),
                state_after: json!({}),
                elapsed_ns: 0,
            })
        }

        fn cold_activation(&self) -> ColdActivation {
            ColdActivation::default()
        }

        fn last_transfer(&self) -> TransferBytes {
            TransferBytes::default()
        }

        fn shutdown(&mut self) {}
    }

    /// A domain whose provider call blocks until the test releases it, then
    /// answers per the scripted outcome.
    struct GatedDomain {
        gate: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
        outcome: Mutex<Value>,
        fail: Mutex<Option<ExecutionError>>,
    }

    impl ExecutionDomain for GatedDomain {
        type Submission = ();

        fn execute(
            &self,
            _backend: &mut dyn WorkerBackend,
            request: &Value,
            _submission: &Self::Submission,
        ) -> Result<Value, ExecutionError> {
            if let Some(gate) = self.gate.lock().unwrap().take() {
                let _ = gate.recv();
            }
            if let Some(error) = self.fail.lock().unwrap().clone() {
                return Err(error);
            }
            let mut composed = self.outcome.lock().unwrap().clone();
            composed["echo_request"] = request.clone();
            Ok(composed)
        }
    }

    fn binding(revision: u64) -> ExecutionBinding {
        ExecutionBinding {
            fence: cardo_core::WholeGraphFence {
                graph_id: "doc".into(),
                session: "session".into(),
                revision,
            },
            registry_generation: 7,
            provider_id: "test-provider".into(),
            provider_generation: 3,
            context_id: "test-context".into(),
            applicability: BTreeMap::new(),
            context: json!({"purpose": "test"}),
        }
    }

    fn start_service(
        gate: Option<std::sync::mpsc::Receiver<()>>,
        outcome: Value,
    ) -> EvaluationService<GatedDomain> {
        let mut service = EvaluationService::new(GatedDomain {
            gate: Mutex::new(gate),
            outcome: Mutex::new(outcome),
            fail: Mutex::new(None),
        });
        let start: BackendStart = Arc::new(|_| {
            Ok((
                Box::new(ScriptBackend {
                    calls: Arc::new(Mutex::new(Vec::new())),
                }) as Box<dyn WorkerBackend>,
                json!({}),
            ))
        });
        service.ensure(&[], start).expect("test backend starts");
        service
    }

    fn submit_simple(service: &mut EvaluationService<GatedDomain>, revision: u64) -> SubmitReceipt {
        let mut question = binding(revision);
        question.context = json!({"revision_case": revision});
        service
            .submit(
                question,
                JobInput {
                    worker: json!({"objects": ["private-1"]}),
                    private: (),
                },
            )
            .expect("submit queues")
    }

    fn composed() -> Value {
        json!({"object_count": 1, "inputs": [{"read_by": "private-1", "object_id": "private-1"}]})
    }

    fn wait_until_executing(service: &EvaluationService<GatedDomain>, job_id: &str) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while service.executing().as_deref() != Some(job_id) {
            assert!(
                Instant::now() < deadline,
                "job {job_id} never started executing"
            );
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    fn wait_until_terminal(service: &mut EvaluationService<GatedDomain>, job_id: &str) -> JobState {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            service.poll();
            let state = service
                .jobs()
                .get(job_id)
                .map(|job| job.state)
                .expect("job present");
            if state.terminal()
                && service
                    .jobs()
                    .get(job_id)
                    .expect("present")
                    .executor_retired
            {
                // Terminal AND the executor published: retirement ran under
                // the same lock, so retention already applied.
                std::thread::sleep(Duration::from_millis(10));
                return service
                    .jobs()
                    .get(job_id)
                    .map(|job| job.state)
                    .expect("job present");
            }
            assert!(
                Instant::now() < deadline,
                "job {job_id} never went terminal"
            );
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    #[test]
    fn payload_bytes_are_the_length_of_the_encoded_result() {
        let tricky = json!({
            "text": "Grüße — ✓ 名前 \u{1F600} \"quoted\" \\ \n\t\u{7}",
            "big": u64::MAX, "neg": i64::MIN, "float": 1.0e300, "tiny": 5e-324,
            "nested": [{"k": [1.5, -0.0, 12_345_678_901_234_567_890u64]}, null, true],
        });
        let mut service = start_service(None, tricky);
        let receipt = submit_simple(&mut service, 1);
        assert_eq!(
            wait_until_terminal(&mut service, &receipt.job_id),
            JobState::Succeeded
        );
        let jobs = service.jobs();
        let job = jobs.get(&receipt.job_id).expect("present");
        let result = job.result(false).expect("current result");
        assert_eq!(job.payload_bytes, result.to_string().len());
    }

    #[test]
    fn a_queued_cancel_never_starts_and_preserves_the_queue() {
        let (gate_tx, gate_rx) = std::sync::mpsc::channel();
        let mut service = start_service(Some(gate_rx), composed());
        // Distinct bindings: this test proves queue preservation, and equal
        // bindings would let the later success supersede the first one under
        // the retention policy under test elsewhere.
        let first = submit_simple(&mut service, 1);
        let second = submit_simple(&mut service, 2);
        let third = submit_simple(&mut service, 3);
        wait_until_executing(&service, &first.job_id);

        let report = service.cancel(&second.job_id).expect("cancel accepted");
        assert_eq!(report.state, JobState::Canceled);
        assert_eq!(report.was, JobState::Queued);
        assert!(!report.was_executing);
        assert!(report.execution_stopped);
        assert!(!report.worker_reclaimed);
        // The running job is not "preserved queued"; the untouched queued
        // job behind the cancelled one is.
        assert!(!report.queued_jobs_preserved.contains(&first.job_id));
        assert!(!report.queued_jobs_preserved.contains(&second.job_id));
        assert!(report.queued_jobs_preserved.contains(&third.job_id));
        assert!(!report.publishable);

        drop(gate_tx);
        assert_eq!(
            wait_until_terminal(&mut service, &first.job_id),
            JobState::Succeeded
        );
        // The cancelled job never started: the executor recorded the discard
        // and retired it without ever running the provider call for it.
        let jobs = service.jobs();
        let cancelled = jobs.get(&second.job_id).expect("cancelled job kept");
        assert_eq!(cancelled.state, JobState::Canceled);
        assert_eq!(
            cancelled
                .late_result
                .as_ref()
                .and_then(|late| late.get("never_started")),
            Some(&json!(true))
        );
        assert!(cancelled.result.is_none());
    }

    #[test]
    fn a_queued_cancel_releases_at_once() {
        let (gate_tx, gate_rx) = std::sync::mpsc::channel();
        let mut service = start_service(Some(gate_rx), composed());
        let first = submit_simple(&mut service, 1);
        let second = submit_simple(&mut service, 2);
        wait_until_executing(&service, &first.job_id);

        service.cancel(&second.job_id).expect("cancel accepted");
        // Before the executor reaches the job: invalidation releases at
        // once, and so does a cancel.
        {
            let jobs = service.jobs();
            let cancelled = jobs.get(&second.job_id).expect("cancelled job kept");
            assert_eq!(cancelled.state, JobState::Canceled);
            assert!(cancelled.is_released(), "a queued cancel releases at once");
        }
        drop(gate_tx);
        wait_until_terminal(&mut service, &first.job_id);
    }

    #[test]
    fn a_result_finished_after_cancel_is_not_queued_for_the_owner() {
        let (gate_tx, gate_rx) = std::sync::mpsc::channel();
        let mut service = start_service(Some(gate_rx), composed());
        let receipt = submit_simple(&mut service, 1);
        wait_until_executing(&service, &receipt.job_id);
        service.cancel(&receipt.job_id).expect("cancel accepted");
        drop(gate_tx);
        // Read the executor's message without the owner polling: an owner
        // that never polls again must not be holding the payload.
        loop {
            let event = service
                .events
                .1
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("the executor reports the finished call");
            if let Event::Finished(_, _, outcome, payload_bytes) = event {
                assert_eq!(payload_bytes, 0);
                assert_eq!(
                    outcome.expect("the script succeeds").result,
                    Value::Null,
                    "a discarded result is dropped before it is queued"
                );
                break;
            }
        }
    }

    #[test]
    fn a_result_arriving_after_cancel_is_discarded_never_published() {
        let (gate_tx, gate_rx) = std::sync::mpsc::channel();
        let mut service = start_service(Some(gate_rx), composed());
        let receipt = submit_simple(&mut service, 1);
        wait_until_executing(&service, &receipt.job_id);

        let report = service.cancel(&receipt.job_id).expect("cancel accepted");
        assert!(report.was_executing);
        // No pid on the script backend, so nothing could be reclaimed; the
        // result, when it arrives, is recorded as discarded.
        assert!(!report.execution_stopped);
        assert!(!report.worker_reclaimed);

        drop(gate_tx);
        assert_eq!(
            wait_until_terminal(&mut service, &receipt.job_id),
            JobState::Canceled
        );
        let jobs = service.jobs();
        let job = jobs.get(&receipt.job_id).expect("job kept");
        assert!(job.result.is_none());
        assert_eq!(
            job.late_result
                .as_ref()
                .and_then(|late| late.get("discarded")),
            Some(&json!(true))
        );
        assert_eq!(
            job.late_result.as_ref().and_then(|late| late.get("reason")),
            Some(&json!("canceled"))
        );
    }

    #[test]
    fn a_newer_success_over_the_same_binding_supersedes_and_releases() {
        let mut service = start_service(None, composed());
        let first = submit_simple(&mut service, 1);
        assert_eq!(
            wait_until_terminal(&mut service, &first.job_id),
            JobState::Succeeded
        );
        // Same binding, submitted later: the older success must give its
        // payload back, and the bytes must actually go away.
        let before = service.jobs().retained_bytes().payload();
        assert!(before > 0);
        service.invalidate_with_retention("resource_changed", json!({}), true, |_| false);
        let second = submit_simple(&mut service, 1);
        assert_eq!(
            wait_until_terminal(&mut service, &second.job_id),
            JobState::Succeeded
        );

        let jobs = service.jobs();
        let older = jobs.get(&first.job_id).expect("older kept");
        let newer = jobs.get(&second.job_id).expect("newer kept");
        assert_eq!(older.state, JobState::Obsolete);
        assert!(older.is_released());
        assert_eq!(newer.state, JobState::Succeeded);
        assert!(!newer.is_released());
        assert!(newer.result.is_some());
        let released = older.released_wire().expect("release recorded");
        assert_eq!(released["reason"], json!("evaluation_superseded"));
        assert_eq!(released["superseded_by"], json!(second.job_id));
        // The superseded payload is actually gone, not just unlinked: the
        // heavy fields read back as empty containers while the record of
        // why stays.
        assert!(older.retained_bytes().payload() < before);
        assert!(older.retained_bytes().account() > 0);
    }

    #[test]
    fn invalidation_marks_every_non_current_job_with_its_reason() {
        let mut service = start_service(None, composed());
        let receipt = submit_simple(&mut service, 1);
        assert_eq!(
            wait_until_terminal(&mut service, &receipt.job_id),
            JobState::Succeeded
        );

        let invalidated = service.invalidate("revision_changed", json!({}), |_| false);
        assert_eq!(invalidated.len(), 1);
        assert_eq!(invalidated[0]["job_id"], json!(receipt.job_id));
        assert_eq!(invalidated[0]["reason"], json!("revision_changed"));

        let jobs = service.jobs();
        let job = jobs.get(&receipt.job_id).expect("job kept");
        assert_eq!(job.state, JobState::Obsolete);
        assert_eq!(
            job.invalidation.as_ref().and_then(|inv| inv.get("reason")),
            Some(&json!("revision_changed"))
        );
        // A current binding invalidates nothing.
        drop(jobs);
        let kept = service.invalidate("revision_changed", json!({}), |_| true);
        assert!(kept.is_empty());
    }

    #[test]
    fn a_failed_job_keeps_its_outcome_through_later_invalidation() {
        let mut service = EvaluationService::new(GatedDomain {
            gate: Mutex::new(None),
            outcome: Mutex::new(composed()),
            fail: Mutex::new(Some(ExecutionError::new(
                "extension_callback_failed",
                "boom",
            ))),
        });
        let start: BackendStart = Arc::new(|_| {
            Ok((
                Box::new(ScriptBackend {
                    calls: Arc::new(Mutex::new(Vec::new())),
                }) as Box<dyn WorkerBackend>,
                json!({}),
            ))
        });
        service.ensure(&[], start).expect("starts");
        let receipt = submit_simple(&mut service, 1);
        assert_eq!(
            wait_until_terminal(&mut service, &receipt.job_id),
            JobState::Failed
        );
        let invalidated = service.invalidate("revision_changed", json!({}), |_| false);
        assert!(invalidated.is_empty());
        let jobs = service.jobs();
        let job = jobs.get(&receipt.job_id).expect("job kept");
        assert_eq!(job.state, JobState::Failed);
    }

    #[test]
    fn currentness_compares_the_whole_tuple() {
        let current = Currentness {
            fence: cardo_core::WholeGraphFence {
                graph_id: "doc".into(),
                session: "session".into(),
                revision: 1,
            },
            registry_generation: 7,
            provider_id: "test-provider".into(),
            provider_generation: 3,
            context_id: "test-context".into(),
            applicability: BTreeMap::new(),
            context: json!({"purpose": "test"}),
        };
        assert!(current.matches(&binding(1)));
        assert!(!current.matches(&binding(2)));
        let mut moved_provider = binding(1);
        moved_provider.provider_generation = 4;
        assert!(!current.matches(&moved_provider));
        // A different question is a different binding even when every other
        // field agrees: its answer must not be superseded or read as current.
        let mut moved_context = binding(1);
        moved_context.context = json!({"purpose": "other"});
        assert!(!current.matches(&moved_context));
    }

    #[test]
    fn cancelling_an_unknown_job_reports_job_not_found() {
        let mut service = start_service(None, composed());
        let error = service.cancel("job-999").expect_err("unknown job refused");
        assert_eq!(error.code, codes::JOB_NOT_FOUND);
        assert_eq!(
            error.to_wire()["details"],
            json!({"job_id": "job-999", "list_with": "evaluation.list"})
        );
    }

    #[test]
    fn shutdown_before_start_reports_a_stopped_worker() {
        let mut service: EvaluationService<GatedDomain> = EvaluationService::new(GatedDomain {
            gate: Mutex::new(None),
            outcome: Mutex::new(composed()),
            fail: Mutex::new(None),
        });
        let report = service.shutdown();
        assert_eq!(report["evaluation_worker_stopped"], json!(false));
        assert_eq!(report["was_running"], json!(false));
    }
}
