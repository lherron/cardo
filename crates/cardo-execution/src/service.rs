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
//! * retirement — not terminality — drives the retention policy, under the
//!   same lock that publishes the outcome.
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
use crate::identity::IdentityMap;
use crate::job::{ExecutionBinding, Job, JobState, Jobs};
use crate::worker::{BackendStart, WorkerBackend, kill};

/// Product implementation boundary. The execution layer does not persist,
/// deserialize, or branch on product request/submission payloads.
///
/// The domain snapshots admitted product state into an owned `Send`
/// submission at submit time, validates the provider response against that
/// same submission, and atomically admits all outputs against the
/// submit-time declared port/result contract: partial successful result
/// publication is forbidden. The returned value is the composed whole; the
/// service records its `inputs` and publishes it, or records the error as a
/// diagnostic. Associated submission types remain product-owned and never
/// enter neutral persistence or branching.
pub trait ExecutionDomain: Send + Sync + 'static {
    type Submission: Clone + Send + 'static;

    fn execute(
        &self,
        backend: &mut dyn WorkerBackend,
        request: &Value,
        submission: &Self::Submission,
    ) -> Result<Value, ExecutionError>;
}

enum Command<D: ExecutionDomain> {
    Evaluate {
        job_id: String,
        request: Value,
        submission: D::Submission,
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

/// The evaluation service: one executor thread, one backend, one queue.
pub struct EvaluationService<D: ExecutionDomain> {
    jobs: Arc<Mutex<Jobs>>,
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

    pub fn next_identity_nonce(&self) -> u64 {
        self.next_job + 1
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

    /// Queue one job. Returns immediately; the provider call runs elsewhere.
    #[allow(clippy::too_many_arguments)]
    pub fn submit(
        &mut self,
        binding: ExecutionBinding,
        presentation: Value,
        page: Option<Value>,
        requested: Vec<Value>,
        image_resources: Value,
        structure: Option<Value>,
        request: Value,
        submission: D::Submission,
        identity: IdentityMap,
    ) -> Result<SubmitReceipt, ExecutionError> {
        let tx = self.tx.as_ref().ok_or_else(|| {
            ExecutionError::new(codes::INTERNAL_ERROR, "evaluation service is not running")
        })?;
        self.next_job += 1;
        let job_id = format!("job-{}", self.next_job);
        let queued_behind = {
            let mut jobs = self.jobs();
            let behind = jobs.active_count();
            jobs.insert(Job {
                job_id: job_id.clone(),
                binding,
                state: JobState::Queued,
                object_count: requested.len(),
                requested,
                image_resources,
                identity,
                presentation,
                page,
                structure,
                result: None,
                inputs: Vec::new(),
                diagnostics: Vec::new(),
                invalidation: None,
                late_result: None,
                worker_reclaimed: false,
                cancel_requested: false,
                queued_at_ns: self.now_ns(),
                started_at_ns: None,
                finished_at_ns: None,
                sequence: self.next_job,
                executor_retired: false,
                release_pending: None,
                released: None,
                inspection_retained: false,
                projected: false,
            });
            behind
        };
        tx.send(Command::Evaluate {
            job_id: job_id.clone(),
            request,
            submission,
        })
        .map_err(|_| {
            ExecutionError::new(codes::INTERNAL_ERROR, "the evaluation executor has stopped")
        })?;
        Ok(SubmitReceipt {
            job_id,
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
        let now = self.now_ns();
        let executing = self.executing();
        let is_executing = executing.as_deref() == Some(job_id);

        let (was, queued_before) = {
            let mut jobs = self.jobs();
            let queued = jobs.queued_ids_except(job_id);
            let job = jobs.get_mut(job_id).ok_or_else(|| unknown_job(job_id))?;
            let was = job.state;
            job.cancel_requested = true;
            if !was.terminal() {
                job.state = JobState::Canceled;
                job.finished_at_ns = Some(now);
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
    /// Eager rather than lazy on purpose: the reason a document went dirty is
    /// known here, at the edit or the provider change, and reconstructing it
    /// later from two revision numbers would be a guess.
    pub fn invalidate<F>(&self, reason: &str, detail: Value, current: F) -> Vec<Value>
    where
        F: Fn(&ExecutionBinding) -> bool,
    {
        let now = self.now_ns();
        let mut invalidated = Vec::new();
        let mut jobs = self.jobs();
        for job_id in jobs.job_ids() {
            let Some(job) = jobs.get_mut(&job_id) else {
                continue;
            };
            // A job that already failed or was cancelled keeps that outcome:
            // "it raised" says more than "it went stale afterwards".
            let eligible = matches!(
                job.state,
                JobState::Queued | JobState::Running | JobState::Succeeded
            );
            // A resource-obsolete record kept for `allow_stale` inspection is
            // already `Obsolete`, so the test above cannot see it. Its
            // inspection lifetime ends exactly here, when its ORDINARY
            // binding stops describing the world -- a document edit, a
            // provider epoch change, a
            // document or session replaced. Without this it would never be
            // released by an edit at all.
            let retained_inspection = job.inspection_retained && !job.is_released();
            if (!eligible && !retained_inspection) || current(&job.binding) {
                continue;
            }
            if retained_inspection {
                // NOT re-invalidated. The state stays `Obsolete` and the
                // original `resource_changed` diagnostic is left exactly as
                // written -- it is why the result first stopped being
                // current, and overwriting it here would replace the true
                // cause with whatever happened to come second. Only the
                // payload goes, and `payload_released` carries this later
                // reason and time.
                //
                // It succeeded before it was made obsolete, so the executor
                // finished with it long ago; the retirement flag is checked
                // rather than assumed.
                if job.executor_retired {
                    job.release(reason, now, None);
                } else {
                    job.release_pending = Some(reason.to_string());
                }
                continue;
            }
            let previous = job.state;
            job.state = JobState::Obsolete;
            if previous.terminal() {
                job.finished_at_ns.get_or_insert(now);
            }
            job.invalidation = Some(json!({
                "reason": reason,
                "detail": detail,
                "previous_state": previous.as_str(),
                "callback_still_running": !previous.terminal(),
                "at_ns": now,
            }));
            // The job stopped being current at this instant, so its payload
            // goes at this instant -- unless the executor is still inside its
            // provider call and will write to the record again, in which case
            // the release is owed and taken at retirement.
            if job.executor_retired {
                job.release(reason, now, None);
            } else {
                job.release_pending = Some(reason.to_string());
            }
            invalidated.push(json!({
                "job_id": job_id,
                "previous_state": previous.as_str(),
                "reason": reason,
            }));
        }
        invalidated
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
) {
    while let Ok(command) = rx.recv() {
        if stopping.load(Ordering::SeqCst) {
            // The session is going away. Draining the queue would start work
            // whose results nobody can ever read.
            return;
        }
        match command {
            Command::Shutdown => return,
            Command::Reload(new_dirs) => {
                *dirs = new_dirs;
                if let Err(error) = backend.replace(dirs) {
                    eprintln!("[cardo-execution] evaluation backend reload failed: {error}");
                }
                *abort.lock().expect("abort handle poisoned") = backend.abort_pid();
            }
            Command::Evaluate {
                job_id,
                request,
                submission,
            } => {
                {
                    let mut table = jobs.lock().expect("evaluation job table poisoned");
                    let Some(job) = table.get_mut(&job_id) else {
                        continue;
                    };
                    if job.state.terminal() {
                        // Cancelled or invalidated before it ever started.
                        // Running it anyway would burn a provider call to
                        // produce something that can never be published.
                        job.late_result = Some(json!({
                            "discarded": true,
                            "reason": job.state.as_str(),
                            "never_started": true,
                        }));
                        // The executor is done with it here and nowhere else:
                        // this arm is the ONLY thing that will ever touch a
                        // job that never started, so the retirement and the
                        // release it owes have to happen on this line. The
                        // discard diagnostic above is already written, which
                        // is why this comes after it.
                        let now = started.elapsed().as_nanos();
                        table.retire(&job_id, now);
                        continue;
                    }
                    job.state = JobState::Running;
                    job.started_at_ns = Some(started.elapsed().as_nanos());
                }

                // Published before the call and cleared after it, so a cancel
                // can tell "inside a provider call" from "terminal" -- which are
                // not the same thing once an edit has intervened.
                *executing.lock().expect("executing slot poisoned") = Some(job_id.clone());
                // A cancel that RECLAIMED the worker killed it from the command
                // thread, which holds only a pid and cannot touch the backend.
                // The executor can, and this is the last moment before the call:
                // replacing HERE is what stops the next caller-visible operation
                // being spent discovering the corpse.
                //
                // Read immediately before the call rather than at the top of the
                // arm: between the two sit the terminal check and the job-table
                // write, and a reclaim landing in that window would otherwise
                // send this job to the corpse.
                //
                // The `stopping` guard is the transport arm's, for the same
                // reason it has one: a caller who cancels and immediately closes
                // must not leave a freshly spawned worker behind the session
                // that is tearing down. This is the one case where bringing a
                // replacement up is wrong.
                //
                // Deliberately NOT a retry. An unexpected transport failure must
                // still surface as one -- that error is the truth exactly when
                // nobody asked for the worker to die.
                if reclaimed.swap(false, Ordering::SeqCst) && !stopping.load(Ordering::SeqCst) {
                    bring_up_replacement(backend, dirs, &abort, &start, "a worker reclaim");
                }
                // One domain call runs the whole admitted pipeline to a
                // composed whole. There is no partial publication: the
                // late-result rule below runs once, over the composed whole.
                let outcome = domain.execute(backend.as_mut(), &request, &submission);
                *executing.lock().expect("executing slot poisoned") = None;

                let transport_broke =
                    matches!(&outcome, Err(error) if error.is_transport_failure());

                {
                    let now = started.elapsed().as_nanos();
                    let mut table = jobs.lock().expect("evaluation job table poisoned");
                    let Some(job) = table.get_mut(&job_id) else {
                        continue;
                    };
                    job.finished_at_ns = Some(now);
                    match (outcome, job.state.terminal()) {
                        // The late-result rule: the job stopped being
                        // publishable while its provider call ran, so the answer is
                        // recorded as discarded and the result is dropped.
                        (Ok(composed), true) => {
                            job.late_result = Some(json!({
                                "discarded": true,
                                "reason": job.state.as_str(),
                                "arrived_after_ns": now,
                                "object_count": composed.get("object_count").cloned(),
                                "note": "a result that arrives after its job stopped being \
                                         current is never published",
                            }));
                        }
                        (Err(error), true) => {
                            job.late_result = Some(json!({
                                "discarded": true,
                                "reason": job.state.as_str(),
                                "arrived_after_ns": now,
                                "failure": error.to_wire(),
                            }));
                        }
                        (Ok(composed), false) => {
                            job.inputs = composed
                                .get("inputs")
                                .and_then(Value::as_array)
                                .cloned()
                                .unwrap_or_default();
                            job.result = Some(composed);
                            job.state = JobState::Succeeded;
                        }
                        (Err(error), false) => {
                            job.diagnostics.push(error.to_wire());
                            job.state = JobState::Failed;
                        }
                    }
                    // Every retained diagnostic for this job is now written,
                    // and nothing in the executor will write to it again. So
                    // this is the moment it is retired, and the moment the
                    // retention policy runs -- under the same lock that just
                    // published the outcome, so no reader can observe a
                    // terminal job that still has to give its payload back.
                    table.retire(&job_id, now);
                }

                if transport_broke && stopping.load(Ordering::SeqCst) {
                    // The transport broke because shutdown killed the
                    // backend. Starting a replacement here would spawn a
                    // worker the session is in the middle of tearing down.
                    return;
                }
                if transport_broke {
                    // A dead or fenced backend serves no later job. Replace
                    // it here rather than failing everything behind it.
                    bring_up_replacement(backend, dirs, &abort, &start, "a transport failure");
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
    use crate::identity::{IdentityMap, ProjectionVocabulary, PublicIdentity};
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

    fn vocabulary() -> ProjectionVocabulary {
        ProjectionVocabulary {
            direct_keys: &["object_id"],
            reader_key: "read_by",
            reader_ref_key: "read_by_ref",
            producer_key: "producer_object_id",
            producer_ref_key: "producer_ref",
            transport_key: "transport_id",
            member_key: "member_ref",
            identity_kind_key: "identity_kind",
            identity_kind_label: "test_member",
            identities_key: "test_member_identities",
            object_key: "object_id",
            reference_kind: "reference",
            reference_target_key: "target_object_id",
            result_kind: "result",
        }
    }

    fn binding(revision: u64) -> ExecutionBinding {
        ExecutionBinding {
            fence: cardo_core::WholeDocumentFence {
                document_id: "doc".into(),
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

    fn identity() -> IdentityMap {
        IdentityMap::new(
            [(
                "private-1".to_string(),
                PublicIdentity {
                    evaluation_id: "private-1".into(),
                    transport_id: "test-symbol-v1-0".into(),
                    member: json!({"instance_id": "i-1"}),
                },
            )]
            .into_iter()
            .collect(),
            vocabulary(),
        )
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
        service
            .submit(
                binding(revision),
                json!({}),
                None,
                vec![json!({"object_id": "private-1"})],
                json!([{"image": "bytes"}]),
                Some(json!({"groups": []})),
                json!({"objects": ["private-1"]}),
                (),
                identity(),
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

    fn wait_until_terminal(service: &EvaluationService<GatedDomain>, job_id: &str) -> JobState {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let state = service
                .jobs()
                .get(job_id)
                .map(|job| job.state)
                .expect("job present");
            if state.terminal() && service.executing().as_deref() != Some(job_id) {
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
            wait_until_terminal(&service, &first.job_id),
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
            wait_until_terminal(&service, &receipt.job_id),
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
    fn a_failure_arriving_after_cancel_is_recorded_but_never_published() {
        let (gate_tx, gate_rx) = std::sync::mpsc::channel();
        let mut service = start_service(Some(gate_rx), composed());
        service
            .domain
            .fail
            .lock()
            .unwrap()
            .replace(ExecutionError::new("extension_callback_failed", "boom"));
        let receipt = submit_simple(&mut service, 1);
        wait_until_executing(&service, &receipt.job_id);
        service.cancel(&receipt.job_id).expect("cancel accepted");

        drop(gate_tx);
        assert_eq!(
            wait_until_terminal(&service, &receipt.job_id),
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
        assert_eq!(
            job.late_result
                .as_ref()
                .and_then(|late| late.pointer("/failure/code")),
            Some(&json!("extension_callback_failed"))
        );
    }

    #[test]
    fn a_newer_success_over_the_same_binding_supersedes_and_releases() {
        let mut service = start_service(None, composed());
        let first = submit_simple(&mut service, 1);
        assert_eq!(
            wait_until_terminal(&service, &first.job_id),
            JobState::Succeeded
        );
        // Same binding, submitted later: the older success must give its
        // payload back, and the bytes must actually go away.
        let before = service.jobs().retained_bytes().payload();
        assert!(before > 0);
        let second = submit_simple(&mut service, 1);
        assert_eq!(
            wait_until_terminal(&service, &second.job_id),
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
            wait_until_terminal(&service, &receipt.job_id),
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
            wait_until_terminal(&service, &receipt.job_id),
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
            fence: cardo_core::WholeDocumentFence {
                document_id: "doc".into(),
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
