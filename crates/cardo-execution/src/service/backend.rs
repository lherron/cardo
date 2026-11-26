//! Worker activation, replacement, shutdown and execution.

use super::*;

/// Native domains need no process backend. Worker-based domains override
/// `backend_start`; cardo owns its lifecycle and replacement.
pub(super) struct NoBackend;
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

impl<D: ExecutionDomain> EvaluationService<D> {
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

    /// Re-activate the evaluation backend against a new provider set.
    pub fn reload(&self, dirs: &[PathBuf]) {
        if let Some(tx) = &self.tx {
            let _ = tx.send(Command::Reload(dirs.to_vec()));
        }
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
