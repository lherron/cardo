//! Tests of the service's scheduling, ordering, cancellation, invalidation,
//! late results, retention and currentness.
//!
//! There is no worker process: a scripted in-process backend and a domain that
//! blocks on a gate stand in for one.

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
    // Distinct bindings, because submitting an equal one would join the
    // first job instead of queueing another.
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
    // The superseded payload is actually gone, while the record of why
    // stays.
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

/// Asking twice to keep a result keeps it. Ordinary invalidation of a kept
/// job still releases it.
#[test]
fn keeping_a_result_for_inspection_twice_keeps_it() {
    let mut service = start_service(None, composed());
    let receipt = submit_simple(&mut service, 1);
    assert_eq!(
        wait_until_terminal(&mut service, &receipt.job_id),
        JobState::Succeeded
    );
    let kept = |service: &EvaluationService<GatedDomain>| {
        let jobs = service.jobs();
        jobs.get(&receipt.job_id).expect("present").result.is_some()
    };
    for attempt in 1..=2 {
        service.invalidate_with_retention("looking", json!({}), true, |_| false);
        assert!(kept(&service), "attempt {attempt} released the kept result");
    }
    service.invalidate("revision_changed", json!({}), |_| false);
    assert!(!kept(&service), "an ordinary invalidation releases it");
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
