use super::*;

/// How long a test waits for something that must happen. It is no
/// measurement: a stalled machine only makes the test slower.
const PATIENCE: Duration = Duration::from_secs(30);

/// An owner that never wakes by itself while a test runs: its idle tick is an
/// hour, so whatever woke it was the wake or the deadline under test.
fn idle_config() -> RuntimeConfig {
    RuntimeConfig {
        command_capacity: 64,
        subscription_capacity: 64,
        subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
        terminal_tombstone_capacity: NonZeroUsize::new(64).unwrap(),
        control_poll_millis: 3_600_000,
        ring_events: DEFAULT_RING_EVENTS,
        ring_bytes: DEFAULT_RING_BYTES,
    }
}

struct GatedExecutor(Sender<(WorkRequest, Sender<WorkCompletion>)>);
impl WorkExecutor for GatedExecutor {
    fn start(
        &self,
        work: WorkRequest,
        sender: Sender<WorkCompletion>,
    ) -> Result<(), ExecutorFailure> {
        self.0.send((work, sender)).unwrap();
        Ok(())
    }
    fn cancel(&self, _: WorkId) -> Result<ExecutionCancel, ExecutorFailure> {
        Ok(ExecutionCancel::Requested)
    }
}

struct GatedLifecycle(Sender<Sender<Result<LifecycleCompletion, LifecycleFailure>>>);
impl LifecycleParticipant for GatedLifecycle {
    fn request(
        &mut self,
        _: LifecycleRequest,
        sender: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
    ) -> Result<(), LifecycleFailure> {
        self.0.send(sender).unwrap();
        Ok(())
    }
    fn join(self: Box<Self>) -> Result<(), LifecycleFailure> {
        Ok(())
    }
}

#[test]
fn parked_owner_wakes_for_work_and_lifecycle_completions() {
    let (work_tx, work_rx) = crossbeam_channel::bounded(1);
    let (lifecycle_tx, lifecycle_rx) = crossbeam_channel::bounded(1);
    let owner = RuntimeOwner::start(
        ScriptAdapter,
        Arc::new(GatedExecutor(work_tx)),
        Box::new(GatedLifecycle(lifecycle_tx)),
        idle_config(),
    );
    let client = owner.client(ClientRole::Owner);
    let pending = client.request(operation("pending")).unwrap();
    let (work, sender) = work_rx.recv_timeout(PATIENCE).unwrap();
    // Complete only after dispatch returned and the owner parked, so an
    // immediate completion drained at the loop head cannot hide polling.
    thread::sleep(Duration::from_millis(20));
    let sent = Instant::now();
    sender
        .send(WorkCompletion {
            work_id: work.work_id,
            command_id: work.command_id,
            result: Ok(json!("done")),
        })
        .unwrap();
    let reply = pending.reply.receiver.recv_timeout(PATIENCE).unwrap();
    assert!(matches!(
        reply.outcome,
        RequestOutcome::Command(CommandOutcome::Succeeded { .. })
    ));
    eprintln!(
        "owner_work_wake_ms={}",
        sent.elapsed().as_secs_f64() * 1000.0
    );

    let pending = client.request(Request::ActorReset).unwrap();
    let sender = lifecycle_rx.recv_timeout(PATIENCE).unwrap();
    thread::sleep(Duration::from_millis(20));
    let sent = Instant::now();
    sender
        .send(Ok(LifecycleCompletion::Reset(ActorResetReport {
            retired_generation: 1,
            active_generation: 2,
            settled: vec![],
            cancelled: vec![],
            uncertain: vec![],
        })))
        .unwrap();
    let reply = pending.reply.receiver.recv_timeout(PATIENCE).unwrap();
    assert!(matches!(
        reply.outcome,
        RequestOutcome::Lifecycle(LifecycleOutcome::Reset(_))
    ));
    eprintln!(
        "owner_lifecycle_wake_ms={}",
        sent.elapsed().as_secs_f64() * 1000.0
    );
    // GatedLifecycle deliberately awaits an external completion. Complete
    // its shutdown too, then join the real owner thread.
    let shutdown = client
        .request(Request::Shutdown(ShutdownRequest {
            policy: ShutdownPolicy::Discard,
        }))
        .unwrap();
    lifecycle_rx
        .recv_timeout(PATIENCE)
        .unwrap()
        .send(Ok(LifecycleCompletion::Stopped(ParticipantStopped {
            retired_generation: 2,
            settled: vec![],
            cancelled: vec![],
            uncertain: vec![],
        })))
        .unwrap();
    shutdown.reply.receiver.recv_timeout(PATIENCE).unwrap();
    owner.join().unwrap();
}

struct WakingAdapter {
    inner: ScriptAdapter,
    installed: Sender<OwnerWaker>,
    pending: Receiver<()>,
    /// Set by the poll that answers the wake, so the two never share a poll.
    deadline: Option<Instant>,
    polled: Sender<(Instant, Option<Instant>)>,
}
impl DispatchAdapter for WakingAdapter {
    fn set_owner_waker(&mut self, waker: OwnerWaker) {
        self.installed.send(waker).unwrap();
    }
    fn next_deadline(&self) -> Option<Instant> {
        self.deadline
    }
    fn apply_shutdown_policy(
        &mut self,
        id: CommandId,
        policy: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.inner.apply_shutdown_policy(id, policy)
    }
    fn dispatch(
        &mut self,
        id: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.inner.dispatch(id, command)
    }
    fn dispatch_guarded(
        &mut self,
        id: CommandId,
        fence: TargetFence,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.inner.dispatch_guarded(id, fence, command)
    }
    fn complete_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        self.inner.complete_work(completion)
    }
    fn cancel_work(&mut self, id: WorkId) -> Result<AdapterCancelReport, DispatchFailure> {
        self.inner.cancel_work(id)
    }
    fn poll_changes(&mut self) -> Result<AdapterPollReport, DispatchFailure> {
        let now = Instant::now();
        if self.pending.try_recv().is_ok() {
            self.deadline = Some(now + Duration::from_millis(20));
            self.polled.send((now, None)).unwrap();
        } else if self.deadline.is_some_and(|at| at <= now) {
            self.polled.send((now, self.deadline.take())).unwrap();
        }
        self.inner.poll_changes()
    }
    fn snapshot(&mut self) -> Result<AdapterSnapshot, DispatchFailure> {
        self.inner.snapshot()
    }
    fn shutdown(&mut self) -> Result<Vec<AdapterChange>, DispatchFailure> {
        self.inner.shutdown()
    }
}

#[test]
fn adapter_wake_and_deadline_preempt_idle_tick_even_under_requests() {
    for traffic in [false, true] {
        let (installed, wakers) = crossbeam_channel::bounded(1);
        let (pending, work) = crossbeam_channel::unbounded();
        let (polled, polls) = crossbeam_channel::unbounded();
        let owner = RuntimeOwner::start(
            WakingAdapter {
                inner: ScriptAdapter,
                installed,
                pending: work,
                deadline: None,
                polled,
            },
            Arc::new(HoldExecutor),
            Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
            idle_config(),
        );
        let waker = wakers.recv_timeout(PATIENCE).unwrap();
        let client = owner.client(ClientRole::Tui);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flood = traffic.then(|| {
            let stop = stop.clone();
            thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    client
                        .request(operation("test"))
                        .unwrap()
                        .reply
                        .recv()
                        .unwrap();
                }
            })
        });
        thread::sleep(Duration::from_millis(20));
        let sent = Instant::now();
        pending.send(()).unwrap();
        // A burst coalesces and never blocks the producer.
        for _ in 0..100 {
            waker.wake();
        }
        let (woke, deadline) = polls.recv_timeout(PATIENCE).unwrap();
        assert!(woke >= sent);
        assert_eq!(deadline, None, "the wake is polled first");
        let (fired, deadline) = polls.recv_timeout(PATIENCE).unwrap();
        assert!(fired >= deadline.expect("the deadline is polled next"));
        stop.store(true, Ordering::SeqCst);
        if let Some(flood) = flood {
            flood.join().unwrap();
        }
        owner.join().unwrap();
    }
}

#[test]
fn ingest_wakers_cloned_before_owner_start_notify_after_installation() {
    let mut bindings = crate::ingest::Bindings::default();
    let early = bindings.waker();
    let (sender, receiver) = crossbeam_channel::bounded(1);
    bindings.set_owner_waker(OwnerWaker { sender });
    receiver.recv_timeout(PATIENCE).unwrap();
    assert!(early.wake("doc", "feed"));
    receiver.recv_timeout(PATIENCE).unwrap();
    assert_eq!(bindings.posted_wakes(), vec![("doc".into(), "feed".into())]);
}

#[test]
fn ingest_deadlines_match_due_including_backoff_running_resync_and_wall_clock() {
    use crate::ingest::{Bindings, Settled};
    let mut bindings = Bindings::default();
    let key = ("doc".into(), "feed".into());
    let before = Instant::now();
    bindings.attach(
        key.clone(),
        "feed.read".into(),
        json!({}),
        Duration::from_secs(60),
        Some(Duration::from_secs(30)),
        false,
    );
    let now = Instant::now();
    let deadline = bindings.next_deadline(now, 1000).unwrap();
    assert!(deadline >= before + Duration::from_secs(30));
    assert!(deadline <= now + Duration::from_secs(30));
    bindings.sweep_at(&key, Some(1025));
    assert_eq!(
        bindings.next_deadline(now, 1000),
        Some(now + Duration::from_millis(25))
    );
    assert_eq!(bindings.next_deadline(now, 1025), Some(now));
    assert_eq!(bindings.due(now, 1025), vec![key.clone()]);
    bindings.start(&key, 0, false).unwrap();
    assert_eq!(
        bindings.next_deadline(now, 1025),
        None,
        "a running binding must not spin on an overdue sweep"
    );
    bindings.settle(
        &key,
        Settled::Error {
            code: "retry".into(),
            message: "retry".into(),
        },
    );
    let now = Instant::now();
    assert!(
        bindings.due(now, 1025).is_empty(),
        "retry overrides an overdue sweep"
    );
    let retry = bindings.next_deadline(now, 1025).unwrap();
    assert!(retry > now && retry <= now + Duration::from_secs(1));
    assert_eq!(bindings.due(retry, 1025), vec![key]);
}

#[test]
fn source_spawn_failure_notifies_status_without_ingest_hint() {
    let hints = Arc::new(AtomicUsize::new(0));
    let count = hints.clone();
    let (updated, updates) = crossbeam_channel::unbounded();
    let mut source = cardo_execution::source::SourceProcess::start_notifying(
        cardo_execution::worker::WorkerConfiguration {
            executable: "/cardo-test-no-such-source-executable".into(),
            module: "source".into(),
            python_path: String::new(),
        },
        "source".into(),
        json!({}),
        0,
        Arc::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
        }),
        Arc::new(move || {
            updated.send(()).unwrap();
        }),
    );
    updates.recv_timeout(PATIENCE).unwrap();
    let events: Vec<_> = source.updates().collect();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].state, "restarting");
    assert_eq!(
        hints.load(Ordering::SeqCst),
        0,
        "status is not an ingest hint"
    );
    source.stop();
}

/// A failing binding's due retries back off 1 → 2 → 4 s, and a
/// failed resync page is retried as that page, with no forced step first.
#[test]
fn due_retries_double_the_backoff_and_retry_the_failed_page() {
    use crate::ingest::{Bindings, RunKind, Settled};
    let error = || Settled::Error {
        code: "source_down".into(),
        message: "source down".into(),
    };
    let mut bindings = Bindings::default();
    let key = ("doc".into(), "feed".into());
    // A resync due at once, so the first run is page one of a pass.
    bindings.attach(
        key.clone(),
        "feed.read".into(),
        json!({}),
        Duration::from_secs(60),
        Some(Duration::ZERO),
        false,
    );
    let (_, first) = bindings.start(&key, 0, false).unwrap();
    assert_eq!(first, RunKind::Page(Value::Null));
    for expected in [1u64, 2, 4] {
        bindings.settle(&key, error());
        let now = Instant::now();
        let retry = bindings.next_deadline(now, 0).unwrap();
        let wait = retry.saturating_duration_since(now);
        assert!(
            wait > Duration::from_millis(expected * 1000 - 250)
                && wait <= Duration::from_secs(expected),
            "retry after {expected} s of backoff, got {wait:?}"
        );
        assert!(bindings.due(now, 0).is_empty(), "no retry before backoff");
        assert_eq!(bindings.due(retry, 0), vec![key.clone()]);
        assert!(bindings.due_wake(&key), "an idle due binding starts a run");
        let (_, kind) = bindings.start(&key, 0, false).unwrap();
        assert_eq!(
            kind,
            RunKind::Page(Value::Null),
            "the failed page is retried as that page, not a forced step"
        );
    }
    // A real wake (posted hint, ingest.wake) still resets the backoff: the
    // next failure waits BACKOFF_MIN again, not 16 s.
    bindings.settle(&key, error());
    assert!(bindings.wake(&key));
    bindings.start(&key, 0, false).unwrap();
    bindings.settle(&key, error());
    let now = Instant::now();
    let wait = bindings
        .next_deadline(now, 0)
        .unwrap()
        .saturating_duration_since(now);
    assert!(
        wait <= Duration::from_secs(1),
        "a wake resets backoff, got {wait:?}"
    );
}
