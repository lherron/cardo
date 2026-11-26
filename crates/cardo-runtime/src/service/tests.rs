use super::*;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};

mod admission;
mod fixture;
mod owner_wake;
mod settlements;
mod shutdown;
mod shutdown_pending;
mod subscriptions;

#[derive(Default)]
struct Adapter {
    changes: Vec<AdapterChange>,
}
impl fixture::FixtureAdapter for Adapter {
    fn apply_shutdown_policy(
        &mut self,
        _: CommandId,
        _: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: json!(null),
            }),
            changes: vec![],
            shutdown_persistence: Some(ShutdownPersistence::NotSaved),
        })
    }
    fn dispatch(
        &mut self,
        _: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: command.arguments,
            }),
            changes: std::mem::take(&mut self.changes),
            shutdown_persistence: None,
        })
    }
    fn complete_work(
        &mut self,
        completion: WorkCompletion,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(match completion.result {
                Ok(value) => CommandOutcome::Succeeded { value },
                Err(failure) => CommandOutcome::Unavailable { failure },
            }),
            changes: vec![],
            shutdown_persistence: None,
        })
    }
}
struct Executor;
impl WorkExecutor for Executor {
    fn start(
        &self,
        work: WorkRequest,
        sender: Sender<WorkCompletion>,
    ) -> Result<(), ExecutorFailure> {
        sender
            .send(WorkCompletion {
                work_id: work.work_id,
                command_id: work.command_id,
                result: Ok(json!("done")),
            })
            .unwrap();
        Ok(())
    }
    fn cancel(&self, _: WorkId) -> Result<ExecutionCancel, ExecutorFailure> {
        Ok(ExecutionCancel::Requested)
    }
}
struct Lifecycle(Arc<AtomicUsize>);
impl LifecycleParticipant for Lifecycle {
    fn request(
        &mut self,
        request: LifecycleRequest,
        sender: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
    ) -> Result<(), LifecycleFailure> {
        let n = self.0.fetch_add(1, Ordering::SeqCst);
        let completion = match request {
            LifecycleRequest::ResetActor => LifecycleCompletion::Reset(ActorResetReport {
                retired_generation: n as u64,
                active_generation: n as u64 + 1,
                settled: vec![],
                cancelled: vec![],
                uncertain: vec![],
            }),
            LifecycleRequest::Stop { .. } => LifecycleCompletion::Stopped(ParticipantStopped {
                retired_generation: n as u64,
                settled: vec![],
                cancelled: vec![],
                uncertain: vec![],
            }),
        };
        sender.send(Ok(completion)).unwrap();
        Ok(())
    }
    fn join(self: Box<Self>) -> Result<(), LifecycleFailure> {
        Ok(())
    }
}
fn runtime(capacity: usize) -> RuntimeOwner {
    RuntimeOwner::start(
        Adapter::default(),
        Arc::new(Executor),
        Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
        test_config(capacity, 1),
    )
}
fn command() -> Request {
    Request::Command(CommandRequest::Unguarded(KernelCommand {
        provider_directory: None,
        connection: None,
        caller: None,
        operation: "test".into(),
        arguments: json!({"ok":true}),
        persistence: None,
        cause: None,
    }))
}
fn operation(name: &str) -> Request {
    Request::Command(CommandRequest::Unguarded(KernelCommand {
        provider_directory: None,
        connection: None,
        caller: None,
        operation: name.into(),
        arguments: json!({"operation":name}),
        persistence: None,
        cause: None,
    }))
}
fn change() -> AdapterChange {
    AdapterChange {
        kind: ChangeKind::AuthoredCommitted,
        graph: None,
        detail: None,
        graph_id: None,
        registry_generation: None,
        job: None,
    }
}
#[derive(Default)]
struct ScriptAdapter;
impl fixture::FixtureAdapter for ScriptAdapter {
    fn apply_shutdown_policy(
        &mut self,
        _: CommandId,
        _: ShutdownPolicy,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        Ok(AdapterDispatchReport {
            disposition: AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: json!(null),
            }),
            changes: vec![],
            shutdown_persistence: Some(ShutdownPersistence::NotSaved),
        })
    }
    fn dispatch(
        &mut self,
        id: CommandId,
        command: KernelCommand,
    ) -> Result<AdapterDispatchReport, DispatchFailure> {
        let graph = command
            .arguments
            .get("document_id")
            .map(|id| json!({ "document_id": id }));
        let disposition = if command.operation == "pending" {
            AdapterDisposition::Pending(WorkRequest {
                work_id: Uuid::new_v4(),
                command_id: id,
                kind: "held".into(),
                input: command.arguments,
                fence: None,
            })
        } else {
            AdapterDisposition::Complete(CommandOutcome::Succeeded {
                value: command.arguments,
            })
        };
        Ok(AdapterDispatchReport {
            disposition,
            changes: match command.operation.as_str() {
                "change" | "open" | "close" => {
                    let kind = match command.operation.as_str() {
                        "open" => ChangeKind::GraphOpened,
                        "close" => ChangeKind::GraphClosed,
                        _ => ChangeKind::AuthoredCommitted,
                    };
                    vec![AdapterChange {
                        kind,
                        detail: graph,
                        ..change()
                    }]
                }
                _ => vec![],
            },
            shutdown_persistence: None,
        })
    }
}
struct HoldExecutor;
impl WorkExecutor for HoldExecutor {
    fn start(&self, _: WorkRequest, _: Sender<WorkCompletion>) -> Result<(), ExecutorFailure> {
        Ok(())
    }
    fn cancel(&self, _: WorkId) -> Result<ExecutionCancel, ExecutorFailure> {
        Ok(ExecutionCancel::Requested)
    }
}
struct QuietLifecycle;
impl LifecycleParticipant for QuietLifecycle {
    fn request(
        &mut self,
        _: LifecycleRequest,
        _: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
    ) -> Result<(), LifecycleFailure> {
        Ok(())
    }
    fn join(self: Box<Self>) -> Result<(), LifecycleFailure> {
        Ok(())
    }
}
fn scripted(capacity: usize, subscription_capacity: usize) -> RuntimeOwner {
    scripted_with_bytes(capacity, subscription_capacity, DEFAULT_SUBSCRIPTION_BYTES)
}
fn scripted_with_bytes(
    capacity: usize,
    subscription_capacity: usize,
    subscription_bytes: usize,
) -> RuntimeOwner {
    RuntimeOwner::start(
        ScriptAdapter,
        Arc::new(HoldExecutor),
        Box::new(Lifecycle(Arc::new(AtomicUsize::new(0)))),
        RuntimeConfig {
            subscription_bytes,
            ..test_config(capacity, subscription_capacity)
        },
    )
}

struct CountingLifecycle {
    requests: Arc<Mutex<Vec<LifecycleRequest>>>,
    stops: Arc<AtomicUsize>,
}
impl LifecycleParticipant for CountingLifecycle {
    fn request(
        &mut self,
        request: LifecycleRequest,
        sender: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
    ) -> Result<(), LifecycleFailure> {
        if matches!(request, LifecycleRequest::Stop { .. }) {
            self.stops.fetch_add(1, Ordering::SeqCst);
        }
        let completion = match &request {
            LifecycleRequest::ResetActor => LifecycleCompletion::Reset(ActorResetReport {
                retired_generation: 0,
                active_generation: 1,
                settled: vec![],
                cancelled: vec![],
                uncertain: vec![],
            }),
            LifecycleRequest::Stop { .. } => LifecycleCompletion::Stopped(ParticipantStopped {
                retired_generation: 0,
                settled: vec![],
                cancelled: vec![],
                uncertain: vec![],
            }),
        };
        self.requests.lock().unwrap().push(request);
        sender.send(Ok(completion)).unwrap();
        Ok(())
    }
    fn join(self: Box<Self>) -> Result<(), LifecycleFailure> {
        Ok(())
    }
}
struct ManualExecutor {
    tx: crossbeam_channel::Sender<(WorkRequest, Sender<WorkCompletion>)>,
    fail_start: bool,
}
impl WorkExecutor for ManualExecutor {
    fn start(
        &self,
        work: WorkRequest,
        completion: Sender<WorkCompletion>,
    ) -> Result<(), ExecutorFailure> {
        if self.fail_start {
            return Err(ExecutorFailure {
                code: "executor_start_failed".into(),
                message: "executor refused to start".into(),
            });
        }
        let _ = self.tx.send((work, completion));
        Ok(())
    }
    fn cancel(&self, _: WorkId) -> Result<ExecutionCancel, ExecutorFailure> {
        Ok(ExecutionCancel::Requested)
    }
}

fn wait_subscriber_count(owner: &RuntimeOwner, expected: usize) {
    let start = std::time::Instant::now();
    while owner.test_subscriber_count() != expected {
        assert!(
            start.elapsed() < std::time::Duration::from_secs(2),
            "subscriber count did not reach {expected}"
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}
fn drain_subscription(sub: &mut Subscription) -> (Vec<Arc<ServiceChange>>, bool) {
    let mut changes = vec![];
    let mut closed = false;
    let start = std::time::Instant::now();
    while start.elapsed() < std::time::Duration::from_secs(2) {
        match sub.try_recv_now() {
            Some(Observation::Change(change)) => changes.push(change),
            Some(Observation::Closed { .. }) => {
                closed = true;
                break;
            }
            Some(Observation::Lagged { .. }) => {}
            None => {
                if closed {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(5));
                if start.elapsed() >= std::time::Duration::from_millis(400) && !changes.is_empty() {
                    break;
                }
            }
        }
    }
    (changes, closed)
}

fn test_config(command_capacity: usize, subscription_capacity: usize) -> RuntimeConfig {
    RuntimeConfig {
        command_capacity,
        subscription_capacity,
        subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
        terminal_tombstone_capacity: NonZeroUsize::new(2).unwrap(),
        control_poll_millis: 1,
        ring_events: DEFAULT_RING_EVENTS,
        ring_bytes: DEFAULT_RING_BYTES,
    }
}
