//! Bounded command admission and the host command worker pool.

use super::*;

struct InvocationCommand {
    proposal: Proposal,
    correlation: Option<Correlation>,
    delivery: DeliveryDirective,
    response: SyncSender<HostResult<ActionRecord>>,
    /// Admission belongs to the accepted command, not the client receiver.
    /// This permit moves from the queue to the in-flight worker record and is
    /// dropped only after that command reaches a terminal service outcome.
    permit: Permit,
}

/// The number of worker threads in a host service. The pool is a fixed nonzero
/// set owned by the service: one held provider can occupy at most one worker
/// while the rest keep independent work and controls moving. Provider-specific
/// serialization stays inside providers; there is no global dispatch lock.
pub const HOST_SERVICE_WORKERS: usize = 8;
const _: () = assert!(
    HOST_SERVICE_WORKERS >= 1 && HOST_SERVICE_WORKERS <= HOST_COMMAND_CAPACITY,
    "the host worker pool must be a fixed nonzero set within command capacity"
);

/// Admission permits for the host service.
/// HOST_COMMAND_CAPACITY bounds total accepted nonterminal commands, queued
/// plus active: `try_invoke` takes one permit without blocking and refuses
/// `command_capacity` when none remain, even after workers drain the queue.
/// The accepted command owns its permit until the service produces its terminal
/// outcome, whether or not any waiter remains. The one release comes before the
/// waiter gets the result, so a submit after that wait finds the capacity free.
#[derive(Debug)]
pub(super) struct PermitPool {
    pub(super) available: Mutex<usize>,
}

impl PermitPool {
    fn new() -> Self {
        Self {
            available: Mutex::new(HOST_COMMAND_CAPACITY),
        }
    }

    fn try_acquire(self: &Arc<Self>) -> Option<Permit> {
        let mut available = self
            .available
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if *available == 0 {
            None
        } else {
            *available -= 1;
            Some(Permit {
                pool: Arc::clone(self),
            })
        }
    }

    fn release(&self) {
        let mut available = self
            .available
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        *available = (*available + 1).min(HOST_COMMAND_CAPACITY);
    }
}

/// One held admission permit; released back to the pool exactly once when its
/// accepted command reaches a terminal service outcome.
#[derive(Debug)]
struct Permit {
    pool: Arc<PermitPool>,
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.pool.release();
    }
}

/// A client of a running host service. Clones share it. Dropping the last one
/// stops the service, and blocks until accepted commands have finished.
pub struct HostClient {
    pub(super) service: Arc<HostService>,
}

impl Clone for HostClient {
    fn clone(&self) -> Self {
        self.service.clients.fetch_add(1, Ordering::Relaxed);
        Self {
            service: Arc::clone(&self.service),
        }
    }
}

impl Drop for HostClient {
    fn drop(&mut self) {
        if self.service.clients.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.service.shutdown();
        }
    }
}

/// Service-owned state is deliberately separate from `HostClient`: the worker
/// and supervisor closures clone only the fields they need, never this `Arc`,
/// so last-client shutdown can join every owned thread without a cycle.
pub(super) struct HostService {
    sender: Mutex<Option<SyncSender<InvocationCommand>>>,
    executor: Arc<HostExecutor>,
    handle: HostHandle,
    pub(super) permits: Arc<PermitPool>,
    pub(super) shutting_down: Arc<AtomicBool>,
    clients: AtomicUsize,
    pub(super) worker_spawns: Arc<AtomicUsize>,
    pub(super) supervisor: Mutex<Option<thread::JoinHandle<()>>>,
}

impl HostService {
    fn shutdown(&self) {
        if self.shutting_down.swap(true, Ordering::AcqRel) {
            return;
        }
        debug_assert!(
            self.worker_spawns.load(Ordering::Relaxed) >= HOST_SERVICE_WORKERS,
            "a running service owns its fixed worker set"
        );
        // Closing the sole service-owned sender makes queue receive failure an
        // expected teardown signal. Workers drain already accepted commands
        // first, then exit; the supervisor joins them instead of replacing.
        self.sender.lock().expect("service sender mutex").take();
        if let Some(supervisor) = self
            .supervisor
            .lock()
            .expect("service supervisor mutex")
            .take()
        {
            let _ = supervisor.join();
        }
    }
}
/// An accepted command. Dropping it does not cancel the command.
#[derive(Debug)]
pub struct QueuedInvocation {
    receiver: Receiver<HostResult<ActionRecord>>,
}

impl QueuedInvocation {
    /// Blocks until the command finishes and returns its record. Refused
    /// `host_closed`, `worker_failed` or `worker_lost` if the service could not
    /// finish it.
    pub fn wait(self) -> HostResult<ActionRecord> {
        self.receiver
            .recv()
            .map_err(|_| HostError::new("host_closed", "executor stopped"))?
    }
}

impl HostClient {
    /// A handle to the workspace's controls.
    pub fn handle(&self) -> HostHandle {
        self.service.handle.clone()
    }
    /// The executor this service runs, for journal reads, recovery and
    /// reconciliation beside the pool.
    pub fn executor(&self) -> &HostExecutor {
        &self.service.executor
    }
    /// Queues a proposal without blocking. Refused `command_capacity` when
    /// [`HOST_COMMAND_CAPACITY`] commands are already queued or running.
    pub fn try_invoke(
        &self,
        proposal: Proposal,
        delivery: DeliveryDirective,
    ) -> HostResult<QueuedInvocation> {
        self.try_invoke_correlated(proposal, None, delivery)
    }
    /// `try_invoke`, recording the caller's correlation as
    /// [`HostExecutor::invoke_correlated`] does.
    pub fn try_invoke_correlated(
        &self,
        proposal: Proposal,
        correlation: Option<Correlation>,
        delivery: DeliveryDirective,
    ) -> HostResult<QueuedInvocation> {
        let sender = self
            .service
            .sender
            .lock()
            .expect("service sender mutex")
            .as_ref()
            .cloned()
            .ok_or_else(|| HostError::new("host_closed", "executor stopped"))?;
        let permit = self.service.permits.try_acquire().ok_or_else(|| {
            HostError::new(
                "command_capacity",
                format!(
                    "host command capacity {} reached (queued and active)",
                    HOST_COMMAND_CAPACITY
                ),
            )
        })?;
        let (response, receiver) = sync_channel(1);
        match sender.try_send(InvocationCommand {
            proposal,
            correlation,
            delivery,
            response,
            permit,
        }) {
            Ok(()) => Ok(QueuedInvocation { receiver }),
            Err(TrySendError::Full(_)) => Err(HostError::new(
                "command_capacity",
                format!(
                    "host command capacity {} reached (queued and active)",
                    HOST_COMMAND_CAPACITY
                ),
            )),
            Err(TrySendError::Disconnected(_)) => {
                Err(HostError::new("host_closed", "executor stopped"))
            }
        }
    }
}

/// In-flight waiter for one pool worker, so an unexpected worker loss still
/// resolves its accepted waiter honestly. The worker registers its response
/// sender before running the pipeline and clears it after; only the
/// supervisor touches an entry whose worker has exited.
struct InflightCommand {
    response: SyncSender<HostResult<ActionRecord>>,
    /// Kept with the accepted command until it finishes or its worker is
    /// lost. Whoever takes this record out of the map releases the permit
    /// once, just before it sends the result.
    permit: Permit,
}

type InflightMap = HashMap<usize, InflightCommand>;

struct WorkerSlot {
    death: Option<crossbeam_channel::Receiver<()>>,
    join: Option<thread::JoinHandle<()>>,
}

/// Test-only fault injection for the worker-loss supervisor path. Never set
/// outside tests; a panic here escapes the per-command catch and kills the
/// worker thread outright, which is exactly the unexpected loss the
/// supervisor must resolve honestly. Compiled out of non-test builds.
///
/// Armed with the run root of the one service under test: only that
/// service's worker takes the injected loss. With a bare flag, any concurrently
/// running test's worker could consume it instead.
#[cfg(test)]
pub(crate) static ABANDON_ACCEPTED_COMMAND: Mutex<Option<PathBuf>> = Mutex::new(None);
#[cfg(test)]
pub(crate) static ABANDON_TEST_LOCK: Mutex<()> = Mutex::new(());
#[cfg(test)]
pub(crate) static ABANDON_READY: Mutex<Option<SyncSender<()>>> = Mutex::new(None);
#[cfg(test)]
pub(crate) static ABANDON_RELEASE: Mutex<Option<Receiver<()>>> = Mutex::new(None);

/// Run one pool worker: pull commands in shared-queue (FIFO) order and run
/// the full `invoke` pipeline per command. The worker loop outlives any
/// single command failure: provider panics are terminalized inside the
/// pipeline, and anything outside provider execution resolves the waiter
/// with an explicit worker error here. The `_death` sender is held for the
/// thread's whole life so its disconnect proves worker exit to the
/// supervisor. Poisoned locks are recovered rather than observed: a poisoned
/// lock means a previous holder already resolved its waiter, so reusing the
/// lock keeps later work moving instead of cascading the failure.
fn spawn_service_worker(
    id: usize,
    queue: Arc<Mutex<Receiver<InvocationCommand>>>,
    executor: Arc<HostExecutor>,
    inflight: Arc<Mutex<InflightMap>>,
    worker_spawns: Arc<AtomicUsize>,
) -> WorkerSlot {
    let (death_tx, death_rx) = crossbeam_channel::bounded::<()>(0);
    worker_spawns.fetch_add(1, Ordering::Relaxed);
    let join = thread::Builder::new()
        .name(format!("cardo-agent-worker-{id}"))
        .spawn(move || {
            let _death = death_tx;
            loop {
                let command = match queue
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .recv()
                {
                    Ok(command) => command,
                    // Every client is gone: orderly teardown, not a loss.
                    Err(_) => break,
                };
                let InvocationCommand {
                    proposal,
                    correlation,
                    delivery,
                    response,
                    permit,
                } = command;
                inflight
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .insert(id, InflightCommand { response, permit });
                #[cfg(test)]
                if ABANDON_ACCEPTED_COMMAND
                    .lock()
                    .expect("abandon target mutex")
                    .take_if(|root| *root == executor.run_root())
                    .is_some()
                {
                    if let Some(ready) = ABANDON_READY
                        .lock()
                        .expect("abandon ready mutex")
                        .take()
                    {
                        let _ = ready.send(());
                    }
                    if let Some(release) = ABANDON_RELEASE
                        .lock()
                        .expect("abandon release mutex")
                        .take()
                    {
                        let _ = release.recv();
                    }
                    panic!("injected worker loss with an accepted waiter");
                }
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    executor.invoke_correlated(proposal, correlation, delivery)
                }))
                .unwrap_or_else(|_| {
                    Err(HostError::new(
                        "worker_failed",
                        "the host worker failed outside provider execution; durable state is unchanged",
                    ))
                });
                let completed = inflight
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .remove(&id);
                if let Some(completed) = completed {
                    let InflightCommand { response, permit } = completed;
                    // The command is finished, whether or not a receiver
                    // still waits. Its permit is released before the result
                    // is sent, so a caller that waits and then submits again
                    // finds the capacity free.
                    drop(permit);
                    let _ = response.send(result);
                }
            }
        })
        .expect("host service worker spawns");
    WorkerSlot {
        death: Some(death_rx),
        join: Some(join),
    }
}

fn supervise_workers(
    mut workers: Vec<WorkerSlot>,
    queue: Arc<Mutex<Receiver<InvocationCommand>>>,
    executor: Arc<HostExecutor>,
    inflight: Arc<Mutex<InflightMap>>,
    worker_spawns: Arc<AtomicUsize>,
    shutting_down: Arc<AtomicBool>,
) {
    loop {
        let id = {
            let active: Vec<_> = workers
                .iter()
                .enumerate()
                .filter_map(|(id, worker)| worker.death.as_ref().map(|death| (id, death)))
                .collect();
            if active.is_empty() {
                return;
            }
            let mut select = crossbeam_channel::Select::new();
            for (_, death) in &active {
                select.recv(death);
            }
            let selected = select.select();
            let (id, death) = active[selected.index()];
            assert!(
                selected.recv(death).is_err(),
                "worker death channel carries no messages"
            );
            id
        };
        let worker = &mut workers[id];
        let join = worker.join.take().expect("live worker join handle");
        worker.death.take();
        match join.join() {
            Ok(()) if shutting_down.load(Ordering::Acquire) => {
                // The last client deliberately closed the sole
                // sender. A clean worker exit after draining is
                // orderly teardown, never a replacement trigger.
            }
            outcome => {
                // A panic is loss even if shutdown began between
                // dequeue and join. A clean exit while live is
                // unreachable because the service still owns its
                // sender, but is treated equally honestly should
                // that invariant ever fail.
                let detail = if outcome.is_err() {
                    "the host worker panicked before completing its command"
                } else {
                    "the host worker exited while service admission remained live"
                };
                if let Some(lost) = inflight
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .remove(&id)
                {
                    let InflightCommand { response, permit } = lost;
                    // Released before the send, as for a finished command.
                    drop(permit);
                    let _ = response.try_send(Err(HostError::new("worker_lost", detail)));
                }
                if !shutting_down.load(Ordering::Acquire) {
                    *worker = spawn_service_worker(
                        id,
                        Arc::clone(&queue),
                        Arc::clone(&executor),
                        Arc::clone(&inflight),
                        Arc::clone(&worker_spawns),
                    );
                }
            }
        }
    }
}

/// Starts a host service: a fixed pool of [`HOST_SERVICE_WORKERS`] workers
/// pulls commands from one shared bounded queue in FIFO admission order and
/// runs the full `invoke` pipeline per command. No command creates a worker
/// thread. Admission is bounded by permits, not by queue drain speed:
/// [`HOST_COMMAND_CAPACITY`] covers queued plus active accepted commands, so a
/// held provider occupies at most one worker while other workers keep
/// independent dispatches and controls moving, and every durable transition
/// still passes through the journal mutex in append order with its per-action
/// version chain intact.
///
/// A service-owned supervisor joins every fixed worker. Unexpected live loss
/// resolves the affected accepted command honestly and replaces that slot;
/// orderly last-client shutdown closes admission, drains accepted work, then
/// joins without replacement.
pub fn start_host_service(executor: HostExecutor) -> HostClient {
    let handle = executor.handle();
    let shared = Arc::new(executor);
    let permits = Arc::new(PermitPool::new());
    let (sender, receiver) = sync_channel::<InvocationCommand>(HOST_COMMAND_CAPACITY);
    let queue = Arc::new(Mutex::new(receiver));
    let inflight = Arc::new(Mutex::new(HashMap::new()));
    let shutting_down = Arc::new(AtomicBool::new(false));
    let worker_spawns = Arc::new(AtomicUsize::new(0));
    let mut workers = Vec::with_capacity(HOST_SERVICE_WORKERS);
    for id in 0..HOST_SERVICE_WORKERS {
        workers.push(spawn_service_worker(
            id,
            Arc::clone(&queue),
            Arc::clone(&shared),
            Arc::clone(&inflight),
            Arc::clone(&worker_spawns),
        ));
    }
    let supervisor = thread::Builder::new()
        .name("cardo-agent-supervisor".into())
        .spawn({
            let queue = Arc::clone(&queue);
            let shared = Arc::clone(&shared);
            let inflight = Arc::clone(&inflight);
            let worker_spawns = Arc::clone(&worker_spawns);
            let shutting_down = Arc::clone(&shutting_down);
            move || {
                supervise_workers(
                    workers,
                    queue,
                    shared,
                    inflight,
                    worker_spawns,
                    shutting_down,
                );
            }
        })
        .expect("host service supervisor spawns");
    let service = Arc::new(HostService {
        sender: Mutex::new(Some(sender)),
        executor: shared,
        handle,
        permits,
        shutting_down,
        clients: AtomicUsize::new(1),
        worker_spawns,
        supervisor: Mutex::new(Some(supervisor)),
    });
    HostClient { service }
}
