//! Runtime handles, queued requests, and consuming a live subscription.

use super::*;

/// Receives the one final answer to an admitted request. Dropping it does not
/// cancel the request.
pub struct ReplyWaiter {
    pub(super) receiver: Receiver<CorrelatedReply>,
}
impl ReplyWaiter {
    pub(crate) fn into_receiver(self) -> Receiver<CorrelatedReply> {
        self.receiver
    }
    /// Waits for the answer. It is an error only if the owner ended without
    /// one.
    pub fn recv(self) -> Result<CorrelatedReply, crossbeam_channel::RecvError> {
        self.receiver.recv()
    }
}

/// A bounded change stream of the **live** class
/// (`cardo_store::SubscriptionClass::Live`, docs/cardo-subscriptions-v1.md
/// §7). Its loss rule: on overflow the owner drops the subscriber; the
/// queued changes still arrive, then exactly one `Lagged`, then the
/// subscription ends. Recover by subscribing again, which returns a
/// snapshot and cursor atomically. Nothing durable backs it: a consumer
/// that must see every event uses a cursored subscription
/// (`cardo_store::subscribe`) instead.
pub struct Subscription {
    initial: ServiceSnapshot,
    live: LiveSubscription,
}
impl Subscription {
    #[cfg(test)]
    pub(crate) fn try_recv_now(&mut self) -> Option<Observation> {
        let received = match self.receiver().try_recv() {
            Ok(queued) => Ok(queued),
            Err(crossbeam_channel::TryRecvError::Disconnected) => Err(crossbeam_channel::RecvError),
            Err(crossbeam_channel::TryRecvError::Empty) => return None,
        };
        self.complete_recv(received)
    }
    /// The snapshot taken when the subscription began.
    pub fn initial(&self) -> &ServiceSnapshot {
        &self.initial
    }
    /// The sequence number of the last change received, or of the latest
    /// snapshot before any.
    pub fn cursor(&self) -> ServiceSeq {
        self.live.cursor()
    }
    /// The bounded queue for a caller's crossbeam select.
    ///
    /// Pass every receive result (including disconnection) to
    /// [`Self::complete_recv`] to update the cursor and report the final lag.
    /// Borrow this receiver rather than cloning it: a clone can retain queued
    /// byte permits after the subscription is dropped, and competing readers
    /// split the stream. Do not retain received envelopes without completing
    /// them; their byte permits remain reserved until completion or drop.
    ///
    /// ```no_run
    /// # use cardo_runtime::service::{Subscription, Observation};
    /// # use crossbeam_channel::Receiver;
    /// # use std::time::Instant;
    /// fn wait(mut subscription: Subscription, wake: Receiver<()>, deadline: Instant) {
    ///     let deadline = crossbeam_channel::at(deadline);
    ///     loop {
    ///         let received = crossbeam_channel::select! {
    ///             recv(subscription.receiver()) -> received => received,
    ///             recv(wake) -> _ => break,
    ///             recv(deadline) -> _ => break,
    ///         };
    ///         match subscription.complete_recv(received) {
    ///             Some(Observation::Change(_change)) => { /* observe change */ }
    ///             Some(Observation::Lagged { .. }) => break, // subscribe again
    ///             Some(Observation::Closed { .. }) | None => break,
    ///         }
    ///     }
    /// }
    /// ```
    pub fn receiver(&self) -> &Receiver<QueuedObservation> {
        self.live.receiver()
    }
    /// Completes a receive from [`Self::receiver`]. Queued changes arrive
    /// before exactly one `Lagged`, or one `Closed` when the owner stopped;
    /// subsequent disconnections return `None`.
    pub fn complete_recv(
        &mut self,
        received: Result<QueuedObservation, crossbeam_channel::RecvError>,
    ) -> Option<Observation> {
        self.live
            .complete_recv_with_previous(received)
            .map(|(observation, _)| observation)
    }
    /// Waits for the next observation. `None` means the subscription has ended.
    pub fn recv(&mut self) -> Option<Observation> {
        let received = self.receiver().recv();
        self.complete_recv(received)
    }
    /// Like [`recv`](Self::recv), but waits at most `timeout`. `Disconnected`
    /// means the subscription has ended.
    pub fn recv_timeout(
        &mut self,
        timeout: std::time::Duration,
    ) -> Result<Observation, crossbeam_channel::RecvTimeoutError> {
        let received = match self.receiver().recv_timeout(timeout) {
            Ok(queued) => Ok(queued),
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
                Err(crossbeam_channel::RecvError)
            }
            Err(timeout) => return Err(timeout),
        };
        self.complete_recv(received)
            .ok_or(crossbeam_channel::RecvTimeoutError::Disconnected)
    }
    /// A plain snapshot of the current graphs and cursor. It does not
    /// re-arm a lagged subscription: that one has ended, and the caller
    /// subscribes again.
    pub fn resync(&mut self) -> Result<ServiceSnapshot, DispatchFailure> {
        let snapshot = self.live.client.snapshot()?;
        self.live.cursor = snapshot.cursor;
        Ok(snapshot)
    }
}

/// The live queue and its registration, shared by native and wire subscriptions.
pub(crate) struct LiveSubscription {
    cursor: ServiceSeq,
    receiver: Receiver<QueuedObservation>,
    end: EndSlot,
    end_reported: bool,
    client: KernelClient,
    _registration: SubscriptionRegistration,
}

impl LiveSubscription {
    pub(crate) fn cursor(&self) -> ServiceSeq {
        self.cursor
    }
    pub(crate) fn receiver(&self) -> &Receiver<QueuedObservation> {
        &self.receiver
    }
    pub(crate) fn complete_recv_with_previous(
        &mut self,
        received: Result<QueuedObservation, crossbeam_channel::RecvError>,
    ) -> Option<(Observation, Option<Arc<BTreeMap<String, Value>>>)> {
        let Ok(queued) = received else {
            return self.ended().map(|observation| (observation, None));
        };
        self.note(&queued.observation);
        Some((queued.observation, queued.previous))
    }
    /// The one `Lagged` or `Closed` a drained, ended subscription reports.
    fn ended(&mut self) -> Option<Observation> {
        let end = self.end.get()?;
        if std::mem::replace(&mut self.end_reported, true) {
            return None;
        }
        Some(end.clone())
    }
    fn note(&mut self, observation: &Observation) {
        if let Observation::Change(change) = observation {
            self.cursor = change.seq;
        }
    }
}
pub(crate) type ResumedEvents = Result<(Vec<RingLine>, LiveSubscription), (ServiceSeq, ServiceSeq)>;

/// A handle for sending requests to an owner from any thread. Clones share the
/// client id, so one may cancel another's command.
#[derive(Clone)]
pub struct KernelClient {
    pub(super) sender: Sender<OwnerMessage>,
    client_id: ClientId,
    role: ClientRole,
    pub(super) capacity: Arc<Capacity>,
    interrupt: Option<Arc<dyn Fn(CommandId) -> bool + Send + Sync>>,
    active_clients: Arc<Mutex<HashMap<CommandId, ClientId>>>,
    incarnation: u64,
}
impl KernelClient {
    /// This process's `host_incarnation` (`docs/cardo-wire-v3.md` §12): minted once at
    /// [`RuntimeOwner::start`], constant for the owner's life.
    pub fn host_incarnation(&self) -> u64 {
        self.incarnation
    }
    /// Sends a request and waits for the owner to admit it. The answer arrives
    /// later, on the receipt's [`reply`](SubmissionReceipt::reply).
    pub fn request(&self, mut request: Request) -> Result<SubmissionReceipt, AdmissionRefusal> {
        let permit = self.capacity.acquire().ok_or_else(|| {
            refusal(
                "command_capacity",
                "all command admission slots are occupied",
            )
        })?;
        if let Request::Cancel(cancel) = &mut request {
            let owns_target = self.role == ClientRole::Owner
                || self
                    .active_clients
                    .lock()
                    .expect("active clients lock")
                    .get(&cancel.target_command_id)
                    == Some(&self.client_id);
            cancel.preempted = owns_target
                && self
                    .interrupt
                    .as_ref()
                    .is_some_and(|interrupt| interrupt(cancel.target_command_id));
        }
        // A command sent without a cause from inside a cursored
        // subscription's `perform` gets that subscription's current ledger
        // row as its cause (`docs/cardo-wire-v3.md` §18).
        if let Request::Command(
            CommandRequest::Unguarded(command) | CommandRequest::Guarded { command, .. },
        ) = &mut request
            && command.cause.is_none()
        {
            command.cause = cardo_store::subscribe::current_cause();
        }
        let (response, received) = crossbeam_channel::bounded(1);
        match self.sender.try_send(OwnerMessage::Request {
            client: self.client_id,
            role: self.role,
            request,
            permit,
            response,
        }) {
            Ok(()) => received
                .recv()
                .map_err(|_| refusal("owner_unavailable", "runtime owner stopped"))?,
            // The refused message drops its admission slot here.
            Err(refused) => Err(queue_refusal(refused)),
        }
    }
    /// Asks to cancel a command. The cancel is itself a request with its own
    /// reply.
    pub fn cancel(
        &self,
        target_command_id: CommandId,
    ) -> Result<SubmissionReceipt, AdmissionRefusal> {
        self.request(Request::Cancel(CancelRequest::new(target_command_id)))
    }
    /// A live-class subscription: the snapshot, its cursor and a bounded
    /// change queue, taken atomically. It may lag and end; see
    /// [`Subscription`] for the loss rule.
    pub fn subscribe(&self) -> Result<Subscription, AdmissionRefusal> {
        let parts = self.subscribe_parts(SubscribeSnapshot::Full)?;
        self.native_subscription(parts)
    }
    pub(crate) fn subscribe_events(&self) -> Result<LiveSubscription, AdmissionRefusal> {
        let (_, live) = self.live_subscription(self.subscribe_parts(SubscribeSnapshot::None)?);
        Ok(live)
    }
    pub(crate) fn subscribe_query(
        &self,
        graph: String,
    ) -> Result<(GraphSnapshot, LiveSubscription), AdmissionRefusal> {
        let parts = self.subscribe_parts(SubscribeSnapshot::Query(graph))?;
        match self.live_subscription(parts) {
            (Initial::Graph(snapshot), live) => Ok((snapshot, live)),
            _ => Err(snapshot_omitted()),
        }
    }
    fn subscribe_parts(
        &self,
        snapshot: SubscribeSnapshot,
    ) -> Result<SubscribeParts, AdmissionRefusal> {
        let (response, received) = crossbeam_channel::bounded(1);
        self.sender
            .try_send(OwnerMessage::Subscribe { snapshot, response })
            .map_err(queue_refusal)?;
        received
            .recv()
            .map_err(|_| refusal("owner_unavailable", "runtime owner stopped"))?
    }
    /// Live class, like [`subscribe`](Self::subscribe): the ring is
    /// bounded, so a resume can answer `Lagged`, and the subscription it
    /// returns has [`Subscription`]'s loss rule.
    ///
    /// Resumes after `after` (`docs/cardo-wire-v3.md` §11): the ring's lines with a
    /// greater cursor plus a live subscription, or `Lagged` when the ring
    /// no longer holds every line after `after` (or `after` is ahead of
    /// the newest seq). With `graphs`, only the kernel lane and those
    /// graphs' lanes are consulted, so another graph's traffic cannot make
    /// it lag; the lines are the consulted lanes' and the caller still
    /// filters them by graph.
    pub fn resume(
        &self,
        after: ServiceSeq,
        graphs: Option<BTreeSet<String>>,
    ) -> Result<Resumed, AdmissionRefusal> {
        Ok(
            match self.resume_parts(after, graphs, SubscribeSnapshot::Full)? {
                Ok((lines, parts)) => Resumed::Replay {
                    lines,
                    subscription: self.native_subscription(parts)?,
                },
                Err((oldest, newest)) => Resumed::Lagged {
                    after,
                    oldest,
                    newest,
                },
            },
        )
    }
    pub(crate) fn resume_events(
        &self,
        after: ServiceSeq,
        graphs: Option<BTreeSet<String>>,
    ) -> Result<ResumedEvents, AdmissionRefusal> {
        Ok(self
            .resume_parts(after, graphs, SubscribeSnapshot::None)?
            .map(|(lines, parts)| {
                let (_, live) = self.live_subscription(parts);
                (lines, live)
            }))
    }
    fn resume_parts(
        &self,
        after: ServiceSeq,
        graphs: Option<BTreeSet<String>>,
        snapshot: SubscribeSnapshot,
    ) -> Result<ResumeParts, AdmissionRefusal> {
        let (response, received) = crossbeam_channel::bounded(1);
        self.sender
            .try_send(OwnerMessage::Resume {
                after,
                graphs,
                snapshot,
                response,
            })
            .map_err(queue_refusal)?;
        received
            .recv()
            .map_err(|_| refusal("owner_unavailable", "runtime owner stopped"))?
    }
    fn native_subscription(&self, parts: SubscribeParts) -> Result<Subscription, AdmissionRefusal> {
        match self.live_subscription(parts) {
            (Initial::Whole(initial), live) => Ok(Subscription { initial, live }),
            _ => Err(snapshot_omitted()),
        }
    }
    fn live_subscription(
        &self,
        (initial, cursor, receiver, end, registration): SubscribeParts,
    ) -> (Initial, LiveSubscription) {
        (
            initial,
            LiveSubscription {
                cursor,
                receiver,
                end,
                end_reported: false,
                client: self.clone(),
                _registration: registration,
            },
        )
    }
    /// The adapter's catalogue without admitting a command or emitting a
    /// settlement. `None` means the adapter supplies no catalogue, and the
    /// wire calls `registry.discover` instead.
    pub fn inspect_discovery(&self) -> Result<Option<serde_json::Value>, DispatchFailure> {
        let (response, received) = crossbeam_channel::bounded(1);
        self.sender
            .send(OwnerMessage::Discovery { response })
            .map_err(|_| dispatch_failure("owner_unavailable", "runtime owner stopped"))?;
        received
            .recv()
            .map_err(|_| dispatch_failure("owner_unavailable", "runtime owner stopped"))?
    }
    /// Sends [`RegistryPhase::Abort`] without waiting. It is not sent when the
    /// owner's input queue is full; [`RegistryUpdate::abandoned`] covers that.
    pub fn abort_registry(&self) {
        let (response, _) = crossbeam_channel::bounded(1);
        let _ = self.sender.try_send(OwnerMessage::RegistryPhase {
            phase: RegistryPhase::Abort,
            response,
        });
    }
    /// Runs one phase of a registry change on this owner. `Prepare` waits only
    /// until its deadline and then abandons the change; the other phases wait
    /// for the owner.
    pub fn registry_phase(&self, phase: RegistryPhase) -> Result<(), DispatchFailure> {
        let (response, reply) = crossbeam_channel::bounded(1);
        let deadline = if let RegistryPhase::Prepare(update) = &phase {
            Some((update.deadline, update.abandoned.clone()))
        } else {
            None
        };
        self.sender
            .send(OwnerMessage::RegistryPhase { phase, response })
            .map_err(|_| dispatch_failure("owner_unavailable", "owner stopped"))?;
        if let Some((deadline, abandoned)) = deadline {
            match reply.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(result) => result,
                Err(crossbeam_channel::RecvTimeoutError::Disconnected) => Err(dispatch_failure(
                    "owner_unavailable",
                    "owner stopped during preflight",
                )),
                Err(crossbeam_channel::RecvTimeoutError::Timeout) => {
                    abandoned.store(true, std::sync::atomic::Ordering::SeqCst);
                    Err(dispatch_failure(
                        "owner_timeout",
                        "owner registry preflight deadline elapsed",
                    ))
                }
            }
        } else {
            reply.recv().map_err(|_| {
                dispatch_failure("owner_unavailable", "owner stopped during activation")
            })?
        }
    }

    /// The adapter's current registry, read at this call's place in the owner's
    /// order. No command is admitted and nothing settles. `None` means the
    /// adapter has no registry.
    pub fn inspect_registry(
        &self,
    ) -> Result<Option<Arc<cardo_core::RegistrySnapshot>>, DispatchFailure> {
        let (response, received) = crossbeam_channel::bounded(1);
        self.sender
            .send(OwnerMessage::Registry { response })
            .map_err(|_| dispatch_failure("owner_unavailable", "runtime owner stopped"))?;
        received
            .recv()
            .map_err(|_| dispatch_failure("owner_unavailable", "runtime owner stopped"))?
    }
    /// Every graph, with no check that current results still hold.
    pub(crate) fn snapshot_unprepared(&self) -> Result<ServiceSnapshot, DispatchFailure> {
        self.read_snapshot(SnapshotRead::Unprepared)
    }
    /// One graph and the cursor it was read at. With `check`, the adapter
    /// first checks that the graph's current results still hold.
    pub(crate) fn graph_snapshot(
        &self,
        graph: &str,
        check: bool,
    ) -> Result<(GraphSnapshot, ServiceSeq), DispatchFailure> {
        let (response, received) = crossbeam_channel::bounded(1);
        self.sender
            .send(OwnerMessage::GraphSnapshot {
                graph: graph.into(),
                check,
                response,
            })
            .map_err(|_| dispatch_failure("owner_unavailable", "runtime owner stopped"))?;
        received
            .recv()
            .map_err(|_| dispatch_failure("owner_unavailable", "runtime owner stopped"))?
    }
    /// The state of every open graph and derived-work job, with the cursor it
    /// was read at. The adapter first checks that current results still hold.
    pub fn snapshot(&self) -> Result<ServiceSnapshot, DispatchFailure> {
        self.read_snapshot(SnapshotRead::Whole)
    }
    /// [`snapshot`](Self::snapshot) for a caller that ignores every graph's
    /// nodes. Whether they are left out is up to the adapter.
    pub(crate) fn snapshot_without_nodes(&self) -> Result<ServiceSnapshot, DispatchFailure> {
        self.read_snapshot(SnapshotRead::WithoutNodes)
    }
    fn read_snapshot(&self, observation: SnapshotRead) -> Result<ServiceSnapshot, DispatchFailure> {
        let (response, received) = crossbeam_channel::bounded(1);
        self.sender
            .send(OwnerMessage::Snapshot {
                response,
                observation,
            })
            .map_err(|_| dispatch_failure("owner_unavailable", "runtime owner stopped"))?;
        received
            .recv()
            .map_err(|_| dispatch_failure("owner_unavailable", "runtime owner stopped"))?
    }
}

fn snapshot_omitted() -> AdmissionRefusal {
    refusal(
        "internal_error",
        "runtime owner omitted subscription snapshot",
    )
}

/// A `host_incarnation` that differs from every earlier process of the
/// same kernel (`docs/cardo-wire-v3.md` §12): wall-clock microseconds at start, below
/// 2^53 so a client reading JSON numbers as doubles holds it exactly.
fn mint_incarnation() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(1, |since| since.as_micros() as u64)
}

/// An owner thread and the right to stop it.
pub struct RuntimeOwner {
    client: KernelClient,
    join: Mutex<Option<JoinHandle<Result<ShutdownReport, OwnerFailure>>>>,
}
impl RuntimeOwner {
    /// Starts an owner thread that keeps idempotency keys in memory only.
    pub fn start<A: DispatchAdapter>(
        adapter: A,
        executor: Arc<dyn WorkExecutor>,
        lifecycle: Box<dyn LifecycleParticipant>,
        config: RuntimeConfig,
    ) -> Self {
        Self::start_with_keys(adapter, executor, lifecycle, config, Keys::default())
    }
    /// Starts an owner thread that uses `keys`, such as a key table shared by
    /// every owner of a kernel.
    pub fn start_with_keys<A: DispatchAdapter>(
        mut adapter: A,
        executor: Arc<dyn WorkExecutor>,
        lifecycle: Box<dyn LifecycleParticipant>,
        config: RuntimeConfig,
        keys: Keys,
    ) -> Self {
        adapter.configure(&config);
        let interrupt = adapter.interrupt_handle();
        let active_clients = Arc::new(Mutex::new(HashMap::new()));
        let capacity = Arc::new(Capacity::new(config.command_capacity));
        let (sender, receiver) = crossbeam_channel::bounded(config.command_capacity.max(1));
        let incarnation = mint_incarnation();
        let owner_client = KernelClient {
            sender: sender.clone(),
            client_id: Uuid::new_v4(),
            role: ClientRole::Owner,
            capacity: capacity.clone(),
            interrupt: interrupt.clone(),
            active_clients: active_clients.clone(),
            incarnation,
        };
        let join = thread::Builder::new()
            .name("cardo-owner".into())
            .spawn(move || {
                fatal_on_panic("the runtime owner", || {
                    let mut owner = OwnerLoop::new(
                        adapter,
                        executor,
                        lifecycle,
                        config,
                        receiver,
                        active_clients,
                        incarnation,
                    );
                    owner.keys = keys;
                    owner.run()
                })
            })
            .expect("spawn the runtime owner thread");
        Self {
            client: owner_client,
            join: Mutex::new(Some(join)),
        }
    }
    /// A new client with its own id and this role.
    pub fn client(&self, role: ClientRole) -> KernelClient {
        KernelClient {
            sender: self.client.sender.clone(),
            client_id: Uuid::new_v4(),
            role,
            capacity: self.client.capacity.clone(),
            interrupt: self.client.interrupt.clone(),
            active_clients: self.client.active_clients.clone(),
            incarnation: self.client.incarnation,
        }
    }
    /// Asks the lifecycle participant to replace its resident work.
    pub fn request_actor_reset(&self) -> Result<SubmissionReceipt, AdmissionRefusal> {
        self.client.request(Request::ActorReset)
    }
    /// Asks the owner to stop. Call [`join`](Self::join) to wait for its
    /// thread.
    pub fn request_shutdown(
        &self,
        request: ShutdownRequest,
    ) -> Result<SubmissionReceipt, AdmissionRefusal> {
        self.client.request(Request::Shutdown(request))
    }
    /// The ids of the ring's graph lanes, sorted (`docs/cardo-wire-v3.md` §11).
    #[cfg(test)]
    pub(crate) fn test_lanes(&self) -> Vec<String> {
        let (tx, rx) = crossbeam_channel::bounded(1);
        let _ = self
            .client
            .sender
            .send(OwnerMessage::TestLanes { response: tx });
        rx.recv().unwrap_or_default()
    }
    #[cfg(test)]
    pub(crate) fn test_subscriber_count(&self) -> usize {
        let (tx, rx) = crossbeam_channel::bounded(1);
        let _ = self
            .client
            .sender
            .send(OwnerMessage::TestSubscriberCount { response: tx });
        rx.recv().unwrap_or(usize::MAX)
    }
    /// Waits for the owner thread to end and returns its report. If the owner
    /// still admits requests, it is first shut down with
    /// [`ShutdownPolicy::Discard`].
    pub fn join(self) -> Result<ShutdownReport, OwnerFailure> {
        let RuntimeOwner { client, join } = self;
        if let Some(handle) = join.into_inner().map_err(|_| OwnerFailure {
            message: "join ownership poisoned".into(),
        })? {
            // Deliberate shutdown terminalizes before joining; a dropped
            // caller never becomes an owner-loss shortcut. The admission
            // wait below is bounded by thread completion: a Discard that
            // queues behind an already-exiting owner is answered by the
            // exit drain when it wins the race, and once the thread is
            // observably finished any still unanswered admission is
            // orphaned for good, so stop waiting and join the report
            // instead of parking the admission ack forever.
            if let Some(permit) = client.capacity.acquire() {
                let (response, received) = crossbeam_channel::bounded(1);
                if client
                    .sender
                    .try_send(OwnerMessage::Request {
                        client: client.client_id,
                        role: client.role,
                        request: Request::Shutdown(ShutdownRequest {
                            policy: ShutdownPolicy::Discard,
                        }),
                        permit,
                        response,
                    })
                    .is_ok()
                {
                    loop {
                        match received.recv_timeout(Duration::from_millis(5)) {
                            Ok(Ok(receipt)) => {
                                let _ = receipt.reply.recv();
                                break;
                            }
                            Ok(Err(_)) | Err(crossbeam_channel::RecvTimeoutError::Disconnected) => {
                                break;
                            }
                            Err(crossbeam_channel::RecvTimeoutError::Timeout) => {
                                if handle.is_finished() {
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            handle.join().map_err(|_| OwnerFailure {
                message: "runtime owner panicked".into(),
            })?
        } else {
            Err(OwnerFailure {
                message: "runtime owner already joined".into(),
            })
        }
    }
}
