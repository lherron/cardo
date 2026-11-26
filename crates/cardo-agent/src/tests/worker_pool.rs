use super::*;

struct BlockingProvider {
    calls: Arc<AtomicUsize>,
    entered: Mutex<Option<std::sync::mpsc::SyncSender<()>>>,
    release: Arc<(Mutex<bool>, Condvar)>,
}

impl CapabilityProvider for BlockingProvider {
    fn execute(&self, request: BoundRequest) -> HostResult<ProviderOutcome> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if let Some(entered) = self.entered.lock().unwrap().take() {
            entered.send(()).unwrap();
        }
        let (lock, condition) = &*self.release;
        let mut released = lock.lock().unwrap();
        while !*released {
            released = condition.wait(released).unwrap();
        }
        Ok(ProviderOutcome {
            value: json!({"name":request.final_input["name"]}),
            receipt: None,
            effect_observed: false,
        })
    }
    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: true,
            cleanup_proven: false,
        })
    }
    fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        Ok(Reconciliation {
            disposition: "uncertain_no_receipt".into(),
            evidence: None,
        })
    }
}

#[test]
fn bounded_pool_keeps_controls_responsive_and_permits_recycle() {
    let path = root("stalled");
    let descriptor = descriptor();
    let calls = Arc::new(AtomicUsize::new(0));
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let executor = HostExecutor::open(
        &path,
        test_configuration(descriptor.provider.clone()),
        Arc::new(Catalog { descriptor }),
        Arc::new(PassingAdmission),
        Box::new(BlockingProvider {
            calls: calls.clone(),
            entered: Mutex::new(Some(entered_tx)),
            release: release.clone(),
        }),
        Arc::new(Projector),
    )
    .unwrap();
    let client = start_host_service(executor);
    // Astra R5 ruling: HOST_COMMAND_CAPACITY bounds queued plus active
    // accepted commands. Fill it exactly: 1 active plus K-1 queued.
    let first = client
        .try_invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    entered_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    let queued: Vec<_> = (0..HOST_COMMAND_CAPACITY - 1)
        .map(|_| {
            client
                .try_invoke(proposal(), DeliveryDirective::Deliver)
                .unwrap()
        })
        .collect();
    // At most W executions are ever held in the provider: workers start
    // asynchronously, so wait for the full pool with a bound, prove no more
    // arrive, and only then assert the cap.
    let deadline = Instant::now() + Duration::from_secs(10);
    while calls.load(Ordering::Relaxed) != HOST_SERVICE_WORKERS {
        assert!(
            Instant::now() < deadline,
            "only {} of {} workers reached the stalled provider",
            calls.load(Ordering::Relaxed),
            HOST_SERVICE_WORKERS
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(
        calls.load(Ordering::Relaxed),
        HOST_SERVICE_WORKERS,
        "a held provider occupies at most one worker each, never the pool"
    );
    // K+1 refuses synchronously with command_capacity even though workers
    // drained the queue long ago: the bound is permits, not queue depth.
    assert_eq!(
        client
            .try_invoke(proposal(), DeliveryDirective::Deliver)
            .unwrap_err()
            .code,
        "command_capacity"
    );
    // Control stays responsive while the pool is parked in the provider:
    // journal reads and stop land in well under a second each.
    let handle = client.handle();
    for _ in 0..20 {
        let started = Instant::now();
        handle.inspect_pending().unwrap();
        handle.stop().unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
    }
    assert_eq!(handle.accepted_control_count(), 40);
    // Releasing the provider lets parked dispatches terminalize. Capacity is
    // released by service terminalization, not by waiting for those results.
    let (lock, condition) = &*release;
    *lock.lock().unwrap() = true;
    condition.notify_all();
    assert_eq!(first.wait().unwrap().status, ActionStatus::Delivered);
    let recycled = client
        .try_invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    for receipt in queued {
        assert_eq!(receipt.wait().unwrap().status, ActionStatus::Delivered);
    }
    assert_eq!(recycled.wait().unwrap().status, ActionStatus::Delivered);
    fs::remove_dir_all(path).unwrap();
}

/// A held provider with a counted release gate.  Each released provider call
/// consumes one budget unit, which lets the disconnect proof terminalize
/// precisely one accepted command before admitting its replacement.
struct CountedBlockingProvider {
    calls: Arc<AtomicUsize>,
    completed: Arc<AtomicUsize>,
    entered: Mutex<Option<std::sync::mpsc::SyncSender<()>>>,
    budget: Arc<(Mutex<usize>, Condvar)>,
}

impl CapabilityProvider for CountedBlockingProvider {
    fn execute(&self, request: BoundRequest) -> HostResult<ProviderOutcome> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if let Some(entered) = self.entered.lock().unwrap().take() {
            entered.send(()).unwrap();
        }
        let (budget, wake) = &*self.budget;
        let mut available = budget.lock().unwrap();
        while *available == 0 {
            available = wake.wait(available).unwrap();
        }
        *available -= 1;
        drop(available);
        self.completed.fetch_add(1, Ordering::Relaxed);
        Ok(ProviderOutcome {
            value: json!({"name":request.final_input["name"]}),
            receipt: None,
            effect_observed: false,
        })
    }

    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: true,
            cleanup_proven: false,
        })
    }

    fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        Ok(Reconciliation {
            disposition: "uncertain_no_receipt".into(),
            evidence: None,
        })
    }
}

fn wait_for_count(counter: &AtomicUsize, expected: usize, label: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while counter.load(Ordering::Relaxed) != expected {
        assert!(
            Instant::now() < deadline,
            "{label}: expected {expected}, got {}",
            counter.load(Ordering::Relaxed)
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn dropping_waiters_keeps_accepted_commands_at_capacity_until_terminal() {
    let path = root("disconnect-capacity");
    let descriptor = descriptor();
    let calls = Arc::new(AtomicUsize::new(0));
    let completed = Arc::new(AtomicUsize::new(0));
    let budget = Arc::new((Mutex::new(0), Condvar::new()));
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let executor = HostExecutor::open(
        &path,
        test_configuration(descriptor.provider.clone()),
        Arc::new(Catalog { descriptor }),
        Arc::new(PassingAdmission),
        Box::new(CountedBlockingProvider {
            calls: calls.clone(),
            completed: completed.clone(),
            entered: Mutex::new(Some(entered_tx)),
            budget: budget.clone(),
        }),
        Arc::new(Projector),
    )
    .unwrap();
    let client = start_host_service(executor);

    // Fill K accepted nonterminal commands (the fixed pool holds W and the
    // rest remain FIFO-queued), then disconnect every subscriber.
    let first = client
        .try_invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    entered_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    let rest: Vec<_> = (0..HOST_COMMAND_CAPACITY - 1)
        .map(|_| {
            client
                .try_invoke(proposal(), DeliveryDirective::Deliver)
                .unwrap()
        })
        .collect();
    wait_for_count(
        &calls,
        HOST_SERVICE_WORKERS,
        "the fixed worker pool holds at most W disconnected commands",
    );
    drop(first);
    drop(rest);

    assert_eq!(
        client
            .try_invoke(proposal(), DeliveryDirective::Deliver)
            .unwrap_err()
            .code,
        "command_capacity",
        "waiter disconnect must not return a command-owned permit"
    );

    // Terminalize exactly one accepted command. Its service-owned permit
    // releases once even though there is no waiter, so exactly one new
    // admission succeeds and the next still refuses at K.
    let (available, wake) = &*budget;
    *available.lock().unwrap() = 1;
    wake.notify_one();
    let deadline = Instant::now() + Duration::from_secs(10);
    let replacement = loop {
        match client.try_invoke(proposal(), DeliveryDirective::Deliver) {
            Ok(invocation) => break invocation,
            Err(error) if error.code == "command_capacity" && Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(error) => panic!("one terminal command must free one admission: {error:?}"),
        }
    };
    assert_eq!(
        completed.load(Ordering::Relaxed),
        1,
        "the replacement must follow exactly one terminal command"
    );
    assert_eq!(
        client
            .try_invoke(proposal(), DeliveryDirective::Deliver)
            .unwrap_err()
            .code,
        "command_capacity"
    );
    drop(replacement);

    // Let every remaining accepted command terminalize before cleanup; no
    // receiver is required for either execution or permit release.
    *available.lock().unwrap() = HOST_COMMAND_CAPACITY;
    wake.notify_all();
    wait_for_count(
        &completed,
        HOST_COMMAND_CAPACITY + 1,
        "all disconnected commands terminalize",
    );
    let handle = client.handle();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !handle.inspect_pending().unwrap().is_empty() {
        assert!(
            Instant::now() < deadline,
            "all disconnected commands must reach terminal journal outcomes"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(client);
    std::thread::sleep(Duration::from_millis(50));
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn last_client_shutdown_joins_workers_without_replacement() {
    let path = root("orderly-shutdown");
    let descriptor = descriptor();
    let calls = Arc::new(AtomicUsize::new(0));
    let completed = Arc::new(AtomicUsize::new(0));
    let budget = Arc::new((Mutex::new(0), Condvar::new()));
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let host = HostExecutor::open(
        &path,
        test_configuration(descriptor.provider.clone()),
        Arc::new(Catalog { descriptor }),
        Arc::new(PassingAdmission),
        Box::new(CountedBlockingProvider {
            calls: calls.clone(),
            completed: completed.clone(),
            entered: Mutex::new(Some(entered_tx)),
            budget: budget.clone(),
        }),
        Arc::new(Projector),
    )
    .unwrap();
    let client = start_host_service(host);
    let service = Arc::clone(&client.service);
    assert_eq!(
        service.worker_spawns.load(Ordering::Relaxed),
        HOST_SERVICE_WORKERS
    );
    // Hold W running commands and one FIFO-queued accepted command. Shutdown
    // must drain the queued command rather than only joining already-idle
    // workers.
    let accepted: Vec<_> = (0..HOST_SERVICE_WORKERS + 1)
        .map(|_| {
            client
                .try_invoke(proposal(), DeliveryDirective::Deliver)
                .unwrap()
        })
        .collect();
    entered_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    wait_for_count(
        &calls,
        HOST_SERVICE_WORKERS,
        "the extra accepted command remains FIFO-queued before shutdown",
    );

    // Last-client drop closes the service sender and blocks until drain/join.
    // Release after shutdown starts, proving accepted queued work terminalizes
    // before the service-owned supervisor can return.
    let (shutdown_done_tx, shutdown_done_rx) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        drop(client);
        let _ = shutdown_done_tx.send(());
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    while !service.shutting_down.load(Ordering::Acquire) {
        assert!(Instant::now() < deadline, "last-client shutdown must start");
        std::thread::sleep(Duration::from_millis(5));
    }
    let (available, wake) = &*budget;
    *available.lock().unwrap() = HOST_SERVICE_WORKERS + 1;
    wake.notify_all();
    shutdown_done_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("shutdown must drain and join");
    for invocation in accepted {
        assert_eq!(invocation.wait().unwrap().status, ActionStatus::Delivered);
    }
    assert_eq!(
        completed.load(Ordering::Relaxed),
        HOST_SERVICE_WORKERS + 1,
        "every accepted running and queued command terminalizes before join"
    );
    assert!(service.shutting_down.load(Ordering::Acquire));
    assert!(
        service.supervisor.lock().unwrap().is_none(),
        "last-client shutdown joins the supervisor"
    );
    assert_eq!(
        service.worker_spawns.load(Ordering::Relaxed),
        HOST_SERVICE_WORKERS,
        "orderly close never replaces a normal receiver-close worker"
    );
    fs::remove_dir_all(path).unwrap();
}

/// A provider that stalls one named action while letting all others through,
/// so a test can hold exactly one worker and prove the rest of the pool and
/// the controls stay live.
struct SelectiveStallProvider {
    calls: Arc<AtomicUsize>,
    entered: Mutex<Option<std::sync::mpsc::SyncSender<()>>>,
    release: Arc<(Mutex<bool>, Condvar)>,
}

impl CapabilityProvider for SelectiveStallProvider {
    fn execute(&self, request: BoundRequest) -> HostResult<ProviderOutcome> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if request.final_input.get("name").and_then(Value::as_str) == Some("stall") {
            if let Some(entered) = self.entered.lock().unwrap().take() {
                entered.send(()).unwrap();
            }
            let (lock, condition) = &*self.release;
            let mut released = lock.lock().unwrap();
            while !*released {
                released = condition.wait(released).unwrap();
            }
        }
        Ok(ProviderOutcome {
            value: json!({"name":request.final_input["name"]}),
            receipt: None,
            effect_observed: true,
        })
    }
    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: true,
            cleanup_proven: false,
        })
    }
    fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        Ok(Reconciliation {
            disposition: "uncertain_no_receipt".into(),
            evidence: None,
        })
    }
}

#[test]
fn independent_work_completes_while_one_dispatch_is_held() {
    let path = root("one-hold");
    let descriptor = descriptor();
    let calls = Arc::new(AtomicUsize::new(0));
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let executor = HostExecutor::open(
        &path,
        test_configuration(descriptor.provider.clone()),
        Arc::new(Catalog { descriptor }),
        Arc::new(PassingAdmission),
        Box::new(SelectiveStallProvider {
            calls: calls.clone(),
            entered: Mutex::new(Some(entered_tx)),
            release: release.clone(),
        }),
        Arc::new(Projector),
    )
    .unwrap();
    let client = start_host_service(executor);
    // Hold exactly one worker inside the provider.
    let mut stalled = proposal();
    stalled.input = json!({"name":"stall"});
    let held = client
        .try_invoke(stalled, DeliveryDirective::Deliver)
        .unwrap();
    entered_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    // Independent work on another worker completes while that one is held,
    // and repeated inspect/stop stay responsive throughout.
    let fast = client
        .try_invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    assert_eq!(fast.wait().unwrap().status, ActionStatus::Delivered);
    let handle = client.handle();
    for _ in 0..20 {
        let started = Instant::now();
        handle.inspect_pending().unwrap();
        handle.stop().unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
    }
    assert_eq!(handle.accepted_control_count(), 40);
    let (lock, condition) = &*release;
    *lock.lock().unwrap() = true;
    condition.notify_all();
    assert_eq!(held.wait().unwrap().status, ActionStatus::Delivered);
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    fs::remove_dir_all(path).unwrap();
}

/// A provider that panics a bounded number of times before succeeding, so
/// the panic-terminalization path is exercisable without killing a worker.
struct PanickingProvider {
    calls: Arc<AtomicUsize>,
    panics_remaining: AtomicUsize,
}

impl CapabilityProvider for PanickingProvider {
    fn execute(&self, request: BoundRequest) -> HostResult<ProviderOutcome> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if self.panics_remaining.fetch_sub(1, Ordering::Relaxed) > 0 {
            panic!("injected provider panic for terminalization proof");
        }
        Ok(ProviderOutcome {
            value: json!({"name":request.final_input["name"]}),
            receipt: None,
            effect_observed: true,
        })
    }
    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: true,
            cleanup_proven: false,
        })
    }
    fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        Ok(Reconciliation {
            disposition: "uncertain_no_receipt".into(),
            evidence: None,
        })
    }
}

fn panicking_executor(
    path: &std::path::Path,
    calls: Arc<AtomicUsize>,
    panics: usize,
) -> HostExecutor {
    let descriptor = descriptor();
    HostExecutor::open(
        path,
        test_configuration(descriptor.provider.clone()),
        Arc::new(Catalog { descriptor }),
        Arc::new(PassingAdmission),
        Box::new(PanickingProvider {
            calls,
            panics_remaining: AtomicUsize::new(panics),
        }),
        Arc::new(Projector),
    )
    .unwrap()
}

#[test]
fn provider_panic_terminalizes_uncertain_and_stays_reconcilable() {
    let path = root("panic-terminal");
    let calls = Arc::new(AtomicUsize::new(0));
    let host = panicking_executor(&path, calls, 1);
    // The waiter completes with the terminal record, never an error: after
    // durable Running the action is live OutcomeUncertain, with no outcome
    // claimed and no Failed invented when an effect may have occurred.
    let record = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    assert_eq!(record.status, ActionStatus::OutcomeUncertain);
    assert!(record.provider_outcome.is_none());
    let history = host.ledger_history(&record.action_id).unwrap();
    let tail: Vec<ActionStatus> = history.iter().map(|record| record.status).collect();
    assert!(tail.len() >= 2, "history must show the run: {tail:?}");
    assert_eq!(
        tail[tail.len() - 2..],
        [ActionStatus::Running, ActionStatus::OutcomeUncertain]
    );
    // Reconciliation remains possible: the provider answer is recorded and
    // the action stays honestly uncertain rather than refused.
    let reconciled = host.reconcile_uncertain(&record.action_id).unwrap();
    assert_eq!(reconciled.status, ActionStatus::OutcomeUncertain);
    assert!(reconciled.reconciliation.is_some());
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn panicking_service_worker_survives_and_later_work_succeeds() {
    let path = root("panic-service");
    let calls = Arc::new(AtomicUsize::new(0));
    let client = start_host_service(panicking_executor(&path, calls.clone(), 1));
    // The waiter completes with the terminal uncertain record even though
    // the provider blew up mid-action...
    let panicked = client
        .try_invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    assert_eq!(
        panicked.wait().unwrap().status,
        ActionStatus::OutcomeUncertain
    );
    // ...and the same pool serves later work: the panic killed no worker.
    let recovered = client
        .try_invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    assert_eq!(recovered.wait().unwrap().status, ActionStatus::Delivered);
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn lost_worker_resolves_waiter_honestly_and_pool_recovers() {
    use super::{ABANDON_ACCEPTED_COMMAND, ABANDON_TEST_LOCK};
    let _serial = ABANDON_TEST_LOCK.lock().unwrap();
    let path = root("worker-loss");
    let calls = Arc::new(AtomicUsize::new(0));
    let executor = panicking_executor(&path, calls.clone(), 0);
    let target = executor.run_root();
    let client = start_host_service(executor);
    // Kill exactly one worker while it holds an accepted command. Only the
    // pulling worker can trip the hook; every other worker stays parked in
    // recv, so the loss is deterministic.
    *ABANDON_ACCEPTED_COMMAND.lock().unwrap() = Some(target);
    let doomed = client
        .try_invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    // The waiter resolves with an honest terminal loss error instead of
    // hanging; the watchdog keeps a broken supervisor from hanging the test.
    let (done, settled) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let _ = done.send(doomed.wait());
    });
    let outcome = settled
        .recv_timeout(Duration::from_secs(10))
        .expect("lost worker waiter must resolve");
    assert_eq!(outcome.unwrap_err().code, "worker_lost");
    wait_for_count(
        &client.service.worker_spawns,
        HOST_SERVICE_WORKERS + 1,
        "a live worker loss replaces exactly its fixed-pool slot",
    );
    // The supervisor replaced the lost worker: later work succeeds on a
    // whole pool, and the lost command's permit was freed at its honest
    // worker-loss terminal service outcome rather than by waiter receipt.
    let recovered = client
        .try_invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    assert_eq!(recovered.wait().unwrap().status, ActionStatus::Delivered);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn worker_loss_during_last_client_shutdown_still_resolves_honestly() {
    use super::{ABANDON_ACCEPTED_COMMAND, ABANDON_READY, ABANDON_RELEASE, ABANDON_TEST_LOCK};
    let _serial = ABANDON_TEST_LOCK.lock().unwrap();
    let path = root("worker-loss-shutdown-race");
    let calls = Arc::new(AtomicUsize::new(0));
    let executor = panicking_executor(&path, calls, 0);
    let target = executor.run_root();
    let client = start_host_service(executor);
    let service = Arc::clone(&client.service);
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
    *ABANDON_READY.lock().unwrap() = Some(ready_tx);
    *ABANDON_RELEASE.lock().unwrap() = Some(release_rx);
    *ABANDON_ACCEPTED_COMMAND.lock().unwrap() = Some(target);
    let doomed = client
        .try_invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    // The worker has registered the accepted command but is paused before its
    // injected panic. Keep the receiver alive while last-client shutdown
    // starts, then trigger the loss at that exact race boundary.
    ready_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let (shutdown_done_tx, shutdown_done_rx) = std::sync::mpsc::sync_channel(1);
    std::thread::spawn(move || {
        drop(client);
        let _ = shutdown_done_tx.send(());
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    while !service.shutting_down.load(Ordering::Acquire) {
        assert!(Instant::now() < deadline, "last-client shutdown must start");
        std::thread::sleep(Duration::from_millis(5));
    }
    release_tx.send(()).unwrap();
    assert_eq!(
        doomed.wait().unwrap_err().code,
        "worker_lost",
        "panic during shutdown must still resolve the registered command"
    );
    shutdown_done_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("shutdown must join after resolving loss");
    assert!(service.supervisor.lock().unwrap().is_none());
    assert_eq!(
        service.worker_spawns.load(Ordering::Relaxed),
        HOST_SERVICE_WORKERS,
        "shutdown never replaces a worker lost after admission closed"
    );
    assert_eq!(
        *service.permits.available.lock().unwrap(),
        HOST_COMMAND_CAPACITY,
        "worker-loss resolution releases the command permit exactly once"
    );
    fs::remove_dir_all(path).unwrap();
}
