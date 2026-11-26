use super::tests::{
    Catalog, Policy, Projector, ReceiptLookup, Rule, descriptor, proposal, workspace_root,
};
use super::*;
use crate::{DeliveryDirective, HostConfiguration, HostControl, HostExecutor, SqliteActionStore};
use cardo_agent_contracts::HostEvent;
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{SyncSender, sync_channel};

/// A provider that parks inside `execute` until released, so a test can
/// observe the slot while an ordinary dispatch is genuinely in flight.
struct StallingProvider {
    entered: Mutex<Option<SyncSender<()>>>,
    release: Arc<(Mutex<bool>, Condvar)>,
    calls: Arc<AtomicUsize>,
}

impl CapabilityProvider for StallingProvider {
    fn execute(&self, request: BoundRequest) -> HostResult<ProviderOutcome> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if let Some(entered) = self.entered.lock().expect("entered").take() {
            entered.send(()).expect("entered signal");
        }
        let (lock, condition) = &*self.release;
        let mut released = lock.lock().expect("release");
        while !*released {
            released = condition.wait(released).expect("release wait");
        }
        Ok(ProviderOutcome {
            value: json!({"name": request.final_input["name"]}),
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
    fn reconcile(&self, _: &ActionId, _: Option<serde_json::Value>) -> HostResult<Reconciliation> {
        Ok(Reconciliation {
            disposition: "uncertain_no_receipt".into(),
            evidence: None,
        })
    }
}

struct Pair {
    executor: HostExecutor,
    configured: DelegatedExecutionHost,
    root: PathBuf,
    release: Arc<(Mutex<bool>, Condvar)>,
    calls: Arc<AtomicUsize>,
}

fn pair(label: &str, rule: Rule) -> (Pair, std::sync::mpsc::Receiver<()>) {
    pair_with_turn(label, rule, Some(TurnId::parse("turn:test").unwrap()))
}

/// `seed_turn` is the turn the workspace starts with. Tests that submit a
/// turn through the executor pass `None`, because `submit_turn` promotes a
/// turn to current only when the queue is empty.
fn pair_with_turn(
    label: &str,
    rule: Rule,
    seed_turn: Option<TurnId>,
) -> (Pair, std::sync::mpsc::Receiver<()>) {
    let root = workspace_root(label);
    let descriptor = descriptor();
    let (entered, entered_rx) = sync_channel(1);
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    let workspace = WorkspaceControl::new(
        &root,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: Some(ActorInstanceId::parse("actor-instance:test").unwrap()),
            turn_id: seed_turn,
            provider: descriptor.provider.clone(),
        },
    );
    let executor = HostExecutor::open_in(
        workspace,
        Arc::new(Catalog(descriptor.clone())),
        Arc::new(Policy(Rule::Proceed)),
        Box::new(StallingProvider {
            entered: Mutex::new(Some(entered)),
            release: release.clone(),
            calls: calls.clone(),
        }),
        Arc::new(Projector),
    )
    .unwrap();
    let configured = executor
        .configured_mcp_host(
            Arc::new(Catalog(descriptor)),
            Arc::new(Policy(rule)),
            Arc::new(Projector),
            Some(Box::new(ReceiptLookup { confirmed: false })),
        )
        .unwrap();
    (
        Pair {
            executor,
            configured,
            root,
            release,
            calls,
        },
        entered_rx,
    )
}

fn release(pair: &Pair) {
    let (lock, condition) = &*pair.release;
    *lock.lock().expect("release") = true;
    condition.notify_all();
}

/// The shared fixture caller is a complete resident context; this is the
/// same request with every actor field removed, which is what section 4
/// means by a direct caller.
fn direct() -> Proposal {
    let mut proposal = proposal();
    proposal.caller.caller_id = CallerId::parse("caller:direct").unwrap();
    proposal.caller.actor_id = None;
    proposal.caller.actor_instance_id = None;
    proposal.caller.assignment_id = None;
    proposal.caller.turn_id = None;
    proposal.caller.call_id = None;
    proposal
}

/// The fixture caller rebound to a turn the executor allocated.
fn resident_on(turn_id: TurnId) -> Proposal {
    let mut proposal = proposal();
    proposal.caller.turn_id = Some(turn_id);
    proposal
}

#[test]
fn a_turn_submitted_through_the_executor_is_current_for_the_configured_host() {
    let (pair, _entered) = pair_with_turn("shared-turn", Rule::Proceed, None);
    let receipt = pair
        .executor
        .submit_turn(TurnRequest {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            assignment_id: AssignmentId::parse("assignment:one").unwrap(),
            input: json!({}),
        })
        .unwrap();
    let mut proposal = resident_on(receipt.turn_id.clone());
    proposal.caller.steering_generation = pair.configured.steering();
    match pair.configured.admit(proposal).unwrap() {
        AdmissionOutcome::Authorized { authorization } => {
            assert_eq!(pair.configured.slot_holder(), Some(authorization.action_id));
        }
        other => {
            panic!("the executor's turn must be current for the configured host: {other:?}")
        }
    }
    std::fs::remove_dir_all(pair.root).unwrap();
}

#[test]
fn stop_and_steer_through_either_handle_fence_both_routes() {
    let (pair, _entered) = pair("shared-fence", Rule::Proceed);
    // Steering through the configured host is observed by the executor.
    pair.configured.handle().steer();
    let stale = pair
        .executor
        .invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    // `proposal()` captured generation 0, which the steer above superseded.
    assert_eq!(stale.status, ActionStatus::Refused);
    assert!(
        matches!(
            stale.decision,
            Some(Decision::Refuse { ref refusal }) if refusal.code == "stale_steering"
        ),
        "expected a stale-steering refusal, got {:?}",
        stale.decision
    );

    // A stop through the executor is observed by the configured host.
    let mut current = proposal();
    current.caller.steering_generation = pair.configured.steering();
    let _ = &current;
    pair.executor.handle().stop().unwrap();
    match pair.configured.admit(current).unwrap() {
        AdmissionOutcome::Refused { refusal, .. } => assert_eq!(refusal.code, "stopped"),
        other => {
            panic!("a stop through the executor must fence the configured route: {other:?}")
        }
    }
    assert_eq!(pair.configured.slot_holder(), None);
    std::fs::remove_dir_all(pair.root).unwrap();
}

#[test]
fn ordinary_call_proceeds_while_configured_mcp_holds_its_authorization() {
    let (pair, entered) = pair("shared-configured-first", Rule::Proceed);
    let AdmissionOutcome::Authorized { authorization } = pair.configured.admit(proposal()).unwrap()
    else {
        panic!("expected an authorization");
    };
    pair.configured.consume(&authorization).unwrap();

    let Pair {
        executor,
        configured,
        root,
        calls,
        release,
        ..
    } = pair;
    let ordinary = std::thread::spawn(move || {
        let record = executor.invoke(proposal(), DeliveryDirective::Deliver);
        (executor, record)
    });
    // R5 executor boundary: the ordinary route takes no dispatch-slot
    // lease, so the provider is entered while the configured authorization
    // still holds its own one-use slot.
    entered
        .recv_timeout(Duration::from_secs(5))
        .expect("the ordinary provider must start while the slot is held");
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "the ordinary provider is invoked without waiting for the configured authorization"
    );
    assert_eq!(
        configured.slot_holder(),
        Some(authorization.action_id.clone()),
        "the configured authorization still holds its own slot meanwhile"
    );

    // Completing the configured call and releasing the provider lets the
    // ordinary dispatch finish exactly once.
    configured
        .complete(
            &authorization,
            DelegatedCallOutcome::Completed {
                value: json!({"name":"note"}),
                is_error: false,
            },
        )
        .unwrap();
    let (lock, condition) = &*release;
    *lock.lock().expect("release") = true;
    condition.notify_all();
    let (_executor, record) = ordinary.join().unwrap();
    assert_eq!(record.unwrap().status, ActionStatus::Delivered);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn configured_admission_authorizes_while_ordinary_provider_is_in_flight() {
    let (pair, entered) = pair("shared-ordinary-first", Rule::Proceed);
    let Pair {
        executor,
        configured,
        root,
        release,
        ..
    } = pair;
    let ordinary = std::thread::spawn(move || {
        let record = executor.invoke(proposal(), DeliveryDirective::Deliver);
        (executor, record)
    });
    entered
        .recv_timeout(Duration::from_secs(5))
        .expect("the ordinary provider must start");
    // R5 executor boundary: an in-flight ordinary dispatch holds no
    // workspace slot; serialization lives in the journal, not in the
    // dispatch thread.
    assert_eq!(
        configured.slot_holder(),
        None,
        "an in-flight ordinary dispatch holds no slot"
    );

    // The configured route authorizes promptly instead of waiting for the
    // ordinary provider, and its authorization holds the one-use slot.
    let AdmissionOutcome::Authorized { authorization } = configured.admit(proposal()).unwrap()
    else {
        panic!("the configured call must authorize while ordinary work is in flight");
    };
    assert_eq!(
        configured.slot_holder(),
        Some(authorization.action_id.clone())
    );
    configured.consume(&authorization).unwrap();
    configured
        .complete(
            &authorization,
            DelegatedCallOutcome::Completed {
                value: json!({"name":"note"}),
                is_error: false,
            },
        )
        .unwrap();

    let (lock, condition) = &*release;
    *lock.lock().expect("release") = true;
    condition.notify_all();
    let (_executor, ordinary_record) = ordinary.join().unwrap();
    assert_eq!(ordinary_record.unwrap().status, ActionStatus::Delivered);
    std::fs::remove_dir_all(root).unwrap();
}

/// Contract section 7 orders proposals, provider results and model events by
/// one host sequence. Two routes over one journal must therefore share one
/// allocator: `append_host_event` writes by sequence with INSERT OR REPLACE,
/// so a second sequence starting at 1 silently overwrites the first route's
/// events rather than failing.
#[test]
fn both_routes_publish_into_one_durable_event_sequence() {
    let (pair, _entered) = pair("shared-events", Rule::Proceed);
    let Pair {
        executor,
        configured,
        root,
        release,
        ..
    } = pair;

    // Interleave the two routes so a per-route allocator would hand out the
    // same low sequences twice.
    let AdmissionOutcome::Authorized { authorization } = configured.admit(proposal()).unwrap()
    else {
        panic!("expected an authorization");
    };
    configured.consume(&authorization).unwrap();
    configured
        .complete(
            &authorization,
            DelegatedCallOutcome::Completed {
                value: json!({"name":"note"}),
                is_error: false,
            },
        )
        .unwrap();
    let (lock, condition) = &*release;
    *lock.lock().expect("release") = true;
    condition.notify_all();
    let ordinary = executor
        .invoke(proposal(), DeliveryDirective::Deliver)
        .unwrap();
    assert_eq!(ordinary.status, ActionStatus::Delivered);
    let AdmissionOutcome::Authorized {
        authorization: second,
    } = configured.admit(proposal()).unwrap()
    else {
        panic!("expected a second authorization");
    };
    configured.consume(&second).unwrap();
    configured
        .complete(
            &second,
            DelegatedCallOutcome::Completed {
                value: json!({"name":"note"}),
                is_error: false,
            },
        )
        .unwrap();

    // Every transition each route appended is an event it published, so the
    // durable event count must equal the durable transition count.
    let appended: usize = [
        authorization.action_id.clone(),
        ordinary.action_id.clone(),
        second.action_id.clone(),
    ]
    .iter()
    .map(|action_id| configured.history(action_id).unwrap().len())
    .sum();

    // Reopen the journal independently of either host.
    let store = SqliteActionStore::open(&root);
    let events = store.replay_host_events().unwrap();
    let sequences: Vec<u64> = events
        .iter()
        .map(|event| match event {
            HostEvent::Action { sequence, .. }
            | HostEvent::Terminal { sequence, .. }
            | HostEvent::Progress { sequence, .. }
            | HostEvent::Gap {
                first_sequence: sequence,
                ..
            } => *sequence,
        })
        .collect();
    let mut unique = sequences.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(
        unique.len(),
        sequences.len(),
        "two routes collided on a host event sequence: {sequences:?}"
    );
    assert!(
        sequences.windows(2).all(|pair| pair[0] < pair[1]),
        "host event sequences must increase monotonically: {sequences:?}"
    );
    assert_eq!(
        sequences.len(),
        appended,
        "a durable event was replaced: {appended} transitions produced {} surviving events",
        sequences.len()
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// The derived constructor takes no run root, so "a joined host on another
/// journal" is unrepresentable rather than merely rejected. This asserts the
/// consequence the API now guarantees.
#[test]
fn a_derived_host_cannot_address_another_journal() {
    let (pair, _entered) = pair("shared-journal", Rule::Proceed);
    assert_eq!(
        pair.configured.run_root(),
        pair.executor.run_root(),
        "a derived configured host must append to its workspace's journal"
    );
    assert_eq!(pair.executor.workspace().run_root(), pair.root);
    // A second derived host lands on the same journal too.
    let another = pair
        .executor
        .configured_mcp_host(
            Arc::new(Catalog(descriptor())),
            Arc::new(Policy(Rule::Proceed)),
            Arc::new(Projector),
            None,
        )
        .unwrap();
    assert_eq!(another.run_root(), pair.executor.run_root());
    // One store per workspace: every route holds the same connection, so
    // a store replacement is seen by all of them at once (spec §3.2).
    assert!(Arc::ptr_eq(
        &pair.configured.journal,
        &pair.executor.journal
    ));
    assert!(Arc::ptr_eq(&another.journal, &pair.executor.journal));
    release(&pair);
    std::fs::remove_dir_all(pair.root).unwrap();
}

#[test]
fn a_direct_caller_after_a_resident_stop_is_unchanged() {
    let (pair, _entered) = pair_with_turn("shared-direct-after-stop", Rule::Proceed, None);
    let receipt = pair
        .executor
        .submit_turn(TurnRequest {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            assignment_id: AssignmentId::parse("assignment:one").unwrap(),
            input: json!({}),
        })
        .unwrap();
    pair.executor.stop(&receipt.turn_id).unwrap();

    // Section 11: a turnless direct caller is not fenced by a resident stop.
    match pair.configured.admit(direct()).unwrap() {
        AdmissionOutcome::Authorized { .. } => {}
        other => panic!("a direct caller must survive a resident stop: {other:?}"),
    }

    // The resident caller for that stopped turn is fenced.
    let mut resident = resident_on(receipt.turn_id);
    resident.caller.steering_generation = pair.configured.steering();
    match pair.configured.admit(resident).unwrap() {
        AdmissionOutcome::Refused { refusal, .. } => {
            assert_eq!(refusal.code, "stopped");
        }
        other => panic!("a resident caller must be fenced by the stop: {other:?}"),
    }
    release(&pair);
    std::fs::remove_dir_all(pair.root).unwrap();
}
