use super::*;

struct BlockingAdmission {
    entered: Mutex<Option<std::sync::mpsc::SyncSender<()>>>,
    release: Arc<(Mutex<bool>, Condvar)>,
}
impl Admission for BlockingAdmission {
    fn decide(
        &self,
        proposal: &Proposal,
        _: &CapabilityDescriptor,
        _: SteeringGeneration,
    ) -> HostResult<Decision> {
        if let Some(entered) = self.entered.lock().unwrap().take() {
            entered.send(()).unwrap();
        }
        let (lock, condition) = &*self.release;
        let mut released = lock.lock().unwrap();
        while !*released {
            released = condition.wait(released).unwrap();
        }
        Ok(Decision::Proceed {
            final_input: proposal.input.clone(),
            intervention: None,
        })
    }
}

#[test]
fn steering_change_during_rule_is_caught_by_predispatch_recheck() {
    let path = root("predispatch-steering");
    let calls = Arc::new(AtomicUsize::new(0));
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let admission = Arc::new(BlockingAdmission {
        entered: Mutex::new(Some(entered_tx)),
        release: release.clone(),
    });
    let descriptor = descriptor();
    let actor_instance_id = ActorInstanceId::parse("actor-instance:resident").unwrap();
    let turn_id = TurnId::parse("turn:resident").unwrap();
    let host = HostExecutor::open(
        &path,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: Some(actor_instance_id.clone()),
            turn_id: Some(turn_id.clone()),
            provider: descriptor.provider.clone(),
        },
        Arc::new(Catalog { descriptor }),
        admission,
        Box::new(Provider {
            calls: calls.clone(),
        }),
        Arc::new(Projector),
    )
    .unwrap();
    let mut resident = proposal();
    resident.caller = CallerContext {
        workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
        caller_id: CallerId::parse("caller:resident").unwrap(),
        actor_id: Some(ActorId::parse("actor:resident").unwrap()),
        actor_instance_id: Some(actor_instance_id),
        assignment_id: Some(AssignmentId::parse("assignment:resident").unwrap()),
        turn_id: Some(turn_id),
        call_id: Some(CallId::parse("call:resident").unwrap()),
        steering_generation: SteeringGeneration(0),
    };
    let handle = host.handle();
    let invocation =
        std::thread::spawn(move || host.invoke(resident, DeliveryDirective::Deliver).unwrap());
    entered_rx.recv_timeout(Duration::from_secs(1)).unwrap();
    assert_eq!(handle.steer(), SteeringGeneration(1));
    let (lock, condition) = &*release;
    *lock.lock().unwrap() = true;
    condition.notify_all();
    let record = invocation.join().unwrap();
    assert_eq!(record.status, ActionStatus::Refused);
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn replacement_resident_captures_the_current_generation_from_the_host_handle() {
    let path = root("replacement-steering-capture");
    let calls = Arc::new(AtomicUsize::new(0));
    let descriptor = descriptor();
    let old_instance = ActorInstanceId::parse("actor-instance:old").unwrap();
    let new_instance = ActorInstanceId::parse("actor-instance:new").unwrap();
    let turn_id = TurnId::parse("turn:resident").unwrap();
    let host = HostExecutor::open(
        &path,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: Some(old_instance.clone()),
            turn_id: Some(turn_id.clone()),
            provider: descriptor.provider.clone(),
        },
        Arc::new(Catalog { descriptor }),
        Arc::new(PassingAdmission),
        Box::new(Provider {
            calls: calls.clone(),
        }),
        Arc::new(Projector),
    )
    .unwrap();
    let handle = host.handle();

    let mut old = proposal();
    old.caller = CallerContext {
        workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
        caller_id: CallerId::parse("caller:resident").unwrap(),
        actor_id: Some(ActorId::parse("actor:resident").unwrap()),
        actor_instance_id: Some(old_instance),
        assignment_id: Some(AssignmentId::parse("assignment:resident").unwrap()),
        turn_id: Some(turn_id.clone()),
        call_id: Some(CallId::parse("call:old").unwrap()),
        steering_generation: SteeringGeneration(0),
    };

    handle.stop().unwrap();
    handle.retire_instance(Some(new_instance.clone()));
    handle.resume_admission();
    let current = handle.current_steering_generation();
    assert_eq!(current, SteeringGeneration(2));

    let stale = host
        .invoke(old.clone(), DeliveryDirective::Deliver)
        .unwrap();
    assert_eq!(stale.status, ActionStatus::Refused);
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    let mut replacement = old;
    replacement.caller.actor_instance_id = Some(new_instance);
    replacement.caller.call_id = Some(CallId::parse("call:new").unwrap());
    replacement.caller.turn_id = Some(turn_id);
    replacement.caller.steering_generation = current;
    let delivered = host
        .invoke(replacement, DeliveryDirective::Deliver)
        .unwrap();
    assert_eq!(delivered.status, ActionStatus::Delivered);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn turns_are_fifo_with_only_the_head_running() {
    let path = root("turn-fifo");
    let calls = Arc::new(AtomicUsize::new(0));
    let host = executor(&path, Arc::new(PassingAdmission), calls);
    let request = TurnRequest {
        workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
        assignment_id: AssignmentId::parse("assignment:test").unwrap(),
        input: json!({}),
    };
    let first = host.submit_turn(request.clone()).unwrap();
    let second = host.submit_turn(request).unwrap();
    assert_eq!(first.state, TurnState::Running);
    assert_eq!(second.state, TurnState::Queued);
    assert_eq!(
        host.inspect(&first.turn_id).unwrap().state,
        TurnState::Running
    );
    assert_eq!(
        host.inspect(&second.turn_id).unwrap().state,
        TurnState::Queued
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn active_turn_transitions_preserve_terminal_inspection_and_promote_one_successor() {
    let path = root("turn-transition");
    let calls = Arc::new(AtomicUsize::new(0));
    let host = executor(&path, Arc::new(PassingAdmission), calls);
    let request = TurnRequest {
        workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
        assignment_id: AssignmentId::parse("assignment:test").unwrap(),
        input: json!({}),
    };
    let first = host.submit_turn(request.clone()).unwrap();
    let second = host.submit_turn(request.clone()).unwrap();
    let third = host.submit_turn(request).unwrap();

    assert_eq!(
        host.transition_turn(&first.turn_id, TurnState::Waiting)
            .unwrap()
            .state,
        TurnState::Waiting
    );
    assert_eq!(
        host.inspect(&first.turn_id).unwrap().state,
        TurnState::Waiting
    );
    host.transition_turn(&first.turn_id, TurnState::Running)
        .unwrap();
    host.transition_turn(&first.turn_id, TurnState::Finished)
        .unwrap();

    assert_eq!(
        host.inspect(&first.turn_id).unwrap().state,
        TurnState::Finished
    );
    assert_eq!(
        host.inspect(&second.turn_id).unwrap().state,
        TurnState::Running
    );
    assert_eq!(
        host.inspect(&third.turn_id).unwrap().state,
        TurnState::Queued
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn queued_and_invalid_turn_transitions_do_not_advance_the_fifo() {
    let path = root("turn-transition-refusal");
    let calls = Arc::new(AtomicUsize::new(0));
    let host = executor(&path, Arc::new(PassingAdmission), calls);
    let request = TurnRequest {
        workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
        assignment_id: AssignmentId::parse("assignment:test").unwrap(),
        input: json!({}),
    };
    let first = host.submit_turn(request.clone()).unwrap();
    let second = host.submit_turn(request).unwrap();

    assert_eq!(
        host.transition_turn(&second.turn_id, TurnState::Finished)
            .unwrap_err()
            .code,
        "turn_not_active"
    );
    assert_eq!(
        host.transition_turn(&first.turn_id, TurnState::Queued)
            .unwrap_err()
            .code,
        "invalid_turn_transition"
    );
    assert_eq!(
        host.inspect(&first.turn_id).unwrap().state,
        TurnState::Running
    );
    assert_eq!(
        host.inspect(&second.turn_id).unwrap().state,
        TurnState::Queued
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn stopped_turn_is_terminalized_before_the_successor_runs() {
    let path = root("turn-stop-transition");
    let calls = Arc::new(AtomicUsize::new(0));
    let host = executor(&path, Arc::new(PassingAdmission), calls);
    let request = TurnRequest {
        workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
        assignment_id: AssignmentId::parse("assignment:test").unwrap(),
        input: json!({}),
    };
    let first = host.submit_turn(request.clone()).unwrap();
    let second = host.submit_turn(request).unwrap();

    host.stop(&first.turn_id).unwrap();
    host.transition_turn(&first.turn_id, TurnState::Interrupted)
        .unwrap();
    assert_eq!(
        host.inspect(&first.turn_id).unwrap().state,
        TurnState::Interrupted
    );
    assert_eq!(
        host.inspect(&second.turn_id).unwrap().state,
        TurnState::Running
    );
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn stop_fences_resident_dispatch_but_not_a_direct_caller() {
    let path = root("direct-after-stop");
    let calls = Arc::new(AtomicUsize::new(0));
    let descriptor = descriptor();
    let actor_instance_id = ActorInstanceId::parse("actor-instance:resident").unwrap();
    let turn_id = TurnId::parse("turn:resident").unwrap();
    let host = HostExecutor::open(
        &path,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: Some(actor_instance_id.clone()),
            turn_id: Some(turn_id.clone()),
            provider: descriptor.provider.clone(),
        },
        Arc::new(Catalog { descriptor }),
        Arc::new(PassingAdmission),
        Box::new(Provider {
            calls: calls.clone(),
        }),
        Arc::new(Projector),
    )
    .unwrap();
    let mut resident = proposal();
    resident.caller = CallerContext {
        workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
        caller_id: CallerId::parse("caller:resident").unwrap(),
        actor_id: Some(ActorId::parse("actor:resident").unwrap()),
        actor_instance_id: Some(actor_instance_id),
        assignment_id: Some(AssignmentId::parse("assignment:resident").unwrap()),
        turn_id: Some(turn_id.clone()),
        call_id: Some(CallId::parse("call:resident").unwrap()),
        steering_generation: SteeringGeneration(0),
    };

    host.stop(&turn_id).unwrap();
    let refused = host.invoke(resident, DeliveryDirective::Deliver).unwrap();
    assert_eq!(refused.status, ActionStatus::Refused);
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    let delivered = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    assert_eq!(delivered.status, ActionStatus::Delivered);
    assert_eq!(
        delivered.delivered_projection.unwrap().value,
        json!({"name":"note"})
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    fs::remove_dir_all(path).unwrap();
}

/// Steers the host from inside the provider call: the resident caller's
/// captured generation retires while its effect is in flight.
struct SteeringProvider {
    handle: Arc<Mutex<Option<HostHandle>>>,
    calls: Arc<AtomicUsize>,
}
impl CapabilityProvider for SteeringProvider {
    fn execute(&self, request: BoundRequest) -> HostResult<ProviderOutcome> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.handle.lock().unwrap().as_ref().unwrap().steer();
        Ok(ProviderOutcome {
            value: json!({"name":request.final_input["name"]}),
            receipt: None,
            effect_observed: true,
        })
    }
    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: false,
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

fn resident_caller(instance: &ActorInstanceId, turn: &TurnId) -> CallerContext {
    CallerContext {
        workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
        caller_id: CallerId::parse("caller:resident").unwrap(),
        actor_id: Some(ActorId::parse("actor:resident").unwrap()),
        actor_instance_id: Some(instance.clone()),
        assignment_id: Some(AssignmentId::parse("assignment:resident").unwrap()),
        turn_id: Some(turn.clone()),
        call_id: Some(CallId::parse("call:resident").unwrap()),
        steering_generation: SteeringGeneration(0),
    }
}

// cardo-agent v1 §3.6: resident callers keep their in-process retirement
// fence. An effect that lands after the resident's steering generation
// retired keeps its fact but is never projected as a current result; a
// direct caller under the same steer is projected normally.
#[test]
fn retired_steering_suppresses_a_resident_callers_late_result() {
    let path = root("retired-steering-suppression");
    let calls = Arc::new(AtomicUsize::new(0));
    let slot = Arc::new(Mutex::new(None));
    let instance = ActorInstanceId::parse("actor-instance:resident").unwrap();
    let turn = TurnId::parse("turn:resident").unwrap();
    let descriptor = descriptor();
    let host = HostExecutor::open(
        &path,
        HostConfiguration {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            actor_instance_id: Some(instance.clone()),
            turn_id: Some(turn.clone()),
            provider: descriptor.provider.clone(),
        },
        Arc::new(Catalog { descriptor }),
        Arc::new(PassingAdmission),
        Box::new(SteeringProvider {
            handle: slot.clone(),
            calls: calls.clone(),
        }),
        Arc::new(Projector),
    )
    .unwrap();
    *slot.lock().unwrap() = Some(host.handle());

    let mut resident = proposal();
    resident.caller = resident_caller(&instance, &turn);
    let record = host.invoke(resident, DeliveryDirective::Deliver).unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(record.facts.externally_effected, "the effect fact is kept");
    let projection = record.delivered_projection.clone().unwrap().value;
    assert_eq!(projection["status"], "suppressed");
    assert_eq!(projection["code"], "retired_binding_after_effect");

    let direct = host.invoke(proposal(), DeliveryDirective::Deliver).unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(
        direct.delivered_projection.unwrap().value,
        json!({"name":"note"})
    );
    fs::remove_dir_all(path).unwrap();
}
