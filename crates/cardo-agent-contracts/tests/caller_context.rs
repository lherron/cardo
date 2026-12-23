use cardo_agent_contracts::*;

#[test]
fn call_id_excludes_direct_but_is_optional_for_residents() {
    let mut caller: CallerContext = serde_json::from_value(serde_json::json!({
        "workspace_id": "workspace:w", "caller_id": "caller:c", "steering_generation": 0
    }))
    .unwrap();
    assert!(caller.is_direct());
    assert!(!caller.has_complete_resident_context());
    caller.call_id = Some(CallId::parse("call:c").unwrap());
    assert!(!caller.is_direct());
    assert!(!caller.has_complete_resident_context());
    caller.actor_id = Some(ActorId::parse("actor:a").unwrap());
    caller.actor_instance_id = Some(ActorInstanceId::parse("actor-instance:i").unwrap());
    caller.assignment_id = Some(AssignmentId::parse("assignment:a").unwrap());
    assert!(!caller.has_complete_resident_context());
    caller.turn_id = Some(TurnId::parse("turn:t").unwrap());
    assert!(caller.has_complete_resident_context());
    caller.call_id = None;
    assert!(!caller.is_direct());
    assert!(caller.has_complete_resident_context());
}
