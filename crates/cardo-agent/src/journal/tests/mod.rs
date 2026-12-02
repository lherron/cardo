//! The journal's own behaviour, through `SqliteActionStore`, with shared
//! record builders.

mod replacement;
mod retention;

use super::*;
use cardo_agent_contracts::*;
use serde_json::json;
use std::fs;
use std::path::PathBuf;
use uuid::Uuid;

fn root(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("cardo-agent-{name}-{}", Uuid::new_v4()))
}

fn record(caller: &str, at_ms: u64, pad: usize, correlation: Option<Correlation>) -> ActionRecord {
    let workspace_id = WorkspaceId::parse("workspace:test").unwrap();
    ActionRecord {
        action_id: crate::fresh_action_id().unwrap(),
        record_version: 1,
        sequence: 0,
        created_at_ms: at_ms,
        updated_at_ms: at_ms,
        status: ActionStatus::Proposed,
        original_proposal: Proposal {
            caller: CallerContext {
                workspace_id: workspace_id.clone(),
                caller_id: CallerId::parse(caller).unwrap(),
                actor_id: None,
                actor_instance_id: None,
                assignment_id: None,
                turn_id: None,
                call_id: None,
                steering_generation: SteeringGeneration(0),
            },
            capability: CapabilityId {
                name: "test.write".into(),
                version: 1,
            },
            target: CommandTarget::Workspace { workspace_id },
            input: json!({"pad": "x".repeat(pad)}),
        },
        decision: None,
        rule_observations: vec![],
        final_request: None,
        provider_outcome: None,
        reconciliation: None,
        delivered_projection: None,
        delivery_attempts: vec![],
        cancellation_observations: vec![],
        deferred_owner: None,
        facts: ActionFacts::default(),
        payload_facts: vec![],
        correlation,
        outcome_sequence: None,
    }
}

/// Appends a record and walks it to `status` through valid transitions.
fn put(store: &mut SqliteActionStore, mut r: ActionRecord, status: ActionStatus) -> ActionId {
    let path: &[ActionStatus] = match status {
        ActionStatus::Proposed => &[],
        ActionStatus::Refused => &[ActionStatus::Refused],
        ActionStatus::Deferred => &[ActionStatus::Deferred],
        ActionStatus::OutcomeUncertain => &[
            ActionStatus::DispatchPrepared,
            ActionStatus::Running,
            ActionStatus::OutcomeUncertain,
        ],
        other => panic!("no path to {other:?}"),
    };
    r = store.append(r).unwrap();
    for next in path {
        r.record_version += 1;
        r.status = *next;
        r = store.append(r).unwrap();
    }
    r.action_id
}

fn correlation(call: &str) -> Correlation {
    Correlation {
        conversation: "conversation:test".into(),
        turn: None,
        call: call.into(),
    }
}

fn live(store: &SqliteActionStore, ids: &[ActionId]) -> usize {
    ids.iter()
        .filter(|id| store.inspect(id).unwrap().is_some())
        .count()
}
