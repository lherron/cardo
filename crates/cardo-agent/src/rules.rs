//! The fixed order of the checks a proposal passes.
//!
//! Both execution routes — the host's own `CapabilityProvider::execute` and the
//! delegated route — run exactly these checks from this one
//! place, so "the same rules applied" is a property of the code rather than a
//! claim about two copies.

use crate::ControlState;
use crate::journal::is_marker;
use crate::schema;
use cardo_agent_contracts::*;
use std::sync::atomic::Ordering;

pub(crate) fn rule(order: u8, name: &str, disposition: &str) -> RuleObservation {
    RuleObservation {
        order,
        rule: name.into(),
        disposition: disposition.into(),
    }
}

/// Runs rules 1-4 before a decision, or rule 7's repeat of rules 1, 3, and 4
/// immediately before dispatch.
pub(crate) fn resolve_checks(
    catalog: &dyn CapabilityCatalog,
    state: &ControlState,
    proposal: &Proposal,
    record: &mut ActionRecord,
    redispatch: bool,
) -> HostResult<CapabilityDescriptor> {
    let suffix = if redispatch { "_redispatch" } else { "" };
    check_fence(state, &proposal.caller)?;
    record.rule_observations.push(rule(
        if redispatch { 7 } else { 1 },
        &format!("fence{suffix}"),
        "proceed",
    ));
    if !redispatch {
        check_caller(state, &proposal.caller)?;
        record
            .rule_observations
            .push(rule(2, "caller_workspace_scope", "proceed"));
    }
    let descriptor = catalog
        .get(&proposal.capability)?
        .ok_or_else(|| HostError::new("unknown_capability", &proposal.capability.name))?;
    if !state.binding_is_current(&descriptor.provider) {
        return Err(HostError::new(
            "stale_provider_binding",
            "descriptor provider generation is not current",
        ));
    }
    if is_marker(record, &proposal.input) {
        return Err(input_not_kept());
    }
    schema::validate_closed(
        &descriptor.input_schema,
        &proposal.input,
        descriptor.max_input_bytes,
    )?;
    record.rule_observations.push(rule(
        if redispatch { 7 } else { 3 },
        &format!("descriptor_schema_provider{suffix}"),
        "proceed",
    ));
    check_target(state, &proposal.target, &descriptor)?;
    record.rule_observations.push(rule(
        if redispatch { 7 } else { 4 },
        &format!("target_preconditions{suffix}"),
        "proceed",
    ));
    Ok(descriptor)
}

pub(crate) fn input_not_kept() -> HostError {
    HostError::new(
        "payload_unavailable",
        "the journal did not keep this action's input, so it cannot run",
    )
}

pub(crate) fn check_fence(state: &ControlState, caller: &CallerContext) -> HostResult<()> {
    if caller.has_complete_resident_context() && state.stopped.load(Ordering::Acquire) {
        return Err(HostError::new("stopped", "host stop fence is active"));
    }
    if caller.has_complete_resident_context() {
        let current = SteeringGeneration(state.steering.load(Ordering::Acquire));
        if caller.steering_generation != current {
            return Err(HostError::new(
                "stale_steering",
                "captured steering generation is not current",
            ));
        }
        if caller.actor_instance_id.as_ref()
            != state
                .actor_instance_id
                .lock()
                .expect("actor instance mutex")
                .as_ref()
        {
            return Err(HostError::new(
                "retired_actor_instance",
                "actor instance is not current",
            ));
        }
        if caller.turn_id.as_ref() != state.turn_id.lock().expect("turn mutex").as_ref() {
            return Err(HostError::new("stale_turn", "turn is not active"));
        }
    }
    Ok(())
}

pub(crate) fn check_caller(state: &ControlState, caller: &CallerContext) -> HostResult<()> {
    if caller.workspace_id != state.workspace_id {
        return Err(HostError::new(
            "wrong_workspace",
            "caller workspace is outside host scope",
        ));
    }
    if !caller.is_direct() && !caller.has_complete_resident_context() {
        return Err(HostError::new(
            "partial_actor_context",
            "resident caller requires actor, instance, assignment, and turn",
        ));
    }
    Ok(())
}

pub(crate) fn check_target(
    state: &ControlState,
    target: &CommandTarget,
    descriptor: &CapabilityDescriptor,
) -> HostResult<()> {
    match (target, descriptor.target_kind) {
        (
            CommandTarget::Application {
                resource_id,
                instance_token,
                ..
            },
            TargetKind::Application,
        ) if !resource_id.is_empty() && !instance_token.is_empty() => Ok(()),
        (
            CommandTarget::External {
                provider_id,
                locator,
                ..
            },
            TargetKind::External,
        ) if provider_id == &descriptor.provider.provider_id && !locator.is_empty() => Ok(()),
        (CommandTarget::Workspace { workspace_id }, TargetKind::Workspace)
            if workspace_id == &state.workspace_id =>
        {
            Ok(())
        }
        _ => Err(HostError::new(
            "invalid_target",
            "target kind, identity, or provider does not match descriptor",
        )),
    }
}

pub(crate) fn decision_name(decision: &Decision) -> &'static str {
    match decision {
        Decision::Proceed { .. } => "proceed",
        Decision::Refuse { .. } => "refuse",
        Decision::Defer { .. } => "defer",
    }
}
