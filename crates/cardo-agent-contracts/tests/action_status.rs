use cardo_agent_contracts::ActionStatus::*;

#[test]
fn only_refusal_and_delivery_are_terminal() {
    for status in [
        Proposed,
        Deferred,
        DispatchPrepared,
        Running,
        OutcomeKnown,
        OutcomeUncertain,
        DeliveryPending,
    ] {
        assert!(!status.is_terminal(), "{status:?}");
    }
    assert!(Refused.is_terminal());
    assert!(Delivered.is_terminal());
}
