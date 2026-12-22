//! A payload over 64 KiB leaves its record: the journal keeps a small marker in
//! its place. What a provider, a caller or a recipient is handed must be the
//! payload itself, or a refusal, and never the marker.
use cardo_agent::{
    DelegatedExecutionHost, DeliveryDirective, HostConfiguration, HostExecutor, start_host_service,
    wire,
};
use cardo_agent_contracts::*;
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

const CAPTURED: usize = 100 * 1024;
const NOT_KEPT: usize = 2 * 1024 * 1024;

/// Text of `bytes` bytes under an undeclared key, which the schema accepts, as
/// it would accept a marker's keys.
fn payload(bytes: usize) -> Value {
    json!({"text": "x".repeat(bytes)})
}

fn binding() -> ProviderBinding {
    ProviderBinding {
        provider_id: "large".into(),
        generation: 1,
    }
}

fn workspace() -> WorkspaceId {
    WorkspaceId::parse("workspace:large").unwrap()
}

/// One capability, its policy, its provider and its projector. The provider
/// echoes its input and records what it was handed.
#[derive(Clone, Default)]
struct Fixture {
    defer: bool,
    handed: Arc<Mutex<Vec<Value>>>,
}

impl CapabilityCatalog for Fixture {
    fn list(&self) -> HostResult<Vec<CapabilityDescriptor>> {
        let open = json!({"type": "object", "properties": {}, "additionalProperties": true});
        Ok(vec![CapabilityDescriptor {
            id: CapabilityId {
                name: "large.echo".into(),
                version: 1,
            },
            namespace: None,
            title: "echo".into(),
            input_schema: open.clone(),
            output_schema: open,
            target_kind: TargetKind::Workspace,
            effect_kind: EffectKind::ExternalEffect,
            provider: binding(),
            cancellation: Cancellation::Unsupported,
            reconciliation: ReconciliationKind::None,
            max_input_bytes: 8 * 1024 * 1024,
            max_output_bytes: 8 * 1024 * 1024,
            delegated_dispatch: DelegatedDispatch::Serial,
        }])
    }
    fn get(&self, id: &CapabilityId) -> HostResult<Option<CapabilityDescriptor>> {
        Ok(self.list()?.into_iter().find(|found| &found.id == id))
    }
}

impl Admission for Fixture {
    fn decide(
        &self,
        proposal: &Proposal,
        _: &CapabilityDescriptor,
        _: SteeringGeneration,
    ) -> HostResult<Decision> {
        Ok(if self.defer {
            Decision::Defer {
                reason: "review".into(),
            }
        } else {
            proceed(proposal.input.clone())
        })
    }
}

impl CapabilityProvider for Fixture {
    fn execute(&self, request: BoundRequest) -> HostResult<ProviderOutcome> {
        let mut handed = self.handed.lock().unwrap();
        handed.extend([request.final_input.clone(), request.proposal.input]);
        Ok(ProviderOutcome {
            value: request.final_input,
            receipt: None,
            effect_observed: true,
        })
    }
    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        unreachable!()
    }
    fn reconcile(&self, _: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        unreachable!()
    }
}

impl ResultProjector for Fixture {
    fn project(&self, outcome: ProviderOutcome, _: u64) -> HostResult<DeliveredProjection> {
        Ok(DeliveredProjection {
            value: outcome.value,
            capture_id: None,
            truncated: false,
        })
    }
}

/// A journal directory, removed when the test ends.
struct Root(PathBuf);

impl Root {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!("cardo-large-{label}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
    fn executor(&self, fixture: &Fixture) -> HostExecutor {
        let shared = Arc::new(fixture.clone());
        HostExecutor::open(
            &self.0,
            configuration(),
            shared.clone(),
            shared.clone(),
            Box::new(fixture.clone()),
            shared,
        )
        .unwrap()
    }
    fn delegated(&self, defer: bool) -> DelegatedExecutionHost {
        let shared = Arc::new(Fixture {
            defer,
            ..Fixture::default()
        });
        DelegatedExecutionHost::open(
            &self.0,
            configuration(),
            shared.clone(),
            shared.clone(),
            shared,
            None,
        )
        .unwrap()
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn configuration() -> HostConfiguration {
    HostConfiguration {
        workspace_id: workspace(),
        actor_instance_id: None,
        turn_id: None,
        provider: binding(),
    }
}

fn proceed(final_input: Value) -> Decision {
    Decision::Proceed {
        final_input,
        intervention: None,
    }
}

fn proposal(input: Value) -> Proposal {
    Proposal {
        caller: CallerContext {
            workspace_id: workspace(),
            caller_id: CallerId::parse("caller:large").unwrap(),
            actor_id: None,
            actor_instance_id: None,
            assignment_id: None,
            turn_id: None,
            call_id: None,
            steering_generation: SteeringGeneration(0),
        },
        capability: CapabilityId {
            name: "large.echo".into(),
            version: 1,
        },
        target: CommandTarget::Workspace {
            workspace_id: workspace(),
        },
        input,
    }
}

fn authorized(outcome: AdmissionOutcome) -> DispatchAuthorization {
    match outcome {
        AdmissionOutcome::Authorized { authorization } => authorization,
        other => panic!("expected an authorization: {other:?}"),
    }
}

fn deferred(outcome: AdmissionOutcome) -> (ActionId, u64) {
    match outcome {
        AdmissionOutcome::Deferred {
            action_id,
            record_version,
        } => (action_id, record_version),
        other => panic!("expected a deferral: {other:?}"),
    }
}

#[track_caller]
fn assert_refused(outcome: AdmissionOutcome) {
    let AdmissionOutcome::Refused { refusal, .. } = outcome else {
        panic!("expected a refusal");
    };
    assert_eq!(refusal.code, "payload_unavailable");
}

/// Compares without printing the payloads.
#[track_caller]
fn assert_payload(handed: &Value, expected: &Value) {
    let shown: String = handed.to_string().chars().take(120).collect();
    assert!(handed == expected, "handed {shown}");
}

fn captures(root: &Path) -> usize {
    std::fs::read_dir(root.join("host/captures"))
        .unwrap()
        .count()
}

#[test]
fn consume_hands_over_the_input_and_the_record_keeps_its_capture() {
    let root = Root::new("consume");
    let host = root.delegated(false);
    let input = payload(CAPTURED);
    let authorization = authorized(host.admit(proposal(input.clone())).unwrap());
    let before = host.inspect(&authorization.action_id).unwrap().unwrap();
    assert_eq!(before.original_proposal.input["status"], "captured");
    let request = before.final_request.as_ref().unwrap();
    assert_eq!(request.final_input["status"], "captured");
    assert_eq!(request.proposal.input["status"], "captured");

    let ConsumeOutcome::Ready { final_input } = host.consume(&authorization).unwrap() else {
        panic!("expected the input");
    };
    assert_payload(&final_input, &input);

    let outcome = DelegatedCallOutcome::Completed {
        value: json!({}),
        is_error: false,
    };
    host.complete(&authorization, outcome).unwrap();
    let after = host.inspect(&authorization.action_id).unwrap().unwrap();
    assert_eq!(
        after.original_proposal.input,
        before.original_proposal.input
    );
    assert!(
        before
            .payload_facts
            .iter()
            .all(|fact| after.payload_facts.contains(fact))
    );
    assert_eq!(captures(&root.0), 1);

    // An input the journal cannot keep is refused before it is authorized, and
    // leaves the dispatch slot free.
    assert_refused(host.admit(proposal(payload(NOT_KEPT))).unwrap());
    assert_eq!(host.slot_holder(), None);
}

#[test]
fn a_delegated_action_resumes_with_its_input() {
    let root = Root::new("readmit");
    let host = root.delegated(true);
    let input = payload(CAPTURED);
    // The second resumer passes back what it read from the record.
    for from_record in [false, true] {
        let (action_id, version) = deferred(host.admit(proposal(input.clone())).unwrap());
        let resumed_with = if from_record {
            let record = host.inspect(&action_id).unwrap().unwrap();
            record.original_proposal.input
        } else {
            input.clone()
        };
        let record = host
            .resume_deferred(&action_id, version, proceed(resumed_with))
            .unwrap();
        let authorization = authorized(host.readmit(&action_id, record.record_version).unwrap());
        let ConsumeOutcome::Ready { final_input } = host.consume(&authorization).unwrap() else {
            panic!("expected the input");
        };
        assert_payload(&final_input, &input);
        host.abandon(&action_id, AbandonReason::DispatchUncertain)
            .unwrap();
    }

    let input = payload(NOT_KEPT);
    let (action_id, version) = deferred(host.admit(proposal(input.clone())).unwrap());
    let record = host
        .resume_deferred(&action_id, version, proceed(input))
        .unwrap();
    assert_refused(host.readmit(&action_id, record.record_version).unwrap());
}

/// Resumes one deferred action with each public call and checks what the
/// provider was handed.
fn resumed_by_the_host(
    label: &str,
    resume: impl Fn(&HostExecutor, &ActionRecord, &Value) -> HostResult<ActionRecord>,
) {
    let root = Root::new(label);
    let fixture = Fixture {
        defer: true,
        ..Fixture::default()
    };
    let host = root.executor(&fixture);
    let input = payload(CAPTURED);
    let record = host
        .invoke(proposal(input.clone()), DeliveryDirective::Deliver)
        .unwrap();
    let done = resume(&host, &record, &input).unwrap();
    assert_eq!(done.status, ActionStatus::Delivered);
    let handed = std::mem::take(&mut *fixture.handed.lock().unwrap());
    assert_eq!(handed.len(), 2);
    for value in &handed {
        assert_payload(value, &input);
    }

    let input = payload(NOT_KEPT);
    let record = host
        .invoke(proposal(input.clone()), DeliveryDirective::Deliver)
        .unwrap();
    let refused = resume(&host, &record, &input).unwrap();
    let Some(Decision::Refuse { refusal }) = refused.decision else {
        panic!("expected a refusal");
    };
    assert_eq!(refusal.code, "payload_unavailable");
    assert!(fixture.handed.lock().unwrap().is_empty());
}

#[test]
fn host_control_resumes_with_the_original_input() {
    resumed_by_the_host("control", |host, record, _| {
        host.resume_deferred(&record.action_id, record.record_version)
    });
}

#[test]
fn a_resume_with_a_decision_hands_over_the_original_proposal() {
    resumed_by_the_host("decision", |host, record, input| {
        host.resume_deferred_with(
            &record.action_id,
            record.record_version,
            proceed(input.clone()),
            DeliveryDirective::Deliver,
        )
    });
}

#[test]
fn a_retried_delivery_gets_the_projection() {
    let root = Root::new("deliver");
    let host = root.executor(&Fixture::default());
    for (bytes, kept) in [(CAPTURED, true), (NOT_KEPT, false)] {
        let output = payload(bytes);
        let record = host
            .invoke(
                proposal(output.clone()),
                DeliveryDirective::Fail("the recipient is away".into()),
            )
            .unwrap();
        // The first retry fails too, so the second reads a rewritten record.
        let mut attempts = Vec::new();
        host.retry_delivery_cycle(&record.action_id, |projection| {
            attempts.push(projection.value.clone());
            match attempts.len() {
                1 => Err(HostError::new("away", "still away")),
                _ => Ok(()),
            }
        })
        .unwrap();
        assert_eq!(attempts.len(), 2);
        for value in &attempts {
            if kept {
                assert_payload(value, &output);
            } else {
                assert_eq!(value["status"], "effect_known_capture_omitted");
            }
        }
    }
}

#[test]
fn the_wire_answers_with_payloads() {
    let root = Root::new("wire");
    let executor = root.executor(&Fixture::default());
    let shared = Arc::new(Fixture::default());
    let delegated = executor
        .configured_mcp_host(shared.clone(), shared.clone(), shared, None)
        .unwrap();
    let socket = root.0.join("agent.sock");
    let server = wire::bind(start_host_service(executor), delegated, &socket).unwrap();
    std::thread::spawn(move || server.run());
    let stream = cardo_local::LocalStream::connect(&socket).unwrap();
    let mut answers = BufReader::new(stream.try_clone().unwrap());
    let mut stream = stream;
    let input = payload(CAPTURED);
    let mut propose = |route: &str, call: &str| {
        let sent = proposal(input.clone());
        let args = json!({"caller": sent.caller, "capability": sent.capability,
                          "target": sent.target, "input": sent.input, "route": route,
                          "correlation": {"conversation": "c", "call": call}});
        let request = json!({"id": 1, "op": "action.propose", "args": args,
                             "client": "test", "caller": "caller:large"});
        writeln!(stream, "{request}").unwrap();
        let mut line = String::new();
        answers.read_line(&mut line).unwrap();
        let answer: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(answer["ok"], true, "{answer}");
        answer["result"].clone()
    };
    let proposed = propose("delegated", "delegated");
    assert_payload(&proposed["final_input"], &input);
    // The second answer comes from the stored record.
    for _ in 0..2 {
        let answer = propose("host", "host");
        assert_payload(&answer["projection"]["value"], &input);
    }
}
