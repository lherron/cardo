//! `cardo-proof serve --agent-socket PATH`: the reference host for agent tool
//! calls, on the effect wire of `docs/cardo-agent-v1.md` §3.6.
//!
//! It proves that a tool call's effect is recorded and never repeated, even when
//! the host is killed part way. `conformance/agent_effect_suite.py` kills and
//! restarts it. It composes a `cardo_agent::HostExecutor` with three tools:
//! - `proof.kernel_write`, route host: puts one node per action into the
//!   per-commit graph `effects` (the node id is the receipt) and
//!   reconciles by `ReceiptLookup` on that node;
//! - `proof.scratch_write` and `proof.scratch_write_concurrent`, route
//!   delegated: the caller writes `scratch/<action id>` itself; no
//!   reconciliation, serial and concurrent dispatch respectively.
//!
//! State lives beside the socket in `PATH.state/` and survives a SIGKILL, so
//! a restarted serve reopens the same journal and graph. An input
//! `pause` of `admission`, `provider` or `projection` holds that action at
//! the named point forever, which is where the suite SIGKILLs it: after
//! `Proposed`, mid-provider after the effect under `Running`, and after
//! `OutcomeKnown` before `DeliveryPending`. `panic` commits the effect and
//! then panics, which leaves a live `OutcomeUncertain` whose receipt exists.
//! The key `refuse` is refused by admission.

use crate::{expect_ok, send, start_runtime};
use cardo_agent::{HostConfiguration, HostExecutor, start_host_service, wire};
use cardo_agent_contracts::*;
use cardo_runtime::service::KernelClient;
use serde_json::{Value, json};
use std::collections::HashSet;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const GRAPH: &str = "effects";
const WORKSPACE: &str = "workspace:proof";

fn binding() -> ProviderBinding {
    ProviderBinding {
        provider_id: "proof".into(),
        generation: 1,
    }
}

fn descriptor(
    name: &str,
    input_schema: Value,
    output_schema: Value,
    effect_kind: EffectKind,
    reconciliation: ReconciliationKind,
    delegated_dispatch: DelegatedDispatch,
) -> CapabilityDescriptor {
    CapabilityDescriptor {
        id: CapabilityId {
            name: name.into(),
            version: 1,
        },
        namespace: None,
        title: name.into(),
        input_schema,
        output_schema,
        target_kind: TargetKind::Workspace,
        effect_kind,
        provider: binding(),
        cancellation: Cancellation::Unsupported,
        reconciliation,
        max_input_bytes: INLINE_PAYLOAD_LIMIT,
        max_output_bytes: INLINE_PAYLOAD_LIMIT,
        delegated_dispatch,
    }
}

fn descriptors() -> Vec<CapabilityDescriptor> {
    let pause = json!({"type": "string", "enum": ["admission", "provider", "projection", "panic"]});
    let scratch_input = json!({"type": "object", "properties": {
        "content": {"type": "string"}, "pause": pause}, "required": ["content"],
        "additionalProperties": false});
    let scratch_output = json!({"type": "object", "properties": {"written": {"type": "string"}},
        "required": ["written"], "additionalProperties": false});
    vec![
        descriptor(
            "proof.kernel_write",
            json!({"type": "object", "properties": {"key": {"type": "string"}, "pause": pause},
                   "required": ["key"], "additionalProperties": false}),
            json!({"type": "object", "properties": {"node": {"type": "string"}},
                   "required": ["node"], "additionalProperties": false}),
            EffectKind::NativeMutation,
            ReconciliationKind::ReceiptLookup,
            DelegatedDispatch::Serial,
        ),
        descriptor(
            "proof.scratch_write",
            scratch_input.clone(),
            scratch_output.clone(),
            EffectKind::ExternalEffect,
            ReconciliationKind::None,
            DelegatedDispatch::Serial,
        ),
        descriptor(
            "proof.scratch_write_concurrent",
            scratch_input,
            scratch_output,
            EffectKind::ExternalEffect,
            ReconciliationKind::None,
            DelegatedDispatch::Concurrent,
        ),
    ]
}

struct Catalog(Vec<CapabilityDescriptor>);
impl CapabilityCatalog for Catalog {
    fn list(&self) -> HostResult<Vec<CapabilityDescriptor>> {
        Ok(self.0.clone())
    }
    fn get(&self, id: &CapabilityId) -> HostResult<Option<CapabilityDescriptor>> {
        Ok(self
            .0
            .iter()
            .find(|descriptor| &descriptor.id == id)
            .cloned())
    }
}

fn hold_forever() -> ! {
    loop {
        std::thread::sleep(Duration::from_secs(3600));
    }
}

fn pause_of(input: &Value) -> Option<&str> {
    input.get("pause").and_then(Value::as_str)
}

struct Admission;
impl cardo_agent_contracts::Admission for Admission {
    fn decide(
        &self,
        proposal: &Proposal,
        _: &CapabilityDescriptor,
        _: SteeringGeneration,
    ) -> HostResult<Decision> {
        if pause_of(&proposal.input) == Some("admission") {
            hold_forever();
        }
        let key = ["key", "content"]
            .iter()
            .find_map(|field| proposal.input.get(field).and_then(Value::as_str));
        Ok(if key == Some("refuse") {
            Decision::Refuse {
                refusal: Refusal {
                    code: "proof_refused".into(),
                    message: "the reference admission refuses the key \"refuse\"".into(),
                    owning_task: None,
                },
            }
        } else {
            Decision::Proceed {
                final_input: proposal.input.clone(),
                intervention: None,
            }
        })
    }
}

/// Node ids whose projection holds (input `pause: projection`).
type Held = Arc<Mutex<HashSet<String>>>;

struct KernelWrite {
    client: KernelClient,
    held: Held,
}

fn node_id(action_id: &ActionId) -> String {
    format!("e-{}", action_id.as_str().trim_start_matches("action:"))
}

fn outcome(node: &str) -> ProviderOutcome {
    ProviderOutcome {
        value: json!({"node": node}),
        receipt: Some(json!({"node": node})),
        effect_observed: true,
    }
}

impl CapabilityProvider for KernelWrite {
    fn execute(&self, request: BoundRequest) -> HostResult<ProviderOutcome> {
        let node = node_id(&request.action_id);
        let key = request.final_input["key"].clone();
        match send(
            &self.client,
            None,
            "nonvisual.apply_batch",
            json!({"document_id": GRAPH, "target": "current", "edits": [
                {"kind": "nonvisual.put", "id": node, "family": "memo", "value": key}]}),
        ) {
            cardo_runtime::service::CommandOutcome::Succeeded { .. } => {}
            other => return Err(HostError::new("kernel_write", format!("{other:?}"))),
        }
        match pause_of(&request.final_input) {
            Some("provider") => hold_forever(),
            // The effect and its receipt are committed; the provider then
            // fails, so the host terminalizes the action OutcomeUncertain.
            Some("panic") => panic!("reference provider fails after its effect"),
            Some("projection") => {
                self.held.lock().expect("held mutex").insert(node.clone());
            }
            _ => {}
        }
        Ok(outcome(&node))
    }
    fn cancel(&self, _: &ActionId) -> HostResult<CancelReceipt> {
        Ok(CancelReceipt {
            requested: false,
            cleanup_proven: false,
        })
    }
    /// The receipt is the node itself, committed in the effect's own
    /// transaction: present means the effect happened.
    fn reconcile(&self, action_id: &ActionId, _: Option<Value>) -> HostResult<Reconciliation> {
        let node = node_id(action_id);
        let snapshot = self
            .client
            .snapshot()
            .map_err(|failure| HostError::new(failure.code, failure.message))?;
        let found = snapshot
            .graphs
            .get(GRAPH)
            .and_then(|readback| readback.authored.as_ref().ok())
            .and_then(|authored| authored.get("nodes"))
            .and_then(Value::as_array)
            .is_some_and(|nodes| nodes.iter().any(|entry| entry["id"] == json!(node)));
        Ok(if found {
            Reconciliation {
                disposition: "effect_confirmed".into(),
                evidence: Some(json!({"outcome": outcome(&node)})),
            }
        } else {
            Reconciliation {
                disposition: "receipt_absent".into(),
                evidence: None,
            }
        })
    }
}

struct Projector {
    held: Held,
}
impl ResultProjector for Projector {
    fn project(&self, outcome: ProviderOutcome, _: u64) -> HostResult<DeliveredProjection> {
        let node = outcome.value["node"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        if self.held.lock().expect("held mutex").contains(&node) {
            hold_forever();
        }
        Ok(DeliveredProjection {
            value: outcome.value,
            capture_id: None,
            truncated: false,
        })
    }
}

pub fn serve(socket: &Path) {
    // An optional file for the effect log, to show that a host can route it.
    if let Some(path) = std::env::var_os("CARDO_PROOF_EFFECT_LOG") {
        use std::io::Write;
        let file = Mutex::new(std::fs::File::create(path).expect("create effect log"));
        cardo_agent::configure_effect_log_sink(Some(Arc::new(move |line| {
            let mut file = file.lock().expect("effect log lock");
            writeln!(file, "{line}").expect("write effect log");
            file.flush().expect("flush effect log");
        })));
    }
    let state = socket.with_extension("state");
    std::fs::create_dir_all(state.join("scratch")).expect("create state dir");
    let (_owner, client) = start_runtime(None, false);
    let graph = state.join("effects.cardo.json");
    let mut open = json!({"document_id": GRAPH,
        "durability": {"mode": "per_commit", "path": graph}});
    if graph.exists() {
        open["source"] = json!(graph);
    }
    expect_ok(send(&client, None, "document.open", open));

    let held = Held::default();
    let catalog: Arc<dyn CapabilityCatalog> = Arc::new(Catalog(descriptors()));
    let admission: Arc<dyn cardo_agent_contracts::Admission> = Arc::new(Admission);
    let projector: Arc<dyn ResultProjector> = Arc::new(Projector { held: held.clone() });
    let executor = HostExecutor::open(
        state.join("journal"),
        HostConfiguration {
            workspace_id: WorkspaceId::parse(WORKSPACE).expect("workspace id"),
            actor_instance_id: None,
            turn_id: None,
            provider: binding(),
        },
        catalog.clone(),
        admission.clone(),
        Box::new(KernelWrite { client, held }),
        projector.clone(),
    )
    .expect("open host executor");
    // Reopen and reconcile once, before serving new proposals
    // (`docs/cardo-agent-v1.md` §3.5).
    let unresolved = executor.recover().expect("startup recovery");
    let delegated = executor
        .configured_mcp_host(catalog, admission, projector, None)
        .expect("delegated host");
    let server = wire::bind(start_host_service(executor), delegated, socket).expect("bind socket");
    println!(
        "{}",
        json!({"status": "serving", "agent_socket": socket, "state": state,
               "pid": std::process::id(), "unresolved_at_start": unresolved.len()})
    );
    server.run().expect("serve agent socket");
}
