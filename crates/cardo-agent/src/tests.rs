mod admission;
mod captures;
mod journal;
mod recovery;
mod turns;
mod worker_pool;

use super::*;
use serde_json::{Value, json};
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone)]
struct Catalog {
    descriptor: CapabilityDescriptor,
}
impl CapabilityCatalog for Catalog {
    fn list(&self) -> HostResult<Vec<CapabilityDescriptor>> {
        Ok(vec![self.descriptor.clone()])
    }
    fn get(&self, id: &CapabilityId) -> HostResult<Option<CapabilityDescriptor>> {
        Ok((&self.descriptor.id == id).then(|| self.descriptor.clone()))
    }
}

struct PassingAdmission;
impl Admission for PassingAdmission {
    fn decide(
        &self,
        proposal: &Proposal,
        _: &CapabilityDescriptor,
        _: SteeringGeneration,
    ) -> HostResult<Decision> {
        Ok(Decision::Proceed {
            final_input: proposal.input.clone(),
            intervention: None,
        })
    }
}

struct Provider {
    calls: Arc<AtomicUsize>,
}

impl CapabilityProvider for Provider {
    fn execute(&self, request: BoundRequest) -> HostResult<ProviderOutcome> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(ProviderOutcome {
            value: json!({"name":request.final_input["name"]}),
            receipt: Some(json!({"ok":true})),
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

struct Projector;
impl ResultProjector for Projector {
    fn project(&self, outcome: ProviderOutcome, _: u64) -> HostResult<DeliveredProjection> {
        Ok(DeliveredProjection {
            value: outcome.value,
            capture_id: None,
            truncated: false,
        })
    }
}

fn root(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("cardo-agent-{name}-{}", Uuid::new_v4()));
    fs::create_dir_all(&path).unwrap();
    path
}

fn descriptor() -> CapabilityDescriptor {
    CapabilityDescriptor {
        id: CapabilityId {
            name: "test.write".into(),
            version: 1,
        },
        namespace: None,
        title: "test".into(),
        input_schema: json!({"type":"object","properties":{"name":{"type":"string"}},"required":["name"],"additionalProperties":false}),
        output_schema: json!({"type":"object","properties":{"name":{"type":"string"}},"required":["name"],"additionalProperties":false}),
        target_kind: TargetKind::External,
        effect_kind: EffectKind::ExternalEffect,
        provider: ProviderBinding {
            provider_id: "test".into(),
            generation: 1,
        },
        cancellation: Cancellation::Unsupported,
        reconciliation: ReconciliationKind::ReceiptLookup,
        max_input_bytes: INLINE_PAYLOAD_LIMIT,
        max_output_bytes: INLINE_PAYLOAD_LIMIT,
        delegated_dispatch: DelegatedDispatch::Serial,
    }
}

fn proposal() -> Proposal {
    Proposal {
        caller: CallerContext {
            workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
            caller_id: CallerId::parse("caller:direct").unwrap(),
            actor_id: None,
            actor_instance_id: None,
            assignment_id: None,
            turn_id: None,
            call_id: None,
            steering_generation: SteeringGeneration(0),
        },
        capability: descriptor().id,
        target: CommandTarget::External {
            provider_id: "test".into(),
            locator: "note".into(),
            observed_generation: None,
        },
        input: json!({"name":"note"}),
    }
}

fn executor(path: &Path, admission: Arc<dyn Admission>, calls: Arc<AtomicUsize>) -> HostExecutor {
    let descriptor = descriptor();
    HostExecutor::open(
        path,
        test_configuration(descriptor.provider.clone()),
        Arc::new(Catalog { descriptor }),
        admission,
        Box::new(Provider { calls }),
        Arc::new(Projector),
    )
    .unwrap()
}

fn fact<'a>(record: &'a ActionRecord, field: &str) -> &'a PayloadFact {
    record
        .payload_facts
        .iter()
        .find(|fact| fact.field == field)
        .unwrap()
}

fn test_configuration(provider: ProviderBinding) -> HostConfiguration {
    HostConfiguration {
        workspace_id: WorkspaceId::parse("workspace:test").unwrap(),
        actor_instance_id: None,
        turn_id: None,
        provider,
    }
}
