use cardo_core::document::{CoreDomain, CoreEdit};
use cardo_core::doms::Node;
use cardo_core::schema::{BooleanSchema, ObjectSchema, Schema};
use cardo_core::{
    Format, NodeTypeDeclaration, OperationDeclaration, OperationKind, ProviderDeclarations, Refusal,
};
use cardo_execution::worker::WorkerConfiguration;
use cardo_runtime::core_adapter::{CoreAdapter, OperationBinding, OperationResult};
use cardo_runtime::service::*;
use crossbeam_channel::Sender;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

struct NoWork;
impl WorkExecutor for NoWork {
    fn start(&self, _: WorkRequest, _: Sender<WorkCompletion>) -> Result<(), ExecutorFailure> {
        Err(ExecutorFailure {
            code: "unexpected_work".into(),
            message: "no async work".into(),
        })
    }
    fn cancel(&self, _: WorkId) -> Result<ExecutionCancel, ExecutorFailure> {
        Ok(ExecutionCancel::Unsupported)
    }
}
struct Lifecycle;
impl LifecycleParticipant for Lifecycle {
    fn request(
        &mut self,
        request: LifecycleRequest,
        completion: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
    ) -> Result<(), LifecycleFailure> {
        let result = match request {
            LifecycleRequest::Stop { .. } => LifecycleCompletion::Stopped(ParticipantStopped {
                retired_generation: 1,
                settled: vec![],
                cancelled: vec![],
                uncertain: vec![],
            }),
            LifecycleRequest::ResetActor => LifecycleCompletion::Reset(ActorResetReport {
                retired_generation: 1,
                active_generation: 2,
                settled: vec![],
                cancelled: vec![],
                uncertain: vec![],
            }),
        };
        completion.send(Ok(result)).expect("lifecycle receiver");
        Ok(())
    }
    fn join(self: Box<Self>) -> Result<(), LifecycleFailure> {
        Ok(())
    }
}

fn object(fields: &[(&str, Schema)]) -> Schema {
    Schema::Object(ObjectSchema {
        fields: fields
            .iter()
            .map(|(name, schema)| ((*name).into(), schema.clone()))
            .collect(),
        required: vec![],
        nullable: Vec::new(),
    })
}
fn command(operation: &str, arguments: Value) -> Request {
    Request::Command(CommandRequest::Unguarded(KernelCommand {
        operation: operation.into(),
        arguments,
        persistence: None,
        cause: None,
    }))
}
fn call(client: &KernelClient, operation: &str, arguments: Value) -> CommandOutcome {
    call_request(client, command(operation, arguments))
}
fn call_request(client: &KernelClient, request: Request) -> CommandOutcome {
    let result = client
        .request(request)
        .expect("admitted")
        .reply
        .recv()
        .expect("reply");
    match result.outcome {
        RequestOutcome::Command(outcome) => outcome,
        _ => panic!("wrong reply"),
    }
}
fn value(outcome: CommandOutcome) -> Value {
    match outcome {
        CommandOutcome::Succeeded { value } => value,
        other => panic!("expected success: {other:?}"),
    }
}
fn refusal_code(outcome: CommandOutcome) -> String {
    match outcome {
        CommandOutcome::Refused { failure } => failure.code,
        other => panic!("expected refusal: {other:?}"),
    }
}

#[test]
fn two_documents_bindings_process_worker_timeout_and_events() {
    let mut adapter = CoreAdapter::<CoreDomain>::new(
        || CoreDomain,
        |wire| {
            if wire == json!([]) {
                Ok(Vec::<CoreEdit>::new())
            } else {
                Err(Refusal::invalid(
                    "edits_invalid",
                    "expected empty edit batch",
                ))
            }
        },
        Duration::from_millis(50),
    )
    .with_format(Format::new("demo", 1));
    adapter
        .bind(OperationBinding {
            name: "demo.native".into(),
            provider: "demo".into(),
            declaration: (),
            handler: Box::new(|doc, _, _| {
                Ok(OperationResult::write(
                    json!({"before": doc.revision()}),
                    vec![],
                ))
            }),
        })
        .expect("binding");
    adapter
        .bind(OperationBinding {
            name: "demo.refuse".into(),
            provider: "demo".into(),
            declaration: (),
            handler: Box::new(|_, _, _| {
                Err(Refusal::invalid("handler_refused", "requested refusal"))
            }),
        })
        .expect("refusal binding");
    adapter
        .bind(OperationBinding {
            name: "demo.create".into(),
            provider: "demo".into(),
            declaration: (),
            handler: Box::new(|_, _, args| {
                let reject = args["reject"].as_bool().unwrap_or(false);
                let node = Node::new(
                    if reject {
                        "node-rejected"
                    } else {
                        "node-accepted"
                    },
                    "demo.node",
                    1,
                    "demo",
                    json!({"reject": reject}),
                );
                Ok(OperationResult::write(
                    json!({}),
                    vec![CoreEdit::Create(node)],
                ))
            }),
        })
        .expect("create binding");
    let worker_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("examples");
    for provider in ["demo", "crash", "cancel"] {
        adapter.worker(
            provider,
            WorkerConfiguration {
                executable: "python3".into(),
                module: "cardo_test_worker".into(),
                python_path: worker_dir.to_string_lossy().into_owned(),
            },
        );
    }
    let owner = RuntimeOwner::start(
        adapter,
        Arc::new(NoWork),
        Box::new(Lifecycle),
        RuntimeConfig {
            command_capacity: 32,
            subscription_capacity: 2,
            subscription_bytes: cardo_runtime::service::DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(32).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    let client = owner.client(ClientRole::Tui);
    let mut provider = ProviderDeclarations::new("demo", "1");
    provider.node_types.push(NodeTypeDeclaration {
        description: String::new(),
        hints: Default::default(),
        edits: Default::default(),
        attachable: None,
        name: "demo.node".into(),
        schema_version: 1,
        family: None,
        payload: object(&[("reject", Schema::Boolean(BooleanSchema::default()))]),
        capabilities: vec![],
        ports: BTreeMap::new(),
        parents: BTreeMap::new(),
        root: true,
        validate: true,
        natural_key: Vec::new(),
        observation: false,
        live_until: None,
    });
    provider.operations = vec![
        OperationDeclaration {
            idempotency: None,
            reports_catch_up: false,
            effect: Default::default(),
            fences: Default::default(),
            description: String::new(),
            name: "demo.native".into(),
            kind: OperationKind::Command,
            writes: Vec::new(),
            source: None,
            input: object(&[]),
            output: object(&[("before", Schema::Integer(Default::default()))]),
        },
        OperationDeclaration {
            idempotency: None,
            reports_catch_up: false,
            effect: Default::default(),
            fences: Default::default(),
            description: String::new(),
            name: "demo.extension".into(),
            kind: OperationKind::Command,
            writes: Vec::new(),
            source: None,
            input: object(&[
                ("pause", Schema::Boolean(BooleanSchema::default())),
                ("stale", Schema::Boolean(BooleanSchema::default())),
            ]),
            output: object(&[]),
        },
        OperationDeclaration {
            idempotency: None,
            reports_catch_up: false,
            effect: Default::default(),
            fences: Default::default(),
            description: String::new(),
            name: "demo.refuse".into(),
            kind: OperationKind::Command,
            writes: Vec::new(),
            source: None,
            input: object(&[]),
            output: object(&[]),
        },
        OperationDeclaration {
            idempotency: None,
            reports_catch_up: false,
            effect: Default::default(),
            fences: Default::default(),
            description: String::new(),
            name: "demo.create".into(),
            kind: OperationKind::Command,
            writes: Vec::new(),
            source: None,
            input: object(&[("reject", Schema::Boolean(BooleanSchema::default()))]),
            output: object(&[]),
        },
    ];
    value(call(&client, "registry.enable", provider.to_json()));
    let mut crash = ProviderDeclarations::new("crash", "1");
    crash.operations.push(OperationDeclaration {
        idempotency: None,
        reports_catch_up: false,
        effect: Default::default(),
        fences: Default::default(),
        description: String::new(),
        name: "demo.crash".into(),
        kind: OperationKind::Command,
        writes: Vec::new(),
        source: None,
        input: object(&[]),
        output: object(&[]),
    });
    value(call(&client, "registry.enable", crash.to_json()));
    let mut cancel_provider = ProviderDeclarations::new("cancel", "1");
    cancel_provider.operations.push(OperationDeclaration {
        idempotency: None,
        reports_catch_up: false,
        effect: Default::default(),
        fences: Default::default(),
        description: String::new(),
        name: "demo.cancel".into(),
        kind: OperationKind::Command,
        writes: Vec::new(),
        source: None,
        input: object(&[
            ("pause", Schema::Boolean(BooleanSchema::default())),
            ("marker", Schema::String(Default::default())),
        ]),
        output: object(&[]),
    });
    let generation =
        value(call(&client, "registry.enable", cancel_provider.to_json()))["generation"]
            .as_u64()
            .unwrap();
    let discovered = value(call(&client, "registry.discover", json!({})));
    assert_eq!(discovered["wire"], 2);
    let declared = discovered["operations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|operation| operation["provider"] != "cardo")
        .count();
    assert_eq!(declared, 6);
    let first = value(call(
        &client,
        "document.open",
        json!({"document_id":"one", "durability":{"mode":"explicit_save"}}),
    ));
    let second = value(call(
        &client,
        "document.open",
        json!({"document_id":"two", "durability":{"mode":"explicit_save"}}),
    ));
    assert_ne!(first["session"], second["session"]);
    let mut subscription = client.subscribe().expect("subscribe");
    assert_eq!(subscription.initial().documents.len(), 2);
    assert_eq!(
        value(call(
            &client,
            "demo.native",
            json!({"document_id":"one", "target":"current"})
        )),
        json!({"before":0})
    );
    assert_eq!(
        value(call(
            &client,
            "demo.native",
            json!({"document_id":"two", "target":"current"})
        )),
        json!({"before":0})
    );
    let stale = TargetFence {
        document_id: Some("one".into()),
        session_token: first["session"].as_str().map(str::to_owned),
        expected_revision: Some(0),
        host_incarnation: subscription.initial().host_incarnation,
        reads: None,
    };
    assert_eq!(
        refusal_code(call_request(
            &client,
            Request::Command(CommandRequest::Guarded {
                fence: stale.clone(),
                command: KernelCommand {
                    operation: "demo.native".into(),
                    arguments: json!({}),
                    persistence: None,
                    cause: None,
                }
            })
        )),
        "stale_revision"
    );
    assert_eq!(
        refusal_code(call_request(
            &client,
            Request::Command(CommandRequest::Guarded {
                fence: stale,
                command: KernelCommand {
                    operation: "demo.native".into(),
                    arguments: json!({"document_id":"two"}),
                    persistence: None,
                    cause: None,
                }
            })
        )),
        "cross_document_batch"
    );
    assert_eq!(
        refusal_code(call(
            &client,
            "demo.native",
            json!({"document_id":"absent", "target":"current"})
        )),
        "document_unknown"
    );
    assert_eq!(
        refusal_code(call(
            &client,
            "demo.native",
            json!({"document_id":"one", "target":"current", "extra":1})
        )),
        "input_schema"
    );
    assert_eq!(
        refusal_code(call(
            &client,
            "demo.refuse",
            json!({"document_id":"one", "target":"current"})
        )),
        "handler_refused"
    );
    assert_eq!(
        refusal_code(call(
            &client,
            "demo.extension",
            json!({"document_id":"one", "target":"current", "stale":true})
        )),
        "registry_generation_moved"
    );
    assert_eq!(
        refusal_code(call(
            &client,
            "demo.crash",
            json!({"document_id":"two", "target":"current"})
        )),
        "runtime_transport_failed"
    );
    let marker =
        std::env::temp_dir().join(format!("cardo-runtime-cancel-{}.txt", uuid::Uuid::new_v4()));
    let pending = client
        .request(command(
            "demo.cancel",
            json!({"document_id":"two", "target":"current", "pause":true, "marker":marker}),
        ))
        .expect("cancel target admitted");
    for _ in 0..100 {
        if marker.exists() {
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(marker.exists(), "worker call started");
    let cancel = client.cancel(pending.command_id).expect("cancel admitted");
    match pending
        .reply
        .recv()
        .expect("cancelled command reply")
        .outcome
    {
        RequestOutcome::Command(CommandOutcome::Refused { failure }) => {
            assert_eq!(failure.code, "cancelled")
        }
        other => panic!("expected clean cancellation: {other:?}"),
    }
    assert!(matches!(
        cancel.reply.recv().expect("cancel reply").outcome,
        RequestOutcome::Cancel(CancelOutcome::Suppressed { .. })
    ));
    std::fs::remove_file(&marker).expect("remove cancel marker");
    let result = value(call(
        &client,
        "demo.extension",
        json!({"document_id":"one", "target":"current"}),
    ));
    assert_eq!(result, json!({}));
    assert_eq!(
        refusal_code(call(
            &client,
            "demo.create",
            json!({"document_id":"one", "target":"current", "reject":true})
        )),
        "extension_validation_refused"
    );
    value(call(
        &client,
        "demo.create",
        json!({"document_id":"one", "target":"current", "reject":false}),
    ));
    let before_timeout = client.snapshot().unwrap().documents["two"].revision;
    assert_eq!(
        refusal_code(call(
            &client,
            "demo.extension",
            json!({"document_id":"two", "target":"current", "pause":true})
        )),
        "resource_currentness_unavailable"
    );
    let snapshot = client.snapshot().unwrap();
    assert_eq!(snapshot.documents["one"].revision, 3);
    assert_eq!(snapshot.documents["two"].revision, before_timeout);
    assert_eq!(snapshot.registry_generation, generation);
    let path =
        std::env::temp_dir().join(format!("cardo-runtime-test-{}.json", uuid::Uuid::new_v4()));
    value(call(
        &client,
        "document.save",
        json!({"document_id":"one", "path":path}),
    ));
    value(call(
        &client,
        "document.close",
        json!({"document_id":"one"}),
    ));
    assert_eq!(
        refusal_code(call(
            &client,
            "demo.native",
            json!({"document_id":"one", "target":"current"})
        )),
        "document_unknown"
    );
    let reopened = value(call(
        &client,
        "document.open",
        json!({"document_id":"one", "source":path, "durability":{"mode":"explicit_save"}}),
    ));
    assert_eq!(reopened["revision"], json!(3));
    assert_ne!(reopened["session"], first["session"]);
    std::fs::remove_file(&path).expect("remove explicit save");
    let commit_path = std::env::temp_dir().join(format!(
        "cardo-runtime-commit-{}.json",
        uuid::Uuid::new_v4()
    ));
    value(call(
        &client,
        "document.open",
        json!({"document_id":"durable", "durability":{"mode":"per_commit", "path":commit_path}}),
    ));
    value(call(
        &client,
        "demo.native",
        json!({"document_id":"durable", "target":"current"}),
    ));
    assert!(commit_path.exists());
    std::fs::remove_file(&commit_path).expect("remove per-commit save");
    let mut saw_receipt = false;
    for _ in 0..20 {
        match subscription.recv().expect("event") {
            Observation::Change(change) if change.change.kind == ChangeKind::Receipt => {
                saw_receipt = true;
                break;
            }
            Observation::Lagged { .. } => {
                assert_eq!(subscription.resync().unwrap().documents.len(), 3);
                break;
            }
            _ => {}
        }
    }
    assert!(saw_receipt || subscription.resync().unwrap().documents.len() == 3);
    let mut ordered = client.subscribe().expect("ordered subscription");
    value(call(
        &client,
        "demo.native",
        json!({"document_id":"two", "target":"current"}),
    ));
    let receipt_event = ordered.recv().expect("receipt event");
    let settled_event = ordered.recv().expect("settled event");
    match (receipt_event, settled_event) {
        (Observation::Change(receipt), Observation::Change(settled)) => {
            assert_eq!(receipt.change.kind, ChangeKind::Receipt);
            assert_eq!(settled.change.kind, ChangeKind::ResultSettled);
            assert!(receipt.seq < settled.seq);
            assert_eq!(ordered.cursor(), settled.seq);
        }
        _ => panic!("receipt and settled result must be ordered"),
    }
    println!(
        "two docs: one rev {}, two rev {}; worker timeout refused; explicit and per-commit saves passed; event cursor {}",
        snapshot.documents["one"].revision, snapshot.documents["two"].revision, snapshot.cursor
    );
    drop(subscription);
    owner.join().expect("owner joins");
}

fn lane_runtime() -> (RuntimeOwner, KernelClient, ProviderDeclarations) {
    let mut adapter = CoreAdapter::<CoreDomain>::new(
        || CoreDomain,
        |wire| {
            if wire == json!([]) {
                Ok(Vec::<CoreEdit>::new())
            } else {
                Err(Refusal::invalid("edits_invalid", "expected empty edits"))
            }
        },
        Duration::from_secs(2),
    );
    adapter
        .bind(OperationBinding {
            name: "demo.native".into(),
            provider: "demo".into(),
            declaration: (),
            handler: Box::new(|doc, _, _| {
                Ok(OperationResult::write(
                    json!({"before": doc.revision()}),
                    vec![],
                ))
            }),
        })
        .unwrap();
    adapter
        .bind(OperationBinding {
            name: "demo.create".into(),
            provider: "demo".into(),
            declaration: (),
            handler: Box::new(|_, _, args| {
                Ok(OperationResult::write(
                    json!({}),
                    vec![CoreEdit::Create(Node::new(
                        "slow-node",
                        "demo.node",
                        1,
                        "demo",
                        args,
                    ))],
                ))
            }),
        })
        .unwrap();
    let worker_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("examples");
    adapter.worker(
        "demo",
        WorkerConfiguration {
            executable: "python3".into(),
            module: "cardo_test_worker".into(),
            python_path: worker_dir.to_string_lossy().into_owned(),
        },
    );
    let owner = RuntimeOwner::start(
        adapter,
        Arc::new(NoWork),
        Box::new(Lifecycle),
        RuntimeConfig {
            command_capacity: 32,
            subscription_capacity: 32,
            subscription_bytes: cardo_runtime::service::DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(32).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    let client = owner.client(ClientRole::Tui);
    let mut provider = ProviderDeclarations::new("demo", "1");
    provider.node_types.push(NodeTypeDeclaration {
        description: String::new(),
        hints: Default::default(),
        edits: Default::default(),
        attachable: None,
        name: "demo.node".into(),
        schema_version: 1,
        family: None,
        payload: object(&[
            ("pause", Schema::Boolean(Default::default())),
            ("marker", Schema::String(Default::default())),
        ]),
        capabilities: vec![],
        ports: BTreeMap::new(),
        parents: BTreeMap::new(),
        root: true,
        validate: true,
        natural_key: Vec::new(),
        observation: false,
        live_until: None,
    });
    provider.operations = vec![
        OperationDeclaration {
            idempotency: None,
            reports_catch_up: false,
            effect: Default::default(),
            fences: Default::default(),
            description: String::new(),
            name: "demo.native".into(),
            kind: OperationKind::Command,
            writes: Vec::new(),
            source: None,
            input: object(&[]),
            output: object(&[("before", Schema::Integer(Default::default()))]),
        },
        OperationDeclaration {
            idempotency: None,
            reports_catch_up: false,
            effect: Default::default(),
            fences: Default::default(),
            description: String::new(),
            name: "demo.create".into(),
            kind: OperationKind::Command,
            writes: Vec::new(),
            source: None,
            input: object(&[
                ("pause", Schema::Boolean(Default::default())),
                ("marker", Schema::String(Default::default())),
            ]),
            output: object(&[]),
        },
        OperationDeclaration {
            idempotency: None,
            reports_catch_up: false,
            effect: Default::default(),
            fences: Default::default(),
            description: String::new(),
            name: "demo.extension".into(),
            kind: OperationKind::Command,
            writes: Vec::new(),
            source: None,
            input: object(&[
                ("pause", Schema::Boolean(Default::default())),
                ("marker", Schema::String(Default::default())),
            ]),
            output: object(&[]),
        },
    ];
    value(call(&client, "registry.enable", provider.to_json()));
    for id in ["A", "B"] {
        value(call(
            &client,
            "document.open",
            json!({"document_id": id, "durability": {"mode": "explicit_save"}}),
        ));
    }
    (owner, client, provider)
}

fn wait_for_marker(path: &std::path::Path) {
    for _ in 0..1000 {
        if path.exists() {
            return;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    panic!("process worker did not start: {}", path.display());
}

fn receipt_latency(subscription: &mut Subscription, started: std::time::Instant) -> Duration {
    loop {
        match subscription.recv().expect("event") {
            Observation::Change(change) if change.change.kind == ChangeKind::Receipt => {
                return started.elapsed();
            }
            Observation::Lagged { .. } => panic!("unexpected event lag"),
            _ => {}
        }
    }
}

#[test]
fn parked_lane_keeps_other_document_live_and_reloads_refuse() {
    use std::time::Instant;
    let (owner, client, mut provider) = lane_runtime();
    let mut baseline_events = client.subscribe().unwrap();
    let baseline_start = Instant::now();
    value(call(
        &client,
        "demo.native",
        json!({"document_id":"B", "target":"current"}),
    ));
    let idle_commit = baseline_start.elapsed();
    let idle_event = receipt_latency(&mut baseline_events, baseline_start);
    drop(baseline_events);

    let marker = std::env::temp_dir().join(format!("cardo-lane-{}.txt", uuid::Uuid::new_v4()));
    let a = client
        .request(command(
            "demo.create",
            json!({"document_id":"A", "target":"current", "pause":true, "marker":marker}),
        ))
        .unwrap();
    wait_for_marker(&marker);
    let mut events = client.subscribe().unwrap();
    let b_start = Instant::now();
    value(call(
        &client,
        "demo.native",
        json!({"document_id":"B", "target":"current"}),
    ));
    let parked_commit = b_start.elapsed();
    let parked_event = receipt_latency(&mut events, b_start);
    assert!(
        parked_commit < Duration::from_millis(300),
        "B commit blocked by A: {parked_commit:?}"
    );
    assert!(
        parked_event < Duration::from_millis(300),
        "B event blocked by A: {parked_event:?}"
    );
    let same_provider_start = Instant::now();
    let b_extension = client
        .request(command(
            "demo.extension",
            json!({"document_id":"B", "target":"current"}),
        ))
        .unwrap();
    let current = client
        .request(command(
            "demo.native",
            json!({"document_id":"A", "target":"current"}),
        ))
        .unwrap();
    let stale = client
        .request(Request::Command(CommandRequest::Guarded {
            fence: TargetFence {
                document_id: Some("A".into()),
                session_token: Some(
                    client.snapshot().unwrap().documents["A"]
                        .session_token
                        .clone(),
                ),
                expected_revision: Some(0),
                host_incarnation: client.snapshot().unwrap().host_incarnation,
                reads: None,
            },
            command: KernelCommand {
                operation: "demo.native".into(),
                arguments: json!({}),
                persistence: None,
                cause: None,
            },
        }))
        .unwrap();
    assert!(matches!(
        b_extension.reply.recv().unwrap().outcome,
        RequestOutcome::Command(CommandOutcome::Succeeded { .. })
    ));
    let same_provider = same_provider_start.elapsed();
    assert!(
        same_provider > Duration::from_millis(500),
        "same provider was not serialized: {same_provider:?}"
    );
    assert!(matches!(
        a.reply.recv().unwrap().outcome,
        RequestOutcome::Command(CommandOutcome::Succeeded { .. })
    ));
    assert!(matches!(
        current.reply.recv().unwrap().outcome,
        RequestOutcome::Command(CommandOutcome::Succeeded { .. })
    ));
    assert!(
        matches!(stale.reply.recv().unwrap().outcome, RequestOutcome::Command(CommandOutcome::Refused { failure }) if failure.code == "stale_revision")
    );
    assert_eq!(client.snapshot().unwrap().documents["A"].revision, 2);
    std::fs::remove_file(&marker).unwrap();

    let marker = std::env::temp_dir().join(format!("cardo-reload-{}.txt", uuid::Uuid::new_v4()));
    let before = client.snapshot().unwrap().documents["A"].revision;
    let mut reload_events = client.subscribe().unwrap();
    let operation = client
        .request(command(
            "demo.extension",
            json!({"document_id":"A", "target":"current", "pause":true, "marker":marker}),
        ))
        .unwrap();
    wait_for_marker(&marker);
    provider.version = "2".into();
    value(call(&client, "registry.reload", provider.to_json()));
    assert!(
        matches!(operation.reply.recv().unwrap().outcome, RequestOutcome::Command(CommandOutcome::Refused { failure }) if failure.code == "registry_generation_moved")
    );
    assert_eq!(client.snapshot().unwrap().documents["A"].revision, before);
    for expected in [ChangeKind::RegistryChanged, ChangeKind::ResultSettled] {
        assert!(
            matches!(reload_events.recv(), Some(Observation::Change(change)) if change.change.kind == expected)
        );
    }
    std::fs::remove_file(&marker).unwrap();
    println!(
        "idle B commit={idle_commit:?} event={idle_event:?}; parked B commit={parked_commit:?} event={parked_event:?}; same-provider B extension={same_provider:?}; reload refused without receipt"
    );
    owner.join().unwrap();
}

/// The caller uses the same receive path for changes and disconnected queues.
fn selected_observation(subscription: &mut Subscription) -> Option<Observation> {
    let deadline = crossbeam_channel::after(Duration::from_secs(5));
    let received = crossbeam_channel::select! {
        recv(subscription.receiver()) -> received => received,
        recv(deadline) -> _ => panic!("subscription did not become ready"),
    };
    subscription.complete_recv(received)
}

#[test]
fn select_subscription_preserves_cursor_lag_close_and_caller_deadlines() {
    let (owner, client, _) = lane_runtime();
    let mut subscription = client.subscribe().unwrap();
    let (wake, wakes) = crossbeam_channel::bounded(1);
    wake.send(()).unwrap();
    let deadline = crossbeam_channel::at(std::time::Instant::now() + Duration::from_secs(5));
    crossbeam_channel::select! {
        recv(subscription.receiver()) -> _ => panic!("quiet subscription became ready"),
        recv(wakes) -> result => result.unwrap(),
        recv(deadline) -> _ => panic!("caller wake was missed"),
    }
    let deadline = crossbeam_channel::at(std::time::Instant::now());
    crossbeam_channel::select! {
        recv(subscription.receiver()) -> _ => panic!("quiet subscription became ready"),
        recv(wakes) -> _ => panic!("caller wake repeated"),
        recv(deadline) -> result => { result.unwrap(); },
    }
    // More commands than queue slots, with no subscription reads.
    for _ in 0..40 {
        value(call(
            &client,
            "demo.native",
            json!({"document_id":"B", "target":"current"}),
        ));
    }
    let mut changes = 0;
    let mut lagged = 0;
    while let Some(observation) = selected_observation(&mut subscription) {
        match observation {
            Observation::Change(change) => {
                changes += 1;
                assert_eq!(subscription.cursor(), change.seq);
            }
            Observation::Lagged { .. } => lagged += 1,
            Observation::Closed { .. } => panic!("overflow must report lag"),
        }
    }
    assert!(changes > 0);
    assert_eq!(lagged, 1);
    assert!(
        selected_observation(&mut subscription).is_none(),
        "lag repeats"
    );
    let mut kept = client.subscribe().unwrap();
    owner.join().expect("owner stops");
    let mut closed = 0;
    while let Some(observation) = selected_observation(&mut kept) {
        if matches!(observation, Observation::Closed { .. }) {
            closed += 1;
        }
    }
    assert_eq!(closed, 1);
}
