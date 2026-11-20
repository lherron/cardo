use cardo_core::graph::{CoreEdit, CoreRules};
use cardo_core::graph_data::Node;
use cardo_core::schema::{BooleanSchema, ObjectSchema, Schema};
use cardo_core::{
    Format, NodeTypeDeclaration, OperationDeclaration, OperationKind, ProviderDeclarations, Refusal,
};
use cardo_execution::interpreter::Pin;
use cardo_execution::worker::WorkerConfiguration;
use cardo_runtime::core_adapter::{CoreAdapter, OperationBinding, OperationResult};
use cardo_runtime::service::*;
use crossbeam_channel::Sender;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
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
        description: String::new(),
    })
}
fn command(operation: &str, arguments: Value) -> Request {
    Request::Command(CommandRequest::Unguarded(KernelCommand {
        provider_directory: None,
        connection: None,
        caller: None,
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
fn two_graphs_bindings_process_worker_timeout_and_events() {
    let mut adapter = CoreAdapter::<CoreRules>::new(
        || CoreRules,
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
        adapter.worker(provider, test_worker(&worker_dir));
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
        metadata: None,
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
            errors: Vec::new(),
            replaces: Vec::new(),
            long: false,
            timeout: None,
            idempotency: None,
            reports_catch_up: false,
            holds: false,
            effect: Default::default(),
            fences: Default::default(),
            description: String::new(),
            name: "demo.native".into(),
            kind: OperationKind::Command,
            writes: Vec::new(),
            source: None,
            input: object(&[]),
            output: object(&[("before", Schema::Integer(Default::default()))]),
            examples: Vec::new(),
        },
        OperationDeclaration {
            errors: Vec::new(),
            replaces: Vec::new(),
            long: false,
            timeout: None,
            idempotency: None,
            reports_catch_up: false,
            holds: false,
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
            examples: Vec::new(),
        },
        OperationDeclaration {
            errors: Vec::new(),
            replaces: Vec::new(),
            long: false,
            timeout: None,
            idempotency: None,
            reports_catch_up: false,
            holds: false,
            effect: Default::default(),
            fences: Default::default(),
            description: String::new(),
            name: "demo.refuse".into(),
            kind: OperationKind::Command,
            writes: Vec::new(),
            source: None,
            input: object(&[]),
            output: object(&[]),
            examples: Vec::new(),
        },
        OperationDeclaration {
            errors: Vec::new(),
            replaces: Vec::new(),
            long: false,
            timeout: None,
            idempotency: None,
            reports_catch_up: false,
            holds: false,
            effect: Default::default(),
            fences: Default::default(),
            description: String::new(),
            name: "demo.create".into(),
            kind: OperationKind::Command,
            writes: Vec::new(),
            source: None,
            input: object(&[("reject", Schema::Boolean(BooleanSchema::default()))]),
            output: object(&[]),
            examples: Vec::new(),
        },
    ];
    value(call(&client, "registry.enable", provider.to_json()));
    let mut crash = ProviderDeclarations::new("crash", "1");
    crash.operations.push(OperationDeclaration {
        errors: Vec::new(),
        replaces: Vec::new(),
        long: false,
        timeout: None,
        idempotency: None,
        reports_catch_up: false,
        holds: false,
        effect: Default::default(),
        fences: Default::default(),
        description: String::new(),
        name: "demo.crash".into(),
        kind: OperationKind::Command,
        writes: Vec::new(),
        source: None,
        input: object(&[]),
        output: object(&[]),
        examples: Vec::new(),
    });
    value(call(&client, "registry.enable", crash.to_json()));
    let mut cancel_provider = ProviderDeclarations::new("cancel", "1");
    cancel_provider.operations.push(OperationDeclaration {
        errors: Vec::new(),
        replaces: Vec::new(),
        long: false,
        timeout: None,
        idempotency: None,
        reports_catch_up: false,
        holds: false,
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
        examples: Vec::new(),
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
    assert_eq!(subscription.initial().graphs.len(), 2);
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
        graph_id: Some("one".into()),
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
                    provider_directory: None,
                    connection: None,
                    caller: None,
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
                    provider_directory: None,
                    connection: None,
                    caller: None,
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
    let before_timeout = client.snapshot().unwrap().graphs["two"].revision;
    assert_eq!(
        refusal_code(call(
            &client,
            "demo.extension",
            json!({"document_id":"two", "target":"current", "pause":true})
        )),
        "resource_currentness_unavailable"
    );
    let snapshot = client.snapshot().unwrap();
    assert_eq!(snapshot.graphs["one"].revision, 3);
    assert_eq!(snapshot.graphs["two"].revision, before_timeout);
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
                assert_eq!(subscription.resync().unwrap().graphs.len(), 3);
                break;
            }
            _ => {}
        }
    }
    assert!(saw_receipt || subscription.resync().unwrap().graphs.len() == 3);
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
        snapshot.graphs["one"].revision, snapshot.graphs["two"].revision, snapshot.cursor
    );
    drop(subscription);
    owner.join().expect("owner joins");
}

fn lane_runtime() -> (RuntimeOwner, KernelClient, ProviderDeclarations) {
    let mut adapter = CoreAdapter::<CoreRules>::new(
        || CoreRules,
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
    adapter.worker("demo", test_worker(&worker_dir));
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
        metadata: None,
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
            errors: Vec::new(),
            replaces: Vec::new(),
            long: false,
            timeout: None,
            idempotency: None,
            reports_catch_up: false,
            holds: false,
            effect: Default::default(),
            fences: Default::default(),
            description: String::new(),
            name: "demo.native".into(),
            kind: OperationKind::Command,
            writes: Vec::new(),
            source: None,
            input: object(&[]),
            output: object(&[("before", Schema::Integer(Default::default()))]),
            examples: Vec::new(),
        },
        OperationDeclaration {
            errors: Vec::new(),
            replaces: Vec::new(),
            long: false,
            timeout: None,
            idempotency: None,
            reports_catch_up: false,
            holds: false,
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
            examples: Vec::new(),
        },
        OperationDeclaration {
            errors: Vec::new(),
            replaces: Vec::new(),
            long: false,
            timeout: None,
            idempotency: None,
            reports_catch_up: false,
            holds: false,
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
            examples: Vec::new(),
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
fn parked_lane_keeps_other_graph_live_and_reloads_refuse() {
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
                graph_id: Some("A".into()),
                session_token: Some(client.snapshot().unwrap().graphs["A"].session_token.clone()),
                expected_revision: Some(0),
                host_incarnation: client.snapshot().unwrap().host_incarnation,
                reads: None,
            },
            command: KernelCommand {
                provider_directory: None,
                connection: None,
                caller: None,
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
    assert_eq!(client.snapshot().unwrap().graphs["A"].revision, 2);
    std::fs::remove_file(&marker).unwrap();

    let marker = std::env::temp_dir().join(format!("cardo-reload-{}.txt", uuid::Uuid::new_v4()));
    let before = client.snapshot().unwrap().graphs["A"].revision;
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
    assert_eq!(client.snapshot().unwrap().graphs["A"].revision, before);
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

// T-12641: exercise real ingest calls, commits, stamps and the automatic clock
// sweep without a cascading reference that could hide parent-first deletion.
struct ExpiryWorker(Arc<std::sync::Mutex<Vec<Value>>>);
impl cardo_runtime::core_adapter::WorkerCall for ExpiryWorker {
    fn call(&mut self, _: &str, _: Value, _: Duration) -> Result<Value, DispatchFailure> {
        let mut batches = self.0.lock().unwrap();
        Ok(if batches.len() > 1 {
            batches.remove(0)
        } else {
            batches[0].clone()
        })
    }
    fn shutdown(&mut self) {}
}

fn expiry_upserts(until: &str) -> Vec<Value> {
    ["a", "b", "c"]
        .into_iter()
        .enumerate()
        .map(|(level, name)| {
            let mut edit = json!({"kind":"upsert", "type":format!("expiry.{name}"),
            "key":{"name":name}, "payload":{"name":name},
            "domain":{"live_until":until}});
            if level > 0 {
                let parent = ["a", "b"][level - 1];
                edit["hierarchies"] = json!({"expiry.lineage":{"parent":{
                "type":format!("expiry.{parent}"), "key":{"name":parent}}}});
            }
            edit
        })
        .collect()
}

fn expiry_status(client: &KernelClient) -> Value {
    value(call(
        client,
        "ingest.status",
        json!({"document_id":"expiry"}),
    ))["bindings"][0]
        .clone()
}

fn expiry_wait(client: &KernelClient, predicate: impl Fn(&Value) -> bool) -> Value {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let status = expiry_status(client);
        if predicate(&status) || !status["last_error"].is_null() {
            return status;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "expiry wait: {status}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn expiry_case(class: &str) {
    use std::sync::atomic::{AtomicU64, Ordering};
    let now = Arc::new(AtomicU64::new(1000));
    let clock = now.clone();
    let batches = Arc::new(std::sync::Mutex::new(vec![
        json!({"cursor":1, "edits":expiry_upserts("1970-01-01T00:00:02Z"), "more":false}),
        json!({"cursor":1, "edits":[], "more":false}),
    ]));
    let worker_batches = batches.clone();
    let mut adapter = CoreAdapter::<CoreRules>::new(
        || CoreRules,
        |_| Ok(Vec::<CoreEdit>::new()),
        Duration::from_secs(2),
    )
    .with_format(Format::new("expiry", 1))
    .with_clock(Arc::new(move || {
        std::time::UNIX_EPOCH + Duration::from_millis(clock.load(Ordering::SeqCst))
    }));
    adapter.in_process_worker("expiry", move || {
        Box::new(ExpiryWorker(worker_batches.clone()))
    });
    let owner = RuntimeOwner::start(
        adapter,
        Arc::new(NoWork),
        Box::new(Lifecycle),
        RuntimeConfig {
            command_capacity: 32,
            subscription_capacity: 32,
            subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(32).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    let client = owner.client(ClientRole::Tui);
    let text = json!({"kind":"string"});
    let types: Vec<Value> = ["a", "b", "c"].into_iter().enumerate().map(|(level, name)| {
        let mut ty = json!({"name":format!("expiry.{name}"), "schema_version":1,
            "family":"expiry", "root":true, "validate":false,
            "natural_key":["name"], "observation":true, "live_until":"live_until",
            "payload":{"kind":"object", "fields":{"name":text}, "required":["name"]}});
        if level > 0 {
            ty["parents"] = json!({"expiry.lineage":{"types":[format!("expiry.{}", ["a", "b"][level - 1])]}});
        }
        ty
    }).collect();
    value(call(
        &client,
        "registry.enable",
        json!({"provider":"expiry", "version":"1",
        "hierarchies":[{"name":"expiry.lineage"}],
        "node_families":[{"name":"expiry", "domain_attributes":{"kind":"object",
            "fields":{"source":text, "live_until":text}, "required":["source"]}}],
        "node_types":types,
        "operations":[{"name":"expiry.project", "kind":"ingest",
            "writes":["expiry.a", "expiry.b", "expiry.c"],
            "input":{"kind":"object", "fields":{}}, "output":{"kind":"object", "fields":{}}}]}),
    ));
    value(call(
        &client,
        "document.open",
        json!({"document_id":"expiry", "rebuildable":true,
        "durability":{"mode":"explicit_save"}}),
    ));
    value(call(
        &client,
        "ingest.attach",
        json!({"document_id":"expiry", "binding":"expiry",
        "operation":"expiry.project", "config":{}, "interval_ms":60000}),
    ));
    let initial = expiry_wait(&client, |status| status["cursor"] == 1);
    assert!(
        initial["last_error"].is_null(),
        "initial ingest setup: {initial}"
    );
    let path = std::env::temp_dir().join(format!("cardo-expiry-{}.json", uuid::Uuid::new_v4()));
    let nodes = || {
        value(call(
            &client,
            "document.save",
            json!({"document_id":"expiry", "path":path}),
        ));
        let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        saved["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|node| node["type"].as_str().unwrap().starts_with("expiry."))
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(nodes().len(), 3, "three-level setup committed");
    let status = if class == "sweep" {
        // No wake, event or new provider edits: the clock deadline triggers it.
        now.store(2001, Ordering::SeqCst);
        expiry_wait(&client, |status| status["live_until_next_ms"].is_null())
    } else {
        let mut edits = expiry_upserts("1970-01-01T00:00:00.500Z");
        if class == "split" {
            // Live HRC shape: the provider resends only the parent, expired,
            // then an unrelated live upsert; the sweep appends the expired
            // children after it, so no adjacent run holds the whole subtree.
            edits = vec![
                edits.remove(0),
                json!({"kind":"upsert", "type":"expiry.a", "key":{"name":"z"},
                "payload":{"name":"z"}, "domain":{"live_until":"1970-01-01T00:00:03Z"}}),
            ];
        }
        if class == "renewal" {
            // Only K expires; its renewed value must follow its remove.
            edits = vec![
                edits.pop().unwrap(),
                expiry_upserts("1970-01-01T00:00:03Z").pop().unwrap(),
            ];
        }
        *batches.lock().unwrap() = vec![
            json!({"cursor":2, "edits":edits, "more":false}),
            json!({"cursor":2, "edits":[], "more":false}),
        ];
        if class == "split" {
            // Only now are the swept children due, with the split batch queued.
            now.store(2001, Ordering::SeqCst);
        }
        value(call(
            &client,
            "ingest.wake",
            json!({"document_id":"expiry", "binding":"expiry"}),
        ));
        expiry_wait(&client, |status| status["cursor"] == 2)
    };
    let remaining = nodes();
    println!("expiry {class}: status={status}, nodes={remaining:?}");
    std::fs::remove_file(path).unwrap();
    assert!(
        status["last_error"].is_null(),
        "expiry {class} class: commit must succeed: {status}"
    );
    assert_eq!(
        remaining.len(),
        match class {
            "renewal" => 3,
            "split" => 1,
            _ => 0,
        },
        "expiry {class} class: expected live nodes"
    );
    if class == "renewal" {
        assert!(
            remaining.iter().any(|node| node["type"] == "expiry.c"
                && node["domain_attributes"]["live_until"] == "1970-01-01T00:00:03Z"),
            "expiry renewal class: renewed K survives"
        );
    }
    owner.join().unwrap();
}

#[test]
fn expiry_hierarchy_sweep() {
    expiry_case("sweep");
}
#[test]
fn expiry_hierarchy_expired_upserts() {
    expiry_case("expired_upserts");
}
#[test]
fn expiry_hierarchy_renewal() {
    expiry_case("renewal");
}
#[test]
fn expiry_hierarchy_split_parent_and_sweep() {
    expiry_case("split");
}

// Two bindings project the same natural key (HRC: a scope's home node and a
// stale session for it on a peer). Neither the peer's expired observation
// nor its explicit remove may delete the node the home binding holds.
struct OwnerWorker;
impl cardo_runtime::core_adapter::WorkerCall for OwnerWorker {
    fn call(&mut self, _: &str, input: Value, _: Duration) -> Result<Value, DispatchFailure> {
        Ok(if input["config"]["who"] == "home" {
            json!({"cursor":1, "edits":expiry_upserts("1970-01-01T00:00:09Z")[..2], "more":false})
        } else if input["cursor"].is_null() {
            // The peer's first pass: its stale copy, already expired.
            json!({"cursor":1, "edits":[expiry_upserts("1970-01-01T00:00:00.500Z")[0].clone()],
            "more":false})
        } else {
            // Its next pass retires the copy outright, as a full walk does.
            json!({"cursor":2, "edits":[{"kind":"remove_by_key", "type":"expiry.a",
            "key":{"name":"a"}}], "more":false})
        })
    }
    fn shutdown(&mut self) {}
}

#[test]
fn expired_upsert_leaves_another_bindings_node() {
    let mut adapter = CoreAdapter::<CoreRules>::new(
        || CoreRules,
        |_| Ok(Vec::<CoreEdit>::new()),
        Duration::from_secs(2),
    )
    .with_format(Format::new("expiry", 1))
    .with_clock(Arc::new(|| {
        std::time::UNIX_EPOCH + Duration::from_millis(1000)
    }));
    adapter.in_process_worker("expiry", || Box::new(OwnerWorker));
    let owner = RuntimeOwner::start(
        adapter,
        Arc::new(NoWork),
        Box::new(Lifecycle),
        RuntimeConfig {
            command_capacity: 32,
            subscription_capacity: 32,
            subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(32).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    let client = owner.client(ClientRole::Tui);
    let text = json!({"kind":"string"});
    let types: Vec<Value> = ["a", "b", "c"].into_iter().enumerate().map(|(level, name)| {
        let mut ty = json!({"name":format!("expiry.{name}"), "schema_version":1,
            "family":"expiry", "root":true, "validate":false,
            "natural_key":["name"], "observation":true, "live_until":"live_until",
            "payload":{"kind":"object", "fields":{"name":text}, "required":["name"]}});
        if level > 0 {
            ty["parents"] = json!({"expiry.lineage":{"types":[format!("expiry.{}", ["a", "b"][level - 1])]}});
        }
        ty
    }).collect();
    value(call(
        &client,
        "registry.enable",
        json!({"provider":"expiry", "version":"1",
        "hierarchies":[{"name":"expiry.lineage"}],
        "node_families":[{"name":"expiry", "domain_attributes":{"kind":"object",
            "fields":{"source":text, "live_until":text}, "required":["source"]}}],
        "node_types":types,
        "operations":[{"name":"expiry.project", "kind":"ingest",
            "writes":["expiry.a", "expiry.b", "expiry.c"],
            "input":{"kind":"object", "fields":{"who":text}}, "output":{"kind":"object", "fields":{}}}]}),
    ));
    value(call(
        &client,
        "document.open",
        json!({"document_id":"expiry", "rebuildable":true,
        "durability":{"mode":"explicit_save"}}),
    ));
    let status = |binding: &str| {
        value(call(
            &client,
            "ingest.status",
            json!({"document_id":"expiry"}),
        ))["bindings"]
            .as_array()
            .unwrap()
            .iter()
            .find(|b| b["binding"] == binding)
            .cloned()
            .unwrap()
    };
    let settle = |binding: &str| {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let s = status(binding);
            if s["cursor"] == 1 || !s["last_error"].is_null() {
                return s;
            }
            assert!(std::time::Instant::now() < deadline, "{binding}: {s}");
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    for who in ["home", "peer"] {
        value(call(
            &client,
            "ingest.attach",
            json!({"document_id":"expiry", "binding":who,
            "operation":"expiry.project", "config":{"who":who}, "interval_ms":60000}),
        ));
        let s = settle(who);
        assert!(s["last_error"].is_null(), "{who} must commit: {s}");
    }
    // A second peer pass: a refusal can only show once the peer has run again.
    value(call(
        &client,
        "ingest.wake",
        json!({"document_id":"expiry", "binding":"peer"}),
    ));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while status("peer")["cursor"] != 2 && status("peer")["last_error"].is_null() {
        assert!(std::time::Instant::now() < deadline, "peer second run");
        std::thread::sleep(Duration::from_millis(5));
    }
    let peer = status("peer");
    assert!(peer["last_error"].is_null(), "peer must not freeze: {peer}");
    let path = std::env::temp_dir().join(format!("cardo-owner-{}.json", uuid::Uuid::new_v4()));
    value(call(
        &client,
        "document.save",
        json!({"document_id":"expiry", "path":path}),
    ));
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    std::fs::remove_file(path).unwrap();
    let held: Vec<(String, String)> = saved["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|n| n["type"].as_str().unwrap().starts_with("expiry."))
        .map(|n| {
            (
                n["type"].as_str().unwrap().to_owned(),
                n["domain_attributes"]["source"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            )
        })
        .collect();
    assert_eq!(
        held,
        vec![
            ("expiry.a".to_owned(), "home".to_owned()),
            ("expiry.b".to_owned(), "home".to_owned())
        ],
        "the home binding keeps its subtree"
    );
    owner.join().unwrap();
}

/// The test worker on an explicit `python3`, with the source tree's `cardo`
/// package first on its path (programs v1 §3, source-tree runs).
fn test_worker(dir: &Path) -> WorkerConfiguration {
    let package = Path::new(env!("CARGO_MANIFEST_DIR")).join("../cardo-execution/python");
    Pin::from_parts("python3", package).worker("cardo_test_worker", &[dir.to_path_buf()])
}

/// A graph whose save path is spelled through a symlinked root, under a
/// directory its open creates, saves to its own backing without refusing
/// its own lock (wire v3 §8.1.2: one normalized identity, no self-conflict).
#[test]
fn explicit_save_under_aliased_root_saves_to_own_backing() {
    let real = std::env::temp_dir()
        .canonicalize()
        .unwrap()
        .join(format!("cardo-alias-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&real).unwrap();
    let alias = real.with_extension("alias");
    std::os::unix::fs::symlink(&real, &alias).unwrap();
    let path = alias.join("owners/a/world.doms.json");
    let adapter = CoreAdapter::<CoreRules>::new(
        || CoreRules,
        |_| Ok(Vec::<CoreEdit>::new()),
        Duration::from_secs(2),
    )
    .with_format(Format::new("alias", 1));
    let owner = RuntimeOwner::start(
        adapter,
        Arc::new(NoWork),
        Box::new(Lifecycle),
        RuntimeConfig {
            command_capacity: 8,
            subscription_capacity: 8,
            subscription_bytes: DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(8).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    let client = owner.client(ClientRole::Tui);
    value(call(
        &client,
        "document.open",
        json!({"document_id":"world",
        "durability":{"mode":"explicit_save", "path":path}}),
    ));
    value(call(
        &client,
        "document.save",
        json!({"document_id":"world"}),
    ));
    assert!(real.join("owners/a/world.doms.json").is_file());
    value(call(
        &client,
        "document.save",
        json!({"document_id":"world", "path":path}),
    ));
    let _ = std::fs::remove_file(&alias);
    let _ = std::fs::remove_dir_all(&real);
}
