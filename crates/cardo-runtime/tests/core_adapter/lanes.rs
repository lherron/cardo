use super::*;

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
    let owner = start_adapter(adapter, 32, 32);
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
        command_declaration(
            "demo.native",
            object(&[]),
            object(&[("before", Schema::Integer(Default::default()))]),
        ),
        command_declaration(
            "demo.create",
            object(&[
                ("pause", Schema::Boolean(Default::default())),
                ("marker", Schema::String(Default::default())),
            ]),
            object(&[]),
        ),
        command_declaration(
            "demo.extension",
            object(&[
                ("pause", Schema::Boolean(Default::default())),
                ("marker", Schema::String(Default::default())),
            ]),
            object(&[]),
        ),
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

/// A worker bound to one operation is ended with its owner, like a provider's.
#[test]
fn stopping_an_owner_ends_its_operation_workers() {
    struct Worker(Sender<()>);
    impl cardo_runtime::core_adapter::WorkerCall for Worker {
        fn call(&mut self, _: &str, _: Value, _: Duration) -> Result<Value, DispatchFailure> {
            Ok(json!({}))
        }
        fn shutdown(&mut self) {
            let _ = self.0.send(());
        }
    }
    let (ended, wait) = crossbeam_channel::bounded(1);
    let mut adapter = CoreAdapter::<CoreRules>::new(
        || CoreRules,
        |_| Ok(Vec::<CoreEdit>::new()),
        Duration::from_secs(1),
    );
    adapter.call_worker("demo.alone".into(), Box::new(Worker(ended)));
    start_adapter(adapter, 4, 4).join().expect("owner stops");
    assert_eq!(wait.recv_timeout(Duration::from_secs(5)), Ok(()));
}
