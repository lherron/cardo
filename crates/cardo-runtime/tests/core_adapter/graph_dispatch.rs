use super::*;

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
    let owner = start_adapter(adapter, 32, 2);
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
        command_declaration(
            "demo.native",
            object(&[]),
            object(&[("before", Schema::Integer(Default::default()))]),
        ),
        command_declaration(
            "demo.extension",
            object(&[
                ("pause", Schema::Boolean(BooleanSchema::default())),
                ("stale", Schema::Boolean(BooleanSchema::default())),
            ]),
            object(&[]),
        ),
        command_declaration("demo.refuse", object(&[]), object(&[])),
        command_declaration(
            "demo.create",
            object(&[("reject", Schema::Boolean(BooleanSchema::default()))]),
            object(&[]),
        ),
    ];
    value(call(&client, "registry.enable", provider.to_json()));
    let mut crash = ProviderDeclarations::new("crash", "1");
    crash
        .operations
        .push(command_declaration("demo.crash", object(&[]), object(&[])));
    value(call(&client, "registry.enable", crash.to_json()));
    let mut cancel_provider = ProviderDeclarations::new("cancel", "1");
    cancel_provider.operations.push(command_declaration(
        "demo.cancel",
        object(&[
            ("pause", Schema::Boolean(BooleanSchema::default())),
            ("marker", Schema::String(Default::default())),
        ]),
        object(&[]),
    ));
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

/// A graph whose save path is spelled through a symlinked root (on Windows,
/// the root's name in another case), under a directory its open creates, saves
/// to its own backing without refusing its own lock (wire v3 §8.1.2: one
/// normalized identity, no self-conflict).
#[test]
fn explicit_save_under_aliased_root_saves_to_own_backing() {
    let real = std::env::temp_dir()
        .canonicalize()
        .unwrap()
        .join(format!("cardo-alias-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&real).unwrap();
    #[cfg(unix)]
    let alias = real.with_extension("alias");
    #[cfg(unix)]
    std::os::unix::fs::symlink(&real, &alias).unwrap();
    #[cfg(windows)]
    let alias = real.with_file_name(real.file_name().unwrap().to_string_lossy().to_uppercase());
    let path = alias.join("owners/a/world.doms.json");
    let adapter = CoreAdapter::<CoreRules>::new(
        || CoreRules,
        |_| Ok(Vec::<CoreEdit>::new()),
        Duration::from_secs(2),
    )
    .with_format(Format::new("alias", 1));
    let owner = start_adapter(adapter, 8, 8);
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

/// One per-commit graph, `durable`, in a directory of its own, and
/// `demo.touch {request_id?}`, a write keyed by `request_id` that counts its
/// runs.
#[cfg(unix)]
struct Durable {
    _owner: RuntimeOwner,
    client: KernelClient,
    dir: PathBuf,
    path: PathBuf,
    runs: Arc<std::sync::atomic::AtomicU64>,
}

#[cfg(unix)]
impl Durable {
    fn new() -> Self {
        let runs = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let mut adapter = CoreAdapter::<CoreRules>::new(
            || CoreRules,
            |_| Ok(Vec::<CoreEdit>::new()),
            Duration::from_millis(50),
        )
        .with_format(Format::new("demo", 1));
        let counted = runs.clone();
        adapter
            .bind(OperationBinding {
                name: "demo.touch".into(),
                provider: "demo".into(),
                declaration: (),
                handler: Box::new(move |_, _, _| {
                    counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Ok(OperationResult::write(json!({}), vec![]))
                }),
            })
            .expect("binding");
        let owner = start_adapter(adapter, 32, 2);
        let client = owner.client(ClientRole::Tui);
        let mut provider = ProviderDeclarations::new("demo", "1");
        let mut touch = command_declaration(
            "demo.touch",
            object(&[("request_id", Schema::String(Default::default()))]),
            object(&[]),
        );
        touch.idempotency = Some(cardo_core::IdempotencyDeclaration::new("request_id"));
        provider.operations.push(touch);
        value(call(
            &client,
            "registry.enable",
            serde_json::to_value(provider).expect("provider JSON"),
        ));
        let dir = std::env::temp_dir().join(format!("cardo-uncertain-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).expect("directory");
        let path = dir.join("graph.json");
        value(call(
            &client,
            "document.open",
            json!({"document_id": "durable", "durability": {"mode": "per_commit", "path": path}}),
        ));
        Self {
            _owner: owner,
            client,
            dir,
            path,
            runs,
        }
    }

    fn touch(&self, request_id: &str) -> CommandOutcome {
        call(
            &self.client,
            "demo.touch",
            json!({"document_id": "durable", "target": "current", "request_id": request_id}),
        )
    }

    fn runs(&self) -> u64 {
        self.runs.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// `touch` while the directory is writable but unreadable: the rename
    /// works and opening the directory to sync it does not. `None` for root,
    /// which reads it anyway.
    fn touch_unsynced(&self, request_id: &str) -> Option<DispatchFailure> {
        use std::os::unix::fs::PermissionsExt;
        let mode = |mode| {
            std::fs::set_permissions(&self.dir, std::fs::Permissions::from_mode(mode))
                .expect("mode")
        };
        mode(0o300);
        let readable = std::fs::read_dir(&self.dir).is_ok();
        let outcome = (!readable).then(|| self.touch(request_id));
        mode(0o700);
        match outcome {
            None => {
                eprintln!("skipped the directory-sync failure: this user ignores directory modes");
                None
            }
            Some(CommandOutcome::Refused { failure }) => Some(failure),
            Some(outcome) => panic!("expected a refusal: {outcome:?}"),
        }
    }
}

#[cfg(unix)]
impl Drop for Durable {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// A per-commit write whose directory sync fails after the rename answers as
/// an explicit save does: the file may already hold the refused commit.
#[cfg(unix)]
#[test]
fn a_per_commit_write_that_may_have_landed_is_reported_uncertain() {
    let durable = Durable::new();
    value(durable.touch("first"));
    let Some(failure) = durable.touch_unsynced("second") else {
        return;
    };
    assert_eq!(failure.code, "store_write_failed");
    assert!(
        failure.message.starts_with("store_write_failed: "),
        "{failure:?}"
    );
    assert_eq!(failure.details["effect"], "unknown", "{failure:?}");
    assert_eq!(
        failure.details["persistence_uncertain"], true,
        "{failure:?}"
    );
    let fix = failure.details["violations"][0]["fix"].as_str();
    assert!(
        fix.is_some_and(|fix| fix.contains("read") && !fix.contains("before retrying")),
        "{failure:?}"
    );
    let saved: Value =
        serde_json::from_slice(&std::fs::read(&durable.path).expect("saved")).expect("JSON");
    assert_eq!(saved["revision"], 2, "the refused commit is on disk");
}

/// A key whose write may be on disk is never run again: the repeat is told to
/// reconcile, even though the store works by then.
#[cfg(unix)]
#[test]
fn a_keyed_write_that_may_have_landed_does_not_run_again() {
    let durable = Durable::new();
    if durable.touch_unsynced("once").is_none() {
        return;
    }
    assert_eq!(durable.runs(), 1);
    let repeat = durable.touch("once");
    assert_eq!(durable.runs(), 1, "the repeat ran the write again");
    assert_eq!(refusal_code(repeat), "idempotency_uncertain");
    value(durable.touch("another"));
    assert_eq!(durable.runs(), 2, "another key still runs");
}

/// `RequireClean` keeps unsaved work: it names each unsaved graph and leaves
/// the owner serving. `SaveTo` can't say where several graphs go, so it always
/// refuses.
#[test]
fn a_shutdown_policy_that_cannot_be_met_leaves_the_owner_running() {
    let dir = std::env::temp_dir().join(format!("cardo-policy-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut adapter = CoreAdapter::<CoreRules>::new(
        || CoreRules,
        |_| Ok(Vec::<CoreEdit>::new()),
        Duration::from_secs(1),
    )
    .with_format(Format::new("demo", 1));
    adapter
        .bind(OperationBinding {
            name: "demo.add".into(),
            provider: "demo".into(),
            declaration: (),
            handler: Box::new(|_, _, _| {
                let node = Node::new("a", "demo.note", 1, "demo", json!({}));
                Ok(OperationResult::write(
                    json!({}),
                    vec![CoreEdit::Create(node)],
                ))
            }),
        })
        .unwrap();
    let owner = start_adapter(adapter, 8, 8);
    let client = owner.client(ClientRole::Tui);
    let mut provider = ProviderDeclarations::from_json(&json!({
        "provider": "demo", "version": "1",
        "node_types": [{"name": "demo.note", "schema_version": 1, "root": true,
                        "payload": {"kind": "object", "fields": {}}}],
    }))
    .unwrap();
    provider
        .operations
        .push(command_declaration("demo.add", object(&[]), object(&[])));
    value(call(&client, "registry.enable", provider.to_json()));
    for graph in ["clean", "one", "two"] {
        let path = dir.join(format!("{graph}.json"));
        value(call(
            &client,
            "document.open",
            json!({"document_id": graph, "durability": {"mode": "explicit_save", "path": path}}),
        ));
    }
    let edit = |graph: &str| {
        value(call(
            &client,
            "demo.add",
            json!({"document_id": graph, "target": "current"}),
        ))
    };
    edit("one");
    edit("two");
    let stop = |policy| {
        let receipt = owner.request_shutdown(ShutdownRequest { policy }).unwrap();
        match receipt.reply.recv().unwrap().outcome {
            RequestOutcome::Lifecycle(outcome) => outcome,
            other => panic!("{other:?}"),
        }
    };
    let LifecycleOutcome::Refused { failure } = stop(ShutdownPolicy::RequireClean) else {
        panic!("RequireClean stopped an owner with unsaved graphs");
    };
    assert_eq!(failure.code, "unsaved_changes");
    let named: Vec<_> = failure.details["violations"]
        .as_array()
        .unwrap()
        .iter()
        .map(|violation| violation["path"].as_str().unwrap())
        .collect();
    assert_eq!(named, ["graphs.one", "graphs.two"], "{failure:?}");
    let to = dir.join("all.json").display().to_string();
    let LifecycleOutcome::Refused { failure } = stop(ShutdownPolicy::SaveTo(to)) else {
        panic!("SaveTo stopped the owner");
    };
    assert_eq!(failure.code, "invalid_input");
    // Nothing was written, and the owner still serves both graphs.
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
    for graph in ["one", "two"] {
        let path = dir.join(format!("{graph}.json"));
        value(call(
            &client,
            "document.save",
            json!({"document_id": graph, "path": path}),
        ));
    }
    let LifecycleOutcome::Shutdown(report) = stop(ShutdownPolicy::RequireClean) else {
        panic!("RequireClean refused an owner with every graph saved");
    };
    assert!(!report.saved);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The old name of [`ClientRole::Agent`] still works as a value and a pattern.
#[test]
fn the_agent_role_keeps_its_old_name() {
    let role: ClientRole = ClientRole::Codex;
    assert!(matches!(role, ClientRole::Codex));
    assert_eq!(role, ClientRole::Agent);
    assert_eq!(serde_json::to_value(role).unwrap(), "Agent");
    assert_eq!(
        serde_json::from_value::<ClientRole>(json!("Codex")).unwrap(),
        role
    );
}
