//! The proof itself, run by `cardo-proof` with no command.
//!
//! It uses only the runtime's public API. A check that fails stops the run. The
//! checks prove that:
//!
//! - edits commit in order, and a refused edit changes nothing;
//! - a stale fence is refused;
//! - undo and redo restore values at new revisions;
//! - a Python worker's edit commits like any other, and a worker that answers too
//!   late changes nothing;
//! - a node whose provider is disabled is saved byte for byte and refuses edits;
//! - edits to one graph never touch another;
//! - a process killed while committing reopens at its last acknowledged revision
//!   or the one after.

use super::*;

/// Receipt events per graph, collected from one subscription.
struct Receipts {
    seen: Arc<Mutex<Seen>>,
}

#[derive(Default)]
struct Seen {
    settled: Vec<CommandId>,
    receipts: BTreeMap<String, Vec<Value>>,
}

impl Receipts {
    fn subscribe(client: &KernelClient) -> Self {
        let mut subscription = client.subscribe().expect("subscribe");
        let seen = Arc::new(Mutex::new(Seen::default()));
        let sink = seen.clone();
        std::thread::spawn(move || {
            while let Some(observation) = subscription.recv() {
                match observation {
                    Observation::Change(change) => {
                        let mut seen = sink.lock().unwrap();
                        match (change.change.kind, &change.change.graph) {
                            (ChangeKind::Receipt, Some(graph)) => seen
                                .receipts
                                .entry(graph.graph_id.clone())
                                .or_default()
                                .push(change.change.detail.clone().unwrap_or(Value::Null)),
                            (ChangeKind::ResultSettled, _) => {
                                seen.settled.extend(change.cause);
                            }
                            _ => {}
                        }
                    }
                    Observation::Lagged { .. } => panic!("the proof subscriber lagged"),
                    Observation::Closed { .. } => break,
                }
            }
        });
        Self { seen }
    }

    /// A graph's receipts once every earlier change has arrived: the
    /// runtime publishes a command's settled event before its reply, so the
    /// settled event of a later barrier command orders after them all.
    fn of(&self, client: &KernelClient, graph_id: &str) -> Vec<Value> {
        let barrier = client
            .request(Request::Command(CommandRequest::Unguarded(KernelCommand {
                provider_directory: None,
                connection: None,
                caller: None,
                operation: "registry.discover".into(),
                arguments: json!({}),
                persistence: None,
                cause: None,
            })))
            .expect("barrier admitted");
        let id = barrier.command_id;
        barrier.reply.recv().expect("barrier reply");
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            {
                let seen = self.seen.lock().unwrap();
                if seen.settled.contains(&id) {
                    return seen.receipts.get(graph_id).cloned().unwrap_or_default();
                }
            }
            assert!(Instant::now() < deadline, "events never caught up");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

// --- transcript ----------------------------------------------------------------

struct Transcript {
    out: PathBuf,
    lines: Vec<String>,
    sessions: BTreeMap<String, String>,
    leg: &'static str,
}

impl Transcript {
    fn leg(&mut self, leg: &'static str) {
        self.leg = leg;
    }

    /// Record one command and its outcome; returns the raw outcome.
    fn step(
        &mut self,
        client: &KernelClient,
        fence: Option<TargetFence>,
        operation: &str,
        arguments: Value,
    ) -> CommandOutcome {
        let guarded = fence.as_ref().map(|fence| {
            json!({
                "document_id": fence.graph_id,
                "session": fence.session_token,
                "revision": fence.expected_revision,
            })
        });
        let outcome = send(client, fence, operation, arguments.clone());
        let mut line = json!({"leg": self.leg, "op": operation, "args": arguments});
        if let Some(guarded) = guarded {
            line["fence"] = guarded;
        }
        match &outcome {
            CommandOutcome::Succeeded { value } => line["ok"] = value.clone(),
            CommandOutcome::Refused { failure } => line["refused"] = json!(failure.code),
            other => line["outcome"] = json!(format!("{other:?}")),
        }
        self.write(line);
        outcome
    }

    /// Record a checked claim.
    fn check(&mut self, claim: &str, holds: bool, evidence: Value) {
        self.write(json!({"leg": self.leg, "check": claim, "holds": holds, "evidence": evidence}));
        assert!(holds, "{}: {claim}: {evidence}", self.leg);
    }

    fn write(&mut self, line: Value) {
        let line = self.normalize(line);
        println!("{line}");
        self.lines.push(line.to_string());
    }

    fn normalize(&mut self, value: Value) -> Value {
        match value {
            Value::Object(map) => Value::Object(
                map.into_iter()
                    .map(|(key, value)| {
                        let value = match (key.as_str(), value) {
                            ("session" | "session_token", Value::String(session)) => {
                                Value::String(self.session(session))
                            }
                            (_, value) => self.normalize(value),
                        };
                        (key, value)
                    })
                    .collect::<Map<_, _>>(),
            ),
            Value::Array(items) => {
                Value::Array(items.into_iter().map(|v| self.normalize(v)).collect())
            }
            Value::String(text) => {
                let text = text.replace(&*self.out.to_string_lossy(), "<out>");
                Value::String(self.debug_sessions(text))
            }
            other => other,
        }
    }

    /// The placeholder for a session token, numbered in order of appearance.
    fn session(&mut self, session: String) -> String {
        let next = format!("<session-{}>", self.sessions.len() + 1);
        self.sessions.entry(session).or_insert(next).clone()
    }

    /// Replaces the session tokens a Debug-formatted outcome carries
    /// (`session: "s-…"`) with their placeholders.
    fn debug_sessions(&mut self, text: String) -> String {
        const MARK: &str = "session: \"";
        let mut out = String::with_capacity(text.len());
        let mut rest = text.as_str();
        while let Some(at) = rest.find(MARK) {
            let start = at + MARK.len();
            let Some(len) = rest[start..].find('"') else {
                break;
            };
            out.push_str(&rest[..start]);
            out.push_str(&self.session(rest[start..start + len].to_string()));
            rest = &rest[start + len..];
        }
        out.push_str(rest);
        out
    }

    fn finish(self) -> usize {
        let mut text = self.lines.join("\n");
        text.push('\n');
        std::fs::write(self.out.join("transcript.jsonl"), text).expect("write transcript");
        self.lines.len()
    }
}

// --- the proof -------------------------------------------------------------------

pub(super) fn run(out: PathBuf) {
    std::fs::create_dir_all(&out).expect("create --out");
    let out = out.canonicalize().expect("canonical --out");
    let docs = out.join("documents");
    let worker_dir = out.join("worker");
    for dir in [&docs, &worker_dir] {
        let _ = std::fs::remove_dir_all(dir);
        std::fs::create_dir_all(dir).expect("create output dir");
    }
    std::fs::write(worker_dir.join("nvext_worker.py"), WORKER).expect("write worker");
    let mut t = Transcript {
        out: out.clone(),
        lines: vec![],
        sessions: BTreeMap::new(),
        leg: "setup",
    };
    let (owner, client) = start_runtime(Some(&worker_dir), false);
    let receipts = Receipts::subscribe(&client);
    let alpha_path = docs.join("alpha.cardo.json");

    // a. create and edit
    t.leg("create_and_edit");
    t.step(
        &client,
        None,
        "document.open",
        json!({"document_id": "alpha", "durability": {"mode": "explicit_save", "path": alpha_path}}),
    );
    t.step(
        &client,
        None,
        "nonvisual.apply_batch",
        current(
            "alpha",
            json!({"edits": [put("r-1", "metric", json!({"n": 1})), put("r-2", "memo", json!("hello"))]}),
        ),
    );
    t.step(
        &client,
        Some(fence(&client, "alpha", None)),
        "nonvisual.apply_batch",
        json!({"edits": [put("r-1", "metric", json!({"n": 2}))]}),
    );
    let refused = t.step(
        &client,
        None,
        "nonvisual.apply_batch",
        current("alpha", json!({"edits": [put("r-1", "memo", json!(0))]})),
    );
    t.check(
        "a record never changes family",
        matches!(&refused, CommandOutcome::Refused { failure } if failure.code == "family_changed"),
        json!(null),
    );
    let inspect = expect_ok(t.step(
        &client,
        None,
        "nonvisual.inspect",
        current("alpha", json!({})),
    ));
    t.check(
        "edits land at revision 2",
        readback(&client, "alpha").0 == 2 && inspect["records"][0]["value"] == json!({"n": 2}),
        inspect,
    );

    // b. stale refusal on the whole-graph fence
    t.leg("stale_fence");
    let before = readback(&client, "alpha");
    let stale = t.step(
        &client,
        Some(fence(&client, "alpha", Some(1))),
        "nonvisual.apply_batch",
        json!({"edits": [put("r-9", "signal", json!(9))]}),
    );
    t.check(
        "a stale revision is refused with no change",
        matches!(&stale, CommandOutcome::Refused { failure } if failure.code == "stale_revision")
            && readback(&client, "alpha") == before,
        json!({"revision": readback(&client, "alpha").0}),
    );

    // c. undo and redo
    t.leg("undo_redo");
    t.step(&client, None, "document.undo", current("alpha", json!({})));
    let undone = expect_ok(t.step(
        &client,
        None,
        "nonvisual.inspect",
        current("alpha", json!({})),
    ));
    t.check(
        "undo restores the earlier value at a new revision",
        undone["records"][0]["value"] == json!({"n": 1}) && readback(&client, "alpha").0 == 3,
        undone,
    );
    t.step(
        &client,
        Some(fence(&client, "alpha", None)),
        "document.redo",
        json!({}),
    );
    let redone = expect_ok(t.step(
        &client,
        None,
        "nonvisual.inspect",
        current("alpha", json!({})),
    ));
    t.check(
        "redo restores the later value",
        redone["records"][0]["value"] == json!({"n": 2}) && readback(&client, "alpha").0 == 4,
        redone,
    );

    // d. an extension operation through a real worker process
    t.leg("extension");
    t.step(
        &client,
        None,
        "registry.enable",
        nvext_declarations().to_json(),
    );
    let stamp = expect_ok(t.step(
        &client,
        Some(fence(&client, "alpha", None)),
        "nvext.stamp",
        json!({"id": "stamp-1"}),
    ));
    let (revision, authored) = readback(&client, "alpha");
    t.check(
        "the worker's proposed edit committed through the guard",
        stamp == json!({"count": 2}) && authored.to_string().contains("\"stamp-1\""),
        json!({"revision": revision}),
    );
    let receipts_before = receipts.of(&client, "alpha").len();
    let timed_out = t.step(
        &client,
        None,
        "nvext.stamp",
        current("alpha", json!({"id": "stamp-2", "pause": true})),
    );
    t.check(
        "a worker that outlives the timeout is refused with no change",
        matches!(timed_out, CommandOutcome::Refused { .. })
            && readback(&client, "alpha") == (revision, authored)
            && receipts.of(&client, "alpha").len() == receipts_before,
        json!({"revision": readback(&client, "alpha").0}),
    );

    // f. unavailable content across save and load
    t.leg("unavailable_content");
    t.step(
        &client,
        None,
        "registry.disable",
        json!({"provider": "nvext"}),
    );
    t.step(
        &client,
        None,
        "document.save",
        json!({"document_id": "alpha"}),
    );
    t.step(
        &client,
        None,
        "document.close",
        json!({"document_id": "alpha"}),
    );
    t.step(
        &client,
        None,
        "document.open",
        json!({"document_id": "alpha", "source": alpha_path, "durability": {"mode": "explicit_save"}}),
    );
    let resaved = docs.join("alpha.resaved.cardo.json");
    t.step(
        &client,
        None,
        "document.save",
        json!({"document_id": "alpha", "path": resaved}),
    );
    let first = std::fs::read(&alpha_path).expect("saved alpha");
    let second = std::fs::read(&resaved).expect("re-saved alpha");
    t.check(
        "the unavailable node is saved verbatim: re-save is byte-identical",
        first == second && String::from_utf8_lossy(&first).contains("\"nvext.stamp\""),
        json!({"bytes": first.len()}),
    );
    let edit = t.step(
        &client,
        None,
        "nonvisual.apply_batch",
        current(
            "alpha",
            json!({"edits": [put("r-2", "memo", json!("still editable"))]}),
        ),
    );
    let touch = t.step(
        &client,
        None,
        "nonvisual.apply_batch",
        current(
            "alpha",
            json!({"edits": [{"kind": "nonvisual.remove", "id": "stamp-1"}]}),
        ),
    );
    t.check(
        "records stay editable while the unavailable node refuses edits",
        matches!(edit, CommandOutcome::Succeeded { .. })
            && matches!(touch, CommandOutcome::Refused { .. }),
        json!({"revision": readback(&client, "alpha").0}),
    );

    // g. two graphs open at once
    t.leg("two_documents");
    t.step(
        &client,
        None,
        "document.open",
        json!({"document_id": "beta", "durability": {"mode": "explicit_save", "path": docs.join("beta.cardo.json")}}),
    );
    t.step(
        &client,
        None,
        "nonvisual.apply_batch",
        current("beta", json!({"edits": [put("b-1", "metric", json!(1))]})),
    );
    let beta_before = (readback(&client, "beta"), receipts.of(&client, "beta"));
    for n in 0..2 {
        t.step(
            &client,
            Some(fence(&client, "alpha", None)),
            "nonvisual.apply_batch",
            json!({"edits": [put("r-1", "metric", json!({"n": 10 + n}))]}),
        );
    }
    let beta_after = (readback(&client, "beta"), receipts.of(&client, "beta"));
    t.check(
        "edits on alpha leave beta's revision, content and receipts untouched",
        beta_before == beta_after && beta_after.1.len() == 1,
        json!({"beta_revision": beta_after.0.0, "beta_receipts": beta_after.1.len(),
               "alpha_revision": readback(&client, "alpha").0}),
    );
    t.step(
        &client,
        None,
        "document.save",
        json!({"document_id": "alpha", "path": docs.join("alpha.final.cardo.json")}),
    );
    t.step(
        &client,
        None,
        "document.save",
        json!({"document_id": "beta"}),
    );

    // h. crash-durable per-commit save
    t.leg("crash_durability");
    let crash_path = docs.join("crash.cardo.json");
    let (last_ack, acks) = crash(&crash_path);
    let reopened = expect_ok(send(
        &client,
        None,
        "document.open",
        json!({"document_id": "crash", "source": crash_path,
               "durability": {"mode": "per_commit", "path": crash_path}}),
    ));
    let revision = reopened["revision"].as_u64().unwrap();
    expect_ok(send(
        &client,
        None,
        "nonvisual.apply_batch",
        current(
            "crash",
            json!({"edits": [put("c-after", "memo", json!("after crash"))]}),
        ),
    ));
    let temp_files = std::fs::read_dir(&docs)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| entry.file_name().to_string_lossy().contains("cardo-tmp"))
        .count();
    t.check(
        "SIGKILL mid-commit reopens at the last acknowledged revision or the next",
        acks >= CRASH_ACKS && (revision == last_ack || revision == last_ack + 1),
        json!({"acknowledged_at_least": CRASH_ACKS, "reopened": "old_or_new",
               "temp_files_after_next_write": temp_files}),
    );
    t.check(
        "the next durable write leaves no temp file",
        temp_files == 0,
        json!(null),
    );
    std::fs::remove_file(&crash_path).expect("remove crash document");

    drop((receipts, owner));
    // The worker's bytecode cache stamps the source's write time; drop it so
    // a rerun writes the same output directory.
    let _ = std::fs::remove_dir_all(worker_dir.join("__pycache__"));
    let lines = t.finish();
    println!(
        "cardo-proof: all legs held; {lines} transcript lines in {}",
        out.display()
    );
}
