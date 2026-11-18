//! The wire library's `"current"` hook, over a real Unix socket.

use cardo_core::graph::{CoreEdit, CoreRules, Rules};
use cardo_core::graph_data::{Candidate, Changes, GraphData};
use cardo_core::schema::{ObjectSchema, Schema};
use cardo_core::{Format, OperationDeclaration, OperationKind, ProviderDeclarations};
use cardo_runtime::core_adapter::{CoreAdapter, OperationBinding, OperationResult};
use cardo_runtime::service::*;
use cardo_runtime::wire;
use crossbeam_channel::Sender;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Write};
use std::num::NonZeroUsize;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// Set by `demo.panic`'s handler: the next commit panics in its receipt
/// hook, which runs inside commit, outside the handler panic boundary
/// (`cardo_runtime::guard`), so the owner's panic must end the process.
static PANIC_AT_COMMIT: AtomicBool = AtomicBool::new(false);

/// Core edits; a receipt hook that panics once `PANIC_AT_COMMIT` is set.
#[derive(Clone, Copy)]
struct DemoRules;

impl Rules for DemoRules {
    type Edit = CoreEdit;
    fn apply(
        &self,
        candidate: &mut Candidate,
        edits: &[CoreEdit],
        context: &cardo_core::Context,
    ) -> Result<(), cardo_core::Refusal> {
        CoreRules.apply(candidate, edits, context)
    }
    fn receipt_summary(
        &self,
        _edits: &[CoreEdit],
        _before: &GraphData,
        _candidate: &Candidate,
        _changes: &Changes,
    ) -> Option<Value> {
        if PANIC_AT_COMMIT.load(Ordering::SeqCst) {
            panic!("injected owner panic");
        }
        None
    }
}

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
        _: LifecycleRequest,
        _: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
    ) -> Result<(), LifecycleFailure> {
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

const DEMO_OPS: [&str; 4] = ["demo.hooked", "demo.plain", "demo.panic", "demo.feed"];

/// `demo`'s declarations, one per op in [`DEMO_OPS`].
fn demo_provider() -> ProviderDeclarations {
    let mut provider = ProviderDeclarations::new("demo", "1");
    let text = json!({"kind": "string", "nonblank": true});
    provider.node_families.push(
        serde_json::from_value(json!({"name": "demo.fact", "domain_attributes":
            {"kind": "object", "fields": {"source": text}, "required": ["source"]}}))
        .expect("family"),
    );
    provider.node_types.push(
        serde_json::from_value(json!({"name": "demo.fact", "schema_version": 1,
            "family": "demo.fact", "root": true, "natural_key": ["key"], "observation": true,
            "payload": {"kind": "object", "fields": {"key": text}, "required": ["key"]}}))
        .expect("node type"),
    );
    for name in DEMO_OPS {
        provider.operations.push(OperationDeclaration {
            replaces: Vec::new(),
            long: false,
            timeout: None,
            idempotency: None,
            reports_catch_up: false,
            holds: name == "demo.panic" && std::env::var_os("CARDO_OWNER_PANIC_HELD").is_some(),
            effect: Default::default(),
            fences: Default::default(),
            description: String::new(),
            name: name.into(),
            kind: if name == "demo.feed" {
                OperationKind::Ingest
            } else {
                OperationKind::Command
            },
            writes: if name == "demo.feed" {
                vec!["demo.fact".into()]
            } else {
                Vec::new()
            },
            source: None,
            input: object(&[]),
            output: object(&[("revision", Schema::Integer(Default::default()))]),
            examples: Vec::new(),
        });
    }
    provider
}

/// A runtime with `demo.hooked` and `demo.plain`, both reads of the
/// graph's revision, `demo.panic`, whose commit panics on the owner thread
/// outside the handler boundary, and `demo.feed`, an ingest op with no
/// worker; graph `one` is open.
fn host() -> (RuntimeOwner, KernelClient) {
    let mut adapter = CoreAdapter::<DemoRules>::new(
        || DemoRules,
        |_| Ok(Vec::<CoreEdit>::new()),
        Duration::from_millis(50),
    )
    .with_format(Format::new("demo", 1));
    for name in DEMO_OPS {
        adapter
            .bind(OperationBinding {
                name: name.into(),
                provider: "demo".into(),
                declaration: (),
                handler: Box::new(move |doc, _, _| {
                    if name == "demo.panic" {
                        PANIC_AT_COMMIT.store(true, Ordering::SeqCst);
                    }
                    Ok(OperationResult::write(
                        json!({"revision": doc.revision()}),
                        vec![],
                    ))
                }),
            })
            .expect("binding");
    }
    let owner = RuntimeOwner::start(
        adapter,
        Arc::new(NoWork),
        Box::new(Lifecycle),
        RuntimeConfig {
            command_capacity: 32,
            subscription_capacity: 64,
            subscription_bytes: cardo_runtime::service::DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(32).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    let client = owner.client(ClientRole::External);
    for (operation, arguments) in [
        ("registry.enable", demo_provider().to_json()),
        (
            "document.open",
            json!({"document_id": "one", "durability": {"mode": "explicit_save"}}),
        ),
    ] {
        let reply = client
            .request(Request::Command(CommandRequest::Unguarded(KernelCommand {
                provider_directory: None,
                connection: None,
                caller: None,
                operation: operation.into(),
                arguments,
                persistence: None,
                cause: None,
            })))
            .expect("admitted")
            .reply
            .recv()
            .expect("reply");
        assert!(
            matches!(
                reply.outcome,
                RequestOutcome::Command(CommandOutcome::Succeeded { .. })
            ),
            "{operation}: {:?}",
            reply.outcome
        );
    }
    (owner, client)
}

fn ask(connection: &mut BufReader<UnixStream>, op: &str, args: Value) -> Value {
    let line = json!({"id": op, "op": op, "args": args});
    writeln!(connection.get_mut(), "{line}").expect("write request");
    let mut answer = String::new();
    connection.read_line(&mut answer).expect("read answer");
    serde_json::from_str(&answer).expect("answer is JSON")
}

#[test]
fn a_hooked_op_without_a_target_runs_at_current_and_nothing_else_changes() {
    let (_owner, client) = host();
    let dir = std::env::temp_dir().join(format!("cardo-wire-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("socket dir");
    let socket = dir.join("s.sock");
    let server = wire::bind(client, &socket)
        .expect("bind")
        .with_current(|op| (op == "demo.hooked").then(|| "one".to_string()));
    std::thread::spawn(move || server.run());
    let mut connection = BufReader::new(UnixStream::connect(&socket).expect("connect"));

    // The hook fills in the target the client left out.
    let answer = ask(&mut connection, "demo.hooked", json!({}));
    assert_eq!(answer["ok"], json!(true), "{answer}");
    assert_eq!(answer["result"]["revision"], json!(0));

    // A client-sent "current" is still refused.
    let answer = ask(&mut connection, "demo.hooked", json!({"target": "current"}));
    assert_eq!(answer["error"]["code"], json!("fence_required"), "{answer}");

    // An unhooked op with no target keeps its refusal.
    let answer = ask(&mut connection, "demo.plain", json!({"document_id": "one"}));
    assert_eq!(answer["ok"], json!(false), "{answer}");
    assert_eq!(
        answer["error"]["code"],
        json!("target_required"),
        "{answer}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_stop_closes_the_socket_and_every_connection_and_run_returns() {
    let (owner, client) = host();
    let dir = std::env::temp_dir().join(format!("cardo-wire-stop-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("socket dir");
    let socket = dir.join("s.sock");
    let server = wire::bind(client, &socket)
        .expect("bind")
        .with_current(|op| (op == "demo.hooked").then(|| "one".to_string()));
    let stop = server.stop_handle();
    let run = std::thread::spawn(move || server.run());

    // One idle connection and one subscribed connection are both open.
    let mut idle = BufReader::new(UnixStream::connect(&socket).expect("connect"));
    let answer = ask(&mut idle, "demo.hooked", json!({}));
    assert_eq!(answer["ok"], json!(true), "{answer}");
    let mut subscribed = BufReader::new(UnixStream::connect(&socket).expect("connect"));
    let answer = ask(&mut subscribed, "events.subscribe", json!({}));
    assert_eq!(answer["ok"], json!(true), "{answer}");

    stop.stop();
    stop.stop();
    run.join().expect("run thread").expect("run returns Ok");

    // Both connections read EOF, and the socket file is gone with the listener.
    for connection in [&mut idle, &mut subscribed] {
        let mut rest = String::new();
        assert_eq!(connection.read_line(&mut rest).expect("read"), 0, "{rest}");
    }
    assert!(!socket.exists(), "socket file left behind");
    assert!(UnixStream::connect(&socket).is_err());
    drop(owner);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The child half of `an_owner_panic_ends_the_process_with_its_reason`, a
/// no-op unless the parent names a socket directory in
/// `CARDO_OWNER_PANIC_CHILD`. A wire client waits on `demo.panic` while its
/// handler panics on the owner thread; the process must end under it.
#[test]
fn owner_panic_child() {
    let Some(dir) = std::env::var_os("CARDO_OWNER_PANIC_CHILD") else {
        return;
    };
    let (_owner, client) = host();
    let socket = std::path::Path::new(&dir).join("s.sock");
    let protocol3 = std::env::var("CARDO_OWNER_PANIC_PROTOCOL").as_deref() == Ok("3");
    let server = if protocol3 {
        cardo_runtime::wire3::bind(client, "demo", &socket).expect("bind protocol 3")
    } else {
        wire::bind(client, &socket)
            .expect("bind")
            .with_current(|op| (op == "demo.panic").then(|| "one".to_string()))
    };
    std::thread::spawn(move || server.run());
    let mut connection = BufReader::new(UnixStream::connect(&socket).expect("connect"));
    let args = if protocol3 {
        writeln!(
            connection.get_mut(),
            "{}",
            json!({"id":"read", "op":"graph.inspect", "args":{"graph":"one"}})
        )
        .unwrap();
        let mut read = String::new();
        connection.read_line(&mut read).unwrap();
        let value: Value = serde_json::from_str(&read).unwrap();
        json!({"target":{"fence":value["result"]["fence"]}})
    } else {
        json!({})
    };
    writeln!(
        connection.get_mut(),
        "{}",
        json!({"id":1, "op":"demo.panic", "args":args})
    )
    .expect("write request");
    let mut answer = String::new();
    let read = connection.read_line(&mut answer);
    // EOF is allowed to precede fatal_on_panic's process exit during unwind.
    // A response line is not: it would invent an outcome behind a dead owner.
    if matches!(read, Ok(0)) {
        std::thread::park();
    }
    println!("the client was answered behind a dead owner: {read:?} {answer}");
}

#[test]
fn an_owner_panic_ends_the_process_with_its_reason() {
    let dir = std::env::temp_dir().join(format!("cardo-owner-panic-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("socket dir");
    let mut child = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args([
            "owner_panic_child",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("CARDO_OWNER_PANIC_CHILD", &dir)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn the child");
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while child.try_wait().expect("wait for the child").is_none() {
        if std::time::Instant::now() > deadline {
            let _ = child.kill();
            panic!("the child hung behind a dead owner");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let output = child.wait_with_output().expect("child output");
    let _ = std::fs::remove_dir_all(&dir);
    let (stdout, stderr) = (
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert_eq!(
        output.status.code(),
        Some(OWNER_PANIC_EXIT),
        "the process must end, non-zero, when its owner panics\n{stdout}\n{stderr}"
    );
    assert!(
        stderr.contains("cardo-runtime: the runtime owner panicked")
            && stderr.contains("injected owner panic"),
        "the reason is on stderr\n{stderr}"
    );
}

/// Every line the fuzz run sends gets one JSON answer, nothing panics
/// anywhere in the process, and the owner still answers afterwards.
#[test]
fn malformed_wire_input_never_panics() {
    static PANICS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        PANICS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        previous(info);
    }));

    let (_owner, client) = host();
    let dir = std::env::temp_dir().join(format!("cardo-wire-fuzz-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("socket dir");
    let socket = dir.join("s.sock");
    let server = wire::bind(client.clone(), &socket).expect("bind");
    std::thread::spawn(move || server.run());

    let lines = fuzz_lines(&client);
    assert!(lines.len() > 2000, "{} lines", lines.len());
    for line in &lines {
        restore(&client);
        let stream = UnixStream::connect(&socket).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .expect("read timeout");
        let mut connection = BufReader::new(stream);
        connection
            .get_mut()
            .write_all(line)
            .and_then(|()| connection.get_mut().write_all(b"\n"))
            .expect("write request");
        let mut answer = Vec::new();
        let read = connection.read_until(b'\n', &mut answer);
        let shown = String::from_utf8_lossy(line);
        let shown = &shown[..shown.floor_char_boundary(300)];
        match read {
            Ok(0) => panic!("the connection closed unanswered on {shown}"),
            Ok(_) => {
                let answer: Value = serde_json::from_slice(&answer)
                    .unwrap_or_else(|_| panic!("not a JSON answer to {shown}"));
                assert!(answer.get("ok").is_some(), "{answer} for {shown}");
            }
            Err(error) => panic!("no answer to {shown}: {error}"),
        }
    }
    assert_eq!(
        PANICS.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "a malformed line panicked"
    );
    assert!(client.snapshot().is_ok(), "the owner still answers");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Puts back what a fuzz line may have taken away: the `demo` provider and
/// graph `one`. Both refuse harmlessly when already in place.
fn restore(client: &KernelClient) {
    for (operation, arguments) in [
        ("registry.enable", demo_provider().to_json()),
        (
            "document.open",
            json!({"document_id": "one", "durability": {"mode": "explicit_save"}}),
        ),
    ] {
        let _ = client
            .request(Request::Command(CommandRequest::Unguarded(KernelCommand {
                provider_directory: None,
                connection: None,
                caller: None,
                operation: operation.into(),
                arguments,
                persistence: None,
                cause: None,
            })))
            .map(|receipt| receipt.reply.recv());
    }
}

/// A small deterministic generator, so a failing line reproduces.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }
}

/// The fuzz corpus, built from discovery so every op the kernel answers is
/// covered: each op with each field replaced by each hostile value, broken
/// envelopes and targets, and random byte mutations of well-formed lines.
/// Lines that could name a filesystem path, and `demo.panic`, are left out.
fn fuzz_lines(client: &KernelClient) -> Vec<Vec<u8>> {
    let snapshot = client.snapshot().expect("snapshot");
    let one = &snapshot.graphs["one"];
    let fence = json!({"fence": {"kind": "whole_document", "document_id": "one",
        "session": one.session_token, "revision": one.revision}});
    let discovery = call(client, "registry.discover", json!({}));
    let operations = discovery["operations"].as_array().expect("operations");
    let deep = format!("{}{}", "[".repeat(5000), "]".repeat(5000));
    let long = format!("\"{}\"", "a".repeat(100_000));
    let hostile: Vec<String> = [
        "null",
        "true",
        "0",
        "-1",
        "1.5",
        "-0.0",
        "1e308",
        "18446744073709551615",
        "18446744073709551616",
        "-9223372036854775808",
        "\"\"",
        "\" \"",
        "\"x\"",
        "\"\\u0000\u{e9}\"",
        "[]",
        "[null]",
        "{}",
        "{\"fence\": null}",
        "\"current\"",
        &deep,
        &long,
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    let seeds: BTreeMap<&str, Value> = BTreeMap::from([
        ("ids.provision", json!({"count": 2, "target": fence})),
        ("document.undo", json!({"target": fence})),
        ("document.redo", json!({"target": fence})),
        ("demo.hooked", json!({"target": fence})),
        ("demo.plain", json!({"target": fence})),
        (
            "document.query",
            json!({"document_id": "one", "type": "x", "where": {"a": 1},
                   "fields": ["a.b"], "order": [{"field": "a", "dir": "desc"}], "limit": 5}),
        ),
        ("query.subscribe", json!({"document_id": "one", "limit": 5})),
        (
            "events.subscribe",
            json!({"documents": ["one"], "kinds": ["receipt"], "after": 0}),
        ),
        (
            "ingest.attach",
            json!({"document_id": "one", "binding": "b", "operation": "demo.feed",
                   "config": {}, "interval_ms": 60000}),
        ),
        (
            "ingest.detach",
            json!({"document_id": "one", "binding": "b"}),
        ),
        ("ingest.wake", json!({"document_id": "one", "binding": "b"})),
        (
            "ingest.status",
            json!({"document_id": "one", "binding": "b"}),
        ),
        ("registry.disable", json!({"provider": "nobody"})),
        (
            "node.set",
            json!({"id": "n", "type": "t", "payload": {}, "target": fence}),
        ),
        ("node.delete", json!({"id": "n", "target": fence})),
    ]);
    let compose = |op: &str, args: &BTreeMap<String, String>| -> Vec<u8> {
        let fields: Vec<String> = args
            .iter()
            .map(|(key, raw)| format!("{}: {raw}", json!(key)))
            .collect();
        format!(
            "{{\"id\": 7, \"op\": {}, \"args\": {{{}}}}}",
            json!(op),
            fields.join(", ")
        )
        .into_bytes()
    };
    let mut lines = Vec::new();
    let mut wellformed = Vec::new();
    for entry in operations {
        let op = entry["name"].as_str().expect("op name");
        if matches!(op, "document.save" | "demo.panic") {
            continue;
        }
        let seed: BTreeMap<String, String> = seeds
            .get(op)
            .cloned()
            .unwrap_or_else(|| json!({"document_id": "one"}))
            .as_object()
            .expect("seed object")
            .iter()
            .map(|(key, value)| (key.clone(), value.to_string()))
            .collect();
        wellformed.push(compose(op, &seed));
        let mut fields: BTreeSet<String> = seed.keys().cloned().collect();
        fields.extend(
            entry["input"]["fields"]
                .as_object()
                .into_iter()
                .flat_map(|fields| fields.keys().cloned()),
        );
        fields.extend(["target".to_string(), "unknown".to_string()]);
        for field in &fields {
            for value in &hostile {
                let mut args = seed.clone();
                args.insert(field.clone(), value.clone());
                lines.push(compose(op, &args));
            }
        }
        for value in &hostile {
            lines.push(
                format!("{{\"id\": 7, \"op\": {}, \"args\": {value}}}", json!(op)).into_bytes(),
            );
        }
    }
    for value in &hostile {
        lines.push(format!("{{\"id\": {value}, \"op\": \"resync\"}}").into_bytes());
        lines.push(format!("{{\"id\": 7, \"op\": {value}}}").into_bytes());
        lines.push(value.clone().into_bytes());
    }
    for envelope in [
        "{",
        "}",
        "{\"id\": 7}",
        "{\"id\": 7, \"op\": \"resync\", \"args\": {}, \"extra\": 1}",
        "\"op\"",
        "{\"op\": \"resync\", \"op\": \"resync\"}",
    ] {
        lines.push(envelope.as_bytes().to_vec());
    }
    lines.push(b"{\"id\": 7, \"op\": \"resync\", \"args\": {}}\xff\xfe".to_vec());
    lines.push(b"\xc3\x28".to_vec());
    // Random byte mutations of the well-formed lines.
    let alphabet = b"{}[]\":,.-+0123456789eEaxtrufnl \\/";
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    for _ in 0..2000 {
        let mut line = wellformed[rng.below(wellformed.len())].clone();
        for _ in 0..1 + rng.below(4) {
            let at = rng.below(line.len() + 1);
            match rng.below(4) {
                0 if at < line.len() => {
                    line.remove(at);
                }
                1 => line.insert(at, alphabet[rng.below(alphabet.len())]),
                2 if at < line.len() => line[at] = alphabet[rng.below(alphabet.len())],
                _ => line.truncate(at),
            }
        }
        lines.push(line);
    }
    // A blank line is skipped unanswered, by design.
    lines.retain(|line| {
        let text = String::from_utf8_lossy(line);
        !(text.trim().is_empty()
            || text.contains("path")
            || text.contains("source")
            || text.contains("demo.panic"))
    });
    lines
}

fn call(client: &KernelClient, operation: &str, arguments: Value) -> Value {
    let reply = client
        .request(Request::Command(CommandRequest::Unguarded(KernelCommand {
            provider_directory: None,
            connection: None,
            caller: None,
            operation: operation.into(),
            arguments,
            persistence: None,
            cause: None,
        })))
        .expect("admitted")
        .reply
        .recv()
        .expect("reply");
    match reply.outcome {
        RequestOutcome::Command(CommandOutcome::Succeeded { value }) => value,
        other => panic!("{operation}: {other:?}"),
    }
}

/// A kernel socket is owner-only whatever the process umask (Foundry
/// stage B, T-13727): no group or other bits.
#[test]
fn a_kernel_socket_is_owner_only() {
    use std::os::unix::fs::PermissionsExt;
    let (_owner, client) = host();
    let dir = std::env::temp_dir().join(format!("cardo-mode-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("socket dir");
    let socket = dir.join("m.sock");
    let _server = wire::bind(client, &socket).expect("bind");
    let mode = std::fs::metadata(&socket)
        .expect("socket")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(
        mode & 0o077,
        0,
        "socket mode {mode:o} has group or other bits"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
