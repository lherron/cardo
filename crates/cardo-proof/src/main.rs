//! `cardo-proof`: the installed end-to-end proof of cardo (T-08887).
//!
//! It drives the nonvisual reference domain through the runtime's public
//! surface only (`RuntimeOwner`, `KernelClient`, subscriptions), with a real
//! Python worker for the extension provider. It writes `transcript.jsonl` and
//! the saved graphs to `--out`. Sessions and the output directory are
//! replaced by placeholders, so a second run writes the same transcript.
//!
//! Usage: `cardo-proof [--out DIR]`. `--crash-child PATH` is the internal
//! child the crash leg SIGKILLs mid-commit. `cardo-proof serve --socket PATH`
//! serves the same composition on the cardo wire (`serve.rs`, T-08877).
//! `cardo-proof serve --agent-socket PATH` is the cardo-agent effect-wire
//! reference host (`agent_serve.rs`, cardo-agent v1 §3.6). `--ledger PATH`
//! also serves an S2 ledger as a ledger source, which `cardo-proof ledger
//! --ledger PATH append N | delete SEQ | prune SEQ` writes (`ledger.rs`,
//! wire v2 §3.7). It also projects the seat model in that file through an
//! in-process `LedgerIngest` worker, which `cardo-proof seats --ledger PATH
//! put | runtime | runtime-first | remove | bulk …` writes (`seats.rs`,
//! projections v1 §9).
//! `--clock FILE` reads the runtime's and the seat model's now from FILE, an
//! RFC 3339 time a test rewrites (projections v1 §4).

mod agent_serve;
mod app;
mod batch_fixture;
mod boundaries_fixture;
mod caller_fixture;
mod cli_fixture;
mod conversion_fixture;
mod derived;
mod effects_fixture;
mod feed_fixture;
mod fixture;
mod ledger;
mod long_fixture;
mod openings_fixture;
mod programs;
mod seats;
mod serve;
mod store_fixture;
mod terminal;

use cardo_app::parts::{Idle, Limits, NoWork};
use cardo_core::schema::{
    BooleanSchema, JsonSchema, NumberSchema, ObjectSchema, Schema, StringSchema,
};
use cardo_core::{
    Format, IdempotencyDeclaration, NodeFamilyDeclaration, NodeTypeDeclaration,
    OperationDeclaration, OperationKind, ProviderDeclarations,
};
use cardo_runtime::core_adapter::CoreAdapter;
use cardo_runtime::service::*;
use nonvisual_domain::{NonvisualRules, bindings, contribution, decode_edits};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const WORKER: &str = include_str!("nvext_worker.py");
const INGEST_WORKER: &str = include_str!("nvingest_worker.py");
const INGEST_SOURCE: &str = include_str!("nvingest_source.py");
/// The blocking extension call's bound. The paused worker sleeps 5 s; the
/// idempotency class holds a call for 2 s and cuts it off with a reload.
const CALL_TIMEOUT: Duration = Duration::from_secs(3);
/// Commits the crash child must acknowledge before it is killed.
const CRASH_ACKS: u64 = 25;

fn main() {
    cardo_runtime::declare_component("cardo-proof").expect("declare component");
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    if serve::take_protocol(&mut args) {
        std::process::exit(app::serve().0);
    }
    match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["openings-fixture", ..] => std::process::exit(openings_fixture::run().0),
        ["feed-fixture", ..] => std::process::exit(feed_fixture::run().0),
        ["batch-fixture", ..] => std::process::exit(batch_fixture::run().0),
        ["conversion-fixture", ..] => std::process::exit(conversion_fixture::run().0),
        ["cli-fixture", ..] => std::process::exit(cli_fixture::run().0),
        ["install-python", lib, executable] => programs::install(lib, executable),
        ["serve", "--socket", socket, rest @ ..] if rest.contains(&"--program") => {
            let ledger = rest
                .windows(2)
                .find(|pair| pair[0] == "--ledger")
                .map(|pair| Path::new(pair[1]));
            programs::serve(Path::new(socket), &args[3..], ledger)
        }
        ["--crash-child", path] => crash_child(Path::new(path)),
        [] => run(default_out()),
        ["--out", out] => run(PathBuf::from(out)),
        ["serve", "--socket", socket, "--routed"] => serve::serve_routed(Path::new(socket), true),
        ["serve", "--socket", socket, "--routed", "--no-default"] => {
            serve::serve_routed(Path::new(socket), false)
        }
        ["serve", "--socket", socket] => serve::serve(Path::new(socket), None, false, None),
        ["serve", "--socket", socket, "--ledger", path] => {
            serve::serve(Path::new(socket), Some(Path::new(path)), false, None)
        }
        [
            "serve",
            "--socket",
            socket,
            "--ledger",
            path,
            "--clock",
            clock,
        ] => serve::serve(
            Path::new(socket),
            Some(Path::new(path)),
            false,
            Some(Path::new(clock)),
        ),
        [
            "serve",
            "--socket",
            socket,
            "--ledger",
            path,
            "--subscriptions",
        ] => serve::serve(Path::new(socket), Some(Path::new(path)), true, None),
        ["ledger", "--ledger", path, verb, value] => ledger::command(Path::new(path), verb, value),
        ["seats", "--ledger", path, args @ ..] => seats::command(Path::new(path), args),
        ["serve", "--agent-socket", socket] => agent_serve::serve(Path::new(socket)),
        ["long-fixture", ..] => long_fixture::run(),
        ["caller-fixture", ..] => std::process::exit(caller_fixture::run().0),
        ["store-fixture", ..] => std::process::exit(store_fixture::run().0),
        ["boundaries-fixture", ..] => std::process::exit(boundaries_fixture::run().0),
        ["effects-fixture", ..] => std::process::exit(effects_fixture::run().0),
        ["derived-app", ..] => std::process::exit(derived::run().0),
        ["fixture-app", ..] => std::process::exit(fixture::run().0),
        ["registry", rest @ ..] => fixture::registry(rest),
        _ => {
            eprintln!(
                "usage: cardo-proof [--out DIR] | cardo-proof serve --socket PATH [--routed [--no-default]] [--ledger PATH [--subscriptions | --clock FILE]] [--protocol 2|3] | cardo-proof serve --agent-socket PATH | cardo-proof ledger --ledger PATH (append|poison|delete|prune N | register NAME | cause DOC)"
            );
            std::process::exit(2);
        }
    }
}

fn default_out() -> PathBuf {
    let home = std::env::var_os("HOME").expect("HOME is set");
    PathBuf::from(home).join("praesidium/var/wrkq-artifacts/T-08887")
}

// --- runtime composition ---------------------------------------------------

/// The nonvisual domain on a runtime owner, with the `nvext` worker when a
/// worker directory is given, and the `nvingest` worker too when `ingest`.
/// The nonvisual provider is enabled.
fn start_runtime(worker_dir: Option<&Path>, ingest: bool) -> (RuntimeOwner, KernelClient) {
    start_runtime_with(
        worker_dir,
        ingest,
        Default::default(),
        None,
        None,
        cardo_runtime::clock::system(),
    )
}

/// [`start_runtime`], declaring `sources` in discovery (wire v2 §3.7), and
/// `subscriptions` when given (subscriptions spec §7).
fn start_runtime_with(
    worker_dir: Option<&Path>,
    ingest: bool,
    sources: cardo_runtime::ledger::LedgerSources,
    subscriptions: Option<cardo_store::subscribe::SubscriptionRegistry>,
    seat_model: Option<&Path>,
    clock: cardo_runtime::clock::Clock,
) -> (RuntimeOwner, KernelClient) {
    start_runtime_with_graphs(
        worker_dir,
        ingest,
        sources,
        subscriptions,
        seat_model,
        clock,
        None,
    )
}

fn start_runtime_with_graphs(
    worker_dir: Option<&Path>,
    ingest: bool,
    sources: cardo_runtime::ledger::LedgerSources,
    subscriptions: Option<cardo_store::subscribe::SubscriptionRegistry>,
    seat_model: Option<&Path>,
    clock: cardo_runtime::clock::Clock,
    graphs: Option<&Path>,
) -> (RuntimeOwner, KernelClient) {
    let mut adapter =
        CoreAdapter::<NonvisualRules>::new(|| NonvisualRules, decode_edits, CALL_TIMEOUT)
            .with_format(Format::new("nonvisual", 1))
            .with_clock(clock.clone());
    if let Some(graphs) = graphs {
        adapter.graphs_directory(graphs);
    }
    for binding in bindings() {
        adapter
            .bind(binding.into_binding())
            .expect("nonvisual binding");
    }
    // Answers only once `serve` enables the probe type it attaches.
    adapter.attacher(terminal::TYPE, terminal::attach);
    if let Some(dir) = worker_dir {
        workers(&mut adapter, dir, ingest);
    }

    adapter.ledger_sources(sources);
    if let Some(path) = seat_model {
        seats::register(&mut adapter, path, clock);
    }
    if let Some(registry) = subscriptions {
        adapter.subscriptions(registry);
    }
    let owner = RuntimeOwner::start(
        adapter,
        Arc::new(NoWork),
        Box::new(Idle),
        Limits::default().runtime(),
    );
    let client = owner.client(ClientRole::Tui);
    expect_ok(send(
        &client,
        None,
        "registry.enable",
        contribution().to_json(),
    ));
    (owner, client)
}

/// The `nvext` worker, and with `ingest` the `nvingest` worker and source,
/// from the modules in `dir`.
fn workers(adapter: &mut CoreAdapter<NonvisualRules>, dir: &Path, ingest: bool) {
    let pin = programs::pin();
    adapter.worker("nvext", pin.worker("nvext_worker", &[dir.to_path_buf()]));
    if ingest {
        adapter.source_worker(
            "nvingest",
            pin.worker("nvingest_worker", &[dir.to_path_buf()]),
        );
        adapter.worker(
            "nvingest",
            pin.worker("nvingest_worker", &[dir.to_path_buf()]),
        );
    }
}

fn nvext_declarations() -> ProviderDeclarations {
    let object = |fields: Vec<(&str, Schema)>, required: &[&str]| {
        Schema::Object(ObjectSchema {
            fields: fields
                .into_iter()
                .map(|(name, schema)| (name.to_string(), schema))
                .collect(),
            required: required.iter().map(|name| name.to_string()).collect(),
            nullable: Vec::new(),
            description: String::new(),
        })
    };
    let count = || {
        Schema::Integer(NumberSchema {
            minimum: Some(0.0),
            ..NumberSchema::default()
        })
    };
    let mut provider = ProviderDeclarations::new("nvext", "1");
    provider.node_types.push(NodeTypeDeclaration {
        metadata: None,
        description: "a counter the nvext worker increments".into(),
        hints: Default::default(),
        edits: Default::default(),
        attachable: None,
        name: "nvext.stamp".into(),
        schema_version: 1,
        family: None,
        payload: object(vec![("count", count())], &["count"]),
        capabilities: vec![],
        ports: BTreeMap::new(),
        parents: BTreeMap::new(),
        root: true,
        validate: false,
        natural_key: Vec::new(),
        observation: false,
        live_until: None,
    });
    provider.operations.push(OperationDeclaration {
        replaces: Vec::new(),
        long: false,
        timeout: None,
        // The idempotency class (wire v2 §10) keys calls by `request_id`.
        idempotency: Some(IdempotencyDeclaration::new("request_id")),
        reports_catch_up: false,
        holds: false,
        effect: Default::default(),
        fences: Default::default(),
        description: "increment a stamp node through the nvext worker".into(),
        name: "nvext.stamp".into(),
        kind: OperationKind::Command,
        writes: Vec::new(),
        source: None,
        input: object(
            vec![
                (
                    "id",
                    Schema::String(StringSchema {
                        nonblank: true,
                        ..StringSchema::default()
                    })
                    .described("The id of the stamp node to increment."),
                ),
                (
                    "pause",
                    Schema::Boolean(BooleanSchema::default()).described(
                        "Whether the worker outlives the runtime's call timeout before answering.",
                    ),
                ),
                (
                    "request_id",
                    Schema::String(StringSchema::default()).described(
                        "The idempotency key: a repeat with it answers the first result.",
                    ),
                ),
                (
                    "marker",
                    Schema::String(StringSchema::default())
                        .described("A path the worker writes as the call starts."),
                ),
                (
                    "hold_ms",
                    count().described("How long the worker holds the call open, in ms."),
                ),
                (
                    "tally",
                    Schema::Boolean(BooleanSchema::default())
                        .described("Whether each landing stamps a new node <id>-<n>."),
                ),
            ],
            &["id"],
        ),
        output: object(vec![("count", count())], &["count"]),
        examples: Vec::new(),
    });
    provider.operations.push(OperationDeclaration {
        replaces: Vec::new(),
        long: false,
        timeout: None,
        name: "nvext.wait".into(),
        holds: true,
        kind: OperationKind::Command,
        effect: cardo_core::OperationEffect::Read,
        fences: cardo_core::OperationFences::Graph,
        description: "hold a read answer in the nvext worker".into(),
        input: object(
            vec![
                (
                    "hold_ms",
                    count().described("How long the worker holds the answer, in ms."),
                ),
                (
                    "marker",
                    Schema::String(StringSchema::default())
                        .described("A path the worker writes as the call starts."),
                ),
            ],
            &[],
        ),
        output: object(vec![], &[]),
        writes: Vec::new(),
        source: None,
        idempotency: None,
        reports_catch_up: false,
        examples: Vec::new(),
    });
    provider
}

/// The toy ingest provider (ingest spec §12): `nvingest.tail` tails an
/// append-only file of JSON lines into `nvingest.fact` observations keyed by
/// `key`. `page_size` caps a batch below the runtime's limit; `pause_ms`
/// holds each call open.
fn nvingest_declarations() -> ProviderDeclarations {
    let object = |fields: Vec<(&str, Schema)>, required: &[&str]| {
        Schema::Object(ObjectSchema {
            fields: fields
                .into_iter()
                .map(|(name, schema)| (name.to_string(), schema))
                .collect(),
            required: required.iter().map(|name| name.to_string()).collect(),
            nullable: Vec::new(),
            description: String::new(),
        })
    };
    let text = || {
        Schema::String(StringSchema {
            nonblank: true,
            ..StringSchema::default()
        })
    };
    let mut provider = ProviderDeclarations::new("nvingest", "1");
    provider.node_families.push(NodeFamilyDeclaration {
        name: "nvingest.fact".into(),
        domain_attributes: object(vec![("source", text())], &["source"]),
    });
    provider.node_types.push(NodeTypeDeclaration {
        metadata: None,
        description: "one keyed fact tailed from a JSON Lines file".into(),
        hints: Default::default(),
        edits: Default::default(),
        attachable: None,
        name: "nvingest.fact".into(),
        schema_version: 1,
        family: Some("nvingest.fact".into()),
        payload: object(
            vec![
                ("key", text()),
                (
                    "value",
                    Schema::Json(JsonSchema {
                        description: String::new(),
                    }),
                ),
            ],
            &["key"],
        ),
        capabilities: vec![],
        ports: BTreeMap::new(),
        parents: BTreeMap::new(),
        root: true,
        validate: false,
        natural_key: vec!["key".into()],
        observation: true,
        live_until: None,
    });
    provider.operations.push(OperationDeclaration {
        replaces: Vec::new(),
        long: false,
        timeout: None,
        idempotency: None,
        reports_catch_up: false,
        holds: false,
        effect: Default::default(),
        fences: Default::default(),
        description: "tail a JSON Lines file into nvingest.fact observations".into(),
        name: "nvingest.tail".into(),
        kind: OperationKind::Ingest,
        writes: vec!["nvingest.fact".into()],
        source: Some(cardo_core::SourceDeclaration {
            entry: "nvingest_source".into(),
        }),
        input: object(
            vec![
                (
                    "path",
                    text().described("The JSON Lines file to tail, one fact per line."),
                ),
                (
                    "page_size",
                    Schema::Integer(NumberSchema {
                        minimum: Some(1.0),
                        ..NumberSchema::default()
                    })
                    .described("The most facts one batch carries."),
                ),
                // Holds each call open, so a grader's wake burst lands while
                // a run is in flight. Below the call timeout.
                (
                    "pause_ms",
                    Schema::Integer(NumberSchema {
                        minimum: Some(0.0),
                        maximum: Some(400.0),
                        ..NumberSchema::default()
                    })
                    .described("How long each call is held open, in ms."),
                ),
            ],
            &["path"],
        ),
        output: object(vec![], &[]),
        examples: Vec::new(),
    });
    provider
}

// --- requests ----------------------------------------------------------------

/// Send one command: unguarded, or guarded by a whole-graph fence.
fn send(
    client: &KernelClient,
    fence: Option<TargetFence>,
    operation: &str,
    arguments: Value,
) -> CommandOutcome {
    let command = KernelCommand {
        provider_directory: None,
        connection: None,
        caller: None,
        operation: operation.into(),
        arguments,
        persistence: None,
        cause: None,
    };
    let request = match fence {
        Some(fence) => Request::Command(CommandRequest::Guarded { fence, command }),
        None => Request::Command(CommandRequest::Unguarded(command)),
    };
    let reply = client
        .request(request)
        .expect("admitted")
        .reply
        .recv()
        .expect("reply");
    match reply.outcome {
        RequestOutcome::Command(outcome) => outcome,
        other => panic!("{operation}: unexpected reply {other:?}"),
    }
}

fn expect_ok(outcome: CommandOutcome) -> Value {
    match outcome {
        CommandOutcome::Succeeded { value } => value,
        other => panic!("expected success: {other:?}"),
    }
}

/// A graph's current fence as a guarded command presents it.
fn fence(client: &KernelClient, graph_id: &str, revision: Option<u64>) -> TargetFence {
    let snapshot = client.snapshot().expect("snapshot");
    let readback = &snapshot.graphs[graph_id];
    TargetFence {
        graph_id: Some(graph_id.into()),
        session_token: Some(readback.session_token.clone()),
        expected_revision: Some(revision.unwrap_or(readback.revision)),
        host_incarnation: snapshot.host_incarnation,
        reads: None,
    }
}

fn readback(client: &KernelClient, graph_id: &str) -> (u64, Value) {
    let snapshot = client.snapshot().expect("snapshot");
    let readback = &snapshot.graphs[graph_id];
    (
        readback.revision,
        readback.authored.clone().expect("authored readback"),
    )
}

fn current(graph_id: &str, mut arguments: Value) -> Value {
    arguments["document_id"] = json!(graph_id);
    arguments["target"] = json!("current");
    arguments
}

fn put(id: &str, family: &str, value: Value) -> Value {
    json!({"kind": "nonvisual.put", "id": id, "family": family, "value": value})
}

// --- receipts, from the event stream ---------------------------------------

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
                                let next = format!("<session-{}>", self.sessions.len() + 1);
                                Value::String(self.sessions.entry(session).or_insert(next).clone())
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
                Value::String(text.replace(&*self.out.to_string_lossy(), "<out>"))
            }
            other => other,
        }
    }

    fn finish(self) -> usize {
        let mut text = self.lines.join("\n");
        text.push('\n');
        std::fs::write(self.out.join("transcript.jsonl"), text).expect("write transcript");
        self.lines.len()
    }
}

// --- the proof -------------------------------------------------------------------

fn run(out: PathBuf) {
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
    let lines = t.finish();
    println!(
        "cardo-proof: all legs held; {lines} transcript lines in {}",
        out.display()
    );
}

/// Run the crash child until it has acknowledged enough commits, SIGKILL it
/// mid-loop and return (the last acknowledged revision, acknowledgements).
fn crash(path: &Path) -> (u64, u64) {
    let _ = std::fs::remove_file(path);
    let mut child = cardo_runtime::component_command(std::env::current_exe().expect("current exe"))
        .arg("--crash-child")
        .arg(path)
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn crash child");
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let (mut last, mut acks) = (0, 0);
    while acks < CRASH_ACKS {
        let line = lines.next().expect("child acknowledges").expect("line");
        last = line.strip_prefix("ack ").unwrap().parse().unwrap();
        acks += 1;
    }
    child.kill().expect("SIGKILL crash child");
    child.wait().expect("reap crash child");
    // Acknowledgements the child printed before it died still count.
    for line in lines.map_while(Result::ok) {
        if let Some(revision) = line.strip_prefix("ack ") {
            last = revision.parse().unwrap();
            acks += 1;
        }
    }
    (last, acks)
}

/// The crash child: commit forever to a per-commit graph, printing each
/// acknowledged revision, until the parent kills it.
fn crash_child(path: &Path) {
    let (_owner, client) = start_runtime(None, false);
    expect_ok(send(
        &client,
        None,
        "document.open",
        json!({"document_id": "crash", "durability": {"mode": "per_commit", "path": path}}),
    ));
    let mut stdout = std::io::stdout();
    let mut n = 0u64;
    loop {
        n += 1;
        expect_ok(send(
            &client,
            None,
            "nonvisual.apply_batch",
            current("crash", json!({"edits": [put("c-1", "metric", json!(n))]})),
        ));
        let revision = client.snapshot().expect("snapshot").graphs["crash"].revision;
        writeln!(stdout, "ack {revision}").expect("acknowledge");
        stdout.flush().expect("flush");
    }
}
