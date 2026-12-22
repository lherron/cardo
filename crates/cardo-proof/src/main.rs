//! The end-to-end proof that cardo works, and the kernels its test suites run.
//!
//! You would not depend on this crate. Run it to check cardo on your machine, or
//! read it for working examples of each part of `cardo-app`; `app.rs` is the
//! one to start with.
//!
//! With no command it runs the proof in `scenario.rs`: it edits, saves, reopens
//! and crashes real graphs, with a real Python worker, and checks each result.
//! It writes `transcript.jsonl` and the saved graphs to `--out`, or to
//! `./cardo-proof-out`. Session names and the output path are replaced by
//! placeholders, so a second run writes the same transcript.
//!
//! From a checkout:
//!
//! ```sh
//! export CARDO_PROOF_PYTHON="$(command -v python3)"
//! export CARDO_PROOF_PACKAGE_DIR="$PWD/crates/cardo-execution/python"
//! out="$(mktemp -d)"
//! cargo run -p cardo-proof -- --out "$out"
//! # prints one JSON line per step, then "cardo-proof: all legs held"
//! ```
//!
//! The two variables name the Python and the `cardo` package to use. An
//! installed binary (`just install-proof`) does not need them.
//!
//! The other commands start kernels, or write to the files those kernels read:
//!
//! | Command | File |
//! |---|---|
//! | `serve`: the reference kernel most suites run | `app.rs` |
//! | `serve --agent-socket PATH`: agent tool calls | `agent_serve.rs` |
//! | `serve --socket PATH --program ENTRY`: one supervised Python program | `programs.rs` |
//! | `ledger --ledger PATH ...`: write the ledger `serve` reads | `ledger.rs` |
//! | `seats --ledger PATH ...`: write the seat model `serve` projects | `seats.rs` |
//! | `NAME-fixture`, `derived-app`, `fixture-app`: a kernel for one feature | the file of that name |
//! | `registry [--root DIR]`: list registered kernels | `fixture.rs` |
//! | `install-python LIB PYTHON`: used by `just install-proof` | `programs.rs` |
//!
//! `--crash-child PATH` is internal: the proof starts it and kills it while it
//! commits.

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
mod modules_fixture;
mod openings_fixture;
mod programs;
mod scenario;
mod seats;
mod serve;
mod store_fixture;
mod terminal;

use scenario::run;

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
    let args: Vec<String> = std::env::args().skip(1).collect();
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
        ["ledger", "--ledger", path, verb, value] => ledger::command(Path::new(path), verb, value),
        ["seats", "--ledger", path, args @ ..] => seats::command(Path::new(path), args),
        ["serve", "--agent-socket", socket] => agent_serve::serve(Path::new(socket)),
        ["serve", ..] => std::process::exit(app::serve().0),
        ["long-fixture", ..] => long_fixture::run(),
        [
            "modules-fixture",
            "--root",
            root,
            "--socket",
            socket,
            "--modules-dir",
            directory,
        ] => modules_fixture::run(Path::new(root), Path::new(socket), Path::new(directory)),
        ["caller-fixture", ..] => std::process::exit(caller_fixture::run().0),
        ["store-fixture", ..] => std::process::exit(store_fixture::run().0),
        ["boundaries-fixture", ..] => std::process::exit(boundaries_fixture::run().0),
        ["effects-fixture", ..] => std::process::exit(effects_fixture::run().0),
        ["derived-app", ..] => std::process::exit(derived::run().0),
        ["fixture-app", ..] => std::process::exit(fixture::run().0),
        ["registry", rest @ ..] => fixture::registry(rest),
        _ => {
            eprintln!(
                "usage: cardo-proof [--out DIR] | cardo-proof serve --socket PATH [--routed [--no-default]] [--ledger PATH [--subscriptions | --clock FILE]] [--protocol 3] | cardo-proof serve --agent-socket PATH | cardo-proof ledger --ledger PATH (append|poison|delete|prune N | register NAME | cause DOC)"
            );
            std::process::exit(2);
        }
    }
}

/// `./cardo-proof-out` in the working directory.
fn default_out() -> PathBuf {
    PathBuf::from("cardo-proof-out")
}

// --- runtime composition ---------------------------------------------------

/// The nonvisual domain on a runtime owner, with the `nvext` worker when a
/// worker directory is given, and the `nvingest` worker too when `ingest`.
/// The nonvisual provider is enabled.
fn start_runtime(worker_dir: Option<&Path>, ingest: bool) -> (RuntimeOwner, KernelClient) {
    start_runtime_with_graphs(worker_dir, ingest, Default::default(), None)
}

fn start_runtime_with_graphs(
    worker_dir: Option<&Path>,
    ingest: bool,
    sources: cardo_runtime::ledger::LedgerSources,
    graphs: Option<&Path>,
) -> (RuntimeOwner, KernelClient) {
    let mut adapter =
        CoreAdapter::<NonvisualRules>::new(|| NonvisualRules, decode_edits, CALL_TIMEOUT)
            .with_format(Format::new("nonvisual", 1));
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
        errors: Vec::new(),
        replaces: Vec::new(),
        long: false,
        timeout: None,
        // The idempotency class (`docs/cardo-wire-v3.md` §16) keys calls by `request_id`.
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
        errors: Vec::new(),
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

/// The toy ingest provider (`docs/cardo-ingest-v1.md` §12): `nvingest.tail` tails an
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
        errors: Vec::new(),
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
                // Holds each call open, so a suite's wake burst lands while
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
        CommandOutcome::Succeeded { value } | CommandOutcome::Read { value, .. } => value,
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
