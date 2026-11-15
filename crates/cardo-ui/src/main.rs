//! `cardo-ui serve --socket PATH [--state DIR]`: the reference host for the
//! `ui` domain on the cardo wire (wire v2 §4, T-10990).
//!
//! It composes `CoreAdapter<UiRules>` the way `cardo-proof serve` composes
//! the nonvisual domain, with no workers, no ingest and no extension
//! operations. On start it opens the graph `ui` per-commit at
//! `<state>/ui.doms.json`, loading it when the file exists, so a SIGKILLed
//! host restarts at the last committed revision under a new session. The
//! ready line is `{"status": "serving", "socket", "pid", "document": "ui",
//! "revision"}`; loggia reads it. `--state` defaults to `~/.loggia/ui`.
//!
//! The process shape is `cardo-host`'s: one instance per socket (a second
//! exits 75), and SIGTERM or SIGINT stops the wire, then the owner, and
//! removes the socket.
//!
//! `--protocol 3` serves the same composition on protocol 3
//! (`cardo_runtime::wire3`, `docs/cardo-wire-v3.md`) with the one owner named
//! `ui`, and the ready line names the graph as `graph`.

use cardo_core::Format;
use cardo_host::{HostDefault, Idle, NoWork, Shutdown, SingleInstance, expect_ok, ready_line};
use cardo_runtime::core_adapter::CoreAdapter;
use cardo_runtime::service::{ClientRole, RuntimeConfig, RuntimeOwner};
use cardo_runtime::{wire, wire3};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use ui_domain::{GRAPH, UiRules, bindings, contribution, decode_edits};

/// The adapter's extension-call bound. cardo-ui has no workers; the bound is
/// the constructor's, as in cardo-proof.
const CALL_TIMEOUT: Duration = Duration::from_millis(500);
/// The bound on teardown after SIGTERM, as arris uses.
const SHUTDOWN_WATCHDOG: Duration = Duration::from_secs(10);

fn main() {
    cardo_host::declare_component("cardo-ui").expect("declare component");
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let protocol = match args.iter().position(|arg| arg == "--protocol") {
        None => 2,
        Some(at) => {
            let protocol = match args.get(at + 1).map(String::as_str) {
                Some("2") => 2,
                Some("3") => 3,
                _ => usage(),
            };
            args.drain(at..at + 2);
            protocol
        }
    };
    match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["serve", "--socket", socket] => serve(Path::new(socket), default_state(), protocol),
        ["serve", "--socket", socket, "--state", state]
        | ["serve", "--state", state, "--socket", socket] => {
            serve(Path::new(socket), PathBuf::from(state), protocol)
        }
        _ => usage(),
    }
}

fn usage() -> ! {
    eprintln!("usage: cardo-ui serve --socket PATH [--state DIR] [--protocol 2|3]");
    std::process::exit(2);
}

fn default_state() -> PathBuf {
    let home = std::env::var_os("HOME").expect("HOME is set");
    PathBuf::from(home).join(".loggia/ui")
}

fn serve(socket: &Path, state: PathBuf, protocol: u8) {
    let _lock = SingleInstance::acquire(socket).unwrap_or_else(|error| {
        eprintln!("cardo-ui: {error}");
        std::process::exit(error.exit_code());
    });
    let triggers = vec![Shutdown::on_signal()];
    std::fs::create_dir_all(&state).expect("create state dir");
    let mut adapter = CoreAdapter::<UiRules>::new(|| UiRules, decode_edits, CALL_TIMEOUT)
        .with_format(Format::new("ui", 1));
    for binding in bindings() {
        adapter.bind(binding.into_binding()).expect("ui binding");
    }
    let owner = RuntimeOwner::start(
        adapter,
        Arc::new(NoWork),
        Box::new(Idle),
        RuntimeConfig::host_default(),
    );
    let client = owner.client(ClientRole::Tui);
    expect_ok(&client, "registry.enable", contribution().to_json());

    let graph = state.join("ui.doms.json");
    let mut open = json!({"document_id": GRAPH,
        "durability": {"mode": "per_commit", "path": graph}});
    if graph.exists() {
        open["source"] = json!(graph);
    }
    let opened = expect_ok(&client, "document.open", open);

    let (server, ready) = if protocol == 3 {
        (
            wire3::bind(client, "ui", socket),
            json!({"graph": GRAPH, "revision": opened["revision"], "protocol": 3}),
        )
    } else {
        (
            wire::bind(client, socket),
            json!({"document": GRAPH, "revision": opened["revision"]}),
        )
    };
    let server = server.expect("bind socket");
    ready_line(socket, ready);
    if let Err(error) = cardo_host::run(server, owner, triggers, SHUTDOWN_WATCHDOG) {
        eprintln!("cardo-ui: {error}");
        std::process::exit(1);
    }
}
