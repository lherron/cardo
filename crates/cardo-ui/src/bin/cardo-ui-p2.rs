//! `cardo-ui-p2 serve --socket PATH [--state DIR]`: the `ui` domain on
//! protocol 2 of the cardo wire (wire v2 §4, T-10990), kept for Loggia
//! until it moves to protocol 3 and `cardo-ui` (T-13538). It goes with
//! protocol 2 (T-13544).
//!
//! It composes `CoreAdapter<UiRules>` the way `cardo-proof serve` composes
//! the nonvisual domain, with no workers, no ingest and no extension
//! operations. On start it opens the graph `ui` per-commit at
//! `<state>/ui.doms.json`, loading it when the file exists, so a SIGKILLed
//! host restarts at the last committed revision under a new session. The
//! ready line is `{"status": "serving", "socket", "pid", "document": "ui",
//! "revision"}`; loggia reads it. `--state` defaults to `~/.loggia/ui`.
//!
//! The process shape is composed by hand from `cardo_app::process` and
//! `cardo_app::parts`: one instance per socket (a second exits 75), and
//! SIGTERM or SIGINT stops the wire, then the owner, and removes the socket.

use cardo_app::parts::{Idle, Limits, Lock, NoWork};
use cardo_app::process::{Shutdown, expect_ok, ready_line};
use cardo_core::Format;
use cardo_runtime::core_adapter::CoreAdapter;
use cardo_runtime::service::{ClientRole, RuntimeOwner};
use cardo_runtime::wire;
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
    cardo_runtime::declare_component("cardo-ui-p2").expect("declare component");
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["serve", "--socket", socket] => serve(Path::new(socket), default_state()),
        ["serve", "--socket", socket, "--state", state]
        | ["serve", "--state", state, "--socket", socket] => {
            serve(Path::new(socket), PathBuf::from(state))
        }
        _ => usage(),
    }
}

fn usage() -> ! {
    eprintln!("usage: cardo-ui-p2 serve --socket PATH [--state DIR]");
    std::process::exit(2);
}

fn default_state() -> PathBuf {
    let home = std::env::var_os("HOME").expect("HOME is set");
    PathBuf::from(home).join(".loggia/ui")
}

fn serve(socket: &Path, state: PathBuf) {
    let _lock = Lock::acquire(socket).unwrap_or_else(|error| {
        eprintln!("cardo-ui-p2: {error}");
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
        Limits::default().runtime(),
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

    let server = wire::bind(client, socket);
    let ready = json!({"document": GRAPH, "revision": opened["revision"]});
    let server = server.expect("bind socket");
    ready_line(socket, ready);
    if let Err(error) = cardo_app::process::run(server, owner, triggers, SHUTDOWN_WATCHDOG) {
        eprintln!("cardo-ui-p2: {error}");
        std::process::exit(1);
    }
}
