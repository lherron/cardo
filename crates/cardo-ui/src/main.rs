//! `cardo-ui serve --socket PATH [--state DIR]`: the reference host for the
//! `ui` domain on the cardo wire (wire v2 §4, T-10990).
//!
//! It composes `CoreAdapter<UiDomain>` the way `cardo-proof serve` composes
//! the nonvisual domain, with no workers, no ingest and no extension
//! operations. On start it opens the document `ui` per-commit at
//! `<state>/ui.doms.json`, loading it when the file exists, so a SIGKILLed
//! host restarts at the last committed revision under a new session. The
//! ready line is `{"status": "serving", "socket", "pid", "document": "ui",
//! "revision"}`; loggia reads it. `--state` defaults to `~/.loggia/ui`.
//!
//! The process shape is `cardo-host`'s: one instance per socket (a second
//! exits 75), and SIGTERM or SIGINT stops the wire, then the owner, and
//! removes the socket.

use cardo_core::Format;
use cardo_host::{HostDefault, Idle, NoWork, Shutdown, SingleInstance, expect_ok, ready_line};
use cardo_runtime::core_adapter::CoreAdapter;
use cardo_runtime::service::{ClientRole, RuntimeConfig, RuntimeOwner};
use cardo_runtime::wire;
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use ui_domain::{DOCUMENT, UiDomain, bindings, contribution, decode_edits};

/// The adapter's extension-call bound. cardo-ui has no workers; the bound is
/// the constructor's, as in cardo-proof.
const CALL_TIMEOUT: Duration = Duration::from_millis(500);
/// The bound on teardown after SIGTERM, as arris uses.
const SHUTDOWN_WATCHDOG: Duration = Duration::from_secs(10);

fn main() {
    cardo_host::declare_component("cardo-ui").expect("declare component");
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
        _ => {
            eprintln!("usage: cardo-ui serve --socket PATH [--state DIR]");
            std::process::exit(2);
        }
    }
}

fn default_state() -> PathBuf {
    let home = std::env::var_os("HOME").expect("HOME is set");
    PathBuf::from(home).join(".loggia/ui")
}

fn serve(socket: &Path, state: PathBuf) {
    let _lock = SingleInstance::acquire(socket).unwrap_or_else(|error| {
        eprintln!("cardo-ui: {error}");
        std::process::exit(error.exit_code());
    });
    let triggers = vec![Shutdown::on_signal()];
    std::fs::create_dir_all(&state).expect("create state dir");
    let mut adapter = CoreAdapter::<UiDomain>::new(|| UiDomain, decode_edits, CALL_TIMEOUT)
        .with_format(Format::new("ui", 1));
    for binding in bindings() {
        adapter.bind(binding).expect("ui binding");
    }
    let owner = RuntimeOwner::start(
        adapter,
        Arc::new(NoWork),
        Box::new(Idle),
        RuntimeConfig::host_default(),
    );
    let client = owner.client(ClientRole::Tui);
    expect_ok(&client, "registry.enable", contribution().to_json());

    let document = state.join("ui.doms.json");
    let mut open = json!({"document_id": DOCUMENT,
        "durability": {"mode": "per_commit", "path": document}});
    if document.exists() {
        open["source"] = json!(document);
    }
    let opened = expect_ok(&client, "document.open", open);

    let server = wire::bind(client, socket).expect("bind socket");
    ready_line(
        socket,
        json!({"document": DOCUMENT, "revision": opened["revision"]}),
    );
    if let Err(error) = cardo_host::run(server, owner, triggers, SHUTDOWN_WATCHDOG) {
        eprintln!("cardo-ui: {error}");
        std::process::exit(1);
    }
}
