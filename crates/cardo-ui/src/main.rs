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

use cardo_core::Format;
use cardo_runtime::core_adapter::CoreAdapter;
use cardo_runtime::service::*;
use cardo_runtime::wire;
use crossbeam_channel::Sender;
use serde_json::{Value, json};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use ui_domain::{DOCUMENT, UiDomain, bindings, contribution, decode_edits};

/// The adapter's extension-call bound. cardo-ui has no workers; the bound is
/// the constructor's, as in cardo-proof.
const CALL_TIMEOUT: Duration = Duration::from_millis(500);

fn main() {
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

struct NoWork;
impl WorkExecutor for NoWork {
    fn start(&self, _: WorkRequest, _: Sender<WorkCompletion>) -> Result<(), ExecutorFailure> {
        Err(ExecutorFailure {
            code: "unexpected_work".into(),
            message: "cardo-ui runs no async work".into(),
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
        let _ = completion.send(Ok(result));
        Ok(())
    }
    fn join(self: Box<Self>) -> Result<(), LifecycleFailure> {
        Ok(())
    }
}

fn send(client: &KernelClient, operation: &str, arguments: Value) -> Value {
    let command = KernelCommand {
        operation: operation.into(),
        arguments,
        persistence: None,
        cause: None,
    };
    let reply = client
        .request(Request::Command(CommandRequest::Unguarded(command)))
        .expect("admitted")
        .reply
        .recv()
        .expect("reply");
    match reply.outcome {
        RequestOutcome::Command(CommandOutcome::Succeeded { value }) => value,
        other => {
            eprintln!("cardo-ui: {operation} failed: {other:?}");
            std::process::exit(1);
        }
    }
}

fn serve(socket: &Path, state: PathBuf) {
    std::fs::create_dir_all(&state).expect("create state dir");
    let mut adapter = CoreAdapter::<UiDomain>::new(|| UiDomain, decode_edits, CALL_TIMEOUT)
        .with_format(Format::new("ui", 1));
    for binding in bindings() {
        adapter.bind(binding).expect("ui binding");
    }
    let owner = RuntimeOwner::start(
        adapter,
        Arc::new(NoWork),
        Box::new(Lifecycle),
        RuntimeConfig {
            command_capacity: 64,
            subscription_capacity: 4096,
            terminal_tombstone_capacity: NonZeroUsize::new(64).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    let client = owner.client(ClientRole::Tui);
    send(&client, "registry.enable", contribution().to_json());

    let document = state.join("ui.doms.json");
    let mut open = json!({"document_id": DOCUMENT,
        "durability": {"mode": "per_commit", "path": document}});
    if document.exists() {
        open["source"] = json!(document);
    }
    let opened = send(&client, "document.open", open);

    let server = wire::bind(client, socket).expect("bind socket");
    println!(
        "{}",
        json!({"status": "serving", "socket": socket, "pid": std::process::id(),
               "document": DOCUMENT, "revision": opened["revision"]})
    );
    server.run().expect("serve socket");
}
