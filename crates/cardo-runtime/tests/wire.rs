//! The wire library's `"current"` hook, over a real Unix socket.

use cardo_core::document::{CoreDomain, CoreEdit};
use cardo_core::schema::{ObjectSchema, Schema};
use cardo_core::{Format, OperationDeclaration, OperationKind, ProviderDeclarations};
use cardo_runtime::core_adapter::{CoreAdapter, OperationBinding, OperationResult};
use cardo_runtime::service::*;
use cardo_runtime::wire;
use crossbeam_channel::Sender;
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::num::NonZeroUsize;
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::time::Duration;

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
    })
}

/// A runtime with `demo.hooked` and `demo.plain`, both reads of the
/// document's revision, and document `one` open.
fn host() -> (RuntimeOwner, KernelClient) {
    let mut adapter = CoreAdapter::<CoreDomain>::new(
        || CoreDomain,
        |_| Ok(Vec::<CoreEdit>::new()),
        Duration::from_millis(50),
    )
    .with_format(Format::new("demo", 1));
    let mut provider = ProviderDeclarations::new("demo", "1");
    for name in ["demo.hooked", "demo.plain"] {
        adapter
            .bind(OperationBinding {
                name: name.into(),
                provider: "demo".into(),
                declaration: (),
                handler: Box::new(|doc, _, _| {
                    Ok(OperationResult::write(
                        json!({"revision": doc.revision()}),
                        vec![],
                    ))
                }),
            })
            .expect("binding");
        provider.operations.push(OperationDeclaration {
            effect: Default::default(),
            fences: Default::default(),
            description: String::new(),
            name: name.into(),
            kind: OperationKind::Command,
            writes: Vec::new(),
            source: None,
            input: object(&[]),
            output: object(&[("revision", Schema::Integer(Default::default()))]),
        });
    }
    let owner = RuntimeOwner::start(
        adapter,
        Arc::new(NoWork),
        Box::new(Lifecycle),
        RuntimeConfig {
            command_capacity: 32,
            subscription_capacity: 64,
            terminal_tombstone_capacity: NonZeroUsize::new(32).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    let client = owner.client(ClientRole::External);
    for (operation, arguments) in [
        ("registry.enable", provider.to_json()),
        (
            "document.open",
            json!({"document_id": "one", "durability": {"mode": "explicit_save"}}),
        ),
    ] {
        let reply = client
            .request(Request::Command(CommandRequest::Unguarded(KernelCommand {
                operation: operation.into(),
                arguments,
                persistence: None,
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
