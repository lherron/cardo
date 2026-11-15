//! Real App and parts hosts for the opaque caller opening.
use cardo_app::parts::{Args, Health, Kernel, Openings, Setup};
use cardo_app::process::{Shutdown, ready_line};
use cardo_app::{App, Exit, GraphHandler, GraphSpec, Long, OperationResult, Unfenced};
use cardo_core::{CoreRules, Format, OperationDeclaration, ProviderDeclarations};
use serde_json::{Value, json};
use std::time::Duration;

fn declaration(name: &str, fences: &str) -> OperationDeclaration {
    serde_json::from_value(json!({"name":name,"fences":fences,"effect":"read",
        "description":"Read the admitted opaque caller.",
        "input":{"kind":"object","fields":{}},"output":{"kind":"json"}}))
    .unwrap()
}
fn provider() -> ProviderDeclarations {
    serde_json::from_value(json!({"provider":"identity","version":"1",
        "operations":[declaration("identity.graph", "document")]}))
    .unwrap()
}
fn graph() -> GraphHandler<CoreRules> {
    GraphHandler::new("identity.graph", "identity", |_, ctx, _| {
        Ok(OperationResult::read(json!({"caller":ctx.caller})))
    })
}
fn short() -> Unfenced {
    Unfenced::new(declaration("identity.short", "none"), |ctx| {
        Ok(json!({"caller":ctx.caller}))
    })
}
fn long() -> Long {
    Long::new(
        declaration("identity.long", "none"),
        Duration::from_secs(10),
        |ctx| Ok(json!({"caller":ctx.caller})),
    )
}
fn admitted(request: &cardo_app::CallerRequest<'_>) -> Option<Value> {
    // Prove the opening sees the original envelope and connection. Product
    // admission may instead consult its own authenticated connection state.
    assert!(request.envelope["op"].is_string());
    let _connection = request.connection;
    Some(json!({"principal":"host", "scope":{"task":"caller-proof"}}))
}
pub fn run() -> Exit {
    let argv: Vec<String> = std::env::args().collect();
    if argv.iter().any(|a| a == "--parts") {
        let words: Vec<String> = argv
            .into_iter()
            .skip(2)
            .filter(|a| a != "--parts")
            .collect();
        let (args, rest) = Args::parse(&words).unwrap();
        assert!(rest.is_empty());
        let root = args.root.unwrap();
        std::fs::create_dir_all(&root).unwrap();
        let socket = args.socket.unwrap_or_else(|| root.join("s"));
        let mut openings = Openings::new();
        openings.format(Format::new("cardo", 1));
        openings.provider(&provider());
        openings.handler(graph().into());
        openings.handler(short().into());
        openings.handler(long().into());
        openings.graph(GraphSpec::new("identity", Format::new("cardo", 1)));
        openings.caller(admitted);
        pin(&mut openings);
        let signals = Shutdown::on_signal();
        let kernel = Kernel::start(
            openings,
            Setup {
                mount: "caller-fixture".into(),
                owner: "caller-fixture".into(),
                graphs: root.join("state/caller-fixture/default/graphs"),
                socket: Some(socket.clone()),
            },
            Health::default(),
        )
        .unwrap();
        let wire = kernel.bind(&socket).unwrap();
        ready_line(&socket, json!({"parts":true}));
        Shutdown::wait(vec![signals]);
        wire.stop();
        wire.join().unwrap();
        kernel.shutdown().unwrap();
        return Exit(0);
    }
    let (mut app, stock) =
        App::with_arguments("caller-fixture", "caller-fixture [--stock]", |rest| {
            Ok(rest.iter().any(|a| a == "--stock"))
        });
    if !stock {
        app = app.caller(admitted);
    }
    if let (Ok(executable), Some(package)) = (
        std::env::var("CARDO_PROOF_PYTHON"),
        std::env::var_os("CARDO_PROOF_PACKAGE_DIR"),
    ) {
        app = app.python(cardo_execution::interpreter::Pin::from_parts(
            executable, package,
        ));
    }
    app.format(Format::new("cardo", 1))
        .graph(GraphSpec::new("identity", Format::new("cardo", 1)))
        .provider(&provider())
        .handlers([
            cardo_app::Handler::from(graph()),
            short().into(),
            long().into(),
        ])
        .run()
}
fn pin(openings: &mut Openings) {
    if let (Ok(executable), Some(package)) = (
        std::env::var("CARDO_PROOF_PYTHON"),
        std::env::var_os("CARDO_PROOF_PACKAGE_DIR"),
    ) {
        openings.python(cardo_execution::interpreter::Pin::from_parts(
            executable, package,
        ));
    }
}
