//! `cardo-proof caller-fixture`: a kernel that decides who the caller is, for
//! `conformance/caller_context.py` and `conformance/embed_suite.py`.
//!
//! It proves that the value the `caller` opening answers reaches graph, unfenced
//! and long handlers unchanged. It runs as an `App`, or with `--parts` as a
//! kernel composed from `cardo_app::parts` that keeps its own lifecycle. The
//! other flags leave the opening empty, make the start fail, let the kernel stop
//! while its process keeps running, or hold back the record that says it serves.

use cardo_app::parts::{Args, Health, Kernel, Openings, Setup};
use cardo_app::process::{Shutdown, ready_line};
use cardo_app::{App, Exit, GraphHandler, GraphSpec, Long, OperationResult, Unfenced};
use cardo_core::{CoreRules, Format, OperationDeclaration, ProviderDeclarations};
use serde_json::{Value, json};
use std::time::Duration;

fn declaration(name: &str, fences: &str) -> OperationDeclaration {
    serde_json::from_value(json!({"name":name,"fences":fences,"effect":"read",
        "description":"Read the admitted opaque caller.","examples":[{"args":{}}],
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
fn refused_provider() -> ProviderDeclarations {
    serde_json::from_value(json!({"provider":"embed_failure","version":"1",
        "operations":[{"name":"embed_failure.bad","description":"Refuse an undescribed field.",
            "input":{"kind":"object","fields":{"bare":{"kind":"string"}}},
            "output":{"kind":"json"},"examples":[{"args":{}}]}]}))
    .unwrap()
}
pub fn run() -> Exit {
    let argv: Vec<String> = std::env::args().collect();
    let delay_record = argv.iter().any(|a| a == "--delay-record");
    let never_serving_record = argv.iter().any(|a| a == "--never-serving-record");
    let surface_stop = argv.iter().any(|a| a == "--surface-stop");
    let fail_start = argv.iter().any(|a| a == "--fail-start");
    if argv.iter().any(|a| a == "--parts") {
        let words: Vec<String> = argv
            .into_iter()
            .skip(2)
            .filter(|a| {
                !matches!(
                    a.as_str(),
                    "--parts"
                        | "--fail-start"
                        | "--surface-stop"
                        | "--delay-record"
                        | "--never-serving-record"
                )
            })
            .collect();
        let (args, rest) = Args::parse(&words).unwrap();
        assert!(rest.is_empty());
        let root = args.root.unwrap();
        std::fs::create_dir_all(&root).unwrap();
        let socket = args.socket.unwrap_or_else(|| root.join("s"));
        let mut openings = Openings::new();
        openings.format(Format::new("cardo", 1));
        openings.provider(&provider());
        if fail_start {
            openings.provider(&refused_provider());
        }
        openings.handler(graph().into());
        openings.handler(short().into());
        openings.handler(long().into());
        openings.graph(GraphSpec::new("identity", Format::new("cardo", 1)));
        openings.caller(admitted);
        if !surface_stop {
            openings.stop_unsupported("stop caller-fixture through its host signal");
        }
        pin(&mut openings);
        let _lock = cardo_app::parts::Lock::acquire(&socket).unwrap();
        let record_path = cardo_app::parts::record_path(&root, "caller-fixture");
        let logger = cardo_app::parts::Logger::open(
            &root.join("logs/caller-fixture/kernel.log"),
            "caller-fixture",
        )
        .unwrap();
        let routed = logger.clone();
        cardo_runtime::perf::configure_slow_runs(
            Duration::from_millis(250),
            Duration::from_millis(100),
            Some(std::sync::Arc::new(move |line| routed.raw(line))),
        );
        let record = cardo_app::parts::Record::new(
            "caller-fixture",
            None,
            socket.clone(),
            vec!["identity".into()],
            vec![],
            cardo_app::parts::Start {
                by: cardo_app::parts::StartedBy::Foreground,
                argv: std::env::args().collect(),
                cwd: std::env::current_dir().unwrap(),
            },
        );
        record.write(&record_path).unwrap();
        let signals = Shutdown::on_signal();
        let kernel = match Kernel::start(
            openings,
            Setup {
                mount: "caller-fixture".into(),
                owner: "caller-fixture".into(),
                graphs: root.join("state/caller-fixture/default/graphs"),
                socket: Some(socket.clone()),
            },
            Health::default(),
        ) {
            Ok(kernel) => kernel,
            Err(failure) => {
                logger.error(
                    "kernel.start_failed",
                    json!({"code":failure.code,"message":failure.message}),
                );
                record
                    .failed(&failure, logger.path().to_path_buf())
                    .write(&record_path)
                    .unwrap();
                return Exit(1);
            }
        };
        kernel.log_dirs(logger.clone());
        let wire = kernel.bind(&socket).unwrap();
        if delay_record {
            std::thread::sleep(Duration::from_secs(1));
        }
        let record = if never_serving_record {
            record
        } else {
            record.serving(kernel.client().unwrap().host_incarnation())
        };
        record.write(&record_path).unwrap();
        kernel.set_status(json!({"record":record.to_json()}));
        logger.info("kernel.serving", json!({"mount":"caller-fixture"}));
        ready_line(&socket, json!({"parts":true}));
        let surviving_host = if surface_stop {
            let (signal, signalled) = crossbeam_channel::bounded(1);
            std::thread::spawn(move || {
                Shutdown::wait(vec![signals]);
                let _ = signal.send(());
            });
            let stops = kernel.stop_requests();
            crossbeam_channel::select! {
                recv(stops) -> _ => Some(signalled),
                recv(signalled) -> _ => None,
            }
        } else {
            Shutdown::wait(vec![signals]);
            None
        };
        wire.stop();
        wire.join().unwrap();
        kernel.shutdown().unwrap();
        std::fs::remove_file(record_path).unwrap();
        logger.info("kernel.stopped", json!({}));
        if let Some(signalled) = surviving_host {
            logger.info("host.serving_without_kernel", json!({}));
            let _ = signalled.recv();
        }
        return Exit(0);
    }
    let (mut app, stock) =
        App::with_arguments("caller-fixture", "caller-fixture [--stock]", |rest| {
            Ok(rest.iter().any(|a| a == "--stock"))
        });
    if fail_start {
        app = app.provider(&refused_provider());
    }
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
