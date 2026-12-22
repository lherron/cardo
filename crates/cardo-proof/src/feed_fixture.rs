//! `cardo-proof feed-fixture [--parts] [--modules-dir DIR]`: a kernel with one
//! feed written in Rust.
//!
//! It shows a named feed that fails, recovers and catches up. The source fails
//! until `feedproof.recover` is called, which also wakes the feed. With
//! `--modules-dir` it does not fail, and it reads the value it reports from
//! `data/value` in the module `feed-fixture.settings`. `--parts` composes the same
//! kernel from `cardo_app::parts`.

use cardo_app::parts::{Args, Health, Kernel, Limits, Openings, Setup};
use cardo_app::{App, Exit, Feed, GraphSpec, Unfenced};
use cardo_core::{Format, OperationDeclaration, ProviderDeclarations};
use cardo_runtime::core_adapter::{WorkerCall, WorkerFactory};
use cardo_runtime::service::DispatchFailure;
use cardo_store::ledger::{Wake, Waker};
use serde_json::{Value, json};
use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

struct Worker {
    failed: Arc<AtomicBool>,
    module_data: bool,
    value: u64,
}

impl WorkerCall for Worker {
    fn registry(
        &mut self,
        snapshot: Arc<cardo_core::RegistrySnapshot>,
        _: Duration,
    ) -> Result<(), DispatchFailure> {
        if self.module_data
            && let Some(directory) = snapshot.provider_directory("feed-fixture.settings")
        {
            self.value = std::fs::read_to_string(directory.join("data/value"))
                .expect("read fixture module data")
                .trim()
                .parse()
                .expect("fixture module data is an integer");
        }
        Ok(())
    }

    fn call(
        &mut self,
        operation: &str,
        input: Value,
        _: Duration,
    ) -> Result<Value, DispatchFailure> {
        assert_eq!(operation, "feedproof.run");
        assert_eq!(input["config"], json!({"label":"named"}));
        std::thread::sleep(Duration::from_millis(300));
        if self.failed.load(Ordering::SeqCst) {
            return Err(DispatchFailure {
                code: "feed_source_failed".into(),
                message: "the fixture source failed".into(),
                details: json!({}),
            });
        }
        Ok(
            json!({"cursor":self.value,"more":false,"edits":[{"kind":"upsert","type":"feedproof.item",
            "key":{"key":"observed"},"payload":{"key":"observed","value":self.value}}]}),
        )
    }
    fn shutdown(&mut self) {}
}
fn provider() -> ProviderDeclarations {
    serde_json::from_value(json!({"provider":"feedproof","version":"1","node_families":[{"name":"feedproof.item","domain_attributes":{"kind":"object","required":["source"],"fields":{"source":{"kind":"string"}}}}],"node_types":[{
        "name":"feedproof.item","family":"feedproof.item","schema_version":1,"root":true,"observation":true,"natural_key":["key"],
        "payload":{"kind":"object","required":["key","value"],"fields":{
            "key":{"kind":"string"},"value":{"kind":"integer"}}}}],"operations":[{
        "name":"feedproof.run","kind":"ingest","writes":["feedproof.item"],
        "description":"Read the acceptance source.","examples":[{"args":{"label":"named"}}],
        "input":{"kind":"object","required":["label"],"fields":{"label":{"kind":"string","description":"The source label."}}},
        "output":{"kind":"json"}}]})).unwrap()
}
fn control(failed: Arc<AtomicBool>, wake: Waker) -> Unfenced {
    let declaration: OperationDeclaration =
        serde_json::from_value(json!({"name":"feedproof.recover",
        "fences":"none","effect":"write","description":"Recover and wake the acceptance source.",
        "input":{"kind":"object","fields":{}},"output":{"kind":"json"},"examples":[{"args":{}}]}))
        .unwrap();
    Unfenced::new(declaration, move |_| {
        failed.store(false, Ordering::SeqCst);
        Ok(json!({"woken":wake.notify(2)}))
    })
}
pub fn run() -> Exit {
    fn modules_argument(rest: &[String]) -> Result<Option<PathBuf>, String> {
        match rest {
            [] => Ok(None),
            [flag, dir] if flag == "--modules-dir" => Ok(Some(dir.into())),
            _ => Err("expected --modules-dir DIR".into()),
        }
    }
    let argv: Vec<String> = std::env::args().collect();
    let module_data = argv.iter().any(|arg| arg == "--modules-dir");
    let failed = Arc::new(AtomicBool::new(!module_data));
    let worker: WorkerFactory = {
        let failed = failed.clone();
        Arc::new(move || {
            Box::new(Worker {
                failed: failed.clone(),
                module_data,
                value: 2,
            })
        })
    };
    let (wake, source) = Wake::pair();
    let feed = Feed::new(
        "feed",
        "named",
        "feedproof.run",
        json!({"label":"named"}),
        Duration::from_secs(3600),
        worker,
    )
    .wake(source);
    let graph = GraphSpec::new("feed", Format::new("feedproof", 1))
        .durability(cardo_app::Durability::None)
        .rebuildable(true);
    let control = control(failed, wake);
    let limits = Limits {
        ingest_slow_run: Duration::from_secs(5),
        ingest_slow_cpu: Duration::from_secs(5),
        ..Limits::default()
    };
    if argv.iter().any(|a| a == "--parts") {
        let words: Vec<String> = argv
            .into_iter()
            .skip(2)
            .filter(|a| a != "--parts")
            .collect();
        let (args, rest) = Args::parse(&words).unwrap();
        let modules = modules_argument(&rest).unwrap();
        let root = args.root.unwrap();
        std::fs::create_dir_all(&root).unwrap();
        let socket = args.socket.unwrap_or_else(|| root.join("s"));
        let logger = cardo_app::parts::Logger::open(
            &root.join("logs/feed-fixture/kernel.log"),
            "feed-fixture",
        )
        .unwrap();
        let routed = logger.clone();
        cardo_runtime::perf::configure_slow_runs(
            Duration::from_millis(250),
            Duration::from_millis(100),
            Some(Arc::new(move |line| routed.raw(line))),
        );
        let mut openings = Openings::new();
        openings.provider(&provider());
        openings.graph(graph);
        openings.handler(control.into());
        openings.feed(feed);
        openings.limits(limits);
        if let Some(modules) = modules {
            openings.modules_dir(modules);
        }
        let signals = cardo_app::process::Shutdown::on_signal();
        let kernel = Kernel::start(
            openings,
            Setup {
                mount: "feed-fixture".into(),
                owner: "feed-fixture".into(),
                graphs: root.join("graphs"),
                socket: Some(socket.clone()),
            },
            Health::default(),
        )
        .unwrap();
        let wire = kernel.bind(&socket).unwrap();
        cardo_app::process::ready_line(&socket, json!({"parts":true}));
        cardo_app::process::Shutdown::wait(vec![signals]);
        wire.stop();
        wire.join().unwrap();
        kernel.shutdown().unwrap();
        Exit(0)
    } else {
        let (app, modules) = App::with_argv(
            "feed-fixture",
            "feed-fixture [--modules-dir DIR]",
            &argv[2..],
            modules_argument,
        );
        let app = if let Some(modules) = modules {
            app.modules_dir(modules)
        } else {
            app
        };
        app.provider(&provider())
            .graph(graph)
            .handlers([control])
            .limits(limits)
            .feed(feed)
            .run()
    }
}
