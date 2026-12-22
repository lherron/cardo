//! `cardo-proof store-fixture [--schema 1|2|bad] [--auto]`: a kernel with its own
//! SQLite tables in the database `cardo-app` manages, for
//! `conformance/store_suite.py`.
//!
//! It proves that a keyed operation is answered from the database after a
//! restart and never runs twice. It also shows product migrations (`--schema`),
//! durable timers, and the database a kernel gets without declaring one
//! (`--auto`).

use cardo_app::{
    App, Call, Context, Exit, Failure, GraphHandler, GraphSpec, OperationResult, Service, Unfenced,
};
use cardo_core::{Format, OperationDeclaration, OperationEffect};
use cardo_store::ledger::Ledger;
use cardo_store::{Migration, Migrations, Step, timers};
use serde_json::{Value, json};
use std::time::Duration;

const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "effects",
        step: Step::Sql(
            "CREATE TABLE effects (key TEXT PRIMARY KEY, runs INTEGER NOT NULL); CREATE TABLE fired (key TEXT PRIMARY KEY);",
        ),
    },
    Migration {
        version: 2,
        name: "added",
        step: Step::Sql("CREATE TABLE added (value TEXT);"),
    },
];
fn failure(error: impl std::fmt::Display) -> Failure {
    Failure::new(
        "store_error",
        error.to_string(),
        "inspect the managed database",
    )
}
fn declaration(name: &str, graph: bool, keyed: bool) -> OperationDeclaration {
    let mut value = json!({"name": name, "description": "managed store reference operation", "effect": "write",
        "fences": if graph { "document" } else { "none" },
        "input": {"kind":"object", "required":["key"], "fields": {
            "key": {"kind":"string", "description":"effect identity"},
            "hold_ms": {"kind":"integer", "description":"delay after writing"},
            "panic": {"kind":"boolean", "description":"panic after writing"},
            "before": {"kind":"boolean", "description":"panic before writing"},
            "through": {"kind":"integer", "description":"prune rows up to this seq"},
            "fail": {"kind":"boolean", "description":"refuse after writing"},
            "threaded": {"kind":"boolean", "description":"write on another thread"}
        }}, "output":{"kind":"json"}});
    if keyed {
        value["idempotency"] = json!({"field":"key", "horizon_s":3600});
    }
    serde_json::from_value(value).expect("store declaration")
}
fn effect(store: &cardo_store::Store, args: &Value) -> Result<Value, Failure> {
    let key = args["key"].as_str().unwrap();
    assert!(args["before"] != true, "panic before managed write");
    let write = |store: &cardo_store::Store, key: &str| {
        store.write(|tx| {
            tx.execute("INSERT INTO effects(key,runs) VALUES (?1,1) ON CONFLICT(key) DO UPDATE SET runs=runs+1", [key])?;
            Ok(tx.query_row("SELECT runs FROM effects WHERE key=?1", [key], |r| r.get::<_, i64>(0))?)
        }).map_err(failure)
    };
    let runs = if args["threaded"] == true {
        let store = store.clone();
        let key = key.to_string();
        std::thread::spawn(move || write(&store, &key))
            .join()
            .expect("write thread")?
    } else {
        write(store, key)?
    };
    std::thread::sleep(Duration::from_millis(args["hold_ms"].as_u64().unwrap_or(0)));
    assert!(
        args["panic"] != true,
        "managed store effect committed before panic"
    );
    if args["fail"] == true {
        return Err(failure("refused after the managed write"));
    }
    Ok(json!({"runs":runs}))
}
struct TimerService;
impl Service for TimerService {
    fn name(&self) -> String {
        "durable-timers".into()
    }
    fn start(&mut self, ctx: &Context) -> Result<(), Failure> {
        let store = ctx.store().expect("managed store").clone();
        let stop = ctx.stopping().clone();
        ctx.spawn("tick", move || {
            let mut scheduler = timers::Scheduler::new();
            scheduler.on_timer("fixture", |tx, timer| {
                tx.execute("INSERT INTO fired(key) VALUES (?1)", [&timer.key])?;
                Ok(timers::Fire::Done)
            });
            while !stop.wait(Duration::from_millis(20)) {
                store
                    .tick(&mut scheduler, timers::now_ms())
                    .map_err(failure)?;
            }
            Ok(())
        })
        .map_err(failure)
    }
}
pub fn run() -> Exit {
    let (mut app, version) = App::with_arguments(
        "store-fixture",
        "store-fixture [--schema 1|2|bad] [--auto]",
        |rest| {
            let mut words = rest.iter().map(String::as_str);
            if words.next() != Some("store-fixture") {
                return Err("expected store-fixture".into());
            }
            let mut version = "1";
            while let Some(word) = words.next() {
                match word {
                    "--auto" => version = "auto",
                    "--schema" => version = words.next().ok_or("--schema needs a version")?,
                    _ => return Err(format!("unknown {word}")),
                }
            }
            Ok(version.to_string())
        },
    );
    if let (Ok(python), Some(package)) = (
        std::env::var("CARDO_PROOF_PYTHON"),
        std::env::var_os("CARDO_PROOF_PACKAGE_DIR"),
    ) {
        app = app.python(cardo_execution::interpreter::Pin::from_parts(
            python, package,
        ));
    }
    let auto = version == "auto";
    if !auto {
        let migrations = match version.as_str() {
            "1" => Migrations::new("fixture", &MIGRATIONS[..1]),
            "2" => Migrations::new("fixture", MIGRATIONS),
            "bad" => Migrations::new(
                "fixture",
                &[Migration {
                    version: 1,
                    name: "broken",
                    step: Step::Sql("THIS IS NOT SQL"),
                }],
            ),
            _ => return Exit::USAGE,
        };
        app = app.store(migrations).service(TimerService);
    }
    let keyed = Unfenced::new(declaration("store.effect", false, true), |call: &Call| {
        if call.args["key"] == "auto" {
            return Ok(json!({"database":call.store.expect("automatic store").path()}));
        }
        effect(call.store.expect("managed store"), call.args)
    });
    let schedule = Unfenced::new(
        declaration("store.schedule", false, false),
        |call: &Call| {
            call.store
                .expect("managed store")
                .write(|tx| {
                    timers::schedule(
                        tx,
                        "fixture",
                        call.args["key"].as_str().unwrap(),
                        timers::now_ms() + call.args["hold_ms"].as_i64().unwrap_or(1000),
                        "{}",
                    )
                })
                .map_err(failure)?;
            Ok(json!({"scheduled":true}))
        },
    );
    // A ledger's owner prunes it through its own connection.
    let prune = Unfenced::new(declaration("store.prune", false, false), |call: &Call| {
        let store = call.store.expect("managed store");
        let mut conn = rusqlite::Connection::open(store.path()).map_err(failure)?;
        let deleted = Ledger::new(call.args["key"].as_str().unwrap())
            .prune_through(
                &mut conn,
                call.args["through"].as_i64().unwrap(),
                100,
                Duration::from_millis(50),
            )
            .map_err(failure)?;
        Ok(json!({"deleted": deleted}))
    });
    // Declared a read, but its handler writes the managed store.
    let mut read_decl = declaration("store.read_effect", true, true);
    read_decl.effect = OperationEffect::Read;
    let read = GraphHandler::new("store.read_effect", "store", |view, _, args| {
        let value = effect(view.store().expect("graph store"), &args)
            .map_err(|e| cardo_core::Refusal::invalid("store_error", e.to_string()))?;
        Ok(OperationResult::read(value))
    });
    let graph_decl = declaration("store.graph_effect", true, true);
    let graph = GraphHandler::new("store.graph_effect", "store", |view, _, args| {
        let value = effect(view.store().expect("graph store"), &args)
            .map_err(|e| cardo_core::Refusal::invalid("store_error", e.to_string()))?;
        Ok(OperationResult::read(value))
    });
    app.provider_json(json!({"provider":"store", "version":"1", "node_types":[], "hierarchies":[], "operations":[graph_decl, read_decl]}))
        .graph(GraphSpec::new("gate", Format::new("store-fixture", 1)))
        .handlers([cardo_app::Handler::from(keyed), schedule.into(), prune.into(), graph.into(), read.into()]).run()
}
