//! `cardo-proof fixture-app NAME [FLAG]...`: a small kernel for watching what
//! `cardo-app` does when something goes wrong.
//!
//! It shows how a kernel answers handlers that panic, services that fail and
//! declarations it must refuse. Flags, besides the standard arguments:
//!
//! - `--essential NAME`, `--optional NAME` add a service of that kind;
//!   `--fail-start NAME` adds an essential one that refuses to start.
//! - `--graph` opens one graph, `gate`, whose rules panic on request.
//!   `--existing` does too, and requires its file to exist.
//! - `--batch-seconds N` sets the deadline of a batch.
//! - `--bad-current` maps `fixture.mark` to a graph the kernel does not open, and
//!   `--undescribed` adds an input field with no description. Each refuses the
//!   start.
//!
//! Operations that need no graph:
//!
//! - `fixture.echo {value}` answers its value.
//! - `fixture.fail_service {service}` makes that service's thread fail.
//! - `fixture.wait {timeout_ms}` waits until `gate` holds a node `release`.
//! - `fixture.keyed_panic {key}` (idempotency on `key`) counts, then panics.
//! - `fixture.count` answers how many times `keyed_panic` ran.
//!
//! Operations on `gate`:
//!
//! - `fixture.take_id {panic}` reserves one id and answers it, or panics.
//! - `fixture.mark {name, n}` writes without the caller sending a fence
//!   (`App::current`). `fixture.mark_unmapped` is the same write, not mapped.
//! - `fixture.refuse {rule}` refuses with that rule.
//! - `fixture.copy {from, id}` reads node `from` and creates `id` with its `n`
//!   plus one, refusing `node_missing` when `from` is absent.
//! - `fixture.nap {ms}` sleeps, then writes nothing.
//! - `fixture.boom {}` panics.
//!
//! `cardo-proof registry [--root DIR]` prints the registry's records, one
//! JSON line each, with whether each is live (`cardo_app::record::list`).

use cardo_app::args::default_root;
use cardo_app::{
    App, Call, Context, Exit, Failure, GraphHandler, GraphSpec, OperationResult, Service, Unfenced,
};
use cardo_core::graph::Rules;
use cardo_core::graph_data::Candidate;
use cardo_core::{
    Context as RulesContext, CoreEdit, CoreRules, Format, OperationDeclaration, Refusal,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const USAGE: &str = "fixture-app NAME [--graph] [--batch-seconds N] [--optional NAME]... \
     [--essential NAME]... [--fail-start NAME]";

/// Core edits, and a panic in validation when a node's payload says so.
#[derive(Clone, Copy)]
struct PanicRules;

impl Rules for PanicRules {
    type Edit = CoreEdit;

    fn apply(
        &self,
        candidate: &mut Candidate,
        edits: &[CoreEdit],
        context: &RulesContext,
    ) -> Result<(), Refusal> {
        CoreRules.apply(candidate, edits, context)
    }

    fn validate(&self, nodes: &cardo_core::Nodes, _context: &RulesContext) -> Result<(), Refusal> {
        if let Some(node) = nodes.values().find(|node| node.payload["panic"] == true) {
            panic!("fixture rules asked to panic by node {}", node.id);
        }
        Ok(())
    }
}

type Flags = Arc<Mutex<BTreeMap<String, Arc<AtomicBool>>>>;

/// A service whose thread runs until it is stopped or made to fail.
struct Fixture {
    name: String,
    fail_start: bool,
    fail: Arc<AtomicBool>,
}

impl Service for Fixture {
    fn name(&self) -> String {
        self.name.clone()
    }

    fn start(&mut self, ctx: &Context) -> Result<(), Failure> {
        if self.fail_start {
            return Err(Failure::new(
                "fixture_start_refused",
                format!("{} was told to refuse its start", self.name),
                "start the fixture without --fail-start",
            ));
        }
        let (fail, stop, log, name) = (
            self.fail.clone(),
            ctx.stopping().clone(),
            ctx.log().clone(),
            self.name.clone(),
        );
        log.info("fixture.service.started", json!({"service": name}));
        ctx.spawn("loop", move || {
            while !stop.wait(Duration::from_millis(20)) {
                if fail.load(Ordering::SeqCst) {
                    return Err(Failure::new(
                        "fixture_failed",
                        format!("{name} was made to fail by fixture.fail_service"),
                        "start the app again",
                    ));
                }
            }
            Ok(())
        })
        .map_err(|error| Failure::new("thread_failed", error.to_string(), "retry"))
    }

    fn stop(&mut self) {
        eprintln!("fixture: service {} stopping", self.name);
    }
}

fn declaration(value: Value) -> OperationDeclaration {
    serde_json::from_value(value).expect("a fixture declaration")
}

fn unfenced(flags: Flags, calls: Arc<AtomicU64>) -> Vec<Unfenced> {
    let object = |fields: Value, required: Value| json!({"kind": "object", "fields": fields, "required": required});
    let op = |name: &str, effect: &str, input: Value| {
        let mut declared = json!({"name": name, "input": input, "output": {"kind": "json"},
            "fences": "none", "effect": effect});
        if name == "fixture.keyed_panic" {
            declared["idempotency"] = json!({"field": "key", "horizon_s": 600});
        }
        declaration(declared)
    };
    let counted = calls.clone();
    vec![
        Unfenced::new(
            op(
                "fixture.echo",
                "read",
                object(
                    json!({"value": {"kind": "json", "description": "Any JSON value, answered as given."}}),
                    json!(["value"]),
                ),
            ),
            |call: &Call| Ok(json!({"value": call.args["value"]})),
        ),
        Unfenced::new(
            op(
                "fixture.fail_service",
                "write",
                object(
                    json!({"service": {"kind": "string", "description": "The fixture service to make fail."}}),
                    json!(["service"]),
                ),
            ),
            move |call: &Call| {
                let name = call.args["service"].as_str().unwrap_or_default();
                let flag = flags.lock().unwrap().get(name).cloned().ok_or_else(|| {
                    Failure::new(
                        "service_unknown",
                        format!("no fixture service {name}"),
                        "name a service the fixture was started with",
                    )
                })?;
                flag.store(true, Ordering::SeqCst);
                Ok(json!({"failing": name}))
            },
        ),
        Unfenced::new(
            op(
                "fixture.wait",
                "read",
                object(
                    json!({"timeout_ms": {"kind": "integer", "minimum": 0, "description": "How long to wait for the release node, in ms."}}),
                    json!(["timeout_ms"]),
                ),
            ),
            |call: &Call| {
                let client = call.client.ok_or_else(|| {
                    Failure::new("no_owner", "no owner to read", "start with --graph")
                })?;
                let started = Instant::now();
                let bound = Duration::from_millis(call.args["timeout_ms"].as_u64().unwrap_or(0));
                loop {
                    // Reads are the owner's readback, as the wire's inspect.
                    let snapshot = client.snapshot().map_err(|failure| {
                        Failure::new(&failure.code, failure.message, "open the gate graph")
                    })?;
                    let released = snapshot
                        .graphs
                        .get("gate")
                        .and_then(|gate| gate.authored.as_ref().ok())
                        .is_some_and(|authored| match &authored["nodes"] {
                            Value::Object(nodes) => nodes.contains_key("release"),
                            Value::Array(nodes) => nodes.iter().any(|n| n["id"] == "release"),
                            _ => false,
                        });
                    if released {
                        return Ok(json!({"released": true,
                            "waited_ms": started.elapsed().as_millis() as u64}));
                    }
                    if started.elapsed() >= bound {
                        return Err(Failure::new(
                            "wait_timeout",
                            "gate held no node release in time",
                            "create node release in gate",
                        ));
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
            },
        ),
        Unfenced::new(
            op(
                "fixture.keyed_panic",
                "write",
                object(
                    json!({"key": {"kind": "string", "description": "The idempotency key of this call."}}),
                    json!(["key"]),
                ),
            ),
            move |call: &Call| {
                let n = counted.fetch_add(1, Ordering::SeqCst) + 1;
                panic!("fixture.keyed_panic run {n} for key {}", call.args["key"]);
            },
        ),
        Unfenced::new(
            op("fixture.count", "read", object(json!({}), json!([]))),
            move |_: &Call| Ok(json!({"keyed_panic_runs": calls.load(Ordering::SeqCst)})),
        ),
    ]
}

fn take_id() -> GraphHandler<PanicRules> {
    GraphHandler::new("fixture.take_id", "fixture", |view, _, arguments| {
        let id = view.provision(1, Some("fx")).remove(0);
        if arguments["panic"] == true {
            panic!("fixture.take_id panicked after taking id {id}");
        }
        Ok(OperationResult::read(
            json!({"id": id, "revision": view.graph().revision(), "fence": view.fence_value()}),
        ))
    })
}

/// `fixture.mark {name, n}` upserts a `fixture.mark` keyed by name. Both
/// operations are `fences: none`; only `fixture.mark` is mapped to commit
/// at current on `gate`, so `fixture.mark_unmapped` needs a fence.
fn mark(name: &str) -> GraphHandler<PanicRules> {
    GraphHandler::new(name, "fixture", |_, _, arguments| {
        let edits =
            cardo_app::decode_core_edits(json!([{"kind": "upsert", "type": "fixture.mark",
            "key": {"name": arguments["name"]},
            "payload": {"name": arguments["name"], "n": arguments["n"]}}]))?;
        Ok(OperationResult::write(
            json!({"marked": arguments["name"]}),
            edits,
        ))
    })
}

fn refuse() -> GraphHandler<PanicRules> {
    GraphHandler::new("fixture.refuse", "fixture", |_, _, arguments| {
        let rule = arguments["rule"].as_str().unwrap().to_string();
        Err(Refusal::invalid_fix(
            rule,
            "value",
            "the fixture refuses this value",
            "send a value the fixture accepts",
        ))
    })
}

/// `fixture.copy`: a Rust handler that reads what an earlier call made.
fn copy() -> GraphHandler<PanicRules> {
    GraphHandler::new("fixture.copy", "fixture", |view, _, arguments| {
        let from = arguments["from"].as_str().unwrap_or_default();
        let Some(node) = view.graph().graph_data().get(from) else {
            return Err(Refusal::invalid_fix(
                "node_missing",
                "from",
                format!("gate holds no node {from}"),
                format!("create node {from} before copying it"),
            ));
        };
        let n = node.payload["n"].as_i64().unwrap_or(0) + 1;
        let edits = vec![CoreEdit::PutById {
            id: arguments["id"].as_str().unwrap_or_default().into(),
            type_name: "fixture.item".into(),
            payload: json!({"n": n}),
            domain: json!({}),
        }];
        Ok(OperationResult::write(
            json!({"copied": from, "n": n}),
            edits,
        ))
    })
}

/// `fixture.nap {ms}` sleeps on the owner, then writes nothing.
fn nap() -> GraphHandler<PanicRules> {
    GraphHandler::new("fixture.nap", "fixture", |_, _, arguments| {
        let ms = arguments["ms"].as_u64().unwrap_or(0);
        std::thread::sleep(Duration::from_millis(ms));
        Ok(OperationResult::write(json!({"slept_ms": ms}), vec![]))
    })
}

/// `fixture.boom {}` panics.
fn boom() -> GraphHandler<PanicRules> {
    GraphHandler::new("fixture.boom", "fixture", |_, _, _| {
        panic!("fixture.boom was asked to panic")
    })
}

fn provider() -> Value {
    let mark_input = json!({"kind": "object", "fields": {
        "name": {"kind": "string", "description": "The mark's name, its natural key."},
        "n": {"kind": "integer", "description": "The value the mark records."}},
        "required": ["name", "n"]});
    json!({"provider": "fixture", "version": "1",
        "node_types": [{"name": "fixture.item", "schema_version": 1, "root": true, "edits": "generic",
            "payload": {"kind": "object", "fields": {"n": {"kind": "integer"},
                "panic": {"kind": "boolean"}}}},
            {"name": "fixture.mark", "schema_version": 1, "root": true, "natural_key": ["name"],
            "payload": {"kind": "object", "fields": {"name": {"kind": "string"},
                "n": {"kind": "integer"}}, "required": ["name", "n"]}}],
        "operations": [{"name": "fixture.refuse", "effect": "read",
            "input": {"kind": "object", "fields": {"rule": {"kind": "string",
                "description": "The refusal rule supplied at run time."}}, "required": ["rule"]},
            "output": {"kind": "json"}},
            {"name": "fixture.take_id", "effect": "read",
            "input": {"kind": "object", "fields": {"panic": {"kind": "boolean",
                "description": "Whether the handler panics after taking its id."}}},
            "output": {"kind": "json"}},
            {"name": "fixture.mark", "fences": "none", "input": mark_input,
             "output": {"kind": "json"}},
            {"name": "fixture.mark_unmapped", "fences": "none", "input": mark_input,
             "output": {"kind": "json"}},
            {"name": "fixture.copy", "description": "copy node from to a new item id with n + 1",
             "input": {"kind": "object", "fields": {
                "from": {"kind": "string", "description": "The node to read."},
                "id": {"kind": "string", "description": "The new item's id."}},
                "required": ["from", "id"]},
             "output": {"kind": "json"}},
            {"name": "fixture.nap", "description": "sleep on the owner, then write nothing",
             "input": {"kind": "object", "fields": {
                "ms": {"kind": "integer", "minimum": 0, "description": "How long to sleep, in ms."}},
                "required": ["ms"]},
             "output": {"kind": "json"}},
            {"name": "fixture.boom", "description": "panic", "input": {"kind": "object", "fields": {}},
             "output": {"kind": "json"}}]})
}

pub fn run() -> Exit {
    let argv: Vec<String> = std::env::args().collect();
    let usage = |problem: &str| {
        eprintln!(
            "cardo-proof: {problem}\nusage: cardo-proof {USAGE} {}",
            cardo_app::args::STANDARD_USAGE
        );
        Exit::USAGE
    };
    let Some(name) = argv.get(2) else {
        return usage("name the app");
    };
    // The binary consumes its protocol selector before the product parser.
    let mut remaining = Vec::new();
    let mut raw = argv[3..].iter();
    while let Some(word) = raw.next() {
        if word == "--protocol" {
            if raw.next().map(String::as_str) != Some("3") {
                return usage("the fixture serves protocol 3 only");
            }
        } else {
            remaining.push(word.clone());
        }
    }
    let (app, (graph, undescribed, bad_current, services, existing, batch_seconds)) =
        App::with_argv(name, USAGE, &remaining, |rest| {
            let (mut graph, mut undescribed, mut bad_current, mut services, mut existing) =
                (false, false, false, Vec::new(), false);
            let mut batch_seconds = None;
            let mut words = rest.iter();
            while let Some(word) = words.next() {
                match (word.as_str(), words.clone().next()) {
                    ("--graph", _) => graph = true,
                    ("--existing", _) => {
                        graph = true;
                        existing = true;
                    }
                    ("--undescribed", _) => undescribed = true,
                    ("--bad-current", _) => bad_current = true,
                    ("--batch-seconds", Some(seconds)) => {
                        batch_seconds = Some(
                            seconds
                                .parse::<u64>()
                                .map_err(|_| "--batch-seconds takes whole seconds".to_string())?,
                        );
                        words.next();
                    }
                    ("--optional" | "--essential" | "--fail-start", Some(service)) => {
                        services.push((word.clone(), service.clone()));
                        words.next();
                    }
                    _ => return Err(format!("unknown argument {word:?}")),
                }
            }
            Ok((
                graph,
                undescribed,
                bad_current,
                services,
                existing,
                batch_seconds,
            ))
        });
    let flags: Flags = Arc::default();
    let calls = Arc::new(AtomicU64::new(0));
    let mut app = app
        .rules(|| PanicRules, cardo_app::decode_core_edits)
        .handlers(unfenced(flags.clone(), calls));
    if undescribed {
        // An input field with no description: the start refuses it.
        app = app.handlers(["fixture.bare", "fixture.bare_too"].map(|name| {
            Unfenced::new(
                declaration(json!({"name": name, "input": {"kind": "object",
                "fields": {"what": {"kind": "string"}}}, "output": {"kind": "json"},
                "fences": "none", "effect": "read"})),
                |_: &Call| Ok(json!({})),
            )
        }));
    }
    if graph {
        let target = if bad_current { "nope" } else { "gate" };
        app = app
            .provider_json(provider())
            .handlers([
                take_id(),
                refuse(),
                mark("fixture.mark"),
                mark("fixture.mark_unmapped"),
                copy(),
                nap(),
                boom(),
            ])
            .graph({
                let spec = GraphSpec::new("gate", Format::new("fixture", 1));
                if existing { spec.existing() } else { spec }
            })
            .current(move |op, _graph| (op == "fixture.mark").then(|| target.to_string()));
    }
    if let Some(batch_seconds) = batch_seconds {
        app = app.limits(cardo_app::Limits {
            batch_seconds,
            ..cardo_app::Limits::default()
        });
    }
    for (kind, service) in services {
        let fail = Arc::new(AtomicBool::new(false));
        flags.lock().unwrap().insert(service.clone(), fail.clone());
        let fixture = Fixture {
            name: service,
            fail_start: kind == "--fail-start",
            fail,
        };
        app = if kind == "--optional" {
            app.optional_service(fixture)
        } else {
            app.service(fixture)
        };
    }
    app.run()
}

/// `cardo-proof registry [--root DIR]`.
pub fn registry(args: &[&str]) {
    let root = match args {
        [] => default_root(),
        ["--root", root] => PathBuf::from(root),
        _ => {
            eprintln!("usage: cardo-proof registry [--root DIR]");
            std::process::exit(2);
        }
    };
    for listed in cardo_app::record::list(&root) {
        println!(
            "{}",
            json!({"path": listed.path, "live": listed.live, "record": listed.record.to_json()})
        );
    }
}
