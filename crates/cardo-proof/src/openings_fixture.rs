//! `cardo-proof openings-fixture --file PATH [FLAG]...`: a kernel that fills the
//! less common openings of `App` (`docs/cardo-lattice-v1.md` §9.2).
//!
//! It shows a kernel with its own edit format and rules, own modules (`--own`),
//! modules loaded at start (`--directory`), variables for command bindings
//! (`--var`), and checks that a module answers. The other operations read the
//! registry from a handler: a snapshot kept from an earlier call must not change
//! when a module reloads. The caller supplies the modules.

use cardo_app::{App, Exit, GraphHandler, GraphSpec, Unfenced};
use cardo_core::graph_data::{Candidate, Changes};
use cardo_core::{Context, CoreEdit, CoreRules, Format, PreparedCheck, Refusal, Rules};
use serde_json::json;
use std::{
    path::PathBuf,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

#[derive(Clone)]
struct HostBatch(Vec<CoreEdit>);
struct HostRules(Arc<AtomicBool>);
impl Rules for HostRules {
    type Edit = HostBatch;
    fn validate(&self, _: &cardo_core::Nodes, _: &Context) -> Result<(), Refusal> {
        if self.0.load(Ordering::SeqCst) {
            return Err(Refusal::invalid(
                "fixture_whole_graph",
                "the fixture rules refuse this stage",
            ));
        }
        Ok(())
    }
    fn apply(
        &self,
        candidate: &mut Candidate,
        edits: &[HostBatch],
        context: &Context,
    ) -> Result<(), Refusal> {
        if edits.is_empty() {
            return Ok(());
        }
        if edits.len() != 1 {
            return Err(Refusal::invalid(
                "host_batch_count",
                "one decoded batch per stage is required",
            ));
        }
        for edit in &edits[0].0 {
            if let CoreEdit::PutById { payload, .. } = edit
                && payload["n"].as_i64().is_some_and(|n| n < 0)
            {
                return Err(Refusal::invalid(
                    "host_negative",
                    "host value must be nonnegative",
                ));
            }
        }
        CoreRules.apply(candidate, &edits[0].0, context)
    }
    fn checks(
        &self,
        nodes: &cardo_core::Nodes,
        changes: &Changes,
        _: &Context,
    ) -> Vec<PreparedCheck> {
        changes
            .created
            .iter()
            .chain(&changes.changed)
            .chain(
                nodes
                    .get_key_value("noedit-check")
                    .filter(|_| {
                        !changes.created.contains("noedit-check")
                            && !changes.changed.contains("noedit-check")
                    })
                    .map(|(id, _)| id),
            )
            .filter_map(|id| nodes.get(id))
            .filter(|n| n.type_name == "openings.host")
            .map(|n| PreparedCheck {
                provider: "checks".into(),
                check: "checks.allowed".into(),
                value: n.payload["n"].clone(),
                path: "host.parameters".into(),
            })
            .collect()
    }
}

pub fn run() -> Exit {
    let (app, (file, own, existing, startup, records, pin, cache_off, directories)) =
        App::with_arguments(
            "openings",
            "openings-fixture --file PATH [--own DIR] [--existing]",
            |rest| {
                let value = |flag| {
                    rest.iter()
                        .position(|a| a == flag)
                        .and_then(|i| rest.get(i + 1))
                        .map(PathBuf::from)
                };
                Ok((
                    value("--file").expect("file"),
                    rest.windows(2)
                        .filter(|pair| pair[0] == "--own")
                        .map(|pair| PathBuf::from(&pair[1]))
                        .collect::<Vec<_>>(),
                    rest.iter().any(|a| a == "--existing"),
                    rest.iter().any(|a| a == "--startup"),
                    value("--own-requirements"),
                    value("--python").zip(value("--package")),
                    rest.iter().any(|a| a == "--cache-off"),
                    rest.windows(2)
                        .filter(|pair| pair[0] == "--directory")
                        .map(|pair| PathBuf::from(&pair[1]))
                        .collect::<Vec<_>>(),
                ))
            },
        );
    let mut app = app.limits(cardo_app::Limits {
        batch_cache: !cache_off,
        ..Default::default()
    });
    for own in own {
        app = app.own_dir(&own);
        if startup {
            app = app.dir(own);
        }
    }
    for directory in directories {
        app = app.dir(directory);
    }
    // `--var NAME=VALUE`: a kernel variable for command bindings
    // (`docs/cardo-lattice-v1.md` §3.5.1).
    let argv: Vec<String> = std::env::args().collect();
    for pair in argv.windows(2).filter(|pair| pair[0] == "--var") {
        if let Some((name, value)) = pair[1].split_once('=') {
            app = app.command_var(name, value);
        }
    }
    if let Some(records) = records {
        app = app.own_requirements(records);
    }
    if let Some((python, package)) = pin {
        app = app.python(cardo_execution::interpreter::Pin::from_parts(
            python.to_string_lossy(),
            package,
        ));
    }
    let no_graph = std::env::args().any(|arg| arg == "--no-graph");
    let spec = GraphSpec::new("world", Format::new("openings", 1))
        .at(file)
        .durability(cardo_app::Durability::ExplicitSave);
    let spec = if existing { spec.existing() } else { spec };
    let sizes = Arc::new(Mutex::new(Vec::new()));
    let observed = sizes.clone();
    let decode = move |wire: serde_json::Value| {
        let items = wire
            .as_array()
            .ok_or_else(|| Refusal::invalid("edit_rejected", "edits must be an array"))?;
        sizes.lock().unwrap().push(items.len());
        if items.len() != 2 {
            return Err(Refusal::invalid(
                "host_list_split",
                "decoder needs the whole ordered pair",
            ));
        }
        let mut edits = Vec::new();
        for (item, id) in items.iter().zip(["first", "second"]) {
            if item["kind"] != "host_set" || item["id"] != id || !item["n"].is_i64() {
                return Err(Refusal::invalid(
                    "edit_rejected",
                    "expected ordered host_set pair",
                ));
            }
            edits.push(CoreEdit::PutById {
                id: id.into(),
                type_name: "openings.host".into(),
                payload: json!({"n":item["n"]}),
                domain: json!({}),
            });
        }
        Ok(vec![HostBatch(edits)])
    };
    let stats = serde_json::from_value(json!({"name":"openings.decoder_stats", "effect":"read", "fences":"none", "input":{"kind":"object","fields":{}}, "output":{"kind":"json"}})).unwrap();
    let refuse_rules = Arc::new(AtomicBool::new(false));
    let rule_control = refuse_rules.clone();
    let noop = GraphHandler::<HostRules>::new("openings.noop", "openings", move |_, _, args| {
        rule_control.store(args["refuse_rules"] == true, Ordering::SeqCst);
        let value = json!({"label": args["label"]});
        Ok(if args["explicit"] == true {
            cardo_app::OperationResult::write(value, vec![])
        } else {
            cardo_app::OperationResult::read(value)
        })
    });
    let captured = Mutex::new(None::<Context>);
    let origin =
        GraphHandler::<HostRules>::new("openings.origin", "openings", move |_, ctx, args| {
            let mut captured = captured.lock().unwrap();
            if args["capture"] == true {
                *captured = Some(ctx.clone());
            }
            let selected = if args["saved"] == true {
                captured
                    .as_ref()
                    .ok_or_else(|| Refusal::invalid("no_snapshot", "capture a context first"))?
            } else {
                ctx
            };
            let provider = args["provider"].as_str().unwrap();
            let registry = selected.registry();
            let directory = registry.provider_directory(provider);
            let marker = directory
                .map(|root| std::fs::read_to_string(root.join("marker.txt")))
                .transpose()
                .map_err(|e| Refusal::invalid("resource_unavailable", e.to_string()))?;
            Ok(cardo_app::OperationResult::read(json!({
                "provider": provider, "directory": directory, "marker": marker,
                "generation": selected.generation(), "current_generation": ctx.generation(),
                "version": registry.providers().get(provider),
                "metadata": registry.provider_metadata().get(provider),
                "projection": registry.to_json()
            })))
        });
    let app = app.rules(move || HostRules(refuse_rules.clone()), decode);
    let app = if no_graph { app } else { app.graph(spec) };
    let retained = Mutex::new(None::<Arc<cardo_core::RegistrySnapshot>>);
    let latch = Arc::new((Mutex::new((false, false)), Condvar::new()));
    let held = latch.clone();
    let registry_decl = serde_json::from_value(json!({
        "name":"openings.unfenced_registry", "effect":"read", "fences":"none",
        "input":{"kind":"object","fields":{
            "provider":{"kind":"string","description":"Exact provider identity to inspect."},
            "capture":{"kind":"boolean","description":"Retain this immutable snapshot for a later call."},
            "saved":{"kind":"boolean","description":"Inspect the retained snapshot."},
            "hold":{"kind":"boolean","description":"Hold this invocation until the fixture latch releases it."}},"required":["provider"]},
        "output":{"kind":"json"}
    }))
    .unwrap();
    let registry = Unfenced::new(registry_decl, move |call| {
        let snapshot = call.registry.as_ref().ok_or_else(|| {
            cardo_app::Failure::new(
                "no_registry",
                "the default owner has no registry",
                "use a core-backed app",
            )
        })?;
        let selected = {
            let mut saved = retained.lock().unwrap();
            if call.args["capture"] == true {
                *saved = Some(snapshot.clone());
            }
            if call.args["saved"] == true {
                saved.clone().ok_or_else(|| {
                    cardo_app::Failure::new(
                        "no_snapshot",
                        "capture a snapshot first",
                        "send capture",
                    )
                })?
            } else {
                snapshot.clone()
            }
        };
        let provider = call.args["provider"].as_str().unwrap();
        let before = registry_value(&selected, provider)?;
        if call.args["hold"] == true {
            let (lock, ready) = &*held;
            let mut state = lock.lock().unwrap();
            *state = (true, false);
            ready.notify_all();
            let (state, _) = ready
                .wait_timeout_while(state, std::time::Duration::from_secs(30), |s| !s.1)
                .unwrap();
            if !state.1 {
                return Err(cardo_app::Failure::new(
                    "latch_timeout",
                    "registry latch was not released",
                    "release the latch",
                ));
            }
            return Ok(json!({"before":before, "after":registry_value(&selected, provider)?}));
        }
        Ok(before)
    });
    let latch_decl = serde_json::from_value(json!({
        "name":"openings.registry_latch", "effect":"read", "fences":"none",
        "input":{"kind":"object","fields":{"release":{"kind":"boolean","description":"Release the held registry invocation."}}},"output":{"kind":"json"}
    }))
    .unwrap();
    let registry_latch = Unfenced::new(latch_decl, move |call| {
        let (lock, ready) = &*latch;
        let mut state = lock.lock().unwrap();
        if call.args["release"] == true {
            state.1 = true;
            ready.notify_all();
        }
        Ok(json!({"entered":state.0, "released":state.1}))
    });
    app.provider_json(json!({"provider":"openings","version":"1",
        "node_types":[{"name":"openings.host","schema_version":1,"root":true,"edits":"generic","payload":{"kind":"object","fields":{"n":{"kind":"integer"}}}}],
        "operations":[{"name":"openings.rust_registry","effect":"read","fences":"document","input":{"kind":"object","fields":{}},"output":{"kind":"json"}},
            {"name":"openings.origin","effect":"write","fences":"document","input":{"kind":"object","fields":{
                "provider":{"kind":"string","description":"Exact provider identity to inspect."},
                "capture":{"kind":"boolean","description":"Retain this immutable context for a later call."},
                "saved":{"kind":"boolean","description":"Read the retained context instead of the current context."}},"required":["provider"]},"output":{"kind":"json"}},
            {"name":"openings.noop","effect":"write","fences":"document","input":{"kind":"object","fields":{
                "explicit":{"kind":"boolean","description":"Return an explicit empty write instead of a read value."},
                "label":{"kind":"string","description":"The ordered result label."},
                "refuse_rules":{"kind":"boolean","description":"Make whole-graph rules refuse the stage."}},"required":["explicit","label"]},"output":{"kind":"json"}}]}))
        .handlers::<cardo_app::Handler<HostRules>>([registry.into(), registry_latch.into(), Unfenced::new(stats, move |_| { let sizes=observed.lock().unwrap(); Ok(json!({"calls":sizes.len(),"sizes":*sizes})) }).into(), GraphHandler::<HostRules>::new("openings.rust_registry","openings",|_,ctx,_| Ok(cardo_app::OperationResult::read(ctx.registry().to_json()))).into(), noop.into(), origin.into()]).run()
}

// Reading marker.txt is this kernel's own work: a registry snapshot names a
// module's directory and never reads it.
fn registry_value(
    registry: &cardo_core::RegistrySnapshot,
    provider: &str,
) -> Result<serde_json::Value, cardo_app::Failure> {
    let directory = registry.provider_directory(provider);
    let marker = directory
        .map(|root| std::fs::read_to_string(root.join("marker.txt")))
        .transpose()
        .map_err(|e| {
            cardo_app::Failure::new("resource_unavailable", e.to_string(), "supply marker.txt")
        })?;
    let node_types: Vec<_> = registry
        .node_types()
        .values()
        .filter(|entry| entry.provider == provider)
        .map(|entry| &entry.declaration)
        .collect();
    Ok(
        json!({"registry_present":true, "provider":provider, "directory":directory,
        "marker":marker, "generation":registry.generation(), "version":registry.providers().get(provider),
        "metadata":registry.provider_metadata().get(provider), "node_types":node_types,
        "projection":registry.to_json()}),
    )
}
