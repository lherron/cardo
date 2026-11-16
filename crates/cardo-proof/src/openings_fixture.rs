//! Section 36's real Rust app. Directory source is supplied by acceptance.
use cardo_app::{App, Exit, GraphHandler, GraphSpec, Unfenced};
use cardo_core::graph_data::{Candidate, Changes, Node};
use cardo_core::{Context, CoreEdit, CoreRules, Format, PreparedCheck, Refusal, Rules};
use serde_json::json;
use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

#[derive(Clone)]
struct HostBatch(Vec<CoreEdit>);
struct HostRules(Arc<AtomicBool>);
impl Rules for HostRules {
    type Edit = HostBatch;
    fn validate(&self, _: &im::OrdMap<String, Arc<Node>>, _: &Context) -> Result<(), Refusal> {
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
        nodes: &im::OrdMap<String, Arc<Node>>,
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
    if let Some(records) = records {
        app = app.own_requirements(records);
    }
    if let Some((python, package)) = pin {
        app = app.python(cardo_execution::interpreter::Pin::from_parts(
            python.to_string_lossy(),
            package,
        ));
    }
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
    app.rules(move || HostRules(refuse_rules.clone()), decode).graph(spec).provider_json(json!({"provider":"openings","version":"1",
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
        .handlers::<cardo_app::Handler<HostRules>>([Unfenced::new(stats, move |_| { let sizes=observed.lock().unwrap(); Ok(json!({"calls":sizes.len(),"sizes":*sizes})) }).into(), GraphHandler::<HostRules>::new("openings.rust_registry","openings",|_,ctx,_| Ok(cardo_app::OperationResult::read(ctx.registry().to_json()))).into(), noop.into(), origin.into()]).run()
}
