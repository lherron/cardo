//! `cardo-proof conversion-fixture`: a kernel that uses the openings a program
//! needs when it already has files, writes and a lifecycle of its own.
//!
//! It shows a graph kept in a file the caller names, operations that write
//! without the caller sending a fence, a graph only the kernel's own code writes,
//! refusals that carry their own details, and a kernel that cannot be stopped
//! over the wire.

use cardo_app::{App, Exit, Failure, GraphSpec, Long, Unfenced};
use cardo_core::{Format, OperationDeclaration};
use serde_json::{Value, json};
use std::time::Duration;

fn declaration(name: &str) -> OperationDeclaration {
    serde_json::from_value(json!({"name":name,"effect":"write","fences":"none",
        "input":{"kind":"object","fields":{}},"output":{"kind":"json"}}))
    .unwrap()
}
fn refusal() -> Failure {
    Failure::new("owner_refused", "the owner refused", "read back")
        .with_details(json!({"taken":false,"exit_code":7}))
}
pub fn run() -> Exit {
    // `--file PATH [--existing]` adds a graph kept in a file of the caller's.
    let (app, file) = App::with_arguments(
        "conversion-fixture",
        "conversion-fixture [--file PATH [--initial DOC] [--existing]]",
        |rest| {
            Ok(rest
                .iter()
                .position(|a| a == "--file")
                .and_then(|i| rest.get(i + 1))
                .map(|path| {
                    let spec = GraphSpec::new("file", Format::new("conversion", 1))
                        .durability(cardo_app::Durability::ExplicitSave)
                        .at(path);
                    // `--initial DOC`: a saved-format document for a new graph.
                    let spec = match rest
                        .iter()
                        .position(|a| a == "--initial")
                        .and_then(|i| rest.get(i + 1))
                    {
                        Some(doc) => spec.initial(
                            serde_json::from_str(
                                &std::fs::read_to_string(doc).expect("--initial is readable"),
                            )
                            .expect("--initial is JSON"),
                        ),
                        None => spec,
                    };
                    if rest.iter().any(|a| a == "--existing") {
                        spec.existing()
                    } else {
                        spec
                    }
                }))
        },
    );
    let app = match file {
        Some(spec) => app.graph(spec),
        None => app,
    };
    let mut commit = declaration("conversion.commit");
    commit.fences = cardo_core::OperationFences::Graph;
    app.stop_unsupported("stop the enclosing daemon with launchctl").current(|op, graph| if op == "conversion.owned" { Some("world".to_string()) } else { (op == "conversion.current")
            .then(|| graph.filter(|g| matches!(*g, "left" | "right")).map(str::to_owned)).flatten() })
        .graph(GraphSpec::new("left", Format::new("conversion", 1)))
        .graph(GraphSpec::new("right", Format::new("conversion", 1)))
        .graph(GraphSpec::new("world", Format::new("conversion", 1)).app_written())
        .provider_json(
            json!({"provider":"conversion", "version":"1", "operations":[declaration("conversion.owned"), commit, declaration("conversion.current")], "node_types":[{
                "name":"conversion.item", "schema_version":1,"root":true,"edits":"generic",
                "payload":{"kind":"object","fields":{}}
            }]}),
        )
        .handlers::<cardo_app::Handler<cardo_core::CoreRules>>([
            cardo_app::GraphHandler::<cardo_core::CoreRules>::new("conversion.owned", "conversion", |_,_,_| {
                Ok(cardo_app::OperationResult::write(json!(true), vec![]))
            }).into(),
            cardo_app::GraphHandler::<cardo_core::CoreRules>::new("conversion.commit", "conversion", |_,_,_| {
                Ok(cardo_app::OperationResult::write(json!(true), vec![cardo_core::CoreEdit::PutById {
                    id:"handled".into(), type_name:"conversion.item".into(), payload:json!({}), domain:json!({})
                }]))
            }).into(),
            cardo_app::GraphHandler::<cardo_core::CoreRules>::new("conversion.current", "conversion", |_,_,_| {
                Ok(cardo_app::OperationResult::write(json!(true), vec![cardo_core::CoreEdit::PutById {
                    id:"observed".into(), type_name:"conversion.item".into(), payload:json!({}), domain:json!({})
                }]))
            }).into(),
            Unfenced::new(declaration("conversion.record"), |_| {
                let record=embed_record();
                let mut value=record.to_json();
                value["serving"]=record.clone().serving(42).to_json();
                value["failed"]=record.failed(&refusal(), "/tmp/embed.log".into()).to_json();
                value["revision"]=json!(cardo_app::REVISION);
                Ok(value)
            }).into(),
            Unfenced::new(declaration("conversion.refuse"), |_| Err(refusal())).into(),
            Long::new(
                declaration("conversion.long_refuse"),
                Duration::from_secs(10),
                |_| Err(refusal()),
            )
            .into(),
            Unfenced::new(declaration("conversion.write"), |call| {
                cardo_app::parts::send(
                    call.client.unwrap(),
                    "document.batch",
                    json!({
                    "document_id":"world","target":"current","calls":[{
                    "op":"node.set","args":{"id":"internal","type":"conversion.item","payload":{}}}]}),
                )
                .map_err(|e| e.into_failure("internal write failed", "fix the opening"))?;
                cardo_app::parts::send(call.client.unwrap(), "conversion.commit", json!({
                    "document_id":"world", "target":"current"}))
                    .map_err(|e| e.into_failure("internal handler failed", "fix the opening"))?;
                Ok(Value::Bool(true))
            })
            .into(),
        ])
        .run()
}

fn embed_record() -> cardo_app::parts::Record {
    use cardo_app::parts::{Record, Start, StartedBy};
    Record::new(
        "embed",
        None,
        "/tmp/embed.sock".into(),
        vec!["world".into()],
        vec![],
        Start {
            by: StartedBy::Foreground,
            argv: vec!["embed".into()],
            cwd: "/tmp".into(),
        },
    )
}
