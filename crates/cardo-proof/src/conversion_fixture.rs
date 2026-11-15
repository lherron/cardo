//! A real protocol 3 host for the conversion-opening acceptance checks.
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
    let (app, ()) = App::with_arguments("conversion-fixture", "conversion-fixture", |_| Ok(()));
    let mut commit = declaration("conversion.commit");
    commit.fences = cardo_core::OperationFences::Graph;
    app.current(|op| (op == "conversion.owned").then(|| "world".to_string()))
        .graph(GraphSpec::new("world", Format::new("conversion", 1)).app_written())
        .provider_json(
            json!({"provider":"conversion", "version":"1", "operations":[declaration("conversion.owned"), commit], "node_types":[{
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
