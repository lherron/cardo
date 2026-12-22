//! `cardo-proof cli-fixture [--fail]`: a kernel for trying the flags the `cardo`
//! CLI generates from a declaration.
//!
//! `cli-fixture.echo` takes a boolean, a list and a map, and answers them as it
//! got them. `cli-fixture.status` shares its last word with one of the CLI's own
//! verbs. `--fail` adds a service that refuses the start.

use cardo_app::{App, Context, Exit, Failure, GraphHandler, GraphSpec, OperationResult, Service};
use cardo_core::{CoreRules, Format};
use serde_json::json;

struct Refuse;
impl Service for Refuse {
    fn name(&self) -> String {
        "cli-fixture-refusal".into()
    }
    fn start(&mut self, _: &Context) -> Result<(), Failure> {
        Err(Failure::new(
            "fixture_start_refused",
            "requested CLI fixture start failure",
            "omit --fail",
        ))
    }
}

pub fn run() -> Exit {
    let (mut app, fail) = App::with_arguments("cli-fixture", "cli-fixture [--fail]", |rest| {
        match rest
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .as_slice()
        {
            ["cli-fixture"] => Ok(false),
            ["cli-fixture", "--fail"] => Ok(true),
            _ => Err("use cli-fixture [--fail]".into()),
        }
    });
    if fail {
        app = app.service(Refuse);
    }
    app.format(Format::new("cli-fixture", 1))
        .graph(GraphSpec::new("gate", Format::new("cli-fixture", 1)))
        .provider_json(json!({"provider":"cli-fixture", "version":"1", "operations":[
            {"name":"cli-fixture.echo", "description":"Echo typed CLI arguments.", "effect":"read",
             "input":{"kind":"object", "fields":{
                "enabled":{"kind":"boolean", "description":"Enable the switch."},
                "labels":{"kind":"array", "description":"Labels in order.", "items":{"kind":"string"}},
                "options":{"kind":"map", "description":"Options as JSON.", "values":{"kind":"integer"}}
             }}, "output":{"kind":"json"},
             "examples":[{"args":{"enabled":true,"labels":["alpha","beta"]},"note":"a switch and repeated labels"}]},
            {"name":"cli-fixture.status", "description":"The app operation with a reserved base verb.", "effect":"read",
             "input":{"kind":"object","fields":{}}, "output":{"kind":"json"}}
        ]}))
        .handlers([
            GraphHandler::<CoreRules>::new("cli-fixture.echo", "cli-fixture", |_,_,args| Ok(OperationResult::read(args))),
            GraphHandler::<CoreRules>::new("cli-fixture.status", "cli-fixture", |_,_,_| Ok(OperationResult::read(json!({"app_status":true})))),
        ]).run()
}
