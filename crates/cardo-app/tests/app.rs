//! `cardo_app::test::start` runs a whole app in this process on a scratch
//! root: it serves the wire, writes the record, stops in order and removes
//! it, and a refused start reports its exit and leaves its failed record.

use cardo_app::record::State;
use cardo_app::{App, Call, Context, Failure, Service, Unfenced};
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;

fn call(socket: &std::path::Path, op: &str, args: Value) -> Value {
    let mut stream = UnixStream::connect(socket).expect("connect");
    writeln!(stream, "{}", json!({"id": 1, "op": op, "args": args})).unwrap();
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line).unwrap();
    serde_json::from_str(&line).unwrap()
}

fn echo() -> Unfenced {
    Unfenced::new(
        serde_json::from_value(
            json!({"name": "probe.echo", "effect": "read", "fences": "none",
            "input": {"kind": "object", "fields": {"value": {"kind": "json",
                "description": "Any value, answered as given."}}},
            "output": {"kind": "json"}}),
        )
        .unwrap(),
        |call: &Call| Ok(call.args["value"].clone()),
    )
}

struct Refuses;
impl Service for Refuses {
    fn name(&self) -> String {
        "refuses".into()
    }
    fn start(&mut self, _: &Context) -> Result<(), Failure> {
        Err(Failure::new(
            "probe_refused",
            "refused on purpose",
            "do not",
        ))
    }
}

#[test]
fn an_app_serves_in_process_and_stops_in_order() {
    let running = cardo_app::test::start(App::new("probe").handlers([echo()]))
        .ok()
        .unwrap();
    let record = running.record().expect("a record while serving");
    assert_eq!(record.state, State::Serving);
    assert_eq!(record.name, "probe");
    let answer = call(running.socket(), "probe.echo", json!({"value": [1, 2]}));
    assert_eq!(answer["result"], json!([1, 2]), "{answer}");
    let record_path = running.paths.record.clone();
    assert_eq!(running.stop().0, 0);
    assert!(!record_path.exists(), "a clean stop removes the record");
}

#[test]
fn a_refused_start_reports_its_exit_and_record() {
    let refused = cardo_app::test::start(App::new("probe-refused").service(Refuses))
        .err()
        .expect("the start refuses");
    assert_eq!(refused.exit.0, 1);
    let record = refused.record().expect("a failed record");
    assert_eq!(record.state, State::Failed);
    assert_eq!(record.failure.unwrap().code, "probe_refused");
    let _ = std::fs::remove_dir_all(&refused.paths.root);
}
