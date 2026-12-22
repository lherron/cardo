//! `.app_written()` on a graph of a named owner: a client on a socket can't
//! write it, and the kernel's own code can, whatever its client's role.

use cardo_app::parts::{Openings, OwnerInstance, send};
use cardo_app::{App, GraphSpec};
use cardo_core::Format;
use cardo_local::LocalStream;
use cardo_runtime::service::{ClientRole, DispatchFailure, KernelClient};
use cardo_runtime::wire3::{ConnectionId, OwnerInfo, OwnerRouter};
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::sync::{Arc, Mutex};

/// One default owner, under a name that is not the instance's.
struct Route(OwnerInstance);
impl OwnerRouter for Route {
    fn default(&self) -> Option<String> {
        Some("front".into())
    }
    fn list(&self) -> Vec<OwnerInfo> {
        vec![OwnerInfo {
            name: "front".into(),
            started: true,
            attached: None,
        }]
    }
    fn select(
        &self,
        _: &str,
        _: Option<&str>,
        _: ConnectionId,
    ) -> Result<KernelClient, DispatchFailure> {
        Ok(self.0.client(ClientRole::External))
    }
}

fn wire(socket: &Path, op: &str, args: Value) -> Value {
    let mut stream = LocalStream::connect(socket).expect("connect");
    writeln!(stream, "{}", json!({"id": 1, "op": op, "args": args})).unwrap();
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line).unwrap();
    serde_json::from_str(&line).unwrap()
}

#[test]
fn only_the_kernels_own_code_writes_an_owners_app_written_graph() {
    let provider = json!({"provider": "probe", "version": "1",
        "node_types": [{"name": "probe.item", "schema_version": 1, "root": true,
            "edits": "generic", "payload": {"kind": "object", "fields": {}}}]});
    let started: Arc<Mutex<Option<OwnerInstance>>> = Arc::default();
    let keep = started.clone();
    let app = App::new("owner-written")
        .provider_json(provider.clone())
        .owners(move |control| {
            let mut openings = Openings::new();
            openings.provider_json(provider.clone());
            for spec in [
                GraphSpec::new("layout", Format::new("probe", 1)).app_written(),
                GraphSpec::new("open", Format::new("probe", 1)),
            ] {
                openings.graph(spec);
            }
            let owner = control.start_owner("back", openings).expect("starts");
            *keep.lock().unwrap() = Some(owner.clone());
            Route(owner)
        });
    let kernel = cardo_app::test::start(app).unwrap_or_else(|f| panic!("{:?}", f.record()));
    let owner = started.lock().unwrap().take().expect("started");
    let over_wire = |graph: &str, id: &str| {
        let read = wire(kernel.socket(), "graph.query", json!({"graph": graph}));
        wire(
            kernel.socket(),
            "node.set",
            json!({"graph": graph, "target": {"fence": read["result"]["fence"]},
                "id": id, "type": "probe.item", "payload": {}}),
        )
    };

    for role in [ClientRole::Tui, ClientRole::External] {
        let written = send(
            &owner.client(role),
            "node.set",
            json!({"document_id": "layout", "target": "current",
                "id": format!("{role:?}").to_lowercase(), "type": "probe.item", "payload": {}}),
        );
        assert!(written.is_ok(), "in process as {role:?}: {written:?}");
    }
    assert_eq!(over_wire("open", "a")["ok"], true, "an ordinary graph");
    let refused = over_wire("layout", "b");
    assert_eq!(refused["error"]["code"], "graph_read_only", "{refused}");

    let status = wire(kernel.socket(), "kernel.status", json!({}));
    let marked: Vec<_> = status["result"]["graphs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|graph| {
            (
                graph["graph"].as_str().unwrap(),
                graph["app_written"] == true,
            )
        })
        .collect();
    assert!(marked.contains(&("layout", true)), "{status}");
    assert!(marked.contains(&("open", false)), "{status}");
    drop(owner);
    kernel.stop();
}
