//! A routed kernel's health says as much about a failing feed as a kernel
//! with one owner does.

use cardo_app::parts::{Openings, OwnerInstance};
use cardo_app::{App, Durability, Feed, GraphSpec};
use cardo_core::Format;
use cardo_local::LocalStream;
use cardo_runtime::core_adapter::WorkerCall;
use cardo_runtime::service::{ClientRole, DispatchFailure, KernelClient};
use cardo_runtime::wire3::{ConnectionId, OwnerInfo, OwnerRouter};
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// One default owner.
struct Route(OwnerInstance);
impl OwnerRouter for Route {
    fn default(&self) -> Option<String> {
        Some("main".into())
    }
    fn list(&self) -> Vec<OwnerInfo> {
        vec![OwnerInfo {
            name: "main".into(),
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

struct Broken;
impl WorkerCall for Broken {
    fn call(&mut self, _: &str, _: Value, _: Duration) -> Result<Value, DispatchFailure> {
        Err(DispatchFailure {
            code: "source_broken".into(),
            message: "the source does not answer".into(),
            details: json!({}),
        })
    }
    fn shutdown(&mut self) {}
}

fn provider() -> Value {
    json!({"provider": "probe", "version": "1",
        "node_families": [{"name": "probe.item", "domain_attributes": {"kind": "object",
            "required": ["source"], "fields": {"source": {"kind": "string"}}}}],
        "node_types": [{"name": "probe.item", "family": "probe.item",
            "schema_version": 1, "root": true,
            "observation": true, "natural_key": ["key"],
            "payload": {"kind": "object", "required": ["key"],
                "fields": {"key": {"kind": "string"}}}}],
        "operations": [{"name": "probe.run", "kind": "ingest", "writes": ["probe.item"],
            "description": "Read a source that is down.",
            "input": {"kind": "object", "fields": {}}, "output": {"kind": "json"}}]})
}

#[test]
fn a_routed_kernel_reports_a_feeds_last_failure() {
    let app = App::new("routed-health")
        .provider_json(provider())
        .owners(|control| {
            let mut openings = Openings::new();
            openings.provider_json(provider());
            openings.graph(
                GraphSpec::new("feed", Format::new("probe", 1))
                    .durability(Durability::None)
                    .rebuildable(true),
            );
            openings.feed(Feed::new(
                "feed",
                "named",
                "probe.run",
                json!({}),
                Duration::from_secs(3600),
                Arc::new(|| Box::new(Broken)),
            ));
            Route(
                control
                    .start_owner("main", openings)
                    .expect("the owner starts"),
            )
        });
    let kernel = cardo_app::test::start(app).unwrap_or_else(|f| panic!("{:?}", f.record()));
    let deadline = Instant::now() + Duration::from_secs(20);
    let feed = loop {
        let mut stream = LocalStream::connect(kernel.socket()).expect("connect");
        writeln!(
            stream,
            "{}",
            json!({"id": 1, "op": "kernel.health", "args": {}})
        )
        .unwrap();
        let mut line = String::new();
        BufReader::new(stream).read_line(&mut line).unwrap();
        let answer: Value = serde_json::from_str(&line).unwrap();
        let feed = answer["result"]["feeds"][0].clone();
        if !feed["last_error"].is_null() {
            break feed;
        }
        assert!(Instant::now() < deadline, "the feed never failed: {answer}");
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(feed["last_failure"]["code"], "source_broken", "{feed}");
    assert!(feed["failed_runs"].as_u64() >= Some(1), "{feed}");
    kernel.stop();
}
