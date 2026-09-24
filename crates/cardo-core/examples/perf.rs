//! Run with: cargo run --release --locked -p cardo-core --example perf
use cardo_core::doms::{Doms, Link, Node, NodeLayer};
use cardo_core::{ProviderDeclarations, Registry};
use im::OrdMap;
use rpds::HashTrieMap;
use serde::Deserialize;
use serde_json::json;
use std::hint::black_box;
use std::process::Command;
use std::time::Instant;

#[derive(Deserialize)]
struct View {
    width: f64,
    height: f64,
}
fn rss_kib() -> usize {
    let output = Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .unwrap();
    String::from_utf8(output.stdout)
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}
fn main() {
    let mut registry = Registry::new();
    let declaration: ProviderDeclarations = serde_json::from_value(json!({
        "provider":"bench","version":"1",
        "hierarchies":[{"name":"group"},{"name":"owner","ordered":true,"sort_key":"authored"}],
        "node_types":[{"name":"shape","schema_version":1,"root":true,"parents":{"group":{},"owner":{}},
            "payload":{"kind":"object","fields":{
                "width":{"kind":"number"},"height":{"kind":"number"},
                "source":{"kind":"reference"}
            }}}]
    })).unwrap();
    registry.enable(declaration).unwrap();
    let context = registry.context();
    let mut nodes = Vec::with_capacity(10_000);
    for i in 0..10_000 {
        let payload = if i > 0 && i % 10 == 0 {
            json!({"width":20.0,"height":30.0,"source":format!("shape-{}", i-1)})
        } else {
            json!({"width":20.0,"height":30.0})
        };
        let mut node = Node::new(format!("shape-{i}"), "shape", 1, "bench", payload);
        node.hierarchies.insert(
            "group".into(),
            Link {
                parent: None,
                order: None,
            },
        );
        node.hierarchies.insert(
            "owner".into(),
            Link {
                parent: None,
                order: None,
            },
        );
        nodes.push(node);
    }
    let mut doc = Doms::from_nodes("bench", 0, nodes).unwrap();
    let start = Instant::now();
    let mut one = doc.candidate();
    one.set_field(
        "shape-0",
        NodeLayer::Payload,
        "width",
        json!(21.0),
        &context,
    )
    .unwrap();
    one.validate(&context).unwrap();
    doc.install(one).unwrap();
    println!("stage_commit_1_us={}", start.elapsed().as_micros());
    let start = Instant::now();
    let mut hundred = doc.candidate();
    for i in 0..100 {
        hundred
            .set_field(
                &format!("shape-{i}"),
                NodeLayer::Payload,
                "width",
                json!(22.0),
                &context,
            )
            .unwrap();
    }
    hundred.validate(&context).unwrap();
    doc.install(hundred).unwrap();
    println!("stage_commit_100_us={}", start.elapsed().as_micros());
    let before = doc.clone();
    let mut later = doc.candidate();
    later
        .set_field(
            "shape-0",
            NodeLayer::Payload,
            "width",
            json!(23.0),
            &context,
        )
        .unwrap();
    later.validate(&context).unwrap();
    doc.install(later).unwrap();
    let start = Instant::now();
    doc = before;
    black_box(&doc);
    println!("undo_restore_us={}", start.elapsed().as_micros());
    let view_nodes: Vec<_> = doc.nodes().values().take(1000).cloned().collect();
    let start = Instant::now();
    for node in &view_nodes {
        let view = node.payload_view::<View>().unwrap();
        black_box(view.width + view.height);
    }
    println!(
        "typed_decode_cold_ns_avg={}",
        start.elapsed().as_nanos() / view_nodes.len() as u128
    );
    let start = Instant::now();
    for node in &view_nodes {
        let view = node.payload_view::<View>().unwrap();
        black_box(view.width + view.height);
    }
    println!(
        "typed_decode_cached_ns_avg={}",
        start.elapsed().as_nanos() / view_nodes.len() as u128
    );
    let base_rss = rss_kib();
    let mut history = Vec::with_capacity(1000);
    for i in 0..1000 {
        history.push(doc.clone());
        let mut candidate = doc.candidate();
        candidate
            .set_field(
                &format!("shape-{}", i % 10_000),
                NodeLayer::Payload,
                "width",
                json!(i as f64),
                &context,
            )
            .unwrap();
        doc.install(candidate).unwrap();
    }
    black_box(&history);
    println!(
        "history_bytes_per_entry_approx={}",
        (rss_kib().saturating_sub(base_rss) * 1024) / 1000
    );
    let mut im_map = OrdMap::new();
    let mut rpds_map = HashTrieMap::new();
    for i in 0..10_000 {
        im_map.insert(i, i);
        rpds_map = rpds_map.insert(i, i);
    }
    let start = Instant::now();
    for i in 0..1000 {
        let mut copy = im_map.clone();
        copy.insert(i, 999);
        black_box(copy);
    }
    println!("im_clone_edit_1000_us={}", start.elapsed().as_micros());
    let start = Instant::now();
    for i in 0..1000 {
        let copy = rpds_map.insert(i, 999);
        black_box(copy);
    }
    println!("rpds_clone_edit_1000_us={}", start.elapsed().as_micros());
}
