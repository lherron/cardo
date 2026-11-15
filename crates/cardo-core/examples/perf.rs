//! Run with: cargo run --release --locked -p cardo-core --example perf
use cardo_core::graph_data::{GraphData, Link, Node, NodeLayer};
use cardo_core::{
    CoreEdit, CoreRules, Graph, HistoryPolicy, Origin, ProviderDeclarations, Registry, Target,
};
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
    let loaded = GraphData::from_nodes("bench", 0, nodes).unwrap();
    // Everything below the load runs through the Graph guard: fence
    // check, stage (copy, apply, full checks), commit with full history.
    let mut doc = Graph::open(CoreRules, loaded, HistoryPolicy::Full, &context).unwrap();
    let origin = || Origin::new("bench.edit", "bench");
    let set_width = |i: usize, value: f64| CoreEdit::SetField {
        id: format!("shape-{i}"),
        layer: NodeLayer::Payload,
        field: "width".into(),
        value: json!(value),
    };
    let start = Instant::now();
    let target = doc.fence().into();
    let stage = doc
        .stage(&target, vec![set_width(0, 21.0)], origin(), &context)
        .unwrap();
    doc.commit(stage, &context).unwrap();
    println!("stage_commit_1_us={}", start.elapsed().as_micros());
    let start = Instant::now();
    let target = doc.fence().into();
    let edits = (0..100).map(|i| set_width(i, 22.0)).collect();
    let stage = doc.stage(&target, edits, origin(), &context).unwrap();
    doc.commit(stage, &context).unwrap();
    println!("stage_commit_100_us={}", start.elapsed().as_micros());
    let stage = doc
        .stage(
            &Target::Current,
            vec![set_width(0, 23.0)],
            origin(),
            &context,
        )
        .unwrap();
    doc.commit(stage, &context).unwrap();
    let start = Instant::now();
    doc.undo(&Target::Current, "bench", &context).unwrap();
    black_box(&doc);
    println!("undo_us={}", start.elapsed().as_micros());
    let view_nodes: Vec<_> = doc
        .graph_data()
        .nodes()
        .values()
        .take(1000)
        .cloned()
        .collect();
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
    for i in 0..1000 {
        let stage = doc
            .stage(
                &Target::Current,
                vec![set_width(i % 10_000, i as f64)],
                origin(),
                &context,
            )
            .unwrap();
        doc.commit(stage, &context).unwrap();
    }
    // Retained history is the guard's own undo stack (policy full).
    black_box(&doc);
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
