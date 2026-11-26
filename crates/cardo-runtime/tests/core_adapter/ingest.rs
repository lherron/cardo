use super::*;

// T-12641: exercise real ingest calls, commits, stamps and the automatic clock
// sweep without a cascading reference that could hide parent-first deletion.
struct ExpiryWorker(Arc<std::sync::Mutex<Vec<Value>>>);
impl cardo_runtime::core_adapter::WorkerCall for ExpiryWorker {
    fn call(&mut self, _: &str, _: Value, _: Duration) -> Result<Value, DispatchFailure> {
        let mut batches = self.0.lock().unwrap();
        Ok(if batches.len() > 1 {
            batches.remove(0)
        } else {
            batches[0].clone()
        })
    }
    fn shutdown(&mut self) {}
}

fn expiry_upserts(until: &str) -> Vec<Value> {
    ["a", "b", "c"]
        .into_iter()
        .enumerate()
        .map(|(level, name)| {
            let mut edit = json!({"kind":"upsert", "type":format!("expiry.{name}"),
            "key":{"name":name}, "payload":{"name":name},
            "domain":{"live_until":until}});
            if level > 0 {
                let parent = ["a", "b"][level - 1];
                edit["hierarchies"] = json!({"expiry.lineage":{"parent":{
                "type":format!("expiry.{parent}"), "key":{"name":parent}}}});
            }
            edit
        })
        .collect()
}

fn expiry_status(client: &KernelClient) -> Value {
    value(call(
        client,
        "ingest.status",
        json!({"document_id":"expiry"}),
    ))["bindings"][0]
        .clone()
}

fn expiry_wait(client: &KernelClient, predicate: impl Fn(&Value) -> bool) -> Value {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let status = expiry_status(client);
        if predicate(&status) || !status["last_error"].is_null() {
            return status;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "expiry wait: {status}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn register_expiry(client: &KernelClient, input_fields: Value) {
    let text = json!({"kind":"string"});
    let types: Vec<Value> = ["a", "b", "c"].into_iter().enumerate().map(|(level, name)| {
        let mut ty = json!({"name":format!("expiry.{name}"), "schema_version":1,
            "family":"expiry", "root":true, "validate":false,
            "natural_key":["name"], "observation":true, "live_until":"live_until",
            "payload":{"kind":"object", "fields":{"name":text}, "required":["name"]}});
        if level > 0 {
            ty["parents"] = json!({"expiry.lineage":{"types":[format!("expiry.{}", ["a", "b"][level - 1])]}});
        }
        ty
    }).collect();
    value(call(
        client,
        "registry.enable",
        json!({"provider":"expiry", "version":"1",
        "hierarchies":[{"name":"expiry.lineage"}],
        "node_families":[{"name":"expiry", "domain_attributes":{"kind":"object",
            "fields":{"source":text, "live_until":text}, "required":["source"]}}],
        "node_types":types,
        "operations":[{"name":"expiry.project", "kind":"ingest",
            "writes":["expiry.a", "expiry.b", "expiry.c"],
            "input":{"kind":"object", "fields":input_fields}, "output":{"kind":"object", "fields":{}}}]}),
    ));
    value(call(
        client,
        "document.open",
        json!({"document_id":"expiry", "rebuildable":true,
        "durability":{"mode":"explicit_save"}}),
    ));
}

fn expiry_case(class: &str) {
    use std::sync::atomic::{AtomicU64, Ordering};
    let now = Arc::new(AtomicU64::new(1000));
    let clock = now.clone();
    let batches = Arc::new(std::sync::Mutex::new(vec![
        json!({"cursor":1, "edits":expiry_upserts("1970-01-01T00:00:02Z"), "more":false}),
        json!({"cursor":1, "edits":[], "more":false}),
    ]));
    let worker_batches = batches.clone();
    let mut adapter = CoreAdapter::<CoreRules>::new(
        || CoreRules,
        |_| Ok(Vec::<CoreEdit>::new()),
        Duration::from_secs(2),
    )
    .with_format(Format::new("expiry", 1))
    .with_clock(Arc::new(move || {
        std::time::UNIX_EPOCH + Duration::from_millis(clock.load(Ordering::SeqCst))
    }));
    adapter.in_process_worker("expiry", move || {
        Box::new(ExpiryWorker(worker_batches.clone()))
    });
    let owner = start_adapter(adapter, 32, 32);
    let client = owner.client(ClientRole::Tui);
    register_expiry(&client, json!({}));
    value(call(
        &client,
        "ingest.attach",
        json!({"document_id":"expiry", "binding":"expiry",
        "operation":"expiry.project", "config":{}, "interval_ms":60000}),
    ));
    let initial = expiry_wait(&client, |status| status["cursor"] == 1);
    assert!(
        initial["last_error"].is_null(),
        "initial ingest setup: {initial}"
    );
    let path = std::env::temp_dir().join(format!("cardo-expiry-{}.json", uuid::Uuid::new_v4()));
    let nodes = || {
        value(call(
            &client,
            "document.save",
            json!({"document_id":"expiry", "path":path}),
        ));
        let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        saved["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|node| node["type"].as_str().unwrap().starts_with("expiry."))
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(nodes().len(), 3, "three-level setup committed");
    let status = if class == "sweep" {
        // No wake, event or new provider edits: the clock deadline triggers it.
        now.store(2001, Ordering::SeqCst);
        expiry_wait(&client, |status| status["live_until_next_ms"].is_null())
    } else {
        let mut edits = expiry_upserts("1970-01-01T00:00:00.500Z");
        if class == "split" {
            // Live HRC shape: the provider resends only the parent, expired,
            // then an unrelated live upsert; the sweep appends the expired
            // children after it, so no adjacent run holds the whole subtree.
            edits = vec![
                edits.remove(0),
                json!({"kind":"upsert", "type":"expiry.a", "key":{"name":"z"},
                "payload":{"name":"z"}, "domain":{"live_until":"1970-01-01T00:00:03Z"}}),
            ];
        }
        if class == "renewal" {
            // Only K expires; its renewed value must follow its remove.
            edits = vec![
                edits.pop().unwrap(),
                expiry_upserts("1970-01-01T00:00:03Z").pop().unwrap(),
            ];
        }
        *batches.lock().unwrap() = vec![
            json!({"cursor":2, "edits":edits, "more":false}),
            json!({"cursor":2, "edits":[], "more":false}),
        ];
        if class == "split" {
            // Only now are the swept children due, with the split batch queued.
            now.store(2001, Ordering::SeqCst);
        }
        value(call(
            &client,
            "ingest.wake",
            json!({"document_id":"expiry", "binding":"expiry"}),
        ));
        expiry_wait(&client, |status| status["cursor"] == 2)
    };
    let remaining = nodes();
    println!("expiry {class}: status={status}, nodes={remaining:?}");
    std::fs::remove_file(path).unwrap();
    assert!(
        status["last_error"].is_null(),
        "expiry {class} class: commit must succeed: {status}"
    );
    assert_eq!(
        remaining.len(),
        match class {
            "renewal" => 3,
            "split" => 1,
            _ => 0,
        },
        "expiry {class} class: expected live nodes"
    );
    if class == "renewal" {
        assert!(
            remaining.iter().any(|node| node["type"] == "expiry.c"
                && node["domain_attributes"]["live_until"] == "1970-01-01T00:00:03Z"),
            "expiry renewal class: renewed K survives"
        );
    }
    owner.join().unwrap();
}

#[test]
fn expiry_hierarchy_sweep() {
    expiry_case("sweep");
}
#[test]
fn expiry_hierarchy_expired_upserts() {
    expiry_case("expired_upserts");
}
#[test]
fn expiry_hierarchy_renewal() {
    expiry_case("renewal");
}
#[test]
fn expiry_hierarchy_split_parent_and_sweep() {
    expiry_case("split");
}

// Two bindings project the same natural key (HRC: a scope's home node and a
// stale session for it on a peer). Neither the peer's expired observation
// nor its explicit remove may delete the node the home binding holds.
struct OwnerWorker;
impl cardo_runtime::core_adapter::WorkerCall for OwnerWorker {
    fn call(&mut self, _: &str, input: Value, _: Duration) -> Result<Value, DispatchFailure> {
        Ok(if input["config"]["who"] == "home" {
            json!({"cursor":1, "edits":expiry_upserts("1970-01-01T00:00:09Z")[..2], "more":false})
        } else if input["cursor"].is_null() {
            // The peer's first pass: its stale copy, already expired.
            json!({"cursor":1, "edits":[expiry_upserts("1970-01-01T00:00:00.500Z")[0].clone()],
            "more":false})
        } else {
            // Its next pass retires the copy outright, as a full walk does.
            json!({"cursor":2, "edits":[{"kind":"remove_by_key", "type":"expiry.a",
            "key":{"name":"a"}}], "more":false})
        })
    }
    fn shutdown(&mut self) {}
}

#[test]
fn expired_upsert_leaves_another_bindings_node() {
    let mut adapter = CoreAdapter::<CoreRules>::new(
        || CoreRules,
        |_| Ok(Vec::<CoreEdit>::new()),
        Duration::from_secs(2),
    )
    .with_format(Format::new("expiry", 1))
    .with_clock(Arc::new(|| {
        std::time::UNIX_EPOCH + Duration::from_millis(1000)
    }));
    adapter.in_process_worker("expiry", || Box::new(OwnerWorker));
    let owner = start_adapter(adapter, 32, 32);
    let client = owner.client(ClientRole::Tui);
    register_expiry(&client, json!({"who":{"kind":"string"}}));
    let status = |binding: &str| {
        value(call(
            &client,
            "ingest.status",
            json!({"document_id":"expiry"}),
        ))["bindings"]
            .as_array()
            .unwrap()
            .iter()
            .find(|b| b["binding"] == binding)
            .cloned()
            .unwrap()
    };
    let settle = |binding: &str| {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let s = status(binding);
            if s["cursor"] == 1 || !s["last_error"].is_null() {
                return s;
            }
            assert!(std::time::Instant::now() < deadline, "{binding}: {s}");
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    for who in ["home", "peer"] {
        value(call(
            &client,
            "ingest.attach",
            json!({"document_id":"expiry", "binding":who,
            "operation":"expiry.project", "config":{"who":who}, "interval_ms":60000}),
        ));
        let s = settle(who);
        assert!(s["last_error"].is_null(), "{who} must commit: {s}");
    }
    // A second peer pass: a refusal can only show once the peer has run again.
    value(call(
        &client,
        "ingest.wake",
        json!({"document_id":"expiry", "binding":"peer"}),
    ));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while status("peer")["cursor"] != 2 && status("peer")["last_error"].is_null() {
        assert!(std::time::Instant::now() < deadline, "peer second run");
        std::thread::sleep(Duration::from_millis(5));
    }
    let peer = status("peer");
    assert!(peer["last_error"].is_null(), "peer must not freeze: {peer}");
    let path = std::env::temp_dir().join(format!("cardo-owner-{}.json", uuid::Uuid::new_v4()));
    value(call(
        &client,
        "document.save",
        json!({"document_id":"expiry", "path":path}),
    ));
    let saved: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    std::fs::remove_file(path).unwrap();
    let held: Vec<(String, String)> = saved["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|n| n["type"].as_str().unwrap().starts_with("expiry."))
        .map(|n| {
            (
                n["type"].as_str().unwrap().to_owned(),
                n["domain_attributes"]["source"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            )
        })
        .collect();
    assert_eq!(
        held,
        vec![
            ("expiry.a".to_owned(), "home".to_owned()),
            ("expiry.b".to_owned(), "home".to_owned())
        ],
        "the home binding keeps its subtree"
    );
    owner.join().unwrap();
}
