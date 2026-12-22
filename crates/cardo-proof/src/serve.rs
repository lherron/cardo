//! Parts of the reference kernel in `app.rs`: its Python worker files, its
//! declarations, and the router that serves two owners.
//!
//! The router proves that owners on one socket stay isolated, and that one can
//! be retired and started again while the other keeps serving.

use crate::{
    INGEST_SOURCE, INGEST_WORKER, WORKER, expect_ok, nvext_declarations, nvingest_declarations,
    send,
};
use cardo_runtime::wire3 as wire;
use serde_json::json;
use std::path::Path;

pub fn workers(socket: &Path) -> std::path::PathBuf {
    // Setup: the worker module sits beside the socket, so removing the
    // socket's directory removes everything the serve wrote.
    let worker_dir = socket.with_extension("worker");
    std::fs::create_dir_all(&worker_dir).expect("create worker dir");
    std::fs::write(worker_dir.join("nvext_worker.py"), WORKER).expect("write worker");
    std::fs::write(worker_dir.join("nvingest_worker.py"), INGEST_WORKER)
        .expect("write ingest worker");
    std::fs::write(worker_dir.join("nvingest_source.py"), INGEST_SOURCE)
        .expect("write ingest source");
    worker_dir
}

/// The providers enabled beside `nonvisual`: an empty one named
/// `cardo-proof`, `nvext`, `nvingest` and the attachable type.
pub fn declarations() -> Vec<serde_json::Value> {
    vec![
        cardo_core::ProviderDeclarations::new("cardo-proof", "1").to_json(),
        nvext_declarations().to_json(),
        nvingest_declarations().to_json(),
        crate::terminal::declarations(),
    ]
}

fn enable(client: &cardo_runtime::service::KernelClient) {
    for declarations in declarations() {
        expect_ok(send(client, None, "registry.enable", declarations));
    }
}

/// Routes requests to owners `a` and `b`. Its own operations list, retire and
/// revive them (`docs/cardo-wire-v3.md` §3).
pub struct ProofRouter {
    owners: std::sync::Mutex<
        std::collections::BTreeMap<
            String,
            (
                cardo_runtime::service::RuntimeOwner,
                cardo_runtime::service::KernelClient,
            ),
        >,
    >,
    worker_dir: std::path::PathBuf,
    default: bool,
    attached: std::sync::Mutex<std::collections::BTreeMap<wire::ConnectionId, (String, String)>>,
    retire: Box<dyn Fn(&str) + Send + Sync>,
    graph_root: Option<std::path::PathBuf>,
}

impl wire::OwnerRouter for ProofRouter {
    fn list(&self) -> Vec<wire::OwnerInfo> {
        self.owners
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>()
            .into_iter()
            .map(|name| wire::OwnerInfo {
                name: name.clone(),
                started: true,
                attached: {
                    let labels: Vec<_> = self
                        .attached
                        .lock()
                        .unwrap()
                        .values()
                        .filter(|(owner, _)| owner == &name)
                        .map(|(_, label)| label.clone())
                        .collect();
                    (!labels.is_empty()).then_some(labels)
                },
            })
            .collect()
    }

    fn select(
        &self,
        name: &str,
        label: Option<&str>,
        conn: wire::ConnectionId,
    ) -> Result<cardo_runtime::service::KernelClient, wire::Refusal> {
        let client = self
            .owners
            .lock()
            .unwrap()
            .get(name)
            .map(|(_, client)| client.clone())
            .ok_or_else(|| wire::Refusal {
                code: "owner_unknown".into(),
                message: format!("unknown owner {name}"),
                details: json!({"name": name, "fix": "owner.list"}),
            })?;
        if let Some(label) = label {
            self.attached
                .lock()
                .unwrap()
                .insert(conn, (name.into(), label.into()));
        }
        Ok(client)
    }

    fn release(&self, conn: wire::ConnectionId) {
        self.attached.lock().unwrap().remove(&conn);
    }

    fn provider_name(&self) -> &str {
        "routed"
    }

    fn host_operations(&self) -> Vec<cardo_core::OperationDeclaration> {
        ["routed.inventory", "routed.retire", "routed.revive"]
            .into_iter()
            .map(|name| {
                let input = if name != "routed.inventory" {
                    json!({"kind": "object", "fields": {"name": {"kind": "string"}}, "required": ["name"]})
                } else {
                    json!({"kind": "object", "fields": {}})
                };
                serde_json::from_value(json!({"name": name, "input": input,
                    "output": {"kind": "json"}, "fences": "none",
                    "effect": if name == "routed.inventory" { "read" } else { "write" }})).unwrap()
            })
            .collect()
    }

    fn host_op(
        &self,
        _conn: wire::ConnectionId,
        name: &str,
        args: &serde_json::Value,
    ) -> Result<serde_json::Value, wire::Refusal> {
        if name == "routed.inventory" {
            return Ok(json!({"owners": self.list()}));
        }
        let revive = name == "routed.revive";
        let name = args
            .get("name")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| wire::Refusal {
                code: "invalid_input".into(),
                message: "name is required".into(),
                details: json!({}),
            })?;
        if revive {
            let (owner, client) = crate::start_runtime_with_graphs(
                Some(&self.worker_dir),
                true,
                Default::default(),
                self.graph_root
                    .as_ref()
                    .map(|root| root.join(name).join("graphs"))
                    .as_deref(),
            );
            enable(&client);
            self.owners
                .lock()
                .unwrap()
                .insert(name.into(), (owner, client));
            return Ok(json!({"revived": name}));
        }
        let removed = self.owners.lock().unwrap().remove(name);
        (self.retire)(name);
        if let Some((owner, _)) = removed {
            owner.join().expect("retired fixture owner stops");
        }
        Ok(json!({"retired": name}))
    }

    fn default(&self) -> Option<String> {
        self.default.then(|| "a".into())
    }
}

impl ProofRouter {
    /// Starts owners `a` and `b`. `retire` ends a retired owner's streams
    /// once the wire is bound.
    pub fn new_managed(
        worker_dir: std::path::PathBuf,
        default: bool,
        retire: impl Fn(&str) + Send + Sync + 'static,
        graph_root: Option<std::path::PathBuf>,
    ) -> ProofRouter {
        let start = |name: &str| {
            crate::start_runtime_with_graphs(
                Some(&worker_dir),
                true,
                Default::default(),
                graph_root
                    .as_ref()
                    .map(|root| root.join(name).join("graphs"))
                    .as_deref(),
            )
        };
        let (a, ca) = start("a");
        let (b, cb) = start("b");
        enable(&ca);
        enable(&cb);
        ProofRouter {
            owners: std::sync::Mutex::new(std::collections::BTreeMap::from([
                ("a".into(), (a, ca)),
                ("b".into(), (b, cb)),
            ])),
            worker_dir,
            default,
            attached: Default::default(),
            retire: Box::new(retire),
            graph_root,
        }
    }
}
