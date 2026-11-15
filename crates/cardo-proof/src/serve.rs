//! `cardo-proof serve --socket PATH`: the reference host on the cardo wire
//! (`docs/cardo-wire-v1.md`), for the black-box conformance suite (T-08877).
//!
//! The same composition as the proof (the nonvisual domain plus the `nvext`
//! worker), plus the `nvingest` ingest provider (ingest spec §12), served by
//! the runtime's wire library (`cardo_runtime::wire`), and the attachable
//! `wiresuite.terminal` probe type (`terminal.rs`, wire v2 §18). With
//! `--ledger PATH` it also serves that S2 ledger as a ledger source (§3.7),
//! and with `--subscriptions` too runs cursored consumers of it, listed in
//! discovery and `subscriptions.status` (subscriptions spec §7), among them
//! `proof.cause`, whose commits carry their row as cause (wire v2 §12). `--ledger`
//! also enables `proofseat`, which projects the seat model in that file
//! (`seats.rs`, projections v1 §9). `--clock FILE` fixes the runtime's
//! clock at the time in FILE, which a test moves (projections v1 §4).
//! The process shape is composed by hand from `cardo_app::process` and
//! `cardo_app::parts`: one serve per socket (a second exits 75), and
//! SIGTERM stops the wire, then the owner, and removes the socket.
//!
//! This is protocol 2, and goes with it (T-13544). With `--protocol 3`
//! the same composition is an `App` (`app.rs`); [`ProofRouter`], the routed
//! fixture, serves both.

use crate::{
    INGEST_SOURCE, INGEST_WORKER, WORKER, expect_ok, nvext_declarations, nvingest_declarations,
    send, start_runtime_with,
};
use cardo_runtime::wire;
use cardo_store::subscribe::SubscriptionRegistry;
use serde_json::json;
use std::path::Path;
use std::time::Duration;

/// The bound on teardown after SIGTERM, as arris uses.
const SHUTDOWN_WATCHDOG: Duration = Duration::from_secs(10);

/// Takes `--protocol N` out of a `serve` command line: true for 3.
pub fn take_protocol(args: &mut Vec<String>) -> bool {
    if args.first().map(String::as_str) != Some("serve") {
        return false;
    }
    let Some(at) = args.iter().position(|arg| arg == "--protocol") else {
        return false;
    };
    let protocol = match args.get(at + 1).map(String::as_str) {
        Some("2") => false,
        Some("3") => true,
        other => {
            eprintln!("cardo-proof: --protocol is 2 or 3, not {other:?}");
            std::process::exit(2);
        }
    };
    args.drain(at..at + 2);
    protocol
}

pub fn serve(socket: &Path, ledger: Option<&Path>, subscriptions: bool, clock: Option<&Path>) {
    let _lock = cardo_app::parts::Lock::acquire(socket).unwrap_or_else(|error| {
        eprintln!("cardo-proof: {error}");
        std::process::exit(error.exit_code());
    });
    let triggers = vec![cardo_app::process::Shutdown::on_signal()];
    let worker_dir = workers(socket);
    let sources = ledger.map(crate::ledger::sources).unwrap_or_default();
    let registry = subscriptions.then(SubscriptionRegistry::new);
    // Held while the socket serves: dropping a handle stops its consumer.
    let _consumers = ledger
        .zip(registry.as_ref())
        .map(|(path, registry)| crate::ledger::subscribe(path, registry));
    let (owner, client) = start_runtime_with(
        Some(&worker_dir),
        true,
        sources.clone(),
        registry.clone(),
        ledger,
        clock.map_or_else(cardo_runtime::clock::system, |path| {
            crate::seats::file_clock(path.to_path_buf())
        }),
    );
    // After the runtime: proof.cause commits through its client.
    let _cause = ledger
        .zip(registry.as_ref())
        .map(|(path, registry)| crate::ledger::subscribe_cause(path, registry, client.clone()));
    enable(&client, false);
    if ledger.is_some() {
        let seats = crate::seats::declarations();
        expect_ok(send(&client, None, "registry.enable", seats));
    }

    // Serve.
    let server = wire::bind(client, socket)
        .expect("bind socket")
        .with_ledger_sources(sources);
    cardo_app::process::ready_line(socket, json!({}));
    if let Err(error) = cardo_app::process::run(server, owner, triggers, SHUTDOWN_WATCHDOG) {
        eprintln!("cardo-proof: {error}");
        std::process::exit(1);
    }
}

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

/// The reference host's declarations: its own provider, `nvext`,
/// `nvingest` and the terminal probe type. Protocol 3 has `owner_unknown`
/// as a base code, so only protocol 2 declares it.
pub fn declarations(protocol3: bool) -> Vec<serde_json::Value> {
    let mut host = cardo_core::ProviderDeclarations::new("cardo-proof", "1");
    if !protocol3 {
        host.errors.push(cardo_core::ErrorDeclaration {
            code: "owner_unknown".into(),
            description:
                "the reference host has no owner with this name; choose one from owner.list".into(),
        });
    }
    vec![
        host.to_json(),
        nvext_declarations().to_json(),
        nvingest_declarations().to_json(),
        crate::terminal::declarations(),
    ]
}

fn enable(client: &cardo_runtime::service::KernelClient, protocol3: bool) {
    for declarations in declarations(protocol3) {
        expect_ok(send(client, None, "registry.enable", declarations));
    }
}

/// The routed fixture: owners `a` and `b`, retired and revived through its
/// host operations (wire v2 §15).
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
    protocol3: bool,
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

    fn selection_required(&self) -> Option<serde_json::Value> {
        Some(json!({"owners": ["a", "b"], "fix": "owner.select"}))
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
                None,
                None,
                cardo_runtime::clock::system(),
                self.graph_root
                    .as_ref()
                    .map(|root| root.join(name).join("graphs"))
                    .as_deref(),
            );
            enable(&client, self.protocol3);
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
    pub fn new(
        worker_dir: std::path::PathBuf,
        default: bool,
        protocol3: bool,
        retire: impl Fn(&str) + Send + Sync + 'static,
    ) -> ProofRouter {
        Self::new_managed(worker_dir, default, protocol3, retire, None)
    }

    pub fn new_managed(
        worker_dir: std::path::PathBuf,
        default: bool,
        protocol3: bool,
        retire: impl Fn(&str) + Send + Sync + 'static,
        graph_root: Option<std::path::PathBuf>,
    ) -> ProofRouter {
        let start = |name: &str| {
            crate::start_runtime_with_graphs(
                Some(&worker_dir),
                true,
                Default::default(),
                None,
                None,
                cardo_runtime::clock::system(),
                graph_root
                    .as_ref()
                    .map(|root| root.join(name).join("graphs"))
                    .as_deref(),
            )
        };
        let (a, ca) = start("a");
        let (b, cb) = start("b");
        enable(&ca, protocol3);
        enable(&cb, protocol3);
        // On protocol 2, owner b deliberately speaks its own inspect dialect;
        // owner a keeps the wire fallback. Protocol 3 has no such exception.
        if !protocol3 {
            let mut declarations = nvext_declarations().to_json();
            declarations["operations"]
                .as_array_mut()
                .unwrap()
                .push(json!({
                    "name": "document.inspect", "kind": "command", "effect": "read",
                    "input": {"kind": "object", "fields": {"probe": {"kind": "json"}}},
                    "output": {"kind": "object", "fields": {
                        "owner": {"kind": "string"}, "arguments": {"kind": "json"}}}
                }));
            expect_ok(send(&cb, None, "registry.reload", declarations));
        }
        ProofRouter {
            owners: std::sync::Mutex::new(std::collections::BTreeMap::from([
                ("a".into(), (a, ca)),
                ("b".into(), (b, cb)),
            ])),
            worker_dir,
            default,
            attached: Default::default(),
            retire: Box::new(retire),
            protocol3,
            graph_root,
        }
    }
}

pub fn serve_routed(socket: &Path, default: bool) {
    let handle: std::sync::Arc<std::sync::OnceLock<wire::RoutedHandle>> = Default::default();
    let slot = handle.clone();
    let router = ProofRouter::new(workers(socket), default, false, move |name| {
        if let Some(handle) = slot.get() {
            handle.retire(name);
        }
    });
    let server = wire::bind_routed(router, socket).expect("bind routed socket");
    let _ = handle.set(server.routed_handle().expect("a routed server"));
    println!(
        "{}",
        json!({"status": "serving", "socket": socket, "pid": std::process::id()})
    );
    server.run().expect("serve routed socket");
}
