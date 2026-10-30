//! `cardo-proof serve --socket PATH`: the reference host on the cardo wire
//! (`docs/cardo-wire-v1.md`), for the black-box conformance suite (T-08877).
//!
//! The same composition as the proof (the nonvisual domain plus the `nvext`
//! worker), plus the `nvingest` ingest provider (ingest spec §12), served by
//! the runtime's wire library (`cardo_runtime::wire`), and the attachable
//! `wiresuite.terminal` probe type (`terminal.rs`, wire v2 phase 3 §1). With
//! `--ledger PATH` it also serves that S2 ledger as a ledger source (§3.7),
//! and with `--subscriptions` too runs cursored consumers of it, listed in
//! discovery and `subscriptions.status` (subscriptions spec §7), among them
//! `proof.cause`, whose commits carry their row as cause (wire v2 §12). `--ledger`
//! also enables `proofseat`, which projects the seat model in that file
//! (`seats.rs`, projections v1 §9). `--clock FILE` fixes the runtime's
//! clock at the time in FILE, which a test moves (projections v1 §4).
//! The process shape is `cardo-host`'s: one serve per socket (a second exits
//! 75), and SIGTERM stops the wire, then the owner, and removes the socket.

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

pub fn serve(socket: &Path, ledger: Option<&Path>, subscriptions: bool, clock: Option<&Path>) {
    let _lock = cardo_host::SingleInstance::acquire(socket).unwrap_or_else(|error| {
        eprintln!("cardo-proof: {error}");
        std::process::exit(error.exit_code());
    });
    let triggers = vec![cardo_host::Shutdown::on_signal()];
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
    enable(&client);
    if ledger.is_some() {
        let seats = crate::seats::declarations();
        expect_ok(send(&client, None, "registry.enable", seats));
    }

    // Serve.
    let server = wire::bind(client, socket)
        .expect("bind socket")
        .with_ledger_sources(sources);
    cardo_host::ready_line(socket, json!({}));
    if let Err(error) = cardo_host::run(server, owner, triggers, SHUTDOWN_WATCHDOG) {
        eprintln!("cardo-proof: {error}");
        std::process::exit(1);
    }
}

fn workers(socket: &Path) -> std::path::PathBuf {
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

fn enable(client: &cardo_runtime::service::KernelClient) {
    for declarations in [
        nvext_declarations().to_json(),
        nvingest_declarations().to_json(),
        crate::terminal::declarations(),
    ] {
        expect_ok(send(client, None, "registry.enable", declarations));
    }
}

struct ProofRouter {
    clients: [cardo_runtime::service::KernelClient; 2],
    default: bool,
}

impl wire::OwnerRouter for ProofRouter {
    fn list(&self) -> Vec<wire::OwnerInfo> {
        ["a", "b"]
            .into_iter()
            .map(|name| wire::OwnerInfo {
                name: name.into(),
                started: true,
            })
            .collect()
    }

    fn select(
        &self,
        name: &str,
    ) -> Result<cardo_runtime::service::KernelClient, cardo_runtime::service::AdmissionRefusal>
    {
        match name {
            "a" => Ok(self.clients[0].clone()),
            "b" => Ok(self.clients[1].clone()),
            _ => Err(cardo_runtime::service::AdmissionRefusal {
                code: "owner_unknown".into(),
                message: format!("unknown owner {name}"),
            }),
        }
    }

    fn default(&self) -> Option<String> {
        self.default.then(|| "a".into())
    }
}

pub fn serve_routed(socket: &Path, default: bool) {
    let worker_dir = workers(socket);
    let (a, ca) = start_runtime_with(
        Some(&worker_dir),
        true,
        Default::default(),
        None,
        None,
        cardo_runtime::clock::system(),
    );
    let (b, cb) = start_runtime_with(
        Some(&worker_dir),
        true,
        Default::default(),
        None,
        None,
        cardo_runtime::clock::system(),
    );
    enable(&ca);
    enable(&cb);
    let _owners = (a, b);
    let server = wire::bind_routed(
        ProofRouter {
            clients: [ca, cb],
            default,
        },
        socket,
    )
    .expect("bind routed socket");
    println!(
        "{}",
        json!({"status": "serving", "socket": socket, "pid": std::process::id()})
    );
    server.run().expect("serve routed socket");
}
