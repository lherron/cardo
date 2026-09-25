//! `cardo-proof serve --socket PATH`: the reference host on the cardo wire
//! (`docs/cardo-wire-v1.md`), for the black-box conformance suite (T-08877).
//!
//! The same composition as the proof (the nonvisual domain plus the `nvext`
//! worker), plus the `nvingest` ingest provider (ingest spec §12), served by
//! the runtime's wire library (`cardo_runtime::wire`).

use crate::{
    INGEST_SOURCE, INGEST_WORKER, WORKER, expect_ok, nvext_declarations, nvingest_declarations,
    send, start_runtime,
};
use cardo_runtime::wire;
use serde_json::json;
use std::path::Path;

pub fn serve(socket: &Path) {
    // Setup: the worker module sits beside the socket, so removing the
    // socket's directory removes everything the serve wrote.
    let worker_dir = socket.with_extension("worker");
    std::fs::create_dir_all(&worker_dir).expect("create worker dir");
    std::fs::write(worker_dir.join("nvext_worker.py"), WORKER).expect("write worker");
    std::fs::write(worker_dir.join("nvingest_worker.py"), INGEST_WORKER)
        .expect("write ingest worker");
    std::fs::write(worker_dir.join("nvingest_source.py"), INGEST_SOURCE)
        .expect("write ingest source");
    let (_owner, client) = start_runtime(Some(&worker_dir), true);
    for declarations in [nvext_declarations(), nvingest_declarations()] {
        expect_ok(send(
            &client,
            None,
            "registry.enable",
            declarations.to_json(),
        ));
    }

    // Serve.
    let server = wire::bind(client, socket).expect("bind socket");
    println!(
        "{}",
        json!({"status": "serving", "socket": socket, "pid": std::process::id()})
    );
    server.run().expect("serve socket");
}
