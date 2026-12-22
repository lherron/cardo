//! `cardo-proof long-fixture --root DIR`: a kernel with long operations, for
//! `conformance/long_suite.py`.
//!
//! It proves that long operations in Rust, and in modules the suite loads, can be
//! cancelled and time out while the kernel keeps answering. It is composed from
//! `cardo_app::parts`, so the same holds for a kernel with its own lifecycle.

use cardo_app::parts::{Args, Health, Kernel, Long, Openings, Setup};
use cardo_app::process::{Shutdown, ready_line};
use cardo_core::Format;
use serde_json::json;
use std::time::Duration;

pub fn run() {
    let argv: Vec<String> = std::env::args().skip(2).collect();
    let (args, rest) = Args::parse(&argv).expect("standard arguments");
    assert!(rest.is_empty());
    let root = args.root.expect("--root");
    let socket = args.socket.unwrap_or_else(|| root.join("s"));
    std::fs::create_dir_all(&root).unwrap();
    let mut openings = Openings::new();
    openings.format(Format::new("cardo", 1));
    if let (Ok(executable), Some(package)) = (
        std::env::var("CARDO_PROOF_PYTHON"),
        std::env::var_os("CARDO_PROOF_PACKAGE_DIR"),
    ) {
        openings.python(cardo_execution::interpreter::Pin::from_parts(
            executable, package,
        ));
    }
    for (name, timeout) in [
        ("longrust.wait", 30.0),
        ("longrust.timeout", 0.2),
        ("longrust.none", 30.0),
    ] {
        let declaration =
            serde_json::from_value(json!({"name":name,"fences":"none","effect":"read",
            "description":"wait cooperatively until cancel or the operation deadline",
            "input":{"kind":"object","fields":{}},"output":{"kind":"json"}}))
            .unwrap();
        openings.handler(
            Long::new(declaration, Duration::from_secs_f64(timeout), move |ctx| {
                ctx.progress(json!({"ready":true}));
                ctx.cancel.wait();
                if name == "longrust.none" {
                    ctx.cancel.effect(cardo_runtime::guard::Effect::None);
                }
                Ok(json!({"cancel_seen":true}))
            })
            .into(),
        );
    }
    let signals = Shutdown::on_signal();
    let kernel = Kernel::start(
        openings,
        Setup {
            mount: "long-fixture".into(),
            owner: "long-fixture".into(),
            graphs: root.join("state/long-fixture/default/graphs"),
            socket: Some(socket.clone()),
        },
        Health::default(),
    )
    .expect("parts owner starts");
    let wire = kernel.bind(&socket).expect("parts wire binds");
    ready_line(&socket, json!({"parts":true}));
    Shutdown::wait(vec![signals]);
    wire.stop();
    wire.join().expect("wire joins");
    kernel.shutdown().expect("parts owner stops");
}
