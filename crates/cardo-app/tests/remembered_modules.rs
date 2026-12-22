//! A module loaded into a running kernel is served again after a restart,
//! including by a kernel that loads modules of its own at start.

use cardo_app::{App, args::Args};
use cardo_local::LocalStream;
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

fn call(socket: &Path, op: &str, args: Value) -> Value {
    let mut stream = LocalStream::connect(socket).expect("connect");
    writeln!(stream, "{}", json!({"id": 1, "op": op, "args": args})).unwrap();
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line).unwrap();
    let answer: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(answer["ok"], json!(true), "{op}: {answer}");
    answer["result"].clone()
}

/// A module that declares one type and runs no program.
fn module(parent: &Path, name: &str) -> PathBuf {
    let dir = parent.join(name);
    std::fs::create_dir_all(dir.join("types")).unwrap();
    std::fs::write(
        dir.join("module.json"),
        json!({"name": name, "version": "0.1.0", "protocol": 3}).to_string(),
    )
    .unwrap();
    std::fs::write(
        dir.join("types/item.json"),
        json!({"name": format!("{name}.item"), "description": "An item.",
            "payload": {"kind": "object", "fields": {"title": {"kind": "string",
                "description": "Its title."}}}})
        .to_string(),
    )
    .unwrap();
    dir
}

fn served(socket: &Path) -> Vec<String> {
    let status = call(socket, "kernel.status", json!({}));
    let mut names: Vec<String> = status["dirs"]
        .as_array()
        .unwrap_or_else(|| panic!("{status}"))
        .iter()
        .map(|dir| dir["name"].as_str().unwrap().to_string())
        .collect();
    names.sort();
    names
}

#[test]
fn modules_loaded_at_run_time_come_back_after_a_restart() {
    let root = PathBuf::from(format!("/tmp/cardo-remembered-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let modules = root.join("modules");
    let built_in = module(&modules, "built");
    let start = || {
        let args = Args {
            root: Some(root.clone()),
            ..Args::default()
        };
        let app = App::new("probe").args(args).module(&built_in);
        cardo_app::test::start(app)
            .map_err(|refused| format!("{:?}", refused.record()))
            .unwrap()
    };

    let kernel = start();
    for name in ["first", "second"] {
        let path = module(&modules, name);
        call(kernel.socket(), "kernel.load", json!({"path": path}));
    }
    assert_eq!(served(kernel.socket()), ["built", "first", "second"]);
    kernel.stop();

    // Twice: the first restart must also leave the list for the next one.
    for _ in 0..2 {
        let kernel = start();
        assert_eq!(served(kernel.socket()), ["built", "first", "second"]);
        kernel.stop();
    }

    let kernel = start();
    call(kernel.socket(), "kernel.unload", json!({"name": "first"}));
    kernel.stop();
    let kernel = start();
    assert_eq!(served(kernel.socket()), ["built", "second"]);
    kernel.stop();
    let _ = std::fs::remove_dir_all(&root);
}
