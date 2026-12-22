//! A load or reload that is refused leaves the kernel as it was, whichever
//! step refused, and a changed `requirements.txt` is a change.

use cardo_app::{App, args::Args, test::Running};
use cardo_execution::interpreter::Pin;
use cardo_local::LocalStream;
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

fn call(kernel: &Running, op: &str, args: Value) -> Value {
    let mut stream = LocalStream::connect(kernel.socket()).expect("connect");
    writeln!(stream, "{}", json!({"id": 1, "op": op, "args": args})).unwrap();
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line).unwrap();
    serde_json::from_str(&line).unwrap()
}

/// What a client can see of the kernel's declarations and graphs.
fn declared(kernel: &Running) -> (Vec<String>, Vec<String>, Value) {
    let discovery = call(kernel, "registry.discover", json!({}))["result"].clone();
    let types = discovery["node_types"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_owned())
        .filter(|name| name.starts_with("notes."))
        .collect();
    let graphs = call(kernel, "resync", json!({}))["result"]["graphs"]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    (types, graphs, discovery["generation"].clone())
}

fn write_type(dir: &Path, name: &str) {
    std::fs::write(
        dir.join(format!("types/{name}.json")),
        json!({"name": format!("notes.{name}"), "description": "A thing.",
            "payload": {"kind": "object", "fields": {"title": {"kind": "string",
                "description": "Its title."}}}})
        .to_string(),
    )
    .unwrap();
}

fn write_ledger(dir: &Path, extra: Option<&str>) {
    let mut fields = json!({"text": {"kind": "string", "description": "What happened."}});
    if let Some(name) = extra {
        fields[name] = json!({"kind": "string", "description": "More."});
    }
    std::fs::create_dir_all(dir.join("ledgers")).unwrap();
    std::fs::write(
        dir.join("ledgers/activity.json"),
        json!({"name": "notes.activity", "row": {"kind": "object", "fields": fields,
            "required": ["text"]}})
        .to_string(),
    )
    .unwrap();
}

/// A kernel on a root of its own, and a module `notes` beside it with one
/// type and one graph. The watcher is slow, so only `kernel.reload` reloads.
fn setup(test: &str) -> (Running, PathBuf, PathBuf) {
    let root = PathBuf::from(format!("/tmp/cardo-{test}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let dir = root.join("src/notes");
    std::fs::create_dir_all(dir.join("types")).unwrap();
    std::fs::write(
        dir.join("module.json"),
        json!({"name": "notes", "version": "0.1.0", "protocol": 3,
            "graphs": [{"graph": "notes"}]})
        .to_string(),
    )
    .unwrap();
    write_type(&dir, "note");
    let app = App::new("probe")
        .args(Args {
            root: Some(root.clone()),
            ..Args::default()
        })
        .format(cardo_core::Format::new("probe", 1))
        .python(Pin::from_parts("python3", PathBuf::from("/nonexistent")))
        .module_watch_interval(std::time::Duration::from_secs(600));
    let kernel = cardo_app::test::start(app)
        .map_err(|refused| format!("{:?}", refused.record()))
        .unwrap();
    (kernel, root, dir)
}

/// A directory where the ledger service puts its socket, so the service
/// cannot start: the step fails after the registry step of a load.
fn block_ledgers(kernel: &Running) -> PathBuf {
    let mut path = kernel.socket().as_os_str().to_owned();
    path.push(".ledger");
    let path = PathBuf::from(path);
    std::fs::create_dir_all(path.join("in-the-way")).unwrap();
    path
}

#[test]
fn a_load_refused_at_its_ledgers_is_undone() {
    let (kernel, root, dir) = setup("ledger-load");
    write_ledger(&dir, None);
    let before = declared(&kernel);
    let blocked = block_ledgers(&kernel);
    let refused = call(&kernel, "kernel.load", json!({"path": dir}));
    assert_eq!(refused["error"]["code"], "ledger_unavailable", "{refused}");
    let after = declared(&kernel);
    assert_eq!(
        after.0, before.0,
        "the refused module's types stay declared"
    );
    assert_eq!(after.1, before.1, "the refused module's graphs stay open");

    std::fs::remove_dir_all(blocked).unwrap();
    let loaded = call(&kernel, "kernel.load", json!({"path": dir}));
    assert_eq!(loaded["ok"], true, "a retry loads: {loaded}");
    kernel.stop();
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn a_reload_refused_at_its_ledgers_changes_nothing() {
    let (kernel, root, dir) = setup("ledger-reload");
    assert_eq!(
        call(&kernel, "kernel.load", json!({"path": dir}))["ok"],
        true
    );
    let before = declared(&kernel);
    let blocked = block_ledgers(&kernel);
    write_type(&dir, "tag");
    write_ledger(&dir, None);
    let refused = call(&kernel, "kernel.reload", json!({"name": "notes"}));
    let hot = &refused["result"]["directories"][0]["hot"];
    assert_eq!(hot["code"], "ledger_unavailable", "{refused}");
    assert_eq!(
        declared(&kernel),
        before,
        "the refused reload was published"
    );

    std::fs::remove_dir_all(blocked).unwrap();
    // The files are the refused ones, saved again.
    write_type(&dir, "tag");
    let reloaded = call(&kernel, "kernel.reload", json!({"name": "notes"}));
    let hot = &reloaded["result"]["directories"][0]["hot"];
    assert_eq!(hot["outcome"], "reloaded", "{reloaded}");
    kernel.stop();
    let _ = std::fs::remove_dir_all(root);
}

/// The ledgers are ready before the registry step, so a refusal there must
/// also give up the row schema the reload brought: the old one still loads.
#[test]
fn a_reload_refused_by_the_registry_keeps_the_ledger_schema() {
    let (kernel, root, dir) = setup("ledger-schema");
    write_ledger(&dir, None);
    assert_eq!(
        call(&kernel, "kernel.load", json!({"path": dir}))["ok"],
        true
    );
    let fence = call(&kernel, "graph.query", json!({"graph": "notes"}))["result"]["fence"].clone();
    let set = call(
        &kernel,
        "node.set",
        json!({"graph": "notes", "target": {"fence": fence}, "id": "n", "type": "notes.note",
            "payload": {"title": "Milk"}}),
    );
    assert_eq!(set["ok"], true, "{set}");

    let note = std::fs::read_to_string(dir.join("types/note.json")).unwrap();
    std::fs::write(
        dir.join("types/note.json"),
        note.replace(r#""kind":"string""#, r#""kind":"integer""#),
    )
    .unwrap();
    write_ledger(&dir, Some("detail"));
    let refused = call(&kernel, "kernel.reload", json!({"name": "notes"}));
    let hot = &refused["result"]["directories"][0]["hot"];
    assert_eq!(hot["code"], "type_change_needs_version", "{refused}");

    std::fs::write(dir.join("types/note.json"), note).unwrap();
    write_ledger(&dir, None);
    write_type(&dir, "tag");
    let reloaded = call(&kernel, "kernel.reload", json!({"name": "notes"}));
    let hot = &reloaded["result"]["directories"][0]["hot"];
    assert_eq!(hot["outcome"], "reloaded", "the old row schema: {reloaded}");
    kernel.stop();
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn a_changed_requirements_file_alone_is_noticed() {
    let (kernel, root, dir) = setup("requirements");
    assert_eq!(
        call(&kernel, "kernel.load", json!({"path": dir}))["ok"],
        true
    );
    std::fs::write(dir.join("requirements.txt"), "six\n").unwrap();
    let reload = call(&kernel, "kernel.reload", json!({"name": "notes"}));
    let hot = &reload["result"]["directories"][0]["hot"];
    assert_eq!(hot["code"], "dependencies_not_installed", "{reload}");

    std::fs::remove_file(dir.join("requirements.txt")).unwrap();
    let reload = call(&kernel, "kernel.reload", json!({"name": "notes"}));
    let hot = &reload["result"]["directories"][0]["hot"];
    assert_eq!(hot["outcome"], "reloaded", "{reload}");
    kernel.stop();
    let _ = std::fs::remove_dir_all(root);
}
