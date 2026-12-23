//! Modules with Python, served or checked by this build of `cardo` on a
//! scratch root under `/tmp`, since AF_UNIX socket paths are short.
#![cfg(unix)]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

struct Scratch {
    base: PathBuf,
    executable: String,
    package: PathBuf,
    kernel: Option<Child>,
}

impl Scratch {
    fn new(name: &str) -> Self {
        let base = PathBuf::from(format!("/tmp/cardo-py-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        let executable = std::env::var("CARDO_PROOF_PYTHON").unwrap_or_else(|_| {
            let out = Command::new("python3")
                .args(["-c", "import sys; print(sys.executable)"])
                .output()
                .expect("python3 is on PATH");
            String::from_utf8(out.stdout).unwrap().trim().to_owned()
        });
        let package = std::env::var_os("CARDO_PROOF_PACKAGE_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                Path::new(env!("CARGO_MANIFEST_DIR")).join("../cardo-execution/python")
            });
        Self {
            base,
            executable,
            package,
            kernel: None,
        }
    }

    fn write(&self, path: &str, text: impl ToString) {
        let path = self.base.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text.to_string()).unwrap();
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_cardo"));
        command
            .current_dir(&self.base)
            .env("CARDO_ROOT", self.base.join("root"))
            .env("CARDO_PYTHON", &self.executable)
            .env("CARDO_PYTHON_PACKAGE", &self.package)
            .args(args);
        command
    }

    /// The command's one JSON line, an answer or a refusal.
    fn cardo(&self, args: &[&str]) -> Value {
        let out = self.command(args).output().unwrap();
        serde_json::from_slice(&out.stdout).unwrap_or_else(|_| panic!("cardo {args:?}: {out:?}"))
    }

    fn serve(&mut self, dir: &str) {
        self.serve_with(&[dir]);
    }

    fn serve_with(&mut self, words: &[&str]) {
        let mut child = self
            .command(&["serve"])
            .args(words)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut ready = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut ready)
            .unwrap();
        self.kernel = Some(child);
        assert!(ready.contains("\"serving\""), "{ready}");
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if let Some(mut child) = self.kernel.take() {
            let _ = self.command(&["notes", "stop"]).output();
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = std::fs::remove_dir_all(&self.base);
    }
}

/// `--logs DIR` moves the log out of the root, and `cardo <mount> log` finds
/// it: by the record while the kernel serves, by `--logs` once it stopped
/// (lattice §9.1).
#[test]
fn a_log_outside_the_root_is_read() {
    let mut scratch = Scratch::new("logs");
    scratch.write(
        "notes/module.json",
        json!({"name": "notes", "graphs": [{"graph": "notes"}]}),
    );
    // What an earlier start without --logs left behind.
    scratch.write("root/logs/notes/kernel.log", "{\"event\": \"old\"}\n");
    scratch.serve_with(&["notes", "--logs", "elsewhere"]);
    let read = |words: &[&str]| {
        let out = scratch.command(words).output().unwrap();
        String::from_utf8(out.stdout).unwrap()
    };
    let live = read(&["notes", "log"]);
    assert!(live.contains("kernel.starting"), "{live}");
    let status: Value = serde_json::from_str(&read(&["notes", "status"])).unwrap();
    let log = scratch
        .base
        .canonicalize()
        .unwrap()
        .join("elsewhere/kernel.log");
    assert_eq!(status["record"]["log"], json!(log), "{status}");
    read(&["notes", "stop"]);
    let stopped = read(&["notes", "log", "--logs", "elsewhere"]);
    assert!(stopped.contains("kernel.starting"), "{stopped}");
    let old = std::fs::read_to_string(scratch.base.join("root/logs/notes/kernel.log")).unwrap();
    assert_eq!(old, "{\"event\": \"old\"}\n");
}

/// A name no one declares is refused with the declared names closest to it,
/// whether it is looked up or called (wire v3 §4).
#[test]
fn an_unknown_name_gets_its_neighbours() {
    let mut scratch = Scratch::new("near");
    scratch.write("notes/module.json", json!({"name": "notes"}));
    scratch.write(
        "notes/operations/modes.py",
        r#"from cardo import operation

@operation("notes.archive", graph=None)
def archive() -> dict:
    """Archive."""
    return {}

@operation("notes.set_mode", graph=None)
def set_mode() -> dict:
    """Set the mode."""
    return {}
"#,
    );
    scratch.serve("notes");
    for (words, near) in [
        (["notes", "describe", "notes.mode"], "notes.set_mode"),
        (["notes", "describe", "notes.archve"], "notes.archive"),
        (["notes", "op", "notes.mode"], "notes.set_mode"),
    ] {
        let answer = scratch.cardo(&words);
        let fix = &answer["error"]["details"]["violations"][0]["fix"];
        let asks = format!("did you mean {near}?");
        assert!(fix.as_str().unwrap().contains(&asks), "{words:?}: {answer}");
    }
}

/// Rules read the same registry snapshot as handlers (lattice §3.14).
#[test]
fn rules_see_the_live_registry() {
    let mut scratch = Scratch::new("rules");
    scratch.write(
        "notes/module.json",
        json!({"name": "notes", "graphs": [{"graph": "notes"}], "metadata": {"limit": 1}}),
    );
    scratch.write(
        "notes/types/note.json",
        json!({"name": "notes.note", "description": "A note.",
            "payload": {"kind": "object", "fields": {}}}),
    );
    scratch.write(
        "notes/rules.py",
        r#"from cardo import Violation

def validate(graph, changes):
    if not changes.created:
        return []
    seen = graph.registry
    limit = seen["providers"].get("notes", {}).get("metadata", {}).get("limit")
    return [Violation("", "seen", f"generation {seen['generation']}, limit {limit}", "none")]
"#,
    );
    scratch.serve("notes");
    let read = scratch.cardo(&["notes", "query"]);
    let node = json!({"id": "a", "type": "notes.note", "payload": {}}).to_string();
    let fence = read["fence"].as_str().unwrap();
    let answer = scratch.cardo(&["notes", "op", "node.set", &node, "--fence", fence]);
    assert_eq!(
        answer["error"]["details"]["violations"][0]["message"], "generation 1, limit 1",
        "{answer}"
    );
}

/// The wire reads `args.graph` as the graph a request addresses, so an
/// operation with an input of that name could never be called (lattice §5.8).
#[test]
fn an_input_named_graph_is_refused() {
    let scratch = Scratch::new("graph");
    let handler = r#"from cardo import operation

@operation("notes.publish", graph=None)
def publish(graph: str) -> dict:
    """Publish a graph.

    :param graph: The graph's name.
    """
    return {}
"#;
    let definition = json!({"operations": {"publish": {"description": "Publish a graph.",
        "fences": "none", "output": {"kind": "json"},
        "input": {"kind": "object", "fields": {
            "graph": {"kind": "string", "description": "The graph's name."}}}}}});
    let binding = json!({"notes.publish": {"command": {
        "argv": ["/bin/echo"], "stdin": "args", "timeout_s": 5}}});
    scratch.write("handler/module.json", json!({"name": "notes"}));
    scratch.write("handler/operations/publish.py", handler);
    scratch.write("program/module.json", json!({"name": "notes"}));
    scratch.write(
        "program/programs/publisher.py",
        format!("{handler}\ndef main(program):\n    pass\n"),
    );
    scratch.write(
        "command/module.json",
        json!({"name": "notes", "implements": binding}),
    );
    scratch.write("command/interfaces/notes.json", definition);
    for module in ["handler", "program", "command"] {
        let answer = scratch.cardo(&["check", module]);
        let violation = &answer["error"]["details"]["violations"][0];
        assert_eq!(violation["rule"], "graph_parameter", "{module}: {answer}");
    }
    for module in ["handler", "command"] {
        let answer = scratch.cardo(&["serve", module]);
        assert_eq!(
            answer["error"]["code"], "graph_parameter",
            "{module}: {answer}"
        );
    }
}

/// An environment follows its module when the directory moves, and still
/// refuses a second module of the same name (lattice §3.7).
#[test]
fn an_install_after_a_move_succeeds() {
    let mut scratch = Scratch::new("move");
    // An interpreter that makes a venv of itself and installs nothing: some
    // machines' Python has no venv, and the test is about directories.
    scratch.write(
        "python",
        format!(
            "#!/bin/sh\ncase \"$2\" in\nvenv) mkdir -p \"$3/bin\" && cp \"$0\" \"$3/bin/python3\" && cp \"$0\" \"$3/bin/python\" ;;\npip) ;;\n*) exec {} \"$@\" ;;\nesac\n",
            scratch.executable
        ),
    );
    let stand_in = scratch.base.join("python");
    std::fs::set_permissions(&stand_in, std::fs::Permissions::from_mode(0o755)).unwrap();
    scratch.executable = stand_in.to_string_lossy().into_owned();
    let module = json!({"name": "notes"});
    scratch.write("old/module.json", &module);
    scratch.write("old/requirements.txt", "# no packages\n");
    let installed = scratch.cardo(&["deps", "install", "old"]);
    assert!(installed["error"].is_null(), "{installed}");

    scratch.write("other/module.json", &module);
    scratch.write("other/requirements.txt", "# no packages\n");
    let conflict = scratch.cardo(&["deps", "install", "other"]);
    assert_eq!(
        conflict["error"]["code"], "directory_name_conflict",
        "{conflict}"
    );
    let checked = scratch.cardo(&["check", "old"]);
    assert_eq!(checked["ok"], true, "{checked}");

    std::fs::rename(scratch.base.join("old"), scratch.base.join("new")).unwrap();
    let stale = scratch.cardo(&["check", "new"]);
    assert_eq!(
        stale["error"]["code"], "dependencies_not_installed",
        "{stale}"
    );
    let moved = scratch.cardo(&["deps", "install", "new"]);
    assert!(moved["error"].is_null(), "{moved}");
    let checked = scratch.cardo(&["check", "new"]);
    assert_eq!(checked["ok"], true, "{checked}");
}

/// A program's process holds no registry snapshot. Reading one there says
/// so, and the way the refusal names works (programs v1 §4.5).
#[test]
fn a_program_reads_the_registry_through_the_kernel() {
    let mut scratch = Scratch::new("progreg");
    scratch.write(
        "notes/module.json",
        json!({"name": "notes", "graphs": [{"graph": "notes"}], "metadata": {"limit": 7}}),
    );
    scratch.write(
        "notes/programs/reader.py",
        r#"from cardo import operation, Graph

@operation("notes.direct", graph=None, effect="read")
def direct(ctx) -> dict:
    """Read the registry from the context."""
    return {"generation": ctx.registry["generation"]}

@operation("notes.from_graph", effect="read")
def from_graph(graph: Graph) -> dict:
    """Read the registry from the graph."""
    return {"generation": graph.registry["generation"]}

@operation("notes.through", graph=None, effect="read")
def through(ctx) -> dict:
    """Read the registry through the kernel."""
    found = ctx.app.call("registry.discover", {})
    provider = next(p for p in found["providers"] if p["name"] == "notes")
    return {"generation": found["generation"], "limit": provider["metadata"]["limit"]}

def main(program):
    while True:
        program.wait(60)
"#,
    );
    scratch.serve("notes");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    let through = loop {
        let answer = scratch.cardo(&["notes", "op", "notes.through", "{}"]);
        let starting = matches!(
            answer["error"]["code"].as_str(),
            Some("program_unavailable" | "unknown_declaration")
        );
        if !starting || std::time::Instant::now() > deadline {
            break answer;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    assert!(through.to_string().contains(r#""limit":7"#), "{through}");
    for operation in ["notes.direct", "notes.from_graph"] {
        let answer = scratch.cardo(&["notes", "op", operation, "{}"]);
        let error = &answer["error"];
        assert_eq!(error["code"], "handler_contract", "{operation}: {answer}");
        assert!(error.to_string().contains("registry.discover"), "{answer}");
    }
}
