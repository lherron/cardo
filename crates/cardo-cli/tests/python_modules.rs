//! Modules with Python, served or checked by this build of `cardo` on a
//! scratch root under `/tmp`, since AF_UNIX socket paths are short.
#![cfg(unix)]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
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
        let mut child = self
            .command(&["serve", dir])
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
