//! Crash durability (spec §8.1): a real child process commits through a
//! per-commit `FileStore` and is killed with SIGKILL at each step of the
//! durable write routine. Reopening must yield exactly the old or the new
//! revision, never a torn file.
use cardo_core::graph_data::{Link, Node, NodeLayer};
use cardo_core::persist::{self, DurableStep};
use cardo_core::{
    CoreEdit, CoreRules, FileStore, Format, Graph, HistoryPolicy, Origin, ProviderDeclarations,
    Registry,
};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};
use std::{env, fs, thread};

const CHILD: &str = "CARDO_CRASH_CHILD";
const ROUNDS: u64 = 3;

fn registry() -> Registry {
    let provider: ProviderDeclarations = serde_json::from_value(json!({
        "provider": "p", "version": "1",
        "hierarchies": [{"name": "group"}],
        "node_types": [{"name": "item", "schema_version": 1, "root": true,
            "parents": {"group": {}},
            "payload": {"kind": "object", "fields": {"width": {"kind": "number"}}}}]
    }))
    .unwrap();
    let mut registry = Registry::new();
    registry.enable(provider).unwrap();
    registry
}

fn format() -> Format {
    Format::new("crash.doms", 1)
}

fn step_named(name: &str) -> DurableStep {
    match name {
        "temp_synced" => DurableStep::TempSynced,
        "renamed" => DurableStep::Renamed,
        "directory_synced" => DurableStep::DirectorySynced,
        other => panic!("unknown step {other}"),
    }
}

/// The graph's width is always 100 × its revision, so any reopened file
/// proves which revision it holds and that its content matches it.
fn width_at(revision: u64) -> u64 {
    revision * 100
}

/// Runs only as the child: open the file, commit revision + 1 through a
/// per-commit store, and hang at the requested step until killed.
#[test]
fn crash_child() {
    let Ok(spec) = env::var(CHILD) else {
        return;
    };
    let (step, path) = spec.split_once('|').unwrap();
    let (step, path) = (step_named(step), PathBuf::from(path));
    let ctx = registry().context();
    let graph_data = persist::load(&path, &format()).unwrap();
    let mut doc = Graph::open(CoreRules, graph_data, HistoryPolicy::Full, &ctx).unwrap();
    let store = FileStore::new(&path, format()).observed(Box::new(move |at| {
        if at == step {
            // A marker file: libtest captures the child's stdout.
            fs::write(marker(&path), format!("{at:?}")).unwrap();
            loop {
                thread::sleep(Duration::from_secs(3600));
            }
        }
    }));
    doc.set_store(Some(Box::new(store)));
    let next = doc.revision() + 1;
    let stage = doc
        .stage(
            &doc.fence().into(),
            vec![CoreEdit::SetField {
                id: "a".into(),
                layer: NodeLayer::Payload,
                field: "width".into(),
                value: json!(width_at(next)),
            }],
            Origin::new("crash.edit", "agent"),
            &ctx,
        )
        .unwrap();
    doc.commit(stage, &ctx).unwrap();
    panic!("the commit was acknowledged without pausing at {step:?}");
}

fn marker(path: &Path) -> PathBuf {
    path.with_extension("paused")
}

/// Reopen as a fresh process would: decode and admit through the guard.
fn reopen(path: &Path) -> (u64, u64) {
    let ctx = registry().context();
    let graph_data = persist::load(path, &format()).expect("reopen must never see a torn file");
    let doc = Graph::open(CoreRules, graph_data, HistoryPolicy::Full, &ctx).unwrap();
    let width = doc.graph_data().get("a").unwrap().payload["width"]
        .as_u64()
        .unwrap();
    (doc.revision(), width)
}

fn temps(dir: &Path) -> usize {
    fs::read_dir(dir)
        .unwrap()
        .filter(|e| {
            let name = e.as_ref().unwrap().file_name();
            name.to_string_lossy().contains(".cardo-tmp.")
        })
        .count()
}

fn kill_at(step: &str, path: &Path) {
    let marker = marker(path);
    let _ = fs::remove_file(&marker);
    let mut child = Command::new(env::current_exe().unwrap())
        .args(["--exact", "crash_child", "--test-threads=1"])
        .env(CHILD, format!("{step}|{}", path.display()))
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let paused = loop {
        if let Ok(paused) = fs::read_to_string(&marker) {
            break paused;
        }
        if let Some(status) = child.try_wait().unwrap() {
            panic!("child exited before pausing at {step}: {status}");
        }
        assert!(Instant::now() < deadline, "child never paused at {step}");
        thread::sleep(Duration::from_millis(5));
    };
    child.kill().unwrap();
    let status = child.wait().unwrap();
    assert!(
        died_by_kill(status),
        "{paused}: child ended by SIGKILL: {status}"
    );
    fs::remove_file(&marker).unwrap();
    eprintln!(
        "child {} paused at {paused} -> SIGKILL ({status})",
        child.id()
    );
}

#[test]
fn a_killed_write_reopens_as_the_old_or_the_new_revision() {
    if env::var(CHILD).is_ok() {
        return;
    }
    let dir =
        PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("crash-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("doc.json");
    let mut seed = Node::new("a", "item", 1, "p", json!({"width": width_at(1)}));
    seed.hierarchies.insert(
        "group".into(),
        Link {
            parent: None,
            order: None,
        },
    );
    let seed = cardo_core::graph_data::GraphData::from_nodes("crash-doc", 1, [seed]).unwrap();
    persist::save(&seed, &path, &format()).unwrap();

    let steps = [
        ("temp_synced", false),
        ("renamed", true),
        // Only Unix syncs the directory after the rename (persist.rs).
        #[cfg(unix)]
        ("directory_synced", true),
    ];
    for (step, advances) in steps {
        for _ in 0..ROUNDS {
            let (before, _) = reopen(&path);
            kill_at(step, &path);
            let (revision, width) = reopen(&path);
            let expected = if advances { before + 1 } else { before };
            eprintln!("  {step}: revision {before} -> reopened {revision}, width {width}");
            assert_eq!(revision, expected, "{step}: wrong revision after the kill");
            assert_eq!(
                width,
                width_at(revision),
                "{step}: content does not match revision"
            );
            if !advances {
                assert_eq!(temps(&dir), 1, "the killed write left its temp file");
            }
        }
    }
    // The leftover temp from a kill before rename is removed by the next write.
    persist::save(&persist::load(&path, &format()).unwrap(), &path, &format()).unwrap();
    assert_eq!(temps(&dir), 0);
}

/// A forced kill: SIGKILL on Unix; on Windows, TerminateProcess with exit
/// code 1 (`Child::kill`, `taskkill /F`).
fn died_by_kill(status: std::process::ExitStatus) -> bool {
    #[cfg(unix)]
    let killed = std::os::unix::process::ExitStatusExt::signal(&status) == Some(9);
    #[cfg(windows)]
    let killed = status.code() == Some(1);
    killed
}
