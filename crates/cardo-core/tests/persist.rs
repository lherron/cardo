//! Persistence tests, written from spec §8.1 and §8.2: the codec, the
//! durable write routine and both durability modes.
use cardo_core::graph_data::{GraphData, Link, Node, NodeLayer};
use cardo_core::persist::{self, decode, encode, write_durable};
use cardo_core::{
    Context, CoreEdit, CoreRules, FileStore, Format, Graph, HistoryPolicy, Origin,
    ProviderDeclarations, Refusal, Registry, Target,
};
use serde_json::{Value, json};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

fn context() -> Context {
    let provider: ProviderDeclarations = serde_json::from_value(json!({
        "provider": "p", "version": "1",
        "hierarchies": [{"name": "group"}],
        "node_types": [
            {"name": "item", "schema_version": 1, "root": true, "parents": {"group": {}},
             "payload": {"kind": "object", "fields": {
                "width": {"kind": "number"},
                "samples": {"kind": "array", "items": {"kind": "number"}}
             }}}
        ]
    }))
    .unwrap();
    let mut registry = Registry::new();
    registry.enable(provider).unwrap();
    registry.context()
}

fn format() -> Format {
    Format::new("test.doms", 3)
}

fn dir() -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "persist-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn node(id: &str, type_name: &str, schema_version: u64, payload: Value) -> Node {
    let mut node = Node::new(id, type_name, schema_version, "p", payload);
    node.hierarchies.insert(
        "group".into(),
        Link {
            parent: None,
            order: None,
        },
    );
    node
}

/// Floats that serde_json's default best-effort parser gets wrong.
fn computed_floats() -> Vec<f64> {
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut floats = vec![0.1 + 0.2, -0.0, 1e21, 5e-324, f64::MAX, 1.0 / 3.0];
    for _ in 0..500 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        floats.push((x >> 11) as f64 / (1u64 << 53) as f64 * 1e6);
    }
    floats
}

/// Revision 7: an available item, an unknown type and an unknown version,
/// each unavailable node carrying layers the Context cannot interpret.
fn mixed() -> GraphData {
    let mut ghost = node(
        "ghost",
        "retired",
        1,
        json!({"z": [1, {"deep": computed_floats()}], "a": "text", "n": null, "big": u64::MAX, "neg": -5}),
    );
    ghost.domain_attributes = json!({"transform": [1.5, 0.30000000000000004], "flag": true});
    ghost.created_revision = 2;
    ghost.updated_revision = 6;
    GraphData::from_nodes(
        "doc-1",
        7,
        [
            node(
                "a",
                "item",
                1,
                json!({"width": 2.5, "samples": computed_floats()}),
            ),
            ghost,
            node("future", "item", 9, json!({"unknown_field": 1e-7})),
        ],
    )
    .unwrap()
}

fn rule(refusal: Refusal) -> String {
    match refusal {
        Refusal::Persistence { rule, .. } | Refusal::Guard { rule, .. } => rule.into(),
        Refusal::InvalidCandidate { rule, .. } => rule,
        other => format!("{other}"),
    }
}

#[test]
fn save_and_load_restore_the_revision_under_a_new_session() {
    let ctx = context();
    let dir = dir();
    let path = dir.join("doc.json");
    let doc = Graph::open(CoreRules, mixed(), HistoryPolicy::Full, &ctx).unwrap();
    let session = doc.session().to_string();
    persist::save(doc.graph_data(), &path, &format()).unwrap();
    assert_eq!(
        (doc.session(), doc.revision()),
        (session.as_str(), 7),
        "save changes nothing"
    );

    let reopened = Graph::open(
        CoreRules,
        persist::load(&path, &format()).unwrap(),
        HistoryPolicy::Full,
        &ctx,
    )
    .unwrap();
    assert_eq!(reopened.graph_id(), "doc-1");
    assert_eq!(reopened.revision(), 7, "the revision is restored");
    assert_ne!(reopened.session(), session, "load starts a new session");
    for id in ["a", "ghost", "future"] {
        let (before, after) = (
            doc.graph_data().get(id).unwrap(),
            reopened.graph_data().get(id).unwrap(),
        );
        assert_eq!(before.payload, after.payload, "{id} payload exact");
        assert_eq!(before.domain_attributes, after.domain_attributes);
        assert_eq!(
            (
                before.created_revision,
                before.updated_revision,
                &before.hierarchies
            ),
            (
                after.created_revision,
                after.updated_revision,
                &after.hierarchies
            )
        );
    }
}

#[test]
fn unavailable_content_round_trips_byte_for_byte() {
    let saved = encode(&mixed(), &format());
    let loaded = decode(&saved, &format()).unwrap();
    assert!(loaded.get("ghost").is_some() && loaded.get("future").is_some());
    let text = String::from_utf8(saved.clone()).unwrap();
    assert!(text.contains("0.30000000000000004"));
    assert_eq!(
        encode(&loaded, &format()),
        saved,
        "save of a load is identical"
    );
}

#[test]
fn numbers_parse_exactly() {
    let floats = computed_floats();
    let graph_data =
        GraphData::from_nodes("d", 1, [node("a", "item", 1, json!({"samples": floats}))]).unwrap();
    let loaded = decode(&encode(&graph_data, &format()), &format()).unwrap();
    let samples: Vec<f64> = loaded.get("a").unwrap().payload["samples"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_f64().unwrap())
        .collect();
    assert_eq!(
        samples.iter().map(|f| f.to_bits()).collect::<Vec<_>>(),
        floats.iter().map(|f| f.to_bits()).collect::<Vec<_>>()
    );
}

#[test]
fn codec_and_format_errors_fail_the_load() {
    let good: Value = serde_json::from_slice(&encode(&mixed(), &format())).unwrap();
    let with = |edit: &dyn Fn(&mut Value)| {
        let mut file = good.clone();
        edit(&mut file);
        decode(&serde_json::to_vec(&file).unwrap(), &format()).map(drop)
    };
    let saved = encode(&mixed(), &format());
    for cut in [0, 1, saved.len() / 2, saved.len() - 3] {
        assert_eq!(
            rule(decode(&saved[..cut], &format()).unwrap_err()),
            "codec_invalid"
        );
    }
    assert_eq!(
        rule(with(&|f| f["extra"] = json!(1)).unwrap_err()),
        "codec_invalid",
        "unknown top-level key"
    );
    assert_eq!(
        rule(with(&|f| f["nodes"][0]["extra"] = json!(1)).unwrap_err()),
        "codec_invalid",
        "unknown node key"
    );
    assert_eq!(
        rule(with(&|f| f["format_version"] = json!(4)).unwrap_err()),
        "format_unsupported"
    );
    assert_eq!(
        rule(with(&|f| f["format"] = json!("other.doms")).unwrap_err()),
        "format_unsupported"
    );
    assert_eq!(
        rule(with(&|f| f["cardo_doms"] = json!(2)).unwrap_err()),
        "format_unsupported"
    );
    assert_eq!(
        rule(
            with(&|f| {
                let first = f["nodes"][0].clone();
                f["nodes"].as_array_mut().unwrap().push(first);
            })
            .unwrap_err()
        ),
        "duplicate_id"
    );
    let missing = dir().join("absent.json");
    assert_eq!(
        rule(persist::load(&missing, &format()).unwrap_err()),
        "load_read_failed"
    );
}

#[test]
fn a_failed_write_leaves_the_destination_unchanged() {
    let dir = dir();
    let path = dir.join("doc.json");
    write_durable(&path, b"old").unwrap();

    // Missing directory: nothing is created.
    let orphan = dir.join("missing").join("doc.json");
    assert!(write_durable(&orphan, b"new").is_err());
    assert!(!dir.join("missing").exists());

    // Rename failure: the destination is a directory.
    let blocked = dir.join("blocked");
    fs::create_dir(&blocked).unwrap();
    fs::write(blocked.join("inside"), b"kept").unwrap();
    assert!(write_durable(&blocked, b"new").is_err());
    assert_eq!(fs::read(blocked.join("inside")).unwrap(), b"kept");

    // Temp creation failure (the write-error path, as disk full takes).
    // A mode-0555 directory refuses new files only under Unix permissions,
    // and never to root (a container's usual user), so root skips the check.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o555)).unwrap();
        let probe = dir.join("probe");
        if fs::write(&probe, b"").is_ok() {
            eprintln!("skipped the temp-creation failure: this user ignores directory modes");
            fs::remove_file(probe).unwrap();
        } else {
            assert!(write_durable(&path, b"new").is_err());
            assert_eq!(fs::read(&path).unwrap(), b"old");
        }
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
    }

    let mut names: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert_eq!(names, ["blocked", "doc.json"], "no temporary file remains");
}

#[test]
fn a_stale_temp_file_is_ignored_and_then_removed() {
    let dir = dir();
    let path = dir.join("doc.json");
    persist::save(&mixed(), &path, &format()).unwrap();
    let stale = dir.join(".doc.json.cardo-tmp.1.dead");
    fs::write(&stale, b"{\"torn").unwrap();
    assert_eq!(persist::load(&path, &format()).unwrap().revision(), 7);
    write_durable(&path, &encode(&mixed(), &format())).unwrap();
    assert!(!stale.exists());
}

#[test]
fn per_commit_writes_before_the_swap_and_refuses_on_failure() {
    let ctx = context();
    let dir = dir();
    let path = dir.join("doc.json");
    let mut doc = Graph::create(CoreRules, "doc-1", HistoryPolicy::Full);
    doc.set_store(Some(Box::new(FileStore::new(&path, format()))));
    let commit = |doc: &mut Graph<CoreRules>, edit: CoreEdit| {
        let stage = doc
            .stage(
                &doc.fence().into(),
                vec![edit],
                Origin::new("t", "agent"),
                &ctx,
            )
            .unwrap();
        doc.commit(stage, &ctx)
    };
    commit(
        &mut doc,
        CoreEdit::Create(node("a", "item", 1, json!({"width": 1}))),
    )
    .unwrap();
    commit(
        &mut doc,
        CoreEdit::SetField {
            id: "a".into(),
            layer: NodeLayer::Payload,
            field: "width".into(),
            value: json!(2),
        },
    )
    .unwrap();
    let on_disk = |path: &PathBuf| {
        let graph_data = persist::load(path, &format()).unwrap();
        (
            graph_data.revision(),
            graph_data.get("a").unwrap().payload["width"].clone(),
        )
    };
    assert_eq!(on_disk(&path), (2, json!(2)));
    doc.undo(&Target::Current, "gui", &ctx).unwrap();
    assert_eq!(on_disk(&path), (3, json!(1)), "undo is a durable revision");

    fs::remove_dir_all(&dir).unwrap();
    let refused = commit(
        &mut doc,
        CoreEdit::SetField {
            id: "a".into(),
            layer: NodeLayer::Payload,
            field: "width".into(),
            value: json!(9),
        },
    )
    .unwrap_err();
    assert_eq!(rule(refused), "store_write_failed");
    assert_eq!(doc.revision(), 3, "a refused store write changes nothing");
    assert_eq!(
        doc.graph_data().get("a").unwrap().payload["width"],
        json!(1)
    );
}

/// A graph's lock lives in cardo's per-user lock directory, keyed by the
/// normalized path, so opening a graph leaves nothing beside it, and two
/// spellings of one file (here through a symlinked directory; on Windows,
/// whose symlinks need privilege, the directory's name in another case) share it.
#[test]
fn a_graph_lock_leaves_nothing_beside_the_graph_and_excludes_every_spelling() {
    let dir = dir();
    let real = dir.join("real");
    fs::create_dir_all(&real).unwrap();
    #[cfg(unix)]
    let alias = dir.join("alias");
    #[cfg(unix)]
    std::os::unix::fs::symlink(&real, &alias).unwrap();
    #[cfg(windows)]
    let alias = dir.join("REAL");
    let graph = real.join("drawing.json");
    fs::write(&graph, "{}").unwrap();

    let held = persist::lock_graph_file(&graph, None).unwrap();
    let beside: Vec<_> = fs::read_dir(&real)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(beside, vec![std::ffi::OsString::from("drawing.json")]);
    assert!(persist::lock_graph_file(&graph, None).is_err());
    assert!(persist::lock_destination(&alias.join("drawing.json"), None).is_err());
    drop(held);
    assert!(persist::lock_destination(&alias.join("drawing.json"), None).is_ok());
    // A destination whose directory is missing still refuses, as the write would.
    assert!(persist::lock_destination(&dir.join("missing/x.json"), None).is_err());
}

/// A lock file nobody holds is swept once it is old enough; a held one and a
/// young one stay, and a holder keeps its lock.
#[test]
fn a_lock_sweep_removes_only_old_locks_nobody_holds() {
    let dir = dir();
    let week = std::time::Duration::from_secs(7 * 24 * 60 * 60);
    let aged = std::time::SystemTime::now() - week - std::time::Duration::from_secs(60);
    let make = |name: &str, old: bool| {
        let path = dir.join(name);
        let file = fs::File::create(&path).unwrap();
        if old {
            file.set_modified(aged).unwrap();
        }
        path
    };
    let stale = make("a.lock", true);
    let held_path = make("b.lock", true);
    let young = make("c.lock", false);
    let other = make("d.txt", true);
    let held = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&held_path)
        .unwrap();
    held.try_lock().unwrap();

    assert_eq!(persist::sweep_locks(&dir, week), 1);
    assert!(!stale.exists(), "an old lock nobody holds is removed");
    assert!(held_path.exists(), "a held lock stays");
    assert!(young.exists(), "a young lock stays");
    assert!(other.exists(), "only .lock files are swept");
    // A second open of the file cannot take it. (Re-locking the holder's own
    // handle is no test: Windows refuses it, Unix allows it.)
    assert!(
        fs::File::open(&held_path).unwrap().try_lock().is_err(),
        "the holder still holds its lock"
    );
    drop(held);
}

/// The rename lands and the directory sync after it fails: the refusal must
/// not read as "nothing was written". Moving the directory away between the
/// two steps makes the sync fail for every user, root included.
#[cfg(unix)]
#[test]
fn a_failed_directory_sync_says_the_file_may_hold_the_new_revision() {
    let ctx = context();
    let dir = dir();
    let path = dir.join("doc.json");
    let moved = dir.with_extension("moved");
    let mut doc = Graph::create(CoreRules, "doc-1", HistoryPolicy::Full);
    let store = {
        let (dir, moved) = (dir.clone(), moved.clone());
        FileStore::new(&path, format()).observed(Box::new(move |step| {
            if step == persist::DurableStep::Renamed {
                fs::rename(&dir, &moved).unwrap();
            }
        }))
    };
    doc.set_store(Some(Box::new(store)));
    let stage = doc
        .stage(
            &doc.fence().into(),
            vec![CoreEdit::Create(node("a", "item", 1, json!({"width": 1})))],
            Origin::new("t", "agent"),
            &ctx,
        )
        .unwrap();
    let refused = doc.commit(stage, &ctx).unwrap_err();
    assert_eq!(rule(refused), persist::STORE_WRITE_UNCERTAIN);
    assert_eq!(doc.revision(), 0, "the graph in memory did not move");
    assert_eq!(
        persist::load(&moved.join("doc.json"), &format())
            .unwrap()
            .revision(),
        1,
        "the file already holds the refused commit"
    );
    fs::remove_dir_all(&moved).unwrap();
}
