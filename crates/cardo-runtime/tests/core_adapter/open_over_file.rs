//! `graph.open` over a file that already exists (wire v3 §8), and `graph.save`
//! of a graph that is not open.

use super::*;

/// A fresh kernel with a saved-graph format, and a directory for its files.
fn kernel() -> (RuntimeOwner, KernelClient, PathBuf) {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .canonicalize()
        .unwrap()
        .join(format!("open-over-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let adapter = CoreAdapter::<CoreRules>::new(
        || CoreRules,
        |_| Ok(Vec::<CoreEdit>::new()),
        Duration::from_secs(2),
    )
    .with_format(Format::new("over", 1));
    let owner = start_adapter(adapter, 8, 8);
    let client = owner.client(ClientRole::Tui);
    (owner, client, dir)
}

/// Saves an empty graph `g` at `path` and closes it.
fn saved(client: &KernelClient, path: &Path) {
    value(call(
        client,
        "document.open",
        json!({"document_id": "g", "durability": {"mode": "explicit_save", "path": path}}),
    ));
    value(call(client, "document.save", json!({"document_id": "g"})));
    value(call(client, "document.close", json!({"document_id": "g"})));
}

/// `open` refuses `file_exists`, opens nothing and leaves `path` as it was.
fn refuses(client: &KernelClient, open: Value, path: &Path) {
    let before = std::fs::read(path).unwrap();
    let CommandOutcome::Refused { failure } = call(client, "document.open", open.clone()) else {
        panic!("opened over an existing file: {open}");
    };
    assert_eq!(failure.code, "file_exists", "{failure:?}");
    let violation = &failure.details["violations"][0];
    assert_eq!(violation["path"], "durability.path");
    let fix = violation["fix"].as_str().unwrap();
    assert!(
        fix.contains("source") && fix.contains("another path"),
        "{fix}"
    );
    for word in ["delete", "remove", "overwrite"] {
        assert!(
            !fix.contains(word) && !failure.message.contains(word),
            "{failure:?}"
        );
    }
    assert_eq!(std::fs::read(path).unwrap(), before);
    assert!(client.snapshot().unwrap().graphs.is_empty());
}

#[test]
fn per_commit_without_source_refuses_an_existing_file() {
    let (_owner, client, dir) = kernel();
    let path = dir.join("g.json");
    saved(&client, &path);
    refuses(
        &client,
        json!({"document_id": "g", "durability": {"mode": "per_commit", "path": path}}),
        &path,
    );
}

#[test]
fn explicit_save_without_source_refuses_an_existing_file() {
    let (_owner, client, dir) = kernel();
    let path = dir.join("g.json");
    saved(&client, &path);
    refuses(
        &client,
        json!({"document_id": "g", "durability": {"mode": "explicit_save", "path": path}}),
        &path,
    );
}

#[test]
fn initial_content_refuses_an_existing_file() {
    let (_owner, client, dir) = kernel();
    let path = dir.join("g.json");
    saved(&client, &path);
    let initial: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    refuses(
        &client,
        json!({"document_id": "g", "initial": initial,
               "durability": {"mode": "per_commit", "path": path}}),
        &path,
    );
}

#[test]
fn another_source_refuses_an_existing_file() {
    let (_owner, client, dir) = kernel();
    let (path, other) = (dir.join("g.json"), dir.join("other.json"));
    saved(&client, &path);
    saved(&client, &other);
    refuses(
        &client,
        json!({"document_id": "g", "source": other,
               "durability": {"mode": "per_commit", "path": path}}),
        &path,
    );
}

/// `source` names the file at `path` however it is spelled.
#[test]
fn the_same_file_by_another_spelling_opens() {
    let (_owner, client, dir) = kernel();
    let path = dir.join("g.json");
    saved(&client, &path);
    let cwd = std::env::current_dir().unwrap().canonicalize().unwrap();
    let mut relative = PathBuf::new();
    for _ in cwd.components().skip(1) {
        relative.push("..");
    }
    #[cfg(unix)]
    relative.push(path.strip_prefix("/").unwrap());
    let mut spellings = vec![path.clone(), dir.join(".").join("g.json")];
    #[cfg(unix)]
    {
        assert!(relative.is_relative() && relative.is_file());
        spellings.push(relative);
        let linked_file = dir.join("linked.json");
        std::os::unix::fs::symlink(&path, &linked_file).unwrap();
        let linked_dir = dir.with_extension("alias");
        std::os::unix::fs::symlink(&dir, &linked_dir).unwrap();
        spellings.extend([linked_file, linked_dir.join("g.json")]);
    }
    for mode in ["per_commit", "explicit_save"] {
        for source in &spellings {
            for (source, at) in [(source, &path), (&path, source)] {
                value(call(
                    &client,
                    "document.open",
                    json!({"document_id": "g", "source": source,
                           "durability": {"mode": mode, "path": at}}),
                ));
                value(call(&client, "document.close", json!({"document_id": "g"})));
            }
        }
    }
}

/// A replacement keeps the file its graph already has, and may not take
/// another one that exists.
#[test]
fn a_replacement_keeps_its_own_file_only() {
    let (_owner, client, dir) = kernel();
    let (path, other) = (dir.join("g.json"), dir.join("other.json"));
    saved(&client, &path);
    saved(&client, &other);
    let initial: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let mut fence = value(call(
        &client,
        "document.open",
        json!({"document_id": "g", "source": path,
               "durability": {"mode": "per_commit", "path": path}}),
    ));
    let replace = |fence: &Value, at: &Path| {
        json!({"document_id": "g", "initial": initial,
               "durability": {"mode": "per_commit", "path": at},
               "replace": {"session": fence["session"], "revision": fence["revision"]}})
    };
    fence = value(call(&client, "document.open", replace(&fence, &path)));
    assert_eq!(
        refusal_code(call(&client, "document.open", replace(&fence, &other))),
        "file_exists"
    );
    let kept = client.snapshot().unwrap();
    assert_eq!(json!(kept.graphs["g"].session_token), fence["session"]);
}

/// A save of a graph that is not open answers as close and inspect do, with a
/// fence or without one.
#[test]
fn save_of_a_graph_that_is_not_open_is_unknown() {
    let (_owner, client, _dir) = kernel();
    assert_eq!(
        refusal_code(call(&client, "document.save", json!({"document_id": "g"}))),
        "document_unknown"
    );
}
