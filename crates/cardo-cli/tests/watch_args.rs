//! `cardo <m> watch --args JSON --for S` sends the caller's
//! `query.subscribe` arguments as given, filling `graph` from the address
//! only when they name none (T-14122, for ACP's phone plugin relay). The
//! kernel is a fake in this test process: a live registry record, the
//! socket's single-instance lock, and a listener that records the one
//! request it is sent and answers it with a snapshot.
use cardo_app::record::{lock_path, record_path};
use serde_json::{Value, json};
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::mpsc;

/// A root with one live mount `probe` served by a fake kernel. Returns the
/// root, the lock that keeps the record live, and the requests it receives.
fn fake_kernel(name: &str) -> (PathBuf, File, mpsc::Receiver<Value>) {
    let root = std::env::temp_dir().join(format!("cw-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let socket = root.join("k.sock");
    std::fs::create_dir_all(&root).unwrap();
    let lock = File::create(lock_path(&socket)).unwrap();
    lock.try_lock().unwrap();
    let record = record_path(&root, "probe");
    std::fs::create_dir_all(record.parent().unwrap()).unwrap();
    std::fs::write(
        &record,
        json!({"name": "probe", "socket": socket, "pid": std::process::id(),
               "protocol": {"major": 3, "minor": 7}, "state": "serving"})
        .to_string(),
    )
    .unwrap();
    let listener = UnixListener::bind(&socket).unwrap();
    let (seen, requests) = mpsc::channel();
    // One thread per connection: the CLI's session holds its own
    // connection open while `watch` subscribes on another.
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let seen = seen.clone();
            std::thread::spawn(move || {
                let mut line = String::new();
                let _ = BufReader::new(stream.try_clone().unwrap()).read_line(&mut line);
                let Ok(request) = serde_json::from_str::<Value>(&line) else {
                    return;
                };
                let graph = request["args"]["graph"].clone();
                let reply = json!({"id": request["id"], "ok": true, "result": {
                    "rows": [], "cursor": 7,
                    "fence": {"graph": graph, "session": "s-1", "revision": 0}}});
                let _ = seen.send(request);
                let _ = writeln!(stream, "{reply}");
                // Hold the stream open until the client's --for bound ends it.
                let _ = BufReader::new(stream).read_line(&mut String::new());
            });
        }
    });
    (root, lock, requests)
}

/// The one request the fake kernel received, or null when none came.
fn received(requests: &mpsc::Receiver<Value>) -> Value {
    requests
        .recv_timeout(std::time::Duration::from_secs(2))
        .unwrap_or(Value::Null)
}

/// Exit code and stdout lines of one `cardo` run.
fn cardo(root: &Path, args: &[&str]) -> (i32, Vec<Value>, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_cardo"))
        .arg("--root")
        .arg(root)
        .args(args)
        .output()
        .unwrap();
    let lines = String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    (
        out.status.code().unwrap_or(-1),
        lines,
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn watch_args_are_sent_untouched_and_stream_the_snapshot() {
    let (root, _lock, requests) = fake_kernel("as-is");
    let args = json!({"graph": "hunt", "type": "job", "where": {"status": "open"},
                      "fields": ["title"], "future_member": {"x": 1}});
    let (code, lines, stderr) = cardo(
        &root,
        &[
            "probe@o",
            "watch",
            "--args",
            &args.to_string(),
            "--for",
            "1",
        ],
    );
    let request = received(&requests);
    assert_eq!(
        request["args"], args,
        "the page's args must reach the kernel as given: {stderr}"
    );
    assert_eq!(request["op"], "query.subscribe");
    assert_eq!(request["owner"], "o");
    assert_eq!(
        code, 3,
        "the --for bound ends a watch with exit 3: {stderr}"
    );
    assert_eq!(lines[0]["snapshot"]["cursor"], 7, "{lines:?}");
    assert_eq!(lines.last().unwrap()["end"]["cursor"], 7, "{lines:?}");
}

#[test]
fn watch_args_without_a_graph_take_the_addressed_one() {
    let (root, _lock, requests) = fake_kernel("graph");
    let (_, _, stderr) = cardo(
        &root,
        &[
            "probe@o/hunt",
            "watch",
            "--args",
            r#"{"type":"job"}"#,
            "--for",
            "1",
        ],
    );
    let request = received(&requests);
    assert_eq!(
        request["args"],
        json!({"graph": "hunt", "type": "job"}),
        "{stderr}"
    );
}

#[test]
fn watch_args_with_a_type_is_a_usage_error() {
    let (root, _lock, _requests) = fake_kernel("usage");
    let (code, _, stderr) = cardo(
        &root,
        &[
            "probe@o",
            "watch",
            "job",
            "--args",
            r#"{"graph":"hunt"}"#,
            "--for",
            "1",
        ],
    );
    assert_eq!(code, 2, "{stderr}");
}
