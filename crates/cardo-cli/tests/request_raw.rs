//! The relay surface (T-14122, for ACP's phone plugin relay, T-14120):
//! `cardo <m> request JSON` sends one whole wire request and prints the
//! reply line as the kernel sent it; `watch --args … --raw` prints the
//! subscribe reply and stream lines as sent; and a kernel that holds the
//! socket open and never answers ends a request on its wait (exit 3 for a
//! read, 7 for a write), never stalls it. The kernel is a fake in this
//! test process, answering each request through `answer`.
use cardo_app::record::{lock_path, record_path};
use serde_json::{Value, json};
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// What the fake sends for one request: reply lines, possibly none.
type Answer = fn(&Value) -> Vec<Value>;

fn fake_kernel(name: &str, answer: Answer) -> (PathBuf, File, mpsc::Receiver<Value>) {
    let root = std::env::temp_dir().join(format!("cr-{name}-{}", std::process::id()));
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
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { return };
            let seen = seen.clone();
            std::thread::spawn(move || {
                let mut writer = stream.try_clone().unwrap();
                for line in BufReader::new(stream).lines() {
                    let Ok(line) = line else { return };
                    let Ok(request) = serde_json::from_str::<Value>(&line) else {
                        continue;
                    };
                    let _ = seen.send(request.clone());
                    for reply in answer(&request) {
                        let _ = writeln!(writer, "{reply}");
                    }
                }
            });
        }
    });
    (root, lock, requests)
}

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

/// The requests the kernel received for `op`.
fn sent(requests: &mpsc::Receiver<Value>, op: &str) -> Vec<Value> {
    requests.try_iter().filter(|r| r["op"] == op).collect()
}

fn discover(request: &Value, effect: &str) -> Vec<Value> {
    vec![
        json!({"id": request["id"], "ok": true, "result": {"operation": {
        "name": request["args"]["operation"], "effect": effect, "holds": false}}}),
    ]
}

#[test]
fn request_sends_the_wire_request_as_given_and_prints_the_reply_as_sent() {
    fn answer(request: &Value) -> Vec<Value> {
        match request["op"].as_str() {
            Some("registry.discover") => discover(request, "write"),
            _ => vec![json!({"id": request["id"], "ok": false, "error": {
                "code": "fence_stale", "message": "moved", "details": {"fence": {
                    "graph": "hunt", "session": "s-1", "revision": 4}}}})],
        }
    }
    let (root, _lock, requests) = fake_kernel("as-sent", answer);
    let target = json!({"node": "j1", "graph": "hunt", "session": "s-1", "revision": 3});
    let request = json!({"op": "hunt.pipeline", "args": {"id": "j1"}, "target": target});
    let (code, lines, stderr) = cardo(&root, &["probe@o", "request", &request.to_string()]);
    let sent = sent(&requests, "hunt.pipeline");
    assert_eq!(sent.len(), 1, "{stderr}");
    assert_eq!(sent[0]["args"], json!({"id": "j1"}));
    assert_eq!(
        sent[0]["target"], target,
        "the fence object reaches the kernel as given"
    );
    assert_eq!(sent[0]["owner"], "o");
    assert_eq!(code, 0, "a reply arrived, ok false included: {stderr}");
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert_eq!(lines[0]["ok"], false);
    assert_eq!(
        lines[0]["error"]["details"]["fence"]["revision"], 4,
        "{lines:?}"
    );
}

#[test]
fn a_kernel_that_never_answers_ends_a_read_on_its_wait_with_exit_3() {
    fn answer(request: &Value) -> Vec<Value> {
        match request["op"].as_str() {
            Some("registry.discover") => discover(request, "read"),
            _ => vec![],
        }
    }
    let (root, _lock, _requests) = fake_kernel("silent-read", answer);
    let started = Instant::now();
    let (code, _, stderr) = cardo(
        &root,
        &[
            "probe@o",
            "request",
            r#"{"op":"graph.query","args":{"graph":"hunt"}}"#,
            "--timeout",
            "1",
        ],
    );
    assert_eq!(code, 3, "{stderr}");
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );
}

#[test]
fn a_kernel_that_never_answers_a_write_is_outcome_unknown_exit_7() {
    fn answer(request: &Value) -> Vec<Value> {
        match request["op"].as_str() {
            Some("registry.discover") => discover(request, "write"),
            _ => vec![],
        }
    }
    let (root, _lock, _requests) = fake_kernel("silent-write", answer);
    let (code, _, stderr) = cardo(
        &root,
        &[
            "probe@o",
            "request",
            r#"{"op":"hunt.pipeline","args":{}}"#,
            "--timeout",
            "1",
        ],
    );
    assert_eq!(code, 7, "{stderr}");
}

#[test]
fn raw_watch_prints_the_subscribe_reply_and_stream_lines_as_sent() {
    fn answer(request: &Value) -> Vec<Value> {
        let fence = json!({"graph": "hunt", "session": "s-1", "revision": 0});
        vec![
            json!({"id": request["id"], "ok": true, "result": {"rows": [], "cursor": 7, "fence": fence}}),
            json!({"diff": {"cursor": 8, "upsert": [], "remove": [], "fence": fence}}),
        ]
    }
    let (root, _lock, _requests) = fake_kernel("raw", answer);
    let (code, lines, stderr) = cardo(
        &root,
        &[
            "probe@o",
            "watch",
            "--args",
            r#"{"graph":"hunt","type":"job"}"#,
            "--raw",
            "--for",
            "1",
        ],
    );
    assert_eq!(code, 3, "{stderr}");
    assert_eq!(lines[0]["ok"], true, "{lines:?}");
    assert_eq!(
        lines[0]["result"]["fence"]["session"], "s-1",
        "fence objects as sent: {lines:?}"
    );
    assert_eq!(lines[1]["diff"]["fence"]["revision"], 0, "{lines:?}");
    assert_eq!(lines.last().unwrap()["end"]["cursor"], 8, "{lines:?}");
}
