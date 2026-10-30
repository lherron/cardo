//! A wire connection costs the serving process one descriptor and gives it
//! back when the connection ends, with no further accept (T-12170). Counts
//! the descriptors of a real `cardo-proof serve` child, single-owner and
//! routed, across every way a connection is held or let go.

use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// Connections of each kind.
const N: usize = 8;
/// Slack over one descriptor per connection.
const K: usize = 2;

struct Server {
    child: Child,
    dir: PathBuf,
    socket: PathBuf,
}

impl Server {
    fn start(routed: bool) -> Server {
        // Under /tmp: the socket path stays inside AF_UNIX's 104 bytes.
        let dir = PathBuf::from(format!("/tmp/cardo-fds.{}.{}", std::process::id(), routed));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("scratch dir");
        let socket = dir.join("host.sock");
        let mut args = vec!["serve", "--socket", socket.to_str().unwrap()];
        if routed {
            args.push("--routed");
        }
        let mut child = Command::new(env!("CARGO_BIN_EXE_cardo-proof"))
            .args(&args)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn cardo-proof serve");
        let mut ready = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut ready)
            .expect("ready line");
        assert!(ready.contains("serving"), "{ready}");
        Server { child, dir, socket }
    }

    fn connect(&self) -> Conn {
        let stream = UnixStream::connect(&self.socket).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        Conn(BufReader::new(stream))
    }

    /// The child's open descriptors.
    fn fds(&self) -> usize {
        let pid = self.child.id();
        if let Ok(entries) = std::fs::read_dir(format!("/proc/{pid}/fd")) {
            return entries.count();
        }
        let out = Command::new("lsof")
            .args([
                "-nP",
                "-a",
                "-p",
                &pid.to_string(),
                "-d",
                "0-65535",
                "-F",
                "f",
            ])
            .output()
            .expect("lsof");
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter(|line| line.starts_with('f'))
            .count()
    }

    /// The descriptor count once it settles at or below `ceiling`, or the
    /// last reading after five seconds. Only counts: never connects.
    fn settle(&self, ceiling: usize) -> usize {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let count = self.fds();
            if count <= ceiling || Instant::now() > deadline {
                return count;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

struct Conn(BufReader<UnixStream>);

impl Conn {
    fn ask(&mut self, op: &str, args: Value) -> Value {
        let line = json!({"id": op, "op": op, "args": args});
        writeln!(self.0.get_mut(), "{line}").expect("write request");
        let mut answer = String::new();
        self.0.read_line(&mut answer).expect("read answer");
        serde_json::from_str(&answer).unwrap_or_else(|_| panic!("{op}: {answer:?}"))
    }

    fn ok(&mut self, op: &str, args: Value) -> Value {
        let answer = self.ask(op, args);
        assert_eq!(answer["ok"], true, "{op}: {answer}");
        answer
    }

    /// Reads until the server closes this connection.
    fn eof(&mut self) {
        let mut rest = Vec::new();
        let _ = std::io::Read::read_to_end(&mut self.0, &mut rest);
    }
}

/// Holds `N` connections set up by `open`, then closes them: the server
/// holds at most one descriptor each, and is back at `baseline` without any
/// other connection being accepted.
fn measure(server: &Server, baseline: usize, kind: &str, open: impl Fn(&mut Conn)) {
    let held: Vec<Conn> = (0..N)
        .map(|_| {
            let mut conn = server.connect();
            open(&mut conn);
            conn
        })
        .collect();
    let holding = server.settle(baseline + N + K);
    assert!(
        holding <= baseline + N + K,
        "{kind}: {N} connections hold {} descriptors (baseline {baseline})",
        holding - baseline
    );
    drop(held);
    let after = server.settle(baseline);
    eprintln!("{kind}: baseline {baseline}, {N} held {holding}, closed {after}");
    assert!(
        after <= baseline,
        "{kind}: {} descriptors left after {N} connections closed (baseline {baseline})",
        after - baseline
    );
}

fn baseline(server: &Server) -> usize {
    // One finished connection first: nothing it held may linger.
    server.connect().ok("resync", json!({}));
    std::thread::sleep(Duration::from_millis(200));
    server.fds()
}

fn kinds(server: &Server, base: usize, document: &str) {
    measure(server, base, "plain", |c| {
        c.ok("resync", json!({}));
    });
    measure(server, base, "events.subscribe", |c| {
        c.ok("events.subscribe", json!({}));
    });
    measure(server, base, "query.subscribe", |c| {
        c.ok("query.subscribe", json!({"document_id": document}));
    });
}

fn open_document(server: &Server, document: &str) {
    server.connect().ok(
        "document.open",
        json!({"document_id": document, "durability": {"mode": "none"}, "rebuildable": true}),
    );
}

#[test]
fn single_owner_connection_costs_one_descriptor() {
    let server = Server::start(false);
    open_document(&server, "fds");
    let base = baseline(&server);
    kinds(&server, base, "fds");
}

#[test]
fn routed_connection_costs_one_descriptor() {
    let server = Server::start(true);
    open_document(&server, "fds");
    let base = baseline(&server);
    kinds(&server, base, "fds");
    measure(&server, base, "owner.select", |c| {
        c.ok("owner.select", json!({"name": "b"}));
        c.ok("resync", json!({}));
    });
    // Subscribed, then rebound by a selection, then subscribed again.
    measure(&server, base, "rebind", |c| {
        c.ok("events.subscribe", json!({}));
        let line = json!({"id": "select", "op": "owner.select", "args": {"name": "a"}});
        writeln!(c.0.get_mut(), "{line}").expect("write select");
        let mut closed = false;
        for _ in 0..64 {
            let mut next = String::new();
            c.0.read_line(&mut next).expect("read rebind");
            let next: Value = serde_json::from_str(&next).expect("rebind line");
            if next["event"]["kind"] == "closed" {
                closed = true;
            } else if next["id"] == "select" {
                assert!(closed, "rebind reply before closed: {next}");
                assert_eq!(next["ok"], true, "{next}");
                break;
            }
        }
        c.ok("events.subscribe", json!({}));
    });
    // A detach before any owner returns early from the connection; the
    // client still holds its end, and the server must hold nothing.
    let held: Vec<Conn> = (0..N)
        .map(|_| {
            let mut conn = server.connect();
            assert_eq!(
                conn.ask("session.shutdown", json!({}))["result"]["detached"],
                true
            );
            conn.eof();
            conn
        })
        .collect();
    let after = server.settle(base);
    eprintln!("detach: baseline {base}, {N} detached and still held by clients {after}");
    assert!(
        after <= base,
        "detach: {} descriptors held for {N} detached connections (baseline {base})",
        after - base
    );
    drop(held);
}
