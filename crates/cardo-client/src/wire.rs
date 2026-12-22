//! A protocol 3 connection: JSON Lines on a Unix socket
//! (`docs/cardo-wire-v3.md` §1). One request per line, the owner named on
//! the request itself (§2), and a reader that keeps a partial line across a
//! read timeout so streams can wait on a deadline.

use cardo_runtime::local::LocalStream;
use serde_json::{Map, Value, json};
use std::io::{self, BufRead, BufReader, Write};
use std::path::Path;
use std::time::{Duration, Instant};

/// One connection to a kernel's socket.
pub struct Conn {
    stream: LocalStream,
    reader: BufReader<LocalStream>,
    pending: Vec<u8>,
    next_id: u64,
    wait: Duration,
}

/// How long a request waits for its reply unless its operation declares a
/// hold: a kernel that keeps the socket open and never answers ends the
/// call here, never stalls it.
pub const DEFAULT_WAIT: Duration = Duration::from_secs(60);

/// Added to a held operation's declared `timeout`, so the kernel's own
/// `call_timeout` answer arrives before the CLI gives up.
pub const HOLD_GRACE: Duration = Duration::from_secs(10);

/// The wait a declaration asks for: its `timeout` plus the grace when it
/// declares `holds: true`, else `None` (the default applies).
pub fn hold_wait(declaration: &Value) -> Option<Duration> {
    if declaration["holds"] != json!(true) {
        return None;
    }
    let seconds = declaration["timeout"]
        .as_f64()
        .filter(|s| s.is_finite() && *s > 0.0)?;
    Some(Duration::from_secs_f64(seconds) + HOLD_GRACE)
}

/// A request that did not come back.
pub enum Lost {
    /// Nothing reached the kernel.
    NotSent(io::Error),
    /// The request was written and its reply never arrived.
    Unanswered(io::Error),
}

/// What one successful reply carries.
#[derive(Debug)]
pub struct Reply {
    /// The operation's result.
    pub result: Value,
    /// The receipt of the commit, when the call made one.
    pub receipt: Option<Value>,
    /// The fence the reply carries beside its result, if any.
    pub fence: Option<Value>,
}

impl Conn {
    /// Connects to the kernel listening on `socket`.
    pub fn open(socket: &Path) -> io::Result<Conn> {
        let stream = LocalStream::connect(socket)?;
        let reader = BufReader::new(stream.try_clone()?);
        Ok(Conn {
            stream,
            reader,
            pending: Vec::new(),
            next_id: 1,
            wait: DEFAULT_WAIT,
        })
    }

    /// Writes one request, keeping the transport fence outside the input.
    fn send_target(
        &mut self,
        op: &str,
        args: Value,
        owner: Option<&str>,
        target: Option<Value>,
    ) -> io::Result<u64> {
        let id = self.next_id;
        self.next_id += 1;
        let mut request = Map::new();
        request.insert("id".into(), json!(id));
        request.insert("op".into(), json!(op));
        request.insert("args".into(), args);
        if let Some(target) = target {
            request.insert("target".into(), target);
        }
        request.insert(
            "client".into(),
            json!(concat!("cardo/", env!("CARGO_PKG_VERSION"))),
        );
        if let Some(caller) = caller() {
            request.insert("caller".into(), json!(caller));
        }
        if let Some(owner) = owner {
            request.insert("owner".into(), json!(owner));
        }
        let mut line = Value::Object(request).to_string();
        line.push('\n');
        self.stream.write_all(line.as_bytes())?;
        self.stream.flush()?;
        Ok(id)
    }

    /// The next line, waiting until `deadline` (forever when `None`).
    /// `Ok(None)` is the deadline; end of stream is an `UnexpectedEof` error.
    pub fn line(&mut self, deadline: Option<Instant>) -> io::Result<Option<Value>> {
        loop {
            if let Some(end) = self.pending.iter().position(|&b| b == b'\n') {
                let line: Vec<u8> = self.pending.drain(..=end).collect();
                let text = String::from_utf8_lossy(&line);
                if text.trim().is_empty() {
                    continue;
                }
                return serde_json::from_str(&text)
                    .map(Some)
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error));
            }
            let wait = match deadline {
                Some(deadline) => {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        return Ok(None);
                    }
                    Some(left.max(Duration::from_millis(1)))
                }
                None => None,
            };
            // On the reader's own handle: on Windows a cloned socket does not
            // share the original's receive timeout.
            self.reader.get_ref().set_read_timeout(wait)?;
            let before = self.pending.len();
            match self.reader.read_until(b'\n', &mut self.pending) {
                Ok(0) if self.pending.len() == before => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "the kernel closed the connection",
                    ));
                }
                Ok(_) => {}
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) => {}
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
    }

    /// How long the next requests wait for their replies.
    pub fn set_wait(&mut self, wait: Duration) {
        self.wait = wait;
    }

    /// How long a request waits for its reply.
    pub fn wait(&self) -> Duration {
        self.wait
    }

    /// One request and its reply line, whole. No reply within the
    /// connection's wait is `Lost::Unanswered` of kind `TimedOut`.
    pub fn call(&mut self, op: &str, args: Value, owner: Option<&str>) -> Result<Value, Lost> {
        self.call_target(op, args, owner, None)
    }

    /// [`call`](Self::call) with `target` as the request's fence.
    pub fn call_target(
        &mut self,
        op: &str,
        args: Value,
        owner: Option<&str>,
        target: Option<Value>,
    ) -> Result<Value, Lost> {
        let id = self
            .send_target(op, args, owner, target)
            .map_err(Lost::NotSent)?;
        let deadline = Instant::now() + self.wait;
        loop {
            match self.line(Some(deadline)) {
                Ok(Some(reply)) if reply["id"] == json!(id) => return Ok(reply),
                Ok(Some(_)) => continue,
                Ok(None) => {
                    return Err(Lost::Unanswered(io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!("no reply within {} s", self.wait.as_secs_f64()),
                    )));
                }
                Err(error) => return Err(Lost::Unanswered(error)),
            }
        }
    }
}

/// Who is calling, for the kernel's `rpc.request` lines, resolved in the
/// wire's order (`docs/cardo-wire-v3.md` §1). An unknown caller is left off.
/// It never changes what the kernel does.
fn caller() -> Option<String> {
    Some(cardo_runtime::resolve_caller()).filter(|caller| caller != "unknown")
}

/// A reply line as a [`Reply`], or its error object.
pub fn split(reply: Value) -> Result<Reply, Value> {
    if reply["ok"] == json!(true) {
        let receipt = reply.get("receipt").cloned();
        Ok(Reply {
            result: reply.get("result").cloned().unwrap_or(Value::Null),
            receipt,
            fence: reply.get("fence").cloned(),
        })
    } else {
        Err(reply.get("error").cloned().unwrap_or_else(
            || json!({"code": "malformed_reply", "message": reply.to_string(), "details": {}}),
        ))
    }
}
