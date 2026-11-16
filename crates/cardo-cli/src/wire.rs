//! A protocol 3 connection: JSON Lines on a Unix socket
//! (`docs/cardo-wire-v3.md` §1). One request per line, the owner named on
//! the request itself (§2), and a reader that keeps a partial line across a
//! read timeout so streams can wait on a deadline.

use serde_json::{Map, Value, json};
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::{Duration, Instant};

pub struct Conn {
    stream: UnixStream,
    reader: BufReader<UnixStream>,
    pending: Vec<u8>,
    next_id: u64,
}

/// A request that did not come back.
pub enum Lost {
    /// Nothing reached the kernel.
    NotSent(io::Error),
    /// The request was written and its reply never arrived.
    Unanswered(io::Error),
}

/// What one reply carries.
pub struct Reply {
    pub result: Value,
    pub receipt: Option<Value>,
    pub fence: Option<Value>,
}

impl Conn {
    pub fn open(socket: &Path) -> io::Result<Conn> {
        let stream = UnixStream::connect(socket)?;
        let reader = BufReader::new(stream.try_clone()?);
        Ok(Conn {
            stream,
            reader,
            pending: Vec::new(),
            next_id: 1,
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
            self.stream.set_read_timeout(wait)?;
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

    /// One request and its reply line, whole.
    pub fn call(&mut self, op: &str, args: Value, owner: Option<&str>) -> Result<Value, Lost> {
        self.call_target(op, args, owner, None)
    }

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
        loop {
            match self.line(None) {
                Ok(Some(reply)) if reply["id"] == json!(id) => return Ok(reply),
                Ok(_) => continue,
                Err(error) => return Err(Lost::Unanswered(error)),
            }
        }
    }
}

/// Who is calling, for the kernel's `rpc.request` lines: the caller the
/// environment names (`PRAESIDIUM_CALLER`, then `ASP_HANDLE`), when it is
/// a valid caller (`docs/cardo-wire-v3.md` §1). It never changes what the
/// kernel does.
fn caller() -> Option<String> {
    ["PRAESIDIUM_CALLER", "ASP_HANDLE"]
        .iter()
        .filter_map(|name| std::env::var(name).ok())
        .find(|caller| {
            (1..=128).contains(&caller.len())
                && caller
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "._:@/+-".contains(c))
        })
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
