//! Fence tokens and stream cursors as one shell word each (design
//! `cardo-lattice-v1.md` §5.1, §5.4).
//!
//! A fence token carries the mount, the owner, the graph, the session and
//! either the revision or the node reads. A write checks it against the
//! command's own mount, owner and graph and refuses `fence_mismatch` before
//! anything is sent. A cursor token carries the mount, owner, source,
//! incarnation and sequence a `follow` ended at.
//!
//! The form is a prefix (`f1.` for a fence, `c1.` for a cursor) and the
//! base64url of compact JSON. It is opaque to the kernel: only the CLI reads it.

use crate::out::{Fail, refusal, refused};
use serde_json::{Value, json};

#[derive(Clone, Debug, PartialEq)]
pub struct Fence {
    pub mount: String,
    pub owner: Option<String>,
    pub graph: String,
    pub session: String,
    /// A whole-graph fence's revision.
    pub revision: Option<u64>,
    /// A node-scoped fence's reads, `[{kind: node, id, revision} | {kind: absent, id}]`.
    pub reads: Option<Vec<Value>>,
}

impl Fence {
    /// The whole-graph fence a wire `{graph, session, revision}` names.
    pub fn whole(mount: &str, owner: Option<&str>, wire: &Value) -> Option<Fence> {
        Some(Fence {
            mount: mount.into(),
            owner: owner.map(str::to_string),
            graph: wire["graph"].as_str()?.into(),
            session: wire["session"].as_str()?.into(),
            revision: Some(wire["revision"].as_u64()?),
            reads: None,
        })
    }

    /// The whole-graph fence after a commit, from its receipt.
    pub fn after(mount: &str, owner: Option<&str>, receipt: &Value) -> Option<Fence> {
        Fence::whole(
            mount,
            owner,
            &json!({"graph": receipt["graph"], "session": receipt["session"],
                "revision": receipt["revision_after"]}),
        )
    }

    pub fn encode(&self) -> String {
        let mut body =
            json!({"m": self.mount, "o": self.owner, "g": self.graph, "s": self.session});
        if let Some(revision) = self.revision {
            body["r"] = json!(revision);
        }
        if let Some(reads) = &self.reads {
            body["reads"] = json!(reads);
        }
        format!("f1.{}", base64url(body.to_string().as_bytes()))
    }

    pub fn decode(token: &str) -> Result<Fence, Fail> {
        let bad = || {
            refused(
                "fence_invalid",
                "--fence",
                &format!("{token:?} is not a fence token"),
                "pass the `fence` a read printed (query, get, or a write's answer), unchanged",
            )
        };
        let body = token
            .strip_prefix("f1.")
            .and_then(unbase64url)
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .ok_or_else(bad)?;
        let fence = Fence {
            mount: body["m"].as_str().ok_or_else(bad)?.into(),
            owner: body["o"].as_str().map(str::to_string),
            graph: body["g"].as_str().ok_or_else(bad)?.into(),
            session: body["s"].as_str().ok_or_else(bad)?.into(),
            revision: body["r"].as_u64(),
            reads: body["reads"].as_array().cloned(),
        };
        if fence.revision.is_none() == fence.reads.is_none() {
            return Err(bad());
        }
        Ok(fence)
    }

    /// The wire's `args.target`.
    pub fn target(&self) -> Value {
        match (&self.revision, &self.reads) {
            (Some(revision), _) => json!({"fence": {"kind": "whole_graph", "graph": self.graph,
                "session": self.session, "revision": revision}}),
            (None, reads) => json!({"fence": {"kind": "node_scoped", "graph": self.graph,
                "session": self.session, "reads": reads}}),
        }
    }

    /// Refuses a token read from another mount, owner or graph than the
    /// command addresses (§5.4). `owner` is the owner the command resolved,
    /// `None` when it names none and the kernel picks no default.
    pub fn check(&self, mount: &str, owner: Option<&str>, graph: &str) -> Result<(), Fail> {
        let mismatch = |what: &str, token: &str, command: &str| {
            let message = format!(
                "the fence was read from {what} {token:?} and this command addresses {what} {command:?}"
            );
            Err(Fail::Refused(json!({
                "code": "fence_mismatch",
                "message": message,
                "details": {"fence": {"mount": self.mount, "owner": self.owner, "graph": self.graph},
                    "violations": [{"path": "--fence", "rule": "fence_mismatch", "message": message,
                        "fix": format!("read {what} {command} again and pass that read's fence")}]},
            })))
        };
        if self.mount != mount {
            return mismatch("mount", &self.mount, mount);
        }
        if let (Some(token), Some(command)) = (&self.owner, owner)
            && token != command
        {
            return mismatch("owner", token, command);
        }
        if self.graph != graph {
            return mismatch("graph", &self.graph, graph);
        }
        Ok(())
    }
}

/// Where a `follow` stopped, to resume from.
#[derive(Clone, Debug, PartialEq)]
pub struct Cursor {
    pub mount: String,
    pub owner: Option<String>,
    pub source: String,
    pub incarnation: Value,
    pub seq: u64,
}

impl Cursor {
    pub fn encode(&self) -> String {
        let body = json!({"m": self.mount, "o": self.owner, "src": self.source,
            "i": self.incarnation, "c": self.seq});
        format!("c1.{}", base64url(body.to_string().as_bytes()))
    }

    pub fn decode(token: &str) -> Result<Cursor, Fail> {
        let bad = || {
            Fail::Refused(refusal(
                "cursor_invalid",
                "--after",
                &format!("{token:?} is not a cursor token"),
                "pass the `cursor` a follow ended with, unchanged, or `start`",
            ))
        };
        let body = token
            .strip_prefix("c1.")
            .and_then(unbase64url)
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .ok_or_else(bad)?;
        Ok(Cursor {
            mount: body["m"].as_str().ok_or_else(bad)?.into(),
            owner: body["o"].as_str().map(str::to_string),
            source: body["src"].as_str().ok_or_else(bad)?.into(),
            incarnation: body["i"].clone(),
            seq: body["c"].as_u64().ok_or_else(bad)?,
        })
    }
}

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

fn base64url(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, &b)| n | (b as u32) << (16 - 8 * i));
        for i in 0..chunk.len() + 1 {
            out.push(ALPHABET[(n >> (18 - 6 * i) & 63) as usize] as char);
        }
    }
    out
}

fn unbase64url(text: &str) -> Option<Vec<u8>> {
    let values: Vec<u32> = text
        .bytes()
        .map(|c| ALPHABET.iter().position(|&a| a == c).map(|p| p as u32))
        .collect::<Option<_>>()?;
    let mut out = Vec::with_capacity(values.len() * 3 / 4);
    for chunk in values.chunks(4) {
        if chunk.len() == 1 {
            return None;
        }
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, &v)| n | v << (18 - 6 * i));
        for i in 0..chunk.len() - 1 {
            out.push((n >> (16 - 8 * i)) as u8);
        }
    }
    Some(out)
}
