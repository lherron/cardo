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

pub use cardo_client::Fence;

pub trait FenceToken {
    fn encode(&self) -> String;
    fn decode(token: &str) -> Result<Fence, Fail>;
}

pub fn for_reply(
    s: &cardo_client::cli::Session,
    owner: Option<&str>,
    wire: &Value,
) -> Option<String> {
    Fence::whole(&s.addr.mount, owner, wire).map(|fence| fence.encode())
}

impl FenceToken for Fence {
    fn encode(&self) -> String {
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

    fn decode(token: &str) -> Result<Fence, Fail> {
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
