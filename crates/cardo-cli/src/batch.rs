//! `cardo <m>[/<graph>] batch FILE|- --fence TOKEN`: one `graph.batch`
//! (`docs/cardo-lattice-v1.md` §5.7, `docs/cardo-wire-v3.md` §7.1) from a file of calls,
//! one JSON object `{op, args}` per line, so a batch needs no Python.
//!
//! Blank lines and lines starting with `#` are skipped. A line that is not
//! a call is a usage error naming its line, and nothing is sent. The batch
//! commits as one revision, one receipt and one undo step, or not at all;
//! a committed batch prints `{result: {results}, receipt, fence}` like any
//! write, and a refusal names the call under `details.call`.

use crate::args::Words;
use crate::out::{self, Fail};
use crate::token::{Fence, FenceToken};
use cardo_client::cli::Session;
use serde_json::{Value, json};
use std::io::Read;

/// Reads the calls: one `{op, args?}` object per line.
fn calls(path: &str) -> Result<Vec<Value>, Fail> {
    let text = if path == "-" {
        let mut text = String::new();
        std::io::stdin()
            .read_to_string(&mut text)
            .map_err(|error| Fail::bad(path, format!("batch: reading stdin: {error}")))?;
        text
    } else {
        std::fs::read_to_string(path)
            .map_err(|error| Fail::bad(path, format!("batch: reading {path}: {error}")))?
    };
    let mut calls = Vec::new();
    for (number, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let call: Value = serde_json::from_str(line).map_err(|error| {
            Fail::bad(
                path,
                format!("batch: line {} is not JSON: {error}", number + 1),
            )
        })?;
        let shaped = call.as_object().is_some_and(|map| {
            map.get("op").is_some_and(Value::is_string)
                && map.keys().all(|key| key == "op" || key == "args")
        });
        if !shaped {
            return Err(Fail::bad(
                path,
                format!(
                    "batch: line {} is not a call; a call is {{\"op\": NAME, \"args\": {{…}}}}",
                    number + 1
                ),
            ));
        }
        calls.push(call);
    }
    if calls.is_empty() {
        return Err(Fail::bad(path, format!("batch: {path} holds no calls")));
    }
    Ok(calls)
}

pub fn run(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("batch", words, &["--fence"], &["--dry-run"])?;
    let [file] = words.exactly("batch", &["FILE"])?.try_into().expect("one");
    let calls = calls(&file)?;
    if !s.envelope_fence() {
        let owner = s.owner()?;
        let catalog = s
            .read("registry.discover", json!({}), owner.as_deref())?
            .result;
        for call in &calls {
            if let Some(declaration) = catalog["operations"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|entry| entry["name"] == call["op"])
            {
                s.check_target_input(declaration)?;
            }
        }
    }
    let fence = words.one("--fence")?.map(Fence::decode).transpose()?;
    if let Some(fence) = &fence
        && fence.mount != s.addr.mount
    {
        fence.check(&s.addr.mount, None, &fence.graph)?;
    }
    let owner = s.owner()?;
    let graph = match (&s.addr.graph, &fence) {
        (Some(graph), _) => graph.clone(),
        (None, Some(fence)) => fence.graph.clone(),
        (None, None) => s.graph()?,
    };
    let mut args = json!({"graph": graph, "calls": calls});
    let mut target = None;
    if let Some(fence) = &fence {
        fence.check(&s.addr.mount, owner.as_deref(), &graph)?;
        if s.envelope_fence() {
            target = Some(fence.target());
        } else {
            args["target"] = fence.target();
        }
    }
    if words.has("--dry-run") {
        args["dry_run"] = json!(true);
    }
    let seconds = s
        .read("registry.discover", json!({}), owner.as_deref())?
        .result["batch_seconds_max"]
        .as_f64()
        .unwrap_or(0.0);
    let wait = std::time::Duration::from_secs_f64(seconds.max(0.0)) + crate::wire::HOLD_GRACE;
    s.conn.set_wait(wait.max(crate::wire::DEFAULT_WAIT));
    let reply = s
        .call_target("graph.batch", args, owner.as_deref(), true, target)
        .map_err(|error| crate::call::fence_fix(s, error.into()))?;
    let mut answer = json!({"result": reply.result});
    if let Some(receipt) = &reply.receipt {
        answer["receipt"] = receipt.clone();
        if let Some(fence) = Fence::after(&s.addr.mount, owner.as_deref(), receipt) {
            answer["fence"] = json!(fence.encode());
        }
    }
    out::print(&answer);
    Ok(())
}
