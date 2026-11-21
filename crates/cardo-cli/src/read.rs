//! Reads: `ls`, `describe`, `query`, `get`, `perf`, `status` (design
//! `cardo-lattice-v1.md` §5.2). Every read of a graph prints a `fence`
//! token for the writes that follow it.

use crate::address::Address;
use crate::args::{self, Words};
use crate::out::{self, Fail, refusal};
use crate::registry::{self, Entry};
use crate::session::Session;
use crate::token::Fence;
use crate::wire::{self, Conn};
use serde_json::{Map, Value, json};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

/// `cardo ls [--all]`: one row per owner of every live kernel (§5.4), so
/// every address an operator can use is on screen. `--all` adds the
/// records that are not live, with their state.
pub fn ls(root: &Path, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("ls", words, &[], &["--all"])?;
    words.exactly("ls", &[])?;
    let mut rows = Vec::new();
    for entry in registry::list(root) {
        if !entry.live {
            if words.has("--all") {
                rows.push(json!({"address": entry.mount, "mount": entry.mount,
                    "app": entry.raw["app"], "live": false, "state": entry.state,
                    "protocol": entry.protocol_text(), "pid": entry.pid}));
            }
            continue;
        }
        let base = json!({"mount": entry.mount, "app": entry.raw["app"], "live": true,
            "state": entry.state, "protocol": entry.protocol_text(), "pid": entry.pid,
            "uptime_s": uptime(&entry)});
        if let Err(Fail::Refused(error)) = entry.check_protocol() {
            let mut row = base;
            row["address"] = json!(entry.mount);
            row["error"] = error;
            rows.push(row);
            continue;
        }
        match owners(&entry) {
            Ok((owners, default)) => {
                for (owner, graphs) in owners {
                    let mut row = base.clone();
                    row["address"] = json!(format!("{}@{owner}", entry.mount));
                    row["owner"] = json!(owner);
                    row["default"] = json!(default.as_deref() == Some(owner.as_str()));
                    row["graphs"] = json!(graphs);
                    rows.push(row);
                }
            }
            Err(error) => {
                let mut row = base;
                row["address"] = json!(entry.mount);
                row["error"] = json!(error);
                rows.push(row);
            }
        }
    }
    out::print(&json!({"mounts": rows}));
    Ok(())
}

/// Each owner and the graphs it has open, and the kernel's default.
fn owners(entry: &Entry) -> Result<(Vec<(String, Vec<String>)>, Option<String>), String> {
    let mut conn = Conn::open(&entry.socket).map_err(|e| e.to_string())?;
    let mut ask = |op: &str, owner: Option<&str>| -> Result<Value, String> {
        let reply = conn.call(op, json!({}), owner).map_err(|lost| match lost {
            wire::Lost::NotSent(e) | wire::Lost::Unanswered(e) => e.to_string(),
        })?;
        wire::split(reply)
            .map(|reply| reply.result)
            .map_err(|error| error["code"].as_str().unwrap_or("refused").to_string())
    };
    let listed = ask("owner.list", None)?;
    let default = listed["default"].as_str().map(str::to_string);
    let mut owners = Vec::new();
    for name in listed["owners"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|o| o["name"].as_str())
    {
        let graphs = ask("resync", Some(name))
            .ok()
            .and_then(|r| r["graphs"].as_object().map(|g| g.keys().cloned().collect()))
            .unwrap_or_default();
        owners.push((name.to_string(), graphs));
    }
    Ok((owners, default))
}

fn uptime(entry: &Entry) -> Option<u64> {
    let started = parse_time(entry.raw["started_at"].as_str()?)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs();
    Some(now.saturating_sub(started))
}

/// Seconds since the epoch of `YYYY-MM-DDTHH:MM:SS[.fff]Z`.
fn parse_time(text: &str) -> Option<u64> {
    let (date, time) = text.trim_end_matches('Z').split_once('T')?;
    let mut d = date.split('-').map(|p| p.parse::<i64>().ok());
    let (y, m, day) = (d.next()??, d.next()??, d.next()??);
    let mut t = time.split(':');
    let (h, min) = (
        t.next()?.parse::<i64>().ok()?,
        t.next()?.parse::<i64>().ok()?,
    );
    let s = t.next()?.split('.').next()?.parse::<i64>().ok()?;
    // Days from the civil date (Howard Hinnant's algorithm).
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * ((m + 9) % 12) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146097 + doe - 719468;
    u64::try_from(days * 86400 + h * 3600 + min * 60 + s).ok()
}

/// `cardo <m> describe NAME`: one operation or type in full, with its
/// examples (`registry.discover {operation}` or `{type}`).
pub fn describe(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("describe", words, &[], &[])?;
    if words.positional.is_empty() {
        return Err(Fail::Usage(format!(
            "describe takes NAME, an operation or type; cardo {} card lists them",
            s.addr.mount
        )));
    }
    let [name] = words
        .exactly("describe", &["NAME"])?
        .try_into()
        .expect("one");
    let owner = s.addr.owner.clone();
    let first = s.read(
        "registry.discover",
        json!({"operation": name}),
        owner.as_deref(),
    );
    let result = match first {
        Ok(reply) => reply.result,
        Err(Fail::Refused(error)) if error["code"] == "unknown_declaration" => {
            match s.read("registry.discover", json!({"type": name}), owner.as_deref()) {
                Ok(reply) => reply.result,
                Err(Fail::Refused(type_error)) if type_error["code"] == "unknown_declaration" => {
                    let message = format!(
                        "{name:?} is neither an operation nor a type of {}",
                        s.at(owner.as_deref())
                    );
                    let fixes: Vec<&str> = [&error, &type_error]
                        .iter()
                        .filter_map(|e| e["details"]["violations"][0]["fix"].as_str())
                        .collect();
                    return Err(Fail::Refused(
                        json!({"code": "unknown_declaration", "message": message,
                        "details": {"violations": [{"path": "NAME", "rule": "unknown_declaration",
                            "message": message, "fix": fixes.join("; ")}]}}),
                    ));
                }
                Err(other) => return Err(other),
            }
        }
        Err(other) => return Err(other),
    };
    out::print(&result);
    Ok(())
}

/// `cardo <m> query TYPE [--where path=value]… [--fields a,b] [--order
/// field[:desc]]… [--limit N] [--after NEXT]`: `graph.query`, with its
/// fence as a token.
pub fn query(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse(
        "query",
        words,
        &["--where", "--fields", "--order", "--limit", "--after"],
        &[],
    )?;
    let mut args = Map::new();
    match words.positional.as_slice() {
        [] => {}
        [kind] => {
            args.insert("type".into(), json!(kind));
        }
        _ => {
            return Err(Fail::Usage(
                "query takes one TYPE (or none for every node)".into(),
            ));
        }
    }
    let wheres = args::wheres(&words.all("--where"))?;
    if !wheres.is_empty() {
        args.insert("where".into(), Value::Object(wheres));
    }
    let fields = args::fields(&words.all("--fields"));
    if !fields.is_empty() {
        args.insert("fields".into(), json!(fields));
    }
    let order: Vec<Value> = words
        .all("--order")
        .iter()
        .map(|text| match text.rsplit_once(':') {
            Some((field, dir @ ("asc" | "desc"))) => json!({"field": field, "dir": dir}),
            _ => json!({"field": text, "dir": "asc"}),
        })
        .collect();
    if !order.is_empty() {
        args.insert("order".into(), json!(order));
    }
    if let Some(limit) = words.one("--limit")? {
        let limit: u64 = limit
            .parse()
            .map_err(|_| Fail::Usage(format!("--limit is a number, not {limit:?}")))?;
        args.insert("limit".into(), json!(limit));
    }
    if let Some(after) = words.one("--after")? {
        args.insert("after".into(), json!(after));
    }
    let owner = s.owner()?;
    let graph = s.graph()?;
    args.insert("graph".into(), json!(graph));
    let mut result = s
        .read("graph.query", Value::Object(args), owner.as_deref())?
        .result;
    let at = result["fence"].clone();
    result["fence"] = json!(s.token(owner.as_deref(), &at));
    result["at"] = at_of(owner.as_deref(), &at);
    out::print(&result);
    Ok(())
}

/// What a fence token names, readable: `{owner, graph, session, revision}`.
fn at_of(owner: Option<&str>, wire: &Value) -> Value {
    json!({"owner": owner, "graph": wire["graph"], "session": wire["session"], "revision": wire["revision"]})
}

/// `cardo <m> get ID`: one node and a node-scoped fence on it.
pub fn get(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("get", words, &[], &[])?;
    let [id] = words.exactly("get", &["ID"])?.try_into().expect("one");
    let owner = s.owner()?;
    let graph = s.graph()?;
    let inspect = s
        .read("graph.inspect", json!({"graph": graph}), owner.as_deref())?
        .result;
    let node = inspect["nodes"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|node| node["id"] == json!(id))
        .cloned();
    let Some(node) = node else {
        let message = format!("graph {graph} has no node {id}");
        return Err(Fail::Refused(refusal(
            "node_missing",
            "ID",
            &message,
            &format!(
                "query the graph for the id you meant: `cardo {} query`",
                s.at(owner.as_deref())
            ),
        )));
    };
    let fence = Fence {
        mount: s.addr.mount.clone(),
        owner: owner.clone(),
        graph: graph.clone(),
        session: inspect["session"].as_str().unwrap_or_default().into(),
        revision: None,
        reads: Some(vec![
            json!({"kind": "node", "id": id, "revision": node["updated_revision"]}),
        ]),
    };
    out::print(&json!({"node": node, "fence": fence.encode(),
        "at": at_of(owner.as_deref(), &inspect)}));
    Ok(())
}

/// `cardo <m> perf`: the owner's `perf.snapshot`.
pub fn perf(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    Words::parse("perf", words, &[], &[])?.exactly("perf", &[])?;
    let owner = s.owner()?;
    let result = s.read("perf.snapshot", json!({}), owner.as_deref())?.result;
    out::print(&result);
    Ok(())
}

/// `cardo <m> status`: `kernel.status` from a live kernel. For a mount
/// that is not live it reads the registry record, prints its state and
/// failure with the fix line, and exits 75 (design §3.6).
pub fn status(root: &Path, addr: &Address, words: &[String]) -> Result<(), Fail> {
    Words::parse("status", words, &[], &[])?.exactly("status", &[])?;
    let entry = match registry::read(root, &addr.mount) {
        None => return Err(registry::not_live(&addr.mount, None)),
        Some(entry) => entry,
    };
    if !entry.live {
        let failure = &entry.raw["failure"];
        let error = if failure.is_object() {
            let message = format!(
                "{} is not live; its last start {} at {}: {}",
                addr.mount,
                entry.state,
                failure["at"].as_str().unwrap_or("?"),
                failure["message"].as_str().unwrap_or("")
            );
            json!({"code": failure["code"], "message": message, "details": {"violations": [{
                "path": "mount", "rule": failure["code"], "message": message,
                "fix": failure["fix"]}]}})
        } else {
            let message = match entry.state.as_str() {
                "starting" => format!(
                    "{} is not live: its record still reads starting and pid {} is gone, so the start died without reporting",
                    addr.mount, entry.pid
                ),
                state => format!("{} is not live: its record reads {state}", addr.mount),
            };
            refusal(
                "mount_not_live",
                "mount",
                &message,
                &format!(
                    "read its stderr in {}, then start {} again",
                    failure_log(&entry),
                    addr.mount
                ),
            )
        };
        return Err(Fail::NotLive {
            out: json!({"mount": addr.mount, "live": false, "state": entry.state,
                "failure": entry.raw["failure"], "record": entry.raw}),
            error,
        });
    }
    let mut s = Session::open(root, addr)?;
    let mut result = s.read("kernel.status", json!({}), None)?.result;
    result["live"] = json!(true);
    out::print(&result);
    // The last change at a level that was refused: one line per violation
    // with its fix (design §3.6), as a refusal prints them.
    for level in ["hot", "warm"] {
        let change = &result["changes"][level];
        if change["violations"]
            .as_array()
            .is_some_and(|v| !v.is_empty())
        {
            out::refusal_lines(&json!({"code": change["code"].as_str().unwrap_or(level),
                "message": change["message"], "details": {"violations": change["violations"]}}));
        }
    }
    Ok(())
}

fn failure_log(entry: &Entry) -> String {
    entry.raw["failure"]["log"]
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| {
            crate::life::log_path(&entry_root(entry), entry)
                .display()
                .to_string()
        })
}

/// The root a record lives under: `<root>/run/cardo/kernels/<mount>.json`.
pub fn entry_root(entry: &Entry) -> std::path::PathBuf {
    entry
        .path
        .ancestors()
        .nth(4)
        .map(Path::to_path_buf)
        .unwrap_or_default()
}
