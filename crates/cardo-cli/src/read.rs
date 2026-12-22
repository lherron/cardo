//! Reads: `ls`, `describe`, `query`, `get`, `perf`, `status` (`docs/cardo-lattice-v1.md`
//! §5.2). Every read of a graph prints a `fence`
//! token for the writes that follow it.

use crate::args::{self, Words};
use crate::call;
use crate::out::{self, Fail};
use crate::token::FenceToken;
use cardo_client::Address;
use cardo_client::cli::Session;
use serde_json::{Map, Value, json};
use std::path::Path;

/// `cardo ls [--all]`: one row per owner of every live kernel (§5.4), so
/// every address an operator can use is on screen. `--all` adds the
/// records that are not live, with their state.
pub fn ls(root: &Path, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("ls", words, &[], &["--all"])?;
    words.exactly("ls", &[])?;
    out::print(&json!({"mounts": cardo_client::mounts(root, words.has("--all"))}));
    Ok(())
}

/// `cardo <m> describe NAME`: one operation or type in full, with its
/// examples (`registry.discover {operation}` or `{type}`), and under `call` the
/// command that calls it or reads its nodes.
pub fn describe(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("describe", words, &[], &[])?;
    if words.positional.is_empty() {
        return Err(Fail::missing(
            "NAME",
            format!(
                "describe takes NAME, an operation or type; cardo {} card lists them",
                s.addr.mount
            ),
        ));
    }
    let [name] = words
        .exactly("describe", &["NAME"])?
        .try_into()
        .expect("one");
    use cardo_client::Declaration;
    let declaration = cardo_client::cli::session_describe(s, &name).map_err(|error| {
        let mut fail = Fail::from(error);
        // `describe query` asks about a verb, which has its own help.
        if let Fail::Refused(error) = &mut fail
            && error["code"] == "unknown_declaration"
            && crate::surface::mount_names().any(|verb| verb == name)
        {
            error["details"]["violations"][0]["fix"] = json!(format!(
                "{name} is a verb of the cardo command: {} {name} --help",
                call::prefix(s)
            ));
        }
        fail
    })?;
    let (call, mut result) = match declaration {
        Declaration::Operation(result) => (call::example(s, &result["operation"]), result),
        Declaration::Type(result) => (format!("{} query {name}", call::prefix(s)), result),
    };
    result["call"] = json!(call);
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
            return Err(Fail::extra(
                &words.positional[1],
                "query takes one TYPE (or none for every node)",
            ));
        }
    }
    let wheres = args::wheres(&words.all("--where"))?;
    call::check_where(s, words.positional.first().map(String::as_str), &wheres)?;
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
            .map_err(|_| Fail::bad(limit, format!("--limit is a number, not {limit:?}")))?;
        args.insert("limit".into(), json!(limit));
    }
    if let Some(after) = words.one("--after")? {
        args.insert("after".into(), json!(after));
    }
    let read = cardo_client::cli::session_query(s, args)?;
    let mut result = read.result;
    result["fence"] = json!(read.fence.map(|fence| fence.encode()));
    result["at"] = read.at;
    out::print(&result);
    Ok(())
}

/// `cardo <m> get ID`: one node and a node-scoped fence on it.
pub fn get(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("get", words, &[], &[])?;
    let [id] = words.exactly("get", &["ID"])?.try_into().expect("one");
    let read = cardo_client::cli::session_get(s, &id)?;
    out::print(&json!({"node": read.result,
        "fence": read.fence.map(|fence| fence.encode()), "at": read.at}));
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
/// failure with the fix line, and exits 75 (§3.6).
pub fn status(root: &Path, addr: &Address, words: &[String]) -> Result<(), Fail> {
    Words::parse("status", words, &[], &[])?.exactly("status", &[])?;
    let result = cardo_client::status(root, addr)?;
    out::print(&result);
    // The last change at a level that was refused: one line per violation
    // with its fix (§3.6), as a refusal prints them.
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
