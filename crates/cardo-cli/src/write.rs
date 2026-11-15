//! Writes: `op` and the generic node verbs `set`, `patch`, `link`,
//! `unlink`, `remove`, `undo`, `redo` (design `cardo-lattice-v1.md` §5.2).
//!
//! A write takes `--fence TOKEN` from a read. The token is checked against
//! the command's mount, owner and graph before anything is sent, and
//! refused `fence_mismatch` when it names another. There is no flag that
//! means "whatever is current": a write with no `--fence` is sent with no
//! fence and the kernel refuses it. A committed write prints the fence
//! after its commit, so the next write needs no read in between.

use crate::args::{self, Words};
use crate::out::{self, Fail};
use crate::session::Session;
use crate::token::Fence;
use crate::wire::Reply;
use serde_json::{Map, Value, json};

/// The answer to a write: the wire's result, its receipt, and the fence
/// after the commit.
fn print_write(s: &Session, owner: Option<&str>, reply: Reply) {
    let mut answer = json!({"result": reply.result});
    if let Some(receipt) = &reply.receipt {
        answer["receipt"] = receipt.clone();
        if let Some(fence) = Fence::after(&s.addr.mount, owner, receipt) {
            answer["fence"] = json!(fence.encode());
        }
    } else if let Some(token) = fence_in(s, owner, &reply.result) {
        answer["fence"] = json!(token);
    }
    out::print(&answer);
}

/// A fence a result carries: a read's `fence`, or `graph.open`'s answer,
/// which is the new graph's fence.
fn fence_in(s: &Session, owner: Option<&str>, result: &Value) -> Option<String> {
    s.token(owner, &result["fence"])
        .or_else(|| s.token(owner, result))
}

/// One write addressed to a graph, under the command's `--fence`.
fn graph_write(
    s: &mut Session,
    op: &str,
    mut args: Map<String, Value>,
    words: &Words,
) -> Result<(), Fail> {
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
    if let Some(fence) = &fence {
        fence.check(&s.addr.mount, owner.as_deref(), &graph)?;
        args.insert("target".into(), fence.target());
    }
    args.insert("graph".into(), json!(graph));
    let reply = s.write(op, Value::Object(args), owner.as_deref())?;
    print_write(s, owner.as_deref(), reply);
    Ok(())
}

/// `cardo <m> op NAME [ARGS-JSON | -] [--fence T]`: any declared
/// operation in the raw form. The graph comes from the address or the
/// fence when the arguments name none; an operation addressed to no
/// graph is sent as written.
pub fn op(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("op", words, &["--fence"], &[])?;
    let (name, mut args) = match words.positional.as_slice() {
        [name] => (name.clone(), Map::new()),
        [name, json] => (name.clone(), args::object("ARGS", json)?),
        _ => return Err(Fail::Usage("op takes NAME [ARGS-JSON | -]".into())),
    };
    let fence = words.one("--fence")?.map(Fence::decode).transpose()?;
    if let Some(fence) = &fence
        && fence.mount != s.addr.mount
    {
        fence.check(&s.addr.mount, None, &fence.graph)?;
    }
    let owner = s.owner()?;
    let named = args
        .get("graph")
        .and_then(Value::as_str)
        .map(str::to_string);
    let graph = named
        .or_else(|| s.addr.graph.clone())
        .or_else(|| fence.as_ref().map(|f| f.graph.clone()));
    if let Some(fence) = &fence {
        let graph = graph.clone().unwrap_or_else(|| fence.graph.clone());
        fence.check(&s.addr.mount, owner.as_deref(), &graph)?;
        args.insert("target".into(), fence.target());
    }
    if let Some(graph) = graph
        && !args.contains_key("graph")
        && addressed_to_graph(s, &name, owner.as_deref())
    {
        args.insert("graph".into(), json!(graph));
    }
    let reply = s.write(&name, Value::Object(args), owner.as_deref())?;
    print_write(s, owner.as_deref(), reply);
    Ok(())
}

/// Whether discovery declares `name` with `fences_on: graph`, so the
/// address's graph belongs in its arguments.
fn addressed_to_graph(s: &mut Session, name: &str, owner: Option<&str>) -> bool {
    s.read("registry.discover", json!({"operation": name}), owner)
        .map(|reply| reply.result["operation"]["fences_on"] == "graph")
        .unwrap_or(false)
}

/// `cardo <m> set ID TYPE PAYLOAD-JSON [--domain JSON] [--links JSON] --fence T`.
pub fn set(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("set", words, &["--fence", "--domain", "--links"], &[])?;
    let [id, kind, payload] = words
        .exactly("set", &["ID", "TYPE", "PAYLOAD-JSON"])?
        .try_into()
        .expect("three");
    let mut args = Map::new();
    args.insert("id".into(), json!(id));
    args.insert("type".into(), json!(kind));
    args.insert(
        "payload".into(),
        Value::Object(args::object("PAYLOAD-JSON", &payload)?),
    );
    if let Some(domain) = words.one("--domain")? {
        args.insert(
            "domain".into(),
            Value::Object(args::object("--domain", domain)?),
        );
    }
    if let Some(links) = words.one("--links")? {
        args.insert(
            "links".into(),
            Value::Object(args::object("--links", links)?),
        );
    }
    graph_write(s, "node.set", args, &words)
}

/// `cardo <m> patch ID [--set path=value]… [--unset path]… --fence T`.
pub fn patch(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("patch", words, &["--fence", "--set", "--unset"], &[])?;
    let [id] = words.exactly("patch", &["ID"])?.try_into().expect("one");
    let mut args = Map::new();
    args.insert("id".into(), json!(id));
    let sets = words.all("--set");
    if !sets.is_empty() {
        args.insert("set".into(), Value::Object(args::wheres(&sets)?));
    }
    let unsets = words.all("--unset");
    if !unsets.is_empty() {
        args.insert("unset".into(), json!(unsets));
    }
    if sets.is_empty() && unsets.is_empty() {
        return Err(Fail::Usage(
            "patch needs --set path=value or --unset path".into(),
        ));
    }
    graph_write(s, "node.patch", args, &words)
}

/// `cardo <m> link ID HIERARCHY PARENT [--order O] --fence T`.
pub fn link(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("link", words, &["--fence", "--order"], &[])?;
    let [id, hierarchy, parent] = words
        .exactly("link", &["ID", "HIERARCHY", "PARENT"])?
        .try_into()
        .expect("three");
    let mut args = Map::new();
    args.insert("id".into(), json!(id));
    args.insert("hierarchy".into(), json!(hierarchy));
    args.insert("parent".into(), json!(parent));
    if let Some(order) = words.one("--order")? {
        args.insert("order".into(), json!(order));
    }
    graph_write(s, "node.link", args, &words)
}

/// `cardo <m> unlink ID HIERARCHY --fence T`.
pub fn unlink(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("unlink", words, &["--fence"], &[])?;
    let [id, hierarchy] = words
        .exactly("unlink", &["ID", "HIERARCHY"])?
        .try_into()
        .expect("two");
    let mut args = Map::new();
    args.insert("id".into(), json!(id));
    args.insert("hierarchy".into(), json!(hierarchy));
    graph_write(s, "node.unlink", args, &words)
}

/// `cardo <m> remove ID --fence T`.
pub fn remove(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("remove", words, &["--fence"], &[])?;
    let [id] = words.exactly("remove", &["ID"])?.try_into().expect("one");
    let mut args = Map::new();
    args.insert("id".into(), json!(id));
    graph_write(s, "node.remove", args, &words)
}

/// `cardo <m> undo --fence T` and `redo`.
pub fn history(s: &mut Session, verb: &str, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse(verb, words, &["--fence"], &[])?;
    words.exactly(verb, &[])?;
    graph_write(s, &format!("graph.{verb}"), Map::new(), &words)
}
