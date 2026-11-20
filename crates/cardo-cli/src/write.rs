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
pub(crate) fn print_write(s: &Session, owner: Option<&str>, reply: Reply) {
    let mut answer = json!({"result": reply.result});
    if let Some(receipt) = &reply.receipt {
        answer["receipt"] = receipt.clone();
        if let Some(fence) = Fence::after(&s.addr.mount, owner, receipt) {
            answer["fence"] = json!(fence.encode());
        }
    } else if let Some(token) = reply
        .fence
        .as_ref()
        .and_then(|f| s.token(owner, f))
        .or_else(|| fence_in(s, owner, &reply.result))
    {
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
    let mut target = None;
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
        if s.envelope_fence() {
            target = Some(fence.target());
        } else {
            args.insert("target".into(), fence.target());
        }
    }
    args.insert("graph".into(), json!(graph));
    let reply = s.call_target(op, Value::Object(args), owner.as_deref(), true, target)?;
    print_write(s, owner.as_deref(), reply);
    Ok(())
}

/// `cardo <m> op NAME [ARGS-JSON | -] [--fence T]`: any declared
/// operation in the raw form. The graph comes from the address or the
/// fence when the arguments name none; an operation addressed to no
/// graph is sent as written.
pub fn op(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("op", words, &["--fence", "--out"], &[])?;
    let (name, args) = match words.positional.as_slice() {
        [name] => (name.clone(), Map::new()),
        [name, json] => (name.clone(), args::object("ARGS", json)?),
        _ => return Err(Fail::Usage("op takes NAME [ARGS-JSON | -]".into())),
    };
    invoke(s, &name, args, words.one("--fence")?, words.one("--out")?)
}

/// Shared raw and generated operation dispatch, using the current declaration.
pub fn invoke(
    s: &mut Session,
    name: &str,
    mut args: Map<String, Value>,
    token: Option<&str>,
    output: Option<&str>,
) -> Result<(), Fail> {
    let owner = s.owner()?;
    let declaration = s
        .read(
            "registry.discover",
            json!({"operation": name}),
            owner.as_deref(),
        )?
        .result;
    let declaration = &declaration["operation"];
    if let Some(wait) = crate::wire::hold_wait(declaration) {
        s.conn.set_wait(wait);
    }
    s.check_target_input(declaration)?;
    s.check_lifecycle(
        name,
        &args,
        token.is_some() || args.contains_key("fence") || args.contains_key("target"),
    )?;
    let mut target = None;
    if output.is_some() && !crate::generated::has_file(&declaration["output"]) {
        return Err(Fail::Usage(
            "--out requires an operation with one file_out result".into(),
        ));
    }
    let fence = token.map(Fence::decode).transpose()?;
    let graph_op = declaration["fences_on"] == "graph";
    if graph_op {
        let graph = args
            .get("graph")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| s.addr.graph.clone())
            .or_else(|| fence.as_ref().map(|f| f.graph.clone()))
            .or_else(|| {
                args.get("target")
                    .and_then(|target| target["fence"]["graph"].as_str())
                    .map(str::to_owned)
            });
        let graph = match graph {
            Some(g) => g,
            None => s.graph()?,
        };
        if let Some(fence) = &fence {
            fence.check(&s.addr.mount, owner.as_deref(), &graph)?;
            if declaration["fences"] != "none" {
                if s.envelope_fence() {
                    target = Some(fence.target());
                } else {
                    args.insert("target".into(), fence.target());
                }
            }
        }
        args.insert("graph".into(), json!(graph));
    } else if fence.is_some() {
        return Err(Fail::Usage(format!("{name} does not take a graph fence")));
    }
    let mut reply = s.call_target(
        name,
        Value::Object(args),
        owner.as_deref(),
        declaration["effect"] != "read",
        target,
    )?;
    if let Some(path) = output {
        let original = reply.result.clone();
        if let Err(mut fail) =
            crate::generated::save_file(&declaration["output"], &mut reply.result, path)
        {
            if let Fail::Refused(error) = &mut fail {
                error["details"]["result"] = original;
                if let Some(receipt) = &reply.receipt {
                    error["details"]["receipt"] = receipt.clone();
                }
            }
            return Err(fail);
        }
    }
    print_write(s, owner.as_deref(), reply);
    Ok(())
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

/// `cardo <m>[@owner] request JSON|- [--timeout S]`: one whole wire
/// request `{op, args?, target?, owner?}` sent as given (the CLI adds only
/// `id`, `client` and `caller`), and the kernel's reply line printed as it
/// came, `ok` false included. Exit 7 means the reply reports an unknown
/// effect or a write's reply was lost. Exit 0 means another reply arrived,
/// 3 a read ran past its wait, and 75 no live mount. The wait is `--timeout`, else a held operation's declared
/// `timeout` plus a grace, else the default. For a relay that passes wire
/// shapes through (T-14122).
pub fn request(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("request", words, &["--timeout"], &[])?;
    let [text] = words
        .exactly("request", &["JSON"])?
        .try_into()
        .expect("one");
    let mut request = args::object("request", &text)?;
    let Some(Value::String(op)) = request.remove("op") else {
        return Err(Fail::Usage("request needs \"op\", a string".into()));
    };
    let args = request.remove("args").unwrap_or_else(|| json!({}));
    let target = request.remove("target");
    let owner = match (request.remove("owner"), &s.addr.owner) {
        (Some(Value::String(named)), Some(addressed)) if &named != addressed => {
            return Err(Fail::Usage(format!(
                "the request names owner {named:?} and the address names {addressed:?}"
            )));
        }
        (Some(Value::String(named)), _) => Some(named),
        (Some(_), _) => return Err(Fail::Usage("request \"owner\" is a string".into())),
        (None, addressed) => addressed.clone(),
    };
    if let Some(extra) = request.keys().next() {
        return Err(Fail::Usage(format!(
            "request takes op, args, target and owner; {extra:?} is not one (the CLI sets id, client and caller)"
        )));
    }
    let declaration = s
        .conn
        .call(
            "registry.discover",
            json!({"operation": op}),
            owner.as_deref(),
        )
        .ok()
        .and_then(|reply| crate::wire::split(reply).ok())
        .map(|reply| reply.result["operation"].clone())
        .unwrap_or(Value::Null);
    let writes = declaration["effect"] != json!("read");
    let wait = match words.one("--timeout")? {
        Some(_) => std::time::Duration::from_secs_f64(words.seconds("request", "--timeout")?),
        None => crate::wire::hold_wait(&declaration).unwrap_or(crate::wire::DEFAULT_WAIT),
    };
    s.conn.set_wait(wait);
    match s.conn.call_target(&op, args, owner.as_deref(), target) {
        Ok(reply) if reply["ok"] == false && out::unknown_effect(&reply["error"]) => {
            Err(Fail::UnknownReply(reply))
        }
        Ok(reply) => {
            out::line(&reply);
            Ok(())
        }
        Err(lost) => Err(s.lost(&op, writes, lost)),
    }
}
