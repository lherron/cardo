//! Streams: `watch`, `wait`, `follow` and `diff --since` (`docs/cardo-lattice-v1.md`
//! §5.2). Each opens its own connection, since a
//! subscribe must be the first request on one (`docs/cardo-wire-v3.md`
//! §10, §11, §13), and each ends on a time bound of its own.

use crate::args::{self, Words};
use crate::out::{self, Fail, refusal};
use crate::registry;
use crate::token::{self, Cursor};
use crate::wire::{self, Conn};
use cardo_client::cli::Session;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

fn deadline(seconds: f64) -> Instant {
    Instant::now() + Duration::from_secs_f64(seconds)
}

/// The `query.subscribe` arguments a TYPE and its `--where`/`--fields` give.
fn subscribe_args(s: &mut Session, graph: &str, kind: &str, words: &Words) -> Result<Value, Fail> {
    let mut args = Map::new();
    args.insert("graph".into(), json!(graph));
    args.insert("type".into(), json!(kind));
    let wheres = args::wheres(&words.all("--where"))?;
    crate::call::check_where(s, Some(kind), &wheres)?;
    if !wheres.is_empty() {
        args.insert("where".into(), Value::Object(wheres));
    }
    let fields = args::fields(&words.all("--fields"));
    if !fields.is_empty() {
        args.insert("fields".into(), json!(fields));
    }
    Ok(Value::Object(args))
}

/// A subscription connection to the mount's current kernel. Between
/// attempts the record is read again, so a kernel restarted on another
/// socket or pid is followed.
fn subscribe(
    s: &Session,
    op: &str,
    args: &Value,
    owner: Option<&str>,
) -> Result<Result<(Conn, Value), String>, Fail> {
    Ok(match subscribe_raw(s, op, args, owner)? {
        Ok((conn, reply)) => match wire::split(reply) {
            Ok(reply) => Ok((conn, reply.result)),
            Err(error) => return Err(Fail::Refused(error)),
        },
        Err(why) => Err(why),
    })
}

/// `subscribe`, answering the subscribe reply line whole, as the kernel
/// sent it, refusal included.
fn subscribe_raw(
    s: &Session,
    op: &str,
    args: &Value,
    owner: Option<&str>,
) -> Result<Result<(Conn, Value), String>, Fail> {
    let Some(entry) = registry::read(&s.root, &s.addr.mount).filter(|e| e.live) else {
        return Ok(Err(format!("{} is not live", s.addr.mount)));
    };
    entry.check_protocol()?;
    let mut conn = match Conn::open(&entry.socket) {
        Ok(conn) => conn,
        Err(error) => return Ok(Err(error.to_string())),
    };
    match conn.call(op, args.clone(), owner) {
        Ok(reply) => Ok(Ok((conn, reply))),
        Err(wire::Lost::NotSent(e) | wire::Lost::Unanswered(e)) => Ok(Err(e.to_string())),
    }
}

fn with_token(s: &Session, owner: Option<&str>, mut body: Value) -> Value {
    if body["fence"].is_object() {
        let at = body["fence"].clone();
        body["fence"] = json!(token::for_reply(s, owner, &at));
        body["at"] = at;
    }
    body
}

/// `cardo <m> watch TYPE [--where …] [--fields …] --for SECONDS`, or
/// `watch --args JSON|- --for SECONDS` with `query.subscribe`'s own
/// arguments, sent as given (`graph` from the address only when they name
/// none): the matching rows, then each diff, as JSON lines; it ends on the
/// bound with the last cursor and fence, exit 3. A lagged stream
/// subscribes again with the same arguments and prints the fresh snapshot.
pub fn watch(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse(
        "watch",
        words,
        &["--where", "--fields", "--for", "--args"],
        &["--raw"],
    )?;
    let raw = words.has("--raw");
    if raw && words.one("--args")?.is_none() {
        return Err(Fail::missing("--args", "watch --raw goes with --args"));
    }
    let end = deadline(words.seconds("watch", "--for")?);
    let args = match words.one("--args")? {
        Some(text) => {
            if words.has("--where") || words.has("--fields") {
                return Err(Fail::bad(
                    "--args",
                    "watch --args takes the whole query.subscribe arguments; drop --where and --fields",
                ));
            }
            words.exactly("watch --args", &[])?;
            let mut args = args::object("watch --args", text)?;
            if !args.contains_key("graph") {
                args.insert("graph".into(), json!(s.graph()?));
            }
            Value::Object(args)
        }
        None => {
            let [kind] = words.exactly("watch", &["TYPE"])?.try_into().expect("one");
            let graph = s.graph()?;
            subscribe_args(s, &graph, &kind, &words)?
        }
    };
    let owner = s.owner()?;
    if raw {
        return watch_raw(s, &args, owner.as_deref(), end);
    }
    let mut cursor = Value::Null;
    let mut fence = Value::Null;
    let finish = |reason: &str, cursor: &Value, fence: &Value| json!({"end": {"reason": reason, "cursor": cursor, "fence": fence}});
    let mut resubscribed = false;
    loop {
        let (mut conn, snapshot) = match subscribe(s, "query.subscribe", &args, owner.as_deref())? {
            Ok(subscribed) => subscribed,
            Err(why) => {
                if Instant::now() >= end {
                    return Err(Fail::StreamEnd(finish("time", &cursor, &fence)));
                }
                if !resubscribed {
                    return Err(Fail::Refused(refusal(
                        "stream_closed",
                        "",
                        &format!("could not subscribe to {}: {why}", s.addr.mount),
                        "check `cardo <mount> status`, then watch again",
                    )));
                }
                std::thread::sleep(Duration::from_millis(250));
                continue;
            }
        };
        let snapshot = with_token(s, owner.as_deref(), snapshot);
        cursor = snapshot["cursor"].clone();
        fence = snapshot["fence"].clone();
        let mut line = json!({"snapshot": snapshot});
        if resubscribed {
            line["resubscribed"] = json!(true);
        }
        out::line(&line);
        resubscribed = true;
        loop {
            match conn.line(Some(end)) {
                Ok(None) => return Err(Fail::StreamEnd(finish("time", &cursor, &fence))),
                Ok(Some(message)) if message.get("diff").is_some() => {
                    let diff = with_token(s, owner.as_deref(), message["diff"].clone());
                    cursor = diff["cursor"].clone();
                    if !diff["fence"].is_null() {
                        fence = diff["fence"].clone();
                    }
                    out::line(&json!({"diff": diff}));
                }
                Ok(Some(message)) => {
                    out::line(&message);
                    if matches!(message["event"]["kind"].as_str(), Some("lag" | "closed")) {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    }
}

/// `watch --args … --raw`: the subscribe reply and every stream line as
/// the kernel sent them, refusals included, for a relay that maps wire
/// shapes itself. A lag or close subscribes again with the same arguments
/// and prints that reply too, so the reader resets on it. The bound ends
/// with watch's own `end` line, exit 3.
fn watch_raw(s: &Session, args: &Value, owner: Option<&str>, end: Instant) -> Result<(), Fail> {
    let finish =
        |cursor: &Value| Fail::StreamEnd(json!({"end": {"reason": "time", "cursor": cursor}}));
    let mut cursor = Value::Null;
    let mut subscribed = false;
    loop {
        let mut conn = match subscribe_raw(s, "query.subscribe", args, owner)? {
            Ok((conn, reply)) => {
                out::line(&reply);
                if reply["ok"] != json!(true) {
                    return Ok(());
                }
                cursor = reply["result"]["cursor"].clone();
                conn
            }
            Err(why) => {
                if Instant::now() >= end {
                    return Err(finish(&cursor));
                }
                if !subscribed {
                    return Err(Fail::Refused(refusal(
                        "stream_closed",
                        "",
                        &format!("could not subscribe to {}: {why}", s.addr.mount),
                        "check `cardo <mount> status`, then watch again",
                    )));
                }
                std::thread::sleep(Duration::from_millis(250));
                continue;
            }
        };
        subscribed = true;
        loop {
            match conn.line(Some(end)) {
                Ok(None) => return Err(finish(&cursor)),
                Ok(Some(message)) => {
                    out::line(&message);
                    if !message["diff"]["cursor"].is_null() {
                        cursor = message["diff"]["cursor"].clone();
                    }
                    if matches!(message["event"]["kind"].as_str(), Some("lag" | "closed")) {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    }
}

/// What `wait --until` asks of the matching rows.
enum Until {
    Any,
    Gone,
    Field { path: String, values: Vec<String> },
}

impl Until {
    fn parse(text: &str) -> Result<Until, Fail> {
        match text {
            "any" => Ok(Until::Any),
            "gone" => Ok(Until::Gone),
            _ => {
                let Some((path, values)) = text.split_once('=') else {
                    return Err(Fail::bad(
                        text,
                        format!("--until is field=value[,value], gone or any, not {text:?}"),
                    ));
                };
                Ok(Until::Field {
                    path: path.into(),
                    values: values.split(',').map(str::to_string).collect(),
                })
            }
        }
    }

    /// The row that satisfies it, or `Some(Null)` for `gone`.
    fn matched(&self, rows: &BTreeMap<String, Value>) -> Option<Value> {
        match self {
            Until::Any => rows.values().next().cloned(),
            Until::Gone => rows.is_empty().then_some(Value::Null),
            Until::Field { path, values } => rows
                .values()
                .find(|row| {
                    let got = field(row, path);
                    values.iter().any(|want| {
                        *got == args::value(want) || got.as_str() == Some(want.as_str())
                    })
                })
                .cloned(),
        }
    }
}

/// A row's field: `id`, `type` and `revision` are the row's own; `domain.x`
/// a family attribute; anything else a dotted path into the payload.
fn field<'a>(row: &'a Value, path: &str) -> &'a Value {
    if matches!(path, "id" | "type" | "revision") {
        return &row[path];
    }
    let (mut at, rest) = match path.strip_prefix("domain.") {
        Some(rest) => (&row["domain"], rest),
        None => (&row["payload"], path),
    };
    for part in rest.split('.') {
        at = &at[part];
    }
    at
}

/// `cardo <m> wait TYPE [--where …] --until EXPR --timeout SECONDS`: reads
/// the matching rows first, so a condition already true answers at once,
/// then follows `query.subscribe`. A lagged, reset or dropped stream reads
/// the state again rather than failing. Exit 0 prints the matching row and
/// a fence; exit 3 on the bound. It sees the state at each read and every
/// change while it waits, and claims nothing about a condition that came
/// and went between two calls.
pub fn wait(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("wait", words, &["--where", "--until", "--timeout"], &[])?;
    let [kind] = words.exactly("wait", &["TYPE"])?.try_into().expect("one");
    let until_text = words
        .one("--until")?
        .ok_or_else(|| {
            Fail::missing(
                "--until",
                "wait needs --until field=value[,value] | gone | any",
            )
        })?
        .to_string();
    let until = Until::parse(&until_text)?;
    let timeout = words.seconds("wait", "--timeout")?;
    let end = deadline(timeout);
    let owner = s.owner()?;
    let graph = s.graph()?;
    let args = subscribe_args(s, &graph, &kind, &words)?;
    let mut rows: BTreeMap<String, Value> = BTreeMap::new();
    let mut fence = Value::Null;
    let mut reads = 0u64;
    let answer = |row: Value, fence: &Value| -> Value {
        json!({"matched": true, "until": until_text, "row": row,
            "fence": token::for_reply(s, owner.as_deref(), fence), "at": fence})
    };
    loop {
        if Instant::now() >= end {
            break;
        }
        let (mut conn, snapshot) = match subscribe(s, "query.subscribe", &args, owner.as_deref())? {
            Ok(subscribed) => subscribed,
            Err(_) => {
                std::thread::sleep(Duration::from_millis(250));
                continue;
            }
        };
        reads += 1;
        fence = snapshot["fence"].clone();
        rows = by_id(&snapshot["rows"]);
        if let Some(row) = until.matched(&rows) {
            out::print(&answer(row, &fence));
            return Ok(());
        }
        loop {
            match conn.line(Some(end)) {
                Ok(None) => break,
                Ok(Some(message)) if message.get("diff").is_some() => {
                    let diff = &message["diff"];
                    if diff["reset"] == json!(true) {
                        rows = by_id(&diff["rows"]);
                    } else {
                        for id in diff["remove"].as_array().into_iter().flatten() {
                            if let Some(id) = id.as_str() {
                                rows.remove(id);
                            }
                        }
                        rows.extend(by_id(&diff["upsert"]));
                    }
                    if !diff["fence"].is_null() {
                        fence = diff["fence"].clone();
                    }
                    if let Some(row) = until.matched(&rows) {
                        out::print(&answer(row, &fence));
                        return Ok(());
                    }
                }
                Ok(Some(message))
                    if matches!(message["event"]["kind"].as_str(), Some("lag" | "closed")) =>
                {
                    break;
                }
                Ok(Some(_)) => {}
                Err(_) => {
                    std::thread::sleep(Duration::from_millis(100));
                    break;
                }
            }
        }
    }
    Err(Fail::Timeout(
        json!({"matched": false, "until": until_text, "timeout_s": timeout,
        "rows": rows.len(), "reads": reads, "fence": token::for_reply(s, owner.as_deref(), &fence), "at": fence}),
    ))
}

fn by_id(rows: &Value) -> BTreeMap<String, Value> {
    rows.as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| Some((row["id"].as_str()?.to_string(), row.clone())))
        .collect()
}

/// `cardo <m> follow SOURCE [--filter JSON] [--after CURSOR | start] --for
/// SECONDS`: a ledger source's rows (or the `kernel` source's events) as
/// JSON lines, ending on the bound with the durable cursor to resume
/// from, exit 3. Resuming from that cursor skips and repeats nothing.
/// Without `--after` it follows from the head; `--after start` from the
/// oldest row the source holds.
pub fn follow(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("follow", words, &["--filter", "--after", "--for"], &[])?;
    let [source] = words
        .exactly("follow", &["SOURCE"])?
        .try_into()
        .expect("one");
    let end = deadline(words.seconds("follow", "--for")?);
    let owner = s.owner()?;
    let mut args = Map::new();
    args.insert("source".into(), json!(source));
    if let Some(filter) = words.one("--filter")? {
        args.insert(
            "filter".into(),
            Value::Object(args::object("--filter", filter)?),
        );
    }
    let after = words.one("--after")?;
    let mut position: Option<(Value, u64)> = None;
    match after {
        None => {}
        Some("start") => {
            // Learn the source's incarnation and floor, then start there.
            let (_, head) = subscribe(
                s,
                "events.subscribe",
                &Value::Object(args.clone()),
                owner.as_deref(),
            )?
            .map_err(|why| stream_refused(s, &why))?;
            let incarnation = incarnation_of(&head);
            position = Some((incarnation, head["floor"].as_u64().unwrap_or(0)));
        }
        Some(token) => {
            let cursor = Cursor::decode(token)?;
            if cursor.mount != s.addr.mount
                || cursor.source != source
                || (cursor.owner.is_some() && owner.is_some() && cursor.owner != owner)
            {
                let message = format!(
                    "the cursor was taken from {}{} source {} and this command follows {} source {source}",
                    cursor.mount,
                    cursor
                        .owner
                        .as_deref()
                        .map(|o| format!("@{o}"))
                        .unwrap_or_default(),
                    cursor.source,
                    s.at(owner.as_deref())
                );
                return Err(Fail::Refused(refusal(
                    "cursor_mismatch",
                    "--after",
                    &message,
                    "pass a cursor that a follow of this mount, owner and source ended with",
                )));
            }
            position = Some((cursor.incarnation, cursor.seq));
        }
    }
    let mut subscribe_with = args.clone();
    if let Some((incarnation, seq)) = &position {
        subscribe_with.insert("after".into(), json!(seq));
        subscribe_with.insert("incarnation".into(), incarnation.clone());
    }
    let (mut conn, reply) = subscribe(
        s,
        "events.subscribe",
        &Value::Object(subscribe_with),
        owner.as_deref(),
    )?
    .map_err(|why| stream_refused(s, &why))?;
    let incarnation = incarnation_of(&reply);
    let mut seq = position
        .map(|(_, seq)| seq)
        .or_else(|| reply["cursor"].as_u64())
        .unwrap_or(0);
    let trailer = |reason: &str, seq: u64| {
        let cursor = Cursor {
            mount: s.addr.mount.clone(),
            owner: owner.clone(),
            source: source.clone(),
            incarnation: incarnation.clone(),
            seq,
        };
        json!({"end": {"reason": reason, "cursor": cursor.encode(),
            "at": {"source": source, "incarnation": incarnation, "seq": seq}}})
    };
    loop {
        match conn.line(Some(end)) {
            Ok(None) => return Err(Fail::StreamEnd(trailer("time", seq))),
            Ok(Some(message)) => {
                let event = &message["event"];
                match event["kind"].as_str() {
                    Some("lag") => {
                        out::line(event);
                        return Err(Fail::Refused(json!({"code": "lag",
                            "message": format!("source {source} can no longer resume from {seq}"),
                            "details": {"lag": event, "violations": [{"path": "--after", "rule": "lag",
                                "message": format!("source {source} can no longer resume from {seq}"),
                                "fix": format!("follow {source} again with --after start, or without --after for new rows only")}]}})));
                    }
                    Some("closed") => {
                        out::line(&trailer("closed", seq));
                        return Err(closed(s, &source));
                    }
                    _ => {
                        if let Some(at) = event["cursor"].as_u64() {
                            seq = seq.max(at);
                        }
                        out::line(event);
                    }
                }
            }
            Err(_) => {
                out::line(&trailer("closed", seq));
                return Err(closed(s, &source));
            }
        }
    }
}

/// A ledger reply names its `incarnation`; the kernel source its
/// `host_incarnation`.
fn incarnation_of(reply: &Value) -> Value {
    match reply.get("incarnation") {
        Some(incarnation) if !incarnation.is_null() => incarnation.clone(),
        _ => reply["host_incarnation"].clone(),
    }
}

fn stream_refused(s: &Session, why: &str) -> Fail {
    Fail::Refused(refusal(
        "stream_closed",
        "",
        &format!("could not subscribe to {}: {why}", s.addr.mount),
        "check `cardo <mount> status`, then follow again",
    ))
}

fn closed(s: &Session, source: &str) -> Fail {
    Fail::Refused(refusal(
        "stream_closed",
        "",
        &format!("{}'s stream of {source} closed", s.addr.mount),
        "follow again with --after and the cursor on the line above",
    ))
}

/// `cardo <m> diff --since RECEIPT|REVISION`: the receipts the graph's
/// ring holds after that point, in this session, and the ids they changed.
/// A point the ring no longer holds refuses `history_unavailable`.
pub fn diff(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let words = Words::parse("diff", words, &["--since"], &[])?;
    words.exactly("diff", &[])?;
    let since = words
        .one("--since")?
        .ok_or_else(|| Fail::missing("--since", "diff needs --since RECEIPT|REVISION"))?
        .to_string();
    let owner = s.owner()?;
    let graph = s.graph()?;
    let current = s
        .read(
            "graph.query",
            json!({"graph": graph, "limit": 1}),
            owner.as_deref(),
        )?
        .result["fence"]
        .clone();
    let receipts = ring_receipts(s, &graph, owner.as_deref(), &current)?;
    let unavailable = |held: &str| {
        let message =
            format!("graph {graph}'s ring in this session no longer holds {since}; {held}");
        Fail::Refused(refusal(
            "history_unavailable",
            "--since",
            &message,
            &format!(
                "query the graph for its current state: `cardo {} query`",
                s.at(owner.as_deref())
            ),
        ))
    };
    let held = || match receipts.first() {
        Some(first) => format!(
            "the oldest receipt held is {} (revision {})",
            first["receipt_id"].as_str().unwrap_or("?"),
            first["revision_before"]
        ),
        None => "it holds no receipt".into(),
    };
    let chosen: Vec<Value> = if let Ok(revision) = since.parse::<u64>() {
        let now = current["revision"].as_u64().unwrap_or(0);
        let covered = revision >= now
            || receipts
                .iter()
                .any(|r| r["revision_before"].as_u64().is_some_and(|b| b <= revision));
        if !covered {
            return Err(unavailable(&held()));
        }
        receipts
            .iter()
            .filter(|r| r["revision_after"].as_u64().is_some_and(|a| a > revision))
            .cloned()
            .collect()
    } else {
        let Some(at) = receipts
            .iter()
            .position(|r| r["receipt_id"] == json!(since))
        else {
            return Err(unavailable(&held()));
        };
        receipts[at + 1..].to_vec()
    };
    let mut changed: BTreeMap<&str, Vec<Value>> = BTreeMap::new();
    for receipt in &chosen {
        for key in ["created", "touched", "deleted"] {
            let ids = changed.entry(key).or_default();
            for id in receipt[key].as_array().into_iter().flatten() {
                if !ids.contains(id) {
                    ids.push(id.clone());
                }
            }
        }
    }
    out::print(
        &json!({"graph": graph, "since": since, "revision": current["revision"],
        "receipts": chosen, "changed": changed,
        "fence": token::for_reply(s, owner.as_deref(), &current), "at": current}),
    );
    Ok(())
}

/// The receipt details the owner's ring holds for `graph` in the
/// current session, oldest first.
fn ring_receipts(
    s: &Session,
    graph: &str,
    owner: Option<&str>,
    current: &Value,
) -> Result<Vec<Value>, Fail> {
    let mut after = 0u64;
    for _ in 0..3 {
        let args = json!({"after": after, "graphs": [graph], "kinds": ["receipt"]});
        let subscribed = subscribe(s, "events.subscribe", &args, owner);
        let (mut conn, reply) = match subscribed {
            Ok(Ok(subscribed)) => subscribed,
            Ok(Err(why)) => return Err(stream_refused(s, &why)),
            Err(Fail::Refused(error)) if error["code"] == "lag" => {
                after = error["details"]["oldest"]
                    .as_u64()
                    .map_or(after, |oldest| oldest.saturating_sub(1));
                continue;
            }
            Err(other) => return Err(other),
        };
        let replayed = reply["replayed"].as_u64().unwrap_or(0);
        let end = deadline(10.0);
        let mut receipts = Vec::new();
        for _ in 0..replayed {
            match conn.line(Some(end)) {
                Ok(Some(message)) => {
                    let detail = &message["event"]["detail"];
                    if message["event"]["kind"] == "receipt"
                        && detail["graph"] == json!(graph)
                        && detail["session"] == current["session"]
                    {
                        receipts.push(detail.clone());
                    }
                }
                _ => break,
            }
        }
        return Ok(receipts);
    }
    Err(stream_refused(s, "the ring moved past every resume point"))
}
