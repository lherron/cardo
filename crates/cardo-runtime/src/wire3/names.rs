//! Protocol 3's names for what the owner calls by protocol 2's.
//!
//! The owner, the adapter and the shared wire code still name a graph
//! `document_id`, its operations `document.*`, its fence `whole_document`
//! and so on. This module is the one place those names meet protocol 3:
//! requests are put into the owner's names on the way in, and replies, event
//! lines and discovery are put into protocol 3's on the way out
//! (`docs/cardo-wire-v3.md` §1). Nothing here renames a node's payload, a
//! provider's own input or output, or the saved file.
//!
//! Every violation leaving the wire carries a `fix` sentence (lattice §6.2):
//! the one core gave, phrased from its advisory `{use}`/`{expected}` value,
//! or the code's own advice. A provider's violation with none is logged as
//! `provider_contract_violation` and receives a discovery/readback remedy.

use super::transport::{Refusal, refusal};
use crate::perf;
use serde_json::{Map, Value, json};
use std::borrow::Cow;
use std::sync::LazyLock;

/// Graph operations: protocol 3's name, then the owner's.
const OPS: &[(&str, &str)] = &[
    ("graph.batch", "document.batch"),
    ("graph.close", "document.close"),
    ("graph.inspect", "document.inspect"),
    ("graph.open", "document.open"),
    ("graph.query", "document.query"),
    ("graph.redo", "document.redo"),
    ("graph.save", "document.save"),
    ("graph.undo", "document.undo"),
];

/// Protocol 3's own codes for a queued batch (`graph.batch`, lattice §5.7).
const BATCH_CODES: &[(&str, &str)] = &[
    (
        "check_missing",
        "a prepared check names a provider that is not loaded or a check it does not declare; load the provider or correct the prepared check",
    ),
    (
        "graph_read_only",
        "the application owns writes to this graph; send changes through the application's writer",
    ),
    (
        "stop_unsupported",
        "the enclosing application owns its lifecycle; use the stop remedy advertised by kernel.status",
    ),
    (
        "batch_call_unsupported",
        "a graph.batch call names an operation a batch cannot run: a read, an unfenced, ingest, \
         idempotent or held operation, or a built-in other than node.*; details.call names it; \
         send that call on its own, outside the batch",
    ),
    (
        "batch_too_large",
        "a graph.batch carries more than 1000 calls; split the calls into smaller batches",
    ),
    (
        "batch_timeout",
        "a graph.batch passed batch_seconds_max and committed nothing; details.call names the \
         call that was running; split the batch, or make the slow call faster",
    ),
];

/// Base codes: the owner's, then protocol 3's.
const CODES: &[(&str, &str)] = &[
    ("cross_document_batch", "cross_graph_batch"),
    ("document_id_mismatch", "graph_name_mismatch"),
    ("document_id_required", "graph_required"),
    ("document_mismatch", "graph_mismatch"),
    ("document_not_open", "graph_not_open"),
    ("document_open", "graph_open"),
    ("document_unknown", "graph_unknown"),
];

/// Base codes protocol 3 cannot produce: they belong to `owner.select`.
const DROPPED: &[&str] = &["calls_outstanding", "owner_retired"];

/// Protocol 3's own wording for the owner codes.
const OWNER_CODES: &[(&str, &str)] = &[
    (
        "owner_required",
        "the kernel serves several owners and none is the default; name one in the request's \
         top-level owner, from owner.list",
    ),
    (
        "owner_unknown",
        "the request's owner is not one this kernel serves; name one from owner.list",
    ),
];

pub(super) fn op_out(op: &str) -> Cow<'_, str> {
    OPS.iter()
        .find(|(_, owner)| *owner == op)
        .map_or(Cow::Borrowed(op), |(name, _)| Cow::Borrowed(*name))
}

fn code_out(code: &str) -> &str {
    CODES
        .iter()
        .find(|(owner, _)| *owner == code)
        .map_or(code, |(_, name)| name)
}

/// Protocol 2's prose put into protocol 3's words.
fn words(text: &str) -> String {
    let mut text = text
        .replace("whole-document", "whole-graph")
        .replace("whole_document", "whole_graph")
        .replace("document_id", "graph");
    for (name, owner) in OPS {
        text = text.replace(owner, name);
    }
    text.replace("documents", "graphs")
        .replace("document", "graph")
}

/// The base error vocabulary in protocol 3's codes and words.
static ERRORS: LazyLock<Vec<(String, String)>> = LazyLock::new(|| {
    let mut errors: Vec<(String, String)> = crate::core_adapter::discovery::ERRORS
        .iter()
        .filter(|(code, _)| !DROPPED.contains(code))
        .filter(|(code, _)| !OWNER_CODES.iter().any(|(owner, _)| owner == code))
        .map(|(code, description)| (code_out(code).to_owned(), words(description)))
        .chain(
            OWNER_CODES
                .iter()
                .chain(BATCH_CODES)
                .map(|(code, description)| ((*code).to_owned(), (*description).to_owned())),
        )
        .collect();
    errors.sort();
    errors
});

fn invalid(code: &str, path: &str, rule: &str, message: &str, fix: &str) -> Refusal {
    refusal(
        code,
        message,
        json!({"violations": [{"path": path, "rule": rule, "message": message, "fix": fix}]}),
    )
}

/// `did you mean …? If not, `, with at most three of the `known` names closest
/// to `wanted`; empty when none is close. A name is close when it has every
/// word of `wanted` (`notes.mode` finds `notes.set_mode`) or is a few typos
/// away.
pub(super) fn did_you_mean<'a>(wanted: &str, known: impl Iterator<Item = &'a str>) -> String {
    // The name comes from a request: no declared name is this long.
    if wanted.is_empty() || wanted.len() > 128 {
        return String::new();
    }
    let words = |name: &str| -> Vec<String> {
        name.split(['.', '_', '-'])
            .map(str::to_lowercase)
            .filter(|word| !word.is_empty())
            .collect()
    };
    let asked = words(wanted);
    let typos = (wanted.chars().count() / 5).clamp(1, 3);
    let mut near: Vec<(bool, usize, &str)> = known
        .filter_map(|name| {
            let has = words(name);
            let every_word = !asked.is_empty() && asked.iter().all(|word| has.contains(word));
            let distance = edits(wanted, name);
            (every_word || distance <= typos).then_some((!every_word, distance, name))
        })
        .collect();
    near.sort_unstable();
    near.dedup();
    let near: Vec<&str> = near.into_iter().take(3).map(|(_, _, name)| name).collect();
    match near.split_last() {
        None => String::new(),
        Some((last, [])) => format!("did you mean {last}? If not, "),
        Some((last, rest)) => format!("did you mean {} or {last}? If not, ", rest.join(", ")),
    }
}

/// How many characters must be added, dropped or changed to turn `a` into `b`.
fn edits(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, x) in a.chars().enumerate() {
        let mut diagonal = row[0];
        row[0] = i + 1;
        for (j, y) in b.iter().enumerate() {
            let changed = diagonal + usize::from(x != *y);
            diagonal = row[j + 1];
            row[j + 1] = changed.min(diagonal + 1).min(row[j] + 1);
        }
    }
    row[b.len()]
}

/// Missing operation admission is distinct from missing type/guide lookup.
pub(super) fn unknown_operation<'a>(
    name: &str,
    successor: Option<&str>,
    known: impl Iterator<Item = &'a str>,
) -> Refusal {
    let fix = match successor {
        Some(op) => format!("call {op} instead; it replaces {name}"),
        None => format!(
            "{}call an operation listed in registry.discover",
            did_you_mean(name, known)
        ),
    };
    invalid(
        "unknown_operation",
        "operation",
        "unknown_operation",
        &format!("no operation {name:?} is declared"),
        &fix,
    )
}

/// A protocol 3 request in the owner's names: the operation, then its
/// arguments. A protocol 2 spelling is refused, never accepted as an alias.
pub(super) fn request_in(
    op: &str,
    mut args: Value,
    target_input: bool,
) -> Result<(String, Value), Refusal> {
    let owner_op = match OPS.iter().find(|(name, _)| *name == op) {
        Some((_, owner)) => (*owner).to_owned(),
        None if op.starts_with("document.") || op == "owner.select" => {
            return Err(invalid(
                "unknown_operation",
                "",
                "unknown_operation",
                &format!("protocol 3 has no operation {op}"),
                "use an operation listed in registry.discover; graph operations are graph.*",
            ));
        }
        None => op.to_owned(),
    };
    let Some(map) = args.as_object_mut() else {
        return Ok((owner_op, args));
    };
    if map.contains_key("document_id") {
        return Err(invalid(
            "invalid_input",
            "document_id",
            "unknown_field",
            "protocol 3 names the graph `graph`",
            "send the graph's name as graph",
        ));
    }
    if let Some(graph) = map.remove("graph") {
        map.insert("document_id".into(), graph);
    }
    if !target_input && let Some(target) = map.get_mut("target") {
        fence_in(target)?;
    }
    if owner_op == "events.subscribe" {
        if map.contains_key("documents") {
            return Err(invalid(
                "invalid_argument",
                "documents",
                "unknown_field",
                "protocol 3 filters a stream by graphs",
                "send the graph names as graphs",
            ));
        }
        if let Some(graphs) = map.remove("graphs") {
            map.insert("documents".into(), graphs);
        }
    }
    if matches!(owner_op.as_str(), "registry.enable" | "registry.reload")
        && let Some(operations) = map.get_mut("operations").and_then(Value::as_array_mut)
    {
        for (index, operation) in operations.iter_mut().enumerate() {
            match operation.get("fences").and_then(Value::as_str) {
                Some("graph") => operation["fences"] = json!("document"),
                Some("document") => {
                    return Err(invalid(
                        "invalid_input",
                        &format!("operations[{index}].fences"),
                        "schema/enum",
                        "protocol 3 spells an operation's fences graph or none",
                        "send fences as graph or none",
                    ));
                }
                _ => {}
            }
        }
    }
    if matches!(owner_op.as_str(), "registry.enable" | "registry.reload") {
        undescribed(&args)?;
    }
    Ok((owner_op, args))
}

/// Protocol 3 refuses a provider whose operation has an input field with no
/// description (lattice §6.1). Declarations that do not parse are left to the
/// owner, which refuses them in full.
fn undescribed(args: &Value) -> Result<(), Refusal> {
    let Ok(declarations) = cardo_core::ProviderDeclarations::from_json(args) else {
        return Ok(());
    };
    let violations = cardo_core::undescribed_arguments(&declarations);
    if violations.is_empty() {
        return Ok(());
    }
    let listed: Vec<Value> = violations
        .iter()
        .map(|v| {
            let fix = v.fix.as_ref().and_then(Value::as_str).unwrap_or_default();
            json!({"path": v.path, "rule": v.rule, "message": v.message, "fix": fix})
        })
        .collect();
    Err(refusal(
        "activation_refused",
        &format!(
            "provider {:?} declares operation input fields with no description:\n{}",
            declarations.provider,
            violations
                .iter()
                .map(|v| v.message.as_str())
                .collect::<Vec<_>>()
                .join("\n")
        ),
        json!({"violations": listed}),
    ))
}

pub(super) fn fence_in(target: &mut Value) -> Result<(), Refusal> {
    let Some(fence) = target.get_mut("fence").and_then(Value::as_object_mut) else {
        return Ok(());
    };
    let refuse = |message: &str, fix: &str| {
        Err(invalid(
            "invalid_target",
            "target.fence",
            "invalid_target",
            message,
            fix,
        ))
    };
    match fence.get("kind").and_then(Value::as_str) {
        Some("whole_graph") => {
            fence.insert("kind".into(), json!("whole_document"));
        }
        Some("whole_document") => {
            return refuse(
                "protocol 3 names this fence kind whole_graph",
                "send kind whole_graph, or node_scoped with reads",
            );
        }
        _ => {}
    }
    if fence.contains_key("document_id") {
        return refuse(
            "protocol 3 names the fence's graph `graph`",
            "send the fence a read answered, which names its graph as graph",
        );
    }
    if let Some(graph) = fence.remove("graph") {
        fence.insert("document_id".into(), graph);
    }
    Ok(())
}

fn rename(value: &mut Value, from: &str, to: &str) {
    if let Some(map) = value.as_object_mut()
        && let Some(item) = map.remove(from)
    {
        map.insert(to.into(), item);
    }
}

fn graph_key(value: &mut Value) {
    rename(value, "document_id", "graph");
}

fn fence_out(fence: &mut Value) {
    graph_key(fence);
    if fence["kind"] == "whole_document"
        || (fence.get("kind").is_none() && fence.get("revision").is_some())
    {
        fence["kind"] = json!("whole_graph");
    }
}

fn readback_out(readback: &mut Value) {
    graph_key(readback);
    if readback.get("session").is_some() && readback.get("revision").is_some() {
        readback["fence"] = json!({"kind": "whole_graph", "graph": readback["graph"],
            "session": readback["session"], "revision": readback["revision"]});
    }
    if let Some(error) = readback.get_mut("error") {
        error_out(error);
    }
}

fn receipt_out(receipt: &mut Value) {
    graph_key(receipt);
    if let Some(operation) = receipt.get("operation").and_then(Value::as_str) {
        let name = op_out(operation).into_owned();
        receipt["operation"] = json!(name);
    }
    if receipt["fence"] == "whole_document" {
        receipt["fence"] = json!("whole_graph");
    }
}

/// A reply line for the owner's operation `op`, in protocol 3's names.
pub(super) fn reply_out(op: &str, mut reply: Value) -> Value {
    if reply["ok"] == true {
        if let Some(fence) = reply.get_mut("fence") {
            fence_out(fence);
        }
        if let Some(result) = reply.get_mut("result") {
            result_out(op, result);
        }
        if let Some(receipt) = reply.get_mut("receipt").filter(|r| r.is_object()) {
            receipt_out(receipt);
        }
    } else if let Some(error) = reply.get_mut("error") {
        error_out(error);
    }
    reply
}

fn result_out(op: &str, result: &mut Value) {
    // Node edits and history commands return the receipt itself. Provider
    // output is opaque, even when it has the same fields.
    if crate::core_adapter::is_node_verb(op) || matches!(op, "document.undo" | "document.redo") {
        return receipt_out(result);
    }
    match op {
        "document.open" => fence_out(result),
        "document.close" | "document.save" | "ingest.attach" | "ingest.detach" | "ingest.wake" => {
            graph_key(result)
        }
        "document.inspect" => readback_out(result),
        "document.query" | "query.subscribe" => {
            if let Some(fence) = result.get_mut("fence") {
                fence_out(fence);
            }
        }
        "resync" => {
            rename(result, "documents", "graphs");
            if let Some(jobs) = result.get_mut("jobs").and_then(Value::as_array_mut) {
                jobs.iter_mut().for_each(job_out);
            }
            if let Some(graphs) = result.get_mut("graphs").and_then(Value::as_object_mut) {
                graphs.values_mut().for_each(readback_out);
            }
        }
        "ingest.status" => {
            graph_key(result);
            if let Some(bindings) = result.get_mut("bindings").and_then(Value::as_array_mut) {
                bindings.iter_mut().for_each(graph_key);
            }
        }
        _ => {}
    }
}

/// A stream line (`{"event"}` or `{"diff"}`) in protocol 3's names.
pub(super) fn line_out(mut line: Value) -> Value {
    if let Some(event) = line.get_mut("event") {
        event_out(event);
    } else if let Some(fence) = line
        .get_mut("diff")
        .and_then(|diff| diff.get_mut("fence"))
        .filter(|fence| fence.is_object())
    {
        fence_out(fence);
    }
    line
}

fn job_out(job: &mut Value) {
    graph_key(job);
    if let Some(row) = job.as_object_mut() {
        row.remove("current");
    }
}

fn event_out(event: &mut Value) {
    let kind = event["kind"].as_str().unwrap_or("").to_owned();
    let kind = match kind.strip_prefix("document.") {
        Some(rest) => format!("graph.{rest}"),
        None => kind,
    };
    event["kind"] = json!(kind);
    graph_key(event);
    rename(event, "document", "readback");
    if let Some(readback) = event.get_mut("readback").filter(|r| r.is_object()) {
        readback_out(readback);
    }
    if let Some(job) = event.get_mut("job").filter(|j| j.is_object()) {
        job_out(job);
    }
    let Some(detail) = event.get_mut("detail").filter(|d| d.is_object()) else {
        return;
    };
    match kind.as_str() {
        "receipt" => receipt_out(detail),
        "result.settled" => {
            if let Some(outcome) = detail
                .get_mut("Command")
                .and_then(Value::as_object_mut)
                .and_then(|command| command.values_mut().next())
                && let Some(failure) = outcome.get_mut("failure")
            {
                error_out(failure);
            }
        }
        _ => graph_key(detail),
    }
}

/// A refusal's `{code, message, details}` in protocol 3's names, every
/// violation with its fix.
pub(super) fn error_out(error: &mut Value) {
    let named_no_graph = error["code"] == "document_id_required";
    let code = error["code"]
        .as_str()
        .map(code_out)
        .unwrap_or("")
        .to_owned();
    error["code"] = json!(code);
    if named_no_graph {
        let message = "the operation works on a graph and the request names none";
        error["message"] = json!(message);
        error["details"] = json!({"violations": [{
            "path": "args.graph", "rule": "graph_required", "message": message,
            "fix": "put the graph's name in the request's args, beside the operation's own: {\"op\": \"NAME\", \"args\": {\"graph\": \"GRAPH\"}}; the resync operation lists the open graphs"
        }]});
    }
    if code == "target_required" {
        let message = "a write to a graph presents the fence returned by a read of that graph";
        error["message"] = json!(message);
        error["details"] = json!({"violations": [{
            "path": "target.fence", "rule": "target_required", "message": message,
            "fix": "read the graph with graph.query (or any read of it), then send the returned fence as args.target.fence"
        }]});
    }
    if code == "stale_revision" {
        let graph = error["message"].as_str().unwrap_or("");
        if let Some(violation) = error["details"]["violations"]
            .as_array()
            .and_then(|items| items.iter().find(|v| v["rule"] == "stale_revision"))
            && let Some(message) = violation["message"].as_str()
        {
            let sentence = format!("Graph {graph:?}: {}.", words(message).trim_end_matches('.'));
            error["message"] = json!(sentence);
            if let Some(items) = error["details"]["violations"].as_array_mut() {
                for violation in items.iter_mut().filter(|v| v["rule"] == "stale_revision") {
                    violation["message"] = json!(sentence);
                }
            }
        }
    }

    complete_error(error);
    if let Some(message) = error["message"].as_str() {
        if structured(message) {
            contract_violation(&code, "", "", "a provider put structured data in message");
        }
        let message = words_in_message(message);
        error["message"] = json!(message);
    }
    let Some(details) = error.get_mut("details").filter(|d| d.is_object()) else {
        return;
    };
    graph_key(details);
    if let Some(fence) = details.get_mut("fence").filter(|f| f.is_object()) {
        fence_out(fence);
    }
    if let Some(violations) = details.get_mut("violations").and_then(Value::as_array_mut) {
        for violation in violations {
            violation_out(&code, violation);
        }
    }
}

/// Complete raw host and framing refusals as well as owner refusals. This
/// step is idempotent: held results and immediate replies share it.
pub(super) fn complete_reply(reply: &mut Value, op: Option<&str>) {
    if let Some(error) = reply.get_mut("error") {
        complete_error(error);
    }
    if matches!(op, Some("kernel.health" | "kernel.status"))
        && let Some(feeds) = reply["result"]
            .get_mut("feeds")
            .and_then(Value::as_array_mut)
    {
        feeds.iter_mut().for_each(graph_key);
    }
}

fn complete_error(error: &mut Value) {
    let code = error["code"]
        .as_str()
        .unwrap_or("invalid_argument")
        .to_owned();
    if !error["details"].is_object() {
        error["details"] = json!({});
    }
    if let Some(violations) = error["details"]
        .as_object_mut()
        .unwrap()
        .remove(crate::core_adapter::OUTPUT_VIOLATIONS)
    {
        error["details"]["violations"] = violations;
    }
    match code.as_str() {
        "input_schema" => {
            error["message"] = json!("The arguments do not satisfy the operation's input schema.")
        }
        "output_schema" => {
            error["message"] =
                json!("The handler result does not satisfy the operation's output schema.")
        }
        _ => {}
    }
    let message = error["message"]
        .as_str()
        .unwrap_or("The request was refused.")
        .to_owned();
    if !error["details"]["violations"]
        .as_array()
        .is_some_and(|v| !v.is_empty())
    {
        error["details"]["violations"] = json!([{
            "path": "", "rule": code, "message": message
        }]);
    }
    for violation in error["details"]["violations"].as_array_mut().unwrap() {
        if !violation.is_object() {
            *violation = json!({"path":"", "rule":code, "message":message});
        }
        let map = violation.as_object_mut().unwrap();
        map.entry("path").or_insert(json!(""));
        map.entry("rule").or_insert(json!(code));
        map.entry("message").or_insert(json!(message));
        violation_out(&code, violation);
    }
}

/// Only identifiers change in a message: the owner's op names, codes and
/// `document_id`. Its prose is left alone.
fn words_in_message(message: &str) -> String {
    let mut message = message.replace("document_id", "graph");
    for (name, owner) in OPS {
        message = message.replace(owner, name);
    }
    for (owner, name) in CODES {
        message = message.replace(owner, name);
    }
    message.replace("whole_document", "whole_graph")
}

fn path_out(path: &str) -> String {
    for prefix in ["document_id", "target.fence.document_id"] {
        if let Some(rest) = path.strip_prefix(prefix)
            && (rest.is_empty() || rest.starts_with(['.', '[']))
        {
            return format!("{}{rest}", prefix.replace("document_id", "graph"));
        }
    }
    path.to_owned()
}

fn violation_out(code: &str, violation: &mut Value) {
    let Some(map) = violation.as_object_mut() else {
        return;
    };
    let path = path_out(map.get("path").and_then(Value::as_str).unwrap_or(""));
    let rule = code_out(map.get("rule").and_then(Value::as_str).unwrap_or("")).to_owned();
    if map
        .get("message")
        .and_then(Value::as_str)
        .is_some_and(structured)
    {
        contract_violation(
            code,
            &rule,
            &path,
            "a provider put structured data in message",
        );
    }
    let fix = fix(code, &rule, &path, map.get("fix"));
    map.insert("path".into(), json!(path));
    map.insert("rule".into(), json!(rule));
    map.insert("fix".into(), json!(fix));
}

/// Whether cardo, not a provider, raised a violation with this rule.
fn cardo_rule(code: &str, rule: &str) -> bool {
    code == "activation_refused"
        || rule.starts_with("schema/")
        || ERRORS.iter().any(|(known, _)| known == rule)
        || (code != "edit_rejected" && ERRORS.iter().any(|(known, _)| known == code))
}

/// A violation's fix sentence: one sentence saying what to send instead.
fn fix(code: &str, rule: &str, path: &str, advisory: Option<&Value>) -> String {
    let compact = |value: &Value| match value {
        Value::String(text) => text.clone(),
        Value::Array(items) => items
            .iter()
            .map(|item| {
                item.as_str()
                    .map_or_else(|| item.to_string(), str::to_owned)
            })
            .collect::<Vec<_>>()
            .join(", "),
        other => other.to_string(),
    };
    let field = if path.is_empty() { "the value" } else { path };
    match advisory {
        Some(Value::String(text)) if !text.is_empty() => return text.clone(),
        Some(Value::Object(advice)) => {
            let used = advice.get("use");
            match (rule, used) {
                ("stale_revision", Some(revision)) => {
                    return format!(
                        "present revision {} from a fresh read of the graph",
                        compact(revision)
                    );
                }
                ("stale_session", Some(session)) => {
                    return format!(
                        "present session {} from a fresh read of the graph",
                        compact(session)
                    );
                }
                ("natural_key_conflict", Some(existing)) => {
                    let key = advice
                        .get("key")
                        .map(|key| format!(" (key {key})"))
                        .unwrap_or_default();
                    return format!(
                        "address the existing node {}{key}, or give this node another key",
                        compact(existing)
                    );
                }
                (_, Some(used)) => return format!("use {} for {field}", compact(used)),
                _ => {}
            }
            if let Some(expected) = advice.get("expected") {
                return match expected {
                    Value::Array(_) => format!("send {field} as one of {}", compact(expected)),
                    Value::Object(schema) => match (schema.get("kind"), schema.get("values")) {
                        (_, Some(values)) => {
                            format!("send {field} as one of {}", compact(values))
                        }
                        (Some(kind), None) if *kind == "file_in" || *kind == "file_out" => {
                            format!(
                                "send {field} as {{\"path\": <an absolute path on the kernel's filesystem>}}"
                            )
                        }
                        (Some(kind), None) if *kind == "map" => {
                            format!("send {field} as an object of string keys")
                        }
                        (Some(kind), None) => format!("send {field} as a {}", compact(kind)),
                        _ => format!("send {field} as {}", compact(expected)),
                    },
                    _ => format!("send {field} as {}", compact(expected)),
                };
            }
        }
        _ => {}
    }
    match rule {
        "malformed_request" => return "send one JSON object with id, op and object-valued args on each line".into(),
        "invalid_input" | "input_schema" => return "send arguments matching the operation's input schema in registry.discover".into(),
        "output_schema" => return "correct the handler to return its declared output schema before calling it again".into(),
        "invalid_target" => return "use the operation's declared fence mode and the fence returned by a read of its graph".into(),
        "unknown_declaration" => return "use an operation, type or edit kind listed by registry.discover".into(),
        "activation_refused" => return "correct the declaration fields named by these violations before enabling the provider".into(),
        "graph_unknown" => return "open the graph before addressing it, or name an open graph from kernel.status".into(),
        "graph_open" => return "use the already open graph or choose an unused graph name".into(),
        "stale_revision" | "stale_session" | "stale_read" => return "read the graph again, reconcile the changes and present the fresh fence".into(),
        "history_unavailable" => return "read the graph's history and choose an available undo or redo step".into(),
        "edit_rejected" => return "send an edit matching a declared edit kind and addressing a live node".into(),
        "edit_refused" => return "use the node type's declared product operation instead of a generic node operation".into(),
        "node_missing" | "unknown_target" => return "read the graph and address a live node by its returned id or natural key".into(),
        "node_type_mismatch" => return "preserve the existing node's type or create another node with a fresh id".into(),
        "not_attachable" => return "choose a live node whose type declares an attachable in registry.discover".into(),
        "resource_unavailable" => return "read the resource's current availability and restore its attachment prerequisites".into(),
        "save_mode" => return "open an explicit-save graph before saving it".into(),
        "unsaved_changes" => return "save the graph first, or send discard: true to drop its unsaved changes".into(),
        "save_path_required" => return "supply an absolute writable path for the saved graph".into(),
        "source_unknown" => return "subscribe to a source listed by registry.discover".into(),
        "cancelled" => return "read back the command outcome before deciding whether another command is needed".into(),
        "idempotency_uncertain" => return "reconcile the effect with its owner; this key cannot execute the operation again".into(),
        "owner_unavailable" => return "wait for the owner to become available and reconcile any accepted work before sending more".into(),
        "projection_read_only" => return "send source changes through the graph's declared ingest binding".into(),
        "graph_read_only" => return "send changes through the kernel's writer; this graph refuses wire writes".into(),
        "stop_unsupported" => return "stop the enclosing application using its declared lifecycle control".into(),
        "invalid_argument" if code == "invalid_argument" => return "send args as an object containing only the operation's declared fields; unfenced operations take no graph or target".into(),
        "schema/unknown_field" => return format!("remove {field}; the schema does not declare it"),
        "schema/required" => return format!("send {field}; the schema requires it"),
        _ => {}
    }
    if !cardo_rule(code, rule) {
        contract_violation(code, rule, path, "a provider violation carries no fix");
        return "read the operation's declaration and the current state, then correct the refused request".into();
    }
    let advice = ERRORS
        .iter()
        .find(|(known, _)| known == rule)
        .or_else(|| ERRORS.iter().find(|(known, _)| known == code))
        .map(|(_, description)| description.as_str());
    match advice.and_then(|description| description.rsplit_once("; ")) {
        Some((_, fix)) => fix.to_owned(),
        None => format!("correct {field} so it satisfies {rule}, then send the request again"),
    }
}

/// A message that is a JSON object or array: structured data a provider may
/// not carry there (lattice §6.2).
fn structured(message: &str) -> bool {
    let text = message.trim();
    (text.starts_with('{') || text.starts_with('['))
        && serde_json::from_str::<Value>(text).is_ok_and(|v| v.is_object() || v.is_array())
}

/// The kernel log's line for a provider that broke lattice §6.2's refusal
/// contract.
fn contract_violation(code: &str, rule: &str, path: &str, reason: &str) {
    perf::emit_log(json!({
        "ts": crate::clock::format_rfc3339(crate::clock::millis(std::time::SystemTime::now())),
        "level": "warn", "component": "wire", "event": "provider_contract_violation",
        "data": {"code": code, "rule": rule, "path": path, "reason": reason}
    }));
}

/// `registry.discover`'s result, from the owner's catalog. The card's inputs
/// the owner adds for protocol 3 (`guides`, `graphs`) are not discovery keys.
pub(super) fn discovery_out(mut catalog: Value) -> Value {
    let Some(map) = catalog.as_object_mut() else {
        return catalog;
    };
    map.remove("wire");
    map.remove("__pending_programs");
    map.remove("guides");
    map.remove("graphs");
    map.remove("unavailable");
    map.remove("graphs_directory");
    map.insert(
        "protocol".into(),
        json!({"major": super::PROTOCOL.0, "minor": super::PROTOCOL.1}),
    );
    if let Some(kinds) = map.get_mut("fence_kinds").and_then(Value::as_array_mut) {
        for kind in kinds.iter_mut().filter(|kind| *kind == "whole_document") {
            *kind = json!("whole_graph");
        }
    }
    let per = |ring: &mut Value| {
        if ring["per"] == "document" {
            ring["per"] = json!("graph");
        }
    };
    if let Some(ring) = map.get_mut("ring") {
        per(ring);
    }
    if let Some(sources) = map.get_mut("sources").and_then(Value::as_array_mut) {
        for source in sources {
            if let Some(retention) = source.get_mut("retention") {
                per(retention);
            }
        }
    }
    if let Some(operations) = map.get_mut("operations").and_then(Value::as_array_mut) {
        for operation in operations.iter_mut() {
            if operation["fences_on"] == "document" {
                operation["fences_on"] = json!("graph");
            }
            if operation["provider"] != "cardo" {
                continue;
            }
            let name = op_out(operation["name"].as_str().unwrap_or("")).into_owned();
            operation["name"] = json!(name);
            if let Some(description) = operation["description"].as_str() {
                let description = words(description);
                operation["description"] = json!(description);
            }
            for schema in ["input", "output"] {
                if let Some(schema) = operation.get_mut(schema) {
                    schema_out(schema);
                }
            }
            if name == "registry.discover" {
                operation["description"] = json!(DISCOVER_DESCRIPTION);
                operation["input"] = discover_input();
            }
        }
        operations.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    }
    if let Some(errors) = map.get_mut("errors").and_then(Value::as_array_mut) {
        errors.retain(|error| error["provider"] != "cardo");
        errors.extend(ERRORS.iter().map(|(code, description)| {
            json!({"code": code, "provider": "cardo", "description": description})
        }));
        errors.sort_by(|a, b| {
            (a["code"].as_str(), a["provider"].as_str())
                .cmp(&(b["code"].as_str(), b["provider"].as_str()))
        });
    }
    catalog
}

const DISCOVER_DESCRIPTION: &str = "every declaration this owner answers. One argument narrows it \
     to one operation, type or guide, the changes since a generation, or the card";

/// Protocol 3's narrow reads (wire v3 §4.1); at most one is sent, but for
/// `module` beside `card: true` (3.11).
fn discover_input() -> Value {
    let name = |what: &str| json!({"kind": "string", "nonblank": true, "description": what});
    json!({"kind": "object", "fields": {
        "operation": name("answer this one operation's entry"),
        "type": name("answer this one node type's entry"),
        "guide": name("answer this one guide's text"),
        "since": {"kind": "integer", "minimum": 0.0,
                  "description": "answer what was added, changed and removed since this generation"},
        "card": {"kind": "json",
                 "description": "true answers this owner's card; \"base\" answers the base card"},
        "module": name("beside card: true, answer this one module's card"),
    }})
}

/// A built-in's top-level object schema with its graph fields renamed.
fn schema_out(schema: &mut Value) {
    let renames = [("document_id", "graph"), ("documents", "graphs")];
    if let Some(fields) = schema.get_mut("fields").and_then(Value::as_object_mut) {
        let renamed: Map<String, Value> = std::mem::take(fields)
            .into_iter()
            .map(|(key, value)| {
                let key = renames
                    .iter()
                    .find(|(from, _)| *from == key)
                    .map_or(key.clone(), |(_, to)| (*to).to_owned());
                (key, value)
            })
            .collect();
        *fields = renamed;
    }
    if let Some(required) = schema.get_mut("required").and_then(Value::as_array_mut) {
        for name in required.iter_mut() {
            if let Some((_, to)) = renames.iter().find(|(from, _)| *name == *from) {
                *name = json!(to);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ERRORS;
    use std::collections::BTreeSet;

    /// `cardo.operations` is the Python package's copy of the base refusal
    /// codes: each needs a named class and a row in its `ERRORS`.
    #[test]
    fn the_python_package_names_every_base_refusal_code() {
        let table = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../cardo-execution/python/cardo/operations.py"
        ))
        .expect("cardo.operations");
        let quoted = |line: &str| line.split('\'').nth(1).map(str::to_owned);
        let classes: BTreeSet<_> = table
            .lines()
            .filter(|line| line.starts_with("    code = '"))
            .filter_map(quoted)
            .collect();
        let rows: BTreeSet<_> = table
            .lines()
            .skip_while(|line| !line.starts_with("ERRORS = {"))
            .filter(|line| line.starts_with("    '"))
            .filter_map(quoted)
            .collect();
        let kernel: BTreeSet<_> = ERRORS.iter().map(|(code, _)| code.clone()).collect();
        for (part, python) in [("classes", &classes), ("ERRORS", &rows)] {
            assert_eq!(
                (
                    kernel.difference(python).collect::<Vec<_>>(),
                    python.difference(&kernel).collect::<Vec<_>>()
                ),
                (vec![], vec![]),
                "cardo.operations {part}: (missing, not in the kernel); edit \
                 crates/cardo-execution/python/cardo/operations.py to match"
            );
        }
    }
}
