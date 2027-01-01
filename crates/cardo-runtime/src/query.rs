//! Filter, projection, order and paging for the wire's `document.query` and
//! `query.subscribe` (`docs/cardo-wire-v3.md` §10). Both verbs read an owner
//! snapshot's node list; this module turns a node list into rows.
//!
//! A path is dotted: `domain.<attr>` reads the node's domain attributes and
//! anything else reads its payload. `order` also takes `id` and `revision`.
//! Ordering compares by JSON type rank (`bool < number < string < array <
//! object`) then value, puts `null`/absent last in either direction, and
//! breaks ties by id ascending, so a page sequence is total.

use crate::service::GraphReadback;
use cardo_core::graph_data::Node;
use serde_json::{Map, Value, json};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};

pub(crate) const DEFAULT_LIMIT: usize = 200;
pub(crate) const MAX_ROWS: usize = 5000;

/// A refusal: code, message and details.
#[derive(Debug, PartialEq)]
pub(crate) struct Failure {
    pub code: String,
    pub message: String,
    pub details: Value,
}

fn failure(code: &str, message: impl Into<String>) -> Failure {
    Failure {
        code: code.into(),
        message: message.into(),
        details: json!({}),
    }
}

/// The row filter both verbs share.
#[derive(Debug, Clone)]
pub(crate) struct Filter {
    pub graph_id: String,
    type_name: Option<String>,
    conditions: BTreeMap<String, Value>,
    fields: Vec<String>,
}

/// `document.query`'s paging arguments.
#[derive(Debug, Clone)]
pub(crate) struct Page {
    order: Vec<(String, bool)>,
    limit: usize,
    after: Option<String>,
}

/// Parses `document.query` (`subscribe == false`) or `query.subscribe`
/// arguments. A fence refuses `invalid_target`; anything else unknown or
/// misshapen refuses `invalid_argument`.
pub(crate) fn parse(arguments: &Value, subscribe: bool) -> Result<(Filter, Page), Failure> {
    let invalid = |message: &str| failure("invalid_argument", message);
    let args = arguments
        .as_object()
        .ok_or_else(|| invalid("args must be an object"))?;
    if args.contains_key("target") {
        return Err(failure(
            "invalid_target",
            "a query reads; it takes no fence",
        ));
    }
    let allowed: &[&str] = if subscribe {
        &["document_id", "type", "where", "fields"]
    } else {
        &[
            "document_id",
            "type",
            "where",
            "fields",
            "order",
            "limit",
            "after",
        ]
    };
    if let Some(key) = args.keys().find(|key| !allowed.contains(&key.as_str())) {
        return Err(invalid(&format!("unknown argument {key:?}")));
    }
    let graph_id = args
        .get("document_id")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid("graph is a string"))?
        .to_owned();
    let type_name = match args.get("type") {
        None => None,
        Some(Value::String(name)) => Some(name.clone()),
        Some(_) => return Err(invalid("type is a node type name")),
    };
    let conditions = match args.get("where") {
        None => BTreeMap::new(),
        Some(Value::Object(pairs)) => pairs
            .iter()
            .map(|(path, value)| (path.clone(), value.clone()))
            .collect(),
        Some(_) => return Err(invalid("where is an object of path: value")),
    };
    let strings = |value: &Value| -> Option<Vec<String>> {
        value
            .as_array()?
            .iter()
            .map(|item| item.as_str().map(str::to_owned))
            .collect()
    };
    let fields = match args.get("fields") {
        None => vec![],
        Some(value) => strings(value).ok_or_else(|| invalid("fields is an array of paths"))?,
    };
    let order = match args.get("order") {
        None => vec![("id".to_owned(), false)],
        Some(Value::Array(keys)) => keys
            .iter()
            .map(|key| {
                let key = key.as_object().filter(|key| {
                    key.keys()
                        .all(|name| matches!(name.as_str(), "field" | "dir"))
                })?;
                let field = key.get("field")?.as_str()?.to_owned();
                let desc = match key.get("dir").map(Value::as_str) {
                    None | Some(Some("asc")) => false,
                    Some(Some("desc")) => true,
                    _ => return None,
                };
                Some((field, desc))
            })
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| invalid("order is [{field, dir: asc|desc}]"))?,
        Some(_) => return Err(invalid("order is [{field, dir: asc|desc}]")),
    };
    let limit = match args.get("limit") {
        None => DEFAULT_LIMIT,
        Some(value) => match value.as_u64() {
            Some(limit) if limit >= 1 && limit <= MAX_ROWS as u64 => limit as usize,
            _ => return Err(invalid(&format!("limit is 1..={MAX_ROWS}"))),
        },
    };
    let after = match args.get("after") {
        None => None,
        Some(Value::String(token)) => Some(token.clone()),
        Some(_) => return Err(invalid("after is the next token of a previous page")),
    };
    Ok((
        Filter {
            graph_id,
            type_name,
            conditions,
            fields,
        },
        Page {
            order,
            limit,
            after,
        },
    ))
}

/// The readback's nodes and declarations, or the graph's own error.
struct Readable<'a> {
    nodes: &'a [Value],
    node_types: Option<BTreeSet<&'a str>>,
    hierarchies: Option<Vec<String>>,
}

fn readable(readback: &GraphReadback) -> Result<Readable<'_>, Failure> {
    let authored = readback.authored.as_ref().map_err(|error| Failure {
        code: error.code.clone(),
        message: error.message.clone(),
        details: error.details.clone(),
    })?;
    let names = |key: &str| -> Option<Vec<&str>> {
        authored
            .get(key)?
            .as_array()?
            .iter()
            .map(Value::as_str)
            .collect()
    };
    Ok(Readable {
        nodes: authored
            .get("nodes")
            .and_then(Value::as_array)
            .map_or(&[], Vec::as_slice),
        node_types: names("node_types").map(|names| names.into_iter().collect()),
        hierarchies: names("hierarchies")
            .map(|names| names.into_iter().map(str::to_owned).collect()),
    })
}

/// The hierarchies a snapshot declares, which every row reports `links`
/// for. `None` when the adapter does not declare them; a row then reports
/// the hierarchies its node is placed in.
pub(crate) fn hierarchies(readback: &GraphReadback) -> Option<Vec<String>> {
    readable(readback).ok()?.hierarchies
}

pub(crate) fn fence(readback: &GraphReadback) -> Value {
    // An adapter may spell its outward read fence differently. Keep
    // the typed owner identity as the paging authority; this is output only.
    if let Some(fence) = readback
        .authored
        .as_ref()
        .ok()
        .and_then(|authored| authored.get("wire_fence"))
        .filter(|fence| fence.is_object())
    {
        return fence.clone();
    }
    json!({"document_id": readback.graph_id, "session": readback.session_token,
           "revision": readback.revision})
}

fn walk<'a>(mut value: &'a Value, path: &str) -> Option<&'a Value> {
    for segment in path.split('.') {
        value = value.as_object()?.get(segment)?;
    }
    Some(value)
}

fn lookup<'a>(node: &'a Value, path: &str) -> Option<&'a Value> {
    find(node.get("payload"), node.get("domain_attributes"), path)
}

fn find<'a>(
    payload: Option<&'a Value>,
    domain: Option<&'a Value>,
    path: &str,
) -> Option<&'a Value> {
    match path.strip_prefix("domain.") {
        Some(rest) => walk(domain?, rest),
        None => walk(payload?, path),
    }
}

fn sort_key<'a>(node: &'a Value, field: &str) -> Option<&'a Value> {
    match field {
        "id" => node.get("id"),
        "revision" => node.get("updated_revision"),
        path => lookup(node, path),
    }
    .filter(|value| !value.is_null())
}

fn rank(value: &Value) -> u8 {
    match value {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Number(_) => 2,
        Value::String(_) => 3,
        Value::Array(_) => 4,
        Value::Object(_) => 5,
    }
}

fn compare_values(a: &Value, b: &Value) -> Ordering {
    rank(a).cmp(&rank(b)).then_with(|| match (a, b) {
        (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
        // A total order, which `sort_by` requires and may panic without:
        // by value as a float, then integers that round to the same float
        // exactly, after a float of that value.
        (Value::Number(a), Value::Number(b)) => {
            let float = |n: &serde_json::Number| n.as_f64().unwrap_or_default();
            let exact = |n: &serde_json::Number| {
                n.as_i64()
                    .map(i128::from)
                    .or_else(|| n.as_u64().map(i128::from))
            };
            float(a)
                .total_cmp(&float(b))
                .then_with(|| exact(a).cmp(&exact(b)))
        }
        (Value::String(a), Value::String(b)) => a.cmp(b),
        _ => a.to_string().cmp(&b.to_string()),
    })
}

fn compare_nodes(a: &Value, b: &Value, order: &[(String, bool)]) -> Ordering {
    for (field, desc) in order {
        let ordering = match (sort_key(a, field), sort_key(b, field)) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => Ordering::Greater,
            (Some(_), None) => Ordering::Less,
            (Some(a), Some(b)) if *desc => compare_values(b, a),
            (Some(a), Some(b)) => compare_values(a, b),
        };
        if ordering != Ordering::Equal {
            return ordering;
        }
    }
    let id = |node: &Value| node.get("id").and_then(Value::as_str).map(str::to_owned);
    id(a).cmp(&id(b))
}

impl Filter {
    pub(crate) fn matches(&self, node: &Value) -> bool {
        self.admits(
            node.get("type").and_then(Value::as_str),
            node.get("payload"),
            node.get("domain_attributes"),
        )
    }

    /// [`matches`](Self::matches) for a node that isn't serialised.
    pub(crate) fn matches_node(&self, node: &Node) -> bool {
        self.admits(
            Some(&node.type_name),
            Some(&node.payload),
            Some(&node.domain_attributes),
        )
    }

    fn admits(
        &self,
        type_name: Option<&str>,
        payload: Option<&Value>,
        domain: Option<&Value>,
    ) -> bool {
        self.type_name
            .as_ref()
            .is_none_or(|name| type_name == Some(name))
            && self
                .conditions
                .iter()
                .all(|(path, value)| find(payload, domain, path) == Some(value))
    }

    fn project(&self, payload: &Value) -> Value {
        if self.fields.is_empty() {
            return payload.clone();
        }
        let mut projected = Value::Object(Map::new());
        for path in &self.fields {
            let Some(value) = walk(payload, path) else {
                continue;
            };
            let mut slot = &mut projected;
            let segments: Vec<_> = path.split('.').collect();
            for segment in &segments[..segments.len() - 1] {
                slot = slot
                    .as_object_mut()
                    .expect("built as objects")
                    .entry(*segment)
                    .or_insert_with(|| Value::Object(Map::new()));
            }
            slot.as_object_mut()
                .expect("built as objects")
                .insert(segments[segments.len() - 1].into(), value.clone());
        }
        projected
    }

    pub(crate) fn row(&self, node: &Value, hierarchies: Option<&[String]>) -> Value {
        let placed = node.get("hierarchies").and_then(Value::as_object);
        let link = |name: &str| {
            let link = placed.and_then(|placed| placed.get(name));
            json!({"parent": link.and_then(|link| link.get("parent")).cloned().unwrap_or(Value::Null),
                   "order": link.and_then(|link| link.get("order")).cloned().unwrap_or(Value::Null)})
        };
        let links: Map<String, Value> = match hierarchies {
            Some(names) => names
                .iter()
                .map(|name| (name.clone(), link(name)))
                .collect(),
            None => placed
                .into_iter()
                .flat_map(Map::keys)
                .map(|name| (name.clone(), link(name)))
                .collect(),
        };
        let domain = match node.get("domain_attributes") {
            Some(Value::Object(domain)) => Value::Object(domain.clone()),
            _ => json!({}),
        };
        json!({
            "id": node.get("id"),
            "type": node.get("type"),
            "revision": node.get("updated_revision"),
            "payload": self.project(node.get("payload").unwrap_or(&Value::Null)),
            "domain": domain,
            "links": links,
        })
    }

    /// Every matching row of `readback`, by id. `hierarchies` comes from the
    /// snapshot the filter was first checked against.
    pub(crate) fn rows(
        &self,
        readback: &GraphReadback,
        hierarchies: Option<&[String]>,
    ) -> Result<BTreeMap<String, Value>, Failure> {
        let readable = readable(readback)?;
        Ok(readable
            .nodes
            .iter()
            .filter(|node| self.matches(node))
            .map(|node| {
                let id = node.get("id").and_then(Value::as_str).unwrap_or_default();
                (id.to_owned(), self.row(node, hierarchies))
            })
            .collect())
    }

    /// Refuses a `type` that the snapshot does not declare.
    pub(crate) fn check(&self, readback: &GraphReadback) -> Result<(), Failure> {
        let readable = readable(readback)?;
        match (&self.type_name, &readable.node_types) {
            (Some(name), Some(types)) if !types.contains(name.as_str()) => Err(failure(
                "unknown_declaration",
                format!("node type {name:?} is not declared"),
            )),
            _ => Ok(()),
        }
    }

    fn digest(&self, page: &Page) -> String {
        let canonical = json!({
            "document_id": self.graph_id, "type": self.type_name,
            "where": self.conditions, "fields": self.fields,
            "order": page.order, "limit": page.limit,
        });
        let mut hasher = DefaultHasher::new();
        canonical.to_string().hash(&mut hasher);
        format!("{:016x}", hasher.finish())
    }
}

fn hex(text: &str) -> String {
    text.bytes().map(|byte| format!("{byte:02x}")).collect()
}

fn unhex(text: &str) -> Option<String> {
    let bytes = (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(text.get(at..at + 2)?, 16).ok())
        .collect::<Option<Vec<_>>>()?;
    String::from_utf8(bytes).ok()
}

/// `document.query`'s result: one page of rows read at `readback`'s fence.
pub(crate) fn query(
    filter: &Filter,
    page: &Page,
    readback: &GraphReadback,
    cursor: u64,
) -> Result<Value, Failure> {
    filter.check(readback)?;
    let readable = readable(readback)?;
    let fence = fence(readback);
    let digest = filter.digest(page);
    let offset = match &page.after {
        None => 0,
        Some(token) => {
            let state = token
                .strip_prefix("p:")
                .and_then(unhex)
                .and_then(|text| serde_json::from_str::<Value>(&text).ok())
                .filter(|state| state["h"] == json!(digest))
                .ok_or_else(|| {
                    failure(
                        "invalid_argument",
                        "after is the next token of a previous page with the same \
                         type, where, fields, order and limit",
                    )
                })?;
            if state["s"] != json!(readback.session_token) || state["r"] != json!(readback.revision)
            {
                return Err(Failure {
                    code: "stale_page".into(),
                    message: "the document moved since the previous page; restart".into(),
                    details: json!({"fence": fence}),
                });
            }
            state["o"].as_u64().unwrap_or_default() as usize
        }
    };
    let mut matched: Vec<&Value> = readable
        .nodes
        .iter()
        .filter(|node| filter.matches(node))
        .collect();
    matched.sort_by(|a, b| compare_nodes(a, b, &page.order));
    let end = matched.len().min(offset.saturating_add(page.limit));
    let rows: Vec<Value> = matched
        .get(offset..end)
        .unwrap_or_default()
        .iter()
        .map(|node| filter.row(node, readable.hierarchies.as_deref()))
        .collect();
    let next = (end < matched.len()).then(|| {
        let state =
            json!({"s": readback.session_token, "r": readback.revision, "h": digest, "o": end});
        format!("p:{}", hex(&state.to_string()))
    });
    let mut result = json!({"fence": fence, "cursor": cursor, "rows": rows, "next": next});
    // A rebuildable graph's flag (projections v1 §5).
    if let Ok(authored) = &readback.authored
        && let Some(flag) = authored.get("bootstrapping")
    {
        result["bootstrapping"] = flag.clone();
    }
    Ok(result)
}

/// What changed between two row sets: rows created or changed (`upsert`)
/// and ids that left (`remove`).
pub(crate) fn diff(
    before: &BTreeMap<String, Value>,
    after: &BTreeMap<String, Value>,
) -> (Vec<Value>, Vec<String>) {
    let upsert = after
        .iter()
        .filter(|(id, row)| before.get(*id) != Some(row))
        .map(|(_, row)| row.clone())
        .collect();
    let remove = before
        .keys()
        .filter(|id| !after.contains_key(*id))
        .cloned()
        .collect();
    (upsert, remove)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: &str, type_name: &str, revision: u64, payload: Value) -> Value {
        json!({"id": id, "type": type_name, "updated_revision": revision, "created_revision": 1,
               "payload": payload, "domain_attributes": {}, "hierarchies": {}})
    }

    fn readback(revision: u64, nodes: Vec<Value>) -> GraphReadback {
        GraphReadback {
            persistence: None,
            history: None,
            extent: crate::service::ReadbackExtent::Full,
            graph_id: "d-1".into(),
            session_token: "s-1".into(),
            revision,
            authored: Ok(json!({"nodes": nodes, "node_types": ["metric", "ledger"],
                                "hierarchies": ["tree"]})),
            current: true,
        }
    }

    fn metrics() -> Vec<Value> {
        vec![
            node(
                "m-1",
                "metric",
                3,
                json!({"value": {"name": "loc", "n": 9}}),
            ),
            node(
                "m-2",
                "metric",
                4,
                json!({"value": {"name": "loc", "n": 10}}),
            ),
            node(
                "m-3",
                "metric",
                5,
                json!({"value": {"name": "files", "n": 2}}),
            ),
            node("l-1", "ledger", 6, json!({"value": {"name": "loc"}})),
        ]
    }

    fn run(args: Value, readback: &GraphReadback) -> Result<Value, Failure> {
        let (filter, page) = parse(&args, false)?;
        query(&filter, &page, readback, 7)
    }

    fn ids(result: &Value) -> Vec<&str> {
        result["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["id"].as_str().unwrap())
            .collect()
    }

    #[test]
    fn no_filter_returns_every_row_by_id_with_the_fence() {
        let result = run(json!({"document_id": "d-1"}), &readback(12, metrics())).unwrap();
        assert_eq!(ids(&result), ["l-1", "m-1", "m-2", "m-3"]);
        assert_eq!(
            result["fence"],
            json!({"document_id": "d-1", "session": "s-1", "revision": 12})
        );
        assert_eq!(result["cursor"], 7);
        assert_eq!(result["next"], Value::Null);
        assert_eq!(
            result["rows"][1],
            json!({"id": "m-1", "type": "metric", "revision": 3,
                   "payload": {"value": {"name": "loc", "n": 9}}, "domain": {},
                   "links": {"tree": {"parent": null, "order": null}}})
        );
    }

    #[test]
    fn type_where_and_fields_filter_and_project() {
        let result = run(
            json!({"document_id": "d-1", "type": "metric", "where": {"value.name": "loc"},
                   "fields": ["value.n", "value.missing"]}),
            &readback(12, metrics()),
        )
        .unwrap();
        assert_eq!(ids(&result), ["m-1", "m-2"]);
        assert_eq!(result["rows"][0]["payload"], json!({"value": {"n": 9}}));
    }

    #[test]
    fn numeric_order_desc_puts_ten_before_nine_and_absent_last() {
        let result = run(
            json!({"document_id": "d-1", "order": [{"field": "value.n", "dir": "desc"}]}),
            &readback(12, metrics()),
        )
        .unwrap();
        assert_eq!(ids(&result), ["m-2", "m-1", "m-3", "l-1"]);
    }

    #[test]
    fn mixed_types_order_by_rank_then_value_with_null_last_and_ties_by_id() {
        let nodes = vec![
            node("a", "metric", 1, json!({"k": "b"})),
            node("b", "metric", 1, json!({"k": 2})),
            node("c", "metric", 1, json!({"k": true})),
            node("d", "metric", 1, json!({"k": null})),
            node("e", "metric", 1, json!({"k": {"x": 1}})),
            node("f", "metric", 1, json!({"k": [1]})),
            node("g", "metric", 1, json!({"k": "a"})),
            node("h", "metric", 1, json!({"k": 2})),
            node("i", "metric", 1, json!({})),
        ];
        let asc = run(
            json!({"document_id": "d-1", "order": [{"field": "k"}]}),
            &readback(1, nodes.clone()),
        )
        .unwrap();
        assert_eq!(ids(&asc), ["c", "b", "h", "g", "a", "f", "e", "d", "i"]);
        let desc = run(
            json!({"document_id": "d-1", "order": [{"field": "k", "dir": "desc"}]}),
            &readback(1, nodes),
        )
        .unwrap();
        assert_eq!(ids(&desc), ["e", "f", "a", "g", "b", "h", "c", "d", "i"]);
    }

    #[test]
    fn paging_yields_every_row_once_and_refuses_a_moved_graph() {
        let snapshot = readback(12, metrics());
        let mut seen = vec![];
        let mut after = None;
        loop {
            let mut args = json!({"document_id": "d-1", "limit": 1,
                                  "order": [{"field": "revision", "dir": "desc"}]});
            if let Some(token) = &after {
                args["after"] = json!(token);
            }
            let result = run(args, &snapshot).unwrap();
            seen.extend(ids(&result).into_iter().map(str::to_owned));
            match result["next"].as_str() {
                Some(token) => after = Some(token.to_owned()),
                None => break,
            }
        }
        assert_eq!(seen, ["l-1", "m-3", "m-2", "m-1"]);

        let first = run(json!({"document_id": "d-1", "limit": 1}), &snapshot).unwrap();
        let token = first["next"].as_str().unwrap();
        let moved = run(
            json!({"document_id": "d-1", "limit": 1, "after": token}),
            &readback(13, metrics()),
        )
        .unwrap_err();
        assert_eq!(moved.code, "stale_page");
        assert_eq!(moved.details["fence"]["revision"], 13);
        let other = run(
            json!({"document_id": "d-1", "limit": 2, "after": token}),
            &snapshot,
        )
        .unwrap_err();
        assert_eq!(other.code, "invalid_argument");
        let forged = run(
            json!({"document_id": "d-1", "limit": 1, "after": "m-1"}),
            &snapshot,
        )
        .unwrap_err();
        assert_eq!(forged.code, "invalid_argument");
    }

    #[test]
    fn a_page_token_forged_past_the_end_reads_an_empty_page() {
        let snapshot = readback(12, metrics());
        let first = run(json!({"document_id": "d-1", "limit": 1}), &snapshot).unwrap();
        let token = first["next"].as_str().unwrap();
        let mut state: Value =
            serde_json::from_str(&unhex(token.strip_prefix("p:").unwrap()).unwrap()).unwrap();
        state["o"] = json!(u64::MAX);
        let forged = format!("p:{}", hex(&state.to_string()));
        let page = run(
            json!({"document_id": "d-1", "limit": 1, "after": forged}),
            &snapshot,
        )
        .unwrap();
        assert_eq!(page["rows"], json!([]));
    }

    #[test]
    fn numbers_compare_in_a_total_order() {
        // 2^53 + 1 rounds to the float 2^53: equal as floats, unequal as
        // integers, so comparing some pairs one way and some the other is
        // not transitive.
        let values = [
            json!(9_007_199_254_740_993_i64),
            json!(9_007_199_254_740_992.0),
            json!(9_007_199_254_740_992_i64),
            json!(u64::MAX),
            json!(-1),
            json!(-0.5),
        ];
        for a in &values {
            for b in &values {
                assert_eq!(compare_values(a, b), compare_values(b, a).reverse());
                for c in &values {
                    if compare_values(a, b).is_le() && compare_values(b, c).is_le() {
                        assert!(compare_values(a, c).is_le(), "{a} <= {b} <= {c}");
                    }
                }
            }
        }
    }

    #[test]
    fn arguments_are_closed() {
        let code = |args: Value, subscribe| parse(&args, subscribe).unwrap_err().code;
        assert_eq!(
            code(json!({"document_id": "d-1", "target": {}}), false),
            "invalid_target"
        );
        assert_eq!(
            code(json!({"document_id": "d-1", "limit": 5001}), false),
            "invalid_argument"
        );
        assert_eq!(
            code(json!({"document_id": "d-1", "order": []}), true),
            "invalid_argument"
        );
        assert_eq!(
            code(json!({"document_id": "d-1", "bogus": 1}), false),
            "invalid_argument"
        );
        let unknown = run(
            json!({"document_id": "d-1", "type": "nope"}),
            &readback(1, vec![]),
        )
        .unwrap_err();
        assert_eq!(unknown.code, "unknown_declaration");
    }

    #[test]
    fn diff_upserts_changed_rows_and_removes_departed_ones() {
        let (filter, _) = parse(
            &json!({"document_id": "d-1", "where": {"value.name": "loc"}}),
            true,
        )
        .unwrap();
        let before = filter.rows(&readback(1, metrics()), None).unwrap();
        let mut nodes = metrics();
        nodes[0] = node("m-1", "metric", 8, json!({"value": {"name": "gone"}}));
        nodes[1] = node(
            "m-2",
            "metric",
            8,
            json!({"value": {"name": "loc", "n": 11}}),
        );
        nodes.push(node("m-4", "metric", 8, json!({"value": {"name": "loc"}})));
        let after = filter.rows(&readback(2, nodes), None).unwrap();
        let (upsert, remove) = diff(&before, &after);
        let upserted: Vec<_> = upsert.iter().map(|row| row["id"].clone()).collect();
        assert_eq!(upserted, [json!("m-2"), json!("m-4")]);
        assert_eq!(remove, ["m-1"]);
        assert_eq!(diff(&after, &after), (vec![], vec![]));
    }
}
