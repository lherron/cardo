//! Live declarations and node data at the joints between apps (§7.1).
use crate::{
    out::{self, Fail, refusal},
    registry,
};
use cardo_client::{Address, cli::Session};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};

struct Held {
    field: String,
    path: String,
    address: Value,
}
fn addresses(schema: &Value, value: &Value, path: &str, field: &str, out: &mut Vec<Held>) {
    let child = |parent: &str, key: &str| {
        if parent.is_empty() {
            key.into()
        } else {
            format!("{parent}.{key}")
        }
    };
    match schema["kind"].as_str() {
        Some("address") if !value.is_null() => out.push(Held {
            field: field.into(),
            path: path.into(),
            address: value.clone(),
        }),
        Some("object") => {
            for (key, schema) in schema["fields"].as_object().into_iter().flatten() {
                addresses(
                    schema,
                    &value[key],
                    &child(path, key),
                    &child(field, key),
                    out,
                );
            }
        }
        Some("array") => {
            for (i, value) in value.as_array().into_iter().flatten().enumerate() {
                addresses(
                    &schema["items"],
                    value,
                    &format!("{path}[{i}]"),
                    &format!("{field}[]"),
                    out,
                );
            }
        }
        Some("map") => {
            for (key, value) in value.as_object().into_iter().flatten() {
                addresses(
                    &schema["values"],
                    value,
                    &child(path, key),
                    &format!("{field}.*"),
                    out,
                );
            }
        }
        Some("reference_or_literal") => addresses(
            &schema["literal"],
            &value["literal"],
            &child(path, "literal"),
            &child(field, "literal"),
            out,
        ),
        _ => (),
    }
}
fn error_value(error: &Fail) -> Value {
    match error {
        Fail::Script(_) => refusal(
            "script_failed",
            "",
            "script execution failed",
            "read the script diagnostics",
        ),
        Fail::Refused(_) | Fail::Unknown(_) | Fail::UnknownReply(_) | Fail::NotLive { .. } => {
            error.error()
        }
        Fail::Timeout(e) => e.clone(),
        Fail::Usage(message) => refusal(
            "invalid_argument",
            "",
            message,
            "correct the address and try again",
        ),
    }
}
fn nodes(s: &mut Session, graph: &str) -> Result<Vec<Value>, Fail> {
    let owner = s.owner()?;
    Ok(
        s.read("graph.inspect", json!({"graph":graph}), owner.as_deref())?
            .result["nodes"]
            .as_array()
            .cloned()
            .unwrap_or_default(),
    )
}
fn target(root: &Path, address: &Value) -> Result<Value, Fail> {
    let addr = Address {
        mount: address["mount"].as_str().unwrap_or("").into(),
        owner: address["owner"].as_str().map(str::to_owned),
        graph: address["graph"].as_str().map(str::to_owned),
    };
    let mut s = Session::open(root, &addr)?;
    let graph = s.graph()?;
    nodes(&mut s, &graph)?
        .into_iter()
        .find(|n| n["id"] == address["id"])
        .ok_or_else(|| {
            Fail::Refused(refusal(
                "node_missing",
                "id",
                "the addressed node is absent",
                "repair the address or restore the destination node",
            ))
        })
}
pub fn resolve(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    let [id, field] = words else {
        return Err(Fail::Usage("resolve takes ID FIELD".into()));
    };
    let graph = s.graph()?;
    let owner = s.owner()?;
    let discovery = s
        .read("registry.discover", json!({}), owner.as_deref())?
        .result;
    let node = nodes(s, &graph)?
        .into_iter()
        .find(|n| n["id"] == *id)
        .ok_or_else(|| {
            Fail::Refused(refusal(
                "node_missing",
                "ID",
                "source node is absent",
                "query the source graph and use an existing id",
            ))
        })?;
    let schema = discovery["node_types"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|t| t["name"] == node["type"])
        .map(|t| &t["payload"])
        .unwrap_or(&Value::Null);
    let mut values = Vec::new();
    addresses(schema, &node["payload"], "", "", &mut values);
    let address = values
        .into_iter()
        .find(|held| &held.path == field)
        .map(|held| held.address)
        .ok_or_else(|| {
            Fail::Refused(refusal(
                "address_missing",
                "FIELD",
                "field holds no declared address",
                "name a populated address field from the node's type",
            ))
        })?;
    out::print(&json!({"address": address, "node": target(&s.root, &address)?}));
    Ok(())
}
pub fn check(s: &mut Session, words: &[String]) -> Result<(), Fail> {
    if words.len() > 1 {
        return Err(Fail::Usage("check-addresses takes [TYPE]".into()));
    }
    let owner = s.owner()?;
    let discovery = s
        .read("registry.discover", json!({}), owner.as_deref())?
        .result;
    let graphs: Vec<String> = if let Some(g) = &s.addr.graph {
        vec![g.clone()]
    } else {
        s.read("resync", json!({}), owner.as_deref())?.result["graphs"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(g, _)| g.clone())
            .collect()
    };
    let mut counts = BTreeMap::<(String, String, String), usize>::new();
    let mut failures = Vec::new();
    for graph in graphs {
        for node in nodes(s, &graph)? {
            if words.first().is_some_and(|t| node["type"] != *t) {
                continue;
            }
            let Some(t) = discovery["node_types"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|t| t["name"] == node["type"])
            else {
                continue;
            };
            let mut values = Vec::new();
            addresses(&t["payload"], &node["payload"], "", "", &mut values);
            for held in values {
                let field = held.field;
                let address = held.address;
                *counts
                    .entry((
                        t["name"].as_str().unwrap_or("").into(),
                        field.clone(),
                        address["mount"].as_str().unwrap_or("").into(),
                    ))
                    .or_default() += 1;
                if let Err(error) = target(&s.root, &address) {
                    let state = if matches!(error, Fail::NotLive { .. }) {
                        "unreachable"
                    } else if matches!(&error,Fail::Refused(e) if e["code"]=="node_missing" || e["code"]=="graph_unknown" || e["code"]=="graph_not_open")
                    {
                        "dangling"
                    } else {
                        "refused"
                    };
                    failures.push(json!({"graph":graph,"id":node["id"],"type":node["type"],"field":field,"address":address,"state":state,"path":held.path,"error":error_value(&error)}));
                }
            }
        }
    }
    let counts: Vec<Value> = counts
        .into_iter()
        .map(|((t, f, m), n)| json!({"type":t,"field":f,"mount":m,"count":n}))
        .collect();
    out::print(&json!({"counts":counts,"failures":failures}));
    Ok(())
}
pub fn map(root: &Path, words: &[String]) -> Result<(), Fail> {
    if !words.is_empty() {
        return Err(Fail::Usage("map takes no arguments".into()));
    }
    let mut mounts = Vec::new();
    for entry in registry::list(root).into_iter().filter(|e| e.live) {
        let opened = Session::open(
            root,
            &Address {
                mount: entry.mount.clone(),
                owner: None,
                graph: None,
            },
        );
        let mut s = match opened {
            Ok(s) => s,
            Err(error) => {
                mounts.push(json!({"mount":entry.mount,"error":error_value(&error.into())}));
                continue;
            }
        };
        let owners = s.read("owner.list", json!({}), None)?.result;
        for owner in owners["owners"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|o| o["name"].as_str())
        {
            let discovery = s.read("registry.discover", json!({}), Some(owner))?.result;
            let mut declarations = Vec::new();
            for t in discovery["node_types"].as_array().into_iter().flatten() {
                let declared = cardo_runtime::wire3::card::address_fields(&t["payload"]);
                for mut f in declared {
                    f["node_type"] = t["name"].clone();
                    declarations.push(f);
                }
            }
            mounts.push(json!({"mount":entry.mount,"owner":owner,"addresses":declarations,"feeds":discovery["feeds"]}));
        }
    }
    out::print(&json!({"mounts":mounts}));
    Ok(())
}
