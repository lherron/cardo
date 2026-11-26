//! Mounted help renders live declarations as operation invocations (lattice §6.4).

use crate::out::{self, Fail};
use cardo_client::cli::Session;
use serde::Serialize;
use serde_json::{Value, json};

const BASE_VERBS: &[&str] = &[
    "card",
    "describe",
    "help",
    "query",
    "get",
    "op",
    "request",
    "batch",
    "set",
    "patch",
    "link",
    "unlink",
    "remove",
    "undo",
    "redo",
    "watch",
    "wait",
    "follow",
    "diff",
    "resolve",
    "check-addresses",
    "status",
    "reload",
    "calls",
    "cancel",
    "load",
    "unload",
    "start",
    "stop",
    "restart",
    "log",
    "perf",
    "conform",
];

#[derive(Serialize)]
struct MountHelp<'a> {
    read_first: String,
    commands: Vec<Value>,
    types: Vec<&'a Value>,
    base_verbs: &'static [&'static str],
}

pub(crate) fn overview(s: &mut Session, _: &[String]) -> Result<(), Fail> {
    let owner = s.owner()?;
    let catalog = s
        .read("registry.discover", json!({}), owner.as_deref())?
        .result;
    let mut address = s.at(owner.as_deref());
    if let Some(graph) = &s.addr.graph {
        address.push('/');
        address.push_str(graph);
    }
    let is_extension =
        |entry: &&Value| !matches!(entry["provider"].as_str(), Some("cardo" | "kernel"));
    let commands = catalog["operations"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(is_extension)
        .filter_map(|op| {
            let name = op["name"].as_str()?;
            let fence = if op["fences_on"] == "graph" {
                " --fence TOKEN"
            } else {
                ""
            };
            let example_command = |args: &Value| {
                // Keep a JSON string containing apostrophes safe to paste into a shell.
                let json = args.to_string().replace('\'', "'\\''");
                format!("cardo {address} op {name} '{json}'{fence}")
            };
            let examples: Vec<_> = op["examples"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|example| {
                    json!({"command": example_command(&example["args"]), "note": example["note"]})
                })
                .collect();
            Some(json!({
                "command": format!("cardo {address} op {name} '<args-json>'{fence}"),
                "operation": name,
                "description": op["description"],
                "fence": op["fences_on"],
                "examples": examples,
            }))
        })
        .collect();
    let types = catalog["node_types"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(is_extension)
        .collect();
    let address = s.at(s.addr.owner.as_deref());
    out::print(&MountHelp {
        read_first: format!(
            "Read cardo {address} card first, then cardo {address} describe NAME for one operation."
        ),
        commands,
        types,
        base_verbs: BASE_VERBS,
    });
    Ok(())
}
