//! Full, narrow, and generation-diff reads of the wire catalogue.

use super::*;

pub(super) fn discover(
    owners: &Owners,
    name: &str,
    endpoint: &Endpoint,
    request: &Request,
) -> Value {
    let id = request.id.clone();
    let narrow = match Narrow::parse(&request.args) {
        Ok(narrow) => narrow,
        Err(failure) => return refused(id, failure),
    };
    let catalog = match owners.catalog(endpoint) {
        Ok(catalog) => catalog,
        Err(failure) => return names::reply_out("", refused(id, failure)),
    };
    discovery_projection(owners, Some(name), catalog, narrow, request)
}
pub(super) fn discovery_projection(
    owners: &Owners,
    owner: Option<&str>,
    mut catalog: Value,
    narrow: Narrow,
    request: &Request,
) -> Value {
    let id = request.id.clone();
    let name = owner.unwrap_or("");
    let guides: Vec<Value> = catalog["guides"].as_array().cloned().unwrap_or_default();
    let mut graphs: Vec<String> = catalog["graphs"]
        .as_array()
        .map(|graphs| {
            graphs
                .iter()
                .filter_map(|g| g.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    if let Kind::Routed { router, .. } = &owners.kind {
        let metadata = router.graph_metadata(name);
        for graph in &mut graphs {
            if metadata[graph.as_str()]["app_written"] == true {
                graph.push_str(" (app-written)");
            }
        }
    }
    catalog = names::discovery_out(catalog);
    if crate::redproof::broken("caller_schema")
        && let Some(operations) = catalog["operations"].as_array_mut()
    {
        for operation in operations {
            operation["input"]["fields"]["ctx"] =
                json!({"kind":"json", "description":"broken context input"});
        }
    }
    let generation = catalog["generation"].as_u64().unwrap_or(0);
    let since = match narrow {
        Narrow::Since(since) => Some(since),
        _ => None,
    };
    let previous = owners.remember(owner, generation, &catalog, since);
    let result = match narrow {
        Narrow::Whole => Ok(catalog),
        Narrow::Operation(wanted) => entry(&catalog, "operations", "name", &wanted, "operation")
            .map(|found| json!({"generation": generation, "operation": found})),
        Narrow::Type(wanted) => entry(&catalog, "node_types", "name", &wanted, "type")
            .map(|found| json!({"generation": generation, "node_type": found})),
        Narrow::Guide(wanted) => match guides.iter().find(|guide| guide["name"] == wanted) {
            Some(guide) => Ok(json!({"generation": generation, "guide": guide})),
            None => Err(unknown(
                "guide",
                &wanted,
                guides.iter().filter_map(|g| g["name"].as_str()).collect(),
            )),
        },
        Narrow::Since(since) => Ok(match previous {
            Some(old) => {
                let mut diff = since_diff(&old, &catalog);
                diff["generation"] = json!(generation);
                diff["since"] = json!(since);
                diff["whole"] = json!(false);
                diff
            }
            None => json!({"generation": generation, "since": since, "whole": true,
                           "discovery": catalog}),
        }),
        Narrow::Card(None) => {
            let card = card::owner(name, &catalog, &graphs, &guides);
            let mut body = card.to_json();
            if let Some(owner) = owner {
                body["owner"] = json!(owner);
            }
            let guides: Vec<Value> = guides
                .iter()
                .map(|guide| json!({"name": guide["name"], "provider": guide["provider"]}))
                .collect();
            Ok(json!({"generation": generation, "card": body, "guides": guides}))
        }
        Narrow::Card(Some(module)) => {
            let guides: Vec<Value> = guides
                .into_iter()
                .filter(|guide| {
                    catalog["providers"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|provider| {
                            provider["name"] == guide["provider"]
                                && provider["module"] == module.as_str()
                        })
                })
                .collect();
            match card::module(name, &catalog, &graphs, &guides, &module) {
                Some(card) => {
                    let mut body = card.to_json();
                    if let Some(owner) = owner {
                        body["owner"] = json!(owner);
                    }
                    body["module"] = json!(module);
                    let guides: Vec<Value> = guides
                        .iter()
                        .map(|guide| json!({"name": guide["name"], "provider": guide["provider"]}))
                        .collect();
                    Ok(json!({"generation": generation, "card": body, "guides": guides}))
                }
                None => Err(unknown_module(&module, &card::modules(&catalog))),
            }
        }
        Narrow::BaseCard => Ok(json!({"generation": generation, "card": card::base().to_json()})),
    };
    match result {
        Ok(result) => json!({"id": id, "ok": true, "result": result}),
        Err(failure) => refused(id, failure),
    }
}

/// A `registry.discover` argument (wire v3 §4.1): the whole, or one narrow read.
pub(super) enum Narrow {
    Whole,
    Operation(String),
    Type(String),
    Guide(String),
    Since(u64),
    /// The owner card, or one module's (`{card: true, module}`, 3.11).
    Card(Option<String>),
    BaseCard,
}

impl Narrow {
    pub(super) fn parse(args: &Value) -> Result<Self, Refusal> {
        const FIX: &str = "send {} for the whole, or exactly one of operation, type, guide (a \
                           name), since (a generation) or card (true, or \"base\"); card: true \
                           takes module (a module name) beside it";
        let invalid = |path: &str, message: &str| {
            refusal(
                "invalid_argument",
                message,
                json!({"violations": [{"path": path, "rule": "invalid_argument",
                                       "message": message, "fix": FIX}]}),
            )
        };
        let Some(map) = args.as_object() else {
            return Err(invalid("", "discovery takes an object of arguments"));
        };
        if map.len() == 2 && map.contains_key("module") {
            if map.get("card") != Some(&json!(true)) {
                return Err(invalid("module", "module goes beside card: true"));
            }
            return match map["module"].as_str().filter(|name| !name.is_empty()) {
                Some(module) => Ok(Self::Card(Some(module.to_owned()))),
                None => Err(invalid("module", "module is a non-empty name")),
            };
        }
        let mut entries = map.iter();
        let Some((key, value)) = entries.next() else {
            return Ok(Self::Whole);
        };
        if entries.next().is_some() {
            return Err(invalid("", "discovery takes at most one narrow read"));
        }
        let name = || {
            value
                .as_str()
                .filter(|name| !name.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| invalid(key, &format!("{key} is a non-empty name")))
        };
        match key.as_str() {
            "operation" => name().map(Self::Operation),
            "type" => name().map(Self::Type),
            "guide" => name().map(Self::Guide),
            "since" => value
                .as_u64()
                .map(Self::Since)
                .ok_or_else(|| invalid(key, "since is a registry generation")),
            "card" if *value == json!(true) => Ok(Self::Card(None)),
            "card" if *value == json!("base") => Ok(Self::BaseCard),
            "card" => Err(invalid(key, "card is true or \"base\"")),
            "target" => Err(invalid(key, "discovery takes no fence")),
            "module" => Err(invalid(key, "module goes beside card: true")),
            _ => Err(invalid(key, &format!("discovery has no argument {key}"))),
        }
    }
}

/// The one entry of `family` whose `key` is `wanted`, or `unknown_declaration`.
fn entry(
    catalog: &Value,
    family: &str,
    key: &str,
    wanted: &str,
    argument: &str,
) -> Result<Value, Refusal> {
    let entries = catalog[family].as_array().map(Vec::as_slice).unwrap_or(&[]);
    match entries.iter().find(|entry| entry[key] == wanted) {
        Some(found) => Ok(found.clone()),
        None => Err(unknown(
            argument,
            wanted,
            entries.iter().filter_map(|e| e[key].as_str()).collect(),
        )),
    }
}

fn unknown(argument: &str, wanted: &str, known: Vec<&str>) -> Refusal {
    let message = format!("no {argument} {wanted} is declared");
    let fix = match known.first() {
        Some(first) => {
            let article = if argument.starts_with(['a', 'e', 'i', 'o', 'u']) {
                "an"
            } else {
                "a"
            };
            match super::names::did_you_mean(wanted, known.iter().copied()) {
                near if near.is_empty() => {
                    format!(
                        "name {article} {argument} listed by registry.discover, such as {first}"
                    )
                }
                near => format!("{near}name {article} {argument} listed by registry.discover"),
            }
        }
        None => format!("this owner declares no {argument}; read registry.discover"),
    };
    refusal(
        "unknown_declaration",
        &message,
        json!({"violations": [{"path": argument, "rule": "unknown_declaration",
                               "message": message, "fix": fix}]}),
    )
}

/// `{card: true, module}` for a module the owner does not load: the fix
/// lists the modules it does.
fn unknown_module(wanted: &str, known: &[String]) -> Refusal {
    let message = format!("no module {wanted} is loaded");
    let fix = if known.is_empty() {
        "this owner loads no module; read its card with card: true".to_owned()
    } else {
        format!("name a loaded module: {}", known.join(", "))
    };
    refusal(
        "unknown_declaration",
        &message,
        json!({"violations": [{"path": "module", "rule": "unknown_declaration",
                               "message": message, "fix": fix}]}),
    )
}

/// The families `{since}` diffs, each with the key that names an entry.
const DIFFED: &[(&str, &str)] = &[
    ("providers", "name"),
    ("operations", "name"),
    ("node_types", "name"),
    ("node_families", "name"),
    ("hierarchies", "name"),
    ("edit_kinds", "name"),
    ("errors", "code"),
];

/// `{added, changed, removed}` from `old` to `new`, each a map from family
/// to its entries (removed: their names), listing only families that moved.
fn since_diff(old: &Value, new: &Value) -> Value {
    let (mut added, mut changed, mut removed) = (Map::new(), Map::new(), Map::new());
    let keyed = |catalog: &Value, family: &str, key: &str| -> BTreeMap<String, Value> {
        catalog[family]
            .as_array()
            .into_iter()
            .flatten()
            .map(|entry| (entry[key].as_str().unwrap_or("").to_owned(), entry.clone()))
            .collect()
    };
    for (family, key) in DIFFED {
        let (before, after) = (keyed(old, family, key), keyed(new, family, key));
        let fresh: Vec<Value> = after
            .iter()
            .filter(|(name, _)| !before.contains_key(*name))
            .map(|(_, entry)| entry.clone())
            .collect();
        let moved: Vec<Value> = after
            .iter()
            .filter(|(name, entry)| before.get(*name).is_some_and(|old| old != *entry))
            .map(|(_, entry)| entry.clone())
            .collect();
        let gone: Vec<Value> = before
            .keys()
            .filter(|name| !after.contains_key(*name))
            .map(|name| json!(name))
            .collect();
        for (into, list) in [
            (&mut added, fresh),
            (&mut changed, moved),
            (&mut removed, gone),
        ] {
            if !list.is_empty() {
                into.insert((*family).to_owned(), Value::Array(list));
            }
        }
    }
    json!({"added": added, "changed": changed, "removed": removed})
}

/// The base provider's discovery, in protocol 3's names, composed in process.
pub(crate) fn base_discovery() -> Value {
    names::discovery_out(crate::core_adapter::discovery::base_catalog())
}
