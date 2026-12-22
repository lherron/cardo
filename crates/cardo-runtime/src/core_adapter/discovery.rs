//! `registry.discover` (`docs/cardo-wire-v3.md` §4): one object projecting the whole
//! registry snapshot, the runtime's built-in operations and the ring bound.

mod base;
mod operations;

pub(crate) use base::ERRORS;
pub(super) use base::base_declarations;
use operations::{built_ins, described, object};

use cardo_core::{
    EditKindDeclaration, ErrorDeclaration, OperationDeclaration, OperationEffect, OperationFences,
    ProviderDeclarations, RegistrySnapshot, Schema,
};
use serde::Serialize;
use serde_json::{Value, json};

/// The wire shape marker this projection answers.
pub const WIRE: u64 = 2;

/// The named built-ins in the agent tool shape `{name, provider, input, output}`.
pub(super) fn tools(names: &[&str]) -> Vec<Value> {
    built_ins()
        .into_iter()
        .filter(|built_in| names.contains(&built_in.name))
        .map(|built_in| {
            json!({"name": built_in.name, "provider": "cardo", "input": built_in.input,
                   "output": built_in.output})
        })
        .collect()
}

/// The event ring bound discovery reports (`docs/cardo-wire-v3.md` §11), per lane.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct RingBound {
    /// The most event lines one lane keeps.
    pub events: usize,
    /// The most serialized bytes one lane keeps.
    pub bytes: usize,
}

fn tag<T: Serialize>(value: T) -> Value {
    serde_json::to_value(value).expect("declaration serialises")
}

/// Projects a declaration with its provider, `extra` overriding keys the
/// declaration's serde form omits when defaulted.
fn entry<T: Serialize>(provider: &str, declaration: &T, extra: Value) -> Value {
    let mut value = tag(declaration);
    let map = value.as_object_mut().expect("declarations are objects");
    map.insert("provider".into(), json!(provider));
    for (key, item) in extra.as_object().into_iter().flatten() {
        map.insert(key.clone(), item.clone());
    }
    value
}

/// The effect discovery advertises for the built-in `name`, by its kernel
/// (`document.*`) or wire (`graph.*`) name; None for any other name.
pub(super) fn built_in_effect(name: &str) -> Option<OperationEffect> {
    static EFFECTS: std::sync::LazyLock<std::collections::HashMap<&'static str, OperationEffect>> =
        std::sync::LazyLock::new(|| {
            built_ins()
                .into_iter()
                .map(|built_in| (built_in.name, built_in.effect))
                .collect()
        });
    match name.strip_prefix("graph.") {
        Some(verb) => EFFECTS.get(format!("document.{verb}").as_str()).copied(),
        None => EFFECTS.get(name).copied(),
    }
}

/// All reserved built-in names, including optional capabilities.
pub(crate) fn built_in_names() -> Vec<String> {
    built_ins()
        .into_iter()
        .map(|op| op.name.to_owned())
        .collect()
}

/// One provider operation in the wire discovery shape, including defaults.
/// `errors` is present only when the operation declares some (3.8).
pub(crate) fn operation(provider: &str, d: &OperationDeclaration) -> Value {
    let mut entry = json!({
        "name": d.name, "provider": provider, "kind": tag(d.kind),
        "fences_on": tag(d.fences), "effect": tag(d.effect), "description": d.description,
        "input": d.input, "output": d.output, "idempotency": d.idempotency,
        "long": d.long, "timeout": d.timeout, "reports_catch_up": d.reports_catch_up, "holds": d.holds, "examples": d.examples,
    });
    if !d.errors.is_empty() {
        entry["errors"] = json!(d.errors);
    }
    entry
}

/// Every guide in `snapshot`, `{name, provider, text}`, by name.
pub(super) fn guides(snapshot: &RegistrySnapshot) -> Value {
    snapshot
        .guides()
        .values()
        .map(|item| json!({"name": item.declaration.name, "provider": item.provider, "text": item.declaration.text}))
        .collect()
}

/// The built-in a kernel gains with its first attachable type (`docs/cardo-wire-v3.md` §29).
pub(super) const RESOURCE_ATTACH: &str = "resource.attach";

/// Whether any node type in `snapshot` declares `attachable`.
pub(super) fn attaches(snapshot: &RegistrySnapshot) -> bool {
    snapshot
        .node_types()
        .values()
        .any(|item| item.declaration.attachable.is_some())
}

/// `registry.discover`'s protocol 2 answer for `snapshot`, without
/// `subscriptions.status`.
pub fn project(snapshot: &RegistrySnapshot, ring: RingBound) -> Value {
    project_with(snapshot, ring, false)
}

/// [`project`], with `subscriptions.status` among the built-ins when the
/// kernel has a subscription registry (subscriptions spec §7).
pub(super) fn project_with(
    snapshot: &RegistrySnapshot,
    ring: RingBound,
    subscriptions: bool,
) -> Value {
    let owner_inspect = snapshot
        .operations()
        .get("document.inspect")
        .is_some_and(|entry| entry.provider != "cardo");
    let attaches = attaches(snapshot);
    let mut operations: Vec<Value> = built_ins()
        .into_iter()
        .filter(|built_in| !owner_inspect || built_in.name != "document.inspect")
        .filter(|built_in| attaches || built_in.name != RESOURCE_ATTACH)
        .filter(|built_in| subscriptions || built_in.name != super::subscriptions::STATUS)
        .map(|built_in| {
            json!({
                "name": built_in.name, "provider": "cardo", "kind": "command",
                "fences_on": tag(built_in.fences_on), "effect": tag(built_in.effect),
                "description": built_in.description,
                "input": built_in.input, "output": built_in.output, "idempotency": null,
                "reports_catch_up": false, "holds": false, "examples": [],
            })
        })
        .collect();
    operations.extend(snapshot.operations().values().map(|item| {
        let mut entry = operation(&item.provider, &item.declaration);
        if let Some(module) = snapshot.provider_modules().get(&item.provider) {
            entry["module"] = json!(module);
        }
        entry
    }));
    operations.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    let node_types: Vec<Value> = snapshot
        .node_types()
        .values()
        .map(|item| {
            let d = &item.declaration;
            // Every key present, so a generator never branches on presence.
            entry(
                &item.provider,
                d,
                json!({
                    "family": d.family, "parents": d.parents, "root": d.root,
                    "natural_key": d.natural_key, "observation": d.observation,
                    "live_until": d.live_until,
                    "capabilities": d.capabilities, "ports": d.ports,
                    "edits": tag(d.edits), "hints": d.hints, "description": d.description,
                }),
            )
        })
        .collect();
    let hierarchies: Vec<Value> = snapshot
        .hierarchies()
        .values()
        .map(|item| {
            let d = &item.declaration;
            entry(
                &item.provider,
                d,
                json!({"ordered": d.ordered, "sort_key": d.sort_key, "on_delete": d.on_delete}),
            )
        })
        .collect();
    let node_families: Vec<Value> = snapshot
        .node_families()
        .values()
        .map(|item| entry(&item.provider, &item.declaration, json!({})))
        .collect();
    let edit_kinds: Vec<Value> = snapshot
        .edit_kinds()
        .values()
        .map(|item| {
            let description = &item.declaration.description;
            entry(
                &item.provider,
                &item.declaration,
                json!({"description": description}),
            )
        })
        .collect();
    json!({
        "wire": WIRE,
        "fence_kinds": ["whole_document", "node_scoped"],
        "generation": snapshot.generation(),
        "providers": snapshot
            .providers()
            .iter()
            .map(|(name, version)| {
                let mut value = json!({"name": name, "version": version});
                if let Some(metadata) = snapshot.provider_metadata().get(name) {
                    value["metadata"] = json!(metadata);
                }
                if let Some(module) = snapshot.provider_modules().get(name) {
                    value["module"] = json!(module);
                }
                value
            })
            .collect::<Vec<_>>(),
        // Each lane is bounded on its own: one per open graph (wire v3 §11).
        // The ring backs the live class (docs/cardo-subscriptions-v1.md §7).
        "ring": {"events": ring.events, "bytes": ring.bytes, "per": "document", "class": "live"},
        "operations": operations,
        "node_types": node_types,
        "node_families": node_families,
        "hierarchies": hierarchies,
        "edit_kinds": edit_kinds,
        "errors": snapshot
            .errors()
            .values()
            .map(|item| entry(&item.provider, &item.declaration, json!({})))
            .collect::<Vec<_>>(),
    })
}

/// The base provider's discovery alone, as every kernel composes it: the
/// built-ins that are the same in every kernel (no optional capability), the
/// base types, edit kinds and errors. The base card is built from it.
pub(crate) fn base_catalog() -> Value {
    let registry = cardo_core::Registry::with_base(vec![base_declarations(
        super::ingest::cursor_declarations(),
    )])
    .expect("the base declarations compose");
    let mut catalog = project(
        &registry.snapshot(),
        RingBound {
            events: 0,
            bytes: 0,
        },
    );
    with_batch(&mut catalog, super::batch::DEFAULT_SECONDS);
    catalog
}

/// Whether `name` is a built-in, in either protocol's spelling (a batch's
/// calls reach the owner as the client wrote them).
pub(super) fn is_built_in(name: &str) -> bool {
    let owner = name
        .strip_prefix("graph.")
        .map_or_else(|| name.to_owned(), |verb| format!("document.{verb}"));
    owner == super::batch::OPERATION
        || name.starts_with("job.")
        || built_ins().iter().any(|built_in| built_in.name == owner)
}

/// Protocol 3's queued batch (lattice §5.7): the
/// `document.batch` built-in (`graph.batch` on the wire) and the deadline
/// of one batch, `batch_seconds_max`. Protocol 2 has neither.
pub(super) fn with_batch(discovery: &mut Value, seconds: u64) {
    let call = json!({"kind": "object", "fields": {
        "op": described(json!({"kind": "string", "nonblank": true}),
            "a node.* operation, or a provider command with fences_on graph and effect write"),
        "args": described(json!({"kind": "json"}),
            "the operation's arguments, without graph or target"),
    }, "required": ["op"]});
    let entry = json!({
        "name": super::batch::OPERATION, "provider": "cardo", "kind": "command",
        "fences_on": "document", "effect": "write",
        "description": format!(
            "run several writes on one graph as one commit: one revision, one receipt and one \
             undo step, or nothing. Calls apply in order, each seeing the ones before it; the \
             rules run once on the result. At most {} calls within batch_seconds_max",
            super::batch::MAX_CALLS),
        "input": object(&[
            ("document_id", described(json!({"kind": "string", "nonblank": true}),
                "the open graph the calls write to")),
            ("dry_run", described(json!({"kind": "boolean"}),
                "validate and answer the candidate without committing anything")),
            ("calls", described(json!({"kind": "array", "items": call}),
                "the calls, in order, as {op, args}")),
        ], &["document_id", "calls"]),
        "output": object(&[("results", json!({"kind": "array", "items": {"kind": "json"}})),
            ("changed", described(json!({"kind": "json"}), "whole created and changed candidate nodes and deleted ids, only on a dry run"))],
            &["results"]),
        "idempotency": null, "reports_catch_up": false, "holds": false, "examples": [],
    });
    discovery["batch_seconds_max"] = json!(seconds);
    if let Some(operations) = discovery["operations"].as_array_mut() {
        operations.push(entry);
        operations.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    }
}

/// Adds to a discovery `catalog` what only protocol 3 reports about
/// declarations: `replaces`, `address_fields`, guides and the queued batch.
/// Facts about one owner, such as its open graphs, are not added here.
pub fn protocol3(catalog: &mut Value, registry: &RegistrySnapshot, batch_seconds: u64) {
    for operation in catalog["operations"].as_array_mut().into_iter().flatten() {
        if let Some(entry) = operation["name"]
            .as_str()
            .and_then(|name| registry.operations().get(name))
        {
            operation["replaces"] = json!(entry.declaration.replaces);
        }
    }
    for node in catalog["node_types"].as_array_mut().into_iter().flatten() {
        node["address_fields"] = json!(crate::wire3::card::address_fields(&node["payload"]));
    }
    catalog["guides"] = guides(registry);
    with_batch(catalog, batch_seconds);
}
