//! The per-graph natural-key index (spec §2.11): `(type, key values)` to
//! the node ids holding that key. It is built against one registry
//! generation, because the declarations say which types are keyed.

use crate::graph_data::Node;
use crate::registry::Context;
use crate::{Refusal, Violation};
use im::{OrdMap, OrdSet};
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;
use std::sync::Arc;

/// A node type and the canonical JSON of its key values, in declared order.
pub(crate) type Key = (String, String);

#[derive(Clone, Debug, Default)]
pub(crate) struct KeyIndex {
    /// The generation the index was built for; `None` means rebuild.
    generation: Option<u64>,
    by_key: OrdMap<Key, OrdSet<String>>,
    by_id: OrdMap<String, Key>,
}

impl KeyIndex {
    pub(crate) fn invalidate(&mut self) {
        self.generation = None;
    }

    pub(crate) fn lookup(&self, key: &Key) -> Option<&OrdSet<String>> {
        self.by_key.get(key).filter(|ids| !ids.is_empty())
    }

    /// Bring the index up to date with `nodes`: rebuilt whole when the
    /// generation moved, otherwise only for `dirty` ids. Refuses a key
    /// shared by two nodes or a keyed node missing a key field.
    pub(crate) fn sync(
        &mut self,
        nodes: &OrdMap<String, Arc<Node>>,
        dirty: &mut BTreeSet<String>,
        context: &Context,
    ) -> Result<(), Refusal> {
        let ids: Vec<String> = if self.generation == Some(context.generation()) {
            std::mem::take(dirty).into_iter().collect()
        } else {
            dirty.clear();
            *self = Self {
                generation: Some(context.generation()),
                ..Self::default()
            };
            nodes.keys().cloned().collect()
        };
        let changed: BTreeSet<&String> = ids.iter().collect();
        let mut touched = Vec::new();
        for id in ids.iter().cloned() {
            if let Some(old) = self.by_id.remove(&id)
                && let Some(holders) = self.by_key.get_mut(&old)
            {
                holders.remove(&id);
            }
            let Some(node) = nodes.get(&id) else {
                continue;
            };
            let Some(key) = node_key(node, context)? else {
                continue;
            };
            self.by_key
                .entry(key.clone())
                .or_default()
                .insert(id.clone());
            self.by_id.insert(id.clone(), key.clone());
            touched.push((key, id));
        }
        for (key, id) in touched {
            if let Some(holders) = self.by_key.get(&key)
                && holders.len() > 1
            {
                let held: Vec<&String> = holders.iter().collect();
                // The holder this sync did not touch is the existing node;
                // two new holders name the other one.
                let existing = held
                    .iter()
                    .find(|holder| !changed.contains(*holder))
                    .or_else(|| held.iter().find(|holder| ***holder != id))
                    .expect("two holders");
                let message = format!("{} key {} is held by {held:?}", key.0, key.1);
                let violation = Violation::new(&id, "natural_key_conflict", message.clone())
                    .with_fix(json!({"use": existing, "key": key_fields(&nodes[&id], context)}));
                return Err(Refusal::invalid_at(
                    "natural_key_conflict",
                    message,
                    vec![violation],
                ));
            }
        }
        Ok(())
    }
}

/// A keyed node's key as `{field: value}`, for a refusal's fix.
fn key_fields(node: &Node, context: &Context) -> Map<String, Value> {
    let Some(entry) = context
        .registry()
        .node_type(&node.type_name, node.schema_version)
    else {
        return Map::new();
    };
    entry
        .declaration
        .natural_key
        .iter()
        .filter_map(|field| {
            [&node.payload, &node.domain_attributes]
                .into_iter()
                .find_map(|layer| layer.get(field))
                .map(|value| (field.clone(), value.clone()))
        })
        .collect()
}

/// A keyed node's key, or `None` for an unkeyed or unavailable type.
fn node_key(node: &Node, context: &Context) -> Result<Option<Key>, Refusal> {
    let Some(entry) = context
        .registry()
        .node_type(&node.type_name, node.schema_version)
    else {
        return Ok(None);
    };
    let fields = &entry.declaration.natural_key;
    if fields.is_empty() {
        return Ok(None);
    }
    let mut values = Vec::with_capacity(fields.len());
    for field in fields {
        let value = [&node.payload, &node.domain_attributes]
            .into_iter()
            .find_map(|layer| layer.get(field))
            .ok_or_else(|| {
                Refusal::invalid(
                    "natural_key_missing",
                    format!("{} has no key field {field:?}", node.id),
                )
            })?;
        values.push(value.clone());
    }
    Ok(Some(canonical(&node.type_name, values)))
}

fn canonical(type_name: &str, values: Vec<Value>) -> Key {
    (
        type_name.into(),
        serde_json::to_string(&values).expect("key values serialise"),
    )
}

/// The key an `upsert` or `remove_by_key` names, checked against the type's
/// declared key fields exactly (`natural_key_mismatch`).
pub(crate) fn edit_key(
    type_name: &str,
    key: &Map<String, Value>,
    context: &Context,
) -> Result<Key, Refusal> {
    let entry = context.registry().require_node_type(type_name)?;
    let fields = &entry.declaration.natural_key;
    if fields.is_empty() {
        return Err(Refusal::invalid(
            "natural_key_undeclared",
            format!("type {type_name:?} declares no natural key"),
        ));
    }
    if key.len() != fields.len() || !fields.iter().all(|field| key.contains_key(field)) {
        return Err(Refusal::invalid(
            "natural_key_mismatch",
            format!("the key of {type_name:?} is exactly {fields:?}"),
        ));
    }
    Ok(canonical(
        type_name,
        fields.iter().map(|field| key[field].clone()).collect(),
    ))
}

/// Every key field present in `payload` or `domain` equals the edit's key,
/// and none is missing from both.
pub(crate) fn check_key_fields(
    type_name: &str,
    key: &Map<String, Value>,
    payload: &Value,
    domain: &Value,
) -> Result<(), Refusal> {
    for (field, value) in key {
        let found = [payload, domain]
            .into_iter()
            .find_map(|layer| layer.get(field));
        if found != Some(value) {
            return Err(Refusal::invalid(
                "natural_key_mismatch",
                format!("{type_name} field {field:?} must equal the key's {value}"),
            ));
        }
    }
    Ok(())
}
