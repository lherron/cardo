//! Built-in edits, their wire decoder and their candidate application.

use super::*;

/// The kernel's own edits. Rules may embed these in their edit kind.
#[derive(Clone, Debug)]
pub enum CoreEdit {
    /// Add a node; refused `duplicate_id` when its id exists.
    Create(Node),
    /// Runtime-only migration; deliberately absent from every wire decoder.
    MigratePayload {
        /// The node to migrate.
        id: String,
        /// The schema version the node must have now.
        from_version: u64,
        /// The schema version to give it: higher, and the one the type declares.
        to_version: u64,
        /// The payload rewritten for `to_version`.
        payload: Value,
    },
    /// Replace the whole payload or the whole domain-attribute object of a node.
    ReplaceLayer {
        /// The node to change.
        id: String,
        /// Which layer to replace.
        layer: NodeLayer,
        /// The layer's new value.
        value: Value,
    },
    /// Set one top-level field of a layer.
    SetField {
        /// The node to change.
        id: String,
        /// The layer that holds the field.
        layer: NodeLayer,
        /// The field's name; dots in it have no meaning.
        field: String,
        /// The field's new value.
        value: Value,
    },
    /// Remove one top-level field of a layer; an absent field is not an error.
    RemoveField {
        /// The node to change.
        id: String,
        /// The layer that holds the field.
        layer: NodeLayer,
        /// The field's name.
        field: String,
    },
    /// Set, then remove, dotted payload paths (`Candidate::patch_payload`).
    PatchPayload {
        /// The node to change.
        id: String,
        /// Dotted payload path to its new value.
        set: Map<String, Value>,
        /// Dotted payload paths to remove.
        unset: Vec<String>,
    },
    /// Place a node in one hierarchy, replacing its link there.
    SetLink {
        /// The node to place.
        id: String,
        /// The hierarchy's name.
        hierarchy: String,
        /// The new parent and order key.
        link: Link,
    },
    /// Delete these nodes together, applying the declared on-delete rules.
    Delete(Vec<String>),
    /// Upsert by natural key (spec §2.11). Wire kind `upsert`. Its
    /// `hierarchies` place the node by key-addressed parents (ingest §2.1).
    Upsert {
        /// The keyed node type.
        type_name: String,
        /// Every natural-key field and its value.
        key: Map<String, Value>,
        /// The whole new payload, key fields included.
        payload: Value,
        /// The whole new domain-attribute object.
        domain: Value,
        /// Parents by hierarchy; a hierarchy not named keeps its link, or is a root on
        /// a new node.
        hierarchies: Placements,
    },
    /// Delete by natural key, or nothing. Wire kind `remove_by_key`.
    RemoveByKey {
        /// The keyed node type.
        type_name: String,
        /// Every natural-key field and its value.
        key: Map<String, Value>,
    },
    /// Create or replace a node under a fixed id. Runtime-internal (the
    /// ingest cursor node, ingest §3.2): no wire decoder produces it.
    PutById {
        /// The fixed node id.
        id: String,
        /// The node type; an existing node must already have it.
        type_name: String,
        /// The whole new payload.
        payload: Value,
        /// The whole new domain-attribute object.
        domain: Value,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpsertWire {
    #[serde(rename = "type")]
    type_name: String,
    key: Map<String, Value>,
    payload: Value,
    #[serde(default = "empty_object")]
    domain: Value,
    #[serde(default)]
    hierarchies: BTreeMap<String, PlacementWire>,
}

/// `{"parent": <target> | null}`; `parent` is required.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PlacementWire {
    parent: Value,
}

impl PlacementWire {
    fn parent(self, hierarchy: &str) -> Result<Option<KeyedTarget>, Refusal> {
        if self.parent.is_null() {
            return Ok(None);
        }
        KeyedTarget::from_value(&self.parent)
            .map(Some)
            .ok_or_else(|| {
                Refusal::invalid(
                    "edit_rejected",
                    format!("hierarchies.{hierarchy}.parent is {{type, key}} or null"),
                )
            })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoveByKeyWire {
    #[serde(rename = "type")]
    type_name: String,
    key: Map<String, Value>,
}

fn empty_object() -> Value {
    Value::Object(Map::new())
}

/// Decode a wire batch `[edit, ...]` with `decode`, which checks one edit
/// against its schema with the subject it is given (`edits[1]`). Schema
/// violations are collected across edits in order (`docs/cardo-wire-v3.md` §15); any other
/// refusal stops the batch at that edit.
pub fn decode_batch<E>(
    wire: Value,
    decode: impl Fn(Value, &str) -> Result<E, Refusal>,
) -> Result<Vec<E>, Refusal> {
    let Value::Array(items) = wire else {
        return Err(Refusal::invalid("edit_rejected", "edits must be an array"));
    };
    let mut edits = Vec::with_capacity(items.len());
    let mut violations = Vec::new();
    for (index, item) in items.into_iter().enumerate() {
        match decode(item, &format!("edits[{index}]")) {
            Ok(edit) => edits.push(edit),
            Err(Refusal::SchemaRefused { violations: found }) => violations.extend(found),
            Err(refusal) if violations.is_empty() => return Err(refusal),
            Err(_) => break,
        }
    }
    if violations.is_empty() {
        Ok(edits)
    } else {
        Err(Refusal::SchemaRefused { violations })
    }
}

/// Decode a wire core edit: `upsert {type, key, payload, domain?,
/// hierarchies?}` or `remove_by_key {type, key}`, with `kind` already removed
/// from `body`. `None` means the kind is not a core wire kind; unknown
/// fields refuse.
pub fn decode_core_edit(kind: &str, body: Value) -> Option<Result<CoreEdit, Refusal>> {
    let malformed = |e: serde_json::Error| Refusal::invalid("edit_rejected", e.to_string());
    Some(match kind {
        "upsert" => serde_json::from_value(body).map_err(malformed).and_then(
            |UpsertWire {
                 type_name,
                 key,
                 payload,
                 domain,
                 hierarchies,
             }| {
                Ok(CoreEdit::Upsert {
                    type_name,
                    key,
                    payload,
                    domain,
                    hierarchies: hierarchies
                        .into_iter()
                        .map(|(name, placement)| {
                            let parent = placement.parent(&name)?;
                            Ok((name, parent))
                        })
                        .collect::<Result<_, Refusal>>()?,
                })
            },
        ),
        "remove_by_key" => serde_json::from_value(body)
            .map_err(malformed)
            .map(|RemoveByKeyWire { type_name, key }| CoreEdit::RemoveByKey { type_name, key }),
        _ => return None,
    })
}

impl CoreEdit {
    /// Applies this edit to `candidate`; the caller still validates the result.
    pub fn apply(&self, candidate: &mut Candidate, context: &Context) -> Result<(), Refusal> {
        match self {
            Self::Create(node) => candidate.create(node.clone()),
            Self::MigratePayload {
                id,
                from_version,
                to_version,
                payload,
            } => {
                candidate.migrate_payload(id, *from_version, *to_version, payload.clone(), context)
            }
            Self::ReplaceLayer { id, layer, value } => {
                candidate.replace_layer(id, *layer, value.clone(), context)
            }
            Self::SetField {
                id,
                layer,
                field,
                value,
            } => candidate.set_field(id, *layer, field, value.clone(), context),
            Self::RemoveField { id, layer, field } => {
                candidate.remove_field(id, *layer, field, context)
            }
            Self::PatchPayload { id, set, unset } => {
                candidate.patch_payload(id, set, unset, context)
            }
            Self::SetLink {
                id,
                hierarchy,
                link,
            } => candidate.set_link(id, hierarchy, link.clone(), context),
            Self::Delete(ids) => candidate.delete(ids, context),
            Self::Upsert {
                type_name,
                key,
                payload,
                domain,
                hierarchies,
            } => candidate.upsert(
                type_name,
                key,
                payload.clone(),
                domain.clone(),
                hierarchies,
                context,
            ),
            Self::RemoveByKey { type_name, key } => {
                candidate.remove_by_key(type_name, key, context)
            }
            Self::PutById {
                id,
                type_name,
                payload,
                domain,
            } => candidate.put(id, type_name, payload.clone(), domain.clone(), context),
        }
    }
}

/// Rules with core edits only and no whole-graph check.
#[derive(Clone, Copy, Debug, Default)]
pub struct CoreRules;

impl Rules for CoreRules {
    type Edit = CoreEdit;
    fn apply(
        &self,
        candidate: &mut Candidate,
        edits: &[CoreEdit],
        context: &Context,
    ) -> Result<(), Refusal> {
        edits.iter().enumerate().try_for_each(|(index, edit)| {
            edit.apply(candidate, context)
                .map_err(|refusal| refusal.in_edit(index))
        })
    }
}
