//! Decode UI batches against the same edit declarations published in the registry.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use cardo_core::graph_data::path_segments;
use cardo_core::{CoreEdit, Refusal, Schema, decode_batch, decode_core_edit};
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::{UiEdit, declarations::edit_kinds};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateWire {
    id: String,
    #[serde(rename = "type")]
    type_name: String,
    payload: Value,
    parent: Option<String>,
    order: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchWire {
    id: String,
    set: Map<String, Value>,
    #[serde(default)]
    unset: Vec<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MoveWire {
    id: String,
    parent: Option<String>,
    order: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoveWire {
    id: String,
}

/// The declared edit-kind schemas, keyed by kind.
static EDIT_SCHEMAS: LazyLock<BTreeMap<String, Schema>> = LazyLock::new(|| {
    edit_kinds()
        .into_iter()
        .map(|kind| (kind.name, kind.schema))
        .collect()
});

const KINDS_FIX: &str =
    "send kind as one of ui.create, ui.patch, ui.move, ui.remove, upsert or remove_by_key";

/// Decode a wire batch `[{"kind": ..., ...}]`. Each edit is checked against
/// its declared schema. Unknown kinds and fields are refused.
pub fn decode_edits(wire: Value) -> Result<Vec<UiEdit>, Refusal> {
    decode_batch(wire, decode_edit)
}

fn decode_edit(wire: Value, subject: &str) -> Result<UiEdit, Refusal> {
    let Value::Object(mut fields) = wire else {
        return Err(Refusal::invalid_fix(
            "edit_rejected",
            subject,
            "an edit must be an object",
            "send each edit as an object with a kind, such as {\"kind\": \"ui.create\", ...}",
        ));
    };
    let Some(Value::String(kind)) = fields.remove("kind") else {
        return Err(Refusal::invalid_fix(
            "edit_rejected",
            &format!("{subject}.kind"),
            "an edit needs a string kind",
            KINDS_FIX,
        ));
    };
    if let Some(core) = decode_core_edit(&kind, Value::Object(fields.clone())) {
        return match core? {
            CoreEdit::Upsert {
                type_name,
                key,
                payload,
                domain,
                hierarchies,
            } => Ok(UiEdit::Upsert {
                type_name,
                key,
                payload,
                domain,
                hierarchies,
            }),
            CoreEdit::RemoveByKey { type_name, key } => Ok(UiEdit::RemoveByKey { type_name, key }),
            _ => unreachable!("decode_core_edit yields only wire kinds"),
        };
    }
    let schema = EDIT_SCHEMAS.get(&kind).ok_or_else(|| {
        Refusal::invalid_fix(
            "edit_rejected",
            &format!("{subject}.kind"),
            format!("unknown edit kind {kind:?}"),
            KINDS_FIX,
        )
    })?;
    let body = Value::Object(fields);
    schema
        .check(&body, subject)
        .map_err(|violations| Refusal::SchemaRefused { violations })?;
    let malformed = |e: serde_json::Error| {
        Refusal::invalid_fix(
            "edit_rejected",
            subject,
            e.to_string(),
            "send the fields the edit kind's schema in registry.discover declares",
        )
    };
    Ok(match kind.as_str() {
        "ui.create" => {
            let create: CreateWire = serde_json::from_value(body).map_err(malformed)?;
            if !create.payload.is_object() {
                return Err(Refusal::invalid_fix(
                    "edit_rejected",
                    &format!("{subject}.payload"),
                    "a payload must be an object",
                    "send payload as an object of the type's fields",
                ));
            }
            UiEdit::Create {
                id: create.id,
                type_name: create.type_name,
                payload: create.payload,
                parent: create.parent,
                order: create.order,
            }
        }
        "ui.patch" => {
            let PatchWire { id, set, unset } = serde_json::from_value(body).map_err(malformed)?;
            for path in set.keys().chain(&unset) {
                path_segments(path)?;
            }
            UiEdit::Patch { id, set, unset }
        }
        "ui.move" => {
            let MoveWire { id, parent, order } = serde_json::from_value(body).map_err(malformed)?;
            UiEdit::Move { id, parent, order }
        }
        _ => {
            let RemoveWire { id } = serde_json::from_value(body).map_err(malformed)?;
            UiEdit::Remove { id }
        }
    })
}

#[test]
fn move_to_root_accepts_absent_or_null_parent() -> Result<(), Refusal> {
    use serde_json::json;
    for edit in [
        json!({"kind":"ui.move","id":"w"}),
        json!({"kind":"ui.move","id":"w","parent":null}),
    ] {
        assert_eq!(
            decode_edits(json!([edit]))?,
            [UiEdit::Move {
                id: "w".into(),
                parent: None,
                order: None
            }]
        );
    }
    Ok(())
}
