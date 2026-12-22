//! `resource.attach` (`docs/cardo-wire-v3.md` §29): the descriptor a viewer
//! turns into an attached surface for a node of an `attachable` type. The
//! kernel's product composition supplies one [`Attacher`] per such type; this
//! module finds the node, checks its type, and frames the answer.

use super::failure;
use crate::service::DispatchFailure;
use cardo_core::Context;
use cardo_core::graph_data::{GraphData, Node};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

/// The modes a client may ask for; read-only is the default.
pub const MODES: &[&str] = &["read-only", "normal", "take-control"];

/// What a kernel answers for one node in the asked `mode`: the descriptor
/// (`{socket, target, mode, argv?, label?}` for a tmux window) and the optional
/// `{begin, end, args?}` handshake. Refuse with [`unavailable`] when the node
/// cannot be attached now.
pub type Attacher = Arc<dyn Fn(&Node, &str) -> Result<Attachment, DispatchFailure> + Send + Sync>;

/// An [`Attacher`]'s answer for one node.
pub struct Attachment {
    /// How to reach the resource. The attacher chooses its shape.
    pub descriptor: Value,
    /// `{begin, end, args?}`, naming two operations that need no fence; `None`
    /// when the attachment has no handshake.
    pub handshake: Option<Value>,
}

/// `resource_unavailable` with `details.reason` (`ended`, `remote`, `no_tty`).
pub fn unavailable(reason: &str, message: &str) -> DispatchFailure {
    DispatchFailure {
        code: "resource_unavailable".into(),
        message: message.into(),
        details: json!({"reason": reason}),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AttachArgs {
    id: String,
    #[serde(default)]
    mode: Option<String>,
}

/// The `resource.attach` answer for `arguments` (`document_id` removed).
pub(super) fn attach(
    graph_data: &GraphData,
    context: &Context,
    attachers: &BTreeMap<String, Attacher>,
    arguments: Value,
) -> Result<Value, DispatchFailure> {
    let args: AttachArgs =
        serde_json::from_value(arguments).map_err(|e| failure("invalid_input", &e.to_string()))?;
    let mode = args.mode.as_deref().unwrap_or("read-only");
    if !MODES.contains(&mode) {
        return Err(failure(
            "invalid_argument",
            &format!("mode {mode:?} is not one of {MODES:?}"),
        ));
    }
    let node = graph_data
        .get(&args.id)
        .ok_or_else(|| failure("node_missing", &args.id))?;
    let not_attachable = |message: &str| DispatchFailure {
        code: "not_attachable".into(),
        message: message.into(),
        details: json!({"type": node.type_name}),
    };
    let entry = context
        .registry()
        .require_node_type(&node.type_name)
        .map_err(super::refused)?;
    let Some(attachable) = &entry.declaration.attachable else {
        return Err(not_attachable(&format!(
            "{} is a {}, which declares no attachable",
            node.id, node.type_name
        )));
    };
    let Some(attacher) = attachers.get(&node.type_name) else {
        return Err(not_attachable(&format!(
            "this kernel composes no attacher for {}",
            node.type_name
        )));
    };
    let attachment = attacher(node, mode)?;
    let mut answer = json!({
        "transport": attachable.transport,
        "revision": node.updated_revision,
        "descriptor": attachment.descriptor,
    });
    if let Some(handshake) = attachment.handshake {
        answer["handshake"] = handshake;
    }
    Ok(answer)
}
