//! The `wiresuite-terminal` probe provider (`docs/cardo-wire-v3.md` §29): one
//! attachable type, `wiresuite.terminal`, whose node names a tmux window on a
//! server the conformance suite starts itself. `resource.attach` answers a
//! `tmux-attach` descriptor for it while the window is live, and
//! `resource_unavailable` (`ended`) once it is gone, so the `resources` class
//! runs on the reference host without foundry.

use cardo_core::graph_data::Node;
use cardo_runtime::core_adapter::resources::{Attachment, unavailable};
use cardo_runtime::service::DispatchFailure;
use serde_json::{Value, json};
use std::path::PathBuf;

pub const TYPE: &str = "wiresuite.terminal";

/// The provider `serve` enables. `generation` is the fence field: a host
/// re-asks for a descriptor when it changes.
pub fn declarations() -> Value {
    let text = || json!({"kind": "string", "nonblank": true});
    json!({
        "provider": "wiresuite-terminal", "version": "1",
        "node_types": [{
            "name": TYPE, "schema_version": 1, "root": true, "edits": "generic",
            "description": "a tmux window the wire suite started",
            "payload": {"kind": "object", "fields": {
                "socket": text(), "session": text(), "window": text(), "label": text(),
                "generation": {"kind": "integer", "minimum": 0.0},
            }, "required": ["socket", "session", "window", "generation"]},
            "hints": {"title_field": "label"},
            "attachable": {"transport": "tmux-attach", "fence": ["generation"]},
        }],
    })
}

fn tmux() -> Option<PathBuf> {
    std::env::var_os("PATH").and_then(|path| {
        std::env::split_paths(&path)
            .map(|dir| dir.join("tmux"))
            .find(|candidate| candidate.is_file())
    })
}

fn field<'a>(node: &'a Node, name: &str) -> &'a str {
    node.payload
        .get(name)
        .and_then(Value::as_str)
        .unwrap_or_default()
}

/// The descriptor for `node` in `mode`, if its window is live.
pub fn attach(node: &Node, mode: &str) -> Result<Attachment, DispatchFailure> {
    let tmux = tmux().ok_or_else(|| unavailable("no_tty", "no tmux on this host's PATH"))?;
    let (socket, session, window) = (
        field(node, "socket"),
        field(node, "session"),
        field(node, "window"),
    );
    let windows = cardo_runtime::component_command(&tmux)
        .args(["-S", socket, "list-windows", "-F", "#{window_name}", "-t"])
        .arg(format!("={session}"))
        .output()
        .ok()
        .filter(|output| output.status.success())
        .map(|output| String::from_utf8_lossy(&output.stdout).into_owned())
        .unwrap_or_default();
    if !windows.lines().any(|name| name == window) {
        return Err(unavailable(
            "ended",
            &format!("{session}:{window} is not live on {socket}"),
        ));
    }
    let target = format!("{session}:{window}");
    let mut argv = vec![
        tmux.to_string_lossy().into_owned(),
        "-S".into(),
        socket.into(),
        "attach-session".into(),
    ];
    if mode == "read-only" {
        argv.push("-r".into());
    }
    argv.extend(["-t".into(), target.clone()]);
    let label = node
        .payload
        .get("label")
        .and_then(Value::as_str)
        .unwrap_or(&target);
    Ok(Attachment {
        descriptor: json!({
            "socket": socket, "target": target, "mode": mode, "argv": argv, "label": label,
        }),
        handshake: None,
    })
}
