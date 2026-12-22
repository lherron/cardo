//! Where each owner of an instance saves its graphs, kept on disk so that
//! `cardo graphs move` can find them while the kernel is down. This is
//! instance metadata, never part of a saved graph's format.
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

static WRITING: Mutex<()> = Mutex::new(());

pub(crate) fn remember(
    state: &Path,
    single: bool,
    owner: &str,
    directory: &Path,
) -> std::io::Result<()> {
    let _guard = WRITING.lock().unwrap_or_else(|p| p.into_inner());
    let path = state.join("graph-locations.json");
    let mut layout = read(state).unwrap_or_else(|| json!({"single": single, "owners": {}}));
    if layout["single"] == single && layout["owners"][owner] == json!(directory) {
        return Ok(());
    }
    layout["single"] = json!(single);
    layout["owners"][owner] = json!(directory);
    std::fs::create_dir_all(state)?;
    let temporary = state.join(format!(".graph-locations.{}.tmp", std::process::id()));
    std::fs::write(&temporary, serde_json::to_vec(&layout)?)?;
    std::fs::rename(temporary, path)
}

/// The layout last written under an instance's state directory, as
/// `{single, owners}`, or `None` when there is none. It outlives a clean stop.
/// A directory the owner chose itself is listed too, but `cardo graphs move`
/// uses it only while that owner is live.
pub fn read(state: &Path) -> Option<Value> {
    serde_json::from_slice(&std::fs::read(state.join("graph-locations.json")).ok()?).ok()
}

/// Each owner's directory of saved graphs in a layout, by owner name.
pub fn owners(layout: &Value) -> BTreeMap<String, PathBuf> {
    layout["owners"]
        .as_object()
        .into_iter()
        .flatten()
        .filter_map(|(owner, path)| {
            path.as_str()
                .map(|path| (owner.clone(), PathBuf::from(path)))
        })
        .collect()
}
