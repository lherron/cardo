//! The watcher of loaded directories (design `cardo-lattice-v1.md` §3.5):
//! one `notify` watcher per kernel, one recursive watch per loaded
//! directory, and one thread that turns file events into [`Dirs::refresh`].
//!
//! Events are taken in batches: the thread waits for one, takes every one
//! already queued with it, and refreshes each directory they touch once.
//! A refresh compares bytes with what the directory last loaded, so an
//! event that changed nothing (an editor's temporary file, a second event
//! for one save) changes nothing. Events that arrive while a refresh runs
//! are the next batch, so a write that lands mid-reload is loaded after it.

use super::Dirs;
use super::reload::Cause;
use notify::{RecommendedWatcher, RecursiveMode, Watcher as _};
use std::path::Path;
use std::sync::Weak;
use std::sync::mpsc;

pub(crate) struct Watcher {
    inner: RecommendedWatcher,
}

impl Watcher {
    /// Starts the watcher and its thread. The thread ends when the watcher
    /// is dropped or the directories are.
    pub(crate) fn start(
        dirs: Weak<Dirs>,
        client: std::sync::Arc<dyn crate::parts::DirectoryCommands>,
    ) -> Result<Watcher, String> {
        let (events, received) = mpsc::channel::<notify::Result<notify::Event>>();
        let inner = notify::recommended_watcher(events).map_err(|e| e.to_string())?;
        std::thread::Builder::new()
            .name("cardo-dir-watch".into())
            .spawn(move || {
                while let Ok(first) = received.recv() {
                    let mut paths = Vec::new();
                    for event in std::iter::once(first).chain(received.try_iter()).flatten() {
                        paths.extend(event.paths);
                    }
                    let Some(dirs) = dirs.upgrade() else {
                        break;
                    };
                    for name in dirs.touched(&paths) {
                        dirs.refresh(client.as_ref(), &name, Cause::Watch);
                    }
                }
            })
            .map_err(|e| e.to_string())?;
        Ok(Watcher { inner })
    }

    pub(crate) fn add(&mut self, dir: &Path) -> Result<(), String> {
        self.inner
            .watch(dir, RecursiveMode::Recursive)
            .map_err(|e| e.to_string())
    }

    pub(crate) fn remove(&mut self, dir: &Path) {
        let _ = self.inner.unwatch(dir);
    }
}
