//! Reconcile module trees after two matching observations at least one watch interval apart.
use super::{Dirs, Origin, Refused, lock};
use crate::authoring::ModuleState;
use crate::parts::DirectoryCommands;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime};

const EXPLICIT_QUIET_INTERVAL: Duration = Duration::from_secs(1);
pub(super) type Fingerprint = Option<Vec<(PathBuf, u64, Option<SystemTime>)>>;

pub(super) fn fingerprint(root: &Path) -> Fingerprint {
    fn visit(root: &Path, path: &Path, files: &mut Vec<(PathBuf, u64, Option<SystemTime>)>) {
        let Ok(entries) = std::fs::read_dir(root.join(path)) else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            if name.to_string_lossy().starts_with('.') || name == "__pycache__" {
                continue;
            }
            let relative = path.join(name);
            let Ok(info) = std::fs::symlink_metadata(entry.path()) else {
                continue;
            };
            if info.is_dir() {
                visit(root, &relative, files);
            } else {
                files.push((relative, info.len(), info.modified().ok()));
            }
        }
    }
    if !root.is_dir() {
        return None;
    }
    let mut files = Vec::new();
    visit(root, Path::new(""), &mut files);
    files.sort_unstable();
    Some(files)
}

pub(super) fn refuse_symlinks(root: &Path) -> Result<(), Refused> {
    fn find(path: &Path) -> Option<PathBuf> {
        let info = std::fs::symlink_metadata(path).ok()?;
        if info.is_symlink() {
            return Some(path.to_owned());
        }
        if info.is_dir() {
            let mut entries: Vec<_> = std::fs::read_dir(path)
                .ok()?
                .flatten()
                .map(|e| e.path())
                .collect();
            entries.sort_unstable();
            return entries.iter().find_map(|entry| find(entry));
        }
        None
    }
    if let Some(path) = find(root) {
        return Err(Refused::one(
            root,
            &path.display().to_string(),
            "symlink_refused",
            "the modules directory cannot load a module containing a symlink".into(),
            "copy the file or directory into the module".into(),
        ));
    }
    Ok(())
}

/// A synchronous explicit load observes the quiet-tree rule at a fixed interval.
pub(super) fn wait_quiet(path: &Path) {
    wait_quiet_all(std::slice::from_ref(&path.to_path_buf()));
}

/// The quiet-tree rule for several trees at once: one interval for all of
/// them, then another only while some tree is still changing.
pub(super) fn wait_quiet_all(paths: &[std::path::PathBuf]) {
    let mut pending: Vec<_> = paths
        .iter()
        .filter_map(|path| fingerprint(path).map(|print| (path, print)))
        .collect();
    while !pending.is_empty() {
        std::thread::sleep(EXPLICIT_QUIET_INTERVAL);
        pending = pending
            .into_iter()
            .filter_map(|(path, previous)| {
                let current = fingerprint(path)?;
                (current != previous).then_some((path, current))
            })
            .collect();
    }
}

pub(crate) struct Watcher {
    stop: Option<mpsc::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl Watcher {
    pub(crate) fn start(
        dirs: Weak<Dirs>,
        client: Arc<dyn DirectoryCommands>,
        interval: Duration,
    ) -> Result<Self, String> {
        let (stop, stopped) = mpsc::channel();
        let thread = std::thread::Builder::new()
            .name("cardo-dir-watch".into())
            .spawn(move || {
                let mut observed = BTreeMap::<PathBuf, (Fingerprint, bool)>::new();
                loop {
                    let Some(dirs) = dirs.upgrade() else { break };
                    dirs.scan(client.as_ref(), &mut observed);
                    drop(dirs);
                    if !matches!(
                        stopped.recv_timeout(interval),
                        Err(mpsc::RecvTimeoutError::Timeout)
                    ) {
                        break;
                    }
                }
            })
            .map_err(|e| e.to_string())?;
        Ok(Self {
            stop: Some(stop),
            thread: Some(thread),
        })
    }
}

impl Drop for Watcher {
    fn drop(&mut self) {
        drop(self.stop.take());
        if let Some(thread) = self.thread.take()
            && thread.thread().id() != std::thread::current().id()
        {
            let _ = thread.join();
        }
    }
}

impl Dirs {
    /// Records the modules directory's subdirectories that hold no manifest,
    /// logging `module.ignored` once when one appears.
    fn note_ignored(&self, now: BTreeMap<PathBuf, String>) {
        let mut ignored = lock(&self.ignored);
        for (path, name) in &now {
            if !ignored.contains_key(path) {
                super::programs::log_ignored(name, path);
            }
        }
        *ignored = now
            .into_iter()
            .map(|(path, name)| {
                let row = json!({
                    "name": name,
                    "path": path,
                    "reason": "no module.json or app.json",
                    "fix": "add module.json with a name matching the directory, or move the directory out",
                });
                (path, row)
            })
            .collect();
    }

    /// The modules directory's subdirectories that are not modules.
    pub(crate) fn ignored(&self) -> Vec<Value> {
        lock(&self.ignored).values().cloned().collect()
    }

    fn scan(
        &self,
        client: &dyn DirectoryCommands,
        observed: &mut BTreeMap<PathBuf, (Fingerprint, bool)>,
    ) {
        let mut paths = BTreeMap::new();
        for loaded in lock(&self.loaded).values() {
            paths.insert(
                loaded.path.clone(),
                (loaded.name.clone(), loaded.origin, true),
            );
        }
        for (path, row) in lock(&self.module_rows).iter() {
            let origin = match row["origin"].as_str() {
                Some("build") => Origin::Build,
                Some("load") => Origin::Load,
                _ => Origin::ModulesDir,
            };
            paths.entry(path.clone()).or_insert_with(|| {
                (
                    row["name"].as_str().unwrap_or_default().to_owned(),
                    origin,
                    false,
                )
            });
        }
        if let Some(root) = &self.options.modules_dir
            && let Ok(entries) = std::fs::read_dir(root)
        {
            let mut ignored = BTreeMap::new();
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                if name.starts_with('.') || !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                    continue;
                }
                let path = entry.path();
                // A subdirectory with no manifest is not a module (T-14134 §3).
                // It is reported apart from module rows, never as a refused module.
                if super::manifest_path(&path).exists() {
                    paths
                        .entry(path)
                        .or_insert((name, Origin::ModulesDir, false));
                } else {
                    ignored.insert(path, name);
                }
            }
            self.note_ignored(ignored);
        }
        observed.retain(|path, _| paths.contains_key(path));
        for (path, (name, origin, loaded)) in paths {
            let current = if !super::manifest_path(&path).exists() {
                None
            } else {
                fingerprint(&path)
            };
            use std::collections::btree_map::Entry;
            let observation = match observed.entry(path.clone()) {
                Entry::Vacant(entry) => {
                    entry.insert((current, false));
                    continue;
                }
                Entry::Occupied(entry) => entry.into_mut(),
            };
            if observation.0 != current {
                *observation = (current, false);
                continue;
            }
            if observation.1 {
                continue;
            }
            observation.1 = self.reconcile(client, &path, &name, origin, loaded, current.is_some());
        }
    }

    fn reconcile(
        &self,
        client: &dyn DirectoryCommands,
        path: &Path,
        name: &str,
        origin: Origin,
        loaded: bool,
        present: bool,
    ) -> bool {
        if !present {
            if loaded {
                if origin == Origin::Load {
                    lock(&self.failed).push(json!({"name":name, "path":path}));
                }
                if let Err(error) = self.unload(client, name) {
                    self.record_module_failure(path, name, origin, &error);
                    return true;
                }
            }
            let mut rows = lock(&self.module_rows);
            if origin == Origin::ModulesDir {
                rows.remove(path);
            } else if loaded {
                rows.insert(
                    path.to_owned(),
                    json!({
                        "name":name, "path":path, "origin":origin.name(), "state":ModuleState::Stopped.as_str(),
                    }),
                );
            }
            return true;
        }
        if loaded {
            if origin == Origin::ModulesDir
                && let Err(error) = refuse_symlinks(path)
            {
                self.record_module_failure(path, name, origin, &error);
                return true;
            }
            let row = self.refresh(client, name, super::reload::Cause::Watch);
            if row["hot"]["outcome"] == "refused" {
                let refusal = Refused::new(
                    path,
                    row["hot"]["violations"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default(),
                );
                self.record_module_failure(path, name, origin, &refusal);
                return refusal.code != "waiting";
            }
            lock(&self.module_rows).remove(path);
            return true;
        }
        lock(&self.module_rows).insert(
            path.to_owned(),
            json!({
                "name": name, "path": path, "origin": origin.name(), "state": ModuleState::Loading.as_str(),
            }),
        );
        match self.load(client, path, origin) {
            Ok(_) => {
                lock(&self.module_rows).remove(path);
                true
            }
            Err(error) => {
                self.record_module_failure(path, name, origin, &error);
                error.code != "waiting"
            }
        }
    }

    pub(super) fn record_module_failure(
        &self,
        path: &Path,
        name: &str,
        origin: Origin,
        error: &Refused,
    ) {
        let state = if error.code == "waiting" {
            ModuleState::Waiting
        } else {
            ModuleState::Refused
        };
        if state == ModuleState::Refused {
            super::programs::log_refused(name, &error.row());
        }
        lock(&self.module_rows).insert(
            path.to_owned(),
            json!({
                "name": name, "path": path, "origin": origin.name(), "state": state.as_str(),
                "code": error.code, "message": error.message, "violations": error.violations,
                "last_error": error.message, "at": crate::log::now(),
            }),
        );
    }
}
