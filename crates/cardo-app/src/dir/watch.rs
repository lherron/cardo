//! Reconcile module trees after two matching observations at least one watch interval apart.
use super::ordered::{Observation, candidate_fingerprint};
use super::{Dirs, ModuleRoots, Origin, Refused, lock};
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
    quiet_observations(paths.iter().cloned(), fingerprint);
}

/// Returns the observations that passed the explicit quiet-tree interval.
pub(super) fn quiet_observations(
    paths: impl IntoIterator<Item = PathBuf>,
    observe: impl Fn(&Path) -> Fingerprint,
) -> BTreeMap<PathBuf, Fingerprint> {
    let mut seen: BTreeMap<_, _> = paths
        .into_iter()
        .map(|path| {
            let print = observe(&path);
            (path, print)
        })
        .collect();
    let mut pending: Vec<_> = if seen.values().any(Option::is_some) {
        seen.keys().cloned().collect()
    } else {
        Vec::new()
    };
    while !pending.is_empty() {
        std::thread::sleep(EXPLICIT_QUIET_INTERVAL);
        pending.retain(|path| {
            let previous = seen.get_mut(path).expect("pending observation");
            let current = observe(path);
            let changed = current != *previous;
            *previous = current;
            changed && previous.is_some()
        });
    }
    seen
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
                let mut ordered = BTreeMap::new();
                loop {
                    let Some(dirs) = dirs.upgrade() else { break };
                    dirs.scan_ordered(client.as_ref(), &mut ordered);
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
    /// Logs newly ignored subdirectories and retains them for status.
    pub(super) fn note_ignored(&self, now: BTreeMap<PathBuf, (String, &'static str)>) {
        let mut ignored = lock(&self.ignored);
        for (path, (name, reason)) in &now {
            if ignored.get(path).is_none_or(|row| row["reason"] != *reason) {
                super::programs::log_ignored(name, path, reason);
            }
        }
        *ignored = now
            .into_iter()
            .map(|(path, (name, reason))| {
                let row = json!({
                    "name": name,
                    "path": path,
                    "reason": reason,
                    "fix": if reason == "shipped-only module" {
                        "move the directory out of the higher-priority root"
                    } else {
                        "add module.json with a name matching the directory, or move the directory out"
                    },
                });
                (path, row)
            })
            .collect();
    }

    /// Discovered subdirectories ignored by the loader.
    pub(crate) fn ignored(&self) -> Vec<Value> {
        lock(&self.ignored).values().cloned().collect()
    }

    fn scan_ordered(
        &self,
        client: &dyn DirectoryCommands,
        observed: &mut BTreeMap<PathBuf, Fingerprint>,
    ) {
        let mut next = BTreeMap::new();
        for name in self.ordered_directories() {
            let candidates: Vec<_> = self
                .ordered_paths(&name)
                .map(|path| {
                    let fingerprint = candidate_fingerprint(&path);
                    let quiet = observed.get(&path) == Some(&fingerprint);
                    next.insert(path.clone(), fingerprint.clone());
                    Observation {
                        path,
                        fingerprint,
                        quiet,
                    }
                })
                .collect();
            let _ = self.reconcile_ordered(client, &name, &candidates, super::reload::Cause::Watch);
        }
        *observed = next;
    }

    fn scan(
        &self,
        client: &dyn DirectoryCommands,
        observed: &mut BTreeMap<PathBuf, (Fingerprint, bool)>,
    ) {
        let mut paths = BTreeMap::new();
        for loaded in lock(&self.loaded)
            .values()
            .filter(|l| l.origin != Origin::Ordered)
        {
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
            if origin == Origin::ModulesDir && matches!(self.options.roots, ModuleRoots::Ordered(_))
            {
                continue;
            }
            paths.entry(path.clone()).or_insert_with(|| {
                (
                    row["name"].as_str().unwrap_or_default().to_owned(),
                    origin,
                    false,
                )
            });
        }
        if let ModuleRoots::Single(root) = &self.options.roots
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
                    ignored.insert(path, (name, "no module.json or app.json"));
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
        if error.code != "waiting" {
            super::programs::log_refused(name, &error.row());
        }
        self.set_module_failure(path, name, origin, error);
    }

    pub(super) fn set_module_failure(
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
