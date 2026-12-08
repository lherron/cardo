//! Reconcile module trees after two matching observations at least one watch interval apart.
use super::ordered::{Observation, candidate_fingerprint};
use super::{Dirs, ModuleRoots, Origin, Refused, lock};
use crate::authoring::ModuleState;
use crate::parts::DirectoryCommands;
use crossbeam_channel::{Receiver, Sender, bounded, select_biased};
use notify::event::{AccessKind, AccessMode, EventKind};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime};

mod native;
use native::{Native, touches};

const RECOVERY_INTERVAL: Duration = Duration::from_secs(30);
const MAX_EVENT_PATHS: usize = 1024;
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

#[derive(Default)]
struct Changes {
    paths: BTreeSet<PathBuf>,
    inventory: bool,
    admissions: BTreeSet<PathBuf>,
    full: bool,
    rescan: bool,
    error: Option<String>,
}

impl Changes {
    fn affects(&self, roots: &[PathBuf]) -> bool {
        self.full
            || self
                .paths
                .iter()
                .any(|event| roots.iter().any(|root| touches(event, root)))
    }
}

pub(super) struct Inbox {
    pending: Mutex<Changes>,
    wake: Sender<()>,
}

impl Inbox {
    fn update(&self, update: impl FnOnce(&mut Changes)) {
        update(&mut lock(&self.pending));
        let _ = self.wake.try_send(());
    }

    fn paths(&self, paths: Vec<PathBuf>) {
        self.update(|changes| {
            if !changes.full {
                changes.paths.extend(paths);
                if changes.paths.len() > MAX_EVENT_PATHS {
                    changes.paths.clear();
                    changes.full = true;
                }
            }
        });
    }

    fn event(&self, event: notify::Result<notify::Event>) {
        match event {
            Ok(event) if event.need_rescan() || event.paths.is_empty() => {
                self.update(|changes| changes.rescan = true);
            }
            Ok(event)
                if !event.kind.is_access()
                    || matches!(
                        event.kind,
                        EventKind::Access(AccessKind::Close(AccessMode::Write))
                    ) =>
            {
                self.paths(event.paths);
            }
            Ok(_) => {}
            Err(error) => self.update(|changes| changes.error = Some(error.to_string())),
        }
    }
}

pub(crate) struct Watcher {
    stop: Option<Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl Watcher {
    pub(crate) fn start(
        dirs: &Arc<Dirs>,
        client: Arc<dyn DirectoryCommands>,
        interval: Duration,
    ) -> Result<Self, String> {
        let (stop, stopped) = bounded::<()>(0);
        let (wake, wakes) = bounded(1);
        let inbox = Arc::new(Inbox {
            pending: Mutex::default(),
            wake,
        });
        *lock(&dirs.watch_inbox) = Some(inbox.clone());
        let dirs = Arc::downgrade(dirs);
        let thread = std::thread::Builder::new()
            .name("cardo-dir-watch".into())
            .spawn(move || {
                run(
                    dirs,
                    client.as_ref(),
                    interval,
                    inbox,
                    wakes,
                    stopped,
                    Native::open,
                )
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

fn run(
    dirs: Weak<Dirs>,
    client: &dyn DirectoryCommands,
    interval: Duration,
    inbox: Arc<Inbox>,
    wakes: Receiver<()>,
    stopped: Receiver<()>,
    open: impl Fn(Arc<Inbox>) -> notify::Result<Box<dyn notify::Watcher>>,
) {
    let mut state = Reconciliation::default();
    let mut native = None;
    let mut recovery = Instant::now();
    let mut poll = recovery;
    let mut degraded = false;
    loop {
        if stopped.try_recv() != Err(crossbeam_channel::TryRecvError::Empty) {
            break;
        }
        let Some(dirs) = dirs.upgrade() else { break };
        let mut changes = std::mem::take(&mut *lock(&inbox.pending));
        let now = Instant::now();

        if changes.rescan {
            native = None;
            recovery = now;
        }
        let mut error = changes.error.take();
        if error.is_none() && recovery <= now {
            changes.full = true;
            recovery = now + RECOVERY_INTERVAL;
            if native.is_none() {
                match open(inbox.clone()) {
                    Ok(watcher) => native = Some(Native::new(watcher)),
                    Err(failed) => error = Some(failed.to_string()),
                }
            }
        }
        let polling = native.is_none() && poll <= now;
        changes.full |= polling;
        let roots = dirs.options.roots.paths();
        let mut paths = None;
        if changes.full || changes.inventory || !changes.paths.is_empty() || error.is_some() {
            let inventory = dirs.watched_modules();
            let targets: BTreeSet<_> = roots.iter().chain(inventory.keys()).cloned().collect();
            changes
                .paths
                .retain(|event| targets.iter().any(|path| touches(event, path)));
            if error.is_none()
                && (changes.full
                    || changes.inventory
                    || changes
                        .paths
                        .iter()
                        .any(|event| targets.iter().any(|path| path.starts_with(event))))
                && let Some(backend) = &mut native
            {
                match backend.sync(&targets) {
                    // FSEvents restarts its stream for a registration change.
                    // Compare after the new stream covers the tree again.
                    Ok(changed) => changes.full |= changed,
                    Err(failed) => error = Some(failed.to_string()),
                }
            }
            paths = Some(inventory);
        }
        if let Some(error) = error {
            native = None;
            if !degraded {
                log_mode(&dirs, "polling", Some(&error));
            }
            degraded = true;
            recovery = Instant::now() + RECOVERY_INTERVAL;
            changes.full = true;
        } else if degraded && native.is_some() {
            log_mode(&dirs, "native", None);
            degraded = false;
        }
        if native.is_none() && changes.full {
            poll = Instant::now() + interval;
        }

        if changes.full || changes.inventory || !changes.paths.is_empty() || state.due(now) {
            state.scan(
                &dirs,
                client,
                interval,
                &changes,
                paths.unwrap_or_else(|| dirs.watched_modules()),
            );
        }
        drop(dirs);
        let next = state.deadline().unwrap_or(recovery).min(recovery);
        let next = if native.is_none() {
            next.min(poll)
        } else {
            next
        };
        select_biased! {
            recv(stopped) -> _ => break,
            recv(wakes) -> _ => {},
            default(next.saturating_duration_since(Instant::now())) => {},
        }
    }
}

fn log_mode(dirs: &Dirs, mode: &str, error: Option<&str>) {
    cardo_runtime::perf::emit_log(json!({
        "ts": crate::log::now(),
        "level": if error.is_some() { "warn" } else { "info" },
        "component": "modules",
        "event": "module.watch_mode",
        "data": { "mount": dirs.mount, "mode": mode, "error": error },
    }));
}

#[derive(Default)]
struct Reconciliation {
    ordinary: BTreeMap<PathBuf, Seen>,
    discovered: BTreeMap<PathBuf, String>,
    ordered: BTreeMap<String, BTreeMap<PathBuf, Seen>>,
}

struct Seen {
    fingerprint: Fingerprint,
    quiet_at: Instant,
    next: Option<Instant>,
}

impl Seen {
    fn sample<'a>(
        observations: &'a mut BTreeMap<PathBuf, Self>,
        path: &Path,
        current: Fingerprint,
        interval: Duration,
        admitted: Option<&Fingerprint>,
        now: Instant,
    ) -> &'a mut Self {
        let seen = observations.entry(path.to_owned()).or_insert_with(|| {
            let quiet_at = if admitted == Some(&current) {
                now
            } else {
                now + interval
            };
            Self {
                fingerprint: current.clone(),
                quiet_at,
                next: (quiet_at > now).then_some(quiet_at),
            }
        });
        if seen.fingerprint != current {
            seen.fingerprint = current;
            seen.quiet_at = now + interval;
            seen.next = Some(seen.quiet_at);
        }
        seen
    }

    fn due(&self, now: Instant) -> bool {
        self.next.is_some_and(|deadline| deadline <= now)
    }

    fn retry(&mut self, interval: Duration) {
        self.next = Some(Instant::now() + interval);
    }
}

struct Module {
    name: String,
    origin: Origin,
    admitted: Option<Fingerprint>,
}

impl Reconciliation {
    fn deadline(&self) -> Option<Instant> {
        self.ordinary
            .values()
            .chain(self.ordered.values().flat_map(BTreeMap::values))
            .filter_map(|seen| seen.next)
            .min()
    }

    fn due(&self, now: Instant) -> bool {
        self.deadline().is_some_and(|deadline| deadline <= now)
    }

    fn scan(
        &mut self,
        dirs: &Dirs,
        client: &dyn DirectoryCommands,
        interval: Duration,
        changes: &Changes,
        mut paths: BTreeMap<PathBuf, Module>,
    ) {
        let now = Instant::now();
        match &dirs.options.roots {
            ModuleRoots::Ordered(roots) => {
                let discover = changes.affects(roots);
                if discover
                    || self
                        .ordered
                        .values()
                        .any(|paths| paths.values().any(|seen| seen.due(now)))
                {
                    self.scan_ordered(dirs, client, interval, changes, roots, discover);
                }
            }
            ModuleRoots::Single(root) if changes.affects(std::slice::from_ref(root)) => {
                self.discovered = dirs.discover_modules(root);
            }
            _ => {}
        }
        for (path, name) in &self.discovered {
            paths.entry(path.clone()).or_insert_with(|| Module {
                name: name.clone(),
                origin: Origin::ModulesDir,
                admitted: None,
            });
        }
        self.ordinary
            .retain(|path, _| paths.contains_key(path) && !changes.admissions.contains(path));
        for (path, module) in paths {
            let due = self.ordinary.get(&path).is_some_and(|seen| seen.due(now));
            let new_path = changes.inventory && !self.ordinary.contains_key(&path);
            let affected = changes.paths.iter().any(|event| touches(event, &path));
            if !(due || changes.full || new_path || affected) {
                continue;
            }
            let current = candidate_fingerprint(&path);
            let sampled_at = Instant::now();
            let seen = Seen::sample(
                &mut self.ordinary,
                &path,
                current,
                interval,
                module.admitted.as_ref(),
                sampled_at,
            );
            if seen.due(sampled_at) {
                seen.next = None;
                if !dirs.reconcile(client, &path, &module, &seen.fingerprint) {
                    seen.retry(interval);
                }
            }
        }
    }

    fn scan_ordered(
        &mut self,
        dirs: &Dirs,
        client: &dyn DirectoryCommands,
        interval: Duration,
        changes: &Changes,
        roots: &[PathBuf],
        discover: bool,
    ) {
        let names = if discover {
            let names = dirs.ordered_directories();
            self.ordered.retain(|name, _| names.contains(name));
            names
        } else {
            self.ordered.keys().cloned().collect()
        };
        for name in names {
            let now = Instant::now();
            let observations = self.ordered.entry(name.clone()).or_default();
            if !changes.full
                && !observations.values().any(|seen| seen.due(now))
                && !changes.paths.iter().any(|event| {
                    roots.iter().any(|root| {
                        // An event at the root or its ancestor affects all names.
                        root.starts_with(event) || touches(event, &root.join(&name))
                    })
                })
            {
                continue;
            }
            let candidates: Vec<_> = dirs
                .ordered_paths(&name)
                .map(|path| {
                    let current = candidate_fingerprint(&path);
                    let now = Instant::now();
                    let seen = Seen::sample(observations, &path, current, interval, None, now);
                    let quiet = seen.quiet_at <= now;
                    if seen.due(now) {
                        seen.next = None;
                    }
                    Observation {
                        path,
                        fingerprint: seen.fingerprint.clone(),
                        quiet,
                        deferred: quiet && seen.next.is_some(),
                    }
                })
                .collect();
            let result = dirs.reconcile_ordered(
                client,
                &name,
                &candidates,
                super::reload::Cause::Watch,
                |path| {
                    if let Some(seen) = observations.get_mut(path) {
                        seen.retry(interval);
                    }
                },
            );
            if result.is_err()
                && observations.values().all(|seen| seen.next.is_none())
                && let Some(seen) = observations.values_mut().next()
            {
                // The selection lock caught an edit after our observation.
                seen.retry(interval);
            }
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

    pub(super) fn wake_watch_admission(&self, path: PathBuf) {
        if let Some(inbox) = &*lock(&self.watch_inbox) {
            inbox.update(|changes| {
                changes.inventory = true;
                changes.admissions.insert(path);
            });
        }
    }

    pub(super) fn wake_watch_inventory(&self, path: Option<PathBuf>) {
        if let Some(inbox) = &*lock(&self.watch_inbox) {
            inbox.update(|changes| {
                changes.inventory = true;
                if let Some(path) = path {
                    changes.paths.insert(path);
                }
            });
        }
    }

    fn watched_modules(&self) -> BTreeMap<PathBuf, Module> {
        let mut paths = BTreeMap::new();
        for loaded in lock(&self.loaded)
            .values()
            .filter(|l| l.origin != Origin::Ordered)
        {
            paths.insert(
                loaded.path.clone(),
                Module {
                    name: loaded.name.clone(),
                    origin: loaded.origin,
                    admitted: Some(loaded.fingerprint.clone()),
                },
            );
        }
        for (path, row) in lock(&self.module_rows).iter() {
            let origin = match row["origin"].as_str() {
                Some("build") => Origin::Build,
                Some("load") => Origin::Load,
                _ if matches!(self.options.roots, ModuleRoots::Ordered(_)) => continue,
                _ => Origin::ModulesDir,
            };
            paths.entry(path.clone()).or_insert_with(|| Module {
                name: row["name"].as_str().unwrap_or_default().to_owned(),
                origin,
                admitted: None,
            });
        }
        paths
    }

    fn discover_modules(&self, root: &Path) -> BTreeMap<PathBuf, String> {
        let mut found = BTreeMap::new();
        let mut ignored = BTreeMap::new();
        for entry in std::fs::read_dir(root).into_iter().flatten().flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with('.') || !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                continue;
            }
            let path = entry.path();
            if super::manifest_path(&path).exists() {
                found.insert(path, name);
            } else {
                ignored.insert(path, (name, "no module.json or app.json"));
            }
        }
        self.note_ignored(ignored);
        found
    }

    fn reconcile(
        &self,
        client: &dyn DirectoryCommands,
        path: &Path,
        module: &Module,
        expected: &Fingerprint,
    ) -> bool {
        let _changing = lock(&self.changing);
        let name = &module.name;
        let origin = module.origin;
        let loaded = module.admitted.is_some();
        let active = lock(&self.loaded)
            .get(name)
            .map(|module| module.path.clone());
        if loaded && active.as_deref() != Some(path) {
            return true;
        }
        if !loaded && origin != Origin::ModulesDir && !lock(&self.module_rows).contains_key(path) {
            // A deliberate unload can retire a remembered path after our snapshot.
            return true;
        }
        if candidate_fingerprint(path) != *expected {
            return false;
        }
        if expected.is_none() {
            if loaded {
                if origin == Origin::Load {
                    lock(&self.failed).push(json!({"name":name, "path":path}));
                }
                if let Err(error) = self.unload_locked(client, name) {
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
            let row = self.refresh_locked(client, name, super::reload::Cause::Watch);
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
        match self.load_locked(client, path, origin) {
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
