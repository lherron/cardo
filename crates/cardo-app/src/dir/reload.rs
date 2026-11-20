//! The reload contract for a loaded directory (design `cardo-lattice-v1.md`
//! §3.5, §3.6): the hot and the warm level.
//!
//! **Hot.** The hot set is `app.json`, `types/*.json`, `interfaces/*.json`,
//! `operations/*.py`, `checks/*.py`, `guides/*.md` and every file under
//! `data/` (§3.5.1). When its bytes differ from what was last loaded or
//! tried, the directory is checked again, its handlers load in a fresh
//! handler process beside the one serving, and one `registry.reload`
//! enables the new declarations, which raises the generation by one. A
//! graph added to `app.json` is then opened, one removed is closed (what it
//! saved stays in the instance's state), and one whose entry changed is
//! closed and opened again. A check, a load or a reload that refuses leaves
//! the running generation serving and its process running. The old process
//! is retired: the calls it is running finish within their own deadlines
//! (`process.rs`), an unfenced or read call returns its result, and a write
//! handler's proposal is refused `registry_generation_moved` by the owner.
//!
//! **Warm.** A `programs/<name>.py` whose bytes changed restarts alone: the
//! old process is stopped as `unload` stops it, and a new one is started.
//! A program added is started and one removed is stopped. Nothing else of
//! the directory, and no other directory, is touched.
//!
//! **One report.** Each change at either level is one event on the owner's
//! stream (`registry.reloaded`, `program.restarted`) and one kernel log
//! line. A refused hot change is a `registry.reloaded` with `outcome:
//! refused`, the generation still serving and its violations. The last
//! change at each level is in `kernel.status`'s `changes`, with one
//! violation and fix line per problem when it was refused.
//! `kernel.reload` (`cardo <mount> reload`) runs the same comparison for
//! every loaded directory now; with nothing changed it changes nothing and
//! says so.

use super::process::{self, HandlerProcess};
use super::{Dirs, Program, Refused, lock, violation};
use crate::log::Logger;
use crate::parts::{Failed, send_directory as send_with_directory, send_to as send};
use cardo_runtime::core_adapter::Announcement;
use cardo_runtime::service::{CommandOutcome, RequestOutcome};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

/// A directory's files by their path under it, and their bytes.
pub(crate) type Files = BTreeMap<String, Vec<u8>>;

/// The hot set's files (§3.5). `requirements.txt` is not among them: it is
/// compared at each reload by the environment check (§3.7).
pub(crate) fn hot_files(dir: &Path) -> Files {
    let mut files = Files::new();
    for name in ["app.json", "rules.py"] {
        if let Ok(bytes) = std::fs::read(dir.join(name)) {
            files.insert(name.into(), bytes);
        }
    }
    for (folder, extension) in [
        ("types", "json"),
        ("operations", "py"),
        ("checks", "py"),
        ("migrations", "py"),
        ("guides", "md"),
        ("ledgers", "json"),
        ("interfaces", "json"),
    ] {
        for file in super::sorted_files(&dir.join(folder), extension) {
            if let (Some(name), Ok(bytes)) = (file.file_name(), std::fs::read(&file)) {
                files.insert(format!("{folder}/{}", name.to_string_lossy()), bytes);
            }
        }
    }
    data_files(dir, Path::new("data"), &mut files);
    files
}

/// Every file under `data/`, recursively, by its path under the module.
/// Dotfiles and `__pycache__` are skipped and symlinks are not followed.
fn data_files(dir: &Path, relative: &Path, files: &mut Files) {
    let Ok(entries) = std::fs::read_dir(dir.join(relative)) else {
        return;
    };
    let mut entries: Vec<_> = entries.flatten().collect();
    entries.sort_by_key(|e| e.file_name());
    for entry in entries {
        let name = entry.file_name();
        if !data_name(&name.to_string_lossy()) {
            continue;
        }
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        let path = relative.join(&name);
        if kind.is_dir() {
            data_files(dir, &path, files);
        } else if kind.is_file()
            && let Ok(bytes) = std::fs::read(dir.join(&path))
        {
            files.insert(path.to_string_lossy().into_owned(), bytes);
        }
    }
}

fn data_name(name: &str) -> bool {
    !name.starts_with('.') && name != "__pycache__"
}

/// `programs/*.py` by program name (the file's stem), in name order.
pub(crate) fn program_files(dir: &Path) -> Vec<(String, Vec<u8>)> {
    super::sorted_files(&dir.join("programs"), "py")
        .into_iter()
        .filter_map(|file| {
            let stem = file.file_stem()?.to_str()?.to_string();
            Some((stem, std::fs::read(&file).ok()?))
        })
        .collect()
}

/// Whether a change at `relative` (a path under the directory) can touch
/// the hot or the warm level. The comparison of bytes decides; this only
/// spares the watcher reading the directory for a file it never loads.
pub(crate) fn watched(relative: &Path) -> bool {
    let mut parts = relative
        .components()
        .map(|c| c.as_os_str().to_string_lossy());
    match parts.next().as_deref() {
        None => true,
        Some("app.json" | "rules.py") => true,
        Some(
            "types" | "operations" | "checks" | "migrations" | "guides" | "programs" | "ledgers"
            | "interfaces",
        ) => !parts.any(|part| part == "__pycache__"),
        Some("data") => parts.all(|part| data_name(&part)),
        _ => false,
    }
}

/// What reloading needs once the kernel serves: the owner's event stream,
/// the kernel log and the watcher (whose thread holds the owner's client).
pub(crate) type Announce = Arc<dyn Fn(Announcement, Value) + Send + Sync>;
pub(crate) struct Live {
    pub(crate) announcer: Option<Announce>,
    pub(crate) log: Option<Logger>,
    pub(crate) watcher: Option<super::watch::Watcher>,
}

/// The last change at the hot and at the warm level.
#[derive(Default)]
pub(crate) struct Changes {
    hot: Option<Value>,
    warm: Option<Value>,
}

impl Changes {
    pub(crate) fn to_json(&self) -> Value {
        json!({"hot": self.hot, "warm": self.warm})
    }
}

/// Why a directory was compared again.
#[derive(Clone, Copy)]
pub(crate) enum Cause {
    /// The watcher saw a file change.
    Watch,
    /// `kernel.reload`.
    Command,
}

impl Cause {
    fn name(self) -> &'static str {
        match self {
            Cause::Watch => "watch",
            Cause::Command => "command",
        }
    }
}

/// A hot reload that the registry took.
struct Reloaded {
    generation: Value,
    opened: Vec<String>,
    closed: Vec<String>,
    /// A graph that did not open after the generation moved.
    violations: Vec<Value>,
}

impl Dirs {
    /// From now on the directories follow the reload contract: each loaded
    /// directory is watched, and each change reaches `client`'s owner,
    /// announced through `announcer`.
    pub(crate) fn watch(
        self: &Arc<Self>,
        client: Arc<dyn crate::parts::DirectoryCommands>,
        announcer: Option<Announce>,
    ) {
        let watcher = match super::watch::Watcher::start(Arc::downgrade(self), client) {
            Ok(watcher) => Some(watcher),
            Err(error) => {
                eprintln!(
                    "{}: directories are not watched ({error}); `cardo {} reload` applies a change",
                    self.mount, self.mount
                );
                None
            }
        };
        *lock(&self.live) = Some(Live {
            announcer,
            log: None,
            watcher,
        });
        let names: Vec<String> = lock(&self.loaded).keys().cloned().collect();
        for name in names {
            self.watch_path(&name);
        }
    }

    /// Kernel log lines for reloads go to `log` from now on.
    pub(crate) fn log_to(&self, log: Logger) {
        if let Some(live) = &mut *lock(&self.live) {
            live.log = Some(log);
        }
    }

    pub(super) fn watch_path(&self, name: &str) {
        let Some(path) = lock(&self.loaded).get(name).map(|l| l.path.clone()) else {
            return;
        };
        if let Some(watcher) = lock(&self.live).as_mut().and_then(|l| l.watcher.as_mut())
            && let Err(error) = watcher.add(&path)
        {
            eprintln!("{}: watch {}: {error}", self.mount, path.display());
        }
    }

    pub(super) fn unwatch_path(&self, path: &Path) {
        if let Some(watcher) = lock(&self.live).as_mut().and_then(|l| l.watcher.as_mut()) {
            watcher.remove(path);
        }
    }

    /// The loaded directories a changed path belongs to, when the path can
    /// touch what they load.
    pub(super) fn touched(&self, paths: &[std::path::PathBuf]) -> Vec<String> {
        let loaded = lock(&self.loaded);
        let mut names = Vec::new();
        for (name, dir) in loaded.iter() {
            let hit = paths
                .iter()
                .any(|path| path.strip_prefix(&dir.path).is_ok_and(watched));
            if hit {
                names.push(name.clone());
            }
        }
        names
    }

    /// `kernel.reload {name?}`: compares every loaded directory (or the one
    /// named) now, as the watcher would.
    pub(crate) fn reload(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        name: Option<&str>,
    ) -> Result<Value, Refused> {
        let names: Vec<String> = match name {
            Some(name) if lock(&self.loaded).contains_key(name) => vec![name.into()],
            Some(name) => {
                return Err(Refused::one(
                    Path::new(name),
                    "name",
                    "directory_unknown",
                    format!("no directory named {name:?} is loaded"),
                    format!(
                        "name one of the loaded directories `cardo {} status` lists",
                        self.mount
                    ),
                ));
            }
            None => lock(&self.loaded).keys().cloned().collect(),
        };
        let directories: Vec<Value> = names
            .iter()
            .map(|name| self.refresh(client, name, Cause::Command))
            .collect();
        let changed = directories.iter().any(|d| {
            d["hot"]["outcome"] != "unchanged"
                || d["warm"].as_array().is_some_and(|w| !w.is_empty())
        });
        Ok(json!({"changed": changed, "directories": directories}))
    }

    /// Compares directory `name` with what it last loaded, and applies what
    /// differs: its hot set, then its programs.
    pub(crate) fn refresh(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        name: &str,
        cause: Cause,
    ) -> Value {
        let _changing = lock(&self.changing);
        let Some((dir, attempted)) = lock(&self.loaded)
            .get(name)
            .map(|l| (l.path.clone(), l.hot.clone()))
        else {
            return json!({"directory": name, "unloaded": true});
        };
        let files = hot_files(&dir);
        let hot = if files == attempted {
            json!({"outcome": "unchanged"})
        } else {
            if let Some(loaded) = lock(&self.loaded).get_mut(name) {
                loaded.hot = files;
            }
            self.reload_hot(client, name, &dir, cause)
        };
        let warm = self.restart_programs(client, name, &dir, cause);
        json!({"directory": name, "hot": hot, "warm": warm})
    }

    fn reload_hot(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        name: &str,
        dir: &Path,
        cause: Cause,
    ) -> Value {
        let at = crate::log::now();
        match self.reload_declarations(client, name, dir) {
            Ok(done) => {
                let record = json!({"at": at, "directory": name, "cause": cause.name(),
                    "outcome": "reloaded", "generation": done.generation,
                    "graphs_opened": done.opened, "graphs_closed": done.closed,
                    "violations": done.violations});
                // Status first, then the event: a watcher that reads
                // kernel.status on the event must see this outcome there.
                lock(&self.changes).hot = Some(record.clone());
                self.announce(
                    Announcement::RegistryReloaded,
                    json!({"directory": name, "outcome": "reloaded", "generation": done.generation,
                        "cause": cause.name(), "graphs_opened": done.opened,
                        "graphs_closed": done.closed, "violations": done.violations}),
                );
                self.log("info", "dir.reloaded", &record);
                record
            }
            Err(refused) => {
                // The generation still serving, so a watcher sees it did not move.
                let generation = send(client, "registry.discover", json!({"protocol": 3}))
                    .map(|d| d["generation"].clone())
                    .unwrap_or(Value::Null);
                let record = json!({"at": at, "directory": name, "cause": cause.name(),
                    "outcome": "refused", "generation": generation, "code": refused.code,
                    "message": refused.message, "violations": refused.violations});
                lock(&self.changes).hot = Some(record.clone());
                self.announce(
                    Announcement::RegistryReloaded,
                    json!({"directory": name, "outcome": "refused", "generation": generation,
                        "cause": cause.name(), "code": refused.code, "violations": refused.violations}),
                );
                self.log("warn", "dir.reload_refused", &record);
                record
            }
        }
    }

    /// Steps 1 to 5 of a hot reload; a refusal before the registry takes
    /// the reload changes nothing.
    fn reload_declarations(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        name: &str,
        dir: &Path,
    ) -> Result<Reloaded, Refused> {
        // 1. The directory is checked as a load checks it.
        let mut checked = self.check(dir)?;
        self.check_routed(client, dir, &checked)?;
        let identity = checked.identity.clone();
        if checked.name != name {
            return Err(Refused::one(
                dir,
                "app.json.name",
                "name_changed",
                format!(
                    "app.json now names {:?}; the directory is loaded as {name:?}",
                    checked.name
                ),
                format!(
                    "a directory's name is fixed while it is loaded: put the name back, or `cardo {} unload {name}` and load it again",
                    self.mount
                ),
            ));
        }
        self.ledgers.check(dir, &checked.ledgers)?;
        // 2. Its environment is still the one it loaded with (§3.7). A
        // directory with no Python and no requirements has none.
        if process::has_python(dir) || dir.join("requirements.txt").exists() {
            self.interpreter(dir)?;
        }
        // 3. Nothing it declares is taken by the app or another directory,
        // and its handlers load in a fresh process.
        let taken = self.taken(client, dir, Some(name))?;
        let mut violations = taken.declarations(&checked);
        let mut process = None;
        if process::has_python(dir) {
            let (started, loaded) =
                self.start_process(name, dir, &checked.graphs, &checked.definitions())?;
            violations.extend(loaded.violations);
            violations.extend(taken.operations(&loaded.operations));
            checked.checks = loaded.checks;
            checked.operations = loaded.operations;
            process = Some(started);
        }
        violations.extend(checked.bind_operations(&taken));
        let stop = |process: &Option<Arc<HandlerProcess>>| {
            if let Some(process) = process {
                process.stop();
            }
        };
        if !violations.is_empty() {
            stop(&process);
            return Err(Refused::new(dir, violations));
        }
        if let Err(refused) = checked.check_checks(dir) {
            stop(&process);
            return Err(refused);
        }
        self.check_feeds(dir, &checked)?;
        // 4. One registry.reload; the source hands the owner the new process.
        if let Some(process) = &process {
            lock(&self.staged).insert(identity.clone(), process.clone());
        }
        let commands = self.commands_for(name, dir, &checked);
        if let Some(commands) = &commands {
            lock(&self.staged_commands).insert(identity.clone(), commands.clone());
        }
        let answer = send_with_directory(
            client,
            "registry.reload",
            checked.provider(),
            Some(dir.to_path_buf()),
        );
        lock(&self.staged).remove(&identity);
        lock(&self.staged_commands).remove(&identity);
        lock(&self.staged_rules).remove(&identity);
        let generation = match answer {
            Ok(answer) => answer["generation"].clone(),
            Err(failed) => {
                stop(&process);
                return Err(match failed {
                    Failed::Outcome(RequestOutcome::Command(CommandOutcome::Refused {
                        failure,
                    })) => Refused::from_failure(
                        dir,
                        failure,
                        "",
                        "fix the declarations the violation names",
                    ),
                    other => Refused::one(
                        dir,
                        "",
                        "reload_failed",
                        other.into_failure("registry.reload", "").message,
                        "read the kernel log".into(),
                    ),
                });
            }
        };
        // Only a change of ledger declarations activates them again; no other hot edit reaches a step after the
        // publish that can refuse (§3.5.1).
        let ledgers_changed = lock(&self.loaded)
            .get(name)
            .is_none_or(|l| l.ledgers != checked.ledgers);
        if ledgers_changed {
            self.ledgers.activate(name, &checked.ledgers).map_err(|e| {
                Refused::one(
                    dir,
                    "ledgers",
                    "ledger_unavailable",
                    e.to_string(),
                    "check the managed store and retry reload".into(),
                )
            })?;
        }
        self.stop_feeds(client, name);
        // The new generation serves. The old process finishes its calls.
        let (old, entries, graphs) = {
            let mut loaded = lock(&self.loaded);
            let loaded = loaded
                .get_mut(name)
                .expect("loaded, under the changing lock");
            loaded.operations = checked
                .operations
                .iter()
                .filter_map(|o| o["name"].as_str().map(str::to_owned))
                .collect();
            loaded.types = checked
                .types
                .iter()
                .filter_map(|t| t["name"].as_str().map(str::to_owned))
                .collect();
            loaded.commands = commands;
            loaded.ledgers = checked.ledgers.clone();
            (
                std::mem::replace(&mut loaded.process, process),
                loaded.entries.clone(),
                loaded.graphs.clone(),
            )
        };
        if let Some(old) = old {
            old.retire();
        }
        // 5. Graphs added are opened, removed are closed, changed are
        // opened again from what they saved.
        let entry = |list: &[Value], graph: &str| -> Option<Value> {
            list.iter().find(|e| e["graph"] == graph).cloned()
        };
        let mut open = graphs.clone();
        let mut closed = Vec::new();
        for graph in &graphs {
            if entry(&checked.graphs, graph) != entry(&entries, graph)
                && Self::close_graph(client, graph)
            {
                open.retain(|g| g != graph);
                closed.push(graph.clone());
            }
        }
        let mut opened = Vec::new();
        let mut graph_violations = Vec::new();
        for spec in &checked.graphs {
            let graph = spec["graph"].as_str().unwrap_or("").to_string();
            if open.contains(&graph) {
                continue;
            }
            match self.open_graph(client, dir, spec) {
                Ok(graph) => {
                    open.push(graph.clone());
                    opened.push(graph);
                }
                Err(refused) => graph_violations.extend(refused.violations),
            }
        }
        let feeds = self.start_feeds(client, dir, &checked);
        if let Some(loaded) = lock(&self.loaded).get_mut(name) {
            loaded.feeds = feeds;
            loaded.graphs = open;
            loaded.entries = checked.graphs;
        }
        self.changed();
        Ok(Reloaded {
            generation,
            opened,
            closed,
            violations: graph_violations,
        })
    }

    /// The warm level: each program whose file changed, appeared or went.
    fn restart_programs(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        name: &str,
        dir: &Path,
        cause: Cause,
    ) -> Vec<Value> {
        let files: BTreeMap<String, Vec<u8>> = program_files(dir).into_iter().collect();
        let mut programs = {
            let mut loaded = lock(&self.loaded);
            let Some(loaded) = loaded.get_mut(name) else {
                return Vec::new();
            };
            let unchanged = |p: &Program| files.get(&p.name) == Some(&p.source);
            if loaded.programs.iter().all(unchanged) && files.len() == loaded.programs.len() {
                return Vec::new();
            }
            std::mem::take(&mut loaded.programs)
        };
        let mut kept = Vec::new();
        let mut records = Vec::new();
        let generation = || {
            send(client, "registry.discover", json!({"protocol": 3}))
                .map(|d| d["generation"].clone())
                .unwrap_or(Value::Null)
        };
        for mut program in programs.drain(..) {
            match files.get(&program.name) {
                Some(source) if *source == program.source => kept.push(program),
                source => {
                    // Its operations answer program_unavailable from here
                    // until the new process runs (programs v1 §2).
                    for event in program.process.updates() {
                        program.last = super::event_row(&event);
                    }
                    let previous = program.last["pid"].clone();
                    program.process.request_stop();
                    program.process.stop();
                    let outcome = match source {
                        Some(source) => {
                            match self.restart_one(client, name, dir, &program.name, source.clone())
                            {
                                Some(started) => {
                                    let row = (started.last.clone(), "restarted");
                                    kept.push(started);
                                    row
                                }
                                None => (json!({"state": "stopped"}), "failed"),
                            }
                        }
                        None => (json!({"state": "stopped"}), "stopped"),
                    };
                    records.push((program.name.clone(), previous, outcome));
                }
            }
        }
        for (stem, source) in &files {
            if kept.iter().any(|p| &p.name == stem) || records.iter().any(|r| &r.0 == stem) {
                continue;
            }
            match self.restart_one(client, name, dir, stem, source.clone()) {
                Some(started) => {
                    records.push((stem.clone(), Value::Null, (started.last.clone(), "started")));
                    kept.push(started);
                }
                None => records.push((
                    stem.clone(),
                    Value::Null,
                    (json!({"state": "stopped"}), "failed"),
                )),
            }
        }
        kept.sort_by(|a, b| a.name.cmp(&b.name));
        if let Some(loaded) = lock(&self.loaded).get_mut(name) {
            loaded.programs = kept;
        }
        let generation = generation();
        let at = crate::log::now();
        records
            .into_iter()
            .map(|(program, previous, (last, outcome))| {
                let record = json!({"at": at, "directory": name, "program": format!("{name}.{program}"),
                    "cause": cause.name(), "outcome": outcome, "pid": last["pid"],
                    "previous_pid": previous, "state": last["state"], "generation": generation,
                    "violations": match outcome {
                        "failed" => json!([violation(&format!("programs/{program}.py"), "program_unavailable",
                            "the program did not start: no interpreter for the directory",
                            "install the app's Python (its `just install`), or set CARDO_PYTHON")]),
                        _ => json!([]),
                    }});
                lock(&self.changes).warm = Some(record.clone());
                self.announce(Announcement::ProgramRestarted, record.clone());
                self.log("info", "dir.program_restarted", &record);
                record
            })
            .collect()
    }

    /// Starts one program and waits for the supervisor's first word on it:
    /// `running` with its pid, or `restarting` when it did not start. The
    /// supervisor says one of them as soon as the spawn returns.
    fn restart_one(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        name: &str,
        dir: &Path,
        stem: &str,
        source: Vec<u8>,
    ) -> Option<Program> {
        let (said, first) = crossbeam_channel::bounded::<()>(1);
        let mut program = self.start_program(client, name, dir, stem, source, move || {
            let _ = said.try_send(());
        })?;
        let _ = first.recv();
        for event in program.process.updates() {
            program.last = super::event_row(&event);
        }
        Some(program)
    }

    fn announce(&self, kind: Announcement, detail: Value) {
        let announcer = lock(&self.live).as_ref().and_then(|l| l.announcer.clone());
        if let Some(announcer) = announcer {
            announcer(kind, detail);
        }
    }

    fn log(&self, level: &str, event: &str, data: &Value) {
        let log = lock(&self.live).as_ref().and_then(|l| l.log.clone());
        match log {
            Some(log) => log.line(level, event, data.clone()),
            None => eprintln!("{}: {event} {data}", self.mount),
        }
    }
}
