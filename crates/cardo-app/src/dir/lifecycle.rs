//! Directory load, unload, and declarations reserved by the running kernel.

use super::ledger::ledger_unavailable;
use super::*;
use std::sync::atomic::Ordering;

impl Dirs {
    pub(super) fn changed(&self) -> bool {
        let records = self.records();
        let published = lock(&self.listener)
            .as_ref()
            .is_some_and(|listener| listener(records));
        if published {
            lock(&self.pending_installs).clear();
        }
        self.wake_watch_inventory(None);
        if self.restored.load(Ordering::Acquire) {
            self.remember();
        }
        published
    }

    /// Writes the modules the next start loads again: those loaded at run
    /// time, and those that were remembered and did not load, so a fixed
    /// directory comes back.
    fn remember(&self) {
        let mut remembered: Vec<Value> = lock(&self.loaded)
            .values()
            .filter(|l| l.origin == Origin::Load)
            .map(|l| json!({"name": l.name, "path": l.path}))
            .collect();
        remembered.extend(
            lock(&self.failed)
                .iter()
                .map(|row| json!({"name":row["name"], "path":row["path"]})),
        );
        let write = || -> std::io::Result<()> {
            if let Some(parent) = self.remembered.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let temp = self.remembered.with_extension("json.tmp");
            std::fs::write(&temp, serde_json::to_vec_pretty(&remembered)?)?;
            std::fs::rename(&temp, &self.remembered)
        };
        if let Err(error) = write() {
            eprintln!(
                "{}: remember the loaded modules in {}: {error}",
                self.mount,
                self.remembered.display()
            );
        }
    }

    /// Loads the build-time directories; any that refuses refuses the start.
    pub(crate) fn load_build(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        dirs: &[PathBuf],
    ) -> Result<(), Failure> {
        // A start is not a change: build-time modules ship with the binary,
        // so they load at once, without the quiet-tree wait.
        for dir in dirs {
            if let Err(refused) = self.load(client, dir, Origin::Build) {
                let dir = dir.canonicalize().unwrap_or_else(|_| dir.clone());
                let name = crate::environment::name(&dir).unwrap_or_else(|_| {
                    dir.file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or_default()
                        .into()
                });
                self.record_module_failure(&dir, &name, Origin::Build, &refused);
                if refused.code != "waiting" {
                    return Err(refused.into_failure());
                }
            }
        }
        Ok(())
    }

    /// Loads the directories the instance remembers. One that refuses is
    /// reported by `status` and kept, and the app serves without it. The list
    /// is not rewritten until all of them were tried: each load, build-time
    /// ones included, would otherwise drop the entries still to come.
    pub(crate) fn load_remembered(&self, client: &dyn crate::parts::DirectoryCommands) {
        let Ok(bytes) = std::fs::read(&self.remembered) else {
            self.restored.store(true, Ordering::Release);
            return;
        };
        let remembered: Vec<Value> = serde_json::from_slice(&bytes).unwrap_or_default();
        for entry in remembered {
            let Some(path) = entry["path"].as_str().map(PathBuf::from) else {
                continue;
            };
            if lock(&self.loaded).contains_key(entry["name"].as_str().unwrap_or("")) {
                continue;
            }
            // Loaded at start without the quiet-tree wait, as build modules are.
            if let Err(refused) = self.load(client, &path, Origin::Load) {
                self.record_module_failure(
                    &path,
                    entry["name"].as_str().unwrap_or_default(),
                    Origin::Load,
                    &refused,
                );
                eprintln!(
                    "{}: remembered module {} did not load: {}",
                    self.mount,
                    path.display(),
                    refused.message
                );
                lock(&self.failed).push(
                    json!({"name": entry["name"], "path": path, "code": refused.code,
                    "message": refused.message, "violations": refused.violations}),
                );
            }
        }
        self.restored.store(true, Ordering::Release);
        self.remember();
    }

    /// `kernel.load {path}`.
    pub(crate) fn load_at_run_time(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        path: &Path,
    ) -> Result<Value, Refused> {
        watch::wait_quiet(path);
        let _changing = lock(&self.changing);
        let (name, _) = self
            .load_locked(client, path, Origin::Load)
            .inspect_err(|refused| {
                if refused.code != "waiting" {
                    let name = path
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or_default();
                    programs::log_refused(name, &refused.row());
                }
            })?;
        lock(&self.failed).retain(|f| f["name"] != name.as_str());
        lock(&self.module_rows).retain(|_, row| row["name"] != name);
        self.changed();
        let loaded = lock(&self.loaded);
        let dir = &loaded[&name];
        self.wake_watch_admission(dir.path.clone());
        Ok(
            json!({"loaded": dir.name, "path": dir.path, "graphs": dir.graphs,
                  "operations": dir.operations, "types": dir.types}),
        )
    }

    pub(super) fn check_routed(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        dir: &Path,
        checked: &Checked,
    ) -> Result<(), Refused> {
        if client.routed()
            && (!checked.graphs.is_empty() || !checked.feeds.is_empty() || checked.has_programs)
        {
            return Err(Refused::one(dir, "module.json", "invalid_input", "modules in a routed App cannot declare graphs, programs or feeds".into(), "serve this module alone with cardo serve DIR, or load it into a kernel that has one owner".into()));
        }
        Ok(())
    }

    pub(super) fn load(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        path: &Path,
        origin: Origin,
    ) -> Result<String, Refused> {
        let _changing = lock(&self.changing);
        self.load_locked(client, path, origin).map(|(name, _)| name)
    }

    pub(super) fn load_locked(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        path: &Path,
        origin: Origin,
    ) -> Result<(String, Value), Refused> {
        if matches!(origin, Origin::ModulesDir | Origin::Ordered) {
            watch::refuse_symlinks(path)?;
        }
        let dir = std::fs::canonicalize(path).map_err(|error| {
            Refused::one(
                path,
                "",
                "directory_unreadable",
                format!("{}: {error}", path.display()),
                "name a module directory that exists, with a module.json".into(),
            )
        })?;
        let fingerprint = watch::fingerprint(&dir);
        let hot = reload::hot_files(&dir);
        let checked = self.check(&dir)?;
        let version = checked.version.clone();
        self.load_checked(client, dir, origin, checked, fingerprint, hot)
            .map_err(|refused| refused.with_version(version))
    }

    fn load_checked(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        dir: PathBuf,
        origin: Origin,
        mut checked: Checked,
        fingerprint: watch::Fingerprint,
        hot: reload::Files,
    ) -> Result<(String, Value), Refused> {
        if origin == Origin::Ordered {
            checked.check_ordered(&dir)?;
        }
        self.check_routed(client, &dir, &checked)?;
        if matches!(origin, Origin::ModulesDir | Origin::Ordered)
            && dir.file_name().and_then(|name| name.to_str()) != Some(&checked.name)
        {
            return Err(Refused::one(
                &dir,
                "module.json.name",
                "name_invalid",
                "the module name must match its directory name".into(),
                "rename the module or its directory".into(),
            ));
        }
        self.check_gate(&dir, &checked)?;
        let identity = checked.identity.clone();
        let name = checked.name.clone();
        self.ledgers.check(&dir, &checked.ledgers)?;
        let held = crate::environment::lock(&self.root, &name, false)
            .map_err(|v| Refused::new(&dir, vec![v]))?;
        if dir.join("requirements.txt").exists()
            || checked.has_programs
            || !checked.feeds.is_empty()
            || process::has_python(&dir)
        {
            self.check_interpreter(&dir, &checked)?;
        }
        if lock(&self.loaded).contains_key(&name) {
            return Err(Refused::one(
                &dir,
                "module.json.name",
                "directory_loaded",
                format!("a module named {name:?} is already loaded"),
                format!("unload it first with `cardo {} unload {name}`", self.mount),
            ));
        }
        let taken = self.taken(client, &dir, None)?;
        let mut collisions = taken.declarations(&checked);
        // The handler process, when the directory has Python.
        let mut process = None;
        if process::has_python(&dir) {
            let (started, loaded) = self.start_process(&name, &dir, &checked.graphs, &checked)?;
            let mut violations = loaded.violations;
            violations.extend(taken.operations(&loaded.operations));
            violations.append(&mut collisions);
            if !violations.is_empty() {
                started.stop();
                return Err(Refused::new(&dir, violations));
            }
            checked.checks = loaded.checks;
            checked.operations = loaded.operations;
            process = Some(started);
        }
        collisions.extend(checked.bind_operations(&taken));
        if !collisions.is_empty() {
            if let Some(process) = &process {
                process.stop();
            }
            return Err(Refused::new(&dir, collisions));
        }
        if let Err(refused) = checked.check_checks(&dir) {
            if let Some(process) = &process {
                process.stop();
            }
            return Err(refused);
        }
        self.check_feeds(&dir, &checked)?;
        let fail = |refused: Refused, process: &Option<Arc<HandlerProcess>>| {
            if let Some(process) = process {
                process.stop();
            }
            refused
        };
        // Enable the provider; the source hands its worker to the owner.
        let provider = checked.provider();
        if origin == Origin::Ordered && ordered::candidate_fingerprint(&dir) != fingerprint {
            lock(&self.staged_rules).remove(&identity);
            return Err(fail(ordered::tree_changed(&dir), &process));
        }
        let commands = self.commands_for(&name, &dir, &checked);
        lock(&self.staged).insert(
            identity.clone(),
            super::StagedHandlers {
                process: process.clone(),
                commands: commands.clone(),
            },
        );
        let enabled = send_with_directory(client, "registry.enable", provider, Some(dir.clone()));
        lock(&self.staged).remove(&identity);
        lock(&self.staged_rules).remove(&identity);
        let generation = match enabled {
            Ok(enabled) => enabled["generation"].clone(),
            Err(failed) => {
                let refused = match failed {
                    crate::parts::Failed::Outcome(
                        cardo_runtime::service::RequestOutcome::Command(
                            cardo_runtime::service::CommandOutcome::Refused { failure },
                        ),
                    ) => Refused::from_registry_failure(&dir, failure),
                    other => Refused::one(
                        &dir,
                        "",
                        "enable_failed",
                        other.into_failure("registry.enable", "").message,
                        "read the kernel log".into(),
                    ),
                };
                return Err(fail(refused, &process));
            }
        };
        // From here a refused step also takes back the provider and the
        // graphs opened so far.
        let undo = |opened: &[String], refused: Refused| {
            for graph in opened {
                let _ = send(client, "document.close", json!({"document_id": graph}));
            }
            let _ = send(client, "registry.disable", json!({"provider": identity}));
            lock(&self.rule_processes).remove(&identity);
            fail(refused, &process)
        };
        // Open its graphs, restored from the instance's state when saved.
        let mut opened = Vec::new();
        for graph in &checked.graphs {
            match self.open_graph(client, &dir, graph) {
                Ok(graph_name) => opened.push(graph_name),
                Err(refused) => return Err(undo(&opened, refused)),
            }
        }
        if origin != Origin::Ordered {
            self.ledgers
                .prepare(checked.ledgers.clone())
                .and_then(|prepared| self.ledgers.activate(&name, prepared))
                .map_err(|e| {
                    undo(
                        &opened,
                        ledger_unavailable(&dir, &e, "check the managed store and retry the load"),
                    )
                })?;
        }
        let program_loaded = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let programs = if origin == Origin::Ordered {
            Vec::new()
        } else {
            reload::program_sources(&dir, &checked)
                .into_iter()
                .filter_map(|(stem, source)| {
                    self.start_program(
                        client,
                        &dir,
                        (&stem, source),
                        &checked,
                        (origin, program_loaded.clone()),
                        || {},
                    )
                })
                .collect::<Vec<_>>()
        };
        if programs.is_empty() {
            programs::log_loaded(&name, origin, &generation);
        }
        let feeds = self.start_feeds(client, &dir, &checked);
        let operations = checked
            .operations
            .iter()
            .filter_map(|o| o["name"].as_str().map(str::to_owned))
            .collect();
        let types = checked
            .types
            .iter()
            .filter_map(|t| t["name"].as_str().map(str::to_owned))
            .collect();
        lock(&self.loaded).insert(
            name.clone(),
            Loaded {
                name: name.clone(),
                version: checked.version,
                path: dir,
                origin,
                graphs: opened,
                entries: checked.graphs,
                operations,
                types,
                process,
                commands,
                programs,
                program_operations: checked
                    .interfaces
                    .program_deadlines
                    .keys()
                    .cloned()
                    .collect(),
                feeds,
                loaded_at: crate::log::now(),
                program_loaded,
                hot,
                fingerprint,
            },
        );
        if origin == Origin::Load {
            lock(&self.failed).retain(|f| f["name"] != name.as_str());
        }
        if !self.changed() {
            // Cold start: App publishes the record when it attaches its
            // listener. Keep the locks until that first publication.
            if matches!(origin, Origin::Build | Origin::Load) {
                lock(&self.pending_installs).push(held);
            }
        }
        self.calls.open(&name);
        Ok((name, generation))
    }

    /// What this app already declares, less what directory `own` declares:
    /// the operations, types and open graphs a directory may not take.
    pub(super) fn taken(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        dir: &Path,
        own: Option<&str>,
    ) -> Result<Taken, Refused> {
        let discovery =
            send(client, "registry.discover", json!({"protocol": 3})).map_err(|failed| {
                Refused::one(
                    dir,
                    "",
                    "discovery_failed",
                    format!("{:?}", failed.into_failure("discovery", "")),
                    "report this with the kernel's log at https://github.com/lherron/cardo/issues"
                        .into(),
                )
            })?;
        let names = |key: &str| -> BTreeSet<String> {
            discovery[key]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|e| e["name"].as_str().map(str::to_owned))
                .collect()
        };
        let mut taken = Taken {
            operations: names("operations"),
            types: names("node_types"),
            graphs: discovery["graphs"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|g| g.as_str().map(str::to_owned))
                .collect(),
        };
        taken
            .operations
            .extend(lock(&self.host_operations).iter().cloned());
        if let Some(loaded) = own.and_then(|own| {
            lock(&self.loaded)
                .get(own)
                .map(|l| (l.operations.clone(), l.types.clone(), l.graphs.clone()))
        }) {
            for op in loaded.0 {
                taken.operations.remove(&op);
            }
            for t in loaded.1 {
                taken.types.remove(&t);
            }
            for g in loaded.2 {
                taken.graphs.remove(&g);
            }
        }
        Ok(taken)
    }

    /// Opens one `app.json` graph entry, restored from the instance's
    /// state when it is saved there.
    pub(super) fn open_graph(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        dir: &Path,
        graph: &Value,
    ) -> Result<String, Refused> {
        let graph_name = graph["graph"].as_str().unwrap_or("").to_string();
        let file = self.graphs_dir.join(format!("{graph_name}.doms.json"));
        let mut open = json!({"document_id": graph_name});
        open["durability"] = match graph["durability"].as_str().unwrap_or("per_commit") {
            "explicit_save" => json!({"mode": "explicit_save", "path": file}),
            _ => json!({"mode": "per_commit", "path": file}),
        };
        if let Some(history) = graph.get("history") {
            open["history"] = history.clone();
        }
        if file.exists() {
            open["source"] = json!(file);
        }
        if let Err(failed) = send(client, "document.open", open) {
            let failure = failed.into_failure(&format!("graph {graph_name} did not open"), "");
            let fix = if failure.code == "format_required" {
                "give the kernel a saved-graph format (`.format(...)`); a module's graphs are saved in it".to_string()
            } else if file.exists() {
                format!("repair or move aside the saved graph at {}", file.display())
            } else {
                "fix the graph's entry in module.json".into()
            };
            return Err(Refused::one(
                dir,
                &format!("module.json.graphs.{graph_name}"),
                &failure.code,
                failure.message,
                fix,
            ));
        }
        Ok(graph_name)
    }

    /// Saves (when it is saved on request) and closes one graph; what it
    /// saved stays in the instance's state.
    pub(super) fn close_graph(client: &dyn crate::parts::DirectoryCommands, graph: &str) -> bool {
        // per_commit graphs refuse save_mode: every commit is saved.
        let _ = send(client, "document.save", json!({"document_id": graph}));
        send(client, "document.close", json!({"document_id": graph})).is_ok()
    }

    /// `kernel.unload {name}`, in the order `docs/cardo-lattice-v1.md` §3.8
    /// gives.
    pub(crate) fn unload(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        name: &str,
    ) -> Result<Value, Refused> {
        let _changing = lock(&self.changing);
        let path = lock(&self.loaded)
            .get(name)
            .map(|loaded| loaded.path.clone());
        let result = self.unload_locked(client, name)?;
        if let Some(path) = path {
            lock(&self.module_rows).remove(&path);
            self.wake_watch_inventory(Some(path));
        }
        Ok(result)
    }

    pub(super) fn unload_locked(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        name: &str,
    ) -> Result<Value, Refused> {
        let here = Path::new(name);
        let Some((process, graphs, loaded_from, origin)) = lock(&self.loaded).get(name).map(|l| {
            (
                l.process.clone(),
                l.graphs.clone(),
                l.path.clone(),
                l.origin,
            )
        }) else {
            let loaded: Vec<String> = lock(&self.loaded).keys().cloned().collect();
            return Err(Refused::unload(
                here,
                "name",
                "directory_unknown",
                format!(
                    "no module named {name:?} is loaded; loaded: {}",
                    if loaded.is_empty() {
                        "none".into()
                    } else {
                        loaded.join(", ")
                    }
                ),
                format!(
                    "name one of the loaded modules `cardo {} status` lists",
                    self.mount
                ),
            ));
        };
        self.calls.seal(name);
        // 1. Short calls in flight finish, each within its own deadline,
        // and their completions reach the owner before the disable below;
        // new ones refuse.
        if let Some(process) = &process {
            process.drain();
        }
        self.calls.close(Some(name));
        self.stop_feeds(client, name);
        // 2. Its programs stop.
        let mut programs = lock(&self.loaded)
            .get_mut(name)
            .map(|l| std::mem::take(&mut l.programs))
            .unwrap_or_default();
        for program in &programs {
            program.process.request_stop();
        }
        for program in &mut programs {
            program.process.stop();
        }
        let identity = self.provider_name(name, &loaded_from);
        let program_prefix = if self.options.roots.contains(&loaded_from) {
            &identity
        } else {
            name
        };
        // Includes declarations of a program whose source was removed at
        // the warm level: it stayed declared while down, until unload.
        if origin != Origin::Ordered
            && let Ok(discovery) = send(client, "registry.discover", json!({"protocol": 3}))
        {
            for provider in discovery["providers"].as_array().into_iter().flatten() {
                if let Some(provider) = provider["name"].as_str()
                    && provider.starts_with(&format!("{program_prefix}."))
                {
                    let _ = send(client, "registry.disable", json!({"provider": provider}));
                }
            }
        }
        // An own directory's provider is `<app>.<name>` (§3.13), decided by
        // the path it was loaded from, not by the name unload is given.
        // 3. The provider is disabled: its operations leave discovery.
        if let Err(failed) = send(client, "registry.disable", json!({"provider": identity})) {
            let failure = failed.into_failure("registry.disable", "");
            return Err(Refused::unload(
                here,
                "name",
                &failure.code,
                failure.message,
                "read the kernel log, then unload again".into(),
            ));
        }
        lock(&self.rule_processes).remove(&identity);
        if let Some(process) = &process {
            process.stop();
        }
        // 4. Its graphs close; a per-commit graph is already saved.
        let mut closed = Vec::new();
        for graph in &graphs {
            if Self::close_graph(client, graph) {
                closed.push(graph.clone());
            }
        }
        if origin != Origin::Ordered {
            self.ledgers.remove(name);
        }
        // 5. It is forgotten.
        lock(&self.loaded).remove(name);
        self.changed();
        Ok(json!({"unloaded": name, "closed": closed}))
    }

    /// Stops every directory's programs and handler process, at shutdown.
    pub(crate) fn stop_all(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        // The watcher first, so no reload starts while the kernel stops.
        lock(&self.watch_inbox).take();
        let live = lock(&self.live).take();
        drop(live);
        self.calls.close(None);
        let (mut programs, handlers): (Vec<_>, Vec<_>) = {
            let mut loaded = lock(&self.loaded);
            let mut programs = Vec::new();
            let mut handlers = Vec::new();
            for dir in loaded.values_mut() {
                programs.append(&mut dir.programs);
                programs.append(&mut dir.feeds);
                handlers.extend(dir.process.take());
            }
            (programs, handlers)
        };
        for program in &programs {
            program.process.request_stop();
        }
        for program in &mut programs {
            program.process.stop();
        }
        for handler in handlers {
            handler.stop();
        }
        // Its socket's path is reused, so it goes before the instance lock.
        self.ledgers.close();
    }
}

/// What a directory may not declare: names this app already serves.
pub(super) struct Taken {
    pub(super) operations: BTreeSet<String>,
    pub(super) types: BTreeSet<String>,
    pub(super) graphs: BTreeSet<String>,
}

impl Taken {
    /// One violation per type or graph of `checked` that is taken.
    pub(super) fn declarations(&self, checked: &Checked) -> Vec<Value> {
        let mut collisions = Vec::new();
        for t in &checked.types {
            let type_name = t["name"].as_str().unwrap_or("");
            if self.types.contains(type_name) {
                collisions.push(violation(
                    &format!("types/{type_name}"),
                    "duplicate_type",
                    &format!("type {type_name} is already declared in this kernel"),
                    "rename the type, or unload the module that declares it",
                ));
            }
        }
        for graph in &checked.graphs {
            let graph_name = graph["graph"].as_str().unwrap_or("");
            if self.graphs.contains(graph_name) {
                collisions.push(violation(
                    &format!("module.json.graphs.{graph_name}"),
                    "duplicate_graph",
                    &format!("graph {graph_name:?} is already open in this kernel"),
                    "name the graph something no other module or the kernel uses",
                ));
            }
        }
        collisions
    }

    /// One violation per declared operation that is taken.
    pub(super) fn operations(&self, operations: &[Value]) -> Vec<Value> {
        operations
            .iter()
            .filter_map(|op| op["name"].as_str())
            .filter(|op_name| self.operations.contains(*op_name))
            .map(|op_name| {
                violation(
                    &format!("operations:{op_name}"),
                    "duplicate_operation",
                    &format!("operation {op_name} is already served by this kernel"),
                    "rename the operation, or unload the module that declares it",
                )
            })
            .collect()
    }
}
