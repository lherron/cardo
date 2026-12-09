//! Readback of loaded directories, modules, and program state.

use super::*;

impl Dirs {
    /// Called with the loaded directories whenever they change, for the
    /// registry record.
    pub(crate) fn listen(
        &self,
        listener: impl Fn(Vec<record::Dir>) -> bool + Send + Sync + 'static,
    ) {
        let published = listener(self.records());
        *lock(&self.listener) = Some(Box::new(listener));
        if published {
            lock(&self.pending_installs).clear();
        }
    }

    /// Every graph a loaded directory has open.
    pub(crate) fn graphs(&self) -> Vec<String> {
        lock(&self.loaded)
            .values()
            .flat_map(|l| l.graphs.iter().cloned())
            .collect()
    }

    pub(crate) fn records(&self) -> Vec<record::Dir> {
        lock(&self.loaded)
            .values()
            .map(|l| record::Dir {
                name: l.name.clone(),
                path: l.path.clone(),
                version: l.version.clone(),
            })
            .collect()
    }

    pub(crate) fn pending_programs(&self) -> BTreeSet<String> {
        lock(&self.loaded)
            .values()
            .flat_map(|module| module.program_operations.iter().cloned())
            .collect()
    }

    pub(crate) fn module_status(&self) -> Vec<Value> {
        self.module_views().0
    }

    /// The module rows three ways: the legacy rows `dirs` and `dirs_failed`
    /// filter, the modules that serve (`modules`), and the refused modules
    /// that serve nothing (`modules_failed`). A loaded module whose last
    /// edit was refused still serves its previous version, so under
    /// `modules` it keeps its serving state and carries the refusal as
    /// `refused_edit`; the legacy row reports it `refused` as before.
    fn module_views(&self) -> (Vec<Value>, Vec<Value>, Vec<Value>) {
        let programs = self.programs();
        let failures = lock(&self.module_rows);
        let loaded = lock(&self.loaded);
        let mut serving = Vec::new();
        let mut rows: BTreeMap<&str, Value> = loaded.values().map(|module| {
            let mut processes: Vec<Value> = programs.iter().filter(|p| p["dir"] == module.name)
                .cloned().collect();
            let handler = module.process.as_ref().map(|process| process.status());
            let handler_pid = handler.as_ref().and_then(|row| row["pid"].as_u64());
            let state = if self.stopped.load(std::sync::atomic::Ordering::SeqCst) {
                ModuleState::Stopped
            } else if processes.iter().any(|p| p["state"] == "refused") {
                ModuleState::Refused
            } else if processes.iter().any(|p| p["state"] == "restarting") {
                ModuleState::Backoff
            } else if processes.iter().any(|p| p["state"] == "starting") {
                ModuleState::Starting
            } else if handler_pid.is_some()
                || processes.iter().any(|p| p["pid"].is_number())
                // A command-only module has no process to wait for; loaded is running.
                || (module.process.is_none() && processes.is_empty())
            {
                ModuleState::Running
            } else {
                ModuleState::Starting
            }
            .as_str();
            let last_error = processes.iter().rev().find_map(|p| p["error"].as_str()).map(str::to_owned);
            let last_exit = processes.iter().map(|p| &p["last_exit"])
                .filter(|exit| exit.is_object()).max_by_key(|exit| exit["at"].as_str())
                .cloned();
            processes.extend(handler);
            let mut row = json!({
                "name": module.name, "path": module.path, "origin": module.origin.name(),
                "version": module.version,
                "state": state, "last_error": last_error, "last_exit": last_exit, "processes": processes,
                "graphs": module.graphs, "operations": module.operations, "types": module.types,
                "handler_pid": handler_pid, "programs": module.programs.iter().map(|p| &p.name).collect::<Vec<_>>(),
                "loaded_at": module.loaded_at,
            });
            if let Some(refused) = module.programs.iter().find_map(|p| p.refusal.as_ref()) {
                for key in ["code", "message", "violations"] {
                    row[key] = refused[key].clone();
                }
                row["last_error"] = refused["message"].clone();
            }
            let mut current = row.clone();
            if let Some(refused) = failures.get(&module.path) {
                for key in ["state", "code", "message", "violations", "last_error"] {
                    row[key] = refused[key].clone();
                }
                if refused["state"] == ModuleState::Refused.as_str() {
                    // The previous version serves: the message says so, where
                    // the legacy row's says the module did not load.
                    let message = refused["message"].as_str().map(|message| {
                        let reason = message.split_once(" did not load: ").map_or(message, |(_, why)| why);
                        format!("module {} kept its previous version: the edit was refused: {reason}", module.name)
                    });
                    current["refused_edit"] = json!({"code": refused["code"],
                        "message": message, "violations": refused["violations"],
                        "at": refused["at"]});
                } else {
                    current = row.clone();
                }
            }
            serving.push(current);
            (module.name.as_str(), row)
        }).collect();
        let mut not_serving = Vec::new();
        for row in failures.values() {
            if let Some(name) = row["name"].as_str()
                && !rows.contains_key(name)
            {
                let mut legacy = row.clone();
                if let Some(fields) = legacy.as_object_mut() {
                    fields.remove("at");
                }
                if row["state"] == ModuleState::Refused.as_str() {
                    not_serving.push(row.clone());
                }
                rows.insert(name, legacy);
            }
        }
        // `cardo help modules` describes every member of a row.
        debug_assert!(
            serving
                .iter()
                .flat_map(|row| row.as_object().into_iter().flatten())
                .all(|(key, _)| authoring::find(authoring::STATUS_ROW_FIELDS, key).is_some()),
            "a module status row member is missing from authoring::STATUS_ROW_FIELDS"
        );
        (rows.into_values().collect(), serving, not_serving)
    }

    /// The legacy lists (`loaded`, `failed`) as before, the module lists
    /// (`modules`, `modules_failed`, wire 3.10), and the change levels.
    pub(crate) fn status(&self) -> Value {
        let (rows, modules, modules_failed) = self.module_views();
        let loaded: BTreeSet<String> = lock(&self.loaded).keys().cloned().collect();
        let failed: Vec<_> = rows
            .iter()
            .filter(|row| row["state"] == ModuleState::Refused.as_str())
            .collect();
        let loaded: Vec<_> = rows
            .iter()
            .filter(|row| {
                row["name"]
                    .as_str()
                    .is_some_and(|name| loaded.contains(name))
            })
            .collect();
        json!({"loaded": loaded, "failed": failed, "modules": modules,
            "modules_failed": modules_failed, "changes": lock(&self.changes).to_json()})
    }

    /// Every directory program's last state, for `kernel.health`.
    pub(crate) fn programs(&self) -> Vec<Value> {
        let mut loaded = lock(&self.loaded);
        let mut out = Vec::new();
        for dir in loaded.values_mut() {
            for program in dir.programs.iter_mut().chain(&mut dir.feeds) {
                program.collect_updates();
                let mut row = program.last.clone();
                row["name"] = json!(if program.name.starts_with(&format!("{}.", dir.name)) {
                    program.name.clone()
                } else {
                    format!("{}.{}", dir.name, program.name)
                });
                row["dir"] = json!(dir.name);
                out.push(row);
            }
        }
        out
    }
}
