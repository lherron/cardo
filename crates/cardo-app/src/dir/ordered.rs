//! Select one admitted directory per name across the host's ordered roots.

use super::reload::{Cause, hot_files};
use super::watch::{Fingerprint, fingerprint, refuse_symlinks};
use super::*;
use crate::parts::DirectoryCommands;

pub(super) struct Observation {
    pub path: PathBuf,
    pub fingerprint: Fingerprint,
    pub quiet: bool,
    pub deferred: bool,
}

impl Dirs {
    pub(super) fn ordered_directories(&self) -> BTreeSet<String> {
        let ModuleRoots::Ordered(roots) = &self.options.roots else {
            return BTreeSet::new();
        };
        let mut names: BTreeSet<_> = lock(&self.loaded)
            .values()
            .filter(|module| module.origin == Origin::Ordered)
            .map(|module| module.name.clone())
            .collect();
        names.extend(lock(&self.module_rows).values().filter_map(|row| {
            (row["origin"] == Origin::Ordered.name())
                .then(|| row["name"].as_str().map(str::to_owned))
                .flatten()
        }));
        let mut ignored = BTreeMap::new();
        for (index, root) in roots.iter().enumerate() {
            for entry in std::fs::read_dir(root).into_iter().flatten().flatten() {
                let Ok(name) = entry.file_name().into_string() else {
                    continue;
                };
                let path = entry.path();
                if name.starts_with('.') || !path.is_dir() {
                    continue;
                }
                if index != 0 && self.options.shipped_only.contains(&name) {
                    // Exclude by the directory name before inspecting the manifest.
                    ignored.insert(path, (name, "shipped-only module"));
                } else if manifest_path(&path).exists() {
                    names.insert(name);
                } else {
                    ignored.insert(path, (name, "no module.json or app.json"));
                }
            }
        }
        self.note_ignored(ignored);
        names
    }

    pub(super) fn ordered_paths(&self, name: &str) -> impl Iterator<Item = PathBuf> + '_ {
        let name = name.to_owned();
        let shipped_only = self.options.shipped_only.contains(&name);
        let roots = match &self.options.roots {
            ModuleRoots::Ordered(roots) => roots.as_slice(),
            _ => &[],
        };
        roots
            .iter()
            .take(if shipped_only { 1 } else { roots.len() })
            .rev()
            .map(move |root| root.join(&name))
    }

    /// Recheck each candidate's quiet observation under the lock that owns
    /// the serving selection and serializes manual load and unload.
    pub(super) fn reconcile_ordered(
        &self,
        client: &dyn DirectoryCommands,
        name: &str,
        candidates: &[Observation],
        cause: Cause,
        mut waiting: impl FnMut(&Path),
    ) -> Result<Option<Value>, ()> {
        let _changing = lock(&self.changing);
        let active = lock(&self.loaded).get(name).map(|module| {
            (
                module.origin,
                module.path.clone(),
                module.fingerprint.clone(),
            )
        });
        if active
            .as_ref()
            .is_some_and(|(origin, _, _)| *origin != Origin::Ordered)
            || lock(&self.module_rows)
                .values()
                .any(|row| row["name"] == name && row["origin"] == Origin::Build.name())
        {
            return Ok(None);
        }
        let mut refused = None;
        for Observation {
            path,
            fingerprint: print,
            quiet,
            deferred,
        } in candidates
        {
            if !quiet || candidate_fingerprint(path) != *print {
                // A higher-priority observation must settle before a lower
                // candidate can be selected.
                return Err(());
            }
            if *deferred {
                continue;
            }
            let already_refused = {
                let mut refusals = lock(&self.ordered_refusals);
                if refusals.get(path) == Some(print) {
                    true
                } else {
                    refusals.remove(path);
                    false
                }
            };
            if already_refused {
                continue;
            }
            if print.is_none() {
                lock(&self.module_rows).remove(path);
                continue;
            }
            if active
                .as_ref()
                .is_some_and(|(_, dir, fingerprint)| dir == path && fingerprint == print)
            {
                return Ok(Some(refused.unwrap_or_else(|| unchanged(name))));
            }

            let result = if active.is_some() {
                self.reload_ordered_candidate(client, name, path, print, cause)
            } else {
                self.load_locked(client, path, Origin::Ordered)
                    .map(|(_, generation)| {
                        json!({"directory": name, "hot": {
                        "outcome": "reloaded", "generation": generation}, "warm": []})
                    })
            };
            match result {
                Ok(row) => {
                    lock(&self.module_rows).remove(path);
                    return Ok(Some(if row["hot"]["outcome"] == "unchanged" {
                        refused.unwrap_or(row)
                    } else {
                        row
                    }));
                }
                Err(error) if error.code == "waiting" => {
                    self.set_module_failure(path, name, Origin::Ordered, &error);
                    waiting(path);
                }
                Err(error) => {
                    lock(&self.ordered_refusals).insert(path.clone(), print.clone());
                    self.set_module_failure(path, name, Origin::Ordered, &error);
                    if active.is_some() {
                        let hot = self.report_hot(client, name, cause, Err(error));
                        refused.get_or_insert_with(
                            || json!({"directory": name, "hot": hot, "warm": []}),
                        );
                    } else {
                        programs::log_refused(name, &error.row());
                        refused.get_or_insert_with(|| {
                            json!({"directory": name, "hot": {
                            "outcome": "refused", "code": error.code, "message": error.message,
                            "violations": error.violations}, "warm": []})
                        });
                    }
                }
            }
        }

        if let Some((_, path, _)) = active
            && !manifest_path(&path).exists()
        {
            return Ok(Some(match self.unload_locked(client, name) {
                Ok(_) => json!({"directory": name, "unloaded": true}),
                Err(error) => {
                    self.record_module_failure(&path, name, Origin::Ordered, &error);
                    json!({"directory": name, "hot": {"outcome": "refused", "code": error.code,
                           "message": error.message, "violations": error.violations}, "warm": []})
                }
            }));
        }
        Ok(Some(refused.unwrap_or_else(|| unchanged(name))))
    }

    fn reload_ordered_candidate(
        &self,
        client: &dyn DirectoryCommands,
        name: &str,
        path: &Path,
        print: &Fingerprint,
        cause: Cause,
    ) -> Result<Value, Refused> {
        refuse_symlinks(path)?;
        let checked = self.check(path)?;
        let version = checked.version.clone();
        let attempt = || {
            checked.check_ordered(path)?;
            self.check_gate(path, &checked)?;
            let files = hot_files(path);
            if candidate_fingerprint(path) != *print {
                return Err(tree_changed(path));
            }
            if path.join("requirements.txt").exists() {
                self.interpreter(path)?;
            }
            if let Some(loaded) = lock(&self.loaded).get_mut(name)
                && loaded.path == path
                && loaded.hot == files
            {
                loaded.fingerprint = print.clone();
                return Ok(unchanged(name));
            }
            let done = self.reload_declarations(
                client,
                name,
                path,
                checked,
                Some((files, print.clone())),
            )?;
            lock(&self.module_rows).remove(path);
            let hot = self.report_hot(client, name, cause, Ok(done));
            Ok(json!({"directory": name, "hot": hot, "warm": []}))
        };
        attempt().map_err(|refused| refused.with_version(version))
    }
}

pub(super) fn candidate_fingerprint(path: &Path) -> Fingerprint {
    if manifest_path(path).exists() {
        fingerprint(path)
    } else {
        None
    }
}

pub(super) fn tree_changed(path: &Path) -> Refused {
    Refused::one(
        path,
        "",
        "waiting",
        "the module tree changed during admission".into(),
        "let the module tree settle".into(),
    )
}

fn unchanged(name: &str) -> Value {
    json!({"directory": name, "hot": {"outcome": "unchanged"}, "warm": []})
}
