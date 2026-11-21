//! Directories: types, handlers, programs and guides under one name of their
//! own, loaded into a running kernel (design `cardo-lattice-v1.md` §3.1 to
//! §3.3, §3.8; `docs/cardo-app-guide.md` §10).
//!
//! A directory is the provider named by its `app.json` `name`. Loading it
//! reads and checks the directory (one violation per problem, §6.2), starts
//! its one handler process when it has Python under `operations/`, enables
//! the provider from `types/`, the handlers' declarations and `guides/`,
//! opens the graphs `app.json` lists from the instance's state directory,
//! starts its `programs/`, and remembers it, so the next start loads it
//! again. Unloading waits for its calls in flight, stops its programs,
//! disables the provider, closes its graphs (they stay saved) and forgets
//! it. The directory itself is source only; nothing is written there.
//!
//! The handler process is the owner's worker for the provider, found
//! through `CoreAdapter::worker_source`: its calls hold no write lane, a
//! write handler's reads are the node-scoped premise of its edits, and its
//! edits are core edits (`cardo_runtime::core_adapter`, `sourced.rs`).
//!
//! [`Dirs::interpreter`] selects a directory's installed environment
//! (§3.7). A loaded directory follows the reload contract (§3.5, §3.6;
//! `reload.rs`): the kernel watches it (`watch.rs`), a changed
//! declaration, handler or guide loads in a fresh handler process beside
//! the old and is enabled by one `registry.reload`, and a changed program
//! restarts alone.

mod commands;
mod credentials;
mod feeds;
pub(crate) mod interfaces;
pub(crate) mod ledger;
mod long;
pub(crate) mod process;
mod programs;
mod reload;
mod rules;
mod validation;
pub(crate) use validation::validate;
mod watch;

use crate::authoring::{self, GRAPH_FIELDS, LIMIT_FIELDS, MODULE_FIELDS, ModuleState};
use crate::parts::{send_directory as send_with_directory, send_to as send};
use crate::record;
use crate::service::Failure;
use cardo_execution::interpreter::{self, Pin};
use cardo_execution::program::{ProgramProcess, ProgramSpec};
use cardo_runtime::service::DispatchFailure;
use cardo_runtime::wire3::ModuleIdentity;
use process::{HandlerProcess, Launch};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

/// How long a program is given to exit after its stdin closes.
const PROGRAM_GRACE: Duration = Duration::from_secs(2);

/// One refused load: one violation per problem (§6.2).
#[derive(Clone, Debug)]
pub(crate) struct Refused {
    pub(crate) code: String,
    pub(crate) message: String,
    pub(crate) violations: Vec<Value>,
}

impl Refused {
    fn new(dir: &Path, mut violations: Vec<Value>) -> Refused {
        // Refusals name module.json; a module whose manifest is app.json
        // reads the file it has.
        if manifest_name(dir) == "app.json" {
            for violation in &mut violations {
                for key in ["path", "message", "fix"] {
                    if let Some(text) = violation[key].as_str() {
                        violation[key] = json!(text.replace("module.json", "app.json"));
                    }
                }
            }
        }
        let code = violations
            .first()
            .and_then(|v| v["rule"].as_str())
            .unwrap_or("directory_refused")
            .to_string();
        let lines: Vec<String> = violations
            .iter()
            .map(|v| {
                format!(
                    "{}: {}",
                    v["path"].as_str().unwrap_or(""),
                    v["message"].as_str().unwrap_or("")
                )
            })
            .collect();
        Refused {
            code,
            message: format!(
                "module {} did not load: {}",
                dir.display(),
                lines.join("; ")
            ),
            violations,
        }
    }

    fn one(dir: &Path, path: &str, rule: &str, message: String, fix: String) -> Refused {
        Refused::new(dir, vec![violation(path, rule, &message, &fix)])
    }

    /// A refused unload: one violation, its message as given.
    fn unload(dir: &Path, path: &str, rule: &str, message: String, fix: String) -> Refused {
        let mut refused = Refused::one(dir, path, rule, message.clone(), fix);
        refused.message = format!("{} was not unloaded: {message}", dir.display());
        refused
    }

    fn from_failure(dir: &Path, failure: DispatchFailure, path: &str, fix: &str) -> Refused {
        let mut violations: Vec<Value> = failure.details["violations"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        for v in &mut violations {
            if v["fix"].as_str().is_none_or(str::is_empty) {
                v["fix"] = json!(fix);
            }
        }
        if violations.is_empty() {
            violations.push(violation(path, &failure.code, &failure.message, fix));
        }
        let mut refused = Refused::new(dir, violations);
        refused.code = failure.code;
        refused
    }

    fn row(&self) -> Value {
        json!({"code": self.code, "message": self.message, "violations": self.violations})
    }

    pub(crate) fn into_wire(self) -> DispatchFailure {
        DispatchFailure {
            code: self.code,
            message: self.message,
            details: json!({"violations": self.violations}),
        }
    }

    pub(crate) fn into_failure(self) -> Failure {
        let fix = self
            .violations
            .first()
            .and_then(|v| v["fix"].as_str())
            .unwrap_or("")
            .to_string();
        Failure::new(&self.code, self.message, fix)
    }
}

/// A program's state as `kernel.health` lists it.
fn event_row(event: &cardo_execution::program::ProgramEvent) -> Value {
    json!({"state": event.state, "pid": event.pid, "restarts": event.restarts,
        "generation": event.restarts + 1, "started_at": event.started_at.map(|at| {
            cardo_runtime::clock::format_rfc3339(cardo_runtime::clock::millis(at))
        }),
        "backoff_ms": event.backoff_ms, "error": event.error, "reason": event.reason})
}

fn command_name_violations(mount: &str, operations: &[Value]) -> Vec<Value> {
    operations
        .iter()
        .filter_map(|operation| {
            let name = operation["name"].as_str()?;
            let mut words = name.split('.');
            let first = words.next()?;
            let leading = if first == mount {
                words.next().unwrap_or(first)
            } else {
                first
            };
            let leading = leading.replace('_', "-");
            crate::RESERVED_NAMES.contains(&leading.as_str()).then(|| {
                violation(
                    name,
                    "name_reserved",
                    &format!("the generated command would use the reserved word {leading:?}"),
                    "rename the operation so its command starts with an unreserved word",
                )
            })
        })
        .collect()
}

fn violation(path: &str, rule: &str, message: &str, fix: &str) -> Value {
    json!({"path": path, "rule": rule, "message": message, "fix": fix})
}

/// Where a loaded directory came from.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Origin {
    /// `.dir(path)` at build time: loaded at every start.
    Build,
    /// `load` at run time: remembered in the instance's state.
    Load,
    ModulesDir,
}

impl Origin {
    fn name(self) -> &'static str {
        match self {
            Self::Build => "build",
            Self::Load => "load",
            Self::ModulesDir => "modules_dir",
        }
    }
}

struct Program {
    name: String,
    process: ProgramProcess,
    last: Value,
    refusal: Option<Value>,
    /// The file's bytes when it was started, for the warm level.
    source: Vec<u8>,
}

impl Program {
    fn collect_updates(&mut self) {
        for event in self.process.updates() {
            let last_exit = if let Some(exit) = &event.exit {
                let mut row = json!({"reason": event.reason, "at": crate::log::rfc3339(exit.at)});
                if let Some(status) = exit.status {
                    row["status"] = json!(status);
                }
                row
            } else {
                self.last["last_exit"].take()
            };
            self.last = event_row(&event);
            self.last["last_exit"] = last_exit;
            self.refusal = event.refusal;
        }
    }
}

struct Loaded {
    name: String,
    path: PathBuf,
    origin: Origin,
    /// The graphs open for it, and the `app.json` entry each opened from.
    graphs: Vec<String>,
    entries: Vec<Value>,
    operations: Vec<String>,
    types: Vec<String>,
    process: Option<Arc<HandlerProcess>>,
    /// Its command bindings, when it has any.
    commands: Option<Arc<commands::Commands>>,
    programs: Vec<Program>,
    program_operations: BTreeSet<String>,
    feeds: Vec<Program>,
    loaded_at: String,
    program_loaded: Arc<std::sync::atomic::AtomicBool>,
    /// The hot set as last loaded or tried (`reload.rs`).
    hot: reload::Files,
    fingerprint: watch::Fingerprint,
}

/// The interpreter directories start from, resolved at the first load.
pub enum Python {
    /// A pin the app names.
    Pin(Pin),
    /// `<prefix>/lib/<product>/runtime.json` beside the running binary, or
    /// `CARDO_PYTHON` with `CARDO_PYTHON_PACKAGE` (a build tree).
    Installed(String),
}

/// Everything a kernel knows about its directories.
pub(crate) struct Dirs {
    mount: String,
    pub(crate) options: ModuleOptions,
    pub(crate) credentials: credentials::Credentials,
    module_rows: Mutex<BTreeMap<PathBuf, Value>>,
    /// Modules-directory subdirectories with no manifest (not modules).
    ignored: Mutex<BTreeMap<PathBuf, Value>>,
    stopped: std::sync::atomic::AtomicBool,
    own_dirs: Vec<PathBuf>,
    pub(crate) own_requirements: Option<PathBuf>,
    ledgers: ledger::Ledgers,
    calls: crate::calls::Calls,
    socket: Option<PathBuf>,
    graphs_dir: PathBuf,
    remembered: PathBuf,
    python: Python,
    pub(crate) root: PathBuf,
    pending_installs: Mutex<Vec<std::fs::File>>,
    pin: Mutex<Option<Pin>>,
    /// Handler processes waiting for `registry.enable` to take them.
    staged: Arc<Mutex<BTreeMap<String, Arc<HandlerProcess>>>>,
    /// Command bindings waiting for `registry.enable` to take them.
    staged_commands: Mutex<BTreeMap<String, Arc<commands::Commands>>>,
    /// The kernel variables command bindings may name.
    pub(crate) vars: BTreeMap<String, String>,
    staged_rules: Arc<Mutex<BTreeMap<String, Arc<HandlerProcess>>>>,
    rule_processes: Arc<Mutex<BTreeMap<String, Arc<HandlerProcess>>>>,
    staged_programs: programs::Staged,
    staged_feeds: programs::Staged,
    loaded: Mutex<BTreeMap<String, Loaded>>,
    /// One load or unload at a time.
    changing: Mutex<()>,
    /// Operations the router answers itself (`kernel.*`, unfenced Rust).
    host_operations: Mutex<BTreeSet<String>>,
    listener: Mutex<Option<Box<dyn Fn(Vec<record::Dir>) -> bool + Send + Sync>>>,
    /// Remembered directories that did not load at this start.
    failed: Mutex<Vec<Value>>,
    /// What the reload path needs once the kernel serves (`Dirs::watch`).
    live: Mutex<Option<reload::Live>>,
    /// The last change at the hot and the warm level, for `status`.
    changes: Mutex<reload::Changes>,
}

pub(crate) type LoadGate =
    Arc<dyn Fn(&crate::parts::Candidate) -> crate::parts::Gate + Send + Sync>;

pub(crate) struct ModuleOptions {
    pub modules_dir: Option<PathBuf>,
    pub reserved: BTreeSet<String>,
    pub gate: Option<LoadGate>,
    pub alive_within: Option<Duration>,
    pub stop_grace: Duration,
    pub worker_call: Duration,
}

impl Default for ModuleOptions {
    fn default() -> Self {
        Self {
            modules_dir: None,
            reserved: interfaces::reserved(),
            gate: None,
            alive_within: None,
            stop_grace: PROGRAM_GRACE,
            worker_call: crate::parts::Limits::default().worker_call,
        }
    }
}

/// The root under which modules' environments live (`<root>/state/<module>/`),
/// derived from a graphs directory only when it has App's layout,
/// `<root>/state/<kernel>/<instance>/graphs` (`args::Paths`).
pub(crate) fn derived_root(graphs: &Path) -> Option<PathBuf> {
    let state = graphs.ancestors().nth(3)?;
    (graphs.file_name()? == "graphs" && state.file_name()? == "state")
        .then(|| state.parent().map(Path::to_path_buf))
        .flatten()
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poison| poison.into_inner())
}

impl Dirs {
    pub(crate) fn new(
        mount: &str,
        own_dirs: &[PathBuf],
        socket: Option<PathBuf>,
        graphs_dir: &Path,
        python: Python,
        calls: crate::calls::Calls,
        ledgers: ledger::Ledgers,
    ) -> Dirs {
        let state = graphs_dir.parent().unwrap_or(graphs_dir);
        Dirs {
            mount: mount.into(),
            options: ModuleOptions::default(),
            credentials: Default::default(),
            module_rows: Mutex::default(),
            ignored: Mutex::default(),
            stopped: std::sync::atomic::AtomicBool::new(false),
            own_dirs: own_dirs.to_vec(),
            own_requirements: None,
            ledgers,
            calls,
            socket,
            graphs_dir: graphs_dir.into(),
            remembered: state.join("dirs.json"),
            python,
            root: graphs_dir.ancestors().nth(4).unwrap_or(graphs_dir).into(),
            pending_installs: Mutex::default(),
            pin: Mutex::new(None),
            staged: Arc::default(),
            staged_commands: Mutex::default(),
            vars: BTreeMap::new(),
            rule_processes: Arc::default(),
            staged_rules: Arc::default(),
            staged_programs: Arc::default(),
            staged_feeds: Arc::default(),
            loaded: Mutex::default(),
            changing: Mutex::default(),
            host_operations: Mutex::default(),
            listener: Mutex::default(),
            failed: Mutex::default(),
            live: Mutex::default(),
            changes: Mutex::default(),
        }
    }

    fn mount_name(&self) -> &str {
        self.mount.split(':').next().unwrap_or(&self.mount)
    }

    fn own_app(&self, dir: &Path) -> Option<&str> {
        (self
            .options
            .modules_dir
            .as_ref()
            .is_some_and(|root| dir.parent() == Some(root))
            || self
                .own_dirs
                .iter()
                .any(|p| std::fs::canonicalize(p).is_ok_and(|p| p == dir)))
        .then(|| self.mount_name())
    }

    fn check(&self, dir: &Path) -> Result<Checked, Refused> {
        let vars = interfaces::Vars {
            values: self.vars.clone(),
            offline: false,
        };
        check_for(dir, self.own_app(dir), &vars, &self.options.reserved)
    }

    /// The bindings a load or reload stages for `registry.enable`.
    fn commands_for(
        &self,
        name: &str,
        dir: &Path,
        checked: &Checked,
    ) -> Option<Arc<commands::Commands>> {
        (!checked.interfaces.bindings.is_empty()).then(|| {
            Arc::new(commands::Commands {
                name: name.into(),
                bindings: checked.interfaces.bindings.clone(),
                calls: self.calls.clone(),
                limit: long_calls(dir),
            })
        })
    }

    fn candidate_commands(&self, provider: &str) -> Option<Arc<commands::Commands>> {
        lock(&self.staged_commands)
            .get(provider)
            .cloned()
            .or_else(|| {
                lock(&self.loaded)
                    .values()
                    .find(|loaded| self.provider_name(&loaded.name, &loaded.path) == provider)
                    .and_then(|loaded| loaded.commands.clone())
            })
    }

    fn provider_name(&self, name: &str, dir: &Path) -> String {
        self.own_app(dir)
            .map_or_else(|| name.to_owned(), |app| format!("{app}.{name}"))
    }

    pub(crate) fn staged_endpoint(
        &self,
        provider: &str,
    ) -> Option<cardo_runtime::core_adapter::WorkerFactory> {
        if let Some(commands) = self.candidate_commands(provider) {
            let process = self.candidate_process(provider);
            return Some(Arc::new(move || {
                let inner = process.clone().map(|process| {
                    Box::new(process::Call::new(process))
                        as Box<dyn cardo_runtime::core_adapter::WorkerCall>
                });
                Box::new(commands::Call::new(commands.clone(), inner))
            }));
        }
        if let Some(process) = self.candidate_process(provider) {
            return Some(Arc::new(move || {
                Box::new(process::Call::new(process.clone()))
            }));
        }
        if let Some(caller) = lock(&self.staged_feeds).get(provider).cloned() {
            return Some(Arc::new(move || Box::new(feeds::Call(caller.clone()))));
        }
        lock(&self.staged_programs)
            .get(provider)
            .cloned()
            .map(|caller| {
                Arc::new(move || {
                    Box::new(caller.clone()) as Box<dyn cardo_runtime::core_adapter::WorkerCall>
                }) as cardo_runtime::core_adapter::WorkerFactory
            })
    }
    pub(crate) fn reads_from(
        snapshot: Arc<cardo_core::RegistrySnapshot>,
        processes: BTreeMap<String, Arc<HandlerProcess>>,
    ) -> cardo_runtime::derived::ProviderReads {
        cardo_runtime::derived::ProviderReads::new(
            move |provider, operation, arguments, deadline, observation| {
                let invalid = |reason: &str| DispatchFailure {
                    code: "invalid_input".into(),
                    message: "provider read refused".into(),
                    details: json!({"reason":reason,"provider":provider,"operation":operation}),
                };
                let entry = snapshot
                    .operations()
                    .get(operation)
                    .ok_or_else(|| invalid("operation_unknown"))?;
                if entry.provider != provider
                    || entry.declaration.effect.is_write()
                    || entry.declaration.long
                    || entry.declaration.idempotency.is_some()
                    || !entry.declaration.kind.is_command()
                    || !matches!(entry.declaration.fences, cardo_core::OperationFences::None)
                {
                    return Err(invalid("read_capability_required"));
                }
                entry
                    .declaration
                    .input
                    .check(&arguments, "input")
                    .map_err(|_| invalid("input_schema"))?;
                let process = processes
                    .get(provider)
                    .ok_or_else(|| invalid("provider_unavailable"))?;
                let value = process.call_context(
                    operation,
                    json!({"arguments":arguments}),
                    deadline.saturating_duration_since(std::time::Instant::now()),
                    Some(snapshot.clone()),
                    observation,
                )?;
                let value = value
                    .get("value")
                    .cloned()
                    .ok_or_else(|| invalid("worker_result_invalid"))?;
                entry
                    .declaration
                    .output
                    .check(&value, "output")
                    .map_err(cardo_runtime::core_adapter::output_refused)?;
                Ok(value)
            },
        )
    }

    pub(crate) fn candidate_process(&self, provider: &str) -> Option<Arc<HandlerProcess>> {
        lock(&self.staged).get(provider).cloned().or_else(|| {
            lock(&self.loaded)
                .values()
                .find(|loaded| self.provider_name(&loaded.name, &loaded.path) == provider)
                .and_then(|loaded| loaded.process.clone())
        })
    }
    pub(crate) fn host_operations(&self, names: impl IntoIterator<Item = String>) {
        lock(&self.host_operations).extend(names);
    }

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

    fn changed(&self) -> bool {
        let records = self.records();
        let published = lock(&self.listener)
            .as_ref()
            .is_some_and(|listener| listener(records));
        if published {
            lock(&self.pending_installs).clear();
        }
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
        published
    }

    /// Select the directory's environment without changing it. Reloads use
    /// this same hook before replacing their serving generation.
    pub(crate) fn interpreter(&self, dir: &Path) -> Result<Pin, Refused> {
        let pin = self.base_interpreter().map_err(|e| {
            Refused::one(
                dir,
                "",
                "interpreter_unavailable",
                e,
                "install cardo Python".into(),
            )
        })?;
        let name = crate::environment::name(dir).map_err(|v| Refused::new(dir, vec![v]))?;
        let records = if self.own_app(dir).is_some() && dir.join("requirements.txt").exists() {
            Some(match &self.own_requirements {
                Some(path) => path.clone(),
                None => interpreter::installed_lib(&crate::process::program())
                    .map_err(|e| {
                        Refused::one(
                            dir,
                            "requirements.txt",
                            "environment_unavailable",
                            e.to_string(),
                            "reinstall the kernel".into(),
                        )
                    })?
                    .join("own-requirements"),
            })
        } else {
            None
        };
        crate::environment::select(&self.root, &name, dir, pin, records.as_deref())
            .map_err(|v| Refused::new(dir, vec![v]))
    }

    fn check_interpreter(&self, dir: &Path, checked: &Checked) -> Result<(), Refused> {
        let invalid = |message: String| {
            Refused::one(
                dir,
                "python",
                "interpreter_unavailable",
                message,
                "install the configured CPython at the required version".into(),
            )
        };
        let version = |value: &str| {
            let mut parts = value.split('.');
            Some((
                parts.next()?.parse::<u32>().ok()?,
                parts.next()?.parse::<u32>().ok()?,
            ))
        };
        let minimum = checked.manifest["python"]["minimum"]
            .as_str()
            .and_then(version)
            .unwrap_or((3, 11))
            .max((3, 11));
        let live = self
            .interpreter(dir)?
            .probe()
            .map_err(|e| invalid(e.to_string()))?;
        if live["implementation"] != "CPython"
            || live["live_version"]
                .as_str()
                .and_then(version)
                .is_none_or(|v| v < minimum)
        {
            return Err(invalid(format!(
                "requires CPython {}.{} or newer",
                minimum.0, minimum.1
            )));
        }
        Ok(())
    }

    fn check_gate(&self, dir: &Path, checked: &Checked) -> Result<(), Refused> {
        let Some(gate) = &self.options.gate else {
            return Ok(());
        };
        let candidate = crate::parts::Candidate {
            name: checked.name.clone(),
            path: dir.to_owned(),
            manifest: checked.manifest.clone(),
            derived: super::derived::directory_contributes(dir),
        };
        match gate(&candidate) {
            crate::parts::Gate::Start => Ok(()),
            crate::parts::Gate::Wait => Err(Refused::one(
                dir,
                "",
                "waiting",
                "held by the module gate".into(),
                "".into(),
            )),
            crate::parts::Gate::Refuse(message) => Err(Refused::one(
                dir,
                "",
                "invalid_input",
                message,
                "check the kernel's module policy".into(),
            )),
        }
    }

    fn base_interpreter(&self) -> Result<Pin, String> {
        let mut pin = lock(&self.pin);
        if let Some(pin) = &*pin {
            return Ok(pin.clone());
        }
        let resolved = match &self.python {
            Python::Pin(pin) => pin.clone(),
            Python::Installed(product) => {
                if let (Ok(executable), Some(package)) = (
                    std::env::var("CARDO_PYTHON"),
                    std::env::var_os("CARDO_PYTHON_PACKAGE"),
                ) {
                    Pin::from_parts(executable, PathBuf::from(package))
                } else {
                    let lib = interpreter::installed_lib(product).map_err(|e| e.to_string())?;
                    interpreter::resolve(&lib, "CARDO_PYTHON").map_err(|e| e.to_string())?
                }
            }
        };
        *pin = Some(resolved.clone());
        Ok(resolved)
    }

    /// Starts a handler process for `dir` and loads its handlers into it,
    /// without enabling anything: the load below enables what it declares,
    /// and a reload (T-13566) can enable a fresh one beside the old.
    fn start_process(
        &self,
        name: &str,
        dir: &Path,
        graphs: &[Value],
        checked: &Checked,
    ) -> Result<(Arc<HandlerProcess>, process::Loaded), Refused> {
        let pin = self.interpreter(dir)?;
        HandlerProcess::start(Launch {
            worker: pin.worker("cardo.handlers", &[]),
            credentials: self.credentials.clone(),
            identity: checked.module_identity(),
            name: name.into(),
            app: self.own_app(dir).map(str::to_owned),
            graphs: graphs
                .iter()
                .filter_map(|g| g["graph"].as_str().map(str::to_owned))
                .collect(),
            rules: dir.join("rules.py").is_file(),
            dir: dir.into(),
            socket: self.socket.clone(),
            ledgers: self.ledgers.config(name),
            calls: self.calls.clone(),
            limit: long_calls(dir),
            definitions: checked.definitions(),
            reserved: json!(self.options.reserved),
            sources: process::sources(dir).map_err(|failure| {
                Refused::from_failure(
                    dir,
                    failure,
                    "operations",
                    "make the handler files readable",
                )
            })?,
        })
        .map_err(|failure| {
            Refused::from_failure(dir, failure, "operations", "check the module's interpreter")
        })
    }

    /// Loads the build-time directories; any that refuses refuses the start.
    pub(crate) fn load_build(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        dirs: &[PathBuf],
    ) -> Result<(), Failure> {
        // A start is not a change: build-time modules ship with the binary,
        // so they load at once, without the quiet-tree wait (FF-22).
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
    /// reported by `status` and kept, and the app serves without it.
    pub(crate) fn load_remembered(&self, client: &dyn crate::parts::DirectoryCommands) {
        let Ok(bytes) = std::fs::read(&self.remembered) else {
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
        // Keep what did not load remembered, so a fixed directory comes back.
        let failed: Vec<Value> = lock(&self.failed)
            .iter()
            .map(|f| json!({"name": f["name"], "path": f["path"]}))
            .collect();
        if !failed.is_empty() {
            let mut all: Vec<Value> = lock(&self.loaded)
                .values()
                .filter(|l| l.origin == Origin::Load)
                .map(|l| json!({"name": l.name, "path": l.path}))
                .collect();
            all.extend(failed);
            let _ = std::fs::write(
                &self.remembered,
                serde_json::to_vec_pretty(&all).unwrap_or_default(),
            );
        }
    }

    /// `kernel.load {path}`.
    pub(crate) fn load_at_run_time(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        path: &Path,
    ) -> Result<Value, Refused> {
        watch::wait_quiet(path);
        let name = self
            .load(client, path, Origin::Load)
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
        Ok(
            json!({"loaded": dir.name, "path": dir.path, "graphs": dir.graphs,
                  "operations": dir.operations, "types": dir.types}),
        )
    }

    fn check_routed(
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

    fn load(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        path: &Path,
        origin: Origin,
    ) -> Result<String, Refused> {
        let _changing = lock(&self.changing);
        if origin == Origin::ModulesDir {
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
        let mut checked = self.check(&dir)?;
        self.check_routed(client, &dir, &checked)?;
        if origin == Origin::ModulesDir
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
        collisions.extend(checked.bind_operations(&taken, self.mount_name()));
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
        if let Some(process) = &process {
            lock(&self.staged).insert(identity.clone(), process.clone());
        }
        let commands = self.commands_for(&name, &dir, &checked);
        if let Some(commands) = &commands {
            lock(&self.staged_commands).insert(identity.clone(), commands.clone());
        }
        let enabled = send_with_directory(client, "registry.enable", provider, Some(dir.clone()));
        lock(&self.staged).remove(&identity);
        lock(&self.staged_commands).remove(&identity);
        lock(&self.staged_rules).remove(&identity);
        let generation = match enabled {
            Ok(enabled) => enabled["generation"].clone(),
            Err(failed) => {
                let refused = match failed {
                    crate::parts::Failed::Outcome(
                        cardo_runtime::service::RequestOutcome::Command(
                            cardo_runtime::service::CommandOutcome::Refused { failure },
                        ),
                    ) => Refused::from_failure(
                        &dir,
                        failure,
                        "",
                        "fix the declarations the violation names",
                    ),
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
        // Open its graphs, restored from the instance's state when saved.
        let mut opened = Vec::new();
        for graph in &checked.graphs {
            match self.open_graph(client, &dir, graph) {
                Ok(graph_name) => opened.push(graph_name),
                Err(refused) => {
                    for done in &opened {
                        let _ = send(client, "document.close", json!({"document_id": done}));
                    }
                    let _ = send(client, "registry.disable", json!({"provider": identity}));
                    lock(&self.rule_processes).remove(&identity);
                    return Err(fail(refused, &process));
                }
            }
        }
        self.ledgers
            .activate(&name, &checked.ledgers)
            .map_err(|e| {
                Refused::one(
                    &dir,
                    "ledgers",
                    "ledger_unavailable",
                    e.to_string(),
                    "check the managed store and retry the load".into(),
                )
            })?;
        let program_loaded = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let programs = reload::program_sources(&dir, &checked)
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
            .collect::<Vec<_>>();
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
            if origin != Origin::ModulesDir {
                lock(&self.pending_installs).push(held);
            }
        }
        self.calls.open(&name);
        Ok(name)
    }

    /// What this app already declares, less what directory `own` declares:
    /// the operations, types and open graphs a directory may not take.
    fn taken(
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
                    "report this to cardo".into(),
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
    fn open_graph(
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
    fn close_graph(client: &dyn crate::parts::DirectoryCommands, graph: &str) -> bool {
        // per_commit graphs refuse save_mode: every commit is saved.
        let _ = send(client, "document.save", json!({"document_id": graph}));
        send(client, "document.close", json!({"document_id": graph})).is_ok()
    }

    /// Starts `programs/<stem>.py` under the supervisor; `updated` is
    /// called on each of its state changes.
    fn start_program(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        dir: &Path,
        (stem, source): (&str, Vec<u8>),
        checked: &Checked,
        (origin, loaded): (Origin, Arc<std::sync::atomic::AtomicBool>),
        updated: impl Fn() + Send + Sync + 'static,
    ) -> Option<Program> {
        let client = client.owner_client()?;
        let pin = self.interpreter(dir).ok()?;
        let name = &checked.name;
        let identity_provider = if self
            .options
            .modules_dir
            .as_ref()
            .is_some_and(|root| dir.parent() == Some(root))
        {
            self.provider_name(name, dir)
        } else {
            name.clone()
        };
        let (entry, python_path, provider) = match stem.strip_prefix("entry:") {
            Some(entry) => (
                entry,
                dir.to_owned(),
                format!("{identity_provider}.entry.{entry}"),
            ),
            None => (
                stem,
                dir.join("programs"),
                format!("{identity_provider}.{stem}"),
            ),
        };
        let config = json!({"socket": self.socket, "mount": self.mount, "dir": dir,
                            "directory": name, "program": stem, "ledgers": self.ledgers.config(name),
                            "app": self.own_app(dir), "definitions": checked.definitions(),
                            "reserved": self.options.reserved});
        let deadlines = checked
            .interfaces
            .program_deadlines
            .iter()
            .map(|(name, deadline)| (name.clone(), deadline.unwrap_or(self.options.worker_call)))
            .collect();
        let credentials = self.credentials.clone();
        let identity = checked.module_identity();
        let module = name.clone();
        let discovery = client.clone();
        let process = ProgramProcess::start_scoped(
            ProgramSpec {
                contributions: Some(programs::contribute(
                    client,
                    self.staged_programs.clone(),
                    (provider, name.clone()),
                    deadlines,
                    Some((dir.to_path_buf(), self.mount_name().into())),
                )),
                worker: pin.worker("cardo.program", &[python_path]),
                entry: entry.into(),
                config: Arc::new(move |_| Ok(config.clone())),
                initial_restarts: 0,
                alive_within: self.options.alive_within,
                stop_grace: self.options.stop_grace,
                updated: Arc::new(updated),
            },
            stem.starts_with("entry:").then(|| dir.to_owned()),
            move |config| Box::new(credentials.issue(config, &identity, None)),
            move |event| {
                programs::log_process(&module, event);
                if event.state == "running"
                    && !loaded.swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    let generation = send(&discovery, "registry.discover", json!({"protocol":3}))
                        .map(|catalog| catalog["generation"].clone())
                        .unwrap_or(Value::Null);
                    programs::log_loaded(&module, origin, &generation);
                }
            },
        );
        Some(Program {
            name: stem.into(),
            process,
            last: json!({"state": "starting"}),
            refusal: None,
            source,
        })
    }

    /// `kernel.unload {name}`, in §3.8's order.
    pub(crate) fn unload(
        &self,
        client: &dyn crate::parts::DirectoryCommands,
        name: &str,
    ) -> Result<Value, Refused> {
        let _changing = lock(&self.changing);
        let here = Path::new(name);
        let Some((process, graphs, loaded_from)) = lock(&self.loaded)
            .get(name)
            .map(|l| (l.process.clone(), l.graphs.clone(), l.path.clone()))
        else {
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
        let program_prefix = if self
            .options
            .modules_dir
            .as_ref()
            .is_some_and(|root| loaded_from.parent() == Some(root))
        {
            &identity
        } else {
            name
        };
        // Includes declarations of a program whose source was removed at
        // the warm level: it stayed declared while down, until unload.
        if let Ok(discovery) = send(client, "registry.discover", json!({"protocol": 3})) {
            for provider in discovery["providers"].as_array().into_iter().flatten() {
                if let Some(provider) = provider["name"].as_str()
                    && provider.starts_with(&format!("{program_prefix}."))
                {
                    let _ = send(client, "registry.disable", json!({"provider": provider}));
                }
            }
        }
        // An own directory's provider is `<app>.<name>` (§36.1), decided by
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
        self.ledgers.remove(name);
        // 5. It is forgotten.
        lock(&self.loaded).remove(name);
        drop(_changing);
        self.changed();
        Ok(json!({"unloaded": name, "closed": closed}))
    }

    /// Stops every directory's programs and handler process, at shutdown.
    pub(crate) fn stop_all(&self) {
        self.stopped
            .store(true, std::sync::atomic::Ordering::SeqCst);
        // The watcher first, so no reload starts while the kernel stops.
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
    }
}

/// What a directory may not declare: names this app already serves.
struct Taken {
    operations: BTreeSet<String>,
    types: BTreeSet<String>,
    graphs: BTreeSet<String>,
}

impl Taken {
    /// One violation per type or graph of `checked` that is taken.
    fn declarations(&self, checked: &Checked) -> Vec<Value> {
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
    fn operations(&self, operations: &[Value]) -> Vec<Value> {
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

/// A directory, read and checked.
#[derive(Clone)]
struct Checked {
    name: String,
    identity: String,
    metadata: Option<Map<String, Value>>,
    manifest: Value,
    entry: Option<String>,
    has_programs: bool,
    checks: Vec<Value>,
    version: String,
    types: Vec<Value>,
    hierarchies: Vec<Value>,
    families: Vec<Value>,
    graphs: Vec<Value>,
    guides: Vec<Value>,
    operations: Vec<Value>,
    ledgers: Vec<Value>,
    feeds: Vec<Value>,
    interfaces: interfaces::Interfaces,
}

impl Checked {
    fn module_identity(&self) -> ModuleIdentity {
        ModuleIdentity {
            name: self.name.clone(),
            metadata: self.metadata.clone().unwrap_or_default(),
        }
    }

    /// Every interface definition, by name, for the handler process: an
    /// `@operation` of a defined name takes its declaration from here.
    fn definitions(&self) -> Value {
        json!(self.interfaces.definitions)
    }

    /// Adds the command-bound operations to what the handlers declared, and
    /// returns a violation for each definition nothing implements and each
    /// bound operation the app already serves.
    fn bind_operations(&mut self, taken: &Taken, mount: &str) -> Vec<Value> {
        let mut violations = self
            .interfaces
            .unimplemented(&self.operations, self.has_programs);
        let bound = self.interfaces.bound_operations();
        violations.extend(taken.operations(&bound));
        self.operations.extend(bound);
        violations.extend(command_name_violations(mount, &self.operations));
        violations
    }

    fn check_checks(&self, dir: &Path) -> Result<(), Refused> {
        let missing: Vec<Value> = self
            .types
            .iter()
            .filter(|t| t["validate"] == true)
            .filter(|t| !self.checks.iter().any(|c| c["name"] == t["name"]))
            .map(|t| {
                violation(
                    &format!("type:{}", t["name"].as_str().unwrap_or("")),
                    "check_missing",
                    "validate: true requires a check of the type's own name",
                    "declare that check in checks/*.py, or remove validate: true",
                )
            })
            .collect();
        if missing.is_empty() {
            Ok(())
        } else {
            Err(Refused::new(dir, missing))
        }
    }

    /// The provider as the owner's `registry.enable` takes it, in the
    /// owner's own spelling (`fences: document`; wire v3 §1).
    fn provider(&self) -> Value {
        let operations: Vec<Value> = self
            .operations
            .iter()
            .map(|op| {
                let mut op = op.clone();
                if op["fences"] == "graph" {
                    op["fences"] = json!("document");
                }
                op
            })
            .collect();
        let mut provider = json!({"provider": self.identity, "version": self.version,
            "module": self.name, "node_types": self.types, "operations": operations});
        if let Some(metadata) = &self.metadata {
            provider["metadata"] = json!(metadata);
        }
        if !self.checks.is_empty() {
            provider["checks"] = json!(self.checks);
        }
        if !self.hierarchies.is_empty() {
            provider["hierarchies"] = json!(self.hierarchies);
        }
        if !self.families.is_empty() {
            provider["node_families"] = json!(self.families);
        }
        if !self.guides.is_empty() {
            provider["guides"] = json!(self.guides);
        }
        provider
    }
}

/// Selects the preferred manifest. The loader checks for conflicting files.
pub fn manifest_path(dir: &Path) -> PathBuf {
    let preferred = dir.join("module.json");
    if preferred.exists() {
        preferred
    } else {
        dir.join("app.json")
    }
}

/// The manifest a message names: `app.json` only when that is the one file
/// the module has, and `module.json` otherwise.
pub(crate) fn manifest_name(dir: &Path) -> &'static str {
    if !dir.join("module.json").exists() && dir.join("app.json").exists() {
        "app.json"
    } else {
        "module.json"
    }
}

/// The manifest's `limits.long_calls`: the tracked calls a module may run at
/// once.
fn long_calls(dir: &Path) -> usize {
    std::fs::read(manifest_path(dir))
        .ok()
        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
        .and_then(|app| app["limits"]["long_calls"].as_u64())
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(8)
}

/// Reads `dir` with the same admission for live and offline own directories.
fn check_for(
    dir: &Path,
    own_app: Option<&str>,
    vars: &interfaces::Vars,
    reserved: &BTreeSet<String>,
) -> Result<Checked, Refused> {
    let mut bad = Vec::new();
    let mut push = |path: &str, rule: &str, message: String, fix: &str| {
        bad.push(violation(path, rule, &message, fix))
    };
    let manifest_file = manifest_path(dir);
    if own_app.is_some() && !manifest_file.exists() {
        return Err(Refused::one(
            dir,
            "module.json",
            "app_json_missing",
            "module.json is missing".into(),
            "add module.json with a name matching the directory".into(),
        ));
    }
    let manifest_name = manifest_name(dir);
    if dir.join("module.json").exists() && dir.join("app.json").exists() {
        return Err(Refused::one(
            dir,
            "module.json",
            "app_json_invalid",
            "both module.json and app.json are present".into(),
            "keep one module manifest".into(),
        ));
    }
    let app = std::fs::read(&manifest_file).map_err(|error| {
        Refused::one(
            dir,
            manifest_name,
            "app_json_missing",
            format!("{manifest_name}: {error}"),
            "add a module.json with at least {\"name\": \"<module name>\"}".into(),
        )
    })?;
    let app: Map<String, Value> = serde_json::from_slice(&app).map_err(|error| {
        Refused::one(
            dir,
            manifest_name,
            "app_json_invalid",
            format!("{manifest_name}: {error}"),
            "write module.json as one JSON object with at least {\"name\": \"<module name>\"}"
                .into(),
        )
    })?;
    let entry = app
        .get("entry")
        .and_then(Value::as_str)
        .filter(|entry| {
            entry.split('.').all(|part| {
                part.as_bytes()
                    .first()
                    .is_some_and(|c| c.is_ascii_alphabetic() || *c == b'_')
                    && part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
            })
        })
        .map(str::to_owned);
    if app.contains_key("entry") && entry.is_none() {
        push(
            "module.json.entry",
            "invalid_field",
            "entry must be a dotted Python import path".into(),
            "name an importable Python file by its dotted import path, for example package.main",
        );
    }
    for key in app.keys() {
        if authoring::find(MODULE_FIELDS, key).is_none() {
            push(
                &format!("module.json.{key}"),
                "unknown_field",
                format!("module.json has no field {key:?}"),
                &format!(
                    "remove it; module.json takes {} (cardo help modules)",
                    authoring::names(MODULE_FIELDS)
                ),
            );
        }
    }
    let name = app
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if name.is_empty() {
        push(
            "module.json.name",
            "name_missing",
            "module.json names no module".into(),
            "add \"name\": \"<module name>\"",
        );
    } else if crate::RESERVED_NAMES.contains(&name.as_str()) {
        push(
            "module.json.name",
            "name_reserved",
            format!("{name:?} is a cardo command or base verb, so it cannot name a module"),
            "rename the module, for example by adding a word: \"my-notes\"",
        );
    } else if !valid_name(&name) && name.contains('.') {
        // A dotted name is the common case when a provider moves over from a
        // product namespace, so say why '.' is refused and what to use.
        let hyphenated = name.replace('.', "-");
        push(
            "module.json.name",
            "name_invalid",
            format!(
                "{name:?} is not a module name: '.' joins a module's name to its \
                 declarations (\"{hyphenated}.<type>\"), so it cannot appear in the name itself"
            ),
            &format!(
                "name it {hyphenated:?} (lowercase letters, digits, '-' and '_', starting with a letter) \
                 and prefix its declarations with \"{hyphenated}.\""
            ),
        );
    } else if !valid_name(&name) {
        push(
            "module.json.name",
            "name_invalid",
            format!("{name:?} is not a module name"),
            "name it with lowercase letters, digits, '-' and '_', starting with a letter",
        );
    }
    let metadata = match app.get("metadata") {
        None => None,
        Some(Value::Object(object)) => Some(object.clone()),
        Some(_) => {
            push(
                "module.json.metadata",
                "invalid_field",
                "metadata is not an object".into(),
                "write metadata as a JSON object",
            );
            None
        }
    };
    // An own module may name its declarations under any interface that is
    // not reserved (§3.5.1); any other module only under its own name.
    let allowed = |n: &str| {
        n.starts_with(&format!("{name}."))
            || own_app.is_some_and(|_| {
                n.split_once('.')
                    .is_some_and(|(first, rest)| !rest.is_empty() && !reserved.contains(first))
            })
    };
    let version = match app.get("version") {
        None => "0.0.0".to_string(),
        Some(Value::String(v)) => v.clone(),
        Some(_) => {
            push(
                "module.json.version",
                "invalid_field",
                "version is not a string".into(),
                "write the version as a string, \"0.1.0\"",
            );
            String::new()
        }
    };
    if let Some(protocol) = app.get("protocol")
        && protocol != &json!(3)
    {
        push(
            "module.json.protocol",
            "protocol_mismatch",
            format!("protocol {protocol} is not 3"),
            "write \"protocol\": 3, the protocol this cardo serves",
        );
    }
    let mut graphs = Vec::new();
    match app.get("graphs") {
        None => {}
        Some(Value::Array(list)) => {
            for (i, graph) in list.iter().enumerate() {
                let at = format!("module.json.graphs[{i}]");
                let Some(fields) = graph.as_object() else {
                    push(
                        &at,
                        "invalid_field",
                        "a graph is an object".into(),
                        "write {\"graph\": \"<name>\"}",
                    );
                    continue;
                };
                for key in fields.keys() {
                    if authoring::find(GRAPH_FIELDS, key).is_none() {
                        push(
                            &format!("{at}.{key}"),
                            "unknown_field",
                            format!("a graph has no field {key:?}"),
                            &format!("a graph takes {}", authoring::names(GRAPH_FIELDS)),
                        );
                    }
                }
                match fields.get("graph").and_then(Value::as_str) {
                    Some(g) if valid_graph(g) => {}
                    _ => push(
                        &format!("{at}.graph"),
                        "invalid_field",
                        "graph names no valid graph".into(),
                        "name it with letters, digits, '-', '_' and '.'",
                    ),
                }
                match fields.get("durability").and_then(Value::as_str) {
                    None | Some("per_commit") | Some("explicit_save") => {}
                    Some(other) => push(
                        &format!("{at}.durability"),
                        "invalid_field",
                        format!("durability {other:?}"),
                        "write per_commit or explicit_save",
                    ),
                }
                graphs.push(graph.clone());
            }
        }
        Some(_) => push(
            "module.json.graphs",
            "invalid_field",
            "graphs is not a list".into(),
            "write graphs as a list of {\"graph\": \"<name>\"}",
        ),
    }
    let feeds = match feeds::declarations(&Value::Object(app.clone())) {
        Ok(feeds) => feeds,
        Err(violations) => {
            bad.extend(violations);
            Vec::new()
        }
    };
    let mut push = |path: &str, rule: &str, message: String, fix: &str| {
        bad.push(violation(path, rule, &message, fix))
    };
    match app.get("limits") {
        None => {}
        Some(Value::Object(limits)) => {
            for (key, value) in limits {
                let at = format!("module.json.limits.{key}");
                match key.as_str() {
                    "batch_seconds" => {
                        if !value.as_u64().is_some_and(|n| n > 0) {
                            push(
                                &at,
                                "invalid_field",
                                format!("batch_seconds {value} is not a positive whole number"),
                                "write the deadline of one graph.batch in whole seconds, for example 30",
                            );
                        }
                    }
                    "long_calls" => {
                        if !value
                            .as_u64()
                            .is_some_and(|n| n > 0 && usize::try_from(n).is_ok())
                        {
                            push(
                                &at,
                                "invalid_field",
                                "long_calls is not a positive whole number".into(),
                                "write a positive whole number, for example 8",
                            );
                        }
                    }
                    _ => push(
                        &at,
                        "unknown_field",
                        format!("limits has no field {key:?}"),
                        &format!("limits takes {}", authoring::names(LIMIT_FIELDS)),
                    ),
                }
            }
        }
        Some(_) => push(
            "module.json.limits",
            "invalid_field",
            "limits is not an object".into(),
            "write limits as {\"batch_seconds\": 30}",
        ),
    }
    if let Some(python) = app.get("python")
        && !python
            .as_object()
            .is_some_and(|p| p.keys().all(|k| k == "minimum"))
    {
        push(
            "module.json.python",
            "invalid_field",
            "python takes only minimum".into(),
            "write \"python\": {\"minimum\": \"3.11\"}",
        );
    }
    let ledgers = match ledger::declarations(dir, &name) {
        Ok(ledgers) => ledgers,
        Err(refused) => {
            for v in refused.violations {
                push(
                    v["path"].as_str().unwrap_or(""),
                    v["rule"].as_str().unwrap_or(""),
                    v["message"].as_str().unwrap_or("").into(),
                    v["fix"].as_str().unwrap_or("fix the ledger declaration"),
                );
            }
            Vec::new()
        }
    };
    // types/*.json: one type, or {node_types, node_families, hierarchies}.
    let mut types = Vec::new();
    let mut hierarchies = Vec::new();
    let mut families = Vec::new();
    for file in sorted_files(&dir.join("types"), "json") {
        let at = format!(
            "types/{}",
            file.file_name().unwrap_or_default().to_string_lossy()
        );
        let parsed: Value = match std::fs::read(&file)
            .map_err(|e| e.to_string())
            .and_then(|b| serde_json::from_slice(&b).map_err(|e| e.to_string()))
        {
            Ok(value) => value,
            Err(error) => {
                push(
                    &at,
                    "type_invalid",
                    format!("{at}: {error}"),
                    "make the file one JSON object: a type, or {node_types, node_families, hierarchies}",
                );
                continue;
            }
        };
        let (file_types, file_hierarchies, file_families) = if parsed.get("payload").is_some() {
            (vec![parsed], vec![], vec![])
        } else {
            let list = |key: &str| parsed[key].as_array().cloned().unwrap_or_default();
            (
                list("node_types"),
                list("hierarchies"),
                list("node_families"),
            )
        };
        for mut t in file_types {
            let type_name = t["name"].as_str().unwrap_or("").to_string();
            if !allowed(&type_name) {
                push(
                    &format!("{at}.name"),
                    "foreign_prefix",
                    format!("type {type_name:?} is not named {name}.<type>"),
                    &format!(
                        "name it {name}.{}: only the kernel's own modules may use the kernel's name",
                        type_name.rsplit('.').next().unwrap_or("thing")
                    ),
                );
            }
            if t.get("schema_version").is_none() {
                t["schema_version"] = json!(1);
            }
            // A directory's types admit the generic node.* verbs unless
            // they say `handlers_only` (§3.2).
            match t.get("edits").and_then(Value::as_str) {
                None | Some("generic") => t["edits"] = json!("generic"),
                Some("handlers_only") => {
                    t.as_object_mut().map(|m| m.remove("edits"));
                }
                Some(other) => push(
                    &format!("{at}.edits"),
                    "invalid_field",
                    format!("edits {other:?}"),
                    "write generic (the default) or handlers_only",
                ),
            }
            types.push(t);
        }
        for h in file_hierarchies.iter().chain(&file_families) {
            let n = h["name"].as_str().unwrap_or("");
            if !allowed(n) {
                push(
                    &at,
                    "foreign_prefix",
                    format!("{n:?} is not named {name}.<name>"),
                    "prefix it with the module's name; only the kernel's own modules may use the kernel's name",
                );
            }
        }
        hierarchies.extend(file_hierarchies);
        families.extend(file_families);
    }
    let mut guides = Vec::new();
    for file in sorted_files(&dir.join("guides"), "md") {
        let stem = file
            .file_stem()
            .unwrap_or_default()
            .to_string_lossy()
            .to_string();
        match std::fs::read_to_string(&file) {
            Ok(text) => guides.push(json!({"name": stem, "text": text})),
            Err(error) => push(
                &format!("guides/{stem}.md"),
                "guide_unreadable",
                error.to_string(),
                "make the guide readable UTF-8",
            ),
        }
    }
    let interfaces = {
        let mut push = |path: &str, rule: &str, message: String, fix: &str| {
            bad.push(violation(path, rule, &message, fix))
        };
        interfaces::read(
            dir,
            &name,
            own_app,
            interfaces::implements(&app),
            vars,
            &mut push,
            reserved,
        )
    };
    if !bad.is_empty() {
        return Err(Refused::new(dir, bad));
    }
    Ok(Checked {
        has_programs: entry.is_some() || !reload::program_files(dir).is_empty(),
        entry,
        manifest: Value::Object(app),
        interfaces,
        identity: own_app.map_or_else(|| name.clone(), |app| format!("{app}.{name}")),
        metadata,
        checks: Vec::new(),
        name,
        version,
        types,
        hierarchies,
        families,
        graphs,
        guides,
        operations: Vec::new(),
        ledgers,
        feeds,
    })
}

fn sorted_files(dir: &Path, extension: &str) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.is_file() && p.extension().is_some_and(|e| e == extension))
        .collect();
    files.sort();
    files
}

pub(crate) fn valid_name(name: &str) -> bool {
    name.chars().next().is_some_and(|c| c.is_ascii_lowercase())
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
}

fn valid_graph(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}
