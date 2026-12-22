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
mod environment;
mod feeds;
pub(crate) mod interfaces;
pub(crate) mod ledger;
mod lifecycle;
mod long;
mod manifest;
mod ordered;
pub(crate) use manifest::manifest_name;
pub use manifest::manifest_path;
pub(crate) mod process;
mod programs;
mod refusal;
pub(crate) use refusal::Refused;
mod reload;
mod rules;
mod status;
mod validation;
pub(crate) use validation::validate;
mod watch;

use crate::authoring::{self, ModuleState};
use crate::parts::{send_directory as send_with_directory, send_to as send};
use crate::record;
use crate::service::Failure;
use cardo_execution::interpreter::{self, Pin};
use cardo_execution::program::ProgramProcess;
use cardo_runtime::service::DispatchFailure;
use lifecycle::Taken;
use manifest::{Checked, check_for, long_calls};
use process::{HandlerProcess, Launch};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

/// How long a program is given to exit after its stdin closes.
const PROGRAM_GRACE: Duration = Duration::from_secs(2);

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
    Ordered,
}

impl Origin {
    fn name(self) -> &'static str {
        match self {
            Self::Build => "build",
            Self::Load => "load",
            Self::ModulesDir | Self::Ordered => "modules_dir",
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
    version: Option<String>,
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

#[derive(Clone)]
struct StagedHandlers {
    process: Option<Arc<HandlerProcess>>,
    commands: Option<Arc<commands::Commands>>,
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
    watch_inbox: Mutex<Option<Arc<watch::Inbox>>>,
    ordered_refusals: Mutex<BTreeMap<PathBuf, watch::Fingerprint>>,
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
    /// Whether this start has loaded what `remembered` lists. Until then the
    /// file is only read.
    restored: std::sync::atomic::AtomicBool,
    python: Python,
    pub(crate) root: PathBuf,
    pending_installs: Mutex<Vec<std::fs::File>>,
    pin: Mutex<Option<Pin>>,
    /// A pending activation shadows both serving handler sources, including
    /// when the candidate removes one of them.
    staged: Mutex<BTreeMap<String, StagedHandlers>>,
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

pub(crate) const DEFAULT_MODULE_WATCH_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) fn validate_module_watch_interval(interval: Duration) -> Result<(), Failure> {
    if interval.is_zero() {
        return Err(Failure::new(
            "invalid_module_watch_interval",
            "the module watch interval must be positive",
            "pass a positive duration to module_watch_interval",
        ));
    }
    Ok(())
}

#[derive(Default)]
pub(crate) enum ModuleRoots {
    #[default]
    None,
    Single(PathBuf),
    Ordered(Vec<PathBuf>),
}

impl ModuleRoots {
    pub(crate) fn map(self, normalize: impl Fn(PathBuf) -> PathBuf) -> Self {
        match self {
            Self::None => Self::None,
            Self::Single(path) => Self::Single(normalize(path)),
            Self::Ordered(paths) => Self::Ordered(paths.into_iter().map(normalize).collect()),
        }
    }

    pub(crate) fn paths(&self) -> &[PathBuf] {
        match self {
            Self::None => &[],
            Self::Single(path) => std::slice::from_ref(path),
            Self::Ordered(paths) => paths,
        }
    }

    fn contains(&self, dir: &Path) -> bool {
        self.paths().iter().any(|root| dir.parent() == Some(root))
    }
}

pub(crate) struct ModuleOptions {
    pub roots: ModuleRoots,
    pub shipped_only: BTreeSet<String>,
    pub watch_interval: Duration,
    pub reserved: BTreeSet<String>,
    pub gate: Option<LoadGate>,
    pub alive_within: Option<Duration>,
    pub stop_grace: Duration,
    pub worker_call: Duration,
}

impl Default for ModuleOptions {
    fn default() -> Self {
        Self {
            roots: ModuleRoots::default(),
            shipped_only: BTreeSet::new(),
            watch_interval: DEFAULT_MODULE_WATCH_INTERVAL,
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
            ordered_refusals: Mutex::default(),
            watch_inbox: Mutex::default(),
            ignored: Mutex::default(),
            stopped: std::sync::atomic::AtomicBool::new(false),
            own_dirs: own_dirs.to_vec(),
            own_requirements: None,
            ledgers,
            calls,
            socket,
            graphs_dir: graphs_dir.into(),
            remembered: state.join("dirs.json"),
            restored: std::sync::atomic::AtomicBool::new(false),
            python,
            root: graphs_dir.ancestors().nth(4).unwrap_or(graphs_dir).into(),
            pending_installs: Mutex::default(),
            pin: Mutex::new(None),
            staged: Mutex::default(),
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
        (self.options.roots.contains(dir)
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
        if let Some(handlers) = lock(&self.staged).get(provider) {
            return handlers.commands.clone();
        }
        lock(&self.loaded)
            .values()
            .find(|loaded| self.provider_name(&loaded.name, &loaded.path) == provider)
            .and_then(|loaded| loaded.commands.clone())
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
        if let Some(handlers) = lock(&self.staged).get(provider) {
            return handlers.process.clone();
        }
        lock(&self.loaded)
            .values()
            .find(|loaded| self.provider_name(&loaded.name, &loaded.path) == provider)
            .and_then(|loaded| loaded.process.clone())
    }
    pub(crate) fn host_operations(&self, names: impl IntoIterator<Item = String>) {
        lock(&self.host_operations).extend(names);
    }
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
