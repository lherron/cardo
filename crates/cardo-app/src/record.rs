//! The kernel registry record (`docs/cardo-lattice-v1.md` §4, §3.6):
//! one JSON file per live mount at `<root>/run/cardo/kernels/<mount>.json`.
//!
//! Only the holder of the single-instance lock writes it: `starting` first,
//! then `serving` at the ready line or `failed` with a fix line. A clean exit
//! removes it; a failed start leaves it. A reader trusts a record only when
//! it is live: its pid is running and the lock beside its socket is held.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fs::{File, OpenOptions, TryLockError};
use std::io;
use std::path::{Path, PathBuf};

/// The wire protocol a record names (§10).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Protocol {
    /// Changes when something is changed or removed.
    pub major: u64,
    /// Rises when operations, optional fields or codes are added.
    pub minor: u64,
}

/// Where a record says it is in its start (§3.6).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    /// The start holds the lock and has not reached the ready line.
    Starting,
    /// The wire is bound.
    Serving,
    /// The start refused, or the kernel stopped on a failure.
    Failed,
}

/// How the kernel was started, as `--started-by` says.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum StartedBy {
    /// Run in the foreground by a shell or a supervisor; the default.
    #[default]
    Foreground,
    /// Started by a launcher that passes `--started-by start`.
    Start,
}

/// How, with what arguments and where the process was started.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Start {
    /// What `--started-by` said.
    pub by: StartedBy,
    /// The process's arguments, the executable first.
    pub argv: Vec<String>,
    /// The working directory at the start.
    pub cwd: PathBuf,
}

/// A module the kernel has loaded (§3.8).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Dir {
    /// The module's name.
    pub name: String,
    /// The module's directory.
    pub path: PathBuf,
    /// The version its manifest gives, if any.
    #[serde(default)]
    pub version: Option<String>,
}

/// Why a start refused or a running kernel stopped on a failure.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordFailure {
    /// When it failed, as RFC 3339 UTC.
    pub at: String,
    /// The refusal or failure code.
    pub code: String,
    /// What went wrong.
    pub message: String,
    /// What to do about it.
    pub fix: String,
    /// Where the kernel's log lines went.
    pub log: PathBuf,
}

/// One kernel instance, as its registry file describes it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Record {
    /// The mount: `<app>` or `<app>:<instance>`.
    pub name: String,
    /// The kernel's name.
    pub app: String,
    /// The instance name; `None` for the unnamed instance.
    pub instance: Option<String>,
    /// The socket the wire listens on.
    pub socket: PathBuf,
    /// The kernel's process id.
    pub pid: u32,
    /// The wire protocol the kernel speaks.
    pub protocol: Protocol,
    /// The cardo commit `cardo-app` was built at.
    pub cardo: String,
    /// The host's own build identity, when supplied.
    #[serde(default)]
    pub build: Option<String>,
    /// The owner's `host_incarnation`; null while starting.
    pub incarnation: Option<u64>,
    /// When the record was made, as RFC 3339 UTC.
    pub started_at: String,
    /// The modules loaded.
    pub dirs: Vec<Dir>,
    /// The graphs open when the start finished; a later open or close does not
    /// change it.
    pub graphs: Vec<String>,
    /// Each started owner's directory of saved graphs, by owner name.
    #[serde(default)]
    pub graph_locations: std::collections::BTreeMap<String, PathBuf>,
    /// The kernel's log file. `None` in a record written before this field, or
    /// by a hand-composed kernel that does not set it: the log is then at its
    /// default place under the root.
    #[serde(default)]
    pub log: Option<PathBuf>,
    /// Where the kernel is in its life.
    pub state: State,
    /// Why it failed, when `state` is `failed`.
    pub failure: Option<RecordFailure>,
    /// How the process was started.
    pub start: Start,
}

impl Record {
    /// A record in state `starting`, with this process's pid, the protocol,
    /// the cardo revision and the time filled in. It writes no file.
    pub fn new(
        app: &str,
        instance: Option<String>,
        socket: PathBuf,
        graphs: Vec<String>,
        dirs: Vec<Dir>,
        start: Start,
    ) -> Self {
        Self {
            name: crate::args::mount(app, instance.as_deref()),
            app: app.into(),
            instance,
            socket,
            pid: std::process::id(),
            protocol: Protocol {
                major: cardo_runtime::wire3::PROTOCOL.0,
                minor: cardo_runtime::wire3::PROTOCOL.1,
            },
            cardo: crate::REVISION.into(),
            build: None,
            incarnation: None,
            started_at: crate::log::now(),
            dirs,
            graphs,
            graph_locations: Default::default(),
            log: None,
            state: State::Starting,
            failure: None,
            start,
        }
    }

    /// The record as `serving`, with the owner's incarnation and no failure.
    pub fn serving(mut self, incarnation: u64) -> Self {
        self.state = State::Serving;
        self.incarnation = Some(incarnation);
        self.failure = None;
        self
    }

    /// The record as `failed`, with `failure` and the log's path. The process
    /// may go on without its kernel.
    pub fn failed(mut self, failure: &crate::Failure, log: PathBuf) -> Self {
        self.state = State::Failed;
        self.failure = Some(RecordFailure {
            at: crate::log::now(),
            code: failure.code.clone(),
            message: failure.message.clone(),
            fix: failure.fix.clone(),
            log,
        });
        self
    }

    /// Writes the record whole: a reader never sees half of one.
    pub fn write(&self, path: &Path) -> io::Result<()> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let mut temporary = path.as_os_str().to_owned();
        temporary.push(format!(".{}.tmp", std::process::id()));
        let temporary = PathBuf::from(temporary);
        let mut text = serde_json::to_string_pretty(self).map_err(io::Error::other)?;
        text.push('\n');
        std::fs::write(&temporary, text)?;
        std::fs::rename(&temporary, path)
    }

    /// Reads one record; a file that does not parse is `InvalidData`.
    pub fn read(path: &Path) -> io::Result<Record> {
        let text = std::fs::read_to_string(path)?;
        serde_json::from_str(&text)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
    }

    /// Live: not failed, the pid runs and the lock beside the socket is held.
    pub fn is_live(&self) -> bool {
        self.state != State::Failed && pid_runs(self.pid) && lock_held(&lock_path(&self.socket))
    }

    /// The record as the JSON its file holds.
    pub fn to_json(&self) -> Value {
        serde_json::to_value(self).expect("a record serializes")
    }
}

/// One record in the registry directory, and whether it is live.
#[derive(Clone, Debug)]
pub struct Listed {
    /// The record's file.
    pub path: PathBuf,
    /// What the file holds.
    pub record: Record,
    /// Whether the record was live when it was read.
    pub live: bool,
}

/// The registry directory under `root`.
pub fn kernels_dir(root: &Path) -> PathBuf {
    root.join("run/cardo/kernels")
}

/// The record path for `mount` under `root`.
pub fn record_path(root: &Path, mount: &str) -> PathBuf {
    #[cfg(windows)]
    let mount = mount.chars().fold(String::new(), |mut name, c| {
        if r#"<>:"/\|?*%"#.contains(c) || c < ' ' {
            name.push_str(&format!("%{:02X}", c as u32));
        } else {
            name.push(c)
        }
        name
    });
    kernels_dir(root).join(format!("{mount}.json"))
}

/// Every readable record under `root`, by name, each marked live or not.
/// A file that does not parse as a record is skipped.
pub fn list(root: &Path) -> Vec<Listed> {
    let Ok(entries) = std::fs::read_dir(kernels_dir(root)) else {
        return Vec::new();
    };
    let mut listed: Vec<Listed> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
        .filter_map(|path| {
            let record = Record::read(&path).ok()?;
            let live = record.is_live();
            Some(Listed { path, record, live })
        })
        .collect();
    listed.sort_by(|a, b| a.record.name.cmp(&b.record.name));
    listed
}

/// The single-instance lock file beside `socket`.
pub fn lock_path(socket: &Path) -> PathBuf {
    let mut path = socket.as_os_str().to_owned();
    path.push(".lock");
    PathBuf::from(path)
}

use cardo_core::platform::pid_runs;

/// Whether another open file holds the flock on `path`. Probing takes the
/// lock for an instant when it is free and releases it on drop.
fn lock_held(path: &Path) -> bool {
    let Ok(file) = OpenOptions::new().write(true).open(path) else {
        return false;
    };
    matches!(File::try_lock(&file), Err(TryLockError::WouldBlock))
}
