//! The kernel registry record (design `cardo-lattice-v1.md` §4, §3.6):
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

/// The wire protocol a record names (design §10).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Protocol {
    pub major: u64,
    pub minor: u64,
}

/// Where a record says it is in its start (§3.6).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Starting,
    Serving,
    Failed,
}

/// How the kernel was started, so `cardo <mount> restart` can run it again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum StartedBy {
    /// Run by whatever started it: a shell, launchd, a viewer.
    #[default]
    Foreground,
    /// Run by `cardo <app> start`, which passes `--started-by start`.
    Start,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Start {
    pub by: StartedBy,
    pub argv: Vec<String>,
    pub cwd: PathBuf,
}

/// A loaded directory (§3.8). Empty until directories load (T-13541).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Dir {
    pub name: String,
    pub path: PathBuf,
    #[serde(default)]
    pub version: Option<String>,
}

/// Why a start refused or a running kernel stopped on a failure.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordFailure {
    pub at: String,
    pub code: String,
    pub message: String,
    pub fix: String,
    /// Where the kernel's log lines went.
    pub log: PathBuf,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Record {
    /// The mount: `<app>` or `<app>:<instance>`.
    pub name: String,
    pub app: String,
    pub instance: Option<String>,
    pub socket: PathBuf,
    pub pid: u32,
    pub protocol: Protocol,
    /// The cardo commit `cardo-app` was built at.
    pub cardo: String,
    /// The host's own build identity, when supplied.
    #[serde(default)]
    pub build: Option<String>,
    /// The owner's `host_incarnation`; null while starting.
    pub incarnation: Option<u64>,
    pub started_at: String,
    pub dirs: Vec<Dir>,
    pub graphs: Vec<String>,
    #[serde(default)]
    pub graph_locations: std::collections::BTreeMap<String, PathBuf>,
    pub state: State,
    pub failure: Option<RecordFailure>,
    pub start: Start,
}

impl Record {
    /// A starting record with library-owned provenance filled truthfully.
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
            state: State::Starting,
            failure: None,
            start,
        }
    }

    pub fn serving(mut self, incarnation: u64) -> Self {
        self.state = State::Serving;
        self.incarnation = Some(incarnation);
        self.failure = None;
        self
    }

    /// The enclosing process may continue serving while this kernel is down.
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

    pub fn read(path: &Path) -> io::Result<Record> {
        let text = std::fs::read_to_string(path)?;
        serde_json::from_str(&text)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
    }

    /// Live: not failed, the pid runs and the lock beside the socket is held.
    pub fn is_live(&self) -> bool {
        self.state != State::Failed && pid_runs(self.pid) && lock_held(&lock_path(&self.socket))
    }

    pub fn to_json(&self) -> Value {
        serde_json::to_value(self).expect("a record serializes")
    }
}

/// One record in the registry directory, and whether it is live.
#[derive(Clone, Debug)]
pub struct Listed {
    pub path: PathBuf,
    pub record: Record,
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
