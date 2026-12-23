//! The kernel log: JSON lines `{ts, level, component, event, data}` at
//! `<root>/logs/<app>/kernel.log` (or `<instance>.log`), or in the folder
//! `--logs` names. The runtime's own
//! lines (`rpc.request`, slow runs) are routed to the same file.

use serde_json::{Value, json};
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// A handle on one kernel's log file. Clones share the file.
#[derive(Clone)]
pub struct Logger {
    component: String,
    file: Arc<Mutex<Option<File>>>,
    path: PathBuf,
}

impl Logger {
    /// Appends to `path`, creating its directory.
    pub fn open(path: &Path, component: &str) -> io::Result<Logger> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Logger {
            component: component.into(),
            file: Arc::new(Mutex::new(Some(file))),
            path: path.to_path_buf(),
        })
    }

    /// A logger that writes nowhere, for setup that fails before the log opens.
    pub fn discard(component: &str) -> Logger {
        Logger {
            component: component.into(),
            file: Arc::new(Mutex::new(None)),
            path: PathBuf::new(),
        }
    }

    /// The log file's path; empty for a discarding logger.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// This logger with another component name, on the same file.
    pub fn component(&self, component: &str) -> Logger {
        Logger {
            component: component.into(),
            ..self.clone()
        }
    }

    /// Writes a line at level `info`.
    pub fn info(&self, event: &str, data: Value) {
        self.line("info", event, data);
    }

    /// Writes a line at level `warn`.
    pub fn warn(&self, event: &str, data: Value) {
        self.line("warn", event, data);
    }

    /// Writes a line at level `error`.
    pub fn error(&self, event: &str, data: Value) {
        self.line("error", event, data);
    }

    /// Writes one line with the time and this logger's component. A write that
    /// fails is dropped.
    pub fn line(&self, level: &str, event: &str, data: Value) {
        self.raw(
            json!({"ts": now(), "level": level, "component": self.component,
            "event": event, "data": data}),
        );
    }

    /// One line as given: the runtime's lines already carry the shape.
    pub fn raw(&self, line: Value) {
        if let Some(file) = self
            .file
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .as_mut()
        {
            let _ = writeln!(file, "{line}");
        }
    }

    /// Routes the runtime's structured lines into this file. Process-wide:
    /// the last app to start in a process owns the sink.
    pub(crate) fn route_runtime(&self) {
        let logger = self.clone();
        cardo_runtime::perf::configure_slow_runs(
            Duration::from_millis(250),
            Duration::from_millis(100),
            Some(Arc::new(move |line| logger.raw(line))),
        );
    }
}

/// Now, as RFC 3339 UTC with milliseconds.
pub fn now() -> String {
    rfc3339(SystemTime::now())
}

/// `at` as RFC 3339 UTC with milliseconds.
pub fn rfc3339(at: SystemTime) -> String {
    let since = at.duration_since(UNIX_EPOCH).unwrap_or_default();
    let seconds = since.as_secs() as i64;
    let (days, rem) = (seconds.div_euclid(86_400), seconds.rem_euclid(86_400));
    // Civil date from days since the epoch (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60,
        since.subsec_millis()
    )
}
