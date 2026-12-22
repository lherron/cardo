//! The safe read-only open of a SQLite file another process owns
//! (docs/cardo-projections-v1.md §6). cardo never takes a write lock on, and
//! never creates, a store it doesn't own. Any process that reads a store it
//! doesn't own uses this open or follows its rules
//! (docs/cardo-projections-v1.md §7).
//!
//! - The file is named relative to the product's declared state root. cardo
//!   never searches for it or guesses its name.
//! - A missing or zero-length file is refused before the open, and the open's
//!   flags can't create one either.
//! - [`ReadOnlyStore::read`] runs one deferred read transaction. SQLite
//!   execution is bounded by `max_read`, and every overrun is reported and
//!   counted. Rust code that holds the transaction between statements can't be
//!   preempted, so callers copy rows out inside the closure and process them
//!   afterwards.

use crate::redproof::broken;
use rusqlite::{Connection, OpenFlags, Transaction, TransactionBehavior};
use std::fmt;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, Instant};

/// How often, in SQLite VM instructions, the progress handler checks the
/// deadline.
const PROGRESS_OPS: i32 = 1000;

/// Which state roots an open accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Isolation {
    /// Any state root.
    Production,
    /// Refuse any state root that isn't under the process's temp directory or
    /// one of [`OpenOptions::fixture_dirs`]. Every fixture uses this, so a test
    /// pointed at a live state root fails before it opens anything.
    Test,
}

/// How [`open_readonly`] opens a store and bounds its reads. The default is
/// production isolation, a 250 ms `max_read` and a 50 ms `busy_timeout`.
#[derive(Debug, Clone)]
pub struct OpenOptions {
    /// Which state roots are accepted.
    pub isolation: Isolation,
    /// The bound on SQLite execution in one [`ReadOnlyStore::read`].
    pub max_read: Duration,
    /// Short: a read-only reader in WAL mode doesn't wait on writers.
    pub busy_timeout: Duration,
    /// Roots allowed under [`Isolation::Test`] besides the temp directory.
    pub fixture_dirs: Vec<PathBuf>,
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self {
            isolation: Isolation::Production,
            max_read: Duration::from_millis(250),
            busy_timeout: Duration::from_millis(50),
            fixture_dirs: Vec::new(),
        }
    }
}

impl OpenOptions {
    /// The defaults under [`Isolation::Test`].
    pub fn test() -> Self {
        Self {
            isolation: Isolation::Test,
            ..Self::default()
        }
    }
}

/// Reads and overruns since the open.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReadStatus {
    /// Reads run, including those that failed or overran.
    pub reads: u64,
    /// Reads that ran past `max_read`.
    pub overruns: u64,
}

/// Why an open or a read of another process's store refused or failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum ForeignError {
    /// `relative` is absolute, has a `..` component, is empty, or isn't UTF-8,
    /// or the state root's path isn't UTF-8.
    PathInvalid {
        /// The path as it was given.
        relative: PathBuf,
    },
    /// No regular file is at the path.
    StoreMissing {
        /// The path that was looked up.
        path: PathBuf,
    },
    /// A zero-length file: a placeholder that no process has written a
    /// database into.
    StoreEmpty {
        /// The path of the empty file.
        path: PathBuf,
    },
    /// Under [`Isolation::Test`], a state root outside the temp directory and
    /// every fixture directory.
    LiveRootRefused {
        /// The refused state root, as it was given.
        state_root: PathBuf,
    },
    /// The read ran past `max_read`, whether or not the closure returned a
    /// value.
    ReadOverrun {
        /// How long the read took, the closure's own time included.
        elapsed: Duration,
        /// The bound it ran past.
        max_read: Duration,
    },
    /// Any other SQLite error.
    Sqlite(rusqlite::Error),
}

impl ForeignError {
    /// The stable code for this error, such as `store_missing`.
    pub fn code(&self) -> &'static str {
        match self {
            Self::PathInvalid { .. } => "foreign_path_invalid",
            Self::StoreMissing { .. } => "store_missing",
            Self::StoreEmpty { .. } => "store_empty",
            Self::LiveRootRefused { .. } => "live_root_refused",
            Self::ReadOverrun { .. } => "read_overrun",
            Self::Sqlite(_) => "sqlite",
        }
    }
}

impl fmt::Display for ForeignError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PathInvalid { relative } => write!(
                f,
                "{} must be a relative path under the state root, with no `..`",
                relative.display()
            ),
            Self::StoreMissing { path } => write!(f, "no store at {}", path.display()),
            Self::StoreEmpty { path } => write!(f, "{} is a zero-length file", path.display()),
            Self::LiveRootRefused { state_root } => write!(
                f,
                "test isolation refuses {}: it is not under the temp directory or a fixture directory",
                state_root.display()
            ),
            Self::ReadOverrun { elapsed, max_read } => {
                write!(f, "the read took {elapsed:?}; max_read is {max_read:?}")
            }
            Self::Sqlite(source) => write!(f, "{source}"),
        }
    }
}

impl std::error::Error for ForeignError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Sqlite(source) => Some(source),
            _ => None,
        }
    }
}

impl From<rusqlite::Error> for ForeignError {
    fn from(source: rusqlite::Error) -> Self {
        Self::Sqlite(source)
    }
}

/// A foreign store opened read-only by [`open_readonly`].
pub struct ReadOnlyStore {
    conn: Connection,
    max_read: Duration,
    status: ReadStatus,
}

/// Opens `state_root/relative` read-only. Every refusal happens before SQLite
/// sees a name.
pub fn open_readonly(
    state_root: &Path,
    relative: &Path,
    opts: OpenOptions,
) -> Result<ReadOnlyStore, ForeignError> {
    if opts.isolation == Isolation::Test {
        refuse_live_root(state_root, &opts.fixture_dirs)?;
    }
    let path = locate(state_root, relative)?;
    let conn = if broken("creating_open") {
        // redproof creating_open: no pre-check, default flags (READ_WRITE |
        // CREATE), and a bare name SQLite takes as a literal filename.
        Connection::open(format!("{}?mode=ro", path.display()))?
    } else {
        match std::fs::metadata(&path) {
            Err(_) => return Err(ForeignError::StoreMissing { path }),
            Ok(meta) if !meta.is_file() => return Err(ForeignError::StoreMissing { path }),
            Ok(meta) if meta.len() == 0 => return Err(ForeignError::StoreEmpty { path }),
            Ok(_) => {}
        }
        Connection::open_with_flags(
            uri(&path),
            OpenFlags::SQLITE_OPEN_READ_ONLY
                | OpenFlags::SQLITE_OPEN_URI
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?
    };
    conn.busy_timeout(opts.busy_timeout)?;
    Ok(ReadOnlyStore {
        conn,
        max_read: opts.max_read,
        status: ReadStatus::default(),
    })
}

impl ReadOnlyStore {
    /// Runs `f` in one deferred read transaction and ends it when `f` returns.
    /// `T` is owned: copy rows out here and work on them afterwards. A read
    /// past `max_read` answers [`ForeignError::ReadOverrun`] even if `f`
    /// returned a value.
    pub fn read<T>(
        &mut self,
        f: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, ForeignError> {
        let max_read = self.max_read;
        let started = Instant::now();
        let deadline = started + max_read;
        self.conn
            .progress_handler(PROGRESS_OPS, Some(move || Instant::now() >= deadline))?;
        let result = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .and_then(|tx| {
                let value = f(&tx)?;
                tx.finish()?;
                Ok(value)
            });
        let elapsed = started.elapsed();
        self.conn.progress_handler(0, None::<fn() -> bool>)?;
        self.status.reads += 1;
        if elapsed > max_read {
            self.status.overruns += 1;
            return Err(ForeignError::ReadOverrun { elapsed, max_read });
        }
        Ok(result?)
    }

    /// The reads and overruns counted so far.
    pub fn status(&self) -> ReadStatus {
        self.status
    }
}

fn refuse_live_root(state_root: &Path, fixture_dirs: &[PathBuf]) -> Result<(), ForeignError> {
    // Canonical forms, so macOS's /var -> /private/var and symlinked roots
    // compare as the same place.
    let canonical = |dir: &Path| std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
    let root = canonical(state_root);
    let allowed = std::iter::once(std::env::temp_dir())
        .chain(fixture_dirs.iter().cloned())
        .any(|dir| root.starts_with(canonical(&dir)));
    if allowed {
        Ok(())
    } else {
        Err(ForeignError::LiveRootRefused {
            state_root: state_root.to_path_buf(),
        })
    }
}

fn locate(state_root: &Path, relative: &Path) -> Result<PathBuf, ForeignError> {
    let invalid = || ForeignError::PathInvalid {
        relative: relative.to_path_buf(),
    };
    let mut normal = false;
    for component in relative.components() {
        match component {
            Component::Normal(_) => normal = true,
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(invalid());
            }
        }
    }
    if !normal || relative.to_str().is_none() {
        return Err(invalid());
    }
    let root = std::path::absolute(state_root).map_err(|_| invalid())?;
    if root.to_str().is_none() {
        return Err(invalid());
    }
    Ok(root.join(relative))
}

/// `file:<percent-encoded absolute path>?mode=ro`. Everything outside the
/// unreserved set and `/` is encoded, so a `?`, `#` or `%` in the path stays
/// part of the filename.
fn uri(path: &Path) -> String {
    let mut name = String::from("file:");
    for byte in path.as_os_str().as_encoded_bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' | b'/' => {
                name.push(*byte as char)
            }
            _ => name.push_str(&format!("%{byte:02X}")),
        }
    }
    name.push_str("?mode=ro");
    name
}
