//! One journal file: its schema and format check, and the fail-open rule
//! that sets a failed or foreign file aside and opens a fresh one (or memory
//! when no file can be created) (spec §3.5).

use super::Op;
use cardo_agent_contracts::{HostError, JournalDurability, StoreReplacement};
use rusqlite::Connection;
use serde::de::DeserializeOwned;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// `PRAGMA user_version` of both files. Any other version is set aside.
const FORMAT_VERSION: i64 = 1;
/// A lock wait longer than this is a store error.
const LOCK_WAIT: Duration = Duration::from_secs(5);
/// Set-aside broken files kept per journal; older ones are deleted.
pub(super) const BROKEN_KEPT: usize = 3;

// Groups (spec §3.1): 0 in flight, 1 parked, 2 finished. `evict_rank` orders
// what a pass takes from one caller: finished, then DeliveryPending,
// Deferred, OutcomeUncertain; in-flight records have none and are never
// evicted or aged.
const ACTION_SCHEMA: &str = "BEGIN;
CREATE TABLE actions (action_id TEXT PRIMARY KEY, caller TEXT NOT NULL, capability TEXT NOT NULL,
  status TEXT NOT NULL, grp INTEGER NOT NULL, evict_rank INTEGER, bytes INTEGER NOT NULL,
  sequence INTEGER NOT NULL, created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL,
  conversation TEXT, turn TEXT, call TEXT, record_json TEXT NOT NULL, transitions_json TEXT NOT NULL);
CREATE UNIQUE INDEX actions_correlation ON actions(conversation, turn, call) WHERE conversation IS NOT NULL;
CREATE INDEX actions_eviction ON actions(caller, evict_rank, updated_at_ms) WHERE evict_rank IS NOT NULL;
CREATE INDEX actions_rank_age ON actions(evict_rank, updated_at_ms);
CREATE INDEX actions_pending ON actions(sequence) WHERE grp < 2;
CREATE INDEX actions_caller_created ON actions(caller, created_at_ms);
CREATE TABLE callers (caller TEXT NOT NULL, grp INTEGER NOT NULL, count INTEGER NOT NULL,
  bytes INTEGER NOT NULL, PRIMARY KEY(caller, grp)) WITHOUT ROWID;
CREATE TABLE captures (sha256 TEXT NOT NULL, action_id TEXT NOT NULL,
  PRIMARY KEY(sha256, action_id)) WITHOUT ROWID;
CREATE INDEX captures_action ON captures(action_id);
CREATE TABLE meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL) WITHOUT ROWID;
INSERT INTO meta(key, value) VALUES ('sequence', 0);
PRAGMA user_version = 1;
COMMIT;";
const EVENT_SCHEMA: &str = "BEGIN;
CREATE TABLE host_events (sequence INTEGER PRIMARY KEY, event_json TEXT NOT NULL);
PRAGMA user_version = 1;
COMMIT;";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Action,
    Event,
}

impl Kind {
    fn schema(self) -> &'static str {
        match self {
            Kind::Action => ACTION_SCHEMA,
            Kind::Event => EVENT_SCHEMA,
        }
    }
    fn label(self) -> &'static str {
        match self {
            Kind::Action => "action",
            Kind::Event => "host_event",
        }
    }
}

/// One journal file and its connection, or the in-memory stand-in for it.
pub(super) struct Db {
    pub(super) path: PathBuf,
    kind: Kind,
    pub(super) connection: Connection,
    pub(super) durability: JournalDurability,
}

enum Opened {
    Current(Connection),
    OtherFormat(i64),
}

impl Db {
    /// Opens the journal at `path`, setting aside a file that cannot be
    /// opened or is not the current format. Never fails.
    pub(super) fn open(
        path: &Path,
        kind: Kind,
        captures: Option<&Path>,
        replacements: &mut Vec<StoreReplacement>,
    ) -> Self {
        match open_file(path, kind) {
            Ok(Opened::Current(connection)) => Self {
                path: path.to_path_buf(),
                kind,
                connection,
                durability: JournalDurability::File,
            },
            Ok(Opened::OtherFormat(version)) => Self::fresh(
                path,
                kind,
                captures,
                &format!("format_v{version}"),
                &format!("v{version}"),
                replacements,
            ),
            Err(error) => Self::fresh(
                path,
                kind,
                captures,
                &format!("open_failed: {error}"),
                "broken",
                replacements,
            ),
        }
    }

    /// Sets the file aside and opens a fresh one, or memory.
    fn fresh(
        path: &Path,
        kind: Kind,
        captures: Option<&Path>,
        reason: &str,
        label: &str,
        replacements: &mut Vec<StoreReplacement>,
    ) -> Self {
        let at_ms = crate::now_ms();
        let moved = set_aside(path, captures, label, at_ms);
        let connection = match &moved {
            Ok(_) => match open_file(path, kind) {
                Ok(Opened::Current(connection)) => Some(connection),
                _ => None,
            },
            Err(_) => None,
        };
        let db = match connection {
            Some(connection) => Self {
                path: path.to_path_buf(),
                kind,
                connection,
                durability: JournalDurability::File,
            },
            None => Self::memory(path, kind),
        };
        replacements.push(StoreReplacement {
            journal: kind.label().into(),
            reason: reason.into(),
            at_ms,
            set_aside: moved.ok().flatten().map(|path| path.display().to_string()),
            durability: db.durability,
        });
        db
    }

    fn memory(path: &Path, kind: Kind) -> Self {
        let connection = Connection::open_in_memory().expect("an in-memory SQLite database");
        connection
            .execute_batch(kind.schema())
            .expect("the journal schema in memory");
        Self {
            path: path.to_path_buf(),
            kind,
            connection,
            durability: JournalDurability::Memory,
        }
    }

    /// After a store error: set this file aside and carry on with a fresh one.
    pub(super) fn replace(
        &mut self,
        error: &HostError,
        captures: Option<&Path>,
        replacements: &mut Vec<StoreReplacement>,
    ) {
        let reason = format!("{}: {}", error.code, error.message);
        // Close the failed connection before its file moves.
        drop(std::mem::replace(
            &mut self.connection,
            Connection::open_in_memory().expect("an in-memory SQLite database"),
        ));
        if self.durability == JournalDurability::Memory {
            *self = Self::memory(&self.path, self.kind);
            replacements.push(StoreReplacement {
                journal: self.kind.label().into(),
                reason,
                at_ms: crate::now_ms(),
                set_aside: None,
                durability: JournalDurability::Memory,
            });
        } else {
            *self = Self::fresh(
                &self.path,
                self.kind,
                captures,
                &reason,
                "broken",
                replacements,
            );
        }
    }

    pub(super) fn used_bytes(&self) -> Op<u64> {
        let pragma = |name: &str| -> Op<u64> {
            Ok(self
                .connection
                .query_row(&format!("PRAGMA {name}"), [], |row| row.get::<_, i64>(0))?
                as u64)
        };
        Ok(pragma("page_count")?.saturating_sub(pragma("freelist_count")?) * pragma("page_size")?)
    }

    /// The journal mode and synchronous level the connection runs with.
    pub(super) fn storage_pragmas(&self) -> Op<(String, u32)> {
        let c = &self.connection;
        let mode: String = c.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
        let sync: i64 = c.query_row("PRAGMA synchronous", [], |r| r.get(0))?;
        Ok((mode, sync as u32))
    }

    /// The main file's and WAL's sizes on disk; zero in memory.
    pub(super) fn file_sizes(&self) -> (u64, u64) {
        let len = |path: &Path| fs::metadata(path).map(|m| m.len()).unwrap_or(0);
        match self.durability {
            JournalDurability::File => (len(&self.path), len(&with_suffix(&self.path, "-wal"))),
            JournalDurability::Memory => (0, 0),
        }
    }

    /// Decodes the one JSON column `sql` selects, row by row.
    pub(super) fn decode_all<T: DeserializeOwned>(&self, sql: &str) -> Op<Vec<T>> {
        let mut s = self.connection.prepare(sql)?;
        let rows = s.query_map([], |r| r.get::<_, String>(0))?;
        let mut decoded = Vec::new();
        for row in rows {
            decoded.push(serde_json::from_str(&row?)?);
        }
        Ok(decoded)
    }
}

fn open_file(path: &Path, kind: Kind) -> Result<Opened, String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|error| error.to_string())?;
    }
    let connection = Connection::open(path).map_err(|error| error.to_string())?;
    let check = || -> rusqlite::Result<Option<i64>> {
        connection.busy_timeout(LOCK_WAIT)?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.pragma_update(None, "synchronous", "FULL")?;
        let version: i64 = connection.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        if version == FORMAT_VERSION {
            return Ok(None);
        }
        let objects: i64 =
            connection.query_row("SELECT COUNT(*) FROM sqlite_master", [], |row| row.get(0))?;
        if objects > 0 {
            return Ok(Some(version));
        }
        connection.execute_batch(kind.schema())?;
        Ok(None)
    };
    match check().map_err(|error| error.to_string())? {
        None => Ok(Opened::Current(connection)),
        Some(version) => Ok(Opened::OtherFormat(version)),
    }
}

/// Moves `path` (with its WAL and shared-memory files) to
/// `<stem>.<label>-<ms>.sqlite3` beside it, and the captures directory with
/// it. Keeps the newest three broken files. `Ok(None)`: there was no file.
fn set_aside(
    path: &Path,
    captures: Option<&Path>,
    label: &str,
    at_ms: u64,
) -> io::Result<Option<PathBuf>> {
    let dir = path.parent().unwrap_or(Path::new("."));
    let stem = file_stem(path);
    let target = dir.join(format!("{stem}.{label}-{at_ms}.sqlite3"));
    let mut moved = false;
    for suffix in ["", "-wal", "-shm"] {
        match fs::rename(with_suffix(path, suffix), with_suffix(&target, suffix)) {
            Ok(()) => moved |= suffix.is_empty(),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    if let Some(captures) = captures
        && captures.is_dir()
    {
        // The fresh journal references none of them; they belong to the
        // set-aside file.
        let _ = fs::rename(captures, dir.join(format!("captures.{label}-{at_ms}")));
        let _ = fs::create_dir_all(captures);
    }
    if label == "broken" {
        prune_broken(dir, &stem);
    }
    Ok(moved.then_some(target))
}

fn prune_broken(dir: &Path, stem: &str) {
    let prefix = format!("{stem}.broken-");
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut stamps: Vec<u64> = entries
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            name.strip_prefix(&prefix)?
                .strip_suffix(".sqlite3")?
                .parse()
                .ok()
        })
        .collect();
    stamps.sort_unstable_by(|a, b| b.cmp(a));
    for stamp in stamps.into_iter().skip(BROKEN_KEPT) {
        let old = dir.join(format!("{prefix}{stamp}.sqlite3"));
        for suffix in ["", "-wal", "-shm"] {
            let _ = fs::remove_file(with_suffix(&old, suffix));
        }
        let _ = fs::remove_dir_all(dir.join(format!("captures.broken-{stamp}")));
    }
}

fn file_stem(path: &Path) -> String {
    path.file_stem()
        .map(|stem| stem.to_string_lossy().into_owned())
        .unwrap_or_default()
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    PathBuf::from(format!("{}{suffix}", path.display()))
}
