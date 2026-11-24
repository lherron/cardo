//! The action journal and the host-event journal beside it (cardo-agent v1
//! §3.2, §3.5).
//!
//! Both fail open. Nothing is refused for space: past 90% of the cap an
//! eviction pass removes the largest holder's oldest evictable records. Any
//! error from a file sets that file aside and opens a fresh one (or, when no
//! file can be created, an in-memory database with the same schema); the call
//! that hit the error returns it and every later call proceeds. A file that
//! cannot be opened or is not this format is set aside the same way at start.
//! There is no VACUUM and no scan of every record on the write path.

use cardo_agent_contracts::{
    ACTION_JOURNAL_LIMIT, ACTION_RETENTION_MS, ActionId, ActionRecord, ActionStatus, ActionStore,
    ActionTransition, CAPTURE_LIMIT, CAPTURE_TOTAL_LIMIT, CORRELATION_PART_LIMIT,
    CallerJournalStats, CaptureId, Correlation, Decision, EVICTION_PASS_BYTES, EvictionCounts,
    GroupUsage, HOST_EVENT_RING, HostError, HostEvent, HostResult, INLINE_PAYLOAD_LIMIT,
    JournalDurability, JournalStats, MEMORY_JOURNAL_LIMIT, PARKED_IDLE_MS, PayloadFact,
    Reconciliation, Refusal, StoreReplacement,
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;
use uuid::Uuid;

/// `PRAGMA user_version` of both files. Any other version is set aside.
const FORMAT_VERSION: i64 = 1;
/// A lock wait longer than this is a store error.
const LOCK_WAIT: Duration = Duration::from_secs(5);
/// Set-aside broken files kept per journal; older ones are deleted.
const BROKEN_KEPT: usize = 3;
/// Aged records removed per new action, so no append pays for a backlog.
const AGE_BATCH: i64 = 256;
/// Candidate rows read per query during an eviction pass.
const EVICTION_BATCH: i64 = 64;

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
enum Kind {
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
struct Db {
    path: PathBuf,
    kind: Kind,
    connection: Connection,
    durability: JournalDurability,
}

enum Opened {
    Current(Connection),
    OtherFormat(i64),
}

impl Db {
    /// Opens the journal at `path`, setting aside a file that cannot be
    /// opened or is not the current format. Never fails.
    fn open(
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
    fn replace(
        &mut self,
        reason: &str,
        captures: Option<&Path>,
        replacements: &mut Vec<StoreReplacement>,
    ) {
        // Close the failed connection before its file moves.
        drop(std::mem::replace(
            &mut self.connection,
            Connection::open_in_memory().expect("an in-memory SQLite database"),
        ));
        if self.durability == JournalDurability::Memory {
            *self = Self::memory(&self.path, self.kind);
            replacements.push(StoreReplacement {
                journal: self.kind.label().into(),
                reason: reason.into(),
                at_ms: crate::now_ms(),
                set_aside: None,
                durability: JournalDurability::Memory,
            });
        } else {
            *self = Self::fresh(
                &self.path,
                self.kind,
                captures,
                reason,
                "broken",
                replacements,
            );
        }
    }

    fn used_bytes(&self) -> Op<u64> {
        let pragma = |name: &str| -> Op<u64> {
            Ok(self
                .connection
                .query_row(&format!("PRAGMA {name}"), [], |row| row.get::<_, i64>(0))?
                as u64)
        };
        Ok(pragma("page_count")?.saturating_sub(pragma("freelist_count")?) * pragma("page_size")?)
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

/// A store error (the file failed) or a refusal of the request itself.
enum Fault {
    Refusal(HostError),
    Store(HostError),
}

type Op<T> = Result<T, Fault>;

impl From<rusqlite::Error> for Fault {
    fn from(error: rusqlite::Error) -> Self {
        Fault::Store(HostError::new("journal_sqlite", error.to_string()))
    }
}

impl From<serde_json::Error> for Fault {
    fn from(error: serde_json::Error) -> Self {
        Fault::Store(HostError::new("journal_json", error.to_string()))
    }
}

fn refusal(code: &str, message: impl Into<String>) -> Fault {
    Fault::Refusal(HostError::new(code, message))
}

/// A record leaving the journal.
struct Victim {
    action_id: String,
    caller: String,
    grp: i64,
    status: String,
    bytes: i64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Reason {
    Age,
    Pressure,
}

struct Inner {
    run_root: PathBuf,
    captures: PathBuf,
    actions: Db,
    events: Db,
    replacements: Vec<StoreReplacement>,
    evictions: EvictionCounts,
    /// Per caller: records evicted under pressure, and when last.
    pressure: BTreeMap<String, (u64, u64)>,
    /// Per caller: new actions per minute over the last hour, counted at
    /// their first append, so records evicted since still count.
    recent: HashMap<String, VecDeque<(u64, u64)>>,
    recovery_failures: u64,
    event_writes_dropped: u64,
    /// The cap, pass size and ring length: the contract constants, smaller
    /// only in this crate's tests.
    file_cap: u64,
    pass_bytes: u64,
    event_ring: u64,
}

/// One workspace's journal: one connection to each file, shared by every
/// route (`WorkspaceControl`).
pub struct SqliteActionStore {
    inner: RefCell<Inner>,
}

impl SqliteActionStore {
    /// Opens `run_root/host/`. Never fails: a file that cannot be opened or
    /// is not the current format is set aside, and memory stands in when no
    /// file can be created.
    pub fn open(run_root: impl AsRef<Path>) -> Self {
        let run_root = run_root.as_ref().to_path_buf();
        let host = run_root.join("host");
        let captures = host.join("captures");
        let _ = fs::create_dir_all(&captures);
        let mut replacements = Vec::new();
        let actions = Db::open(
            &host.join("action-journal.sqlite3"),
            Kind::Action,
            Some(&captures),
            &mut replacements,
        );
        let events = Db::open(
            &host.join("host-event-journal.sqlite3"),
            Kind::Event,
            None,
            &mut replacements,
        );
        Self {
            inner: RefCell::new(Inner {
                run_root,
                captures,
                actions,
                events,
                replacements,
                evictions: EvictionCounts::default(),
                pressure: BTreeMap::new(),
                recent: HashMap::new(),
                recovery_failures: 0,
                event_writes_dropped: 0,
                file_cap: ACTION_JOURNAL_LIMIT,
                pass_bytes: EVICTION_PASS_BYTES,
                event_ring: HOST_EVENT_RING,
            }),
        }
    }
    pub fn run_root(&self) -> PathBuf {
        self.inner.borrow().run_root.clone()
    }
    /// Where the action journal file lives (also while it is in memory).
    pub fn path(&self) -> PathBuf {
        self.inner.borrow().actions.path.clone()
    }
    pub fn event_path(&self) -> PathBuf {
        self.inner.borrow().events.path.clone()
    }
    pub fn pragmas(&self) -> HostResult<(String, u32)> {
        let mut inner = self.inner.borrow_mut();
        let result = (|| -> Op<(String, u32)> {
            let c = &inner.actions.connection;
            let mode: String = c.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
            let sync: i64 = c.query_row("PRAGMA synchronous", [], |r| r.get(0))?;
            Ok((mode, sync as u32))
        })();
        inner.guard(result)
    }
    pub fn capture_bytes(&self) -> HostResult<u64> {
        capture_bytes(&self.inner.borrow().captures).map_err(io_error)
    }
    /// The live action a caller correlation was recorded for. A correlation
    /// whose record retired is unknown here: re-presenting it is a new
    /// proposal (spec §3.2).
    pub fn lookup_correlation(&self, correlation: &Correlation) -> HostResult<Option<ActionId>> {
        let mut inner = self.inner.borrow_mut();
        let result = inner.lookup_correlation(correlation);
        inner.guard(result)
    }
    /// The provider's original output bytes for an `OutcomeKnown` record,
    /// which the journal persisted sanitized: inline values are already
    /// whole, captured ones are read back from their content-addressed
    /// capture. `None` means the bytes were omitted over the capture limit,
    /// and only a storage marker remains; a marker is never provider output.
    /// A missing or corrupt capture is an error, which recovery projects as
    /// omitted.
    pub fn rehydrate_provider_output(&self, record: &ActionRecord) -> HostResult<Option<Value>> {
        let Some(outcome) = record.provider_outcome.as_ref() else {
            return Ok(None);
        };
        let fact = record
            .payload_facts
            .iter()
            .find(|fact| fact.field == "provider_output");
        match fact.map(|fact| (fact.disposition.as_str(), fact.capture_id.as_ref())) {
            None | Some(("inline", _)) => Ok(Some(outcome.value.clone())),
            Some(("captured", Some(capture))) => {
                let name = capture.as_str().trim_start_matches("capture:");
                let bytes = fs::read(self.inner.borrow().captures.join(format!("{name}.json")))
                    .map_err(io_error)?;
                if format!("{:x}", Sha256::digest(&bytes)) != name {
                    return Err(HostError::new(
                        "capture_corrupt",
                        "a captured provider output does not match its content address",
                    ));
                }
                serde_json::from_slice(&bytes)
                    .map(Some)
                    .map_err(|error| HostError::new("capture_corrupt", error.to_string()))
            }
            _ => Ok(None),
        }
    }
    /// The record's own transition log, oldest first; empty for an unknown
    /// action.
    pub fn history(&self, id: &ActionId) -> HostResult<Vec<ActionTransition>> {
        let mut inner = self.inner.borrow_mut();
        let result = inner.history(id);
        inner.guard(result)
    }
    /// Appends one durable host event to the ring. Never fails: an event
    /// that cannot be written is counted in `event_writes_dropped`.
    pub fn append_host_event(&mut self, event: &HostEvent) -> HostResult<()> {
        self.inner.get_mut().append_event(event);
        Ok(())
    }
    pub fn replay_host_events(&self) -> HostResult<Vec<HostEvent>> {
        let mut inner = self.inner.borrow_mut();
        let result = (|| -> Op<Vec<HostEvent>> {
            let mut s = inner
                .events
                .connection
                .prepare("SELECT event_json FROM host_events ORDER BY sequence")?;
            let rows = s.query_map([], |r| r.get::<_, String>(0))?;
            let mut events = Vec::new();
            for row in rows {
                events.push(serde_json::from_str(&row?)?);
            }
            Ok(events)
        })();
        match result {
            Ok(events) => Ok(events),
            Err(Fault::Store(error)) | Err(Fault::Refusal(error)) => {
                inner.replace_events(&error);
                Err(error)
            }
        }
    }
    /// The next host-event sequence: one past the newest stored event.
    pub(crate) fn next_event_sequence(&self) -> u64 {
        let mut inner = self.inner.borrow_mut();
        let stored = inner.events.connection.query_row(
            "SELECT COALESCE(MAX(sequence), 0) FROM host_events",
            [],
            |r| r.get::<_, i64>(0),
        );
        match stored {
            Ok(max) => max as u64 + 1,
            Err(error) => {
                inner.replace_events(&sql_error(error));
                1
            }
        }
    }
    /// Small caps for this crate's tests, so pressure takes a few records.
    #[cfg(test)]
    pub(crate) fn shrink_for_test(&mut self, cap: u64, pass: u64, ring: u64) {
        let inner = self.inner.get_mut();
        inner.file_cap = cap;
        inner.pass_bytes = pass;
        inner.event_ring = ring;
    }
    /// Breaks the open action journal so its next write is a store error.
    #[cfg(test)]
    pub(crate) fn break_for_test(&mut self) {
        self.inner
            .get_mut()
            .actions
            .connection
            .execute_batch("DROP TABLE meta")
            .unwrap();
    }
    /// A record recovery could not settle; it stays where it was.
    pub(crate) fn note_recovery_failure(&mut self) {
        self.inner.get_mut().recovery_failures += 1;
    }
    /// What the journal holds and has done since start (spec §3.6).
    pub fn stats(&self) -> JournalStats {
        let mut inner = self.inner.borrow_mut();
        let result = inner.stats();
        match result {
            Ok(stats) => stats,
            Err(Fault::Store(error)) | Err(Fault::Refusal(error)) => {
                inner.replace_actions(&error);
                inner.stats().unwrap_or_else(|_| inner.empty_stats())
            }
        }
    }
}

impl Inner {
    /// A store error replaces the action journal's file; the error is still
    /// this call's answer.
    fn guard<T>(&mut self, result: Op<T>) -> HostResult<T> {
        match result {
            Ok(value) => Ok(value),
            Err(Fault::Refusal(error)) => Err(error),
            Err(Fault::Store(error)) => {
                self.replace_actions(&error);
                Err(error)
            }
        }
    }

    fn replace_actions(&mut self, error: &HostError) {
        let reason = format!("{}: {}", error.code, error.message);
        self.actions
            .replace(&reason, Some(&self.captures), &mut self.replacements);
    }

    fn replace_events(&mut self, error: &HostError) {
        let reason = format!("{}: {}", error.code, error.message);
        self.events.replace(&reason, None, &mut self.replacements);
    }

    fn cap(&self) -> u64 {
        match self.actions.durability {
            JournalDurability::File => self.file_cap,
            JournalDurability::Memory => MEMORY_JOURNAL_LIMIT.min(self.file_cap),
        }
    }

    fn append_event(&mut self, event: &HostEvent) {
        let result = (|| -> Op<()> {
            let encoded = serde_json::to_string(event)?;
            if encoded.len() as u64 > INLINE_PAYLOAD_LIMIT {
                return Err(refusal(
                    "event_inline_limit",
                    "host event exceeds the 64 KiB encoded inline limit",
                ));
            }
            let sequence = event_sequence(event) as i64;
            let tx = self.events.connection.transaction()?;
            tx.execute(
                "INSERT OR REPLACE INTO host_events(sequence, event_json) VALUES (?1, ?2)",
                params![sequence, encoded],
            )?;
            tx.execute(
                "DELETE FROM host_events WHERE sequence <= ?1",
                [sequence - self.event_ring as i64],
            )?;
            tx.commit()?;
            Ok(())
        })();
        match result {
            Ok(()) => {}
            Err(Fault::Refusal(_)) => self.event_writes_dropped += 1,
            Err(Fault::Store(error)) => {
                self.event_writes_dropped += 1;
                self.replace_events(&error);
            }
        }
    }

    fn inspect(&self, id: &ActionId) -> Op<Option<ActionRecord>> {
        let encoded: Option<String> = self
            .actions
            .connection
            .query_row(
                "SELECT record_json FROM actions WHERE action_id = ?1",
                [id.as_str()],
                |r| r.get(0),
            )
            .optional()?;
        Ok(encoded.map(|v| serde_json::from_str(&v)).transpose()?)
    }

    fn list_pending(&self) -> Op<Vec<ActionRecord>> {
        let mut s = self
            .actions
            .connection
            .prepare("SELECT record_json FROM actions WHERE grp < 2 ORDER BY sequence")?;
        let rows = s.query_map([], |r| r.get::<_, String>(0))?;
        let mut records = Vec::new();
        for row in rows {
            records.push(serde_json::from_str(&row?)?);
        }
        Ok(records)
    }

    fn lookup_correlation(&self, correlation: &Correlation) -> Op<Option<ActionId>> {
        let id: Option<String> = self
            .actions
            .connection
            .query_row(
                "SELECT action_id FROM actions WHERE conversation = ?1 AND turn = ?2 AND call = ?3",
                params![
                    correlation.conversation,
                    correlation.turn.as_deref().unwrap_or(""),
                    correlation.call
                ],
                |row| row.get(0),
            )
            .optional()?;
        id.map(|id| {
            ActionId::parse(id).map_err(|error| {
                Fault::Store(HostError::new("journal_identity", error.to_string()))
            })
        })
        .transpose()
    }

    fn history(&self, id: &ActionId) -> Op<Vec<ActionTransition>> {
        let encoded: Option<String> = self
            .actions
            .connection
            .query_row(
                "SELECT transitions_json FROM actions WHERE action_id = ?1",
                [id.as_str()],
                |r| r.get(0),
            )
            .optional()?;
        Ok(encoded
            .map(|v| serde_json::from_str(&v))
            .transpose()?
            .unwrap_or_default())
    }

    fn append(&mut self, mut r: ActionRecord) -> Op<ActionRecord> {
        let now = crate::now_ms();
        let old = self.inspect(&r.action_id)?;
        match old {
            None => {
                if r.status != ActionStatus::Proposed || r.record_version != 1 {
                    return Err(refusal(
                        "invalid_transition",
                        format!(
                            "{} is not in the journal; a new action must start at Proposed version 1",
                            r.action_id.as_str()
                        ),
                    ));
                }
                if let Some(correlation) = r.correlation.as_ref() {
                    let parts = [
                        correlation.conversation.as_str(),
                        correlation.turn.as_deref().unwrap_or(""),
                        correlation.call.as_str(),
                    ];
                    if parts.iter().any(|part| part.len() > CORRELATION_PART_LIMIT) {
                        return Err(refusal(
                            "invalid_input",
                            "a correlation's conversation, turn and call are each at most 1 KiB",
                        ));
                    }
                }
                self.age(now)?;
                self.evict_under_pressure(now)?;
            }
            Some(ref o)
                if r.record_version != o.record_version + 1
                    || !valid_transition(o.status, r.status) =>
            {
                return Err(refusal(
                    "invalid_transition",
                    format!(
                        "invalid {:?} v{} -> {:?} v{}",
                        o.status, o.record_version, r.status, r.record_version
                    ),
                ));
            }
            Some(_) => {}
        }
        let mut durable = r.clone();
        let captured = sanitize_action(&self.captures, &mut durable);
        let tx = self.actions.connection.transaction()?;
        let sequence: i64 = tx.query_row(
            "UPDATE meta SET value = value + 1 WHERE key = 'sequence' RETURNING value",
            [],
            |row| row.get(0),
        )?;
        r.sequence = sequence as u64;
        durable.sequence = r.sequence;
        if r.status == ActionStatus::OutcomeKnown {
            r.outcome_sequence = Some(r.sequence);
            durable.outcome_sequence = r.outcome_sequence;
        }
        let previous: Option<(String, i64, i64, String)> = tx
            .query_row(
                "SELECT caller, grp, bytes, transitions_json FROM actions WHERE action_id = ?1",
                [r.action_id.as_str()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?;
        let mut transitions: Vec<ActionTransition> = match previous.as_ref() {
            Some((_, _, _, log)) => serde_json::from_str(log)?,
            None => Vec::new(),
        };
        transitions.push(ActionTransition {
            record_version: r.record_version,
            status: r.status,
            sequence: r.sequence,
            at_ms: r.updated_at_ms,
        });
        let record_json = serde_json::to_string(&durable)?;
        let transitions_json = serde_json::to_string(&transitions)?;
        let caller = r.original_proposal.caller.caller_id.as_str().to_owned();
        let capability = format!(
            "{}@{}",
            r.original_proposal.capability.name, r.original_proposal.capability.version
        );
        let correlation = r.correlation.as_ref().map(|c| {
            (
                c.conversation.as_str(),
                c.turn.as_deref().unwrap_or(""),
                c.call.as_str(),
            )
        });
        let bytes = (record_json.len()
            + transitions_json.len()
            + caller.len()
            + capability.len()
            + correlation.map_or(0, |(a, b, c)| a.len() + b.len() + c.len())
            + 64) as i64;
        let grp = group(r.status);
        let rank = evict_rank(r.status);
        match previous.as_ref() {
            None => {
                tx.execute(
                    "INSERT INTO actions(action_id, caller, capability, status, grp, evict_rank, bytes,
                       sequence, created_at_ms, updated_at_ms, conversation, turn, call, record_json,
                       transitions_json)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
                    params![
                        r.action_id.as_str(),
                        caller,
                        capability,
                        status_name(r.status),
                        grp,
                        rank,
                        bytes,
                        sequence,
                        r.created_at_ms as i64,
                        r.updated_at_ms as i64,
                        correlation.map(|c| c.0),
                        correlation.map(|c| c.1),
                        correlation.map(|c| c.2),
                        record_json,
                        transitions_json
                    ],
                )
                .map_err(|error| match error {
                    // Same transaction as the Proposed record: a correlation
                    // never names an action the journal does not hold, and
                    // a second live proposal under one correlation cannot
                    // commit.
                    rusqlite::Error::SqliteFailure(failure, _)
                        if failure.code == rusqlite::ErrorCode::ConstraintViolation =>
                    {
                        refusal(
                            "correlation_conflict",
                            "another live action already holds this correlation",
                        )
                    }
                    other => Fault::from(other),
                })?;
            }
            Some((old_caller, old_grp, old_bytes, _)) => {
                tx.execute(
                    "UPDATE actions SET status = ?2, grp = ?3, evict_rank = ?4, bytes = ?5,
                       sequence = ?6, updated_at_ms = ?7, record_json = ?8, transitions_json = ?9
                     WHERE action_id = ?1",
                    params![
                        r.action_id.as_str(),
                        status_name(r.status),
                        grp,
                        rank,
                        bytes,
                        sequence,
                        r.updated_at_ms as i64,
                        record_json,
                        transitions_json
                    ],
                )?;
                adjust_caller(&tx, old_caller, *old_grp, -1, -old_bytes)?;
            }
        }
        adjust_caller(&tx, &caller, grp, 1, bytes)?;
        let before = capture_refs(&tx, r.action_id.as_str())?;
        tx.execute(
            "DELETE FROM captures WHERE action_id = ?1",
            [r.action_id.as_str()],
        )?;
        for sha in &captured {
            tx.execute(
                "INSERT OR IGNORE INTO captures(sha256, action_id) VALUES (?1, ?2)",
                params![sha, r.action_id.as_str()],
            )?;
        }
        tx.commit()?;
        if previous.is_none() {
            self.note_new_action(&caller, now);
        }
        self.collect_captures(before.difference(&captured));
        Ok(r)
    }

    /// Retires finished and `DeliveryPending` records a week after their
    /// last change, a bounded batch per new action.
    fn age(&mut self, now: u64) -> Op<()> {
        let cutoff = now.saturating_sub(ACTION_RETENTION_MS) as i64;
        let victims = {
            let mut s = self.actions.connection.prepare_cached(
                "SELECT action_id, caller, grp, status, bytes FROM actions
                 WHERE evict_rank IN (0, 1) AND updated_at_ms <= ?1
                 ORDER BY updated_at_ms LIMIT ?2",
            )?;
            s.query_map(params![cutoff, AGE_BATCH], victim)?
                .collect::<Result<Vec<_>, _>>()?
        };
        if victims.is_empty() {
            return Ok(());
        }
        let tx = self.actions.connection.transaction()?;
        let mut orphans = BTreeSet::new();
        for v in &victims {
            remove(&tx, v, &mut orphans)?;
        }
        tx.commit()?;
        self.count(&victims, Reason::Age, now);
        self.collect_captures(orphans.iter());
        Ok(())
    }

    /// Spec §3.1: past 90% of the cap, free up to 16 MiB in one
    /// transaction, always from the caller holding the most bytes, oldest
    /// first: its finished records, then `DeliveryPending`, `Deferred` and
    /// `OutcomeUncertain`. A parked record goes only after an hour
    /// unchanged; in-flight records never go.
    fn evict_under_pressure(&mut self, now: u64) -> Op<()> {
        let cap = self.cap();
        if self.actions.used_bytes()?.saturating_mul(10) <= cap.saturating_mul(9) {
            return Ok(());
        }
        let idle = now.saturating_sub(PARKED_IDLE_MS) as i64;
        let tx = self.actions.connection.transaction()?;
        let mut held: HashMap<String, i64> = {
            let mut s = tx.prepare(
                "SELECT caller, SUM(bytes) FROM callers GROUP BY caller HAVING SUM(bytes) > 0",
            )?;
            s.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<Result<_, _>>()?
        };
        let mut exhausted = HashSet::new();
        let mut victims = Vec::new();
        let mut orphans = BTreeSet::new();
        let mut freed = 0i64;
        'pass: while freed < self.pass_bytes as i64 {
            let mut ranked: Vec<(&String, i64)> = held
                .iter()
                .filter(|(caller, _)| !exhausted.contains(*caller))
                .map(|(caller, bytes)| (caller, *bytes))
                .collect();
            ranked.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
            let Some((caller, _)) = ranked.first().map(|(c, b)| ((*c).clone(), *b)) else {
                break;
            };
            let runner_up = ranked.get(1).map_or(0, |(_, bytes)| *bytes);
            let batch = {
                let mut s = tx.prepare_cached(
                    "SELECT action_id, caller, grp, status, bytes FROM actions
                     WHERE caller = ?1 AND evict_rank IS NOT NULL
                       AND (evict_rank = 0 OR updated_at_ms <= ?2)
                     ORDER BY evict_rank, updated_at_ms LIMIT ?3",
                )?;
                s.query_map(params![caller, idle, EVICTION_BATCH], victim)?
                    .collect::<Result<Vec<_>, _>>()?
            };
            if batch.is_empty() {
                exhausted.insert(caller);
                continue;
            }
            for v in batch {
                remove(&tx, &v, &mut orphans)?;
                freed += v.bytes;
                let left = held.entry(caller.clone()).or_default();
                *left -= v.bytes;
                let left = *left;
                victims.push(v);
                if freed >= self.pass_bytes as i64 {
                    break 'pass;
                }
                if left < runner_up {
                    break;
                }
            }
        }
        tx.commit()?;
        self.count(&victims, Reason::Pressure, now);
        self.collect_captures(orphans.iter());
        Ok(())
    }

    fn note_new_action(&mut self, caller: &str, now: u64) {
        let minute = now / 60_000;
        let buckets = self.recent.entry(caller.to_owned()).or_default();
        match buckets.back_mut() {
            Some((at, count)) if *at == minute => *count += 1,
            _ => buckets.push_back((minute, 1)),
        }
        while buckets.front().is_some_and(|(at, _)| *at + 60 <= minute) {
            buckets.pop_front();
        }
    }

    fn count(&mut self, victims: &[Victim], reason: Reason, now: u64) {
        for v in victims {
            match reason {
                Reason::Age => self.evictions.age += 1,
                Reason::Pressure => {
                    self.evictions.pressure += 1;
                    let entry = self.pressure.entry(v.caller.clone()).or_default();
                    entry.0 += 1;
                    entry.1 = now;
                }
            }
            match v.status.as_str() {
                "DeliveryPending" => self.evictions.delivery_pending += 1,
                "Deferred" => self.evictions.deferred += 1,
                "OutcomeUncertain" => self.evictions.outcome_uncertain += 1,
                _ => self.evictions.finished += 1,
            }
        }
    }

    /// Deletes capture files no remaining record references. Best effort:
    /// a capture left behind costs disk, never an action.
    fn collect_captures<'a>(&self, candidates: impl Iterator<Item = &'a String>) {
        for sha in candidates {
            let referenced = self
                .actions
                .connection
                .query_row(
                    "SELECT 1 FROM captures WHERE sha256 = ?1 LIMIT 1",
                    [sha],
                    |_| Ok(()),
                )
                .optional();
            if let Ok(None) = referenced {
                let _ = fs::remove_file(self.captures.join(format!("{sha}.json")));
            }
        }
    }

    fn stats(&self) -> Op<JournalStats> {
        let now = crate::now_ms();
        let c = &self.actions.connection;
        let mut callers: BTreeMap<String, CallerJournalStats> = BTreeMap::new();
        let mut totals = [0u64; 3];
        {
            let mut s =
                c.prepare("SELECT caller, grp, count, bytes FROM callers WHERE count > 0")?;
            let rows = s.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                ))
            })?;
            for row in rows {
                let (caller, grp, count, bytes) = row?;
                let entry = callers
                    .entry(caller.clone())
                    .or_insert_with(|| empty_caller(caller));
                let usage = GroupUsage {
                    count: count as u64,
                    bytes: bytes.max(0) as u64,
                };
                match grp {
                    0 => entry.in_flight = usage,
                    1 => entry.parked = usage,
                    _ => entry.finished = usage,
                }
                totals[grp.clamp(0, 2) as usize] += count as u64;
            }
        }
        for (caller, (count, at)) in &self.pressure {
            let entry = callers
                .entry(caller.clone())
                .or_insert_with(|| empty_caller(caller.clone()));
            entry.evicted_under_pressure = *count;
            entry.last_pressure_eviction_at_ms = Some(*at);
        }
        let hour_ago = now.saturating_sub(60 * 60 * 1000) as i64;
        let minute = now / 60_000;
        for (caller, buckets) in &self.recent {
            if buckets.iter().any(|(at, _)| *at + 60 > minute) {
                callers
                    .entry(caller.clone())
                    .or_insert_with(|| empty_caller(caller.clone()));
            }
        }
        for (caller, entry) in callers.iter_mut() {
            // Retained records survive a restart; the in-memory count also
            // covers records evicted since.
            let retained = c.query_row(
                "SELECT COUNT(*) FROM actions WHERE caller = ?1 AND created_at_ms > ?2",
                params![caller, hour_ago],
                |r| r.get::<_, i64>(0),
            )? as u64;
            let counted: u64 = self.recent.get(caller).map_or(0, |buckets| {
                buckets
                    .iter()
                    .filter(|(at, _)| *at + 60 > minute)
                    .map(|(_, count)| count)
                    .sum()
            });
            entry.actions_last_hour = retained.max(counted);
            entry.oldest_retained_at_ms = c
                .query_row(
                    "SELECT MIN(created_at_ms) FROM actions WHERE caller = ?1",
                    [caller],
                    |r| r.get::<_, Option<i64>>(0),
                )?
                .map(|v| v as u64);
        }
        let oldest_finished: Option<i64> = c.query_row(
            "SELECT MIN(updated_at_ms) FROM actions WHERE evict_rank = 0",
            [],
            |r| r.get(0),
        )?;
        let (file_bytes, wal_bytes) = match self.actions.durability {
            JournalDurability::File => (
                file_len(&self.actions.path),
                file_len(&with_suffix(&self.actions.path, "-wal")),
            ),
            JournalDurability::Memory => (0, 0),
        };
        Ok(JournalStats {
            durability: self.actions.durability,
            event_durability: self.events.durability,
            replacements: self.replacements.clone(),
            cap_bytes: self.cap(),
            used_bytes: self.actions.used_bytes()?,
            file_bytes,
            wal_bytes,
            in_flight: totals[0],
            parked: totals[1],
            finished: totals[2],
            oldest_finished_age_ms: oldest_finished.map(|at| now.saturating_sub(at as u64)),
            evictions: self.evictions,
            recovery_failures: self.recovery_failures,
            event_writes_dropped: self.event_writes_dropped,
            callers: callers.into_values().collect(),
        })
    }

    fn empty_stats(&self) -> JournalStats {
        JournalStats {
            durability: self.actions.durability,
            event_durability: self.events.durability,
            replacements: self.replacements.clone(),
            cap_bytes: self.cap(),
            used_bytes: 0,
            file_bytes: 0,
            wal_bytes: 0,
            in_flight: 0,
            parked: 0,
            finished: 0,
            oldest_finished_age_ms: None,
            evictions: self.evictions,
            recovery_failures: self.recovery_failures,
            event_writes_dropped: self.event_writes_dropped,
            callers: Vec::new(),
        }
    }
}

fn empty_caller(caller: String) -> CallerJournalStats {
    CallerJournalStats {
        caller,
        in_flight: GroupUsage::default(),
        parked: GroupUsage::default(),
        finished: GroupUsage::default(),
        actions_last_hour: 0,
        evicted_under_pressure: 0,
        last_pressure_eviction_at_ms: None,
        oldest_retained_at_ms: None,
    }
}

fn victim(row: &rusqlite::Row<'_>) -> rusqlite::Result<Victim> {
    Ok(Victim {
        action_id: row.get(0)?,
        caller: row.get(1)?,
        grp: row.get(2)?,
        status: row.get(3)?,
        bytes: row.get(4)?,
    })
}

/// Deletes one record, its correlation (the same row) and its capture
/// references, and debits its caller.
fn remove(tx: &Transaction<'_>, v: &Victim, orphans: &mut BTreeSet<String>) -> Op<()> {
    tx.execute("DELETE FROM actions WHERE action_id = ?1", [&v.action_id])?;
    adjust_caller(tx, &v.caller, v.grp, -1, -v.bytes)?;
    orphans.extend(capture_refs(tx, &v.action_id)?);
    tx.execute("DELETE FROM captures WHERE action_id = ?1", [&v.action_id])?;
    Ok(())
}

fn adjust_caller(tx: &Transaction<'_>, caller: &str, grp: i64, count: i64, bytes: i64) -> Op<()> {
    tx.prepare_cached(
        "INSERT INTO callers(caller, grp, count, bytes) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(caller, grp) DO UPDATE SET count = count + excluded.count,
           bytes = bytes + excluded.bytes",
    )?
    .execute(params![caller, grp, count, bytes])?;
    Ok(())
}

fn capture_refs(tx: &Transaction<'_>, action_id: &str) -> Op<BTreeSet<String>> {
    let mut s = tx.prepare_cached("SELECT sha256 FROM captures WHERE action_id = ?1")?;
    let refs = s
        .query_map([action_id], |r| r.get(0))?
        .collect::<Result<_, _>>()?;
    Ok(refs)
}

fn group(status: ActionStatus) -> i64 {
    use ActionStatus::*;
    match status {
        Proposed | DispatchPrepared | Running | OutcomeKnown => 0,
        Deferred | DeliveryPending | OutcomeUncertain => 1,
        Refused | Delivered => 2,
    }
}

fn evict_rank(status: ActionStatus) -> Option<i64> {
    use ActionStatus::*;
    match status {
        Refused | Delivered => Some(0),
        DeliveryPending => Some(1),
        Deferred => Some(2),
        OutcomeUncertain => Some(3),
        Proposed | DispatchPrepared | Running | OutcomeKnown => None,
    }
}

impl ActionStore for SqliteActionStore {
    fn append(&mut self, r: ActionRecord) -> HostResult<ActionRecord> {
        let inner = self.inner.get_mut();
        let result = inner.append(r);
        inner.guard(result)
    }
    fn inspect(&self, id: &ActionId) -> HostResult<Option<ActionRecord>> {
        let mut inner = self.inner.borrow_mut();
        let result = inner.inspect(id);
        inner.guard(result)
    }
    fn list_pending(&self) -> HostResult<Vec<ActionRecord>> {
        let mut inner = self.inner.borrow_mut();
        let result = inner.list_pending();
        inner.guard(result)
    }
    /// The journal-only half of spec §3.5: every status whose reopen
    /// disposition needs no projector. `OutcomeKnown` needs the descriptor
    /// and projector to rebuild its projection, so the executor finishes it
    /// (`HostExecutor::reopen`); here it is left as it was. Each record is
    /// settled on its own: one that fails is counted and left, and the
    /// others still settle.
    fn reopen(&mut self) -> HostResult<Vec<ActionRecord>> {
        let pending = self.list_pending().unwrap_or_default();
        for r in &pending {
            let mut u = r.clone();
            u.record_version += 1;
            u.updated_at_ms = crate::now_ms();
            match r.status {
                // Effects start only after the durable Running append, so an
                // action that never reached it never acted.
                ActionStatus::Proposed | ActionStatus::DispatchPrepared => {
                    let (code, message) = if r.status == ActionStatus::Proposed {
                        (
                            "abandoned_before_decision",
                            "the host stopped before admission decided",
                        )
                    } else {
                        (
                            "abandoned_before_dispatch",
                            "the host stopped before the dispatch crossed consume",
                        )
                    };
                    u.status = ActionStatus::Refused;
                    u.decision = Some(Decision::Refuse {
                        refusal: Refusal {
                            code: code.into(),
                            message: message.into(),
                            owning_task: None,
                        },
                    });
                }
                ActionStatus::Running => {
                    u.status = ActionStatus::OutcomeUncertain;
                    u.reconciliation = Some(Reconciliation {
                        disposition: "required_after_unacknowledged_execution".into(),
                        evidence: None,
                    });
                }
                _ => continue,
            }
            if self.append(u).is_err() {
                self.note_recovery_failure();
            }
        }
        Ok(self.list_pending().unwrap_or_default())
    }
}

/// The sole all-field sanitizer. Returns the content addresses of the
/// captures the durable record references.
fn sanitize_action(captures: &Path, r: &mut ActionRecord) -> BTreeSet<String> {
    r.payload_facts.clear();
    sanitize(
        captures,
        &mut r.payload_facts,
        "request",
        &mut r.original_proposal.input,
    );
    if let Some(x) = r.final_request.as_mut() {
        sanitize(
            captures,
            &mut r.payload_facts,
            "tool_result",
            &mut x.final_input,
        )
    }
    if let Some(Decision::Proceed { final_input, .. }) = r.decision.as_mut() {
        sanitize_without_duplicate_fact(captures, &mut r.payload_facts, "tool_result", final_input);
    }
    if let Some(x) = r.provider_outcome.as_mut() {
        sanitize(
            captures,
            &mut r.payload_facts,
            "provider_output",
            &mut x.value,
        );
        if let Some(v) = x.receipt.as_mut() {
            sanitize(captures, &mut r.payload_facts, "provider_receipt", v)
        }
    }
    if let Some(v) = r.reconciliation.as_mut().and_then(|x| x.evidence.as_mut()) {
        sanitize(captures, &mut r.payload_facts, "native_observation", v)
    }
    if let Some(x) = r.delivered_projection.as_mut() {
        sanitize(
            captures,
            &mut r.payload_facts,
            "model_visible_capture",
            &mut x.value,
        )
    }
    r.payload_facts
        .iter()
        .filter_map(|fact| fact.capture_id.as_ref())
        .map(|id| id.as_str().trim_start_matches("capture:").to_owned())
        .collect()
}

/// A transformed admission decision and the final provider request commonly
/// name the same value.  Bound both persisted fields, but retain a single
/// payload fact and content-addressed capture when they do.
fn sanitize_without_duplicate_fact(
    captures: &Path,
    facts: &mut Vec<PayloadFact>,
    field: &str,
    value: &mut Value,
) {
    let before = facts.len();
    sanitize(captures, facts, field, value);
    let duplicate = &facts[before];
    if facts[..before].iter().any(|fact| {
        fact.field == duplicate.field
            && fact.sha256 == duplicate.sha256
            && fact.original_bytes == duplicate.original_bytes
    }) {
        facts.remove(before);
    }
}

/// Bounds one payload: inline up to 64 KiB, a content-addressed capture up
/// to 1 MiB (while the capture budget lasts), omitted beyond. A capture that
/// cannot be written is omitted too: it never fails the action.
fn sanitize(dir: &Path, facts: &mut Vec<PayloadFact>, field: &str, value: &mut Value) {
    let bytes = serde_json::to_vec(value).unwrap_or_default();
    let sha256 = format!("{:x}", Sha256::digest(&bytes));
    let original_bytes = bytes.len() as u64;
    let omit = |facts: &mut Vec<PayloadFact>, value: &mut Value, reason: &str| {
        facts.push(PayloadFact {
            field: field.into(),
            sha256: sha256.clone(),
            original_bytes,
            disposition: "omitted".into(),
            capture_id: None,
            omission_reason: Some(reason.into()),
        });
        *value = json!({"status": reason, "original_bytes": original_bytes});
    };
    if original_bytes <= INLINE_PAYLOAD_LIMIT {
        facts.push(PayloadFact {
            field: field.into(),
            sha256,
            original_bytes,
            disposition: "inline".into(),
            capture_id: None,
            omission_reason: None,
        });
        return;
    }
    if original_bytes > CAPTURE_LIMIT {
        return omit(facts, value, "omitted_over_capture_limit");
    }
    let Ok(id) = CaptureId::parse(format!("capture:{sha256}")) else {
        return omit(facts, value, "capture_write_failed");
    };
    let path = dir.join(format!("{sha256}.json"));
    if !path.exists() {
        if capture_bytes(dir)
            .unwrap_or(0)
            .saturating_add(original_bytes)
            > CAPTURE_TOTAL_LIMIT
        {
            return omit(facts, value, "omitted_over_capture_limit");
        }
        if write_capture(dir, &sha256, &bytes, &path).is_err() {
            return omit(facts, value, "capture_write_failed");
        }
    }
    *value =
        json!({"status": "captured", "capture_id": id.as_str(), "original_bytes": original_bytes});
    facts.push(PayloadFact {
        field: field.into(),
        sha256,
        original_bytes,
        disposition: "captured".into(),
        capture_id: Some(id),
        omission_reason: None,
    });
}

fn write_capture(dir: &Path, sha256: &str, bytes: &[u8], path: &Path) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    let temp = dir.join(format!(".{sha256}.{}.tmp", Uuid::new_v4()));
    let mut f = File::create(&temp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    fs::rename(temp, path)
}

fn capture_bytes(dir: &Path) -> io::Result<u64> {
    fs::read_dir(dir)?.try_fold(0u64, |n, e| {
        let e = e?;
        Ok(if e.file_type()?.is_file() {
            n.saturating_add(e.metadata()?.len())
        } else {
            n
        })
    })
}

fn file_len(path: &Path) -> u64 {
    fs::metadata(path).map(|m| m.len()).unwrap_or(0)
}

fn status_name(s: ActionStatus) -> &'static str {
    match s {
        ActionStatus::Proposed => "Proposed",
        ActionStatus::Refused => "Refused",
        ActionStatus::Deferred => "Deferred",
        ActionStatus::DispatchPrepared => "DispatchPrepared",
        ActionStatus::Running => "Running",
        ActionStatus::OutcomeKnown => "OutcomeKnown",
        ActionStatus::OutcomeUncertain => "OutcomeUncertain",
        ActionStatus::DeliveryPending => "DeliveryPending",
        ActionStatus::Delivered => "Delivered",
    }
}

fn valid_transition(a: ActionStatus, b: ActionStatus) -> bool {
    use ActionStatus::*;
    matches!(
        (a, b),
        (Proposed, Proposed | Refused | Deferred | DispatchPrepared)
            | (Deferred, Deferred | Refused | DispatchPrepared)
            | (DispatchPrepared, Running | Refused)
            | (Running, OutcomeKnown | OutcomeUncertain)
            | (OutcomeKnown, DeliveryPending)
            | (OutcomeUncertain, OutcomeKnown | OutcomeUncertain)
            | (DeliveryPending, DeliveryPending | Delivered)
    )
}

fn event_sequence(e: &HostEvent) -> u64 {
    match e {
        HostEvent::Action { sequence, .. }
        | HostEvent::Terminal { sequence, .. }
        | HostEvent::Progress { sequence, .. }
        | HostEvent::Gap {
            first_sequence: sequence,
            ..
        } => *sequence,
    }
}

fn sql_error(e: rusqlite::Error) -> HostError {
    HostError::new("journal_sqlite", e.to_string())
}

fn io_error(e: io::Error) -> HostError {
    HostError::new("journal_io", e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cardo_agent_contracts::*;

    fn root(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("cardo-agent-{name}-{}", Uuid::new_v4()))
    }

    fn record(
        caller: &str,
        at_ms: u64,
        pad: usize,
        correlation: Option<Correlation>,
    ) -> ActionRecord {
        let workspace_id = WorkspaceId::parse("workspace:test").unwrap();
        ActionRecord {
            action_id: crate::fresh_action_id().unwrap(),
            record_version: 1,
            sequence: 0,
            created_at_ms: at_ms,
            updated_at_ms: at_ms,
            status: ActionStatus::Proposed,
            original_proposal: Proposal {
                caller: CallerContext {
                    workspace_id: workspace_id.clone(),
                    caller_id: CallerId::parse(caller).unwrap(),
                    actor_id: None,
                    actor_instance_id: None,
                    assignment_id: None,
                    turn_id: None,
                    call_id: None,
                    steering_generation: SteeringGeneration(0),
                },
                capability: CapabilityId {
                    name: "test.write".into(),
                    version: 1,
                },
                target: CommandTarget::Workspace { workspace_id },
                input: json!({"pad": "x".repeat(pad)}),
            },
            decision: None,
            rule_observations: vec![],
            final_request: None,
            provider_outcome: None,
            reconciliation: None,
            delivered_projection: None,
            delivery_attempts: vec![],
            cancellation_observations: vec![],
            deferred_owner: None,
            facts: ActionFacts::default(),
            payload_facts: vec![],
            correlation,
            outcome_sequence: None,
        }
    }

    /// Appends a record and walks it to `status` through valid transitions.
    fn put(store: &mut SqliteActionStore, mut r: ActionRecord, status: ActionStatus) -> ActionId {
        let path: &[ActionStatus] = match status {
            ActionStatus::Proposed => &[],
            ActionStatus::Refused => &[ActionStatus::Refused],
            ActionStatus::Deferred => &[ActionStatus::Deferred],
            ActionStatus::OutcomeUncertain => &[
                ActionStatus::DispatchPrepared,
                ActionStatus::Running,
                ActionStatus::OutcomeUncertain,
            ],
            other => panic!("no path to {other:?}"),
        };
        r = store.append(r).unwrap();
        for next in path {
            r.record_version += 1;
            r.status = *next;
            r = store.append(r).unwrap();
        }
        r.action_id
    }

    fn correlation(call: &str) -> Correlation {
        Correlation {
            conversation: "conversation:test".into(),
            turn: None,
            call: call.into(),
        }
    }

    fn live(store: &SqliteActionStore, ids: &[ActionId]) -> usize {
        ids.iter()
            .filter(|id| store.inspect(id).unwrap().is_some())
            .count()
    }

    // Spec §3.2: one live action per correlation; once its record is gone a
    // re-presentation is a new proposal.
    #[test]
    fn a_correlation_lives_exactly_as_long_as_its_record() {
        let path = root("correlation");
        let mut store = SqliteActionStore::open(&path);
        let now = crate::now_ms();
        let first = put(
            &mut store,
            record("caller:a", now, 0, Some(correlation("c1"))),
            ActionStatus::Refused,
        );
        let error = store
            .append(record("caller:a", now, 0, Some(correlation("c1"))))
            .unwrap_err();
        assert_eq!(error.code, "correlation_conflict");
        assert_eq!(
            store.lookup_correlation(&correlation("c1")).unwrap(),
            Some(first.clone())
        );
        // A week after its last change the record retires on the next new
        // action, and its correlation with it.
        store
            .inner
            .get_mut()
            .actions
            .connection
            .execute("UPDATE actions SET updated_at_ms = 0", [])
            .unwrap();
        let second = put(
            &mut store,
            record("caller:a", now, 0, Some(correlation("c1"))),
            ActionStatus::Proposed,
        );
        assert!(store.inspect(&first).unwrap().is_none());
        assert_eq!(
            store.lookup_correlation(&correlation("c1")).unwrap(),
            Some(second)
        );
        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn a_correlation_part_over_one_kib_is_refused_before_the_first_append() {
        let path = root("correlation-bound");
        let mut store = SqliteActionStore::open(&path);
        let long = "x".repeat(CORRELATION_PART_LIMIT + 1);
        for c in [
            Correlation {
                conversation: long.clone(),
                turn: None,
                call: "c".into(),
            },
            Correlation {
                conversation: "v".into(),
                turn: Some(long.clone()),
                call: "c".into(),
            },
            Correlation {
                conversation: "v".into(),
                turn: None,
                call: long.clone(),
            },
        ] {
            let error = store
                .append(record("caller:a", crate::now_ms(), 0, Some(c)))
                .unwrap_err();
            assert_eq!(error.code, "invalid_input");
        }
        assert!(store.list_pending().unwrap().is_empty());
        assert!(
            store.stats().replacements.is_empty(),
            "a refusal is not a store error"
        );
        let exact = "x".repeat(CORRELATION_PART_LIMIT);
        put(
            &mut store,
            record("caller:a", crate::now_ms(), 0, Some(correlation(&exact))),
            ActionStatus::Proposed,
        );
        fs::remove_dir_all(path).unwrap();
    }

    // Spec §3.1: past 90% of the cap a pass takes from the largest holder,
    // oldest first, finished before parked; a parked record only after an
    // hour unchanged; in-flight never. Nothing is refused.
    #[test]
    fn pressure_takes_from_the_largest_holder_and_never_from_in_flight() {
        let path = root("pressure");
        let mut store = SqliteActionStore::open(&path);
        let now = crate::now_ms();
        let hour = PARKED_IDLE_MS;
        let mut big_finished = Vec::new();
        for i in 0..40 {
            big_finished.push(put(
                &mut store,
                record("caller:big", now - 3 * hour + i * 1000, 4000, None),
                ActionStatus::Refused,
            ));
        }
        let big_idle_deferred: Vec<_> = (0..2)
            .map(|i| {
                put(
                    &mut store,
                    record("caller:big", now - 2 * hour + i, 4000, None),
                    ActionStatus::Deferred,
                )
            })
            .collect();
        let big_idle_uncertain = put(
            &mut store,
            record("caller:big", now - 2 * hour, 4000, None),
            ActionStatus::OutcomeUncertain,
        );
        let big_busy_deferred = put(
            &mut store,
            record("caller:big", now, 4000, None),
            ActionStatus::Deferred,
        );
        let big_in_flight: Vec<_> = (0..3)
            .map(|_| {
                put(
                    &mut store,
                    record("caller:big", now - 3 * hour, 4000, None),
                    ActionStatus::Proposed,
                )
            })
            .collect();
        let small: Vec<_> = (0..5)
            .map(|i| {
                put(
                    &mut store,
                    record("caller:small", now - 4 * hour + i, 4000, None),
                    ActionStatus::Refused,
                )
            })
            .collect();

        // At the cap, a pass of 50 KB: only the big caller's oldest finished
        // records go.
        let used = store.stats().used_bytes;
        store.shrink_for_test(used, 50 * 1024, HOST_EVENT_RING);
        put(
            &mut store,
            record("caller:small", now, 0, None),
            ActionStatus::Proposed,
        );
        let stats = store.stats();
        let evicted = stats.evictions.pressure as usize;
        assert!((8..40).contains(&evicted), "evicted {evicted}");
        assert_eq!(stats.evictions.finished as usize, evicted);
        assert!(
            big_finished[..evicted]
                .iter()
                .all(|id| store.inspect(id).unwrap().is_none()),
            "oldest first"
        );
        assert_eq!(live(&store, &big_finished[evicted..]), 40 - evicted);
        assert_eq!(
            live(&store, &small),
            5,
            "a small caller is untouched while a larger one exists"
        );
        let big = stats
            .callers
            .iter()
            .find(|c| c.caller == "caller:big")
            .unwrap();
        assert_eq!(big.evicted_under_pressure as usize, evicted);
        assert!(big.last_pressure_eviction_at_ms.is_some());
        assert_eq!(big.actions_last_hour, 47, "evicted records still count");

        // An unbounded pass takes everything evictable from everyone, in
        // turn, and still nothing in flight or parked within the hour.
        store.shrink_for_test(used / 4, u64::MAX / 4, HOST_EVENT_RING);
        let newest = put(
            &mut store,
            record("caller:small", now, 0, None),
            ActionStatus::Proposed,
        );
        assert_eq!(live(&store, &big_finished), 0);
        assert_eq!(live(&store, &small), 0);
        assert_eq!(live(&store, &big_idle_deferred), 0);
        assert!(store.inspect(&big_idle_uncertain).unwrap().is_none());
        assert!(
            store.inspect(&big_busy_deferred).unwrap().is_some(),
            "changed within the hour"
        );
        assert_eq!(
            live(&store, &big_in_flight),
            3,
            "in flight is never evicted"
        );
        assert!(store.inspect(&newest).unwrap().is_some());
        let stats = store.stats();
        assert_eq!(stats.evictions.deferred, 2);
        assert_eq!(stats.evictions.outcome_uncertain, 1);
        assert_eq!((stats.in_flight, stats.parked, stats.finished), (5, 1, 0));
        fs::remove_dir_all(path).unwrap();
    }

    // Spec §3.2: a store error sets the file aside and the next call
    // proceeds on a fresh one; with no file to be had, memory stands in.
    #[test]
    fn a_store_error_replaces_the_file_and_the_next_call_proceeds() {
        let path = root("replace");
        let mut store = SqliteActionStore::open(&path);
        let now = crate::now_ms();
        let before = put(
            &mut store,
            record("caller:a", now, 0, None),
            ActionStatus::Proposed,
        );
        store.break_for_test();
        let error = store.append(record("caller:a", now, 0, None)).unwrap_err();
        assert_eq!(error.code, "journal_sqlite");
        let after = put(
            &mut store,
            record("caller:a", now, 0, None),
            ActionStatus::Refused,
        );
        assert!(
            store.inspect(&before).unwrap().is_none(),
            "the old file's records are set aside"
        );
        assert!(store.inspect(&after).unwrap().is_some());
        let stats = store.stats();
        assert_eq!(stats.durability, JournalDurability::File);
        let [replacement] = stats.replacements.as_slice() else {
            panic!("one replacement: {:?}", stats.replacements)
        };
        assert_eq!(replacement.journal, "action");
        assert!(replacement.reason.contains("no such table: meta"));
        let aside = PathBuf::from(replacement.set_aside.as_ref().unwrap());
        assert!(
            aside
                .file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("action-journal.broken-")
        );
        let old = Connection::open(&aside).unwrap();
        let count: i64 = old
            .query_row("SELECT COUNT(*) FROM actions", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 1, "the set-aside file stays readable");

        // No file can be created in the directory: the store moves to
        // memory and keeps taking writes.
        let host = path.join("host");
        let mut permissions = fs::metadata(&host).unwrap().permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o555);
        fs::set_permissions(&host, permissions.clone()).unwrap();
        store.break_for_test();
        assert!(store.append(record("caller:a", now, 0, None)).is_err());
        let in_memory = put(
            &mut store,
            record("caller:a", now, 0, None),
            ActionStatus::Refused,
        );
        assert!(store.inspect(&in_memory).unwrap().is_some());
        let stats = store.stats();
        assert_eq!(stats.durability, JournalDurability::Memory);
        assert_eq!(stats.cap_bytes, MEMORY_JOURNAL_LIMIT);
        assert_eq!(stats.replacements.len(), 2);
        assert_eq!(stats.replacements[1].set_aside, None);
        std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
        fs::set_permissions(&host, permissions).unwrap();
        fs::remove_dir_all(path).unwrap();
    }

    // Spec §3.2/§3.7: at start, an unopenable file or one in another format is
    // set aside, and a fresh one serves.
    #[test]
    fn a_corrupt_or_old_format_file_is_set_aside_at_start() {
        let path = root("set-aside-at-start");
        let host = path.join("host");
        fs::create_dir_all(&host).unwrap();
        fs::write(host.join("action-journal.sqlite3"), vec![7u8; 8192]).unwrap();
        let old_events = Connection::open(host.join("host-event-journal.sqlite3")).unwrap();
        old_events
            .execute_batch("CREATE TABLE host_events (sequence INTEGER PRIMARY KEY, event_json TEXT NOT NULL, terminal INTEGER NOT NULL, created_at_ms INTEGER NOT NULL); INSERT INTO host_events VALUES (9, '{}', 1, 0);")
            .unwrap();
        drop(old_events);
        let mut store = SqliteActionStore::open(&path);
        put(
            &mut store,
            record("caller:a", crate::now_ms(), 0, None),
            ActionStatus::Refused,
        );
        assert_eq!(store.next_event_sequence(), 1);
        let stats = store.stats();
        assert_eq!(stats.durability, JournalDurability::File);
        let reasons: Vec<(&str, &str)> = stats
            .replacements
            .iter()
            .map(|r| (r.journal.as_str(), r.reason.as_str()))
            .collect();
        assert_eq!(reasons.len(), 2);
        assert_eq!(reasons[0].0, "action");
        assert!(reasons[0].1.starts_with("open_failed"), "{reasons:?}");
        assert_eq!(reasons[1], ("host_event", "format_v0"));
        let aside = PathBuf::from(stats.replacements[1].set_aside.as_ref().unwrap());
        assert!(
            aside
                .file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("host-event-journal.v0-")
        );
        let old = Connection::open(&aside).unwrap();
        let kept: i64 = old
            .query_row("SELECT sequence FROM host_events", [], |r| r.get(0))
            .unwrap();
        assert_eq!(kept, 9);
        // Reopening the fresh files finds them current: nothing more is set
        // aside.
        drop(store);
        assert!(
            SqliteActionStore::open(&path)
                .stats()
                .replacements
                .is_empty()
        );
        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn only_the_newest_three_broken_files_are_kept() {
        let path = root("broken-kept");
        let mut store = SqliteActionStore::open(&path);
        for _ in 0..5 {
            store.break_for_test();
            assert!(
                store
                    .append(record("caller:a", crate::now_ms(), 0, None))
                    .is_err()
            );
            std::thread::sleep(Duration::from_millis(2));
        }
        let broken = fs::read_dir(path.join("host"))
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                name.starts_with("action-journal.broken-") && name.ends_with(".sqlite3")
            })
            .count();
        assert_eq!(broken, BROKEN_KEPT);
        assert_eq!(store.stats().replacements.len(), 5);
        fs::remove_dir_all(path).unwrap();
    }
}
