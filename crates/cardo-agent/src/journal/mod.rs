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
//!
//! `file` holds one journal file and its replacement rule, `records` the
//! action records, `retention` aging and pressure eviction, `captures` the
//! payload sanitizer, `host_events` the event ring and `stats` the counters
//! and `JournalStats`. This module is the store both files sit behind.

mod captures;
pub(crate) use captures::is_marker;
mod file;
mod host_events;
mod records;
mod retention;
mod stats;
#[cfg(test)]
mod tests;

use cardo_agent_contracts::{
    ACTION_JOURNAL_LIMIT, ActionId, ActionRecord, ActionStatus, ActionStore, ActionTransition,
    Correlation, Decision, EVICTION_PASS_BYTES, HostError, HostEvent, HostResult,
    JournalDurability, JournalStats, MEMORY_JOURNAL_LIMIT, Reconciliation, Refusal,
    StoreReplacement,
};
use file::{Db, Kind};
use host_events::HostEventRing;
use serde_json::Value;
use stats::Counters;
use std::cell::RefCell;
use std::fs;
use std::path::{Path, PathBuf};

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

struct Inner {
    run_root: PathBuf,
    captures: PathBuf,
    actions: Db,
    events: HostEventRing,
    replacements: Vec<StoreReplacement>,
    counters: Counters,
    /// The cap and pass size: the constants in `cardo-agent-contracts`,
    /// smaller only in this crate's tests.
    file_cap: u64,
    pass_bytes: u64,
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
        self.actions
            .replace(error, Some(&self.captures), &mut self.replacements);
    }

    fn cap(&self) -> u64 {
        match self.actions.durability {
            JournalDurability::File => self.file_cap,
            JournalDurability::Memory => MEMORY_JOURNAL_LIMIT.min(self.file_cap),
        }
    }
}

/// One workspace's journal: its action records and its host events, with one
/// connection to each file. A host opens its own; open one directly to read
/// or test a journal without a host.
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
        let events =
            HostEventRing::open(&host.join("host-event-journal.sqlite3"), &mut replacements);
        Self {
            inner: RefCell::new(Inner {
                run_root,
                captures,
                actions,
                events,
                replacements,
                counters: Counters::default(),
                file_cap: ACTION_JOURNAL_LIMIT,
                pass_bytes: EVICTION_PASS_BYTES,
            }),
        }
    }

    /// Runs one action-journal operation; a store error replaces the file.
    fn with<T>(&self, op: impl FnOnce(&mut Inner) -> Op<T>) -> HostResult<T> {
        let mut inner = self.inner.borrow_mut();
        let result = op(&mut inner);
        inner.guard(result)
    }

    /// The directory this journal was opened under.
    pub fn run_root(&self) -> PathBuf {
        self.inner.borrow().run_root.clone()
    }
    /// Where the action journal file lives (also while it is in memory).
    pub fn path(&self) -> PathBuf {
        self.inner.borrow().actions.path.clone()
    }
    /// The action journal's SQLite `journal_mode` and `synchronous` level.
    pub fn pragmas(&self) -> HostResult<(String, u32)> {
        self.with(|inner| inner.actions.storage_pragmas())
    }
    /// The total size of the capture files.
    pub fn capture_bytes(&self) -> HostResult<u64> {
        captures::capture_bytes(&self.inner.borrow().captures).map_err(captures::io_error)
    }
    /// The live action a caller correlation was recorded for. A correlation
    /// whose record retired is unknown here: re-presenting it is a new
    /// proposal (spec §3.2).
    pub fn lookup_correlation(&self, correlation: &Correlation) -> HostResult<Option<ActionId>> {
        self.with(|inner| inner.lookup_correlation(correlation))
    }
    /// The provider's original output bytes for an `OutcomeKnown` record,
    /// which the journal persisted sanitized: inline values are already
    /// whole, captured ones are read back from their content-addressed
    /// capture. `None` means the bytes were omitted over the capture limit,
    /// and only a storage marker remains; a marker is never provider output.
    /// A missing or corrupt capture is an error, which recovery projects as
    /// omitted.
    pub fn rehydrate_provider_output(&self, record: &ActionRecord) -> HostResult<Option<Value>> {
        captures::rehydrate_provider_output(&self.inner.borrow().captures, record)
    }
    /// A stored record with its captured payloads read back, for handing on to
    /// a provider, a caller or a recipient. The rules refuse an input that is
    /// still a marker afterwards, because its bytes were not kept.
    pub(crate) fn for_use(&self, mut record: ActionRecord) -> ActionRecord {
        captures::restore(&self.inner.borrow().captures, &mut record);
        record
    }
    /// The record's own transition log, oldest first; empty for an unknown
    /// action.
    pub fn history(&self, id: &ActionId) -> HostResult<Vec<ActionTransition>> {
        self.with(|inner| inner.history(id))
    }
    /// Appends one durable host event to the ring. Never fails: an event
    /// that cannot be written is counted in `event_writes_dropped`.
    pub fn append_host_event(&mut self, event: &HostEvent) -> HostResult<()> {
        let inner = self.inner.get_mut();
        inner.events.append(event, &mut inner.replacements);
        Ok(())
    }
    /// Every stored host event, oldest first.
    pub fn replay_host_events(&self) -> HostResult<Vec<HostEvent>> {
        let inner = &mut *self.inner.borrow_mut();
        inner.events.replay(&mut inner.replacements)
    }
    /// The next host-event sequence: one past the newest stored event.
    pub(crate) fn next_event_sequence(&self) -> u64 {
        let inner = &mut *self.inner.borrow_mut();
        inner.events.next_sequence(&mut inner.replacements)
    }
    /// Small caps for this crate's tests, so pressure takes a few records.
    #[cfg(test)]
    pub(crate) fn shrink_for_test(&mut self, cap: u64, pass: u64, ring: u64) {
        let inner = self.inner.get_mut();
        inner.file_cap = cap;
        inner.pass_bytes = pass;
        inner.events.ring = ring;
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
        self.inner.get_mut().counters.recovery_failures += 1;
    }
    /// What the journal holds and has done since start (spec §3.6).
    pub fn stats(&self) -> JournalStats {
        let mut inner = self.inner.borrow_mut();
        match inner.stats() {
            Ok(stats) => stats,
            Err(Fault::Store(error)) | Err(Fault::Refusal(error)) => {
                inner.replace_actions(&error);
                inner.stats().unwrap_or_else(|_| inner.empty_stats())
            }
        }
    }
}

impl ActionStore for SqliteActionStore {
    fn append(&mut self, r: ActionRecord) -> HostResult<ActionRecord> {
        self.with(|inner| inner.append(r))
    }
    fn inspect(&self, id: &ActionId) -> HostResult<Option<ActionRecord>> {
        self.with(|inner| inner.inspect(id))
    }
    fn list_pending(&self) -> HostResult<Vec<ActionRecord>> {
        self.with(|inner| inner.list_pending())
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
