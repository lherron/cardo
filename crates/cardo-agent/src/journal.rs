use arris_agent_contracts::{
    ACTION_JOURNAL_LIMIT, ACTION_RETENTION_LIMIT, ActionId, ActionRecord, ActionStatus,
    ActionStore, CAPTURE_LIMIT, CAPTURE_TOTAL_LIMIT, CaptureId, EVENT_JOURNAL_LIMIT, HostError,
    HostEvent, HostResult, INLINE_PAYLOAD_LIMIT, PayloadFact, Reconciliation, RetiredActionRecord,
    TERMINAL_ACTION_RETENTION_MS, TERMINAL_TOMBSTONE_RETENTION_MS,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
};
use uuid::Uuid;

// Reserved before an effect: five bounded payloads plus compact identity/facts.
const ACTION_RESERVATION: u64 = INLINE_PAYLOAD_LIMIT * 5 + 16 * 1024;
// Reclaim enough terminal rows to create useful headroom before paying for a
// checkpoint/VACUUM. A one-row reclaim loop re-vacuumed the entire database
// for every new action at the byte ceiling and made sustained use quadratic.
const RETIREMENT_BATCH: usize = 256;

pub struct SqliteActionStore {
    path: PathBuf,
    event_path: PathBuf,
    captures: PathBuf,
    connection: Connection,
    event_connection: Connection,
}

impl SqliteActionStore {
    pub fn open(run_root: impl AsRef<Path>) -> HostResult<Self> {
        let host = run_root.as_ref().join("host");
        let captures = host.join("captures");
        fs::create_dir_all(&captures).map_err(io_error)?;
        let path = host.join("action-journal.sqlite3");
        let connection = Connection::open(&path).map_err(sql_error)?;
        configure(&connection)?;
        connection.execute_batch("CREATE TABLE IF NOT EXISTS action_events (sequence INTEGER PRIMARY KEY AUTOINCREMENT, action_id TEXT NOT NULL, record_version INTEGER NOT NULL, status TEXT NOT NULL, record_json TEXT NOT NULL, created_at_ms INTEGER NOT NULL, UNIQUE(action_id, record_version)); CREATE INDEX IF NOT EXISTS action_events_latest ON action_events(action_id, record_version DESC); CREATE TABLE IF NOT EXISTS action_records (action_id TEXT PRIMARY KEY, record_version INTEGER NOT NULL, sequence INTEGER NOT NULL, status TEXT NOT NULL, created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL, terminal_at_ms INTEGER, record_json TEXT NOT NULL); CREATE INDEX IF NOT EXISTS action_records_terminal ON action_records(terminal_at_ms, sequence); CREATE TABLE IF NOT EXISTS action_tombstones (action_id TEXT PRIMARY KEY, retired_at_ms INTEGER NOT NULL, expires_at_ms INTEGER NOT NULL, status TEXT NOT NULL, facts_json TEXT NOT NULL, payload_facts_json TEXT NOT NULL); CREATE INDEX IF NOT EXISTS action_tombstones_expiry ON action_tombstones(expires_at_ms);").map_err(sql_error)?;
        migrate_legacy(&connection, &captures)?;
        let event_path = host.join("host-event-journal.sqlite3");
        let event_connection = Connection::open(&event_path).map_err(sql_error)?;
        configure(&event_connection)?;
        event_connection.execute_batch("CREATE TABLE IF NOT EXISTS host_events (sequence INTEGER PRIMARY KEY, event_json TEXT NOT NULL, terminal INTEGER NOT NULL, created_at_ms INTEGER NOT NULL); CREATE TABLE IF NOT EXISTS host_event_tombstones (sequence INTEGER PRIMARY KEY, retired_at_ms INTEGER NOT NULL, expires_at_ms INTEGER NOT NULL, kind TEXT NOT NULL); CREATE INDEX IF NOT EXISTS host_event_tombstones_expiry ON host_event_tombstones(expires_at_ms);").map_err(sql_error)?;
        migrate_legacy_host_events(&connection, &event_connection)?;
        let mut store = Self {
            path,
            event_path,
            captures,
            connection,
            event_connection,
        };
        // A compatibility migration sanitizes every historical version but
        // only the latest current record owns captures.  Remove bodies that
        // were needed transiently while sanitizing superseded versions now,
        // rather than letting migration consume the 384 MiB budget until a
        // future terminal retirement happens to collect them.
        store.gc_captures()?;
        store.reclaim_events()?;
        Ok(store)
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    pub fn event_path(&self) -> &Path {
        &self.event_path
    }
    pub fn pragmas(&self) -> HostResult<(String, u32)> {
        let m = self
            .connection
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
            .map_err(sql_error)?;
        let s: i64 = self
            .connection
            .query_row("PRAGMA synchronous", [], |r| r.get(0))
            .map_err(sql_error)?;
        Ok((m, s as u32))
    }
    pub fn storage_bytes(&self) -> u64 {
        sqlite_bytes(&self.path)
    }
    pub fn event_storage_bytes(&self) -> u64 {
        sqlite_bytes(&self.event_path)
    }
    pub fn capture_bytes(&self) -> HostResult<u64> {
        capture_bytes(&self.captures)
    }
    pub fn retired(&self, id: &ActionId) -> HostResult<Option<RetiredActionRecord>> {
        let row = self.connection.query_row(
            "SELECT retired_at_ms,expires_at_ms,status,facts_json,payload_facts_json FROM action_tombstones WHERE action_id=?1 AND expires_at_ms>?2",
            params![id.as_str(), crate::now_ms() as i64],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, String>(2)?, row.get::<_, String>(3)?, row.get::<_, String>(4)?)),
        ).optional().map_err(sql_error)?;
        row.map(
            |(retired_at_ms, expires_at_ms, status, facts, payload_facts)| {
                Ok(RetiredActionRecord {
                    action_id: id.clone(),
                    status: parse_status(&status)?,
                    facts: serde_json::from_str(&facts).map_err(json_error)?,
                    payload_facts: serde_json::from_str(&payload_facts).map_err(json_error)?,
                    retired_at_ms: retired_at_ms as u64,
                    expires_at_ms: expires_at_ms as u64,
                })
            },
        )
        .transpose()
    }
    pub fn history(&self, id: &ActionId) -> HostResult<Vec<ActionRecord>> {
        let mut s = self
            .connection
            .prepare(
                "SELECT record_json FROM action_events WHERE action_id=?1 ORDER BY record_version",
            )
            .map_err(sql_error)?;
        let rows = s
            .query_map([id.as_str()], |r| r.get::<_, String>(0))
            .map_err(sql_error)?;
        rows.map(|row| decode(&row.map_err(sql_error)?)).collect()
    }
    pub fn append_host_event(&mut self, event: &HostEvent) -> HostResult<()> {
        let encoded = serde_json::to_string(event).map_err(json_error)?;
        if encoded.len() as u64 > INLINE_PAYLOAD_LIMIT {
            return Err(HostError::new(
                "event_inline_limit",
                "host event exceeds the 64 KiB encoded inline limit",
            ));
        };
        self.event_connection.execute("INSERT OR REPLACE INTO host_events(sequence,event_json,terminal,created_at_ms) VALUES(?1,?2,?3,?4)",params![event_sequence(event)as i64,encoded,event_is_terminal(event)as i64,crate::now_ms()as i64]).map_err(sql_error)?;
        self.reclaim_events()
    }
    pub fn replay_host_events(&self) -> HostResult<Vec<HostEvent>> {
        let mut s = self
            .event_connection
            .prepare("SELECT event_json FROM host_events ORDER BY sequence")
            .map_err(sql_error)?;
        let rs = s
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(sql_error)?;
        rs.map(|r| serde_json::from_str(&r.map_err(sql_error)?).map_err(json_error))
            .collect()
    }
    fn reclaim_before_effect(&mut self) -> HostResult<()> {
        self.reclaim_actions(ACTION_RESERVATION)
    }
    fn reclaim_actions(&mut self, required: u64) -> HostResult<()> {
        let now = crate::now_ms();
        self.connection
            .execute(
                "DELETE FROM action_tombstones WHERE expires_at_ms<=?1",
                [now as i64],
            )
            .map_err(sql_error)?;
        let aged = now.saturating_sub(TERMINAL_ACTION_RETENTION_MS);
        let mut retired = self.retire_where("terminal_at_ms<=?1", params![aged as i64])?;
        while self.terminal_count()? > ACTION_RETENTION_LIMIT {
            if !self.retire_one()? {
                break;
            }
            retired = true
        }
        if retired {
            self.gc_captures()?;
            self.vacuum_actions()?
        }
        while self.storage_bytes().saturating_add(required) > ACTION_JOURNAL_LIMIT {
            let mut batch = 0;
            for _ in 0..RETIREMENT_BATCH {
                if !self.retire_one()? {
                    break;
                }
                batch += 1;
            }
            if batch == 0 {
                break;
            }
            self.gc_captures()?;
            self.vacuum_actions()?;
        }
        if self.storage_bytes().saturating_add(required) > ACTION_JOURNAL_LIMIT {
            return Err(HostError::new(
                "durable_capacity_exhausted",
                "the 128 MiB action journal has no reclaimable terminal record; no effect was started",
            ));
        }
        Ok(())
    }
    fn terminal_count(&self) -> HostResult<u64> {
        self.connection
            .query_row(
                "SELECT COUNT(*) FROM action_records WHERE terminal_at_ms IS NOT NULL",
                [],
                |r| r.get::<_, i64>(0),
            )
            .map(|v| v as u64)
            .map_err(sql_error)
    }
    fn retire_where<P: rusqlite::Params>(&mut self, clause: &str, args: P) -> HostResult<bool> {
        let sql = format!(
            "SELECT action_id FROM action_records WHERE terminal_at_ms IS NOT NULL AND ({clause}) ORDER BY terminal_at_ms,sequence"
        );
        let mut s = self.connection.prepare(&sql).map_err(sql_error)?;
        let ids: Vec<String> = s
            .query_map(args, |r| r.get(0))
            .map_err(sql_error)?
            .collect::<Result<_, _>>()
            .map_err(sql_error)?;
        drop(s);
        let changed = !ids.is_empty();
        for id in ids {
            self.retire(&id)?
        }
        Ok(changed)
    }
    fn retire_one(&mut self) -> HostResult<bool> {
        let id=self.connection.query_row("SELECT action_id FROM action_records WHERE terminal_at_ms IS NOT NULL ORDER BY terminal_at_ms,sequence LIMIT 1",[],|r|r.get::<_,String>(0)).optional().map_err(sql_error)?;
        if let Some(id) = id {
            self.retire(&id)?;
            Ok(true)
        } else {
            Ok(false)
        }
    }
    fn retire(&mut self, id: &str) -> HostResult<()> {
        let encoded: String = self
            .connection
            .query_row(
                "SELECT record_json FROM action_records WHERE action_id=?1",
                [id],
                |r| r.get(0),
            )
            .map_err(sql_error)?;
        let record = decode(&encoded)?;
        let now = crate::now_ms();
        let mut retired_payload_facts = record.payload_facts;
        for fact in &mut retired_payload_facts {
            if fact.capture_id.take().is_some() {
                fact.disposition = "expired".into();
                fact.omission_reason = Some("capture_expired_after_terminal_retirement".into());
            }
        }
        self.connection.execute("INSERT OR REPLACE INTO action_tombstones(action_id,retired_at_ms,expires_at_ms,status,facts_json,payload_facts_json) VALUES(?1,?2,?3,?4,?5,?6)",params![id,now as i64,now.saturating_add(TERMINAL_TOMBSTONE_RETENTION_MS)as i64,status_name(record.status),serde_json::to_string(&record.facts).map_err(json_error)?,serde_json::to_string(&retired_payload_facts).map_err(json_error)?]).map_err(sql_error)?;
        self.connection
            .execute("DELETE FROM action_events WHERE action_id=?1", [id])
            .map_err(sql_error)?;
        self.connection
            .execute("DELETE FROM action_records WHERE action_id=?1", [id])
            .map_err(sql_error)?;
        Ok(())
    }
    fn vacuum_actions(&mut self) -> HostResult<()> {
        self.connection
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE); VACUUM;")
            .map_err(sql_error)
    }
    fn reclaim_events(&mut self) -> HostResult<()> {
        let now = crate::now_ms();
        self.event_connection
            .execute(
                "DELETE FROM host_event_tombstones WHERE expires_at_ms<=?1",
                [now as i64],
            )
            .map_err(sql_error)?;
        loop {
            let count: i64 = self
                .event_connection
                .query_row(
                    "SELECT COUNT(*) FROM host_events WHERE terminal=1",
                    [],
                    |r| r.get(0),
                )
                .map_err(sql_error)?;
            if count <= ACTION_RETENTION_LIMIT as i64
                && self.event_storage_bytes() <= EVENT_JOURNAL_LIMIT
            {
                return Ok(());
            }
            let count_overage = count.saturating_sub(ACTION_RETENTION_LIMIT as i64) as usize;
            let batch_limit = count_overage.max(1).min(RETIREMENT_BATCH);
            let mut statement = self
                .event_connection
                .prepare(
                    "SELECT sequence,event_json FROM host_events WHERE terminal=1 ORDER BY sequence LIMIT ?1",
                )
                .map_err(sql_error)?;
            let rows: Vec<(i64, String)> = statement
                .query_map([batch_limit as i64], |row| Ok((row.get(0)?, row.get(1)?)))
                .map_err(sql_error)?
                .collect::<Result<_, _>>()
                .map_err(sql_error)?;
            drop(statement);
            if rows.is_empty() {
                return Err(HostError::new(
                    "event_durable_capacity_exhausted",
                    "the 64 MiB host-event journal has no reclaimable terminal event",
                ));
            }
            for (sequence, encoded) in rows {
                let event: HostEvent = serde_json::from_str(&encoded).map_err(json_error)?;
                self.event_connection.execute("INSERT OR REPLACE INTO host_event_tombstones(sequence,retired_at_ms,expires_at_ms,kind) VALUES(?1,?2,?3,?4)",params![sequence,now as i64,now.saturating_add(TERMINAL_TOMBSTONE_RETENTION_MS)as i64,event_kind(&event)]).map_err(sql_error)?;
                self.event_connection
                    .execute("DELETE FROM host_events WHERE sequence=?1", [sequence])
                    .map_err(sql_error)?;
            }
            self.event_connection
                .execute_batch("PRAGMA wal_checkpoint(TRUNCATE); VACUUM;")
                .map_err(sql_error)?
        }
    }
    fn gc_captures(&self) -> HostResult<()> {
        let mut s = self
            .connection
            .prepare("SELECT record_json FROM action_records")
            .map_err(sql_error)?;
        let rows: Vec<String> = s
            .query_map([], |r| r.get(0))
            .map_err(sql_error)?
            .collect::<Result<_, _>>()
            .map_err(sql_error)?;
        let mut live = std::collections::BTreeSet::new();
        for r in rows {
            for f in decode(&r)?.payload_facts {
                if let Some(id) = f.capture_id {
                    live.insert(id.as_str().trim_start_matches("capture:").to_owned());
                }
            }
        }
        for e in fs::read_dir(&self.captures).map_err(io_error)? {
            let e = e.map_err(io_error)?;
            if e.file_type().map_err(io_error)?.is_file() {
                let n = e
                    .file_name()
                    .to_string_lossy()
                    .trim_end_matches(".json")
                    .to_owned();
                if !live.contains(&n) {
                    fs::remove_file(e.path()).map_err(io_error)?;
                }
            }
        }
        Ok(())
    }
    fn sanitize(&self, r: &mut ActionRecord) -> HostResult<()> {
        sanitize_action(&self.captures, r)
    }
}

/// The sole all-field sanitizer.  It is deliberately shared by append and
/// compatibility migration: a reopened legacy record cannot retain bytes that
/// a newly appended record would have captured or omitted.
fn sanitize_action(captures: &Path, r: &mut ActionRecord) -> HostResult<()> {
    r.payload_facts.clear();
    sanitize(
        captures,
        &mut r.payload_facts,
        "request",
        &mut r.original_proposal.input,
    )?;
    if let Some(x) = r.final_request.as_mut() {
        sanitize(
            captures,
            &mut r.payload_facts,
            "tool_result",
            &mut x.final_input,
        )?
    }
    if let Some(arris_agent_contracts::Decision::Proceed { final_input, .. }) = r.decision.as_mut()
    {
        sanitize_without_duplicate_fact(
            captures,
            &mut r.payload_facts,
            "tool_result",
            final_input,
        )?;
    }
    if let Some(x) = r.provider_outcome.as_mut() {
        sanitize(
            captures,
            &mut r.payload_facts,
            "provider_output",
            &mut x.value,
        )?;
        if let Some(v) = x.receipt.as_mut() {
            sanitize(captures, &mut r.payload_facts, "provider_receipt", v)?
        }
    }
    if let Some(x) = r.reconciliation.as_mut() {
        if let Some(v) = x.evidence.as_mut() {
            sanitize(captures, &mut r.payload_facts, "native_observation", v)?
        }
    }
    if let Some(x) = r.delivered_projection.as_mut() {
        sanitize(
            captures,
            &mut r.payload_facts,
            "model_visible_capture",
            &mut x.value,
        )?
    }
    Ok(())
}

/// A transformed admission decision and the final provider request commonly
/// name the same value.  Bound both persisted fields, but retain a single
/// payload fact and content-addressed capture when they do.
fn sanitize_without_duplicate_fact(
    captures: &Path,
    facts: &mut Vec<PayloadFact>,
    field: &str,
    value: &mut Value,
) -> HostResult<()> {
    let before = facts.len();
    sanitize(captures, facts, field, value)?;
    let duplicate = &facts[before];
    if facts[..before].iter().any(|fact| {
        fact.field == duplicate.field
            && fact.sha256 == duplicate.sha256
            && fact.original_bytes == duplicate.original_bytes
    }) {
        facts.remove(before);
    }
    Ok(())
}

/// A lifecycle row must describe the state at that transition, but it cannot
/// duplicate even an inline payload at every transition.  The current record
/// owns payload values/captures; each historical row keeps only the already
/// durable payload identity and a marker.  Facts, decision, status and timing
/// remain the values that existed at that exact transition.
fn compact_history_snapshot(r: &mut ActionRecord) {
    let marker = |field: &str, facts: &[PayloadFact]| {
        let fact = facts.iter().find(|fact| fact.field == field);
        json!({"status":"payload_not_retained_in_history", "field":field,
               "sha256":fact.map(|fact| fact.sha256.as_str()),
               "original_bytes":fact.map(|fact| fact.original_bytes)})
    };
    r.original_proposal.input = marker("request", &r.payload_facts);
    if let Some(request) = r.final_request.as_mut() {
        request.final_input = marker("tool_result", &r.payload_facts);
    }
    if let Some(outcome) = r.provider_outcome.as_mut() {
        outcome.value = marker("provider_output", &r.payload_facts);
        if outcome.receipt.is_some() {
            outcome.receipt = Some(marker("provider_receipt", &r.payload_facts));
        }
    }
    if let Some(reconciliation) = r.reconciliation.as_mut() {
        if reconciliation.evidence.is_some() {
            reconciliation.evidence = Some(marker("native_observation", &r.payload_facts));
        }
    }
    if let Some(projection) = r.delivered_projection.as_mut() {
        projection.value = marker("model_visible_capture", &r.payload_facts);
    }
    if let Some(arris_agent_contracts::Decision::Proceed { final_input, .. }) = r.decision.as_mut()
    {
        *final_input =
            json!({"status":"payload_not_retained_in_history", "field":"decision_input"});
    }
    // These are accumulated working details.  The current record owns them;
    // repeating them at every transition would turn a semantic history into
    // an unbounded amplification.  Payload identity remains in the marker
    // above, and status, decision, caller/fence and durable facts remain.
    r.payload_facts.clear();
    r.rule_observations.clear();
    r.final_request = None;
    r.delivery_attempts.clear();
    r.cancellation_observations.clear();
    r.deferred_owner = None;
}
impl ActionStore for SqliteActionStore {
    fn append(&mut self, mut r: ActionRecord) -> HostResult<ActionRecord> {
        let old = self.inspect(&r.action_id)?;
        match old {
            None => {
                if r.status != ActionStatus::Proposed || r.record_version != 1 {
                    return Err(HostError::new(
                        "invalid_transition",
                        "a new action must start at Proposed version 1",
                    ));
                }
                self.reclaim_before_effect()?
            }
            Some(ref o)
                if r.record_version != o.record_version + 1
                    || !valid_transition(o.status, r.status) =>
            {
                return Err(HostError::new(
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
        self.sanitize(&mut durable)?;
        let tx = self.connection.transaction().map_err(sql_error)?;
        tx.execute("INSERT INTO action_events(action_id,record_version,status,record_json,created_at_ms) VALUES(?1,?2,?3,'{}',?4)",params![r.action_id.as_str(),r.record_version as i64,status_name(r.status),r.updated_at_ms as i64]).map_err(sql_error)?;
        r.sequence = tx.last_insert_rowid() as u64;
        durable.sequence = r.sequence;
        let mut history = durable.clone();
        compact_history_snapshot(&mut history);
        tx.execute(
            "UPDATE action_events SET record_json=?1 WHERE sequence=?2",
            params![
                serde_json::to_string(&history).map_err(json_error)?,
                r.sequence as i64
            ],
        )
        .map_err(sql_error)?;
        let terminal: Option<i64> = r.status.is_terminal().then_some(r.updated_at_ms as i64);
        tx.execute("INSERT INTO action_records(action_id,record_version,sequence,status,created_at_ms,updated_at_ms,terminal_at_ms,record_json) VALUES(?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT(action_id) DO UPDATE SET record_version=excluded.record_version,sequence=excluded.sequence,status=excluded.status,updated_at_ms=excluded.updated_at_ms,terminal_at_ms=excluded.terminal_at_ms,record_json=excluded.record_json",params![r.action_id.as_str(),r.record_version as i64,r.sequence as i64,status_name(r.status),r.created_at_ms as i64,r.updated_at_ms as i64,terminal,serde_json::to_string(&durable).map_err(json_error)?]).map_err(sql_error)?;
        tx.commit().map_err(sql_error)?;
        if r.status.is_terminal() {
            self.reclaim_actions(0)?
        }
        Ok(r)
    }
    fn inspect(&self, id: &ActionId) -> HostResult<Option<ActionRecord>> {
        self.connection
            .query_row(
                "SELECT record_json FROM action_records WHERE action_id=?1",
                [id.as_str()],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .map_err(sql_error)?
            .map(|v| decode(&v))
            .transpose()
    }
    fn list_pending(&self) -> HostResult<Vec<ActionRecord>> {
        let mut s=self.connection.prepare("SELECT record_json FROM action_records WHERE status NOT IN ('Refused','Delivered') ORDER BY sequence").map_err(sql_error)?;
        let rows = s
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(sql_error)?;
        rows.map(|r| decode(&r.map_err(sql_error)?)).collect()
    }
    fn reopen(&mut self) -> HostResult<Vec<ActionRecord>> {
        let pending = self.list_pending()?;
        for r in pending.iter().filter(|r| r.status == ActionStatus::Running) {
            let mut u = r.clone();
            u.record_version += 1;
            u.updated_at_ms = crate::now_ms();
            u.status = ActionStatus::OutcomeUncertain;
            u.reconciliation = Some(Reconciliation {
                disposition: "required_after_unacknowledged_execution".into(),
                evidence: None,
            });
            self.append(u)?;
        }
        self.list_pending()
    }
}
fn sanitize(
    dir: &Path,
    facts: &mut Vec<PayloadFact>,
    field: &str,
    value: &mut Value,
) -> HostResult<()> {
    let bytes = serde_json::to_vec(value).map_err(json_error)?;
    let sha256 = format!("{:x}", Sha256::digest(&bytes));
    let original_bytes = bytes.len() as u64;
    if original_bytes <= INLINE_PAYLOAD_LIMIT {
        facts.push(PayloadFact {
            field: field.into(),
            sha256,
            original_bytes,
            disposition: "inline".into(),
            capture_id: None,
            omission_reason: None,
        });
        return Ok(());
    }
    if original_bytes > CAPTURE_LIMIT {
        facts.push(PayloadFact {
            field: field.into(),
            sha256,
            original_bytes,
            disposition: "omitted".into(),
            capture_id: None,
            omission_reason: Some("omitted_over_capture_limit".into()),
        });
        *value = json!({"status":"omitted_over_capture_limit","original_bytes":original_bytes});
        return Ok(());
    }
    let id = CaptureId::parse(format!("capture:{sha256}"))
        .map_err(|e| HostError::new("capture_id", e.to_string()))?;
    let path = dir.join(format!("{sha256}.json"));
    if !path.exists() {
        if capture_bytes(dir)?.saturating_add(original_bytes) > CAPTURE_TOTAL_LIMIT {
            facts.push(PayloadFact {
                field: field.into(),
                sha256,
                original_bytes,
                disposition: "omitted".into(),
                capture_id: None,
                omission_reason: Some("omitted_over_capture_limit".into()),
            });
            *value = json!({"status":"omitted_over_capture_limit","original_bytes":original_bytes});
            return Ok(());
        }
        let temp = dir.join(format!(".{sha256}.{}.tmp", Uuid::new_v4()));
        let mut f = File::create(&temp).map_err(io_error)?;
        f.write_all(&bytes).map_err(io_error)?;
        f.sync_all().map_err(io_error)?;
        fs::rename(temp, path).map_err(io_error)?
    }
    facts.push(PayloadFact {
        field: field.into(),
        sha256,
        original_bytes,
        disposition: "captured".into(),
        capture_id: Some(id.clone()),
        omission_reason: None,
    });
    *value = json!({"status":"captured","capture_id":id.as_str(),"original_bytes":original_bytes});
    Ok(())
}
fn migrate_legacy(c: &Connection, dir: &Path) -> HostResult<()> {
    let n: i64 = c
        .query_row("SELECT COUNT(*) FROM action_records", [], |r| r.get(0))
        .map_err(sql_error)?;
    if n != 0 {
        return Ok(());
    }
    let mut s = c
        .prepare("SELECT sequence,record_json FROM action_events WHERE record_json!='{}' ORDER BY sequence")
        .map_err(sql_error)?;
    let old: Vec<(i64, String)> = s
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .map_err(sql_error)?
        .collect::<Result<_, _>>()
        .map_err(sql_error)?;
    drop(s);
    if old.is_empty() {
        return Ok(());
    }
    // Preserve every old transition as a bounded snapshot.  Choosing only the
    // latest version would make a proposed/admitted row claim effects or
    // delivery facts that happened later in the lifecycle.
    let mut latest = std::collections::BTreeMap::new();
    c.execute("DELETE FROM action_events", [])
        .map_err(sql_error)?;
    for (sequence, x) in old {
        let mut r = decode(&x)?;
        sanitize_action(dir, &mut r)?;
        c.execute("INSERT INTO action_events(sequence,action_id,record_version,status,record_json,created_at_ms) VALUES(?1,?2,?3,?4,'{}',?5)",params![sequence,r.action_id.as_str(),r.record_version as i64,status_name(r.status),r.updated_at_ms as i64]).map_err(sql_error)?;
        r.sequence = sequence as u64;
        let mut history = r.clone();
        compact_history_snapshot(&mut history);
        c.execute(
            "UPDATE action_events SET record_json=?1 WHERE sequence=?2",
            params![
                serde_json::to_string(&history).map_err(json_error)?,
                sequence
            ],
        )
        .map_err(sql_error)?;
        latest.insert(r.action_id.as_str().to_owned(), r);
    }
    for (_, r) in latest {
        c.execute("INSERT INTO action_records(action_id,record_version,sequence,status,created_at_ms,updated_at_ms,terminal_at_ms,record_json) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![r.action_id.as_str(),r.record_version as i64,r.sequence as i64,status_name(r.status),r.created_at_ms as i64,r.updated_at_ms as i64,r.status.is_terminal().then_some(r.updated_at_ms as i64),serde_json::to_string(&r).map_err(json_error)?]).map_err(sql_error)?;
    }
    c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); VACUUM;")
        .map_err(sql_error)
}

/// Before the bounded split, host events shared action-journal.sqlite3.  Move
/// them exactly once into the independently bounded journal.  Inserting by
/// sequence is idempotent, so a crash between destination insertion and source
/// deletion can only replay the same event, never lose it.
fn migrate_legacy_host_events(action: &Connection, events: &Connection) -> HostResult<()> {
    let exists: Option<String> = action
        .query_row(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='host_events'",
            [],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error)?;
    if exists.is_none() {
        return Ok(());
    }
    let mut statement = action
        .prepare("SELECT sequence,event_json FROM host_events ORDER BY sequence")
        .map_err(sql_error)?;
    let rows: Vec<(i64, String)> = statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .map_err(sql_error)?
        .collect::<Result<_, _>>()
        .map_err(sql_error)?;
    drop(statement);
    for (sequence, encoded) in rows {
        let event: HostEvent = serde_json::from_str(&encoded).map_err(json_error)?;
        events.execute(
            "INSERT OR IGNORE INTO host_events(sequence,event_json,terminal,created_at_ms) VALUES(?1,?2,?3,?4)",
            params![sequence, encoded, event_is_terminal(&event) as i64, crate::now_ms() as i64],
        ).map_err(sql_error)?;
    }
    action
        .execute("DELETE FROM host_events", [])
        .map_err(sql_error)?;
    Ok(())
}
fn configure(c: &Connection) -> HostResult<()> {
    c.pragma_update(None, "journal_mode", "WAL")
        .map_err(sql_error)?;
    c.pragma_update(None, "synchronous", "FULL")
        .map_err(sql_error)?;
    Ok(())
}
fn capture_bytes(dir: &Path) -> HostResult<u64> {
    fs::read_dir(dir).map_err(io_error)?.try_fold(0u64, |n, e| {
        let e = e.map_err(io_error)?;
        Ok(if e.file_type().map_err(io_error)?.is_file() {
            n.saturating_add(e.metadata().map_err(io_error)?.len())
        } else {
            n
        })
    })
}
fn sqlite_bytes(p: &Path) -> u64 {
    [
        p.to_path_buf(),
        PathBuf::from(format!("{}-wal", p.display())),
        PathBuf::from(format!("{}-shm", p.display())),
    ]
    .iter()
    .filter_map(|p| fs::metadata(p).ok())
    .map(|m| m.len())
    .sum()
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
fn parse_status(s: &str) -> HostResult<ActionStatus> {
    match s {
        "Proposed" => Ok(ActionStatus::Proposed),
        "Refused" => Ok(ActionStatus::Refused),
        "Deferred" => Ok(ActionStatus::Deferred),
        "DispatchPrepared" => Ok(ActionStatus::DispatchPrepared),
        "Running" => Ok(ActionStatus::Running),
        "OutcomeKnown" => Ok(ActionStatus::OutcomeKnown),
        "OutcomeUncertain" => Ok(ActionStatus::OutcomeUncertain),
        "DeliveryPending" => Ok(ActionStatus::DeliveryPending),
        "Delivered" => Ok(ActionStatus::Delivered),
        _ => Err(HostError::new("journal_status", s)),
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
fn event_is_terminal(e: &HostEvent) -> bool {
    match e {
        HostEvent::Terminal { .. } => true,
        HostEvent::Action { status, .. } => status.is_terminal(),
        _ => false,
    }
}
fn event_kind(e: &HostEvent) -> &'static str {
    match e {
        HostEvent::Action { .. } => "action",
        HostEvent::Terminal { .. } => "terminal",
        HostEvent::Progress { .. } => "progress",
        HostEvent::Gap { .. } => "gap",
    }
}
fn decode(s: &str) -> HostResult<ActionRecord> {
    serde_json::from_str(s).map_err(json_error)
}
fn json_error(e: serde_json::Error) -> HostError {
    HostError::new("journal_json", e.to_string())
}
fn sql_error(e: rusqlite::Error) -> HostError {
    HostError::new("journal_sqlite", e.to_string())
}
fn io_error(e: std::io::Error) -> HostError {
    HostError::new("journal_io", e.to_string())
}
