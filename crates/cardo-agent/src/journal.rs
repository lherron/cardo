use arris_agent_contracts::{
    ACTION_JOURNAL_LIMIT, ACTION_RETENTION_LIMIT, ActionId, ActionRecord, ActionStatus,
    ActionStore, CAPTURE_LIMIT, CAPTURE_TOTAL_LIMIT, CaptureId, EVENT_JOURNAL_LIMIT, HostError,
    HostEvent, HostResult, INLINE_PAYLOAD_LIMIT, PayloadFact, Reconciliation,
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
        Ok(Self {
            path,
            event_path,
            captures,
            connection,
            event_connection,
        })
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
    pub fn history(&self, id: &ActionId) -> HostResult<Vec<ActionRecord>> {
        let Some(latest) = self.inspect(id)? else {
            return Ok(vec![]);
        };
        let mut s=self.connection.prepare("SELECT sequence,record_version,status FROM action_events WHERE action_id=?1 ORDER BY record_version").map_err(sql_error)?;
        let rows = s
            .query_map([id.as_str()], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })
            .map_err(sql_error)?;
        rows.map(|x| {
            let (a, b, c) = x.map_err(sql_error)?;
            let mut r = latest.clone();
            r.sequence = a as u64;
            r.record_version = b as u64;
            r.status = parse_status(&c)?;
            Ok(r)
        })
        .collect()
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
        while self.storage_bytes().saturating_add(required) > ACTION_JOURNAL_LIMIT {
            if !self.retire_one()? {
                break;
            }
            retired = true
        }
        if retired {
            self.vacuum_actions()?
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
        self.connection.execute("INSERT OR REPLACE INTO action_tombstones(action_id,retired_at_ms,expires_at_ms,status,facts_json,payload_facts_json) VALUES(?1,?2,?3,?4,?5,?6)",params![id,now as i64,now.saturating_add(TERMINAL_TOMBSTONE_RETENTION_MS)as i64,status_name(record.status),serde_json::to_string(&record.facts).map_err(json_error)?,serde_json::to_string(&record.payload_facts).map_err(json_error)?]).map_err(sql_error)?;
        self.connection
            .execute("DELETE FROM action_events WHERE action_id=?1", [id])
            .map_err(sql_error)?;
        self.connection
            .execute("DELETE FROM action_records WHERE action_id=?1", [id])
            .map_err(sql_error)?;
        self.gc_captures()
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
            let row=self.event_connection.query_row("SELECT sequence,event_json FROM host_events WHERE terminal=1 ORDER BY sequence LIMIT 1",[],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?))).optional().map_err(sql_error)?;
            let Some((sequence, encoded)) = row else {
                return Err(HostError::new(
                    "event_durable_capacity_exhausted",
                    "the 64 MiB host-event journal has no reclaimable terminal event",
                ));
            };
            let event: HostEvent = serde_json::from_str(&encoded).map_err(json_error)?;
            self.event_connection.execute("INSERT OR REPLACE INTO host_event_tombstones(sequence,retired_at_ms,expires_at_ms,kind) VALUES(?1,?2,?3,?4)",params![sequence,now as i64,now.saturating_add(TERMINAL_TOMBSTONE_RETENTION_MS)as i64,event_kind(&event)]).map_err(sql_error)?;
            self.event_connection
                .execute("DELETE FROM host_events WHERE sequence=?1", [sequence])
                .map_err(sql_error)?;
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
        r.payload_facts.clear();
        sanitize(
            &self.captures,
            &mut r.payload_facts,
            "request",
            &mut r.original_proposal.input,
        )?;
        if let Some(x) = r.final_request.as_mut() {
            sanitize(
                &self.captures,
                &mut r.payload_facts,
                "tool_result",
                &mut x.final_input,
            )?
        }
        if let Some(x) = r.provider_outcome.as_mut() {
            sanitize(
                &self.captures,
                &mut r.payload_facts,
                "provider_output",
                &mut x.value,
            )?;
            if let Some(v) = x.receipt.as_mut() {
                sanitize(&self.captures, &mut r.payload_facts, "provider_receipt", v)?
            }
        }
        if let Some(x) = r.reconciliation.as_mut() {
            if let Some(v) = x.evidence.as_mut() {
                sanitize(
                    &self.captures,
                    &mut r.payload_facts,
                    "native_observation",
                    v,
                )?
            }
        }
        if let Some(x) = r.delivered_projection.as_mut() {
            sanitize(
                &self.captures,
                &mut r.payload_facts,
                "model_visible_capture",
                &mut x.value,
            )?
        }
        Ok(())
    }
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
    let mut s=c.prepare("SELECT record_json FROM action_events WHERE record_json!='{}' ORDER BY action_id,record_version DESC").map_err(sql_error)?;
    let old: Vec<String> = s
        .query_map([], |r| r.get(0))
        .map_err(sql_error)?
        .collect::<Result<_, _>>()
        .map_err(sql_error)?;
    drop(s);
    if old.is_empty() {
        return Ok(());
    }
    let mut latest = Vec::new();
    for x in old {
        let mut r = decode(&x)?;
        if latest
            .iter()
            .any(|q: &ActionRecord| q.action_id == r.action_id)
        {
            continue;
        }
        let mut f = Vec::new();
        sanitize(dir, &mut f, "request", &mut r.original_proposal.input)?;
        r.payload_facts = f;
        latest.push(r)
    }
    c.execute("DELETE FROM action_events", [])
        .map_err(sql_error)?;
    for r in latest {
        c.execute("INSERT INTO action_events(action_id,record_version,status,record_json,created_at_ms) VALUES(?1,?2,?3,'{}',?4)",params![r.action_id.as_str(),r.record_version as i64,status_name(r.status),r.updated_at_ms as i64]).map_err(sql_error)?;
        let seq = c.last_insert_rowid();
        c.execute("INSERT INTO action_records(action_id,record_version,sequence,status,created_at_ms,updated_at_ms,terminal_at_ms,record_json) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![r.action_id.as_str(),r.record_version as i64,seq,status_name(r.status),r.created_at_ms as i64,r.updated_at_ms as i64,r.status.is_terminal().then_some(r.updated_at_ms as i64),serde_json::to_string(&r).map_err(json_error)?]).map_err(sql_error)?;
    }
    c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); VACUUM;")
        .map_err(sql_error)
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
