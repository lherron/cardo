use arris_agent_contracts::{
    ACTION_RETENTION_LIMIT, ActionId, ActionRecord, ActionStatus, ActionStore, HostError,
    HostEvent, HostResult, Reconciliation,
};
use rusqlite::{Connection, OptionalExtension, params};
use std::fs;
use std::path::{Path, PathBuf};

pub struct SqliteActionStore {
    path: PathBuf,
    connection: Connection,
}

impl SqliteActionStore {
    pub fn open(run_root: impl AsRef<Path>) -> HostResult<Self> {
        let host_dir = run_root.as_ref().join("host");
        fs::create_dir_all(host_dir.join("captures")).map_err(io_error)?;
        let path = host_dir.join("action-journal.sqlite3");
        let connection = Connection::open(&path).map_err(sql_error)?;
        connection
            .pragma_update(None, "journal_mode", "WAL")
            .map_err(sql_error)?;
        connection
            .pragma_update(None, "synchronous", "FULL")
            .map_err(sql_error)?;
        connection
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS action_events (
                sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                action_id TEXT NOT NULL,
                record_version INTEGER NOT NULL,
                status TEXT NOT NULL,
                record_json TEXT NOT NULL,
                created_at_ms INTEGER NOT NULL,
                UNIQUE(action_id, record_version)
             );
             CREATE INDEX IF NOT EXISTS action_events_latest
                ON action_events(action_id, record_version DESC);
             CREATE TABLE IF NOT EXISTS host_events (
                sequence INTEGER PRIMARY KEY,
                event_json TEXT NOT NULL
             );",
            )
            .map_err(sql_error)?;
        Ok(Self { path, connection })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn pragmas(&self) -> HostResult<(String, u32)> {
        let mode = self
            .connection
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .map_err(sql_error)?;
        let synchronous: i64 = self
            .connection
            .query_row("PRAGMA synchronous", [], |row| row.get(0))
            .map_err(sql_error)?;
        Ok((mode, synchronous as u32))
    }

    pub fn history(&self, action_id: &ActionId) -> HostResult<Vec<ActionRecord>> {
        let mut statement = self.connection.prepare(
            "SELECT record_json FROM action_events WHERE action_id = ?1 ORDER BY record_version"
        ).map_err(sql_error)?;
        let rows = statement
            .query_map([action_id.as_str()], |row| row.get::<_, String>(0))
            .map_err(sql_error)?;
        rows.map(|row| decode(&row.map_err(sql_error)?)).collect()
    }

    pub fn append_host_event(&mut self, event: &HostEvent) -> HostResult<()> {
        let sequence = event_sequence(event);
        let encoded = serde_json::to_string(event).map_err(json_error)?;
        self.connection
            .execute(
                "INSERT OR REPLACE INTO host_events(sequence, event_json) VALUES (?1, ?2)",
                params![sequence as i64, encoded],
            )
            .map_err(sql_error)?;
        Ok(())
    }

    pub fn replay_host_events(&self) -> HostResult<Vec<HostEvent>> {
        let mut statement = self
            .connection
            .prepare("SELECT event_json FROM host_events ORDER BY sequence")
            .map_err(sql_error)?;
        let rows = statement
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(sql_error)?;
        rows.map(|row| serde_json::from_str(&row.map_err(sql_error)?).map_err(json_error))
            .collect()
    }

    fn action_count(&self) -> HostResult<u64> {
        let count: i64 = self
            .connection
            .query_row(
                "SELECT COUNT(DISTINCT action_id) FROM action_events",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error)?;
        Ok(count as u64)
    }
}

impl ActionStore for SqliteActionStore {
    fn append(&mut self, mut record: ActionRecord) -> HostResult<ActionRecord> {
        let previous = self.inspect(&record.action_id)?;
        match previous {
            None => {
                if record.status != ActionStatus::Proposed || record.record_version != 1 {
                    return Err(HostError::new(
                        "invalid_transition",
                        "a new action must start at Proposed version 1",
                    ));
                }
                if self.action_count()? >= ACTION_RETENTION_LIMIT {
                    return Err(HostError::new(
                        "action_capacity",
                        "10,000-action retention capacity reached",
                    ));
                }
            }
            Some(ref old) => {
                if record.record_version != old.record_version + 1
                    || !valid_transition(old.status, record.status)
                {
                    return Err(HostError::new(
                        "invalid_transition",
                        format!(
                            "invalid {:?} v{} -> {:?} v{}",
                            old.status, old.record_version, record.status, record.record_version
                        ),
                    ));
                }
            }
        }

        let transaction = self.connection.transaction().map_err(sql_error)?;
        transaction.execute(
            "INSERT INTO action_events(action_id, record_version, status, record_json, created_at_ms)
             VALUES (?1, ?2, ?3, '{}', ?4)",
            params![record.action_id.as_str(), record.record_version as i64, format!("{:?}", record.status), record.updated_at_ms as i64],
        ).map_err(sql_error)?;
        record.sequence = transaction.last_insert_rowid() as u64;
        let encoded = serde_json::to_string(&record).map_err(json_error)?;
        transaction
            .execute(
                "UPDATE action_events SET record_json = ?1 WHERE sequence = ?2",
                params![encoded, record.sequence as i64],
            )
            .map_err(sql_error)?;
        transaction.commit().map_err(sql_error)?;
        Ok(record)
    }

    fn inspect(&self, action_id: &ActionId) -> HostResult<Option<ActionRecord>> {
        let encoded = self.connection.query_row(
            "SELECT record_json FROM action_events WHERE action_id = ?1 ORDER BY record_version DESC LIMIT 1",
            [action_id.as_str()], |row| row.get::<_, String>(0),
        ).optional().map_err(sql_error)?;
        encoded.map(|value| decode(&value)).transpose()
    }

    fn list_pending(&self) -> HostResult<Vec<ActionRecord>> {
        let mut statement = self.connection.prepare(
            "SELECT a.record_json FROM action_events a
             JOIN (SELECT action_id, MAX(record_version) version FROM action_events GROUP BY action_id) latest
             ON a.action_id = latest.action_id AND a.record_version = latest.version
             WHERE a.status NOT IN ('Refused', 'Delivered') ORDER BY a.sequence"
        ).map_err(sql_error)?;
        let rows = statement
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(sql_error)?;
        rows.map(|row| decode(&row.map_err(sql_error)?)).collect()
    }

    fn reopen(&mut self) -> HostResult<Vec<ActionRecord>> {
        let pending = self.list_pending()?;
        for record in pending
            .iter()
            .filter(|record| record.status == ActionStatus::Running)
        {
            let mut uncertain = record.clone();
            uncertain.record_version += 1;
            uncertain.updated_at_ms = crate::now_ms();
            uncertain.status = ActionStatus::OutcomeUncertain;
            uncertain.reconciliation = Some(Reconciliation {
                disposition: "required_after_unacknowledged_execution".into(),
                evidence: None,
            });
            self.append(uncertain)?;
        }
        self.list_pending()
    }
}

fn valid_transition(from: ActionStatus, to: ActionStatus) -> bool {
    use ActionStatus::*;
    matches!(
        (from, to),
        (Proposed, Proposed | Refused | Deferred | DispatchPrepared)
            | (Deferred, Deferred | Refused | DispatchPrepared)
            // A configured-MCP `consume` that refuses at the final pre-call
            // point, or an abandon of a call known not to have crossed it,
            // performs no provider work: the prepared dispatch ends refused.
            | (DispatchPrepared, Running | Refused)
            | (Running, OutcomeKnown | OutcomeUncertain)
            | (OutcomeKnown, DeliveryPending)
            // A reconciliation attempt that cannot confirm the effect is
            // itself a durable fact; the action stays uncertain.
            | (OutcomeUncertain, OutcomeKnown | OutcomeUncertain)
            | (DeliveryPending, DeliveryPending | Delivered)
    )
}

fn event_sequence(event: &HostEvent) -> u64 {
    match event {
        HostEvent::Action { sequence, .. }
        | HostEvent::Terminal { sequence, .. }
        | HostEvent::Progress { sequence, .. }
        | HostEvent::Gap {
            first_sequence: sequence,
            ..
        } => *sequence,
    }
}

fn decode(encoded: &str) -> HostResult<ActionRecord> {
    serde_json::from_str(encoded).map_err(json_error)
}

fn sql_error(error: rusqlite::Error) -> HostError {
    HostError::new("journal_sqlite", error.to_string())
}
fn json_error(error: serde_json::Error) -> HostError {
    HostError::new("journal_json", error.to_string())
}
fn io_error(error: std::io::Error) -> HostError {
    HostError::new("journal_io", error.to_string())
}
