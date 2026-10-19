//! The seat model (docs/cardo-projections-v1.md §9 row 2a): state tables
//! `proof_seats` and `proof_runtimes` beside an S2 ledger named `seats`, in
//! `serve --ledger`'s file. `cardo-proof seats --ledger PATH …` is the product
//! writing them from another process, each state change in one transaction
//! with the ledger row that names it. `serve --ledger` projects them into any
//! document through a `LedgerIngest` binding of `proofseat.project`, an
//! in-process worker (B1, S5).
//!
//! A row names a seat, or a seat and a runtime, and the projector re-reads
//! what it names (§2), so a removed seat appends a row for each of its
//! runtimes too. `CARDO_PROOF_SEAT_PAUSE_MS` holds every projector read open,
//! so the `ingest_ledger` class can kill the host mid-catch-up.

use cardo_runtime::core_adapter::CoreAdapter;
use cardo_runtime::ingest::{Applied, BootstrapPage, LedgerIngest, Projector, ProjectorError};
use cardo_store::ledger::{Ledger, LedgerRow};
use cardo_store::{Mode, schema};
use nonvisual_domain::NonvisualDomain;
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde_json::{Map, Value, json};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

const LEDGER: &str = "seats";
const PROVIDER: &str = "proofseat";
const OPERATION: &str = "proofseat.project";
const SEAT: &str = "proofseat.seat";
const RUNTIME: &str = "proofseat.runtime";
/// Rows per read: small, so a catch-up takes many runs.
const BATCH: usize = 20;
/// Seats per bootstrap page.
const PAGE: usize = 50;

fn connect(path: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open(path)?;
    conn.busy_timeout(Duration::from_secs(5))?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    Ok(conn)
}

/// Opens `path` with cardo-store's schema, the seat tables and the ledger.
fn open(path: &Path) -> Connection {
    let mut conn = connect(path).expect("open the seat database");
    schema()
        .migrate(&mut conn, Mode::Apply)
        .expect("apply cardo-store's schema");
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS proof_seats (
             seat TEXT PRIMARY KEY, status TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS proof_runtimes (
             runtime TEXT PRIMARY KEY, seat TEXT NOT NULL, state TEXT NOT NULL);",
    )
    .expect("create the seat tables");
    Ledger::new(LEDGER)
        .open(&conn)
        .expect("open the seat ledger");
    conn
}

/// The `proofseat` provider: the two observation types and the ingest
/// operation that projects them.
pub fn declarations() -> Value {
    let text = json!({"kind": "string", "nonblank": true});
    json!({
        "provider": PROVIDER,
        "version": "1",
        "node_families": [{"name": PROVIDER, "domain_attributes": {
            "kind": "object", "fields": {"source": text}, "required": ["source"]}}],
        "node_types": [
            {"name": SEAT, "schema_version": 1, "family": PROVIDER, "root": true,
             "validate": false, "natural_key": ["seat"], "observation": true,
             "description": "a seat, projected from the seat model",
             "payload": {"kind": "object", "required": ["seat", "status"],
                         "fields": {"seat": text, "status": text}}},
            {"name": RUNTIME, "schema_version": 1, "family": PROVIDER, "root": true,
             "validate": false, "natural_key": ["runtime"], "observation": true,
             "description": "a seat's runtime, projected from the seat model",
             "payload": {"kind": "object", "required": ["runtime", "seat", "state"],
                         "fields": {"runtime": text, "seat": text, "state": text}}},
        ],
        "operations": [{
            "name": OPERATION, "kind": "ingest", "writes": [SEAT, RUNTIME],
            "description": "project the seat model from its ledger (LedgerIngest)",
            "input": {"kind": "object", "fields": {}},
            "output": {"kind": "object", "fields": {}},
        }],
    })
}

/// Registers `proofseat.project`'s in-process worker over the seat model at
/// `path`.
pub fn register(adapter: &mut CoreAdapter<NonvisualDomain>, path: &Path) {
    drop(open(path));
    let at = path.to_path_buf();
    let source = Arc::new(
        Ledger::new(LEDGER)
            .source(move || connect(&at))
            .expect("read the seat ledger"),
    );
    let pause = std::env::var("CARDO_PROOF_SEAT_PAUSE_MS")
        .ok()
        .and_then(|ms| ms.parse().ok())
        .map_or(Duration::ZERO, Duration::from_millis);
    let path = path.to_path_buf();
    adapter.in_process_worker(PROVIDER, move || {
        Box::new(
            LedgerIngest::new(
                OPERATION,
                source.clone(),
                Seats {
                    path: path.clone(),
                    conn: None,
                    pause,
                },
            )
            .batch(BATCH),
        )
    });
}

/// The seat model's projector.
struct Seats {
    path: PathBuf,
    conn: Option<Connection>,
    pause: Duration,
}

impl Seats {
    /// One short read transaction. The connection is reopened after an error.
    fn read<T>(
        &mut self,
        read: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, ProjectorError> {
        std::thread::sleep(self.pause);
        let failed =
            |error: rusqlite::Error| ProjectorError::new("seats_unreadable", error.to_string());
        if self.conn.is_none() {
            self.conn = Some(connect(&self.path).map_err(failed)?);
        }
        let conn = self.conn.as_mut().expect("seat connection");
        let outcome = (|| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
            let value = read(&tx)?;
            tx.commit()?;
            Ok(value)
        })();
        if outcome.is_err() {
            self.conn = None;
        }
        outcome.map_err(failed)
    }
}

fn seat(tx: &Transaction<'_>, seat: &str) -> rusqlite::Result<Value> {
    let status: Option<String> = tx
        .query_row(
            "SELECT status FROM proof_seats WHERE seat = ?1",
            params![seat],
            |row| row.get(0),
        )
        .optional()?;
    let key = json!({"seat": seat});
    Ok(match status {
        Some(status) => json!({"kind": "upsert", "type": SEAT, "key": key,
                               "payload": {"seat": seat, "status": status}}),
        None => json!({"kind": "remove_by_key", "type": SEAT, "key": key}),
    })
}

fn runtime(tx: &Transaction<'_>, runtime: &str) -> rusqlite::Result<Value> {
    let state: Option<(String, String)> = tx
        .query_row(
            "SELECT seat, state FROM proof_runtimes WHERE runtime = ?1",
            params![runtime],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let key = json!({"runtime": runtime});
    Ok(match state {
        Some((seat, state)) => json!({"kind": "upsert", "type": RUNTIME, "key": key,
                                      "payload": {"runtime": runtime, "seat": seat, "state": state}}),
        None => json!({"kind": "remove_by_key", "type": RUNTIME, "key": key}),
    })
}

impl Projector for Seats {
    /// Seats in key order after the page's last seat, each with its
    /// runtimes, read with the ledger's position in one transaction.
    fn bootstrap(
        &mut self,
        page: Option<Value>,
        limit: usize,
    ) -> Result<BootstrapPage, ProjectorError> {
        let after = page
            .as_ref()
            .and_then(|page| page["after"].as_str())
            .unwrap_or("")
            .to_owned();
        self.read(|tx| {
            let at = Ledger::new(LEDGER)
                .position(tx)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            let seats: Vec<String> = tx
                .prepare("SELECT seat FROM proof_seats WHERE seat > ?1 ORDER BY seat LIMIT ?2")?
                .query_map(params![after, PAGE as i64 + 1], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            let mut edits = Vec::new();
            let mut last = None;
            for name in seats.iter().take(PAGE) {
                let runtimes: Vec<String> = tx
                    .prepare("SELECT runtime FROM proof_runtimes WHERE seat = ?1 ORDER BY runtime")?
                    .query_map(params![name], |row| row.get(0))?
                    .collect::<rusqlite::Result<_>>()?;
                if last.is_some() && edits.len() + 1 + runtimes.len() > limit {
                    break;
                }
                edits.push(seat(tx, name)?);
                for name in &runtimes {
                    edits.push(runtime(tx, name)?);
                }
                last = Some(name.clone());
            }
            let next = match last {
                Some(last) if seats.last() != Some(&last) => Some(json!({"after": last})),
                _ => None,
            };
            Ok(BootstrapPage { edits, next, at })
        })
    }

    /// The seat and runtime each row names, as they are now.
    fn apply(&mut self, rows: &[LedgerRow], limit: usize) -> Result<Applied, ProjectorError> {
        self.read(|tx| {
            let mut edits = Vec::new();
            let mut handled = 0;
            for row in rows {
                let named = |key: &str| row.identity.get(key).and_then(Value::as_str);
                let mut row_edits = Vec::new();
                if let Some(name) = named("seat") {
                    row_edits.push(seat(tx, name)?);
                }
                if let Some(name) = named("runtime") {
                    row_edits.push(runtime(tx, name)?);
                }
                if handled > 0 && edits.len() + row_edits.len() > limit {
                    break;
                }
                edits.extend(row_edits);
                handled += 1;
            }
            Ok(Applied { edits, handled })
        })
    }
}

/// `cardo-proof seats --ledger PATH (put SEAT STATUS | runtime SEAT RUNTIME
/// STATE | remove SEAT | bulk PREFIX N)`. Each verb is one transaction that
/// changes state and appends the rows naming it. Prints one JSON line with
/// the appended seqs' count and the ledger's head.
pub fn command(path: &Path, args: &[&str]) {
    let mut conn = open(path);
    let ledger = Ledger::new(LEDGER);
    let tx = conn.transaction().expect("begin");
    let append = |kind: &str, names: &[(&str, &str)]| {
        let identity: Map<String, Value> = names
            .iter()
            .map(|(key, value)| ((*key).to_owned(), json!(value)))
            .collect();
        ledger
            .append(&tx, kind, &identity, &json!({}))
            .expect("append")
    };
    let rows = match args {
        ["put", name, status] => {
            tx.execute(
                "INSERT INTO proof_seats (seat, status) VALUES (?1, ?2)
                 ON CONFLICT (seat) DO UPDATE SET status = excluded.status",
                params![name, status],
            )
            .expect("put seat");
            vec![append("seat.changed", &[("seat", name)])]
        }
        ["runtime", name, id, state] => {
            tx.execute(
                "INSERT INTO proof_runtimes (runtime, seat, state) VALUES (?1, ?2, ?3)
                 ON CONFLICT (runtime) DO UPDATE SET seat = excluded.seat, state = excluded.state",
                params![id, name, state],
            )
            .expect("put runtime");
            vec![append(
                "runtime.changed",
                &[("seat", name), ("runtime", id)],
            )]
        }
        ["remove", name] => {
            let runtimes: Vec<String> = tx
                .prepare("SELECT runtime FROM proof_runtimes WHERE seat = ?1")
                .expect("prepare")
                .query_map(params![name], |row| row.get(0))
                .expect("runtimes")
                .collect::<rusqlite::Result<_>>()
                .expect("runtimes");
            tx.execute("DELETE FROM proof_runtimes WHERE seat = ?1", params![name])
                .expect("remove runtimes");
            tx.execute("DELETE FROM proof_seats WHERE seat = ?1", params![name])
                .expect("remove seat");
            let mut rows: Vec<i64> = runtimes
                .iter()
                .map(|id| append("runtime.changed", &[("seat", name), ("runtime", id)]))
                .collect();
            rows.push(append("seat.removed", &[("seat", name)]));
            rows
        }
        ["bulk", prefix, count] => {
            let count: usize = count.parse().expect("a count");
            (0..count)
                .map(|n| {
                    let name = format!("{prefix}-{n:05}");
                    tx.execute(
                        "INSERT INTO proof_seats (seat, status) VALUES (?1, 'live')
                         ON CONFLICT (seat) DO UPDATE SET status = excluded.status",
                        params![name],
                    )
                    .expect("put seat");
                    append("seat.changed", &[("seat", &name)])
                })
                .collect()
        }
        other => panic!("unknown seats command {other:?}"),
    };
    let head = ledger.position(&tx).expect("position").seq;
    tx.commit().expect("commit");
    println!("{}", json!({"rows": rows.len(), "head": head}));
}
