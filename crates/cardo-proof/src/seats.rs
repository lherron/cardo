//! The seat model behind `cardo-proof serve --ledger PATH`: a product's own
//! tables, projected into a graph (`docs/cardo-projections-v1.md` §9).
//!
//! It proves that a graph rebuilt from a product's store equals the live one, and
//! that a feed resumes where it stopped. The tables `proof_seats` and
//! `proof_runtimes` sit beside a ledger named `seats`, in the same file.
//! `cardo-proof seats --ledger PATH …` is the product: it changes state and
//! appends the ledger row that names the change in one transaction. The
//! operation `proofseat.project` is a `LedgerIngest`, which runs in the kernel's
//! process.
//!
//! A row names a seat, or a seat and a runtime, and the projector re-reads what
//! it names. It writes by natural key only: a runtime's upsert names its seat as
//! its `proofseat.lineage` parent and as its `seat_ref` reference, and the kernel
//! resolves both (`docs/cardo-ingest-v1.md` §2.1.1). The reference cascades, so a
//! removed seat appends one row and its runtimes leave with it.
//! `CARDO_PROOF_SEAT_PAUSE_MS` slows every read, so a suite can kill the kernel
//! while it catches up.
//!
//! A seat may carry `live_until`, an RFC 3339 time, when it and its runtimes
//! leave the graph. The bootstrap reads only seats still live by the kernel's
//! clock, and every upsert carries `live_until`, so the runtime removes what time
//! ends (`docs/cardo-projections-v1.md` §4).

use crate::ledger::connect;
use cardo_runtime::clock::{Clock, millis, parse_rfc3339};
use cardo_runtime::core_adapter::CoreAdapter;
use cardo_runtime::ingest::{Applied, BootstrapPage, LedgerIngest, Projector, ProjectorError};
use cardo_store::ledger::{Ledger, LedgerRow};
use cardo_store::{Mode, schema};
use nonvisual_domain::NonvisualRules;
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use serde_json::{Map, Value, json};
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

const LEDGER: &str = "seats";
const PROVIDER: &str = "proofseat";
const OPERATION: &str = "proofseat.project";
const SEAT: &str = "proofseat.seat";
const RUNTIME: &str = "proofseat.runtime";
const LINEAGE: &str = "proofseat.lineage";
/// Rows per read: small, so a catch-up takes many runs.
const BATCH: usize = 20;
/// Seats per bootstrap page.
const PAGE: usize = 50;

/// Opens `path` with cardo-store's schema, the seat tables and the ledger.
fn open(path: &Path) -> Connection {
    let mut conn = connect(path).expect("open the seat database");
    schema()
        .migrate(&mut conn, Mode::Apply)
        .expect("apply cardo-store's schema");
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS proof_seats (
             seat TEXT PRIMARY KEY, status TEXT NOT NULL,
             live_until TEXT, live_until_ms INTEGER);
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
            "kind": "object", "fields": {"source": text, "live_until": {"kind": "string"},
                "seat_ref": {"kind": "reference", "targets": {"types": [SEAT]},
                         "on_delete": "cascade"}},
            "required": ["source"], "nullable": ["live_until"]}}],
        "hierarchies": [{"name": LINEAGE}],
        "node_types": [
            {"name": SEAT, "schema_version": 1, "family": PROVIDER, "root": true,
             "validate": false, "natural_key": ["seat"], "observation": true,
             "live_until": "live_until",
             "description": "a seat, projected from the seat model",
             "payload": {"kind": "object", "required": ["seat", "status"],
                         "fields": {"seat": text, "status": text}}},
            {"name": RUNTIME, "schema_version": 1, "family": PROVIDER, "root": true,
             "parents": {LINEAGE: {"types": [SEAT]}}, "validate": false,
             "natural_key": ["runtime"], "observation": true,
             "live_until": "live_until",
             "description": "a seat's runtime, projected from the seat model",
             "payload": {"kind": "object", "required": ["runtime", "seat", "state"],
                         "fields": {"runtime": text, "seat": text, "state": text}}},
        ],
        "operations": [{
            "name": OPERATION, "kind": "ingest", "writes": [SEAT, RUNTIME],
            "reports_catch_up": true,
            "description": "project the seat model from its ledger (LedgerIngest)",
            "input": {"kind": "object", "fields": {}},
            "output": {"kind": "object", "fields": {}},
        }],
    })
}

/// A clock that reads now from `path`, an RFC 3339 time a test rewrites.
pub fn file_clock(path: PathBuf) -> Clock {
    Arc::new(move || {
        let text = std::fs::read_to_string(&path).expect("read the clock file");
        let ms = parse_rfc3339(text.trim()).expect("the clock file holds an RFC 3339 time");
        UNIX_EPOCH + Duration::from_millis(ms as u64)
    })
}

/// Registers `proofseat.project`'s in-process worker over the seat model at
/// `path`. The live set is read at `clock`'s now.
pub fn register(adapter: &mut CoreAdapter<NonvisualRules>, path: &Path, clock: Clock) {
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
                    clock: clock.clone(),
                    snapshot: VecDeque::new(),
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
    clock: Clock,
    /// Under the `snapshot_pages` break: the later pages of the first
    /// page's read.
    snapshot: VecDeque<BootstrapPage>,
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

/// The seat as it is now. An expired seat is still upserted, with its
/// `live_until`: the runtime turns that upsert into a remove
/// (`docs/cardo-projections-v1.md` §4).
fn seat(tx: &Transaction<'_>, seat: &str) -> rusqlite::Result<Value> {
    let state: Option<(String, Option<String>)> = tx
        .query_row(
            "SELECT status, live_until FROM proof_seats WHERE seat = ?1",
            params![seat],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let key = json!({"seat": seat});
    Ok(match state {
        Some((status, live_until)) => json!({"kind": "upsert", "type": SEAT, "key": key,
                               "payload": {"seat": seat, "status": status},
                               "domain": {"live_until": live_until}}),
        None => json!({"kind": "remove_by_key", "type": SEAT, "key": key}),
    })
}

/// The runtime as it is now, live as long as its seat.
fn runtime(tx: &Transaction<'_>, runtime: &str) -> rusqlite::Result<Value> {
    let state: Option<(String, String, Option<String>)> = tx
        .query_row(
            "SELECT r.seat, r.state, s.live_until FROM proof_runtimes r
             LEFT JOIN proof_seats s ON s.seat = r.seat WHERE r.runtime = ?1",
            params![runtime],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let key = json!({"runtime": runtime});
    Ok(match state {
        Some((seat, state, live_until)) => {
            let parent = json!({"type": SEAT, "key": {"seat": seat}});
            json!({"kind": "upsert", "type": RUNTIME, "key": key,
                   "payload": {"runtime": runtime, "seat": seat, "state": state},
                   "domain": {"live_until": live_until, "seat_ref": parent},
                   "hierarchies": {LINEAGE: {"parent": parent}}})
        }
        None => json!({"kind": "remove_by_key", "type": RUNTIME, "key": key}),
    })
}

/// One bootstrap page: live seats in key order after `after`, each with its
/// runtimes, and the ledger's position, all in `tx`.
fn page(
    tx: &Transaction<'_>,
    after: &str,
    now: i64,
    limit: usize,
) -> rusqlite::Result<BootstrapPage> {
    let at = Ledger::new(LEDGER)
        .position(tx)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    let seats: Vec<String> = tx
        .prepare(
            "SELECT seat FROM proof_seats WHERE seat > ?1
               AND (live_until_ms IS NULL OR live_until_ms > ?3)
             ORDER BY seat LIMIT ?2",
        )?
        .query_map(params![after, PAGE as i64 + 1, now], |row| row.get(0))?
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
}

/// Whether `CARDO_PROOF_BREAK` names this fault, in a `redproof` build only.
/// A suite switches one on to show that its check catches it
/// (`docs/cardo-projections-v1.md` §8).
#[cfg(feature = "redproof")]
fn broken(name: &str) -> bool {
    std::env::var("CARDO_PROOF_BREAK")
        .is_ok_and(|breaks| breaks.split(',').any(|active| active.trim() == name))
}

#[cfg(not(feature = "redproof"))]
#[inline(always)]
fn broken(_name: &str) -> bool {
    false
}

impl Projector for Seats {
    /// Live seats in key order after the page's last seat, each with its
    /// runtimes, read with the ledger's position in one transaction at
    /// call time.
    fn bootstrap(
        &mut self,
        token: Option<Value>,
        limit: usize,
    ) -> Result<BootstrapPage, ProjectorError> {
        let now = millis((self.clock)());
        if broken("snapshot_pages") {
            // The fault: the first call reads every page in one transaction,
            // so later pages are as old as the first.
            if token.is_some()
                && let Some(next) = self.snapshot.pop_front()
            {
                // Paced like a read, so only the snapshot differs.
                std::thread::sleep(self.pause);
                return Ok(next);
            }
            let mut pages = self.read(|tx| {
                let mut pages = VecDeque::new();
                let mut after = String::new();
                loop {
                    let next = page(tx, &after, now, limit)?;
                    let token = next.next.as_ref().and_then(|token| token["after"].as_str());
                    let last = token.is_none();
                    after = token.unwrap_or_default().to_owned();
                    pages.push_back(next);
                    if last {
                        return Ok(pages);
                    }
                }
            })?;
            let first = pages.pop_front().expect("one page at least");
            self.snapshot = pages;
            return Ok(first);
        }
        let after = token
            .as_ref()
            .and_then(|token| token["after"].as_str())
            .unwrap_or("")
            .to_owned();
        self.read(|tx| page(tx, &after, now, limit))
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

/// `cardo-proof seats --ledger PATH (put SEAT STATUS [LIVE_UNTIL] | runtime
/// SEAT RUNTIME STATE | runtime-first SEAT RUNTIME STATE | remove SEAT | bulk
/// PREFIX N | delete SEQ | compact SEQ | prune SEQ)`. Each state verb is one
/// transaction that changes state and appends the rows naming it. `delete` is an interior delete of one row
/// above the floor, `compact` empties a row's payload in place and `prune`
/// deletes every row through SEQ. Prints one JSON line with the appended
/// seqs' count (or the rows the ledger verb touched) and the ledger's head.
pub fn command(path: &Path, args: &[&str]) {
    let mut conn = open(path);
    let ledger = Ledger::new(LEDGER);
    if let ["prune", seq] = args {
        let seq: i64 = seq.parse().expect("a seq");
        let rows = ledger
            .prune_through(&mut conn, seq, 500, Duration::from_millis(250))
            .expect("prune");
        let head = ledger.position(&conn).expect("position").seq;
        println!("{}", json!({"rows": rows, "head": head}));
        return;
    }
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .expect("begin");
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
        ["put", name, status, rest @ ..] if rest.len() <= 1 => {
            let live_until = rest.first().copied();
            let live_until_ms =
                live_until.map(|at| parse_rfc3339(at).expect("LIVE_UNTIL is an RFC 3339 time"));
            tx.execute(
                "INSERT INTO proof_seats (seat, status, live_until, live_until_ms)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT (seat) DO UPDATE SET status = excluded.status,
                   live_until = excluded.live_until, live_until_ms = excluded.live_until_ms",
                params![name, status, live_until, live_until_ms],
            )
            .expect("put seat");
            // Its runtimes' live_until is the seat's, so the rows name them.
            let runtimes: Vec<String> = tx
                .prepare("SELECT runtime FROM proof_runtimes WHERE seat = ?1")
                .expect("prepare")
                .query_map(params![name], |row| row.get(0))
                .expect("runtimes")
                .collect::<rusqlite::Result<_>>()
                .expect("runtimes");
            for id in &runtimes {
                append("runtime.changed", &[("seat", name), ("runtime", id)]);
            }
            append("seat.changed", &[("seat", name)]);
            runtimes.len() + 1
        }
        ["delete", seq] => {
            let deleted = ledger
                .delete(&tx, seq.parse().expect("a seq"))
                .expect("delete");
            usize::from(deleted)
        }
        ["compact", seq] => {
            let compacted = ledger
                .compact(&tx, seq.parse().expect("a seq"), &json!({}))
                .expect("compact");
            usize::from(compacted)
        }
        ["runtime", name, id, state] => {
            tx.execute(
                "INSERT INTO proof_runtimes (runtime, seat, state) VALUES (?1, ?2, ?3)
                 ON CONFLICT (runtime) DO UPDATE SET seat = excluded.seat, state = excluded.state",
                params![id, name, state],
            )
            .expect("put runtime");
            append("runtime.changed", &[("seat", name), ("runtime", id)]);
            1
        }
        // One row: the seat's runtimes leave the graph through their
        // `seat_ref` reference's on_delete: cascade, not a row each.
        ["remove", name] => {
            tx.execute("DELETE FROM proof_runtimes WHERE seat = ?1", params![name])
                .expect("remove runtimes");
            tx.execute("DELETE FROM proof_seats WHERE seat = ?1", params![name])
                .expect("remove seat");
            append("seat.removed", &[("seat", name)]);
            1
        }
        // A new seat and its runtime, the row naming the runtime alone
        // ahead of the seat's: the projector then emits the child before
        // its parent, which upsert refuses (no forward targets).
        ["runtime-first", name, id, state] => {
            tx.execute(
                "INSERT INTO proof_seats (seat, status) VALUES (?1, 'live')
                 ON CONFLICT (seat) DO UPDATE SET status = excluded.status",
                params![name],
            )
            .expect("put seat");
            tx.execute(
                "INSERT INTO proof_runtimes (runtime, seat, state) VALUES (?1, ?2, ?3)
                 ON CONFLICT (runtime) DO UPDATE SET seat = excluded.seat, state = excluded.state",
                params![id, name, state],
            )
            .expect("put runtime");
            append("runtime.changed", &[("runtime", id)]);
            append("seat.changed", &[("seat", name)]);
            2
        }
        ["bulk", prefix, count] => {
            let count: usize = count.parse().expect("a count");
            for n in 0..count {
                let name = format!("{prefix}-{n:05}");
                tx.execute(
                    "INSERT INTO proof_seats (seat, status) VALUES (?1, 'live')
                         ON CONFLICT (seat) DO UPDATE SET status = excluded.status",
                    params![name],
                )
                .expect("put seat");
                append("seat.changed", &[("seat", &name)]);
            }
            count
        }
        other => panic!("unknown seats command {other:?}"),
    };
    let head = ledger.position(&tx).expect("position").seq;
    tx.commit().expect("commit");
    println!("{}", json!({"rows": rows, "head": head}));
}
