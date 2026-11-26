//! The reference host's ledger source (`docs/cardo-wire-v3.md` §13): an S2 ledger named
//! `proof` in its own SQLite file. `cardo-proof serve --ledger PATH` serves it
//! as a ledger source, and `cardo-proof ledger --ledger PATH …` is the
//! product writing to it from another process, which is how the `durable`
//! class appends, deletes and prunes. A row appended from another process
//! is never announced, so the served stream finds it by its poll.
//!
//! With `--subscriptions`, `serve` also runs two cursored consumers of the
//! ledger and lists them in a subscription registry (subscriptions spec §7):
//! `proof.mirror`, must-see, handles every row; `proof.stall` refuses every
//! `proof.poison` row, so it stalls there and retries. `cardo-proof ledger
//! register NAME` writes a must-see C3 row with no driver: a dormant
//! consumer. `proof.cause` is an external-mode consumer that, for each
//! `proof.cause` row (`cardo-proof ledger cause DOC`), creates `cause-<seq>`
//! in the graph the row names through the kernel, from `perform`, and
//! passes no cause: S3's scope supplies it (`docs/cardo-wire-v3.md` §18).

use cardo_runtime::ledger::LedgerSources;
use cardo_runtime::service::{CommandOutcome, KernelClient};
use cardo_store::cursors::{self, Cursor, OnReset, Registration, Start};
use cardo_store::ledger::{Ledger, LedgerRow, LedgerSource};
use cardo_store::subscribe::{
    Cursored, CursoredHandle, DbHandler, Evidence, ExternalHandler, HandlerError, Intend, Outcome,
    Reset, SubscriptionRegistry, subscribe_db, subscribe_external,
};
use cardo_store::{Mode, schema};
use rusqlite::{Connection, Transaction, TransactionBehavior};
use serde_json::{Map, Value, json};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

const NAME: &str = "proof";
/// The row kind `proof.stall` refuses.
const POISON: &str = "proof.poison";
/// The row kind `proof.cause` performs.
const CAUSE: &str = "proof.cause";

/// Connection policy shared by the proof ledger and seat model database.
pub(super) fn connect(path: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open(path)?;
    conn.busy_timeout(Duration::from_secs(5))?;
    // Switching the journal mode does not wait on the busy handler, so a
    // second process opening the same file at the same moment gets
    // DatabaseBusy at once. A file already in WAL needs no switch; otherwise
    // retry for as long as the busy timeout would have waited.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let mode: rusqlite::Result<String> =
            conn.query_row("PRAGMA journal_mode", [], |r| r.get(0));
        let busy = match mode {
            Ok(mode) if mode.eq_ignore_ascii_case("wal") => break,
            Ok(_) => match conn.pragma_update(None, "journal_mode", "WAL") {
                Ok(()) => break,
                Err(error) => error,
            },
            Err(error) => error,
        };
        let is_busy = matches!(&busy, rusqlite::Error::SqliteFailure(e, _)
            if e.code == rusqlite::ErrorCode::DatabaseBusy);
        if !is_busy || std::time::Instant::now() >= deadline {
            return Err(busy);
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    Ok(conn)
}

/// Opens `path`, applies cardo-store's schema and opens the ledger.
fn open(path: &Path) -> Connection {
    let mut conn = connect(path).expect("open the ledger database");
    schema()
        .migrate(&mut conn, Mode::Apply)
        .expect("apply cardo-store's schema");
    Ledger::new(NAME).open(&conn).expect("open the ledger");
    conn
}

/// The ledger at `path` as the one source `serve` registers.
pub fn sources(path: &Path) -> LedgerSources {
    drop(open(path));
    let source = reader(path);
    let mut sources = LedgerSources::new();
    sources
        .register(
            Arc::new(source),
            json!({"kind": "object", "fields": {"kinds": {"kind": "array", "items": {"kind": "string"}}}}),
            "never pruned by the host; the durable class prunes it through `cardo-proof ledger`",
        )
        .expect("register the proof ledger");
    sources
}

fn reader(path: &Path) -> cardo_store::ledger::LedgerReader {
    let at: PathBuf = path.to_path_buf();
    Ledger::new(NAME)
        .source(move || connect(&at))
        .expect("read the ledger")
}

/// Handles every row.
struct Mirror;

impl DbHandler for Mirror {
    fn handle(
        &mut self,
        _: &Transaction<'_>,
        rows: &[LedgerRow],
        _: &str,
    ) -> Result<Vec<Outcome>, HandlerError> {
        Ok(rows.iter().map(|_| Outcome::Advance).collect())
    }
    fn reset(&mut self, _: &Transaction<'_>, _: &Reset) -> Result<(), HandlerError> {
        Ok(())
    }
}

/// Handles rows up to the first poison row, and refuses that one.
struct Stall;

impl DbHandler for Stall {
    fn handle(
        &mut self,
        _: &Transaction<'_>,
        rows: &[LedgerRow],
        _: &str,
    ) -> Result<Vec<Outcome>, HandlerError> {
        match rows.iter().position(|row| row.kind == POISON) {
            None => Ok(rows.iter().map(|_| Outcome::Advance).collect()),
            Some(0) => Err(HandlerError::new(
                "proof_stalled",
                format!("row {} is {POISON}", rows[0].seq),
            )),
            Some(handled) => Ok(vec![Outcome::Advance; handled]),
        }
    }
    fn reset(&mut self, _: &Transaction<'_>, _: &Reset) -> Result<(), HandlerError> {
        Ok(())
    }
}

/// Commits `cause-<seq>` for each `proof.cause` row through the kernel. Its
/// intent is `{document_id, node_id}`.
struct Causer {
    client: KernelClient,
}

impl ExternalHandler for Causer {
    type Intent = Value;
    fn intend(
        &mut self,
        _: &Transaction<'_>,
        row: &LedgerRow,
        at: &Cursor,
    ) -> Result<Intend<Value>, HandlerError> {
        if row.kind != CAUSE {
            return Ok(Intend::Skip);
        }
        let graph_id = row.payload["document_id"].as_str().ok_or_else(|| {
            HandlerError::new(
                "proof_cause_row",
                format!("row {} names no document", row.seq),
            )
        })?;
        Ok(Intend::Effect {
            key: format!("{}:{}", at.incarnation, at.seq),
            correlation: json!({}),
            intent: json!({"document_id": graph_id, "node_id": format!("cause-{}", at.seq)}),
        })
    }
    fn perform(&mut self, stamp: &Value, _: Instant) -> Evidence {
        let (Some(graph_id), Some(node_id)) =
            (stamp["document_id"].as_str(), stamp["node_id"].as_str())
        else {
            return Evidence::Unknown(format!("{stamp} is not a proof.cause intent"));
        };
        let edits = json!({"edits": [crate::put(node_id, "metric", json!(1))]});
        match crate::send(
            &self.client,
            None,
            "nonvisual.apply_batch",
            crate::current(graph_id, edits),
        ) {
            CommandOutcome::Succeeded { value } => Evidence::Landed(value),
            CommandOutcome::Refused { .. } => Evidence::NotWritten,
            other => Evidence::Unknown(format!("{other:?}")),
        }
    }
    fn evidence(&mut self, stamp: &Value, _: Instant) -> Evidence {
        let snapshot = match self.client.snapshot() {
            Ok(snapshot) => snapshot,
            Err(failure) => return Evidence::Unknown(failure.message),
        };
        let landed = snapshot
            .graphs
            .get(stamp["document_id"].as_str().unwrap_or_default())
            .and_then(|readback| readback.authored.as_ref().ok())
            .and_then(|authored| authored.get("nodes"))
            .and_then(Value::as_array)
            .is_some_and(|nodes| nodes.iter().any(|node| node["id"] == stamp["node_id"]));
        if landed {
            Evidence::Landed(json!({}))
        } else {
            Evidence::NotWritten
        }
    }
    fn expired(&mut self, _: &Transaction<'_>, _: &Value, _: &str) -> Result<(), HandlerError> {
        Ok(())
    }
    fn reset(&mut self, _: &Transaction<'_>, _: &Reset) -> Result<(), HandlerError> {
        Ok(())
    }
}

/// Starts `proof.cause` on the ledger at `path`, committing through
/// `client`, listed in `registry`. Keep the handle.
pub fn subscribe_cause(
    path: &Path,
    registry: &SubscriptionRegistry,
    client: KernelClient,
) -> CursoredHandle {
    let spec = quick_subscription("proof.cause");
    subscribe_external(
        Arc::new(reader(path)),
        connect(path).expect("open proof.cause's store"),
        spec,
        Causer { client },
        Some(registry.clone()),
    )
    .expect("start proof.cause")
}

fn quick_subscription(consumer: &str) -> Cursored {
    Cursored {
        poll: Duration::from_millis(200),
        backoff: Duration::from_millis(50),
        backoff_max: Duration::from_millis(500),
        ..Cursored::new(consumer)
    }
}

/// Starts `proof.mirror` and `proof.stall` on the ledger at `path`, listed
/// in `registry`, and has the registry watch the ledger's cursors. Keep the
/// handles: dropping one stops its consumer.
pub fn subscribe(path: &Path, registry: &SubscriptionRegistry) -> Vec<CursoredHandle> {
    let handles = vec![
        subscribe_db(
            Arc::new(reader(path)),
            connect(path).expect("open the mirror's store"),
            Cursored {
                must_see: true,
                ..quick_subscription("proof.mirror")
            },
            Mirror,
            Some(registry.clone()),
        )
        .expect("start proof.mirror"),
        subscribe_db(
            Arc::new(reader(path)),
            connect(path).expect("open the stall's store"),
            Cursored {
                must_see: false,
                ..quick_subscription("proof.stall")
            },
            Stall,
            Some(registry.clone()),
        )
        .expect("start proof.stall"),
    ];
    let at: PathBuf = path.to_path_buf();
    registry
        .watch_cursors(Arc::new(reader(path)), move || connect(&at))
        .expect("watch the ledger's cursors");
    handles
}

fn append(conn: &mut Connection, kind: &str, count: i64, payload: Value) -> Value {
    let ledger = Ledger::new(NAME);
    // Immediate, as cardo-store's own writers are: a deferred transaction that
    // upgrades to a write does not wait on the busy handler and answers
    // DatabaseBusy at once when another process is writing.
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .expect("begin");
    let seqs: Vec<i64> = (0..count)
        .map(|n| {
            let identity = Map::from_iter([("n".to_owned(), json!(n))]);
            let mut payload = payload.clone();
            payload["n"] = json!(n);
            ledger
                .append(&tx, kind, &identity, &payload)
                .expect("append")
        })
        .collect();
    tx.commit().expect("commit");
    json!({"seqs": seqs})
}

/// `cardo-proof ledger --ledger PATH (append N | poison N | delete SEQ |
/// prune SEQ | register NAME | cause DOC)`. Prints one JSON line: the appended seqs, what
/// was deleted, or the registered cursor.
pub fn command(path: &Path, verb: &str, value: &str) {
    let mut conn = open(path);
    let ledger = Ledger::new(NAME);
    let number = || -> i64 { value.parse().expect("a number") };
    let answer = match verb {
        "append" => append(&mut conn, "proof.row", number(), json!({})),
        "poison" => append(&mut conn, POISON, number(), json!({})),
        "cause" => append(&mut conn, CAUSE, 1, json!({"document_id": value})),
        "register" => {
            // A must-see consumer from the floor, with no driver: dormant.
            let source = reader(path);
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .expect("begin immediate");
            let registration = Registration {
                consumer: value.to_owned(),
                source: NAME.to_owned(),
                filter: json!({}),
                must_see: true,
                start: Start::Earliest,
                on_reset: OnReset::FromFloor,
            };
            let stored = cursors::register(&tx, &registration, |_, _| {
                Ok::<_, cardo_store::Error>(Cursor::new(
                    source.incarnation().expect("incarnation"),
                    source.floor().expect("floor"),
                ))
            })
            .expect("register");
            tx.commit().expect("commit");
            json!({"cursor": {"incarnation": stored.cursor.incarnation, "seq": stored.cursor.seq}})
        }
        "delete" => {
            let tx = conn
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .expect("begin");
            let deleted = ledger.delete(&tx, number()).expect("delete");
            tx.commit().expect("commit");
            json!({"deleted": deleted})
        }
        "prune" => {
            let deleted = ledger
                .prune_through(&mut conn, number(), 1000, Duration::from_secs(1))
                .expect("prune");
            json!({"deleted": deleted})
        }
        other => panic!("unknown ledger verb {other}"),
    };
    println!("{answer}");
}
