//! The reference host's ledger source (wire v2 §3.7): an S2 ledger named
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
//! consumer.

use cardo_runtime::ledger::LedgerSources;
use cardo_store::cursors::{self, Cursor, OnReset, Registration, Start};
use cardo_store::ledger::{Ledger, LedgerRow, LedgerSource};
use cardo_store::subscribe::{
    Cursored, CursoredHandle, DbHandler, HandlerError, Outcome, Reset, SubscriptionRegistry,
    subscribe_db,
};
use cardo_store::{Mode, schema};
use rusqlite::{Connection, Transaction, TransactionBehavior};
use serde_json::{Map, json};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

const NAME: &str = "proof";
/// The row kind `proof.stall` refuses.
const POISON: &str = "proof.poison";

fn connect(path: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open(path)?;
    conn.busy_timeout(Duration::from_secs(5))?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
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

/// Starts `proof.mirror` and `proof.stall` on the ledger at `path`, listed
/// in `registry`, and has the registry watch the ledger's cursors. Keep the
/// handles: dropping one stops its consumer.
pub fn subscribe(path: &Path, registry: &SubscriptionRegistry) -> Vec<CursoredHandle> {
    let quick = |consumer: &str, must_see: bool| Cursored {
        must_see,
        poll: Duration::from_millis(200),
        backoff: Duration::from_millis(50),
        backoff_max: Duration::from_millis(500),
        ..Cursored::new(consumer)
    };
    let handles = vec![
        subscribe_db(
            Arc::new(reader(path)),
            connect(path).expect("open the mirror's store"),
            quick("proof.mirror", true),
            Mirror,
            Some(registry.clone()),
        )
        .expect("start proof.mirror"),
        subscribe_db(
            Arc::new(reader(path)),
            connect(path).expect("open the stall's store"),
            quick("proof.stall", false),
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

fn append(conn: &mut Connection, kind: &str, count: i64) -> serde_json::Value {
    let ledger = Ledger::new(NAME);
    let tx = conn.transaction().expect("begin");
    let seqs: Vec<i64> = (0..count)
        .map(|n| {
            let identity = Map::from_iter([("n".to_owned(), json!(n))]);
            ledger
                .append(&tx, kind, &identity, &json!({"n": n}))
                .expect("append")
        })
        .collect();
    tx.commit().expect("commit");
    json!({"seqs": seqs})
}

/// `cardo-proof ledger --ledger PATH (append N | poison N | delete SEQ |
/// prune SEQ | register NAME)`. Prints one JSON line: the appended seqs, what
/// was deleted, or the registered cursor.
pub fn command(path: &Path, verb: &str, value: &str) {
    let mut conn = open(path);
    let ledger = Ledger::new(NAME);
    let number = || -> i64 { value.parse().expect("a number") };
    let answer = match verb {
        "append" => append(&mut conn, "proof.row", number()),
        "poison" => append(&mut conn, POISON, number()),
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
            let tx = conn.transaction().expect("begin");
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
