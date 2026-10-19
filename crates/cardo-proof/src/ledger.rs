//! The reference host's ledger source (wire v2 §3.7): an S2 ledger named
//! `proof` in its own SQLite file. `cardo-proof serve --ledger PATH` serves it
//! as a ledger source, and `cardo-proof ledger --ledger PATH …` is the
//! product writing to it from another process, which is how the `durable`
//! class appends, deletes and prunes. A row appended from another process
//! is never announced, so the served stream finds it by its poll.

use cardo_runtime::ledger::LedgerSources;
use cardo_store::ledger::Ledger;
use cardo_store::{Mode, schema};
use rusqlite::Connection;
use serde_json::{Map, json};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

const NAME: &str = "proof";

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
    let at: PathBuf = path.to_path_buf();
    let source = Ledger::new(NAME)
        .source(move || connect(&at))
        .expect("read the ledger");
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

/// `cardo-proof ledger --ledger PATH (append N | delete SEQ | prune SEQ)`.
/// Prints one JSON line: the appended seqs, or what was deleted.
pub fn command(path: &Path, verb: &str, value: &str) {
    let mut conn = open(path);
    let ledger = Ledger::new(NAME);
    let number: i64 = value.parse().expect("a number");
    let answer = match verb {
        "append" => {
            let tx = conn.transaction().expect("begin");
            let seqs: Vec<i64> = (0..number)
                .map(|n| {
                    let identity = Map::from_iter([("n".to_owned(), json!(n))]);
                    ledger
                        .append(&tx, "proof.row", &identity, &json!({"n": n}))
                        .expect("append")
                })
                .collect();
            tx.commit().expect("commit");
            json!({"seqs": seqs})
        }
        "delete" => {
            let tx = conn.transaction().expect("begin");
            let deleted = ledger.delete(&tx, number).expect("delete");
            tx.commit().expect("commit");
            json!({"deleted": deleted})
        }
        "prune" => {
            let deleted = ledger
                .prune_through(&mut conn, number, 1000, Duration::from_secs(1))
                .expect("prune");
            json!({"deleted": deleted})
        }
        other => panic!("unknown ledger verb {other}"),
    };
    println!("{answer}");
}
