//! A cursored subscription (S3) stopped and read from async code, through
//! `AsyncCursoredHandle`.

use cardo_runtime_tokio::AsyncCursoredHandle;
use cardo_store::ledger::{Ledger, LedgerHub, LedgerRow};
use cardo_store::subscribe::{
    Cursored, DbHandler, HandlerError, Outcome, Reset, SubscriptionState, subscribe_db,
};
use cardo_store::{Mode, schema};
use rusqlite::{Connection, OpenFlags, Transaction};
use serde_json::{Map, json};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

struct Count;

impl DbHandler for Count {
    fn handle(
        &mut self,
        tx: &Transaction<'_>,
        rows: &[LedgerRow],
        _: &str,
    ) -> Result<Vec<Outcome>, HandlerError> {
        for row in rows {
            tx.execute("INSERT INTO seen (seq) VALUES (?1)", [row.seq])?;
        }
        Ok(vec![Outcome::Advance; rows.len()])
    }

    fn reset(&mut self, _tx: &Transaction<'_>, _reset: &Reset) -> Result<(), HandlerError> {
        Ok(())
    }
}

fn open(path: &Path) -> Connection {
    let mut conn = Connection::open(path).unwrap();
    conn.busy_timeout(Duration::from_secs(10)).unwrap();
    conn.pragma_update(None, "journal_mode", "WAL").unwrap();
    schema().migrate(&mut conn, Mode::Apply).unwrap();
    conn.execute_batch("CREATE TABLE IF NOT EXISTS seen (seq INTEGER NOT NULL)")
        .unwrap();
    conn
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cursored_handle_is_stopped_and_read_from_async_code() {
    let dir = std::env::temp_dir().join(format!("cardo-tokio-cursored-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("store.sqlite3");
    let mut conn = open(&path);
    let hub = LedgerHub::new();
    let ledger = Ledger::new("orders");
    for n in 0..25 {
        hub.transact(&mut conn, |tx| {
            ledger.append(tx, "order", &Map::new(), &json!({"n": n}))
        })
        .unwrap();
    }
    let read_path = path.clone();
    let source = ledger
        .source(move || Connection::open_with_flags(&read_path, OpenFlags::SQLITE_OPEN_READ_ONLY))
        .unwrap()
        .announced_by(&hub);
    let handle = AsyncCursoredHandle::new(
        subscribe_db(
            Arc::new(source),
            open(&path),
            Cursored {
                batch: 10,
                poll: Duration::from_millis(20),
                ..Cursored::new("projector")
            },
            Count,
            None,
        )
        .unwrap(),
    );
    let caught_up = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let status = handle.status().await;
            if status.state == SubscriptionState::Waiting {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(caught_up.cursor.unwrap().seq, 25);
    let seen: i64 = conn
        .query_row("SELECT count(*) FROM seen", [], |row| row.get(0))
        .unwrap();
    assert_eq!(seen, 25);
    assert_eq!(handle.stop().await.state, SubscriptionState::Stopped);
}
