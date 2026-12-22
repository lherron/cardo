//! S5 ledger-backed ingest through B1's in-process worker, on a runtime owner
//! (docs/cardo-projections-v1.md §1–§3): a product's `facts` table and an S2
//! ledger in one SQLite file, projected by a `LedgerIngest` binding. The
//! bootstrap pages at call time, replay re-reads named keys, a replaced
//! ledger resets the binding with its reason, and a call past its timeout
//! stays visible in status. It lives here, not in cardo-runtime, because the
//! runtime links no SQLite.

use cardo_core::graph::{CoreEdit, CoreRules};
use cardo_core::{Format, Refusal};
use cardo_runtime::core_adapter::{CoreAdapter, WorkerCall};
use cardo_runtime::ingest::{
    Applied, BootstrapPage, LedgerIngest, Projector, ProjectorError, forward_wake,
};
use cardo_runtime::service::*;
use cardo_store::ledger::{Ledger, LedgerHub, LedgerReader, LedgerRow};
use cardo_store::{Mode, schema};
use crossbeam_channel::Sender;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

const LEDGER: &str = "facts";
const DOC: &str = "projection";
const BINDING: &str = "facts";
const TIMEOUT: Duration = Duration::from_millis(300);

struct NoWork;
impl WorkExecutor for NoWork {
    fn start(&self, _: WorkRequest, _: Sender<WorkCompletion>) -> Result<(), ExecutorFailure> {
        Err(ExecutorFailure {
            code: "unexpected_work".into(),
            message: "no async work".into(),
        })
    }
    fn cancel(&self, _: WorkId) -> Result<ExecutionCancel, ExecutorFailure> {
        Ok(ExecutionCancel::Unsupported)
    }
}
struct Lifecycle;
impl LifecycleParticipant for Lifecycle {
    fn request(
        &mut self,
        request: LifecycleRequest,
        completion: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
    ) -> Result<(), LifecycleFailure> {
        let result = match request {
            LifecycleRequest::Stop { .. } => LifecycleCompletion::Stopped(ParticipantStopped {
                retired_generation: 1,
                settled: vec![],
                cancelled: vec![],
                uncertain: vec![],
            }),
            LifecycleRequest::ResetActor => LifecycleCompletion::Reset(ActorResetReport {
                retired_generation: 1,
                active_generation: 2,
                settled: vec![],
                cancelled: vec![],
                uncertain: vec![],
            }),
        };
        completion.send(Ok(result)).expect("lifecycle receiver");
        Ok(())
    }
    fn join(self: Box<Self>) -> Result<(), LifecycleFailure> {
        Ok(())
    }
}

// --- the product: a facts table and its ledger, in one file ---------------------

struct Store {
    _dir: TempDir,
    path: PathBuf,
    /// Announces each write's row once it commits.
    hub: LedgerHub,
}

/// A directory under the temp dir, removed on drop.
struct TempDir(PathBuf);
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn connect(path: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open(path)?;
    conn.busy_timeout(Duration::from_secs(5))?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    Ok(conn)
}

impl Store {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "cardo-ledger-ingest-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("product.sqlite");
        let mut conn = connect(&path).expect("open");
        schema().migrate(&mut conn, Mode::Apply).expect("migrate");
        conn.execute_batch("CREATE TABLE facts (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
            .expect("facts table");
        Ledger::new(LEDGER).open(&conn).expect("open ledger");
        Self {
            _dir: TempDir(dir),
            path,
            hub: LedgerHub::new(),
        }
    }

    fn source(&self) -> Arc<LedgerReader> {
        let path = self.path.clone();
        Arc::new(
            Ledger::new(LEDGER)
                .source(move || connect(&path))
                .expect("source")
                .announced_by(&self.hub),
        )
    }

    /// The state change and its row commit together (S2), and the hub
    /// announces the row.
    fn write(&self, key: &str, value: Option<&str>) -> i64 {
        let mut conn = connect(&self.path).expect("open");
        self.hub
            .transact(&mut conn, |tx| Self::change(tx, key, value))
            .expect("write")
    }

    fn change(
        tx: &rusqlite::Transaction<'_>,
        key: &str,
        value: Option<&str>,
    ) -> cardo_store::error::Result<i64> {
        match value {
            Some(value) => tx.execute(
                "INSERT INTO facts (key, value) VALUES (?1, ?2)
                 ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                params![key, value],
            ),
            None => tx.execute("DELETE FROM facts WHERE key = ?1", params![key]),
        }?;
        let identity = Map::from_iter([("key".to_owned(), json!(key))]);
        Ledger::new(LEDGER).append(tx, "fact", &identity, &json!({}))
    }

    /// A row of another kind, which a `{"kinds": ["fact"]}` filter skips.
    fn noise(&self) -> i64 {
        let mut conn = connect(&self.path).expect("open");
        let tx = conn.transaction().expect("begin");
        let seq = Ledger::new(LEDGER)
            .append(&tx, "noise", &Map::new(), &json!({}))
            .expect("append");
        tx.commit().expect("commit");
        seq
    }

    fn replace(&self) {
        let mut conn = connect(&self.path).expect("open");
        let tx = conn.transaction().expect("begin");
        Ledger::new(LEDGER).replace(&tx).expect("replace");
        tx.commit().expect("commit");
    }

    fn state(&self) -> BTreeMap<String, String> {
        let conn = connect(&self.path).expect("open");
        let mut statement = conn
            .prepare("SELECT key, value FROM facts")
            .expect("prepare");
        statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .expect("query")
            .collect::<rusqlite::Result<_>>()
            .expect("rows")
    }

    fn head(&self) -> i64 {
        Ledger::new(LEDGER)
            .position(&connect(&self.path).expect("open"))
            .expect("position")
            .seq
    }
}

/// Pages of two keys; `pause_ms` holds every call open.
struct Facts {
    path: PathBuf,
    pause_ms: Arc<AtomicU64>,
}

impl Facts {
    fn read<T>(
        &self,
        read: impl FnOnce(&rusqlite::Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, ProjectorError> {
        std::thread::sleep(Duration::from_millis(self.pause_ms.load(Ordering::SeqCst)));
        let failed =
            |error: rusqlite::Error| ProjectorError::new("facts_unreadable", error.to_string());
        let mut conn = connect(&self.path).map_err(failed)?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .map_err(failed)?;
        let value = read(&tx).map_err(failed)?;
        tx.commit().map_err(failed)?;
        Ok(value)
    }
}

fn upsert(key: &str, value: &str) -> Value {
    json!({"kind": "upsert", "type": "facts.fact", "key": {"key": key},
           "payload": {"key": key, "value": value}})
}

impl Projector for Facts {
    fn bootstrap(
        &mut self,
        page: Option<Value>,
        _: usize,
    ) -> Result<BootstrapPage, ProjectorError> {
        let after = page
            .as_ref()
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        self.read(|tx| {
            let at = Ledger::new(LEDGER)
                .position(tx)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            let mut statement =
                tx.prepare("SELECT key, value FROM facts WHERE key > ?1 ORDER BY key LIMIT 3")?;
            let mut rows: Vec<(String, String)> = statement
                .query_map(params![after], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<rusqlite::Result<_>>()?;
            let next = (rows.len() > 2).then(|| {
                rows.truncate(2);
                json!(rows[1].0)
            });
            let edits = rows.iter().map(|(key, value)| upsert(key, value)).collect();
            Ok(BootstrapPage { edits, next, at })
        })
    }

    fn apply(&mut self, rows: &[LedgerRow], _: usize) -> Result<Applied, ProjectorError> {
        let keys: Vec<String> = rows
            .iter()
            .filter_map(|row| row.identity.get("key")?.as_str().map(str::to_owned))
            .collect();
        let edits = self.read(|tx| {
            keys.iter()
                .map(|key| {
                    let value: Option<String> = tx
                        .query_row(
                            "SELECT value FROM facts WHERE key = ?1",
                            params![key],
                            |row| row.get(0),
                        )
                        .optional()?;
                    Ok(match value {
                        Some(value) => upsert(key, &value),
                        None => json!({"kind": "remove_by_key", "type": "facts.fact",
                                       "key": {"key": key}}),
                    })
                })
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        Ok(Applied {
            edits,
            handled: rows.len(),
        })
    }
}

// --- the runtime -------------------------------------------------------------------

fn declarations() -> Value {
    json!({
        "provider": "facts", "version": "1",
        "node_families": [{"name": "facts.fact", "domain_attributes": {
            "kind": "object", "fields": {"source": {"kind": "string", "nonblank": true}},
            "required": ["source"]}}],
        "node_types": [{
            "name": "facts.fact", "schema_version": 1, "family": "facts.fact", "root": true,
            "validate": false, "natural_key": ["key"], "observation": true,
            "payload": {"kind": "object", "required": ["key", "value"], "fields": {
                "key": {"kind": "string"}, "value": {"kind": "string"}}}}],
        "operations": [{
            "name": "facts.project", "kind": "ingest", "writes": ["facts.fact"],
            "input": {"kind": "object", "fields": {}},
            "output": {"kind": "object", "fields": {}}}],
    })
}

fn start(store: &Store, pause_ms: Arc<AtomicU64>) -> (RuntimeOwner, KernelClient) {
    let mut adapter = CoreAdapter::<CoreRules>::new(
        || CoreRules,
        |_| Ok::<_, Refusal>(Vec::<CoreEdit>::new()),
        TIMEOUT,
    )
    .with_format(Format::new("facts", 1));
    let source = store.source();
    let path = store.path.clone();
    adapter.in_process_worker("facts", move || {
        Box::new(
            LedgerIngest::new(
                "facts.project",
                source.clone(),
                Facts {
                    path: path.clone(),
                    pause_ms: pause_ms.clone(),
                },
            )
            .batch(2),
        )
    });
    forward_wake(
        store.source().as_ref(),
        adapter.ingest_waker(),
        (DOC.into(), BINDING.into()),
    )
    .expect("forward wakes");
    let owner = RuntimeOwner::start(
        adapter,
        Arc::new(NoWork),
        Box::new(Lifecycle),
        RuntimeConfig {
            command_capacity: 32,
            subscription_capacity: 64,
            subscription_bytes: cardo_runtime::service::DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(32).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    let client = owner.client(ClientRole::Tui);
    ok(&client, "registry.enable", declarations());
    ok(
        &client,
        "document.open",
        json!({"document_id": DOC, "durability": {"mode": "explicit_save"}}),
    );
    (owner, client)
}

fn call(client: &KernelClient, operation: &str, arguments: Value) -> CommandOutcome {
    let request = Request::Command(CommandRequest::Unguarded(KernelCommand {
        provider_directory: None,
        connection: None,
        caller: None,
        operation: operation.into(),
        arguments,
        persistence: None,
        cause: None,
    }));
    match client
        .request(request)
        .expect("admitted")
        .reply
        .recv()
        .expect("reply")
        .outcome
    {
        RequestOutcome::Command(outcome) => outcome,
        other => panic!("{operation}: unexpected reply {other:?}"),
    }
}

fn ok(client: &KernelClient, operation: &str, arguments: Value) -> Value {
    match call(client, operation, arguments) {
        CommandOutcome::Succeeded { value } => value,
        other => panic!("{operation}: expected success, got {other:?}"),
    }
}

fn binding(client: &KernelClient) -> Value {
    ok(client, "ingest.status", json!({"document_id": DOC}))["bindings"][0].clone()
}

fn wake(client: &KernelClient) {
    ok(
        client,
        "ingest.wake",
        json!({"document_id": DOC, "binding": BINDING}),
    );
}

/// The projected facts, key → value.
fn projected(client: &KernelClient) -> BTreeMap<String, String> {
    let snapshot = client.snapshot().expect("snapshot");
    let authored = snapshot.graphs[DOC].authored.clone().expect("authored");
    authored["nodes"]
        .as_array()
        .expect("nodes")
        .iter()
        .filter(|node| node["type"] == "facts.fact")
        .map(|node| {
            (
                node["payload"]["key"].as_str().unwrap().to_owned(),
                node["payload"]["value"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

fn wait<T>(what: &str, timeout: Duration, mut probe: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(value) = probe() {
            return value;
        }
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Idle with every started run settled.
fn quiet(client: &KernelClient) -> Value {
    wait("the binding settles", Duration::from_secs(10), || {
        let status = binding(client);
        (status["state"] == "idle" && status["runs"]["started"] == status["runs"]["settled"])
            .then_some(status)
    })
}

/// The graph equals the product's state and the cursor is at the head.
fn converged(client: &KernelClient, store: &Store, what: &str) -> Value {
    wait(what, Duration::from_secs(10), || {
        let status = quiet(client);
        (projected(client) == store.state() && status["cursor"]["seq"] == json!(store.head()))
            .then_some(status)
    })
}

#[test]
fn ledger_ingest_bootstraps_replays_resets_and_shows_an_overrun() {
    let store = Store::new("e2e");
    for (key, value) in [("a", "1"), ("b", "2"), ("c", "3"), ("d", "4"), ("e", "5")] {
        store.write(key, Some(value));
    }
    let pause_ms = Arc::new(AtomicU64::new(0));
    let (_owner, client) = start(&store, pause_ms.clone());
    let attached = ok(
        &client,
        "ingest.attach",
        json!({"document_id": DOC, "binding": BINDING, "operation": "facts.project",
               "config": {}, "interval_ms": 60_000}),
    );
    assert_eq!(attached["resumed"], json!(false));

    // 1. The bootstrap pages the five facts in three runs, then the cursor
    //    is the ledger's {incarnation, seq}.
    let status = converged(&client, &store, "the bootstrap lands every fact");
    assert!(
        status["runs"]["settled"].as_u64().unwrap() >= 3,
        "five facts in pages of two are at least three runs: {status}"
    );
    let incarnation = status["cursor"]["incarnation"].clone();
    assert!(
        incarnation.is_string(),
        "a ledger cursor after the bootstrap: {status}"
    );
    assert_eq!(status["last_reset_reason"], Value::Null);

    // 2. Rows name keys and the projector re-reads them: an update, a
    //    remove and a new key, in more rows than one read holds.
    store.write("b", Some("two"));
    store.write("c", None);
    store.write("f", Some("6"));
    store.write("b", Some("deux"));
    // No ingest.wake, and the interval is a minute: the source's wake,
    // forwarded to the binding, starts the run.
    let status = converged(&client, &store, "the forwarded wake replays every row");
    assert_eq!(
        projected(&client).get("b").map(String::as_str),
        Some("deux")
    );
    assert!(!projected(&client).contains_key("c"));
    assert_eq!(status["cursor"]["incarnation"], incarnation);

    // 3. B3: a replaced ledger resets the binding, which rebuilds from state
    //    and records why.
    store.replace();
    store.write("g", Some("7"));
    wake(&client);
    let status = converged(&client, &store, "the reset binding rebuilds from state");
    assert_eq!(status["last_reset_reason"], json!("incarnation_changed"));
    assert_ne!(status["cursor"]["incarnation"], incarnation);

    // 4. B1: a call past its timeout answers worker_timeout. While it runs
    //    it is in view as an overrun, and the cursor stays.
    pause_ms.store(TIMEOUT.as_millis() as u64 * 2, Ordering::SeqCst);
    let before = status["cursor"].clone();
    store.write("h", Some("8"));
    wake(&client);
    let running = wait(
        "the slow call shows as an overrun",
        Duration::from_secs(5),
        || {
            let status = binding(&client);
            (status["current_run"]["overrun"] == json!(true)).then_some(status)
        },
    );
    assert!(
        running["state"].as_str().unwrap().starts_with("running"),
        "{running}"
    );
    let status = quiet(&client);
    assert_eq!(
        status["last_error"]["code"],
        json!("worker_timeout"),
        "{status}"
    );
    assert_eq!(status["cursor"], before);
    pause_ms.store(0, Ordering::SeqCst);
    wake(&client);
    converged(
        &client,
        &store,
        "the binding catches up once calls fit their timeout",
    );
}

/// A call answered directly, outside a runtime.
fn answer(ingest: &mut dyn WorkerCall, cursor: Value) -> Value {
    ingest
        .call(
            "facts.project",
            json!({"cursor": cursor, "config": {}, "limit": 1000}),
            TIMEOUT,
        )
        .expect("answer")
}

#[test]
fn ledger_ingest_cursor_values_and_the_idle_advance() {
    let store = Store::new("unit");
    for key in ["a", "b", "c"] {
        store.write(key, Some(key));
    }
    let projector = Facts {
        path: store.path.clone(),
        pause_ms: Arc::new(AtomicU64::new(0)),
    };
    let mut ingest = LedgerIngest::new("facts.project", store.source(), projector)
        .filter(json!({"kinds": ["fact"]}))
        .idle_every(Duration::from_secs(3600));
    let head = store.head();

    // The first page carries `at`, read with it; the next page keeps it.
    let first = answer(&mut ingest, Value::Null);
    let at = first["cursor"]["bootstrap"]["at"].clone();
    assert_eq!(at["seq"], json!(head));
    assert_eq!(first["cursor"]["bootstrap"]["page"], json!("b"));
    assert_eq!(first["edits"].as_array().unwrap().len(), 2);
    store.write("d", Some("d"));
    let last = answer(&mut ingest, first["cursor"].clone());
    assert_eq!(
        last["cursor"], at,
        "the last page's cursor is the first page's at"
    );
    assert_eq!(
        last["edits"].as_array().unwrap().len(),
        2,
        "c and d: a fresh read"
    );
    assert_eq!(last["more"], json!(true), "replay from at follows at once");

    // Replay from `at` re-reads d.
    let replay = answer(&mut ingest, at.clone());
    assert_eq!(replay["edits"], json!([upsert("d", "d")]));
    let cursor = replay["cursor"].clone();

    // Idle past filtered rows advances once, then not again this interval.
    store.noise();
    let idle = answer(&mut ingest, cursor.clone());
    assert_eq!(idle["edits"], json!([]));
    assert_eq!(
        idle["cursor"]["seq"],
        json!(store.head()),
        "the first idle advance"
    );
    store.noise();
    let again = answer(&mut ingest, idle["cursor"].clone());
    assert_eq!(
        again["cursor"], idle["cursor"],
        "no second advance this interval"
    );

    // Every reset reason answers {"reset": true} with the reason.
    let ahead = json!({"incarnation": at["incarnation"], "seq": store.head() + 100});
    assert_eq!(
        answer(&mut ingest, ahead),
        json!({"reset": true, "reason": "ahead_of_head"})
    );
    store.replace();
    assert_eq!(
        answer(&mut ingest, cursor),
        json!({"reset": true, "reason": "incarnation_changed"})
    );
    // A cursor no version of this worker reads is a reset too, so a changed
    // cursor format rebuilds instead of failing forever (ingest §3.1).
    for unreadable in [
        json!({"seq": 1}),
        json!("old format"),
        json!({"bootstrap": {"page": 1}}),
    ] {
        assert_eq!(
            answer(&mut ingest, unreadable),
            json!({"reset": true, "reason": "cursor_invalid"})
        );
    }
}

/// A saved graph whose cursor an earlier version wrote in another format: the
/// feed resumes on it, resets, and rebuilds from the product's state.
#[test]
fn an_unreadable_stored_cursor_resets_the_feed() {
    const OLD: &str = "old";
    let store = Store::new("unreadable");
    store.write("a", Some("1"));
    let (_owner, client) = start(&store, Arc::new(AtomicU64::new(0)));
    let node = |id: &str, type_name: &str, provider: &str, payload: Value, domain: Value| {
        json!({"id": id, "type": type_name, "schema_version": 1, "provider": provider,
               "created_revision": 1, "updated_revision": 1, "hierarchies": {},
               "domain_attributes": domain, "payload": payload})
    };
    ok(
        &client,
        "document.open",
        json!({"document_id": OLD, "durability": {"mode": "explicit_save"}, "initial": {
        "cardo_doms": 1, "format": "facts", "format_version": 1,
        "document_id": OLD, "revision": 1, "nodes": [
            node("facts.fact-1", "facts.fact", "facts",
                 json!({"key": "stale", "value": "0"}), json!({"source": BINDING})),
            node("ingest-cursor:facts", "cardo.ingest_cursor", "cardo",
                 json!({"binding": BINDING, "operation": "facts.project", "config": {},
                        "cursor": {"offset": 12}}), json!({})),
        ]}}),
    );
    let attached = ok(
        &client,
        "ingest.attach",
        json!({"document_id": OLD, "binding": BINDING, "operation": "facts.project",
               "config": {}, "interval_ms": 60_000}),
    );
    assert_eq!(attached["resumed"], json!(true), "{attached}");
    let status =
        || ok(&client, "ingest.status", json!({"document_id": OLD}))["bindings"][0].clone();
    let deadline = Instant::now() + Duration::from_secs(10);
    while status()["cursor"]["seq"] != json!(store.head()) {
        assert!(
            Instant::now() < deadline,
            "the feed never recovers from its cursor: {}",
            status()
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(status()["last_reset_reason"], json!("cursor_invalid"));
    let snapshot = client.snapshot().expect("snapshot");
    let authored = snapshot.graphs[OLD].authored.clone().expect("authored");
    let keys: Vec<_> = authored["nodes"]
        .as_array()
        .expect("nodes")
        .iter()
        .filter(|node| node["type"] == "facts.fact")
        .map(|node| node["payload"]["key"].clone())
        .collect();
    assert_eq!(keys, [json!("a")], "the reset dropped the stale fact");
}
