//! Proves that a client streaming a ledger over the wire gets each new row, and
//! is told when the ledger is replaced or pruned under it (`docs/cardo-wire-v3.md`
//! §13). It covers what `conformance/` can't cause from outside the process.
//!
//! It lives here because cardo-runtime links no SQLite.

use cardo_core::Format;
use cardo_core::graph::{CoreEdit, CoreRules};
use cardo_local::LocalStream;
use cardo_runtime::core_adapter::CoreAdapter;
use cardo_runtime::ledger::LedgerSources;
use cardo_runtime::service::*;
use cardo_runtime::wire3 as wire;
use cardo_store::ledger::{Ledger, LedgerHub};
use cardo_store::{Mode, schema};
use crossbeam_channel::Sender;
use rusqlite::Connection;
use serde_json::{Map, Value, json};
use std::io::{BufRead, BufReader, Write};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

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
        _: LifecycleRequest,
        _: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
    ) -> Result<(), LifecycleFailure> {
        Ok(())
    }
    fn join(self: Box<Self>) -> Result<(), LifecycleFailure> {
        Ok(())
    }
}

const NAME: &str = "events";

/// A served kernel whose one ledger source is the ledger `events` in `dir`,
/// announced by `hub`. Answers the writer's connection and the socket.
struct Served {
    dir: PathBuf,
    writer: Connection,
    hub: LedgerHub,
    socket: PathBuf,
    _owner: RuntimeOwner,
}

impl Drop for Served {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn connect(path: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open(path)?;
    conn.busy_timeout(Duration::from_secs(5))?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    Ok(conn)
}

fn serve() -> Served {
    // Under /tmp: the socket path stays inside AF_UNIX's 104 bytes.
    static SERVED: AtomicUsize = AtomicUsize::new(0);
    let dir = PathBuf::from(format!(
        "/tmp/cardo-lw.{}.{}",
        std::process::id(),
        SERVED.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let database = dir.join("ledger.sqlite");
    let mut writer = connect(&database).unwrap();
    schema().migrate(&mut writer, Mode::Apply).unwrap();
    Ledger::new(NAME).open(&writer).unwrap();
    let hub = LedgerHub::new();
    let source = Ledger::new(NAME)
        .source(move || connect(&database))
        .unwrap()
        .announced_by(&hub);
    let mut sources = LedgerSources::new();
    sources
        .register(Arc::new(source), json!({"kind": "json"}), "test ledger")
        .unwrap();
    let mut adapter = CoreAdapter::<CoreRules>::new(
        || CoreRules,
        |_| Ok(Vec::<CoreEdit>::new()),
        Duration::from_millis(50),
    )
    .with_format(Format::new("demo", 1));
    adapter.ledger_sources(sources.clone());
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
    let socket = dir.join("h.sock");
    let server = wire::bind(owner.client(ClientRole::External), "test", &socket)
        .unwrap()
        .with_ledger_sources(sources);
    std::thread::spawn(move || server.run());
    Served {
        dir,
        writer,
        hub,
        socket,
        _owner: owner,
    }
}

impl Served {
    /// Appends `count` rows through the hub, `bytes` of payload each.
    fn append(&mut self, count: usize, bytes: usize) -> Vec<i64> {
        let ledger = Ledger::new(NAME);
        let pad = "x".repeat(bytes);
        self.hub
            .transact(&mut self.writer, |tx| {
                (0..count)
                    .map(|n| {
                        let identity = Map::from_iter([("n".to_owned(), json!(n))]);
                        ledger.append(tx, "row", &identity, &json!({"pad": pad}))
                    })
                    .collect::<Result<Vec<_>, _>>()
            })
            .unwrap()
    }

    fn subscribe(&self, args: Value) -> (BufReader<LocalStream>, Value) {
        let mut stream = BufReader::new(LocalStream::connect(&self.socket).unwrap());
        stream
            .get_ref()
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let request = json!({"id": 1, "op": "events.subscribe", "args": args});
        writeln!(stream.get_mut(), "{request}").unwrap();
        let reply = next(&mut stream).expect("a subscribe reply");
        assert_eq!(reply["ok"], true, "{reply}");
        (stream, reply["result"].clone())
    }
}

/// The next line, or `None` at EOF.
fn next(stream: &mut BufReader<LocalStream>) -> Option<Value> {
    let mut line = String::new();
    match stream.read_line(&mut line).expect("read a line") {
        0 => None,
        _ => Some(serde_json::from_str(&line).expect("a JSON line")),
    }
}

fn event(stream: &mut BufReader<LocalStream>) -> Value {
    next(stream).expect("an event line")["event"].clone()
}

#[test]
fn a_hub_announced_append_reaches_a_caught_up_stream() {
    let mut served = serve();
    let (mut stream, reply) = served.subscribe(json!({"source": NAME}));
    let caught_up = event(&mut stream);
    assert_eq!(caught_up["kind"], "caught_up", "{caught_up}");
    assert_eq!(caught_up["cursor"], reply["cursor"]);
    let seqs = served.append(3, 8);
    for seq in seqs {
        let row = event(&mut stream);
        assert_eq!(
            (row["kind"].as_str(), row["cursor"].as_i64()),
            (Some("ledger.row"), Some(seq)),
            "{row}"
        );
        assert_eq!(row["incarnation"], reply["incarnation"]);
    }
}

#[test]
fn a_replacement_mid_stream_ends_it_with_the_incarnation_lag() {
    let mut served = serve();
    let seqs = served.append(2, 8);
    let (mut stream, reply) = served.subscribe(json!({"source": NAME}));
    assert_eq!(event(&mut stream)["kind"], "caught_up");
    let tx = served.writer.transaction().unwrap();
    let replaced = Ledger::new(NAME).replace(&tx).unwrap();
    tx.commit().unwrap();
    let lag = event(&mut stream);
    assert_eq!(
        lag,
        json!({"kind": "lag", "source": NAME, "after": seqs[1],
               "incarnation": reply["incarnation"], "current_incarnation": replaced}),
    );
    assert!(
        next(&mut stream).is_none(),
        "the stream closes after its lag"
    );
}

#[test]
fn a_prune_ahead_of_a_stalled_reader_ends_it_with_the_floor_lag() {
    let mut served = serve();
    // Far more than the socket buffers hold, so the pump stalls mid-replay.
    let seqs = served.append(3000, 1024);
    let (mut stream, reply) = served.subscribe(json!({
        "source": NAME, "after": 0, "incarnation": reply_incarnation(&served)}));
    assert_eq!(reply["cursor"], 0);
    std::thread::sleep(Duration::from_millis(300));
    let pruned = Ledger::new(NAME)
        .prune_through(
            &mut served.writer,
            *seqs.last().unwrap(),
            1000,
            Duration::from_secs(1),
        )
        .unwrap();
    assert_eq!(pruned, seqs.len());
    let mut delivered = Vec::new();
    let lag = loop {
        let line = event(&mut stream);
        match line["kind"].as_str() {
            Some("ledger.row") => delivered.push(line["cursor"].as_i64().unwrap()),
            _ => break line,
        }
    };
    assert!(
        !delivered.is_empty() && delivered.len() < seqs.len(),
        "the reader stalled mid-replay: {} of {} rows delivered",
        delivered.len(),
        seqs.len()
    );
    assert_eq!(delivered, seqs[..delivered.len()], "in order, each once");
    assert_eq!(
        lag,
        json!({"kind": "lag", "source": NAME, "after": delivered.last().unwrap(),
               "floor": seqs.last().unwrap()}),
    );
    assert!(
        next(&mut stream).is_none(),
        "the stream closes after its lag"
    );
}

fn reply_incarnation(served: &Served) -> Value {
    let (_, reply) = served.subscribe(json!({"source": NAME}));
    reply["incarnation"].clone()
}
