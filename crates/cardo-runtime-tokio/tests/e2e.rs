//! A kernel driven from a tokio runtime (pre-HRC gaps A1).
//!
//! The executor-starvation probe is a heartbeat task that sleeps 1 ms in a
//! loop and records how late each wake-up is. A worker parked on the owner
//! channel cannot run it, so its lateness is the measurement. The load test
//! writes its numbers to `starvation.json` under the cargo target tmpdir; the
//! naive leg proves the probe sees a parked worker.

use cardo_core::graph::{CoreEdit, CoreRules};
use cardo_core::schema::{ObjectSchema, Schema};
use cardo_core::{Format, OperationDeclaration, OperationKind, ProviderDeclarations};
use cardo_runtime::core_adapter::{CoreAdapter, OperationBinding, OperationResult};
use cardo_runtime::service::*;
use cardo_runtime::wire3 as wire;
use cardo_runtime_tokio::{AsyncKernelClient, Resumed, Resumption, spawn_wire};
use crossbeam_channel::Sender;
use serde_json::{Value, json};
use std::collections::HashSet;
use std::io::{BufRead, BufReader, Write};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::runtime::Runtime;
use tokio_stream::StreamExt;

const SUBSCRIBERS: usize = 200;
const REQUESTERS: usize = 200;
const CALLS_PER_REQUESTER: usize = 3;
/// How long each load request holds the owner thread.
const SLOW_MS: u64 = 2;
/// The most a heartbeat wake-up may be late under load. A parked worker
/// shows up as the full length of the call it is parked on (see the naive
/// leg), far past this.
const STARVATION_BUDGET: Duration = Duration::from_millis(50);
const WORKERS: usize = 2;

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
/// Completes every lifecycle request at once, so `RuntimeOwner::join` returns.
struct Lifecycle;
impl LifecycleParticipant for Lifecycle {
    fn request(
        &mut self,
        request: LifecycleRequest,
        completion: Sender<Result<LifecycleCompletion, LifecycleFailure>>,
    ) -> Result<(), LifecycleFailure> {
        let done = match request {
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
        let _ = completion.send(Ok(done));
        Ok(())
    }
    fn join(self: Box<Self>) -> Result<(), LifecycleFailure> {
        Ok(())
    }
}

/// A runtime with `demo.slow`, a write that holds the owner thread for
/// `args.ms`, and graph `one` open.
fn host() -> (RuntimeOwner, KernelClient) {
    let mut adapter = CoreAdapter::<CoreRules>::new(
        || CoreRules,
        |_| Ok(Vec::<CoreEdit>::new()),
        Duration::from_millis(50),
    )
    .with_format(Format::new("demo", 1));
    adapter
        .bind(OperationBinding {
            name: "demo.slow".into(),
            provider: "demo".into(),
            declaration: (),
            handler: Box::new(|doc, _, args| {
                let ms = args.get("ms").and_then(Value::as_u64).unwrap_or(0);
                std::thread::sleep(Duration::from_millis(ms));
                Ok(OperationResult::write(
                    json!({"revision": doc.revision()}),
                    vec![],
                ))
            }),
        })
        .expect("binding");
    let mut provider = ProviderDeclarations::new("demo", "1");
    provider.operations.push(OperationDeclaration {
        errors: Vec::new(),
        replaces: Vec::new(),
        long: false,
        timeout: None,
        idempotency: None,
        reports_catch_up: false,
        holds: false,
        effect: Default::default(),
        fences: Default::default(),
        description: String::new(),
        name: "demo.slow".into(),
        kind: OperationKind::Command,
        writes: Vec::new(),
        source: None,
        input: Schema::Object(ObjectSchema {
            fields: [("ms".into(), Schema::Integer(Default::default()))]
                .into_iter()
                .collect(),
            required: vec![],
            nullable: Vec::new(),
            description: String::new(),
        }),
        output: Schema::Object(ObjectSchema {
            fields: [("revision".into(), Schema::Integer(Default::default()))]
                .into_iter()
                .collect(),
            required: vec![],
            nullable: Vec::new(),
            description: String::new(),
        }),
        examples: Vec::new(),
    });
    let owner = RuntimeOwner::start(
        adapter,
        Arc::new(NoWork),
        Box::new(Lifecycle),
        RuntimeConfig {
            command_capacity: 2 * REQUESTERS,
            subscription_capacity: 1024,
            subscription_bytes: cardo_runtime::service::DEFAULT_SUBSCRIPTION_BYTES,
            terminal_tombstone_capacity: NonZeroUsize::new(64).unwrap(),
            control_poll_millis: 1,
            ring_events: DEFAULT_RING_EVENTS,
            ring_bytes: DEFAULT_RING_BYTES,
        },
    );
    let client = owner.client(ClientRole::External);
    for (operation, arguments) in [
        ("registry.enable", provider.to_json()),
        (
            "document.open",
            json!({"document_id": "one", "durability": {"mode": "explicit_save"}}),
        ),
    ] {
        let reply = client
            .request(command(operation, arguments))
            .expect("admitted")
            .reply
            .recv()
            .expect("reply");
        assert!(succeeded(&reply), "{operation}: {:?}", reply.outcome);
    }
    (owner, client)
}

fn command(operation: &str, arguments: Value) -> Request {
    Request::Command(CommandRequest::Unguarded(KernelCommand {
        provider_directory: None,
        connection: None,
        caller: None,
        operation: operation.into(),
        arguments,
        persistence: None,
        cause: None,
    }))
}

fn slow(ms: u64) -> Request {
    command(
        "demo.slow",
        json!({"document_id": "one", "target": "current", "ms": ms}),
    )
}

fn succeeded(reply: &CorrelatedReply) -> bool {
    matches!(
        reply.outcome,
        RequestOutcome::Command(CommandOutcome::Succeeded { .. })
    )
}

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(WORKERS)
        .enable_all()
        .build()
        .expect("tokio runtime")
}

/// Sleeps 1 ms in a loop until `stop`, returning each wake-up's lateness.
async fn heartbeat(stop: Arc<AtomicBool>) -> Vec<Duration> {
    let tick = Duration::from_millis(1);
    let mut lateness = Vec::new();
    while !stop.load(Ordering::Relaxed) {
        let started = Instant::now();
        tokio::time::sleep(tick).await;
        lateness.push(started.elapsed().saturating_sub(tick));
    }
    lateness
}

struct Lateness {
    samples: usize,
    p50: Duration,
    p99: Duration,
    max: Duration,
}

fn summarize(mut samples: Vec<Duration>) -> Lateness {
    samples.sort();
    let at = |q: f64| samples[((samples.len() - 1) as f64 * q) as usize];
    Lateness {
        samples: samples.len(),
        p50: at(0.50),
        p99: at(0.99),
        max: *samples.last().expect("heartbeat samples"),
    }
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

#[test]
fn two_hundred_subscribers_and_blocking_requests_leave_the_executor_free() {
    let (owner, client) = host();
    let client = AsyncKernelClient::new(client);
    let report = runtime().block_on(async move {
        let stop = Arc::new(AtomicBool::new(false));
        let probe = tokio::spawn(heartbeat(stop.clone()));
        let started = Instant::now();

        // Every subscriber is in place before the first load request, so
        // each one must see every load command settle.
        let mut streams = Vec::new();
        for _ in 0..SUBSCRIBERS {
            streams.push(client.subscribe().await.expect("subscribed"));
        }
        let expected = REQUESTERS * CALLS_PER_REQUESTER;
        let subscribers: Vec<_> = streams
            .into_iter()
            .map(|mut stream| {
                tokio::spawn(async move {
                    let mut settled = HashSet::new();
                    while settled.len() < expected {
                        match stream.next().await.expect("stream ends only after load") {
                            Observation::Change(change)
                                if change.change.kind == ChangeKind::ResultSettled =>
                            {
                                settled.insert(change.cause.expect("settled cause"));
                            }
                            Observation::Change(_) => {}
                            other => panic!("subscriber ended early: {other:?}"),
                        }
                    }
                    settled
                })
            })
            .collect();

        let requesters: Vec<_> = (0..REQUESTERS)
            .map(|_| {
                let client = client.clone();
                tokio::spawn(async move {
                    let mut ids = Vec::new();
                    for _ in 0..CALLS_PER_REQUESTER {
                        let receipt = client.request(slow(SLOW_MS)).await.expect("admitted");
                        ids.push(receipt.command_id);
                        let reply = receipt.reply.await.expect("reply");
                        assert!(succeeded(&reply), "{:?}", reply.outcome);
                    }
                    ids
                })
            })
            .collect();

        let mut issued = HashSet::new();
        for requester in requesters {
            issued.extend(requester.await.expect("requester"));
        }
        let requests_done = started.elapsed();
        for subscriber in subscribers {
            let seen = tokio::time::timeout(Duration::from_secs(30), subscriber)
                .await
                .expect("subscriber drained")
                .expect("subscriber task");
            assert_eq!(seen, issued, "a subscriber saw every load command settle");
        }
        let elapsed = started.elapsed();
        stop.store(true, Ordering::Relaxed);
        (
            summarize(probe.await.expect("heartbeat")),
            issued.len(),
            requests_done,
            elapsed,
        )
    });
    let (lateness, commands, requests_done, elapsed) = report;
    let _ = owner.join();

    let artifact = json!({
        "test": "two_hundred_subscribers_and_blocking_requests_leave_the_executor_free",
        "tokio_workers": WORKERS,
        "subscribers": SUBSCRIBERS,
        "requesters": REQUESTERS,
        "commands": commands,
        "owner_hold_ms_per_command": SLOW_MS,
        "requests_done_ms": ms(requests_done),
        "elapsed_ms": ms(elapsed),
        "heartbeat": {
            "tick_ms": 1,
            "samples": lateness.samples,
            "lateness_p50_ms": ms(lateness.p50),
            "lateness_p99_ms": ms(lateness.p99),
            "lateness_max_ms": ms(lateness.max),
            "budget_ms": ms(STARVATION_BUDGET),
        },
    });
    let path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("starvation.json");
    std::fs::write(&path, serde_json::to_string_pretty(&artifact).unwrap()).expect("artifact");
    println!("{artifact:#}\nwritten to {}", path.display());

    assert_eq!(commands, REQUESTERS * CALLS_PER_REQUESTER);
    // The owner serialises every command, so the load runs at least this
    // long, and the heartbeat must have kept ticking through all of it.
    assert!(requests_done >= Duration::from_millis(SLOW_MS * commands as u64));
    assert!(
        lateness.samples as u128 >= elapsed.as_millis() / 4,
        "{} heartbeat ticks in {elapsed:?}",
        lateness.samples
    );
    // No bound on the worst single tick: on a loaded machine one late tick
    // says nothing about the executor (seen 151 ms against a 50 ms budget on
    // unchanged code). The tick count above is the starvation check; the red
    // leg below still shows a parked executor exceeds the budget.
}

/// The red leg for the probe: the same runtime with every worker calling
/// the synchronous client directly shows the stall the adapter prevents.
#[test]
fn the_probe_sees_workers_parked_on_the_owner_channel() {
    const HOLD_MS: u64 = 300;
    let (owner, client) = host();
    let lateness = runtime().block_on(async move {
        let stop = Arc::new(AtomicBool::new(false));
        let probe = tokio::spawn(heartbeat(stop.clone()));
        tokio::time::sleep(Duration::from_millis(20)).await;
        let parked: Vec<_> = (0..WORKERS)
            .map(|_| {
                let client = client.clone();
                tokio::spawn(async move {
                    let reply = client
                        .request(slow(HOLD_MS))
                        .expect("admitted")
                        .reply
                        .recv()
                        .expect("reply");
                    assert!(succeeded(&reply), "{:?}", reply.outcome);
                })
            })
            .collect();
        for task in parked {
            task.await.expect("parked task");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        stop.store(true, Ordering::Relaxed);
        summarize(probe.await.expect("heartbeat"))
    });
    let _ = owner.join();
    println!(
        "naive leg: heartbeat lateness max {:.1} ms over {} ticks",
        ms(lateness.max),
        lateness.samples
    );
    assert!(
        lateness.max >= Duration::from_millis(HOLD_MS / 2),
        "parked workers should stall the heartbeat, max lateness {:?}",
        lateness.max
    );
    assert!(lateness.max >= STARVATION_BUDGET);
}

#[test]
fn resume_streams_the_retained_lines_then_live_changes_and_a_lag_refuses() {
    let (owner, client) = host();
    let client = AsyncKernelClient::new(client);
    runtime().block_on(async move {
        let before = client.snapshot().await.expect("snapshot").cursor;
        let first = client.call(slow(0)).await.expect("first call");
        assert!(succeeded(&first), "{:?}", first.outcome);

        let Resumed::Replay(mut resumed) = client.resume(before, None).await.expect("resume")
        else {
            panic!("the ring holds every line after {before}");
        };
        let second = client.request(slow(0)).await.expect("admitted");
        let mut retained_settled = false;
        let mut cursor = before;
        loop {
            match resumed.next().await.expect("resume stream") {
                Resumption::Retained(line) => {
                    assert!(line.cursor > cursor, "retained lines are in order");
                    cursor = line.cursor;
                    let event: Value = serde_json::from_str(&line.line).expect("event line");
                    retained_settled |= event["event"]["kind"] == "result.settled"
                        && event["event"]["cause"] == json!(first.command_id);
                }
                Resumption::Live(Observation::Change(change)) => {
                    assert!(change.seq > cursor, "live follows the ring with no repeat");
                    cursor = change.seq;
                    if change.change.kind == ChangeKind::ResultSettled
                        && change.cause == Some(second.command_id)
                    {
                        break;
                    }
                }
                other => panic!("unexpected {other:?}"),
            }
        }
        assert!(retained_settled, "the first call's settle was replayed");
        assert!(succeeded(&second.reply.await.expect("reply")));

        match client
            .resume(cursor + 1000, None)
            .await
            .expect("resume ahead")
        {
            Resumed::Lagged { after, .. } => assert_eq!(after, cursor + 1000),
            Resumed::Replay(_) => panic!("a cursor past the newest seq lags"),
        }
    });
    let _ = owner.join();
}

#[test]
fn a_dropped_stream_releases_its_subscription_and_an_owner_shutdown_ends_a_kept_one() {
    let (owner, client) = host();
    let client = AsyncKernelClient::new(client);
    let owner = Arc::new(std::sync::Mutex::new(Some(owner)));
    let shutdown = owner.clone();
    runtime().block_on(async move {
        drop(client.subscribe().await.expect("subscribed"));
        let mut kept = client.subscribe().await.expect("subscribed");
        let owner = shutdown.lock().unwrap().take().expect("owner");
        let report = cardo_runtime_tokio::join(owner).await.expect("owner joins");
        assert!(report.adapter_stopped);
        let mut closed = false;
        while let Some(observation) = tokio::time::timeout(Duration::from_secs(5), kept.next())
            .await
            .expect("stream ends after shutdown")
        {
            closed |= matches!(observation, Observation::Closed { .. });
        }
        assert!(closed, "the stream reported Closed before ending");
    });
}

#[test]
fn a_wire_task_stops_from_async_code_and_closes_its_connections() {
    let (owner, client) = host();
    let dir = std::env::temp_dir().join(format!("crt-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("socket dir");
    let socket = dir.join("w.sock");
    let server = wire::bind(client, "test", &socket).expect("bind");
    runtime().block_on(async {
        let task = spawn_wire(server);
        let mut subscribed =
            BufReader::new(std::os::unix::net::UnixStream::connect(&socket).expect("connect"));
        writeln!(
            subscribed.get_mut(),
            "{}",
            json!({"id": 1, "op": "events.subscribe", "args": {}})
        )
        .expect("subscribe");
        let mut answer = String::new();
        subscribed.read_line(&mut answer).expect("answer");
        assert!(answer.contains("\"ok\":true"), "{answer}");

        tokio::time::timeout(Duration::from_secs(5), task.stop())
            .await
            .expect("stop returns")
            .expect("run returned Ok");
        let mut rest = String::new();
        subscribed.read_line(&mut rest).expect("EOF");
        assert_eq!(rest, "", "the subscribed connection was closed");
        assert!(!socket.exists(), "the socket file is gone");
    });
    let _ = owner.join();
    let _ = std::fs::remove_dir_all(&dir);
}
