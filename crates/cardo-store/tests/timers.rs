use cardo_store::timers::{self, Driver, Fire, Scheduler, Timer};
use cardo_store::{Migration, Migrations, Mode, Step, schema};
use rusqlite::{Connection, OpenFlags, params};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

const PRODUCT_SET: [Migration; 1] = [Migration {
    version: 1,
    name: "orders",
    step: Step::Sql(
        "CREATE TABLE orders (id TEXT PRIMARY KEY, state TEXT NOT NULL);
         CREATE TABLE effects (seq INTEGER PRIMARY KEY, what TEXT NOT NULL);",
    ),
}];
const PRODUCT: Migrations = Migrations::new("product", &PRODUCT_SET);

const CHILD_MODE: &str = "CARDO_STORE_TIMER_CHILD";
const CHILD_DB: &str = "CARDO_STORE_TIMER_DB";

fn db_path(name: &str) -> PathBuf {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "cardo-store-timers-{}-{}-{name}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("store.sqlite3")
}

/// The product's open: its own file, its own set beside cardo-store's.
fn open(path: &Path) -> Connection {
    let mut conn = Connection::open(path).unwrap();
    conn.busy_timeout(Duration::from_secs(10)).unwrap();
    PRODUCT.migrate(&mut conn, Mode::Apply).unwrap();
    schema().migrate(&mut conn, Mode::Apply).unwrap();
    conn
}

fn read_only(path: &Path) -> Connection {
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    conn.busy_timeout(Duration::from_secs(10)).unwrap();
    conn
}

fn effects(conn: &Connection) -> Vec<String> {
    let mut statement = conn
        .prepare("SELECT what FROM effects ORDER BY seq")
        .unwrap();
    statement
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn record(conn: &Connection, what: &str) {
    conn.execute("INSERT INTO effects (what) VALUES (?1)", [what])
        .unwrap();
}

fn pair(kind: &str, key: &str) -> (String, String) {
    (kind.into(), key.into())
}

/// The child's side of the crash test, run as this test binary re-invoked
/// with [`CHILD_MODE`] set. Without it, this test does nothing.
#[test]
fn child_process() {
    let Ok(mode) = std::env::var(CHILD_MODE) else {
        return;
    };
    let path = PathBuf::from(std::env::var(CHILD_DB).unwrap());
    let mut conn = open(&path);
    let say = |line: &str| {
        let mut stdout = std::io::stdout();
        writeln!(stdout, "CHILD {line}").unwrap();
        stdout.flush().unwrap();
    };
    match mode.as_str() {
        "commit" => {
            let tx = conn.transaction().unwrap();
            tx.execute("INSERT INTO orders (id, state) VALUES ('o1', 'open')", [])
                .unwrap();
            timers::schedule(&tx, "expire", "o1", 1_000, "{\"order\":\"o1\"}").unwrap();
            tx.commit().unwrap();
            say("committed");
            hang();
        }
        "fire-and-hang" => {
            let mut scheduler = Scheduler::new();
            scheduler.on_timer("expire", move |tx, timer| {
                record(tx, &format!("expire {}", timer.key));
                say("in-fire");
                hang();
            });
            scheduler.tick(&mut conn, 2_000).unwrap();
        }
        "fire" => {
            let mut scheduler = Scheduler::new();
            scheduler.on_timer("expire", |tx, timer| {
                record(tx, &format!("expire {}", timer.key));
                tx.execute(
                    "UPDATE orders SET state = 'expired' WHERE id = ?1",
                    [&timer.key],
                )?;
                Ok(Fire::Done)
            });
            let tick = scheduler.tick(&mut conn, 2_000).unwrap();
            say(&format!("fired {}", tick.fired.len()));
        }
        other => panic!("unknown child mode {other}"),
    }
}

fn hang() -> ! {
    loop {
        std::thread::sleep(Duration::from_secs(60));
    }
}

fn spawn_child(mode: &str, path: &Path) -> (Child, impl Iterator<Item = String>) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "child_process",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD_MODE, mode)
        .env(CHILD_DB, path)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let lines = BufReader::new(child.stdout.take().unwrap())
        .lines()
        .map(Result::unwrap)
        // libtest prints `test child_process ... ` on the same line.
        .filter_map(|line| line.split_once("CHILD ").map(|(_, said)| said.to_owned()));
    (child, lines)
}

/// Runs `mode` until it says `line`, then kills it with SIGKILL.
fn kill_after(mode: &str, path: &Path, line: &str) {
    let (mut child, mut lines) = spawn_child(mode, path);
    assert_eq!(lines.next().as_deref(), Some(line), "{mode} child");
    child.kill().unwrap();
    let status = child.wait().unwrap();
    assert!(
        died_by_kill(status),
        "{mode} child died by SIGKILL: {status}"
    );
}

/// Runs a `fire` child to exit and returns how many timers it fired.
fn restart_and_fire(path: &Path) -> usize {
    let (mut child, mut lines) = spawn_child("fire", path);
    let said = lines.next().expect("fire child reports");
    assert!(child.wait().unwrap().success());
    said.strip_prefix("fired ").unwrap().parse().unwrap()
}

#[test]
fn a_committed_timer_fires_exactly_once_across_sigkill_and_restart() {
    let path = db_path("crash");

    // A child commits an order and its expiry timer in one transaction, then
    // dies by SIGKILL.
    kill_after("commit", &path, "committed");
    let conn = read_only(&path);
    let armed = timers::get(&conn, "expire", "o1").unwrap();
    assert_eq!(armed.map(|timer| timer.fire_at_ms), Some(1_000));
    drop(conn);

    // A restarted child dies inside the fire, after the handler wrote its
    // effect and before the commit: the effect and the removal are lost
    // together, so the timer is still armed.
    kill_after("fire-and-hang", &path, "in-fire");
    let conn = read_only(&path);
    assert_eq!(
        effects(&conn),
        Vec::<String>::new(),
        "a killed fire left its effect"
    );
    assert!(
        timers::get(&conn, "expire", "o1").unwrap().is_some(),
        "a killed fire removed its timer"
    );
    drop(conn);

    // The next start fires the overdue timer; every start after fires nothing.
    assert_eq!(
        restart_and_fire(&path),
        1,
        "the first restart fires the timer"
    );
    assert_eq!(restart_and_fire(&path), 0, "a later restart fires it again");
    let conn = read_only(&path);
    assert_eq!(
        effects(&conn),
        vec!["expire o1"],
        "the timer fired exactly once"
    );
    assert_eq!(timers::get(&conn, "expire", "o1").unwrap(), None);
    let state: String = conn
        .query_row("SELECT state FROM orders WHERE id = 'o1'", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(state, "expired");
}

#[test]
fn overdue_timers_fire_once_and_each_fire_commits_with_its_effect() {
    let path = db_path("overdue");
    let mut conn = open(&path);

    // A timer scheduled in a transaction that rolls back never existed.
    let tx = conn.transaction().unwrap();
    tx.execute("INSERT INTO orders (id, state) VALUES ('gone', 'open')", [])
        .unwrap();
    timers::schedule(&tx, "expire", "gone", 100, "").unwrap();
    tx.rollback().unwrap();
    assert_eq!(timers::list(&conn).unwrap(), Vec::<Timer>::new());

    let tx = conn.transaction().unwrap();
    for (kind, key, at) in [
        ("expire", "a", 100),
        ("expire", "b", 200),
        ("expire", "later", 5_000),
        ("renew", "lease", 300),
        ("flaky", "f", 400),
        ("unhandled", "u", 50),
    ] {
        timers::schedule(&tx, kind, key, at, "").unwrap();
    }
    tx.commit().unwrap();

    let flaky_failed = Arc::new(AtomicBool::new(false));
    let mut scheduler = Scheduler::new().retry_after(Duration::from_millis(500));
    scheduler
        .on_timer("expire", |tx, timer| {
            record(tx, &format!("expire {}", timer.key));
            Ok(Fire::Done)
        })
        .on_timer("renew", |tx, timer| {
            record(tx, &format!("renew {}", timer.key));
            Ok(Fire::Rearm(timer.fire_at_ms + 1_000))
        })
        .on_timer("flaky", {
            let failed = Arc::clone(&flaky_failed);
            move |tx, timer| {
                record(tx, &format!("flaky {}", timer.key));
                if failed.swap(true, Ordering::SeqCst) {
                    Ok(Fire::Done)
                } else {
                    Err("target unavailable".into())
                }
            }
        });

    let tick = scheduler.tick(&mut conn, 1_000).unwrap();
    assert_eq!(
        tick.fired,
        vec![
            pair("expire", "a"),
            pair("expire", "b"),
            pair("renew", "lease")
        ]
    );
    assert_eq!(
        tick.failed,
        vec![("flaky".into(), "f".into(), "target unavailable".into())]
    );
    assert_eq!(
        effects(&conn),
        vec!["expire a", "expire b", "renew lease"],
        "a failed fire's effect rolled back with it"
    );
    let flaky = timers::get(&conn, "flaky", "f").unwrap().unwrap();
    assert_eq!(
        (
            flaky.attempts,
            flaky.last_error.as_deref(),
            flaky.fire_at_ms
        ),
        (1, Some("target unavailable"), 1_500)
    );
    assert_eq!(
        timers::get(&conn, "renew", "lease")
            .unwrap()
            .unwrap()
            .fire_at_ms,
        1_300
    );

    // Nothing fires twice at the same time.
    assert_eq!(
        scheduler.tick(&mut conn, 1_000).unwrap(),
        Default::default()
    );

    let tick = scheduler.tick(&mut conn, 1_500).unwrap();
    assert_eq!(tick.fired, vec![pair("renew", "lease"), pair("flaky", "f")]);
    assert_eq!(
        effects(&conn),
        vec![
            "expire a",
            "expire b",
            "renew lease",
            "renew lease",
            "flaky f"
        ]
    );
    let left: Vec<_> = timers::list(&conn)
        .unwrap()
        .into_iter()
        .map(|timer| (timer.kind, timer.key, timer.fire_at_ms))
        .collect();
    assert_eq!(
        left,
        vec![
            ("unhandled".into(), "u".into(), 50),
            ("renew".into(), "lease".into(), 2_300),
            ("expire".into(), "later".into(), 5_000),
        ]
    );
    assert_eq!(scheduler.next_due(&conn).unwrap(), Some(2_300));
}

#[test]
fn the_status_op_reports_a_failing_periodic_task() {
    let path = db_path("periodic");
    let mut conn = open(&path);
    let upstream_down = Arc::new(AtomicBool::new(true));
    let mut scheduler = Scheduler::new();
    scheduler
        .periodic("sweep", Duration::from_millis(1_000), |tx| {
            record(tx, "sweep");
            Ok(())
        })
        .periodic("pull", Duration::from_millis(2_000), {
            let down = Arc::clone(&upstream_down);
            move |tx| {
                record(tx, "pull");
                if down.load(Ordering::SeqCst) {
                    Err("upstream down".into())
                } else {
                    Ok(())
                }
            }
        });

    let tick = scheduler.tick(&mut conn, 10_000).unwrap();
    assert_eq!(tick.ran, vec!["sweep"]);
    assert_eq!(
        tick.run_failed,
        vec![("pull".into(), "upstream down".into())]
    );

    // Another process reads the status on a read-only connection.
    let reader = read_only(&path);
    let status = timers::status(&reader).unwrap();
    let pull = status.iter().find(|task| task.name == "pull").unwrap();
    assert!(pull.is_failing(), "pull reports failing: {pull:?}");
    assert_eq!(
        (
            pull.last_error.as_deref(),
            pull.last_error_ms,
            pull.last_run_ms,
            pull.last_ok_ms,
            pull.next_due_ms,
            pull.failures,
        ),
        (
            Some("upstream down"),
            Some(10_000),
            Some(10_000),
            None,
            12_000,
            1
        )
    );
    let sweep = status.iter().find(|task| task.name == "sweep").unwrap();
    assert_eq!(
        (sweep.is_failing(), sweep.last_ok_ms, sweep.next_due_ms),
        (false, Some(10_000), 11_000)
    );

    assert_eq!(
        scheduler.tick(&mut conn, 11_000).unwrap().ran,
        vec!["sweep"]
    );
    let tick = scheduler.tick(&mut conn, 12_000).unwrap();
    assert_eq!(tick.run_failed.len(), 1);
    let pull = timers::status(&reader).unwrap().remove(0);
    assert_eq!(
        (pull.name.as_str(), pull.failures, pull.runs),
        ("pull", 2, 2)
    );

    upstream_down.store(false, Ordering::SeqCst);
    scheduler.tick(&mut conn, 14_000).unwrap();
    let pull = timers::status(&reader).unwrap().remove(0);
    assert_eq!(
        (
            pull.is_failing(),
            pull.last_ok_ms,
            pull.last_error.as_deref()
        ),
        (false, Some(14_000), Some("upstream down")),
        "a recovered task keeps its last error"
    );
    assert_eq!(
        effects(&conn),
        vec!["sweep", "sweep", "sweep", "sweep", "pull"],
        "failed runs left no effect"
    );
}

#[test]
fn the_driver_thread_fires_a_timer_the_product_armed() {
    let path = db_path("driver");
    let product = open(&path);
    let mut scheduler = Scheduler::new();
    scheduler.on_timer("expire", |tx, timer| {
        record(tx, &format!("expire {}", timer.key));
        Ok(Fire::Done)
    });
    let driver = Driver::spawn(scheduler, open(&path), Duration::from_secs(30));

    timers::schedule(&product, "expire", "d1", timers::now_ms(), "").unwrap();
    driver.wake();
    let deadline = Instant::now() + Duration::from_secs(10);
    while effects(&product).is_empty() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        effects(&product),
        vec!["expire d1"],
        "the driver fired the timer"
    );
    assert_eq!(driver.last_error(), None);
    driver.stop();
    assert_eq!(timers::get(&product, "expire", "d1").unwrap(), None);
}

#[test]
fn every_call_refuses_schema_behind_until_the_set_is_applied() {
    let mut conn = Connection::open_in_memory().unwrap();
    PRODUCT.migrate(&mut conn, Mode::Apply).unwrap();
    schema().migrate(&mut conn, Mode::HoldBack).unwrap();

    let mut scheduler = Scheduler::new();
    let refusals = [
        timers::schedule(&conn, "expire", "x", 0, "").unwrap_err(),
        timers::status(&conn).unwrap_err(),
        scheduler.tick(&mut conn, 0).unwrap_err(),
    ];
    for refusal in refusals {
        assert_eq!(refusal.code(), "schema_behind", "{refusal}");
    }

    schema().migrate(&mut conn, Mode::Apply).unwrap();
    timers::schedule(&conn, "expire", "x", 0, "").unwrap();
    assert_eq!(timers::list(&conn).unwrap().len(), 1);
    let ledger: Vec<(String, u32)> = conn
        .prepare("SELECT component, version FROM cardo_migrations ORDER BY component")
        .unwrap()
        .query_map(params![], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let mut expected: Vec<(String, u32)> = (1..=schema().known())
        .map(|version| ("cardo-store".into(), version))
        .collect();
    expected.push(("product".into(), 1));
    assert_eq!(ledger, expected);
}

/// A forced kill: SIGKILL on Unix; on Windows, TerminateProcess with exit
/// code 1 (`Child::kill`, `taskkill /F`).
fn died_by_kill(status: std::process::ExitStatus) -> bool {
    #[cfg(unix)]
    let killed = std::os::unix::process::ExitStatusExt::signal(&status) == Some(9);
    #[cfg(windows)]
    let killed = status.code() == Some(1);
    killed
}
