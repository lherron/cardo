use super::*;

pub(super) const ORDERS: &str = "orders";
pub(super) const OTHER: &str = "other";
pub(super) const CHILD: &str = "CARDO_SUBSCRIBE_CHILD";
pub(super) const CHILD_DIR: &str = "CARDO_SUBSCRIBE_DIR";
pub(super) const DEADLINE: Duration = Duration::from_secs(20);

pub(super) fn db_dir(name: &str) -> PathBuf {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "cardo-sub-{}-{}-{name}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

pub(super) fn store_path(dir: &Path) -> PathBuf {
    dir.join("store.sqlite3")
}

/// The product's file: cardo-store's set and the product's effect tables.
pub(super) fn open(path: &Path) -> Connection {
    let mut conn = Connection::open(path).unwrap();
    conn.busy_timeout(Duration::from_secs(10)).unwrap();
    conn.pragma_update(None, "journal_mode", "WAL").unwrap();
    schema().migrate(&mut conn, Mode::Apply).unwrap();
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS handled (
             n INTEGER PRIMARY KEY AUTOINCREMENT, consumer TEXT NOT NULL,
             incarnation TEXT NOT NULL, seq INTEGER NOT NULL, payload TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS resets (
             n INTEGER PRIMARY KEY AUTOINCREMENT, consumer TEXT NOT NULL,
             reason TEXT NOT NULL, incarnation TEXT NOT NULL, seq INTEGER NOT NULL);",
    )
    .unwrap();
    conn
}

pub(super) fn reader(ledger: &str, path: &Path, hub: &LedgerHub) -> Arc<LedgerReader> {
    let path = path.to_owned();
    Arc::new(
        Ledger::new(ledger)
            .source(move || {
                let conn = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
                conn.busy_timeout(Duration::from_secs(10))?;
                Ok(conn)
            })
            .unwrap()
            .announced_by(hub),
    )
}

pub(super) fn identity(n: i64) -> Map<String, Value> {
    let Value::Object(identity) = json!({"n": n}) else {
        unreachable!()
    };
    identity
}

/// Appends `count` rows to `ledger`, each in its own announced transaction,
/// with a row of the sibling ledger before each, so the ledger's seqs have
/// holes.
pub(super) fn append(
    hub: &LedgerHub,
    conn: &mut Connection,
    ledger: &str,
    count: usize,
) -> Vec<i64> {
    let (ledger, other) = (Ledger::new(ledger), Ledger::new(OTHER));
    (0..count)
        .map(|n| {
            hub.transact(conn, |tx| {
                other.append(tx, "noise", &identity(-1), &json!({}))?;
                ledger.append(tx, "order", &identity(n as i64), &json!({"n": n}))
            })
            .unwrap()
        })
        .collect()
}

/// A burst: `commits` transactions of `rows` orders each, so each wake
/// announces only its commit's highest seq.
pub(super) fn burst(hub: &LedgerHub, conn: &mut Connection, commits: usize, rows: usize) {
    let (ledger, other) = (Ledger::new(ORDERS), Ledger::new(OTHER));
    for _ in 0..commits {
        hub.transact(conn, |tx| {
            for n in 0..rows {
                other.append(tx, "noise", &identity(-1), &json!({}))?;
                ledger.append(tx, "order", &identity(n as i64), &json!({"n": n}))?;
            }
            Ok::<_, cardo_store::Error>(())
        })
        .unwrap();
    }
}

pub(super) fn write<T>(conn: &mut Connection, body: impl FnOnce(&Transaction<'_>) -> T) -> T {
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    let value = body(&tx);
    tx.commit().unwrap();
    value
}

pub(super) fn existing(conn: &Connection, ledger: &str, after: i64) -> Vec<i64> {
    let mut statement = conn
        .prepare("SELECT seq FROM cardo_ledger_rows WHERE ledger = ?1 AND seq > ?2 ORDER BY seq")
        .unwrap();
    statement
        .query_map(params![ledger, after], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

pub(super) fn handled(conn: &Connection, consumer: &str) -> Vec<(String, i64)> {
    let mut statement = conn
        .prepare("SELECT incarnation, seq FROM handled WHERE consumer = ?1 ORDER BY n")
        .unwrap();
    statement
        .query_map([consumer], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

pub(super) fn handled_seqs(conn: &Connection, consumer: &str) -> Vec<i64> {
    handled(conn, consumer)
        .into_iter()
        .map(|(_, seq)| seq)
        .collect()
}

pub(super) fn resets(conn: &Connection, consumer: &str) -> Vec<(String, Cursor)> {
    let mut statement = conn
        .prepare("SELECT reason, incarnation, seq FROM resets WHERE consumer = ?1 ORDER BY n")
        .unwrap();
    statement
        .query_map([consumer], |row| {
            Ok((
                row.get(0)?,
                Cursor::new(row.get::<_, String>(1)?, row.get(2)?),
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// The ledger's incarnation in `conn`'s file; empty in a file that doesn't
/// hold the ledger (a consumer whose cursor lives elsewhere).
pub(super) fn incarnation(conn: &Connection, ledger: &str) -> String {
    conn.query_row(
        "SELECT incarnation FROM cardo_ledgers WHERE ledger = ?1",
        [ledger],
        |row| row.get(0),
    )
    .optional()
    .unwrap()
    .unwrap_or_default()
}

pub(super) fn head(conn: &Connection) -> i64 {
    conn.query_row(
        "SELECT coalesce((SELECT seq FROM sqlite_sequence WHERE name = 'cardo_ledger_rows'), 0)",
        [],
        |row| row.get(0),
    )
    .unwrap()
}

/// Polls `handle`'s status until `done` holds or `within` passes, and returns
/// the last status either way: the caller asserts on it.
pub(super) fn wait_for(
    handle: &CursoredHandle,
    within: Duration,
    done: impl Fn(&SubscriptionStatus) -> bool,
) -> SubscriptionStatus {
    let until = Instant::now() + within;
    loop {
        let status = handle.status();
        if done(&status) || Instant::now() >= until {
            return status;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

pub(super) fn at_head(path: &Path) -> impl Fn(&SubscriptionStatus) -> bool {
    let path = path.to_owned();
    move |status| {
        let head = head(&open(&path));
        status
            .cursor
            .as_ref()
            .is_some_and(|cursor| cursor.seq >= head)
    }
}

pub(super) fn spec(consumer: &str) -> Cursored {
    Cursored {
        poll: Duration::from_millis(20),
        reconcile_every: Duration::from_millis(50),
        effect_timeout: Duration::from_secs(5),
        backoff: Duration::from_millis(20),
        backoff_max: Duration::from_millis(200),
        ..Cursored::new(consumer)
    }
}

/// Dies by SIGKILL (on Windows, `taskkill /F`), as a crash would.
fn sigkill_self() -> ! {
    let pid = std::process::id().to_string();
    #[cfg(unix)]
    let _ = Command::new("kill").args(["-KILL", &pid]).status();
    #[cfg(windows)]
    let _ = Command::new("taskkill").args(["/F", "/PID", &pid]).status();
    loop {
        std::thread::sleep(Duration::from_secs(1));
    }
}

/// A DB-only consumer that records every row it handles, and every reset,
/// in the transaction it is given.
pub(super) struct Recorder {
    pub(super) consumer: String,
    pub(super) delay: Duration,
    /// Dies by SIGKILL inside this batch (1-based), after recording it.
    pub(super) kill_in_batch: Option<usize>,
    /// Fails every batch that contains this seq.
    pub(super) poison: Option<i64>,
    pub(super) batches: usize,
}

impl Recorder {
    pub(super) fn new(consumer: &str) -> Self {
        Self {
            consumer: consumer.into(),
            delay: Duration::ZERO,
            kill_in_batch: None,
            poison: None,
            batches: 0,
        }
    }
}

impl DbHandler for Recorder {
    fn handle(
        &mut self,
        tx: &Transaction<'_>,
        rows: &[LedgerRow],
        _: &str,
    ) -> Result<Vec<Outcome>, HandlerError> {
        self.batches += 1;
        std::thread::sleep(self.delay);
        let incarnation = incarnation(tx, ORDERS);
        let mut outcomes = Vec::new();
        for row in rows {
            if self.poison == Some(row.seq) {
                if outcomes.is_empty() {
                    return Err(HandlerError::new("poison", format!("row {}", row.seq)));
                }
                return Ok(outcomes);
            }
            tx.execute(
                "INSERT INTO handled (consumer, incarnation, seq, payload) VALUES (?1, ?2, ?3, ?4)",
                params![self.consumer, incarnation, row.seq, row.payload.to_string()],
            )?;
            outcomes.push(Outcome::Advance);
        }
        if self.kill_in_batch == Some(self.batches) {
            sigkill_self();
        }
        Ok(outcomes)
    }

    fn reset(&mut self, tx: &Transaction<'_>, reset: &Reset) -> Result<(), HandlerError> {
        tx.execute(
            "INSERT INTO resets (consumer, reason, incarnation, seq) VALUES (?1, ?2, ?3, ?4)",
            params![
                self.consumer,
                reset.reason.as_str(),
                reset.from.incarnation,
                reset.from.seq
            ],
        )?;
        Ok(())
    }
}

/// What the external target does with one perform.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Answer {
    /// Writes the effect and answers `Landed`.
    Land,
    /// Writes the effect, then the process dies before it settles.
    LandThenDie,
    /// The process dies before the perform reaches the target.
    DieBefore,
    /// Writes the effect and answers `Unknown`.
    LandUnknown,
    /// Writes nothing and answers `Unknown`.
    LoseUnknown,
}

#[derive(Serialize, Deserialize)]
struct Mail {
    key: String,
    seq: i64,
}

/// The external target: it dedupes on the key and counts every perform
/// attempt that reaches it, per key.
struct Target {
    path: PathBuf,
    /// The answer for each perform this process makes, in order; `Land`
    /// once the script runs out.
    script: Vec<Answer>,
    performs: usize,
}

fn target(path: &Path) -> Connection {
    let conn = Connection::open(path).unwrap();
    conn.busy_timeout(Duration::from_secs(10)).unwrap();
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS attempts (key TEXT PRIMARY KEY, n INTEGER NOT NULL);
         CREATE TABLE IF NOT EXISTS effects (key TEXT PRIMARY KEY, n INTEGER NOT NULL);",
    )
    .unwrap();
    conn
}

pub(super) fn attempts(path: &Path, key: &str) -> i64 {
    target(path)
        .query_row("SELECT n FROM attempts WHERE key = ?1", [key], |row| {
            row.get(0)
        })
        .optional()
        .unwrap()
        .unwrap_or(0)
}

pub(super) fn effects(path: &Path, key: &str) -> i64 {
    target(path)
        .query_row("SELECT n FROM effects WHERE key = ?1", [key], |row| {
            row.get(0)
        })
        .optional()
        .unwrap()
        .unwrap_or(0)
}

impl Target {
    fn new(path: &Path, script: Vec<Answer>) -> Self {
        Self {
            path: path.to_owned(),
            script,
            performs: 0,
        }
    }

    fn land(&self, key: &str) {
        target(&self.path)
            .execute(
                "INSERT INTO effects (key, n) VALUES (?1, 1) ON CONFLICT (key) DO NOTHING",
                [key],
            )
            .unwrap();
    }
}

impl ExternalHandler for Target {
    type Intent = Mail;

    fn intend(
        &mut self,
        _tx: &Transaction<'_>,
        row: &LedgerRow,
        at: &Cursor,
    ) -> Result<Intend<Mail>, HandlerError> {
        let key = format!("{}:{}", at.incarnation, at.seq);
        Ok(Intend::Effect {
            correlation: json!({"seq": row.seq}),
            intent: Mail {
                key: key.clone(),
                seq: row.seq,
            },
            key,
        })
    }

    fn perform(&mut self, intent: &Mail, _deadline: Instant) -> Evidence {
        let answer = self
            .script
            .get(self.performs)
            .copied()
            .unwrap_or(Answer::Land);
        self.performs += 1;
        if answer == Answer::DieBefore {
            sigkill_self();
        }
        target(&self.path)
            .execute(
                "INSERT INTO attempts (key, n) VALUES (?1, 1)
                 ON CONFLICT (key) DO UPDATE SET n = n + 1",
                [&intent.key],
            )
            .unwrap();
        match answer {
            Answer::Land => {
                self.land(&intent.key);
                Evidence::Landed(json!({"seq": intent.seq}))
            }
            Answer::LandThenDie => {
                self.land(&intent.key);
                sigkill_self();
            }
            Answer::LandUnknown => {
                self.land(&intent.key);
                Evidence::Unknown("the target timed out".into())
            }
            Answer::LoseUnknown => Evidence::Unknown("the target timed out".into()),
            Answer::DieBefore => unreachable!(),
        }
    }

    fn evidence(&mut self, intent: &Mail, _deadline: Instant) -> Evidence {
        if effects(&self.path, &intent.key) > 0 {
            Evidence::Landed(json!({"seq": intent.seq}))
        } else {
            Evidence::NotWritten
        }
    }

    fn expired(
        &mut self,
        _tx: &Transaction<'_>,
        _intent: &Mail,
        _reason: &str,
    ) -> Result<(), HandlerError> {
        Ok(())
    }

    fn reset(&mut self, _tx: &Transaction<'_>, _reset: &Reset) -> Result<(), HandlerError> {
        Ok(())
    }
}

/// Runs this binary's [`child`] with `role` over `dir` and waits for it to
/// die. Returns its exit status.
pub(super) fn run_child(role: &str, dir: &Path) -> std::process::ExitStatus {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child", "--nocapture", "--test-threads", "1"])
        .env(CHILD, role)
        .env(CHILD_DIR, dir)
        .spawn()
        .unwrap();
    let until = Instant::now() + DEADLINE;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if Instant::now() >= until {
            let _ = child.kill();
            return child.wait().unwrap();
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

pub(super) fn external(
    dir: &Path,
    source: Arc<LedgerReader>,
    script: Vec<Answer>,
) -> Result<CursoredHandle, SubscribeError> {
    subscribe_external(
        source,
        open(&store_path(dir)),
        spec("injector"),
        Target::new(&dir.join("target.sqlite3"), script),
        None,
    )
}

/// A store with `count` orders (with holes, an interior delete and a
/// compaction) and its hub.
pub(super) fn history(dir: &Path, count: usize) -> (Connection, LedgerHub) {
    let mut conn = open(&store_path(dir));
    let hub = LedgerHub::new();
    let seqs = append(&hub, &mut conn, ORDERS, count);
    let orders = Ledger::new(ORDERS);
    write(&mut conn, |tx| {
        if count > 4 {
            assert!(orders.delete(tx, seqs[2]).unwrap());
            assert!(orders.compact(tx, seqs[4], &json!("compacted")).unwrap());
        }
    });
    (conn, hub)
}

pub(super) fn key(conn: &Connection, seq: i64) -> String {
    format!("{}:{}", incarnation(conn, ORDERS), seq)
}

pub(super) fn external_in_process(
    dir: &Path,
    hub: &LedgerHub,
    script: Vec<Answer>,
) -> CursoredHandle {
    external(dir, reader(ORDERS, &store_path(dir), hub), script).unwrap()
}

pub(super) fn intent_state(conn: &Connection, key: &str) -> Option<IntentState> {
    idempotency::get(conn, "injector", key)
        .unwrap()
        .map(|row| row.state)
}
