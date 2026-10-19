# cardo subscriptions v1

Status: **APPROVED r3.1** by Daedalus (EN-32431, 2026-10-19; record `architecture/contracts/cardo-subscriptions-v1.yaml`, pinned to 4e0fa76). Author clod@cardo:primary. r2 answers Daedalus's REJECT (EN-32401, EN-32402), flaws R1–R6: scan coverage (§2.1 invariant 3), intent ownership through retries (`begin_attempt` and `rearm`, §4 and §5.5), the fence read inside each delete transaction (§3, §6), the fence database (invariant 9, §3), C4 prune eligibility (§4), and dormant blockers in status (§7). F1's class assertion is now on perform attempts. r3.1 qualifies `observed_floor` by its incarnation (R5, EN-32426). r3 closes R5 against batches a driver has already read: ledger-key pruning also requires `seq <= ` the owning consumer's committed cursor, read in the prune's own transaction (§4, §5.2), and F1 gains a race leg. Task T-11411, campaign `cardo/pre-hrc` (P-00863). This is spec 1 of `docs/explorations/pre-hrc-cardo-gaps.md` (r6, §9): items S1–S4, S6, S9, C3, C4, C7, with guards F0, F1, F3 and F4.

It builds on:
- the S0 finding, `docs/explorations/g1-durable-consumer-subscriptions.md` r2 (the model);
- the P2 finding, `docs/explorations/q3-delivery-semantics.md` (the delivery constraints, §4);
- the P1 finding, `docs/explorations/restart-contract.md` (its spec-1 restart requirements C1–C7);
- C1's migrations runner in `crates/cardo-store` (T-11422, f9666c6).

The LedgerSource and S3 semantics were agreed with mable@hrc-runtime (EN-32346, EN-32353, EN-32356). HRC's side is `hrc-runtime/docs/proposals/hrc-rust-migration.md` r2.1.

## 0. Why and scope

HRC becomes a Rust binary that embeds cardo (Q1, T-11381). Its projector, presentation and ledger followers must each see every event in its own ledger, across lags, reloads and restarts. Today cardo has only the lossy class (S0 §1), so each consumer keeps its own cursor and pull loop. The mail-injector incidents (T-09875, T-08394, T-08401, T-10233) are what that has cost.

In scope:
- the `LedgerSource` interface and its conformance kit (S1);
- a reference ledger with a post-commit hub (S2);
- cursored subscriptions in two effect modes (S3);
- the live class, named (S4);
- a subscription registry and `subscriptions.status` in discovery (S6);
- the store primitives these need: consumer cursors with a retention fence (C3), idempotency keys (C4) and retention helpers (C7).

Out of scope:
- ingest on S3 and projections: spec 2 (S5, B1–B7);
- wire replay past the ring for durable sources (S7, T-11420);
- the work queue that stalling effects use (C6);
- D-journal;
- provider subscriptions (G3; this spec only constrains their shape, §8);
- making the live class durable.

## 1. Placement

| Crate | Gets |
|---|---|
| `cardo-store` (exists with C1) | `ledger` (S1 trait and conformance kit, S2 reference ledger and hub), `cursors` (C3), `idempotency` (C4), `retention` (C7), `subscribe` (the S3 driver and its registry, S6's data half), and `schema()`, cardo-store's own `Migrations` component |
| `cardo-runtime` | S4: names and doc comments only. S6: the registry projected into discovery, and the `subscriptions.status` built-in |
| `cardo-runtime-tokio` (A1) | an awaitable stop and status on the S3 handle; nothing else |

`cardo-store` has no dependency on the kernel. A product can use C3, C4, S2 and S3 without running a kernel. The kernel links in only for S6's wire surface. Every primitive works on a `rusqlite::Connection` or `Transaction` that the product supplies, and the crate never opens a database (C1's rule).

**Schema.** `cardo_store::schema()` returns a C1 `Migrations` set (component `cardo-store`) that creates the tables of §3–§5. A product runs it with its own runner, in its own file, beside its own component. HRC's hold-back rule applies unchanged: while an older binary still shares the file, the product holds the set back, and C3, C4 and S2 calls refuse `schema_behind` until it is applied.

## 2. S1: `LedgerSource`

```rust
pub struct Cursor { pub incarnation: String, pub seq: i64 }

pub struct LedgerRow {
    pub seq: i64,
    pub kind: String,
    pub identity: serde_json::Map<String, Value>, // never changes
    pub payload: Value,                           // may be compacted
}

pub struct ReadBatch {
    pub incarnation: String,
    pub floor: i64,
    pub rows: Vec<LedgerRow>,      // seq-ascending, every seq > after
    pub scanned_through: i64,      // see invariant 3
}

pub trait LedgerSource: Send + Sync {
    fn source(&self) -> &str;
    fn incarnation(&self) -> Result<String, SourceError>;
    fn head(&self) -> Result<i64, SourceError>;
    fn floor(&self) -> Result<i64, SourceError>;
    fn read_after(&self, after: i64, filter: &Value, limit: usize) -> Result<ReadBatch, SourceError>;
    fn wake(&self) -> Wake; // a coalescing hint; §2.2
    fn fence_database(&self) -> Option<PathBuf>; // invariant 9
}
```

### 2.1 Invariants

S0 §3.1, made exact:
1. **Seq.** It strictly increases in commit order and is never reused. It is not dense, and a gap between two rows is never a loss signal.
2. **One snapshot.** `read_after` answers from one consistent snapshot. `incarnation`, `floor`, `rows` and `scanned_through` all describe that snapshot.
3. **Coverage and no backfill.** Every existing row that matches the filter and has `after < seq <= scanned_through` is in `rows`: the batch covers its whole scanned range, so when `limit` truncates the batch, `scanned_through` is the last returned row's seq. No row with a seq at or below `scanned_through` can become visible after the read. `scanned_through` is at least the last row's seq and at most the head of the snapshot. The subscription may move its cursor to `scanned_through` even when the rows between were holes or were filtered out, which is how a sparse filter makes progress without re-reading. A SQLite `AUTOINCREMENT` table satisfies this whenever it is read in one read transaction, because SQLite allocates and commits seqs under one writer. A source that can't guarantee it sets `scanned_through` to the last returned row's seq.
4. **Floor.** It is exclusive: rows at or below `floor` may be gone. A cursor with `floor <= seq <= head` and a matching incarnation is resumable. This is HRC's `retentionFloorSeq` (`external-registration-attach.ts:256`). The floor never moves backwards within an incarnation. A source that has must-see consumers moves its floor in the same write transaction as the delete that justifies it (§6).
5. **Head.** It is the highest seq ever allocated, and it never moves backwards, even when the newest rows are deleted. HRC reads it from `sqlite_sequence`. It corresponds to `currentSeq`.
6. **Payload.** It may be compacted in place. `seq`, `kind` and `identity` never change.
7. **Incarnation.** It changes only when the ledger is replaced.
9. **Fence database.** `fence_database() -> Option<PathBuf>` names the database file whose C3 rows the source's delete paths honour (§3, §6). `None` means the source has no delete authority that honours a fence, as with a read-only reader of another product's store, so it admits no must-see consumers.
8. **Filter.** It is source-defined JSON, opaque to cardo. cardo stores it with the cursor (§3) and compares it only for equality, as ingest does (`cardo-ingest-v1.md:98`). Filtering happens at the source, so HRC can use its indexed columns.

### 2.2 Wake

`Wake` wraps a `crossbeam_channel::Receiver<i64>` of capacity 1. The value is "rows through this seq are committed". It is a hint only: a missed, coalesced or duplicated wake costs latency and never an event, because every row is read through `read_after`. A source that has no push uses `Wake::never()`, and the subscription's poll interval (§5.4) carries it.

### 2.3 Conformance kit

`cardo_store::ledger::conformance::run(make)` is a test kit that any implementation runs against itself. `make` builds a fresh source plus a mutator that appends, deletes, compacts and prunes. The kit asserts invariants 1–7 over a scripted history that includes interior holes, deletes at the head, compaction and a replaced incarnation. S2 runs it in cardo, and HRC's Rust ledger runs it once it exists.

### 2.4 S2: the reference ledger

```sql
CREATE TABLE cardo_ledger_rows (
  seq      INTEGER PRIMARY KEY AUTOINCREMENT,
  ledger   TEXT NOT NULL,
  kind     TEXT NOT NULL,
  identity TEXT NOT NULL,   -- JSON object
  payload  TEXT NOT NULL    -- JSON
);
CREATE INDEX cardo_ledger_rows_by_ledger ON cardo_ledger_rows (ledger, seq);
CREATE TABLE cardo_ledgers (
  ledger      TEXT PRIMARY KEY,
  incarnation TEXT NOT NULL,   -- uuid minted when the ledger is first opened
  floor       INTEGER NOT NULL DEFAULT 0
);
```

One `AUTOINCREMENT` sequence is shared by every ledger in the database. A ledger's seqs therefore have holes whenever another ledger appended in between, so tests get holes for free, and a dense seq can't leak into any consumer as an assumption. `head` is the database's `sqlite_sequence` value for `cardo_ledger_rows`. It is a valid head for every ledger: it never moves backwards and is at least every ledger's highest seq.

`Ledger::new(name)` is a handle with no connection. Its calls:
- `append(tx, kind, identity, payload) -> seq`: inside the caller's transaction, so a product appends in the same transaction as its own state change.
- `delete(tx, seq)`: an interior delete. In the same write transaction, it reads `min_consumer_cursor` and refuses `fenced` when the seq is above it.
- `compact(tx, seq, payload)`.
- `prune_through(conn, seq, chunk, max_hold)`: deletes in chunks. Each chunk is one `BEGIN IMMEDIATE` transaction that computes `fenced_bound` inside itself, deletes at most `chunk` rows at or below it, and moves `floor` to the highest seq it deleted (§6).
- `replace(tx)`: mints a new incarnation and deletes every row. It exists for tests and restores.
- `source(conn_factory) -> impl LedgerSource`: reads on its own read connection, one read transaction per `read_after`. The filter is `{"kinds": [..]}` or `{}`. Its `fence_database` is the ledger's own file.

**Hub.** `LedgerHub` announces committed rows. The product commits through `hub.transact(&mut conn, |tx| …)`. `append` records the seqs it allocated with the hub, and after `COMMIT` returns, the hub confirms those seqs exist (a rolled-back append left none) and sends the highest one to each wake. HRC's hub does the same (`lifecycle-append-hub.ts:1-17`). An append made outside `hub.transact` is never announced, and the poll interval covers it. The hub never announces before commit, and its announcements never decrease (F4).

## 3. C3: consumer cursors and the retention fence

```sql
CREATE TABLE cardo_consumer_cursors (
  consumer    TEXT NOT NULL,
  source      TEXT NOT NULL,
  incarnation TEXT NOT NULL,
  seq         INTEGER NOT NULL,
  filter      TEXT NOT NULL,           -- JSON, compared for equality
  must_see    INTEGER NOT NULL,        -- 0 | 1
  start       TEXT NOT NULL,           -- 'earliest' | 'head'
  on_reset    TEXT NOT NULL,           -- 'from_floor' | 'from_head' | 'fail'
  updated_at  TEXT NOT NULL,
  PRIMARY KEY (consumer, source)
);
```

There is one cursor per `(consumer, source)` (S0 §11: per consumer, not per filter). A consumer that needs two filters uses two consumer names.

API in `cardo_store::cursors`, every call on the product's connection or transaction:
- `load(conn, consumer, source) -> Option<StoredCursor>`.
- `register(tx, Registration) -> StoredCursor`: writes the row, or updates `must_see`, `start` and `on_reset` on an existing row. It never moves `seq`. A changed `filter` is not applied here; S3 treats it as a reset (§5.2).
- `advance(tx, consumer, source, Cursor)`: refuses `cursor_backwards` when the seq would drop within one incarnation. Only `reset` may move a cursor backwards or across incarnations.
- `reset(tx, consumer, source, Cursor, filter)`.
- `forget(tx, consumer, source)`: removes the row, and with it the consumer's hold on the fence.
- `list(conn, source) -> Vec<StoredCursor>`.
- `min_consumer_cursor(conn, source, incarnation) -> Option<i64>`: the lowest `seq` among rows with `must_see = 1` for that source at that incarnation. `None` means no fence.

**The fence is durable.** A must-see consumer that isn't running still holds the fence, because the fence is its C3 row and not its live registration. `register` runs in a `BEGIN IMMEDIATE` transaction. A consumer registered with `start: earliest` reads `floor` and writes its row at that floor in that one transaction. Every fence-protected delete also reads the fence inside its own write transaction (§6). SQLite runs one writer at a time, so a registration and a delete are ordered: either the delete sees the new row and stops below it, or the registration sees the floor the delete moved and starts there. Neither can work from a stale value. Rows at another incarnation never hold the fence, because the ledger they referred to is gone.

**The fence lives where the deletes are.** A must-see consumer's C3 row must be in the source's `fence_database` (invariant 9), so that the delete transaction can read it. `subscribe_*` with `must_see: true` refuses `must_see_cross_database` when the store connection's main file is not the source's `fence_database`, or when that is `None`. A consumer whose effects live in another file can still be cursored. It just isn't must-see, and it accepts `below_floor` resets. HRC's stage-1 shadow projector is that case. HRC's Rust ledger in stage 2 keeps its must-see consumers' C3 rows in `state.sqlite`.

## 4. C4: idempotency keys and intents

```sql
CREATE TABLE cardo_idempotency (
  scope        TEXT NOT NULL,
  key          TEXT NOT NULL,
  state        TEXT NOT NULL,          -- 'in_flight' | 'done' | 'uncertain' | 'expired'
  correlation  TEXT NOT NULL,          -- JSON object, may grow (P2 §4.4)
  result       TEXT,                   -- JSON, when done
  reason       TEXT,                   -- when uncertain or expired
  created_at   TEXT NOT NULL,
  updated_at   TEXT NOT NULL,
  settle_by    TEXT,                   -- the bounded terminal for uncertain rows
  attempts     INTEGER NOT NULL,       -- performs started under this key
  source       TEXT,                   -- for keys derived from a ledger event
  incarnation  TEXT,
  seq          INTEGER,
  PRIMARY KEY (scope, key)
);
```

API in `cardo_store::idempotency`:
- `claim(tx, scope, key, correlation) -> Claim`. `Claim` is one of:
  - `Fresh`: a row was written `in_flight` with `attempts = 0`;
  - `InFlight(row)`;
  - `Done(result)`;
  - `Uncertain(row)`;
  - `Expired(row)`.
- `correlate(tx, scope, key, patch)`: merges correlation ids as soon as they are known.
- `complete(tx, scope, key, result)`.
- `uncertain(tx, scope, key, reason, settle_by)`.
- `begin_attempt(tx, scope, key)`: increments `attempts`. It is committed before every `perform`, so a perform never starts without a durable record that it may have happened.
- `rearm(tx, scope, key)`: on positive not-written evidence, sets an `uncertain` row back to `in_flight` (an `in_flight` row stays as it is). The row is never removed, so it keeps owning the event: whoever finds it `in_flight` checks evidence before any further perform.
- `expire(tx, scope, key, reason)`: the terminal for an uncertain row whose `settle_by` has passed.
- `open(conn, scope, state) -> Vec<Row>`.
- `prune(conn, scope, horizon, chunk) -> usize`, which runs through C7. It removes only terminal rows (`done`, `expired`), and only those that no supported replay can claim again:
  - **For a key derived from a ledger event** (`source`, `incarnation` and `seq` set; the scope is the consumer, §5.5), use `prune_ledger_keys(tx, consumer, source, observed_floor: Cursor, chunk)`, where `observed_floor` is `{incarnation, seq}`, the source's floor together with the incarnation it was read at. In its own write transaction it reads the consumer's committed C3 cursor, and it removes a terminal row only when one of two things holds:
    - the row's incarnation differs from the cursor's incarnation (the consumer has committed a reset onto a newer ledger);
    - the row's incarnation, the cursor's incarnation and `observed_floor.incarnation` are all the same, and `seq <= cursor.seq` and `seq <= observed_floor.seq`. A floor observed at another incarnation authorizes nothing, because floors are monotonic only within one incarnation and a replaced ledger may reuse seqs.
  - **For any other key** (D1's wire ops), the row must be older than the scope's declared `horizon`, which is the replay lifetime the scope promises.

  Why no replay can reclaim a pruned ledger key:
  - A driver processes only rows from a read taken after its last committed cursor change, and a reset discards every buffered row (§5.2). So every row a driver holds, or will claim, has a seq above its committed cursor, or comes from a read taken after that cursor moved back.
  - A row above the committed cursor is never prunable. A cursor can move back only through a reset, and every read after a reset sees a floor at least `observed_floor`, because the floor never moves backwards and `observed_floor` was already committed. Rows at or below that floor answer `below_floor` and are never delivered again.
  - Old-incarnation rows held by a driver mean its committed cursor is still on that incarnation, so their keys aren't eligible.
  - A stale `observed_floor` from the same incarnation only prunes less. One from another incarnation fails the incarnation match and prunes nothing under (b).

  Open rows (`in_flight`, `uncertain`) are never pruned. They leave only through `complete` or `expire`.

**The key is the identity** (Lance's ruling in T-07407, which made the idempotency key the only dispatch identity in HRC). A reused key replays the stored result and never performs again. Nothing compares request contents: there is no request hash and no mismatch refusal. The key is derived from the source event (`hrcSeq`, envelope id), so it is stable across replays and restarts (P2 §4.5). A key derived from a seq includes the ledger's incarnation, because a replaced ledger may reuse seqs.

## 5. S3: cursored subscriptions

### 5.1 Declaration

```rust
pub struct Cursored {
    pub consumer: String,
    pub filter: Value,
    pub must_see: bool,
    pub start: Start,            // Earliest | Head
    pub on_reset: OnReset,       // FromFloor | FromHead | Fail
    pub batch: usize,            // default 200
    pub poll: Duration,          // safety net when no wake arrives; default 1 s
    pub effect_timeout: Duration,   // external mode: bound on perform/evidence; default 30 s
    pub reconcile_every: Duration,  // external mode: reconciler interval; default 60 s
    pub uncertain_ttl: Duration,    // external mode: settle_by horizon; default 24 h
}

pub fn subscribe_db<S: LedgerSource + 'static, H: DbHandler + 'static>(
    source: Arc<S>, store: rusqlite::Connection, spec: Cursored, handler: H,
    registry: Option<SubscriptionRegistry>,
) -> Result<CursoredHandle, SubscribeError>;

pub fn subscribe_external<S: LedgerSource + 'static, H: ExternalHandler + 'static>(
    source: Arc<S>, store: rusqlite::Connection, spec: Cursored, handler: H,
    registry: Option<SubscriptionRegistry>,
) -> Result<CursoredHandle, SubscribeError>;
```

`store` is a write connection on the product's database, the one that holds `cardo_consumer_cursors` and the handler's effect tables. The driver owns it on its own thread. A source in another file (the shadow projector reading `state.sqlite`) is fine for a consumer that isn't must-see, because only the cursor and the effect must share a database. A must-see consumer's store must be the source's `fence_database` (§3).

`CursoredHandle` has two methods:
- `status() -> SubscriptionStatus`, the §7 fields;
- `stop()`, which finishes or rolls back the current batch, then joins.

Dropping the handle stops the driver.

**Restart** (`docs/explorations/restart-contract.md` C1–C7). A subscription is runtime state, so the product registers it again at every start. It resumes from its C3 cursor, whose incarnation is the ledger's, never from anything a kernel process mints. A kernel or product restart therefore never resets it on its own. The driver starts by pulling, because the in-memory hub starts empty. It runs on its own thread, so neither the start nor the catch-up gates the product's socket bind or its ready line.

The two constructors are the two effect modes (§5.3, §5.5). Both are `subscribe_cursored` in the plan's terms.

**One cursor rule, two schedulers.** The cursor logic is a pure function, `cardo_store::subscribe::next_step`:

```rust
pub fn next_step(source: &dyn LedgerSource, cursor: Option<&StoredCursor>, spec: &StepSpec /* filter, start, on_reset, limit */)
    -> Result<Step, SourceError>;
pub enum Step {
    Rows { rows: Vec<LedgerRow>, through: Cursor },   // through = scanned_through when every row is handled
    Idle { through: Cursor },                         // nothing new; through may still advance (invariant 3)
    Reset { reason: ResetReason, from: Cursor },
    Fail { reason: ResetReason },                     // on_reset: Fail
}
```

It covers the §5.2 start and reset checks and invariant 3's advance. S3's driver calls it with the C3 cursor. Spec 2's ledger-backed ingest calls it with the cursor kept in the document's ingest cursor node, under the existing ingest scheduler. So the never-skip and reset semantics have one implementation, and F0 and F3 grade `next_step` directly as well as through the driver.

### 5.2 Start and reset

On start, inside one `BEGIN IMMEDIATE` transaction:
1. `register` the consumer.
2. Load its cursor. If it has none, set it from `start`: `Earliest` gives `floor()`, and `Head` gives `head()`, at the current incarnation.
3. Check whether the cursor needs a reset. That happens when:
   - its incarnation differs from the source's (`incarnation_changed`);
   - its seq is below the floor (`below_floor`);
   - its seq is above the head (`ahead_of_head`);
   - its stored filter differs from `spec.filter` (`filter_changed`).
4. When a reset is needed, apply `on_reset`:
   - `Fail`: roll back, and set status `failed {reason}`. The driver stays stopped until the product changes something and restarts it.
   - `FromFloor` or `FromHead`: call the handler's reset hook with `Reset {reason, from}` in the transaction, write the new cursor and filter with `cursors::reset`, and commit.

The same check runs on every `ReadBatch`, using its `incarnation` and `floor`. A ledger replaced or pruned past the cursor while the driver runs therefore resets at the next read. A reset discards every row the driver has read but not committed, and the driver claims and handles only rows from a read taken after its last committed cursor change. C4's prune rule depends on this (§4).

A reset is never silent:
- the handler is told;
- `status.resets` counts it, and records the last reason;
- `Fail` stops the driver where an operator can see it.

### 5.3 DB-only mode

```rust
pub trait DbHandler: Send {
    fn handle(&mut self, tx: &Transaction, rows: &[LedgerRow], incarnation: &str) -> Result<Vec<Outcome>, HandlerError>; // incarnation: wire v2 §12 D2.5
    fn reset(&mut self, tx: &Transaction, reset: &Reset) -> Result<(), HandlerError>;
}
pub enum Outcome { Advance, Skip, Uncertain { reason: String } }
```

One batch runs as follows:
1. The driver reads `read_after(cursor.seq, filter, batch)`.
2. It opens `BEGIN IMMEDIATE` and calls `handle`. The handler returns one outcome per row, for a prefix of the rows, in order. A shorter vector is an early return.
3. The driver advances the cursor to the last handled row, or to `scanned_through` when every row was handled, and commits.

Effect and cursor commit together, so a crash before commit redelivers the whole batch, and a crash after it redelivers nothing.

An empty read whose `scanned_through` is past the cursor still advances the cursor. These cursor-only commits are coalesced to at most one per poll interval, so an idle filter doesn't write on every wake.

`Uncertain` is allowed in DB-only mode, for a handler that wrote down an ambiguity it found in the source. Its count is reported, and nothing else happens.

### 5.4 Waiting, lag and backpressure

When a read comes back empty, the driver waits on the source's `wake` or `poll`, whichever comes first. **There is no lag state.** A burst only means the following reads return full batches, so a slow handler slows only itself. This is the pull fallback F0 grades: the driver never takes events from the wake, only from `read_after`.

A handler error rolls the transaction back. The batch is retried with backoff (1 s doubling to 60 s, as ingest does, `cardo-ingest-v1.md:108`), and a wake resets the backoff. `status.last_error` and `status.retries` report it.

**Poison rows.** A row whose handler always fails blocks the consumer. That is correct ordering for a must-see consumer, and it shows in status. The way out is `CursoredHandle::skip_through(seq, reason)`, which commits the cursor past the row and records each skipped row as `Uncertain {reason}`. It is a Rust call the product exposes or not, and cardo adds no wire op for it.

### 5.5 External mode

For a target that answers promptly and dedupes on a key (P2 §4.7). A target that can stall (pane presentation) does not use this mode; it uses DB-only plus a C6 worker (S0 §4).

```rust
pub trait ExternalHandler: Send {
    type Intent: Serialize + DeserializeOwned;
    /// In the transaction: Skip, or an intent with a key derived from the row (P2 §4.5).
    /// `at` is {incarnation, seq} of the batch the row was read in, so the key can include the incarnation (§4).
    fn intend(&mut self, tx: &Transaction, row: &LedgerRow, at: &Cursor) -> Result<Intend<Self::Intent>, HandlerError>;
    /// Outside any transaction, bounded by `deadline`.
    fn perform(&mut self, intent: &Self::Intent, deadline: Instant) -> Evidence;
    /// For an intent found in flight on replay, or by the reconciler.
    fn evidence(&mut self, intent: &Self::Intent, deadline: Instant) -> Evidence;
    /// An uncertain intent reached its terminal; tell the sender (P2 §4.3).
    fn expired(&mut self, tx: &Transaction, intent: &Self::Intent, reason: &str) -> Result<(), HandlerError>;
    fn reset(&mut self, tx: &Transaction, reset: &Reset) -> Result<(), HandlerError>;
}
pub enum Intend<I> { Skip, Effect { key: String, correlation: Value, intent: I } }
pub enum Evidence { Landed(Value), NotWritten, Unknown(String) }
```

The C4 scope is the consumer name, and each intent is stored in its row's `correlation` under `intent`.

**Phase 1** (one transaction): for each row in the batch, the driver calls `intend`, then `claim`:

| Claim | The row becomes |
|---|---|
| `Fresh` | to perform |
| `InFlight` | to check, through `evidence` |
| `Done` or `Expired` | advance |
| `Uncertain` | advance (the reconciler owns it) |

`Skip` from `intend` becomes skip. Phase 1 commits the claims and **not** the cursor.

Every `perform`, in phase 2 or in the reconciler, is preceded by a committed `begin_attempt` on its key. The order is always: the intent exists, then the attempt is recorded, then the effect, then the settlement.

**Phase 2** (per row, in order): the driver calls `perform` or `evidence` under `effect_timeout`, then commits that row's settlement and the cursor at that row in one transaction:

| Evidence | Settlement | Outcome |
|---|---|---|
| `Landed` | `complete` | advance |
| `NotWritten` after `perform` | none (the row stays `in_flight`) | a handler error; the row is retried with backoff, and the retry starts with `evidence` |
| `NotWritten` after `evidence` | none (the row stays `in_flight`) | `begin_attempt`, then `perform`, in this pass |
| `Unknown` | `uncertain(reason, settle_by = now + uncertain_ttl)` | uncertain (advance) |

The effect never comes before its intent, and the cursor never comes before the effect's settlement (P2 §4.1). The cursor stays at or below an `in_flight` row's event until that row settles, so a crash anywhere leaves either an `in_flight` row that replay finds and checks for evidence, or a settlement that advances.

**Reconciler.** With external mode, the driver also runs a reconcile pass every `reconcile_every`, between batches. It covers the rows behind the cursor: `uncertain` rows, and `in_flight` rows a crashed reconcile pass left behind. Each row goes through `evidence` first:
- `Landed`: `complete`.
- `NotWritten`: `rearm` (an `uncertain` row becomes `in_flight`) and `begin_attempt` in one transaction, then `perform`, then settle as in phase 2, with `Unknown` settling `uncertain` again. It is out of order and counted as `redone` in status. A crash at any point leaves the row `in_flight` and behind the cursor, which is exactly what the next pass picks up.
- `Unknown` before `settle_by`: unchanged.
- `Unknown` after `settle_by`: `expire`, and the handler's `expired` hook in the same transaction.

The reconciler never redoes an effect on a timer alone (P2 §4.2, T-08401). Every uncertain intent ends, either landed or expired, and the sender is told when it expires (P2 §4.3, T-08394). Defaults: `uncertain_ttl` is 24 h, matching wrkq's implicit expiry (T-09261).

## 6. C7: retention

In `cardo_store::retention`:
- `fenced_bound(tx, source, incarnation, wanted) -> i64`: `min(wanted, min_consumer_cursor)`. It takes the delete's own write transaction, so the bound is read in the same transaction that deletes below it. A bound computed in one transaction and used in another is a fence violation. HRC's delete paths call it the same way (hrc-rust-migration.md §5.3).
- `delete_chunked(conn, chunk, max_hold, |tx, chunk| -> usize) -> usize`: repeated `BEGIN IMMEDIATE` transactions, each running the product's closure. For a ledger, the closure calls `fenced_bound`, deletes at most `chunk` rows at or below it, and moves the floor, all inside its transaction. Each holds the write lock for at most about `max_hold`, and the chunk shrinks when a transaction runs over it. `sql` comes from the product. cardo supplies only the loop.
- `vacuum_drain(conn, pages_per_step, max_steps)`: repeated `PRAGMA incremental_vacuum(n)`. It does nothing unless `auto_vacuum = INCREMENTAL`.

S2's prune (§2.4) uses all three and moves its floor in the same transaction as each chunk, so `floor()` is accurate after every chunk, not only at the end.

## 7. S4 and S6: classes, registry, status

**S4.** `KernelClient::subscribe` and `resume`, and the wire's `events.subscribe`, are the **live** class. Their behaviour doesn't change. `cardo_store::SubscriptionClass { Live, Cursored }` is the shared name, and doc comments on `subscribe`, `resume` and `Subscription` state the class and its loss rule (`lib.rs:507-518`). Discovery's ring entry gains `"class": "live"`.

**S6.** `SubscriptionRegistry` (in `cardo-store`, `Clone`, shared) holds one entry per running cursored subscription, and `subscribe_cursored` adds the entry when it is given a registry. `CoreAdapter::subscriptions(registry)` makes the runtime:
- add `subscriptions` to discovery: per entry, `{consumer, class, source, filter, must_see, mode}`, plus one summary entry `{class: "live", count}` for the kernel's own live subscribers;
- answer the read-only built-in `subscriptions.status {consumer?}`.

`subscriptions.status` answers, per cursored entry:
- `cursor {incarnation, seq}`, `head`, `floor`, and `behind` (`head - seq`, a seq distance rather than a row count);
- `state` (`catching_up`, `running`, `waiting`, `backoff`, `failed`, `stopped`) and `last_batch_at`. `catching_up` holds from start until the cursor reaches the `head()` sampled at start (`catch_up_target`, also reported). That is the catch-up point the restart contract uses (`restart-contract.md` C5);
- `last_error {code, message, at}`, `retries`, `resets {count, last_reason}`;
- `uncertain {open, expired, redone}`;
- `holds_fence`, true when this consumer's seq is the source's `min_consumer_cursor`.

This answers "who listens to X, and how far behind is it?" over the wire, without reading code.

Discovery and the new built-in are an additive wire v2 amendment: one optional discovery key and one read op, with no change to existing shapes. They are recorded here, and P4 (T-11406) notes them in the ecosystem contract.

**Dormant consumers and the fence.** A must-see consumer that isn't running still holds the fence (§3), so status must show it. The product hands the registry a read connection on each fence database: `registry.watch_cursors(source, conn_factory)`. Off the owner thread, the registry reads `cursors::list` and `min_consumer_cursor` for that source every `poll`, and caches the result. `subscriptions.status` then reports:
- every C3 row of a watched source that has no running driver, as an entry with `state: dormant`, its cursor, `must_see` and `updated_at`;
- per watched source, `fence {incarnation, seq, holder, holder_state, as_of}`: the oldest must-see cursor, the consumer that holds it, whether that consumer is running or dormant, and when the cache was read.

So the oldest blocker is visible over the wire whether or not it is running. The owner thread never reads a product database.

As built (T-11415): the wire shape of discovery's `subscriptions` and of `subscriptions.status` is recorded in `cardo-wire-v2.md` §11.

## 8. S9: the shape providers will get

When G3 resumes, a provider subscription is §5's contract unchanged:
- ordered;
- at-least-once;
- advance, skip or uncertain;
- the effect and the cursor in one transaction;
- the external mode's claim, perform and settle phases;
- resuming from the cursor on reload.

Nothing in §5 needs a Rust borrow held across an await or a callback that re-enters the driver. Each hook is one synchronous call with an owned or borrowed transaction for its duration, and a JS or process provider can implement that through a host call per hook.

## 9. Refusals and errors

| Code | Where |
|---|---|
| `schema_behind` | C3, C4 or S2 call before `schema()` is applied |
| `cursor_backwards` | `cursors::advance` |
| `fenced` | S2 `delete` above the fence |
| `must_see_cross_database` | a must-see subscription whose store isn't the source's fence database (§3) |
| `reset_required` | the driver's `failed` state under `on_reset: Fail`, with its reason |
| `source_unavailable` | a `LedgerSource` error; retried with backoff like a handler error |

## 10. Guards

Each guard is red-proven on its own class assertion, not on setup. Break modes sit behind the `cardo-store` feature `redproof` and never ship enabled.

| Guard | Claim | Grade | Break mode |
|---|---|---|---|
| **F4** | The hub never announces an uncommitted row, and never announces out of order. | A property test with random batches of appends: committed, rolled back, and inside `hub.transact` with a panic between commit and announce. Every announced seq exists and is committed when announced, and announcements are monotonic. | `announce_on_append`: announce from `append`, before commit |
| **S1 kit** | Invariants 1–7. | `conformance::run` over S2 | `dense_scan`: S2's `scanned_through` reports `after + rows.len()` |
| **F0** | A cursored consumer never skips. | Over S2 with a second ledger interleaved (holes), interior deletes and compaction, a DB-only consumer records every seq it handles. Across a burst of ten batches against a slow handler, a driver stop and restart, and a child process killed by SIGKILL mid-batch and restarted, the recorded seqs equal every existing row after the start cursor, in order, each exactly once. A prune that runs while a must-see consumer is behind leaves its unconsumed rows in place. A race leg on two connections interleaves `register` (earliest, must-see) with `prune_through` chunks at every ordering, and no row above the registered cursor is ever deleted. A coverage leg reads with `limit` smaller than the matching rows and checks that none is skipped. | `wake_only`: the driver takes rows from wake values and skips the pull after a burst. `overscan`: a truncated batch reports `scanned_through = head`. `stale_bound`: `prune_through` computes the bound once, before its chunks |
| **F1** | A crash between effect and cursor redelivers, and the key stops a repeat. | External mode against a fake target that dedupes on key. The target counts **perform attempts** per key as well as effects, and the class assertion is on attempts, since a deduping target would hide a second perform behind one effect. A child process is SIGKILLed after `perform` returns and before phase 2 commits. After restart, `evidence` finds the key (`Landed`), and the target saw exactly one perform attempt for it. A second run kills after phase 1 and before `perform`: `evidence` answers `NotWritten`, the effect is performed, and it happens exactly once. A third run has the fake target answer `Unknown`: the row settles uncertain, the reconciler later finds it `Landed`, and no second attempt is made. A fourth run kills the reconciler between `rearm` and `perform`: the next pass finds the row `in_flight` behind the cursor, checks evidence, and performs at most once more. A race leg holds a read batch containing an event whose key is terminal, after a `filter_changed` reset to the floor. On another connection it then prunes the source past the event and runs `prune_ledger_keys`. The key survives, and the claim answers `Done` or `Expired`. A replacement leg observes the floor at incarnation A, replaces the ledger with B, commits a B key, and then runs `prune_ledger_keys` with A's floor. The B key survives. | `no_claim`: phase 1 writes no claim, so replay performs again. `clear_on_rearm`: `rearm` deletes the row, so the fourth run's effect is lost. `prune_by_floor_only`: ledger keys are pruned on `observed_floor` alone, so the race leg's claim answers `Fresh`. `unqualified_floor`: the incarnation match is skipped, so the replacement leg's key is pruned |
| **F3** | An incarnation change, or a cursor below the floor, resets under the declared policy and never skips silently. | `replace` under `FromFloor` calls `reset` with `incarnation_changed`. A prune past a non-must-see consumer calls `reset` with `below_floor`. `Fail` stops the driver with `reset_required`. Every case shows in `status.resets`, and none delivers a row from the old position. | `ignore_incarnation`: the driver skips the incarnation check |

## 11. Build split

| Build | Items | Depends on |
|---|---|---|
| **1a** T-11412 | C3, C4, C7 (without S2's prune), `schema()` | C1 (T-11422) landed |
| **1b** T-11413 | S1 trait, Wake and conformance kit; S2 ledger and hub; F4; S2's `prune_through` once 1a lands | 1a's `schema()` and fence (a stub until then) |
| **1c** T-11414 | S3 driver in both modes with the reconciler; S4; F0, F1, F3; A1's async stop and status | 1a, 1b, A1 (T-11407) |
| **1d** T-11415 | S6 registry, discovery key and `subscriptions.status`; a wire test against cardo-proof with a stalled handler | 1c's status struct |

1a and 1b run in parallel. Each build ends with `just check` green and its guards red-proven.

## 12. Deferred

- S5 and the document carrier: spec 2.
- S7, durable wire replay: T-11420.
- C6, the work queue for stalling effects: after HRC, with ACP's injector.
- D-journal.
- Provider subscriptions: G3.
- A wire op for `skip_through`.
- Making the live class durable.
