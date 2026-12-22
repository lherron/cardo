# cardo subscriptions v1

## 0. What this covers

cardo is a kernel and kernel modules (`decisions.md`, first entry). A ledger source is one of its openings, and this spec describes how a consumer reads one without missing an event.

A consumer uses a **cursored** subscription to resume a product's ledger from its committed cursor across reloads and restarts. A consumer that needs retention protection for every matching event registers as `must_see` in the source's fence database (§3). The kernel's own change stream is the **live** class, which is lossy by design (§7). This spec owns:
- the `LedgerSource` interface and its conformance kit (S1);
- the reference ledger with a post-commit hub (S2);
- cursored subscriptions in two effect modes (S3);
- the live class, named (S4);
- the subscription registry behind discovery and `subscriptions.status` (S6);
- the store primitives these need: consumer cursors with a retention fence (C3), idempotency keys (C4) and retention helpers (C7);
- the shape a provider subscription will have (S9, §8).

Ledger-backed ingest and projections are `cardo-projections-v1.md`. Wire replay from a ledger source is `docs/cardo-wire-v3.md` §13. What is not built is listed in §12.

## 1. Placement

| Crate | Holds |
|---|---|
| `cardo-store` | `ledger` (S1 trait and conformance kit, S2 reference ledger and hub), `cursors` (C3), `idempotency` (C4), `retention` (C7), `subscribe` (the S3 driver and its registry, S6's data half), and `schema()`, cardo-store's own `Migrations` component |
| `cardo-runtime` | S4: the class named in doc comments. S6: the registry projected into discovery, and the `subscriptions.status` built-in |
| `cardo-runtime-tokio` | `AsyncCursoredHandle`: an awaitable stop and status on the S3 handle; nothing else |

`cardo-store` has no dependency on the kernel. A product can use C3, C4, S2 and S3 without running a kernel. `cardo-runtime` depends on `cardo-store` for S6's wire surface, for ledger-backed ingest (`cardo-projections-v1.md` §2) and for ledger sources on the wire (`docs/cardo-wire-v3.md` §13). Every primitive here works on a `rusqlite::Connection` or `Transaction` that the product supplies, and none opens a database.

**Schema.** `cardo_store::schema()` returns a `Migrations` set (component `cardo-store`). Its migrations create the tables of §2.4, §3 and §4, after the one for cardo-store's timers. A product runs it with its own runner, in its own file, beside its own component. A product may hold the set back while an older binary still shares the file; until a call's migration is applied, C3, C4 and S2 calls refuse `schema_behind`.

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

1. **Seq.** It strictly increases in commit order and is never reused. It is not dense, and a gap between two rows is never a loss signal.
2. **One snapshot.** `read_after` answers from one consistent snapshot. `incarnation`, `floor`, `rows` and `scanned_through` all describe that snapshot.
3. **Coverage and no backfill.** Every existing row that matches the filter and has `after < seq <= scanned_through` is in `rows`: the batch covers its whole scanned range, so when `limit` truncates the batch, `scanned_through` is the last returned row's seq. No row with a seq at or below `scanned_through` can become visible after the read. `scanned_through` is at least the last row's seq and at most the head of the snapshot. The subscription may move its cursor to `scanned_through` even when the rows between were holes or were filtered out, which is how a sparse filter makes progress without re-reading. A SQLite `AUTOINCREMENT` table satisfies this whenever it is read in one read transaction, because SQLite allocates and commits seqs under one writer. A source that can't guarantee it sets `scanned_through` to the last returned row's seq.
4. **Floor.** It is exclusive: rows at or below `floor` may be gone. A cursor with `floor <= seq <= head` and a matching incarnation is resumable. The floor never moves backwards within an incarnation. A source that has must-see consumers moves its floor in the same write transaction as the delete that justifies it (§6).
5. **Head.** It is the highest seq ever allocated, and it never moves backwards, even when the newest rows are deleted.
6. **Payload.** It may be compacted in place. `seq`, `kind` and `identity` never change.
7. **Incarnation.** It changes only when the ledger is replaced. A replacement mints a value the ledger never had before; with a reused one, a stale cursor would look valid.
8. **Filter.** It is source-defined JSON, opaque to cardo. cardo stores it with the cursor (§3) and compares it only for equality. Filtering happens at the source, so a source can use its indexed columns.
9. **Fence database.** `fence_database() -> Option<PathBuf>` names the database file whose C3 rows the source's delete paths honour (§3, §6). `None` means the source has no delete authority that honours a fence, as with a read-only reader of another product's store, so it admits no must-see consumers.

### 2.2 Wake

`Wake` wraps a `crossbeam_channel::Receiver<i64>` of capacity 1. The value is "rows through this seq are committed". It is a hint only: a missed, coalesced or duplicated wake costs latency and never an event, because every row is read through `read_after`. A source that has no push uses `Wake::never()`, and the subscription's poll interval (§5.4) carries it.

### 2.3 Conformance kit

`cardo_store::ledger::conformance::run(make)` is a test kit that any implementation runs against itself. `make` builds a fresh source plus a `Mutator` that appends, deletes, compacts, prunes and replaces. The kit asserts invariants 1–7 over a scripted history that includes interior holes, deletes at the head, compaction and a replaced incarnation. S2 runs it in cardo.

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
- `open(conn) -> incarnation`: mints the ledger's incarnation the first time, and returns it. Every write below opens the ledger too. A reader of a ledger that was never opened answers `source_unavailable`.
- `append(tx, kind, identity, payload) -> seq`: inside the caller's transaction, so a product appends in the same transaction as its own state change.
- `delete(tx, seq) -> bool`: an interior delete. In the same write transaction, it reads the fence through `fenced_bound` (§6) and refuses `fenced` when the seq is above it.
- `compact(tx, seq, payload) -> bool`.
- `prune_through(conn, seq, chunk, max_hold) -> usize`: deletes in chunks through `delete_chunked` (§6). Each chunk is one `BEGIN IMMEDIATE` transaction that reads the incarnation and `fenced_bound` inside itself, deletes at most `chunk` rows at or below the bound, and moves `floor` to the highest seq it deleted, so `floor()` is accurate after every chunk.
- `replace(tx) -> incarnation`: mints a new incarnation, deletes every row and sets the floor to 0. It exists for tests and restores.
- `position(conn) -> Cursor`: the ledger's `{incarnation, head}`, read on the caller's connection and so inside its transaction. It writes nothing.
- `source(connect) -> Result<LedgerReader>`: the ledger as a `LedgerSource`. It reads on its own connection from `connect`, one read transaction per call, and reopens after a read error. The filter is `{"kinds": [..]}` or `{}`; anything else refuses `invalid_filter`. Its `fence_database` is the connection's file. Its wake is `Wake::never()` unless the reader is built with `.announced_by(&hub)`.

**Hub.** `LedgerHub` announces committed rows. The product commits through `hub.transact(&mut conn, |tx| …)`, which runs one `BEGIN IMMEDIATE` transaction. `append` records the seqs it allocated with the hub, and after `COMMIT` returns, the hub confirms those seqs exist (a rolled-back append left none) and sends each ledger's highest one to that ledger's wakes. An append made outside `hub.transact` is never announced, and the poll interval covers it. The hub never announces before commit, and per ledger its announcements never decrease.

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
CREATE INDEX cardo_consumer_cursors_fence
  ON cardo_consumer_cursors (source, incarnation, must_see, seq);
```

There is one cursor per `(consumer, source)`: per consumer, not per filter. A consumer that needs two filters uses two consumer names.

API in `cardo_store::cursors`, every call on the product's connection or transaction:
- `load(conn, consumer, source) -> Option<StoredCursor>`.
- `register(tx, &Registration, initial) -> StoredCursor`: writes the row, or updates `must_see`, `start` and `on_reset` on an existing row. It never moves an existing cursor. A new row is written at the cursor the `initial(tx, start)` closure returns, which the caller computes inside this transaction: the source's floor for `Earliest`, its head for `Head`, at its current incarnation. `tx` must already hold the write lock, or the call refuses `not_write_transaction`. A changed `filter` is not applied here; S3 treats it as a reset (§5.2).
- `advance(tx, consumer, source, &Cursor)`: refuses `cursor_backwards` when the seq would drop, or the incarnation differs. Only `reset` may move a cursor backwards or across incarnations.
- `reset(tx, consumer, source, &Cursor, filter)`.
- `forget(tx, consumer, source) -> bool`: removes the row, and with it the consumer's hold on the fence.
- `list(conn, source) -> Vec<StoredCursor>`.
- `min_consumer_cursor(conn, source, incarnation) -> Option<i64>`: the lowest `seq` among rows with `must_see = 1` for that source at that incarnation. `None` means no fence.

`advance` and `reset` on a consumer with no row refuse `unknown_cursor`.

**The fence is durable.** A must-see consumer that isn't running still holds the fence, because the fence is its C3 row and not its live registration. `register` runs in a `BEGIN IMMEDIATE` transaction, and a consumer registered with `start: earliest` has its row written at the floor read in that one transaction. Every fence-protected delete also reads the fence inside its own write transaction (§6). SQLite runs one writer at a time, so a registration and a delete are ordered: either the delete sees the new row and stops below it, or the registration sees the floor the delete moved and starts there. Neither can work from a stale value. Rows at another incarnation never hold the fence, because the ledger they referred to is gone.

**The fence lives where the deletes are.** A must-see consumer's C3 row must be in the source's `fence_database` (invariant 9), so that the delete transaction can read it. `subscribe_*` with `must_see: true` refuses `must_see_cross_database` when the store connection's main file is not the source's `fence_database`, or when that is `None`. A consumer whose effects live in another file can still be cursored. It just isn't must-see, and it accepts `below_floor` resets. A projector reading another process's store is that case.

## 4. C4: idempotency keys and intents

```sql
CREATE TABLE cardo_idempotency (
  scope        TEXT NOT NULL,
  key          TEXT NOT NULL,
  state        TEXT NOT NULL,          -- 'in_flight' | 'done' | 'uncertain' | 'expired'
  correlation  TEXT NOT NULL,          -- JSON object, may grow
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
CREATE INDEX cardo_idempotency_by_state ON cardo_idempotency (scope, state);
CREATE INDEX cardo_idempotency_by_event
  ON cardo_idempotency (scope, source, incarnation, seq);
```

API in `cardo_store::idempotency`:
- `claim(tx, scope, key, correlation, origin) -> Claim`. `origin: Option<&Origin>` is the ledger event the key was derived from, `{source, at: Cursor}`; it fills `source`, `incarnation` and `seq`. `Claim` is one of:
  - `Fresh`: a row was written `in_flight` with `attempts = 0`;
  - `InFlight(row)`;
  - `Done(result)`;
  - `Uncertain(row)`;
  - `Expired(row)`.
- `get(conn, scope, key) -> Option<Row>`.
- `correlate(tx, scope, key, patch)`: merges correlation ids (a JSON merge patch) as soon as they are known.
- `complete(tx, scope, key, result)`: from `in_flight` or `uncertain`.
- `uncertain(tx, scope, key, reason, settle_by_ms)`: from `in_flight`. `settle_by_ms` is in Unix milliseconds, and `Row` reports it as `settle_by_ms`.
- `begin_attempt(tx, scope, key) -> attempts`: increments `attempts`. It is committed before every `perform`, so a perform never starts without a durable record that it may have happened.
- `rearm(tx, scope, key)`: on positive not-written evidence, sets an `uncertain` row back to `in_flight` (an `in_flight` row stays as it is). The row is never removed, so it keeps owning the event: whoever finds it `in_flight` checks evidence before any further perform.
- `expire(tx, scope, key, reason)`: the terminal for an uncertain row whose `settle_by` has passed.
- `open(conn, scope, state) -> Vec<Row>`.
- `prune(conn, scope, horizon, chunk) -> usize` and `prune_ledger_keys`, below.

A call on a key with no row refuses `unknown_key`, and a call the row's state doesn't allow refuses `intent_state`.

**Pruning** removes only terminal rows (`done`, `expired`), and only those that no supported replay can claim again:
- **A key derived from a ledger event** (`source`, `incarnation` and `seq` set; the scope is the consumer, §5.5) goes through `prune_ledger_keys(tx, consumer, source, observed_floor: &Cursor, chunk)`, where `observed_floor` is `{incarnation, seq}`, the source's floor together with the incarnation it was read at. In its own write transaction it reads the consumer's committed C3 cursor (with none, it removes nothing), and it removes a terminal row only when one of two things holds:
  - (a) the row's incarnation differs from the cursor's incarnation (the consumer has committed a reset onto a newer ledger);
  - (b) the row's incarnation, the cursor's incarnation and `observed_floor.incarnation` are all the same, and `seq <= cursor.seq` and `seq <= observed_floor.seq`. A floor observed at another incarnation authorizes nothing, because floors are monotonic only within one incarnation and a replaced ledger may reuse seqs.
- **Any other key** goes through `prune`, which runs through `delete_chunked` (§6): the row must have settled at least the scope's declared `horizon` ago, which is the replay lifetime the scope promises.

Why no replay can reclaim a pruned ledger key:
- A driver processes only rows from a read taken after its last committed cursor change, and a reset discards every buffered row (§5.2). So every row a driver holds, or will claim, has a seq above its committed cursor, or comes from a read taken after that cursor moved back.
- A row above the committed cursor is never prunable. A cursor can move back only through a reset, and every read after a reset sees a floor at least `observed_floor`, because the floor never moves backwards and `observed_floor` was already committed. Rows at or below that floor answer `below_floor` and are never delivered again.
- Old-incarnation rows held by a driver mean its committed cursor is still on that incarnation, so their keys aren't eligible.
- A stale `observed_floor` from the same incarnation only prunes less. One from another incarnation fails the incarnation match and prunes nothing under (b).

Open rows (`in_flight`, `uncertain`) are never pruned. They leave only through `complete` or `expire`.

**The key is the identity** (ruled in T-07407). One shared `(scope, key)` remains one identity across `cardo_idempotency`. Claiming a reused key returns its existing state. A completed key returns the stored result. In external mode an in-flight key goes to evidence before any further perform (§5.5). Claim uses the key without comparing request contents or storing a request hash. A key derived from a source event is stable across replays and restarts and includes the ledger incarnation, because a replaced ledger may reuse seqs. Raw C4 `claim`, `open`, `prune`, `prune_ledger_keys` and transition semantics are unchanged. Managed wire calls reserve the non-ledger signature of all three origin columns `NULL` together with JSON boolean `cardo_call: true` and a JSON string `command` database-wide across every scope (`cardo-store-v1.md` §3); raw non-ledger clients must leave that pair reserved in every scope, including when calling `correlate`. Existing raw non-ledger rows with the complete pair are indistinguishable from wire rows and retain wire recovery behavior without historical rewrite.

## 5. S3: cursored subscriptions

### 5.1 Declaration

```rust
pub struct Cursored {
    pub consumer: String,
    pub filter: Value,
    pub must_see: bool,
    pub start: Start,            // Earliest | Head
    pub on_reset: OnReset,       // FromFloor | FromHead | Fail
    pub batch: usize,            // default 200; 0 refuses invalid_spec
    pub poll: Duration,          // safety net when no wake arrives; default 1 s
    pub effect_timeout: Duration,   // external mode: bound on perform/evidence; default 30 s
    pub reconcile_every: Duration,  // external mode: reconciler interval; default 60 s
    pub uncertain_ttl: Duration,    // external mode: settle_by horizon; default 24 h
    pub backoff: Duration,          // first retry delay after an error; default 1 s
    pub backoff_max: Duration,      // the delay doubles to this; default 60 s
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

`Cursored::new(consumer)` fills every other field with its default: filter `{}`, not must-see, `Earliest`, `FromFloor`.

`store` is a write connection on the product's database, the one that holds `cardo_consumer_cursors` and the handler's effect tables. It must be in autocommit. The driver owns it on its own thread. A source in another file is fine for a consumer that isn't must-see, because only the cursor and the effect must share a database. A must-see consumer's store must be the source's `fence_database` (§3).

`CursoredHandle` has three methods:
- `status() -> SubscriptionStatus` (§7);
- `stop() -> SubscriptionStatus`, which finishes or rolls back the current batch, then joins;
- `skip_through(seq, reason)` (§5.4).

Dropping the handle stops the driver.

**Restart.** A subscription is runtime state, so the product registers it again at every start. It resumes from its C3 cursor, whose incarnation is the ledger's, never from anything a kernel process mints. A kernel or product restart therefore never resets it on its own. The driver starts by pulling, because the in-memory hub starts empty. It runs on its own thread, so neither the start nor the catch-up gates the product's socket bind or its ready line.

The two constructors are the two effect modes (§5.3, §5.5).

**One cursor rule, two schedulers.** The cursor logic is in `cardo_store::subscribe::next_step`:

```rust
pub struct Position { pub cursor: Cursor, pub filter: Value }   // a committed position and the filter it was read under
pub struct StepSpec { pub filter: Value, pub start: Start, pub on_reset: OnReset, pub limit: usize }

pub fn next_step(source: &dyn LedgerSource, position: Option<&Position>, spec: &StepSpec)
    -> Result<Step, SourceError>;
pub enum Step {
    Rows { rows: Vec<LedgerRow>, through: Cursor },   // through = scanned_through when every row is handled
    Idle { through: Cursor },                         // nothing new; through may still advance (invariant 3)
    Reset { reason: ResetReason, from: Cursor },
    Fail { reason: ResetReason },                     // on_reset: Fail
}
```

It reads through `LedgerSource` and returns a step without writing a cursor or applying an effect. It covers the §5.2 start and reset checks and invariant 3's advance. S3's driver calls it with the C3 cursor (`Position::from(&StoredCursor)`). Ledger-backed ingest (`cardo-projections-v1.md` §2) calls it with the cursor kept in the graph's ingest cursor node, under the ingest scheduler. Both use the same coverage and reset checks.

### 5.2 Start and reset

On start, inside one `BEGIN IMMEDIATE` transaction:
1. `register` the consumer. A consumer with no cursor gets one from `start`: `Earliest` gives `floor()`, and `Head` gives `head()`, at the current incarnation.
2. Check whether the cursor needs a reset, in this order:
   - its incarnation differs from the source's (`incarnation_changed`);
   - its seq is below the floor (`below_floor`);
   - an empty read finds its seq above the head (`ahead_of_head`);
   - its stored filter differs from `spec.filter` (`filter_changed`).
3. When a reset is needed, apply `on_reset`:
   - `Fail`: roll back, and set state `failed` with failure `reset_required` and the reason. The driver stays stopped until the product changes something and restarts it.
   - `FromFloor` or `FromHead`: call the handler's reset hook with `Reset {reason, from, previous}` in the transaction (`previous` is the committed position the reset abandons), write the new cursor and filter with `cursors::reset`, and commit.

The same check runs on every `ReadBatch`, using its `incarnation` and `floor`. A ledger replaced or pruned past the cursor while the driver runs therefore resets at the next read. A reset discards every row the driver has read but not committed, and the driver claims and handles only rows from a read taken after its last committed cursor change. C4's prune rule depends on this (§4).

A reset is never silent:
- the handler is told;
- `status.resets` counts it, and records the last reason;
- `Fail` stops the driver where an operator can see it.

### 5.3 DB-only mode

```rust
pub trait DbHandler: Send {
    fn handle(&mut self, tx: &Transaction, rows: &[LedgerRow], incarnation: &str) -> Result<Vec<Outcome>, HandlerError>; // incarnation: the batch's, `docs/cardo-wire-v3.md` §18
    fn reset(&mut self, tx: &Transaction, reset: &Reset) -> Result<(), HandlerError>;
}
pub enum Outcome { Advance, Skip, Uncertain { reason: String } }
```

One batch runs as follows:
1. The driver reads `read_after(cursor.seq, filter, batch)`.
2. It opens `BEGIN IMMEDIATE` and calls `handle`. The handler returns one outcome per row, for a prefix of the rows, in order. A shorter vector is an early return. An empty vector commits nothing, and the batch is read again after the next wake or poll. More outcomes than rows is the error `handler_outcomes`.
3. The driver advances the cursor to the last handled row, or to `scanned_through` when every row was handled, and commits.

Effect and cursor commit together, so a crash before commit redelivers the whole batch, and a crash after it redelivers nothing.

An empty read whose `scanned_through` is past the cursor still advances the cursor. These cursor-only commits are coalesced to at most one per poll interval, so an idle filter doesn't write on every wake.

`Uncertain` is allowed in DB-only mode, for a handler that wrote down an ambiguity it found in the source. It is counted in `status.uncertain.reported`, and nothing else happens.

### 5.4 Waiting, lag and backpressure

When a read comes back empty, the driver waits on the source's `wake` or `poll`, whichever comes first. **There is no lag state.** A burst only means the following reads return full batches, so a slow handler slows only itself. The driver never takes events from the wake, only from `read_after`.

A handler error rolls the transaction back. The batch is retried with backoff (`spec.backoff` doubling to `spec.backoff_max`), and a wake resets the backoff. A source error is retried the same way. `status.last_error` and `status.retries` report it.

**Poison rows.** A row whose handler always fails blocks the consumer. That is correct ordering for a must-see consumer, and it shows in status. The way out is `CursoredHandle::skip_through(seq, reason) -> Vec<i64>`, which commits the cursor at `seq` and returns the seqs of the rows it passed over. They are counted in `status.uncertain.reported` and recorded as `status.last_skip`. A `seq` above the source's head refuses `ahead_of_head`, and a replaced ledger refuses `incarnation_changed`. It is a Rust call the product exposes or not, and cardo has no wire op for it.

### 5.5 External mode

For a target that answers promptly and dedupes on a key. For a target that can stall, use DB-only mode to record an intent (§4) in the same transaction as the cursor, and perform it from a worker of your own.

```rust
pub trait ExternalHandler: Send {
    type Intent: Serialize + DeserializeOwned;
    /// In the transaction: Skip, or an intent with a key derived from the row.
    /// `at` is {incarnation, seq} of the batch the row was read in, so the key can include the incarnation (§4).
    fn intend(&mut self, tx: &Transaction, row: &LedgerRow, at: &Cursor) -> Result<Intend<Self::Intent>, HandlerError>;
    /// Outside any transaction, bounded by `deadline`.
    fn perform(&mut self, intent: &Self::Intent, deadline: Instant) -> Evidence;
    /// For an intent found in flight on replay, or by the reconciler.
    fn evidence(&mut self, intent: &Self::Intent, deadline: Instant) -> Evidence;
    /// An uncertain intent reached its terminal; tell the sender.
    fn expired(&mut self, tx: &Transaction, intent: &Self::Intent, reason: &str) -> Result<(), HandlerError>;
    fn reset(&mut self, tx: &Transaction, reset: &Reset) -> Result<(), HandlerError>;
}
pub enum Intend<I> { Skip, Effect { key: String, correlation: Value, intent: I } }
pub enum Evidence { Landed(Value), NotWritten, Unknown(String) }
```

The C4 scope is the consumer name. `correlation` is a JSON object, and each intent is stored in its row's `correlation` under `intent`. A driver owns only rows of its consumer that carry a complete ledger origin (`source`, `incarnation`, `seq` all present) for its own `source`; a ledger row never matches the wire-call signature (`cardo-store-v1.md` §3), even if its `correlation` carries `cardo_call` or `command`.

**Phase 1** (one transaction): for each row in the batch, the driver calls `intend`, then checks ownership of `(consumer, key)` inside the write transaction before using key-only `claim` results. If `(consumer, key)` is already occupied by a foreign row (a wire call, a non-ledger or partial-origin row, or another source's ledger row, in any state), Phase 1 faults with `intent_state` and a collision diagnostic in `last_error` and backs off, rolling back the entire transaction with no claims committed, no cursor advance, and no `evidence` or `perform` for that batch. A foreign row is never treated as fresh. Same-owner replay stays key-only and calls `claim` with the row as the key's origin:

| Claim | The row becomes |
|---|---|
| `Fresh` | to perform |
| `InFlight` | to check, through `evidence` |
| `Done` or `Expired` | advance |
| `Uncertain` | advance (the reconciler owns it) |

`Skip` from `intend` becomes advance. Phase 1 commits the claims and **not** the cursor.

Every `perform`, in phase 2 or in the reconciler, is preceded by a committed `begin_attempt` on its key. The order is always: the intent exists, then the attempt is recorded, then the effect, then the settlement.

**Phase 2** (per row, in order): the driver calls `perform` or `evidence` under `effect_timeout`, then commits that row's settlement and the cursor at that row in one transaction:

| Evidence | Settlement | Outcome |
|---|---|---|
| `Landed` | `complete` | advance |
| `NotWritten` after `perform` | none (the row stays `in_flight`) | the error `not_written`; the row is retried with backoff, and the retry starts with `evidence` |
| `NotWritten` after `evidence` | none (the row stays `in_flight`) | `begin_attempt`, then `perform`, in this pass |
| `Unknown` | `uncertain(reason, settle_by = now + uncertain_ttl)` | uncertain (advance) |

The effect never comes before its intent, and the cursor never comes before the effect's settlement. The cursor stays at or below an `in_flight` row's event until that row settles, so a crash anywhere leaves either an `in_flight` row that replay finds and checks for evidence, or a settlement that advances.

**Cause.** While `perform` runs, a kernel command sent from the same thread carries the ledger row as its cause (`docs/cardo-wire-v3.md` §18). From another thread, or from a DB-only handler, pass it explicitly with `cardo_store::subscribe::cause(source, cursor)`.

**Reconciler.** With external mode, the driver also runs a reconcile pass every `reconcile_every`, between batches. `status.uncertain.open` counts only this driver's own `uncertain` rows (same consumer and complete ledger origin for this `source`). Reconciliation and intent decoding likewise examine only rows owned by `(consumer, source)`: this driver's own `uncertain` rows, plus same-source past-incarnation `in_flight` rows and same-source current-incarnation `in_flight` rows through the cursor (left by a crashed reconcile pass or passed over by `skip_through`), leaving ahead-of-cursor rows to the batch. Each row goes through `evidence` first:
- `Landed`: `complete`.
- `NotWritten`: `rearm` (an `uncertain` row becomes `in_flight`) and `begin_attempt` in one transaction, then `perform`. `Landed` completes the row. `Unknown` settles it `uncertain` again with the `settle_by` it already had, so every uncertain intent still ends. `NotWritten` leaves it `in_flight` for the next pass. The redo is out of order and counted as `redone` in status. A crash at any point leaves the row `in_flight` and behind the cursor, which is exactly what the next pass picks up.
- `Unknown` on an `in_flight` row: `uncertain`, with `settle_by = now + uncertain_ttl`.
- `Unknown` on an `uncertain` row before `settle_by`: unchanged.
- `Unknown` on an `uncertain` row after `settle_by`: `expire`, and the handler's `expired` hook in the same transaction.

The reconciler never redoes an effect on a timer alone. Every uncertain intent ends, either landed or expired, and the sender is told when it expires.

## 6. C7: retention

In `cardo_store::retention`:
- `fenced_bound(tx, source, incarnation, wanted) -> i64`: `min(wanted, min_consumer_cursor)`. It takes the delete's own write transaction (or refuses `not_write_transaction`), so the bound is read in the same transaction that deletes below it. A bound computed in one transaction and used in another is a fence violation.
- `delete_chunked(conn, chunk, max_hold, |tx, chunk| -> usize) -> usize`: repeated `BEGIN IMMEDIATE` transactions, each running the product's closure, until one deletes fewer rows than its chunk. For a ledger, the closure calls `fenced_bound`, deletes at most `chunk` rows at or below it, and moves the floor, all inside its transaction. A transaction that holds the write lock longer than `max_hold` halves the chunk for the next one, and the loop sleeps between chunks so waiting writers get a turn. The delete itself is the product's; cardo supplies only the loop. The connection must be in autocommit (`in_transaction`).
- `vacuum_drain(conn, pages_per_step, max_steps) -> pages freed`: repeated `PRAGMA incremental_vacuum(n)`. It does nothing unless `auto_vacuum = INCREMENTAL`.

S2's prune (§2.4) uses `delete_chunked` and `fenced_bound`. It does not vacuum.

## 7. S4 and S6: classes, registry, status

**S4.** `KernelClient::subscribe` and `resume`, and the wire's `events.subscribe`, are the **live** class: a bounded queue that ends with one `Lagged` on overflow. `cardo_store::SubscriptionClass { Live, Cursored }` is the shared name, and the doc comment on `cardo_runtime`'s `Subscription` states the class and its loss rule. Discovery's ring entry carries `"class": "live"`.

**S6.** `SubscriptionRegistry` (in `cardo-store`, `Clone`, shared) holds one entry per running cursored subscription. `subscribe_db` and `subscribe_external` add the entry when they are given a registry. `CoreAdapter::subscriptions(registry)` makes the runtime list the subscriptions in discovery and answer the read-only built-in `subscriptions.status {consumer?}`. The discovery keys and the status result are in `docs/cardo-wire-v3.md` §17.

A running entry is the driver's own `SubscriptionStatus`. Its `state` is one of:
- `catching_up`: from start, and again after a reset, until the cursor reaches the `head()` sampled then (`catch_up_target`);
- `running`: handling a batch;
- `waiting`: caught up, waiting on the wake or the poll;
- `backoff`: retrying after `last_error`;
- `failed`: the driver stopped itself. `failure.code` is `reset_required` with its reason under `on_reset: Fail`, or `panicked`;
- `stopped`: stopped by its handle.

`holds_fence` is true when this must-see consumer's seq is the source's `min_consumer_cursor`.

**Dormant consumers and the fence.** A must-see consumer that isn't running still holds the fence (§3), so status must show it. The product hands the registry a read connection on each fence database: `registry.watch_cursors(source, conn_factory)`, once per source. On its own thread, the registry reads `cursors::list` and `min_consumer_cursor` for that source every registry poll (1 s by default, `SubscriptionRegistry::with_poll`), and caches the result. A report then also holds:
- every C3 row of a watched source that has no running driver, as a `dormant` entry;
- per watched source, its fence: the oldest must-see cursor at the source's incarnation, the consumer that holds it, and whether that consumer is running or dormant.

So the oldest blocker is visible over the wire whether or not it is running. A report reads only memory, and the owner thread never reads a product database.

## 8. S9: the shape providers will get

Provider subscriptions are not built. When they are, a provider subscription is §5's contract unchanged:
- ordered;
- at-least-once;
- advance, skip or uncertain;
- the effect and the cursor in one transaction;
- the external mode's claim, perform and settle phases;
- resuming from the cursor on reload.

Nothing in §5 needs a Rust borrow held across an await or a callback that re-enters the driver. Each hook is one synchronous call with an owned or borrowed transaction for its duration, and a JS or process provider can implement that through a host call per hook.

## 9. Refusals and errors

`cardo_store::Error::code`:

| Code | Where |
|---|---|
| `schema_behind` | a C3, C4 or S2 call before its migration of `schema()` is applied |
| `schema_refused` | the schema check itself refused: the file is ahead of this binary, or its migration ledger diverges |
| `in_transaction` | `delete_chunked`, `prune`, `prune_through` on a connection that isn't in autocommit |
| `not_write_transaction` | `register`, `fenced_bound`, `prune_ledger_keys` in a transaction that doesn't hold the write lock |
| `cursor_backwards` | `cursors::advance` |
| `unknown_cursor` | `cursors::advance` or `reset` with no row |
| `fenced` | S2 `delete` above the fence |
| `unknown_key` | a C4 call on a key with no row |
| `intent_state` | a C4 call the row's state doesn't allow |
| `sqlite` | any other SQLite error |

The codes of the foreign read-only open are in `cardo-projections-v1.md` §6.

`SourceError::code`:

| Code | Where |
|---|---|
| `source_unavailable` | the source can't answer now; the driver retries with backoff like a handler error |
| `invalid_filter` | the filter isn't one the source defines |

A cardo-store refusal inside a source keeps its own code.

`SubscribeError::code`, from `subscribe_*`, `watch_cursors` and `skip_through`:

| Code | Where |
|---|---|
| `must_see_cross_database` | a must-see subscription whose store isn't the source's fence database (§3) |
| `in_transaction` | the store connection is inside a transaction |
| `invalid_spec` | a zero `batch`; a source already watched |
| `spawn` | the driver or watcher thread could not start |
| `stopped` | `skip_through` on a driver that isn't running |
| `ahead_of_head`, `incarnation_changed` | `skip_through` refused (§5.4) |

In status:

| Code | Where |
|---|---|
| `reset_required` | `failure.code` under `on_reset: Fail`, with its reason |
| `panicked` | `failure.code` when the driver thread panicked |
| `not_written` | `last_error`: a target answered `NotWritten` after a perform (§5.5) |
| `handler_outcomes` | `last_error`: a DB-only handler returned more outcomes than rows |
| `invalid_correlation`, `invalid_intent` | `last_error`: an intent's correlation isn't a JSON object, or the intent doesn't serialize or deserialize |

A handler's own `HandlerError` code appears in `last_error` as given.

## 10. Guards

Each guard has break modes behind the `cardo-store` feature `redproof`, active only while `CARDO_STORE_BREAK` names them. The feature never ships enabled. The guard tests are in `crates/cardo-store/tests/`, and `just redproof-store` runs each break against its test.

| Guard | Claim | Break modes |
|---|---|---|
| **F4** | The hub never announces an uncommitted row, and never announces out of order. | `announce_on_append` |
| **S1 kit** | Invariants 1–7, over S2. | `dense_scan`, `overscan` |
| **F0** | A cursored consumer never skips: across a burst, a stop and restart, a SIGKILL mid-batch, and a prune racing a must-see registration. | `wake_only`, `stale_bound` |
| **F1** | A crash between effect and cursor redelivers, and the key stops a repeat. The assertion is on perform attempts, not effects. | `no_claim`, `clear_on_rearm`, `prune_by_floor_only`, `unqualified_floor` |
| **F3** | An incarnation change, or a cursor below the floor, resets under the declared policy and never skips silently. | `ignore_incarnation` |

## 12. Not built

- C6, a work queue for effects that can stall.
- A cardo journal of the kernel's own lines.
- Provider subscriptions (§8).
- A wire op for `skip_through`.
- Making the live class durable.
