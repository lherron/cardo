# cardo subscriptions v1

A ledger is an append-only table of rows with increasing sequence numbers. This document says how a consumer reads one without missing a row, and how it resumes after a restart. The code is the `cardo-store` crate.

## 0. What this covers

There are two classes of subscription:

- A **cursored** subscription reads a durable ledger from a saved cursor. It resumes where it stopped, across reloads and restarts. This document describes it.
- A **live** subscription follows the kernel's own change stream. It is lossy: a subscriber that falls behind gets one `Lagged` and the stream ends (§7).

A cursored consumer can also be **must-see**. Its cursor then stops retention from deleting any row it hasn't passed (§3).

Code comments use short names for the parts:

| Name | Part | Section |
|---|---|---|
| S1, S2 | the `LedgerSource` interface, the reference ledger | §2 |
| C3 | consumer cursors and the retention fence | §3 |
| C4 | idempotency keys and intents | §4 |
| S3 | the cursored subscription driver | §5 |
| C7 | retention helpers | §6 |
| S4, S6 | the live class, the subscription registry | §7 |

Feeds that build a graph from a ledger are in [`cardo-projections-v1.md`](cardo-projections-v1.md). Reading a ledger over the wire is in [`cardo-wire-v3.md`](cardo-wire-v3.md) §13.

## 1. Placement

| Crate | Holds |
|---|---|
| `cardo-store` | `ledger`, `cursors`, `idempotency`, `retention`, `subscribe`, and `schema()`, the migrations for their tables |
| `cardo-runtime` | the registry in discovery, and the `subscriptions.status` operation |
| `cardo-runtime-tokio` | `AsyncCursoredHandle`: an awaitable stop and status over the driver's handle |

`cardo-store` doesn't depend on the kernel, so a product can use all of this without running one. The calls below work on a `rusqlite::Connection` or `Transaction` that the caller supplies. A kernel's managed store ([`cardo-store-v1.md`](cardo-store-v1.md) §1) opens the database and supplies them for you.

**Schema.** `cardo_store::schema()` returns the `Migrations` set for the tables below, component `cardo-store`. A product that opens its own database runs it with [the migrations runner](cardo-store-v1.md#2-numbered-migrations), beside its own component. It may hold the set back while an older binary still shares the file. Until the migration a call needs is applied, the call refuses `schema_behind`.

## 2. S1: `LedgerSource`

A product implements this trait over its own event table, or uses the reference ledger (§2.4).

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

A source must keep all nine. Consumers rely on them.

1. **Seq.** It strictly increases in commit order and is never reused. It has gaps, and a gap is never a sign of loss.
2. **One snapshot.** `read_after` answers from one consistent snapshot. `incarnation`, `floor`, `rows` and `scanned_through` all describe it.
3. **Coverage and no backfill.** `rows` holds every existing row that matches the filter and has `after < seq <= scanned_through`. When `limit` cuts the batch short, `scanned_through` is the last returned row's seq. It is never below the last returned row's seq or above the snapshot's head. After the read, no row at or below `scanned_through` can become visible. A consumer may therefore move its cursor to `scanned_through` even when the rows between were filtered out. A SQLite `AUTOINCREMENT` table read in one transaction satisfies this, because SQLite has one writer at a time. A source that can't guarantee it sets `scanned_through` to the last returned row's seq.
4. **Floor.** Rows at or below `floor` may be gone. A cursor with `floor <= seq <= head` and the same incarnation can be resumed. The floor never moves backwards within an incarnation. A source with must-see consumers moves its floor in the same transaction as the delete (§6).
5. **Head.** It is the highest seq ever allocated. It never moves backwards, even when the newest rows are deleted.
6. **Payload.** It may be compacted in place. `seq`, `kind` and `identity` never change.
7. **Incarnation.** It changes only when the ledger is replaced. A replacement mints a value the ledger never had before; with a reused one, a stale cursor would look valid.
8. **Filter.** It is JSON that the source defines. cardo stores it with the cursor and compares it only for equality. The source does the filtering, so it can use its indexes.
9. **Fence database.** `fence_database()` names the database file whose cursor rows the source's deletes respect (§3, §6). `None` means its deletes respect no fence, as with a read-only reader of another product's database. Such a source can't have must-see consumers.

### 2.2 Wake

`Wake` wraps a `crossbeam_channel::Receiver<i64>` of capacity 1. Its value means "rows through this seq are committed". It is only a hint: a missed, merged or repeated wake can delay a row but never lose one, because every row is read through `read_after`. A source with no push returns `Wake::never()`, and the subscription's poll interval covers it (§5.4).

### 2.3 Conformance kit

`cardo_store::ledger::conformance::run(make)` tests an implementation against invariants 1 to 7. `make` builds a fresh source and a `Mutator`: it appends, leaves a gap, deletes, compacts, prunes, replaces, and builds a filter for a list of kinds. Each `Mutator` call commits before it returns. The scripted history has gaps, deletes at the head, compaction, a replaced incarnation and concurrent appends. The kit also fails a source that returns a row the filter excludes. It doesn't check invariant 9.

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

All ledgers in a database share one `AUTOINCREMENT` sequence, so each ledger's seqs have gaps. `head` is the sequence's highest value, which is a valid head for every ledger.

`Ledger::new(name)` is a handle with no connection. Its calls:

| Call | What it does |
|---|---|
| `open(conn) -> incarnation` | mints the ledger's incarnation the first time, and returns it. `append`, `delete`, `prune_through` and `replace` also open the ledger. A reader of a ledger that was never opened answers `source_unavailable`. |
| `append(tx, kind, identity, payload) -> seq` | appends in the caller's transaction, together with the caller's own changes |
| `delete(tx, seq) -> bool` | deletes one row and doesn't move the floor. It refuses `fenced` when the seq is above the fence (§6). |
| `compact(tx, seq, payload) -> bool` | replaces one row's payload; `false` when there is no such row |
| `prune_through(conn, seq, chunk, max_hold) -> usize` | deletes up to `seq` in chunks (§6), never past the fence. Each chunk moves `floor` to the highest seq it deleted, in its own transaction. |
| `replace(tx) -> incarnation` | mints a new incarnation, deletes every row and sets the floor to 0. It ignores the fence. For tests and restores. |
| `position(conn) -> Cursor` | the ledger's `{incarnation, head}`, read in the caller's transaction. It writes nothing. |
| `source(connect) -> Result<LedgerReader>` | the ledger as a `LedgerSource` |

A `LedgerReader` reads on its own connection from `connect`, with one read transaction per call, and reopens it after a SQLite error in the read. Its filter is `{"kinds": [..]}` or `{}`; anything else refuses `invalid_filter`. Its `fence_database` is the connection's file. Its wake is `Wake::never()` unless it is built with `.announced_by(&hub)`.

**Hub.** `LedgerHub` wakes readers after a commit. `hub.transact(&mut conn, |tx| …)` runs one `BEGIN IMMEDIATE` transaction. After it commits, the hub sends each appended ledger's highest seq to that ledger's readers. It never announces a row before its commit or a row that was rolled back, and a ledger's announcements never go down. An append made outside `hub.transact`, or in another process, is not announced, and readers find it at their next poll.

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

There is one cursor per `(consumer, source)`. A consumer that needs two filters uses two consumer names.

The calls are in `cardo_store::cursors`:

| Call | What it does |
|---|---|
| `load(conn, consumer, source) -> Option<StoredCursor>` | reads the row |
| `register(tx, &Registration, initial) -> StoredCursor` | writes a new row at the cursor that `initial(tx, start)` returns: the source's floor for `Earliest` or its head for `Head`, at its current incarnation, read inside this transaction. On an existing row it updates `must_see`, `start` and `on_reset`, and never moves the cursor or changes the filter. It refuses `not_write_transaction` unless `tx` holds the write lock. |
| `advance(tx, consumer, source, &Cursor)` | moves the cursor forward. It refuses `cursor_backwards` when the seq would drop or the incarnation differs. |
| `reset(tx, consumer, source, &Cursor, filter)` | the only call that moves a cursor back or to another incarnation |
| `forget(tx, consumer, source) -> bool` | removes the row, and its hold on the fence |
| `list(conn, source) -> Vec<StoredCursor>` | every consumer of the source |
| `min_consumer_cursor(conn, source, incarnation) -> Option<i64>` | the fence: the lowest `seq` among the source's must-see rows at that incarnation. `None` means no fence. |

`advance` and `reset` refuse `unknown_cursor` when the consumer has no row.

**The fence is durable.** It is the cursor row, not the running subscription, so a must-see consumer that isn't running still holds it. Registration and every fenced delete each read and write inside one `BEGIN IMMEDIATE` transaction, and SQLite runs one writer at a time. So either the delete sees the new row and stops below it, or the registration sees the floor the delete left and starts there. Rows at another incarnation never hold the fence.

**The fence lives where the deletes are.** A must-see consumer's cursor must be in the source's `fence_database`, so that the deleting transaction can read it. Otherwise the subscription refuses `must_see_cross_database`. A consumer that keeps its cursor in another file can still be cursored, but not must-see, and it may be reset with `below_floor`.

## 4. C4: idempotency keys and intents

An idempotency row records that an effect is about to happen, and later how it ended. External subscriptions (§5.5) and keyed wire calls ([store §3](cardo-store-v1.md#3-durable-call-keys)) both use this table.

```sql
CREATE TABLE cardo_idempotency (
  scope        TEXT NOT NULL,
  key          TEXT NOT NULL,
  state        TEXT NOT NULL,          -- 'in_flight' | 'done' | 'uncertain' | 'expired'
  correlation  TEXT NOT NULL,          -- JSON, may grow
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

The calls are in `cardo_store::idempotency`:

| Call | What it does |
|---|---|
| `claim(tx, scope, key, correlation, origin) -> Claim` | writes a new row as `in_flight` with `attempts = 0` and answers `Fresh`, or answers the row it finds: `InFlight(row)`, `Done(result)`, `Uncertain(row)` or `Expired(row)`. `origin` is the ledger event the key was derived from, `{source, at: Cursor}`, or `None`. |
| `get(conn, scope, key) -> Option<Row>` | reads the row |
| `correlate(tx, scope, key, patch)` | merges ids into `correlation` as they become known (a JSON merge patch, so a `null` member removes a key) |
| `begin_attempt(tx, scope, key) -> attempts` | counts an attempt. Commit it before each attempt at the effect. |
| `complete(tx, scope, key, result)` | `in_flight` or `uncertain` → `done` |
| `uncertain(tx, scope, key, reason, settle_by_ms)` | `in_flight` → `uncertain`, with a deadline in Unix milliseconds |
| `rearm(tx, scope, key)` | `uncertain` → `in_flight`, on proof that the effect was not written. An `in_flight` row stays as it is. The row is never removed, so its key still answers. |
| `expire(tx, scope, key, reason)` | `uncertain` → `expired`. The caller checks that the deadline has passed. |
| `open(conn, scope, state) -> Vec<Row>` | the scope's rows in that state |
| `prune(conn, scope, horizon, chunk) -> usize` | removes old settled rows, below |
| `prune_ledger_keys(tx, consumer, source, observed_floor, chunk)` | the same for keys derived from a ledger, below |

A caller that finds a key `in_flight` checks whether the effect landed before it tries again. A call on a key with no row refuses `unknown_key`. A call that the row's state doesn't allow refuses `intent_state`.

**The key is the identity.** A claim compares only `(scope, key)`. It doesn't compare or hash the request. A key derived from a ledger event must be the same on every replay and must include the ledger's incarnation, because a replaced ledger may reuse seqs.

**Reserved rows.** A row with no origin whose correlation has `cardo_call: true` and a string `command` belongs to a keyed wire call. Never write that pair yourself, in any scope ([store §3](cardo-store-v1.md#3-durable-call-keys)).

**Pruning** removes only `done` and `expired` rows, and only when no supported replay can claim the key again. `in_flight` and `uncertain` rows are never pruned.

- `prune` handles keys with no ledger origin. A row must have settled at least `horizon` ago, which is how long the scope promises to answer replays.
- `prune_ledger_keys` handles keys with a ledger origin, whose scope is the consumer. `observed_floor` is a cursor: the source's floor with the incarnation it was read at. The call reads the consumer's saved cursor in the same transaction, and with no saved cursor it removes nothing. It removes a row in two cases:
  - (a) the row's incarnation differs from the saved cursor's, so the consumer has moved on to a newer ledger;
  - (b) the row, the saved cursor and `observed_floor` all have the same incarnation, and the row's seq is at or below both the saved cursor and the observed floor.

  One call removes at most `chunk` rows.

This is safe because a row that is at or below both the cursor and the floor can't be delivered again. A cursor moves back only by a reset, and reads after a reset start at a floor that is at least `observed_floor`. A floor read earlier in the same incarnation only prunes less. A floor from another incarnation allows nothing under (b).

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
    pub effect_timeout: Duration,   // external mode: sets the deadline for perform/evidence; default 30 s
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

`Cursored::new(consumer)` sets the defaults: filter `{}`, not must-see, `Earliest`, `FromFloor`, and the values in the comments above.

`store` is a write connection, in autocommit, on the database that holds the cursor and the handler's effect tables. The driver takes it and runs on its own thread. The source may be in another file unless the consumer is must-see (§3).

The two constructors are two ways to handle effects. Use `subscribe_db` (§5.3) when the effect is a write to the same database. Use `subscribe_external` (§5.5) when it is a call to something else.

`CursoredHandle` has three methods, and dropping it stops the driver:

- `status() -> SubscriptionStatus` (§7);
- `stop() -> SubscriptionStatus` finishes or rolls back the current batch, then joins the thread;
- `skip_through(seq, reason)` (§5.4).

**Restart.** A subscription is not saved, only its cursor is. The product registers it again at every start, and it resumes from the cursor. A restart alone never resets it. The driver begins with a read, and its thread doesn't delay the kernel's socket or ready line.

**The cursor rule is shared.** `cardo_store::subscribe::next_step` decides what a consumer does next:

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

It reads the source and returns a step. It writes no cursor and applies no effect. The driver calls it with the saved cursor, and ledger-backed ingest calls it with the cursor in the graph ([`cardo-projections-v1.md`](cardo-projections-v1.md) §2), so both have the same start, reset and advance rules.

### 5.2 Start and reset

On start, in one `BEGIN IMMEDIATE` transaction, the driver:

1. Registers the consumer. A new consumer starts at the source's floor (`Earliest`) or head (`Head`), at the current incarnation.
2. Checks whether the cursor must be reset, in this order:
   - `incarnation_changed`: its incarnation differs from the source's;
   - `below_floor`: its seq is below the floor;
   - `ahead_of_head`: an empty read finds its seq above the head;
   - `filter_changed`: its saved filter differs from the declared one.
3. If so, applies `on_reset`:
   - `Fail` rolls back and sets the state to `failed`, with the code `reset_required` and the reason. The driver stays stopped until the product restarts it.
   - `FromFloor` and `FromHead` call the handler's `reset` with `Reset {reason, from, previous}` in the transaction, write the new cursor and filter, and commit. `previous` is the position being abandoned.

The same check runs on every read, so a ledger that is replaced or pruned past the cursor while the driver runs causes a reset at the next read. A reset discards every row that was read but not committed, and the driver handles only rows read after its last committed cursor change.

A reset is never silent. The handler is told, `status.resets` counts it with the last reason, and `Fail` leaves a stopped subscription for an operator to see.

### 5.3 DB-only mode

```rust
pub trait DbHandler: Send {
    fn handle(&mut self, tx: &Transaction, rows: &[LedgerRow], incarnation: &str) -> Result<Vec<Outcome>, HandlerError>; // incarnation: the batch's
    fn reset(&mut self, tx: &Transaction, reset: &Reset) -> Result<(), HandlerError>;
}
pub enum Outcome { Advance, Skip, Uncertain { reason: String } }
```

For each batch:

1. The driver reads up to `batch` rows after the cursor.
2. It opens `BEGIN IMMEDIATE` and calls `handle`. The handler returns one outcome per row, in order, for some or all of the rows. An empty list commits nothing, and the batch is read again after the next wake or poll. More outcomes than rows is the error `handler_outcomes`.
3. It moves the cursor to the last handled row, or to `scanned_through` when every row was handled, and commits.

The effect and the cursor commit together. A crash before the commit redelivers the batch, and a crash after it redelivers nothing.

An empty read whose `scanned_through` is past the cursor still moves the cursor. These commits happen at most once per poll interval, so an idle filter doesn't write on every wake.

No cause is set for a DB-only handler. A kernel command it sends names its row by passing `cardo_store::subscribe::cause(source, cursor)` ([`cardo-wire-v3.md`](cardo-wire-v3.md) §18).

`Uncertain` advances like `Advance` and is counted in `status.uncertain.reported`. A handler uses it for an ambiguity that it has recorded itself.

### 5.4 Waiting, lag and backpressure

When a read is empty, the driver waits for the source's wake or the poll interval, whichever comes first. **There is no lag state.** A burst only means that the next reads return full batches, and a slow handler slows only itself.

A handler error rolls the transaction back. The batch is retried after `backoff`, which doubles up to `backoff_max`. A wake resets it, except while the first transaction of §5.2 is still failing. A source error is retried the same way, including `schema_behind` and `invalid_filter`: the driver retries without limit and never gives up. `status.last_error` and `status.retries` report both, and neither is cleared by a later success. A panic in a handler ends the driver (`panicked`).

**Poison rows.** A row whose handler always fails blocks the consumer, because rows are handled in order. `CursoredHandle::skip_through(seq, reason) -> Vec<i64>` moves the cursor to `seq` and returns the seqs it passed over. They are counted in `status.uncertain.reported` and recorded as `status.last_skip`. A seq at or below the cursor changes nothing and returns an empty list. It refuses `ahead_of_head` for a seq above the source's head, and `incarnation_changed` when the ledger was replaced. There is no wire operation for it; a product exposes it or not.

### 5.5 External mode

Use this mode for a target outside the database that answers promptly and removes duplicates by key. For a target that can stall, use `subscribe_db` to record an intent (§4) in the same transaction as the cursor, and perform it from a worker of your own.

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

The scope of the idempotency rows (§4) is the consumer name, and each intent is stored in its row's `correlation` under `intent`. `correlation` must be a JSON object or null. A driver owns only the rows of its consumer that have a complete ledger origin from its own source.

**Phase 1, one transaction.** For each row in the batch, the driver calls `intend`. `Skip` means the row needs nothing. Otherwise the driver claims the key, with the row as its origin:

| Claim | The row becomes |
|---|---|
| `Fresh` | to perform |
| `InFlight` | to check, through `evidence` |
| `Done` or `Expired` | finished |
| `Uncertain` | finished here; the reconciler owns it |

Phase 1 commits the claims and not the cursor. If a row the driver doesn't own already holds the key, in any state, the whole transaction rolls back with the error `intent_state`, and the driver backs off. No claim is committed, the cursor stays, and nothing in the batch is performed.

**Phase 2, per row, in order.** The driver calls `perform` or `evidence` with a deadline of now + `effect_timeout`. The handler must return by then, because the driver doesn't interrupt it, and an overrun also delays `stop` and `skip_through`. The driver then commits the row's settlement and the cursor in one transaction:

| Evidence | Settlement | Then |
|---|---|---|
| `Landed` | `complete` | advance |
| `NotWritten` after `perform` | none, the row stays `in_flight` | the error `not_written`; retried with backoff, starting with `evidence` |
| `NotWritten` after `evidence` | none, the row stays `in_flight` | `begin_attempt`, then `perform`, in this pass |
| `Unknown` | `uncertain`, with a deadline of now + `uncertain_ttl` | advance |

A row passed over by `skip_through` or a reset while `in_flight` is left to the reconciler.

The order is always: the intent is committed, the attempt is committed (`begin_attempt`), the effect runs, the settlement is committed with the cursor. The cursor stays below a row that is `in_flight`, so a crash anywhere leaves either a row that replay will check for evidence or a finished one.

**Cause.** While `perform` runs, a kernel command sent from the same thread carries the ledger row as its cause ([`cardo-wire-v3.md`](cardo-wire-v3.md) §18). From another thread, pass it explicitly with `cardo_store::subscribe::cause`.

**Reconciler.** Every `reconcile_every`, between batches, the driver looks again at the rows it owns that are `uncertain`, and at those that are `in_flight` with an old incarnation or a seq at or below the cursor. Rows ahead of the cursor belong to the next batch. `status.uncertain.open` counts its `uncertain` rows. The pass calls `evidence` first:

- `Landed` completes the row.
- `NotWritten` commits `rearm` and `begin_attempt` in one transaction, then calls `perform`. `Landed` completes the row. `Unknown` makes it `uncertain` again with the deadline it already had. `NotWritten` leaves it `in_flight` for the next pass, without a deadline. This redo is out of order, and status counts it as `redone`.
- `Unknown` on an `in_flight` row makes it `uncertain`, with a new deadline.
- `Unknown` on an `uncertain` row changes nothing before its deadline. After it, the row expires, and the handler's `expired` runs in the same transaction.

The reconciler never repeats an effect only because time has passed. An intent whose evidence stays `Unknown` ends as landed or expired. Two cases don't end by themselves: a target that keeps answering `NotWritten` is performed again on every pass, and an intent that no longer deserializes fails with `invalid_intent` on every pass.

## 6. C7: retention

The calls are in `cardo_store::retention`:

- `fenced_bound(tx, source, incarnation, wanted) -> i64` is the lower of `wanted` and the fence (§3). Call it in the same write transaction as the delete, or it refuses `not_write_transaction`. A bound read in one transaction and used in another is a fence violation.
- `delete_chunked(conn, chunk, max_hold, |tx, chunk| -> usize) -> usize` runs the closure in repeated `BEGIN IMMEDIATE` transactions until one deletes fewer rows than its chunk. The closure does the delete. For a ledger it calls `fenced_bound`, deletes at most `chunk` rows at or below the bound, and moves the floor. When a transaction takes longer than `max_hold`, counting its wait for the lock, the next chunk is halved. The loop sleeps between chunks so that other writers get a turn. The connection must be in autocommit, or it refuses `in_transaction`.
- `vacuum_drain(conn, pages_per_step, max_steps) -> pages freed` repeats `PRAGMA incremental_vacuum(n)`. It does nothing unless `auto_vacuum = INCREMENTAL`.

The reference ledger's `prune_through` uses the first two. It does not vacuum.

## 7. S4 and S6: classes, registry, status

**The live class.** `KernelClient::subscribe` and `resume`, and the wire's `events.subscribe` on the kernel's own stream, are live: a bounded queue that ends with one `Lagged` on overflow. `cardo_store::SubscriptionClass { Live, Cursored }` names both classes, and discovery's ring entry carries `"class": "live"`.

**The registry.** A `SubscriptionRegistry` lists cursored subscriptions while their handles exist. One that failed stays listed until its handle is dropped. Clones share one registry. Pass one to `subscribe_db` or `subscribe_external`, and give it to the kernel with `CoreAdapter::subscriptions(registry)`. The kernel then lists the subscriptions in discovery and answers the read-only operation `subscriptions.status {consumer?}`. The managed store does this for you. The result's fields are in [`cardo-wire-v3.md`](cardo-wire-v3.md) §17.

A running subscription's `state` is one of:

| State | Meaning |
|---|---|
| `catching_up` | from the start or a reset, until the cursor reaches the head sampled then (`catch_up_target`) |
| `running` | handling a batch |
| `waiting` | caught up, waiting for the wake or the poll |
| `backoff` | retrying after `last_error` |
| `failed` | the driver stopped itself. `failure.code` is `reset_required` or `panicked`. |
| `stopped` | stopped by its handle |

`holds_fence` is true when this must-see consumer's cursor is the source's fence.

**Consumers that aren't running.** They can hold the fence too. Status shows them only for a source that is watched, and nothing is watched by default. Call `registry.watch_cursors(source, conn_factory)` once per source, with a read connection on its fence database. The registry's own thread reads the source's cursors every second (`SubscriptionRegistry::with_poll` changes it). A report then also holds:

- each cursor with no listed subscription, as a `dormant` entry;
- the fence of each watched source: the oldest must-see cursor at the current incarnation, its consumer, and whether that consumer is `running` (listed, even if it failed) or `dormant`.

A report reads only memory. The kernel's owner thread never reads the product's database for it.

## 8. S9: the shape providers will get

Not built: a module can't declare a cursored subscription. A client can follow a ledger over the wire instead ([`cardo-wire-v3.md`](cardo-wire-v3.md) §13).

## 9. Refusals and errors

`cardo_store::Error::code`:

| Code | Where |
|---|---|
| `schema_behind` | a C3, C4 or S2 call before its migration of `schema()` is applied |
| `schema_refused` | the schema check failed: the file is ahead of this binary, its migration ledger diverges, or SQLite failed during the check |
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

`just redproof-store` proves that the tests can fail. It builds `cardo-store` with the feature `redproof`, sets `CARDO_STORE_BREAK` to one break at a time, and expects that break's test in `crates/cardo-store/tests/` to go red. The feature is never enabled in a shipped build.

| Guard | Claim | Breaks |
|---|---|---|
| **F4** | The hub never announces an uncommitted row, and never announces out of order. | `announce_on_append` |
| **S1 kit** | Invariants 1 to 7, over the reference ledger. | `dense_scan`, `overscan` |
| **F0** | A cursored consumer never skips: across a burst, a stop and restart, a kill in the middle of a batch, and a prune racing a must-see registration. | `wake_only`, `stale_bound` |
| **F1** | A crash between effect and cursor redelivers, and the key stops a repeat. The test counts attempts, not effects. | `no_claim`, `clear_on_rearm`, `prune_by_floor_only`, `unqualified_floor` |
| **F3** | A changed incarnation, or a cursor below the floor, resets under the declared policy and never skips silently. | `ignore_incarnation` |

## 12. Not built

- A work queue for effects that can stall.
- A durable journal of the kernel's own change stream. The live class stays lossy.
- Cursored subscriptions declared by a module (§8).
- A wire operation for `skip_through`.
