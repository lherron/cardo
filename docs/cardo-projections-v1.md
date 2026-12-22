# cardo projections v1: rebuildable graphs fed from a product store

A projection is a graph that mirrors state a product keeps in its own store. Only ingest writes it, and rebuilding it from the store gives the same graph as the live one.

## 0. What this covers

This spec owns the rules below. Code comments, tests and other documents use the short names in the first column.

| Name | Subject | Section |
|---|---|---|
| B1 | in-process ingest workers in Rust | §1 |
| S5 | ledger-backed ingest, and its resync passes | §2, §2.1 |
| B3 | reset | §3 |
| B4 | live-set sweeps | §4 |
| B6 | the rules of a projection, and `bootstrapping` | §5 |
| B7 | opening another process's SQLite file read-only | §6 |
| E4 | readers outside the kernel process | §7 |

It builds on these documents:
- `cardo-ingest-v1.md`: feeds, runs, the cursor node, coalescing, the scheduler, status and events.
- `cardo-subscriptions-v1.md`: ledgers, `LedgerSource`, cursors and the retention fence.
- `cardo-wire-v3.md` §19–§22: the same behaviour on the socket, and how it is graded.
- `cardo-app-guide.md` §9.8 and §10: how to build one.

Terms are defined in `cardo-lattice-v1.md` §1.

## 1. In-process ingest workers

`CoreAdapter::in_process_worker(provider, factory)` registers a provider whose calls are answered by a Rust `WorkerCall` instead of a process.

- `factory` is `Fn() -> Box<dyn WorkerCall> + Send + Sync`. The worker is created when the provider is enabled and replaced when it reloads, as with `CoreAdapter::worker`.
- The provider declares its operations as any provider does (`ProviderDeclarations`, with `kind: ingest`), and the declaration gets the same checks.
- Ingest runs call the worker on a spawned thread. The factory, and a worker's own `migrate` if it has one, run on the owner thread. A panic in the worker ends the process with a reason.
- **Timeout.** cardo cannot kill a thread. The worker must honour the `timeout` it is passed and return `worker_timeout` itself. A call that overruns is still awaited, and `ingest.status` shows it as `current_run.overrun` (ingest §7).

## 2. Ledger-backed ingest

`cardo_runtime::ingest::LedgerIngest<S: LedgerSource, P: Projector>` is a `WorkerCall` for one ingest operation. A product registers it with `in_process_worker`.

It applies the cursor rule of `cardo-subscriptions-v1.md` §5.1 under the ingest scheduler. The cursor lives in the graph's cursor node (ingest §3.2). Every step past the bootstrap goes through `next_step`, so ledger-backed ingest has the same never-skip, coverage and reset rules as a cursored subscription.

```rust
pub trait Projector: Send {
    /// One page of the projection's current state, read at call time in its own short
    /// read transaction. The first page also returns the ledger cursor `at` read in
    /// that same transaction. Later pages are fresh reads, never a held snapshot.
    fn bootstrap(&mut self, page: Option<Value>, limit: usize) -> Result<BootstrapPage, ProjectorError>;
    /// Steady state: rows after the cursor. Returns ingest edits and how many rows it handled (a prefix).
    fn apply(&mut self, rows: &[LedgerRow], limit: usize) -> Result<Applied, ProjectorError>;
}
pub struct BootstrapPage { pub edits: Vec<Value>, pub next: Option<Value>, pub at: Cursor }
pub struct Applied { pub edits: Vec<Value>, pub handled: usize }
```

`LedgerIngest::new(operation, source, projector)` reads with filter `{}`, 200 rows at a time. `.filter(..)`, `.batch(..)` and `.idle_every(..)` change that. `apply` must handle at least one row and at most all of them; anything else is the error `projector_result_invalid`. With cardo's own ledger, `Ledger::position(conn)` reads `{incarnation, head}` inside the caller's transaction, which is what a bootstrap's `at` needs.

The stored cursor is `{"bootstrap": {"at": Cursor, "page": Value}}` while bootstrapping, and `{"incarnation", "seq"}` afterwards. Any other stored value, such as one an earlier version wrote, answers a reset (§3). Each call answers as follows:

| Cursor | What the call does |
|---|---|
| none | `bootstrap(None)`. The new cursor is `bootstrap{at, page: next}`, or `at` when there is no next page. |
| `bootstrap{…}` | `bootstrap(page)`: a fresh read of the next key range. The stored `at` is kept, so replay from it covers every event since the first page. |
| `{incarnation, seq}` | `next_step`, below. |

`more` is true on every bootstrap page, the last included, so the replay from `at` starts at once.

`next_step` returns one of:
- `Rows`: calls `apply`. The cursor becomes the last handled row, or `through` when every row was handled. `more` is true when the batch was full or `apply` handled only a prefix.
- `Idle`: advances the cursor to `through` at most once per `idle_every` (default 60 s), so an idle filter does not commit on every wake. `more` is false.
- `Reset` or `Fail`: answers a reset (§3).

**Events name keys; the projector re-reads state.** For each row, `apply` reads the current state of the keys the row names, in a short read transaction on the product's store. It emits upserts of that state, and removes for keys that no longer exist. It never folds deltas. So:
- replaying a row is harmless;
- the overlap between a paged bootstrap and the first rows after `at` converges;
- a pruned or compacted row costs nothing, because the state it pointed at is read directly.

This is why a projector is never a must-see consumer and why its source can be in another file (`cardo-subscriptions-v1.md` §3).

**Filter.** A `LedgerIngest` reads under the one filter it is built with. A product that changes the filter must change the feed's config too, so that attach resets the feed.

**Wake.** `ingest::forward_wake(source, waker, (graph, binding))` forwards the source's `Wake` to the feed on its own thread, through an `IngestWaker` (ingest §4).

### 2.1 Resync passes: keys whose only event was deleted unread

Re-reading named keys does not cover a row the projector never read. A store's owner may delete rows above the floor, and a source over another process's store cannot fence those deletes: its `fence_database` is `None` (`cardo-subscriptions-v1.md` §2.1, invariant 9). A key whose only event was deleted before ingest read it is never named.

A **resync pass** repairs this by reading the whole projection again:
- The runtime starts a pass `resync_every_ms` after attach and after each completed pass. The interval is an option of `ingest.attach` (ingest §3.2). It is off by default; a source that never deletes above the floor does not need it.
- A pass runs the same paged `bootstrap` as a fresh start, against the live graph, with no reset and no cursor change. A page call carries `resync: {page}`, and `LedgerIngest` answers it with the page's `{edits, next}`, ignoring `at`.
- A feed that reports catch-up (§5) starts a pass only once it has caught up.
- While a pass runs, its pages alternate with the steady-state calls a wake or a full batch asks for, so neither starves.
- A reset or a re-attach abandons the pass. Its state is in memory, so a restart starts the schedule over.
- The runtime records the `(type, key)` of every upsert the feed commits while the pass runs. Quarantined keys count as recorded (ingest §3.3).
- The last page also commits a `remove_by_key` for every node stamped with this feed that the pass did not record, that the batch did not touch, and that a sweep (§4) did not already remove.

**No page writes state older than what the feed has committed.** A feed's calls run one after another, and a run settles before the next starts. A re-attach drops the answer of the call it replaced. Every page and every `apply` reads the store at its own call time, in its own read transaction. So whichever writes a key last also read it last.

A pass started after the last unread delete repairs the missing key or removes the obsolete node, unless that key's edits are refused and quarantined. A pass costs one bootstrap. Catch-up and retry backoff can delay it beyond the interval. `ingest.status` reports the last pass under `resync`: `added` counts upserts during the pass of keys the feed did not hold, and `removed` counts the nodes the last page removed because the pass had not recorded them.

## 3. Reset

What a reset removes is in ingest §3.2. `ingest_reset_loop` refuses a second reset right after one.

`LedgerIngest` answers `{"reset": true, "reason": "<reason>"}` when `next_step` returns `Reset` or `Fail`, with the reason `incarnation_changed`, `below_floor` or `ahead_of_head`. It also does so for a stored cursor it cannot read, with the reason `cursor_invalid`. A projector cannot choose what a reset does: it is always a rebuild from state. `ingest.status` reports the reason as `last_reset_reason` (ingest §7).

## 4. Live-set sweeps

A node can belong to a projection only until some moment passes. A projector cannot express that with removes alone, because no event arrives at that moment.

- **Declaration.** An observation node type may declare `live_until: "<domain attribute>"`. The attribute holds an RFC 3339 time, or `null` for "live until removed". The projector computes it.
- **In every ingest commit of a feed**, in the same batch as the upserts, the runtime:
  - adds a `remove_by_key` for every node of a `live_until` type, stamped with this feed, whose time is at or before now;
  - turns any upsert whose `live_until` has already passed into a `remove_by_key` for that key. Dropping the upsert instead would leave an older live version of the node in place.
- **The batch's word wins.** A sweep never removes a key the batch itself upserts or removes, once expired upserts are converted.
- **A feed removes only what it holds.** A `remove_by_key`, explicit or from expiry, for a node another feed stamped is dropped from the batch.
- **Sweeps without events.** For each feed with `live_until` types, the runtime keeps the earliest pending time, recomputed after every settled run, attach and reset. When that time passes, the feed runs, subject to its backoff. A run whose provider returns no edits still commits when the sweep has removes.
- **The clock** can be replaced with `CoreAdapter::with_clock`, so a test can use a fixed time. `cardo_runtime::clock` holds the `Clock` type and the RFC 3339 parse and format.

## 5. Projection rules and `bootstrapping`

**Only ingest writes a projection.** `graph.open` takes `ingest_only: true`, which requires `rebuildable: true`. Any other write operation, undo and redo included, is refused `projection_read_only` before staging. A declared type migration still rewrites its nodes (core semantics §3.2), and the open itself may supply initial content. Reads and `ids.provision` still answer. A rebuildable graph that product operations also write is opened with `ingest_only: false`.

**Node ids are scoped to one kernel incarnation.** A graph with durability `none` mints its node ids again when it rebuilds, so after a restart the same id can name a different node. A consumer that keeps a reference across incarnations keys it on the type's `natural_key`. It re-resolves when `host_incarnation` changes (`cardo-wire-v3.md` §12), and after any reconnect where it did not record the incarnation the id was read in.

**A mirrored fact changes through the owner's op.** A product operation that changes a projected fact is unfenced (`fences_on: none`) and writes the store. The change comes back through ingest. No transaction spans a store and a graph.

**Catch-up is an explicit report.** An ingest operation may declare `reports_catch_up: true`. Its result then carries `caught_up: bool`. The runtime uses nothing else to decide; `more` only schedules. A product that uses `LedgerIngest` puts the declaration on its operation, and `LedgerIngest` answers as follows:
- **After a fresh start or a reset**, it answers `caught_up: true` on the call that returns the last bootstrap page. The next run replays changes after the first page's `at`.
- **After resuming from a stored ledger cursor**, the runtime passes `catch_up: {target}` on every call until the feed answers `caught_up: true` in a run that commits or settles unchanged.
  - On the first such call `target` is `null`. `LedgerIngest` samples the ledger's incarnation and head, and reports them as `catch_up_target: {incarnation, seq}`. The runtime keeps the first one until the next attach or reset.
  - It answers `caught_up: true` on the first call whose cursor is at or past the target, so a source that never goes quiet still finishes. An `apply` that handles only a prefix can leave the cursor before the target, which keeps `caught_up: false`.
  - While catching up, an idle read that reaches the target advances the cursor whatever `idle_every` says.

**`bootstrapping`** tells a reader whether a rebuildable graph is still filling:
- A graph has the flag when it has at least one feed and every feed declares `reports_catch_up`. An `ingest_only` graph also has it while it has no feed, from its open on, and it is then true.
- The flag is true after an attach or a reset. It becomes false when every feed has answered `caught_up: true` since its last attach or reset.
- A graph with a feed that does not declare `reports_catch_up` has no flag. The product then defines readiness.
- Every change of the flag, in either direction, is a `graph.bootstrapping` event with `detail: {graph, bootstrapping}`. The open of an `ingest_only` graph emits `true`. An attach that turns a ready graph back emits `true` at the attach. A change to "no flag" emits nothing.

**A ready line means accepting.** A kernel prints it after the socket is bound and does not wait for bootstrap, so a supervisor's start timeout cannot kill a kernel that is still rebuilding (`cardo-app-guide.md` §3.1).

## 6. Opening another process's SQLite file

`cardo_store::foreign::open_readonly(state_root, relative, opts) -> Result<ReadOnlyStore, ForeignError>`:
1. **Locates the file through the state root.** `relative` is a path under the product's declared `state_root`. An absolute path or a `..` component is refused `foreign_path_invalid`. cardo never searches for or guesses a filename.
2. **Never creates it.** A missing file is refused `store_missing` and a zero-length file `store_empty`, before the open. The open flags cannot create a file either.
3. **Opens it read-only, as a URI.** The flags are `SQLITE_OPEN_READ_ONLY | SQLITE_OPEN_URI | SQLITE_OPEN_NO_MUTEX`, and the name is `file:<percent-encoded absolute path>?mode=ro`. Without the URI flag, SQLite takes `?mode=ro` as part of the filename and can create a file with that name.
4. **Keeps reads short.** `ReadOnlyStore::read(|tx| -> T)` runs one deferred read transaction and ends it when the closure returns. `T` is owned, so rows are copied out.
   - `opts.max_read` (default 250 ms) bounds SQLite execution. A read that ran past it answers `read_overrun`, even if the closure returned a value, and is counted in `ReadOnlyStore::status()`.
   - cardo cannot interrupt Rust code that holds the transaction between statements. SQLite execution is bounded and every overrun is reported, but a snapshot can be held longer.
   - `busy_timeout` defaults to 50 ms.
5. **Isolates tests.** `opts.isolation` is `Production` or `Test`. Under `Test`, a `state_root` that is not under the process's temp directory or one of `opts.fixture_dirs` is refused `live_root_refused`. The default is `Production`. Open fixtures with `Test` (`OpenOptions::test()`), so a test pointed at live data fails before it opens anything.

## 7. Readers outside the kernel process

Other processes may open a product's store read-only. Each uses §6's open or follows the same rules: cardo never takes a write lock on a store it does not own, and a reader copies rows out and processes them after the transaction ends. A product that runs `PRAGMA wal_checkpoint(TRUNCATE)` must expect readers. Bounded reads keep the checkpoint from waiting long; cardo promises nothing more. The how-to is `cardo-app-guide.md` §4.

## 8. Guards

| Guard | Claim | Where graded |
|---|---|---|
| **F2** | A rebuilt projection equals the live one, including after a resync pass for a key whose only event was deleted unread, and with a key updated between a pass's pages. | wire class `rebuild_live`, `cardo-wire-v3.md` §21 |
| **Ingest class, extended** | A Rust feed that resumes after a restart loses no fact and keeps its cursor. | wire class `ingest_ledger`, `cardo-wire-v3.md` §20; `crates/cardo-proof/tests/ledger_ingest.rs` in process |
| **B6** | `bootstrapping` is true until every feed reports catch-up, then false, and each transition is an event. | wire class `bootstrapping`, `cardo-wire-v3.md` §22 |
| **B7** | Missing and zero-length files are refused and never created, a long read is bounded, and a live root is refused under test isolation. | `crates/cardo-store/tests/foreign.rs`; break `creating_open` in cardo-store's `redproof` feature |

The wire classes are in `conformance/wire_projections.py` and run through `conformance/wire_suite.py`. Each has a way to break the kernel on purpose, which shows the check can fail; those modes are in `cardo-wire-v3.md` §20–§22.

## 9. The cardo-proof seat model

`cardo-proof` is the reference kernel the wire classes run against. `cardo-proof serve --ledger PATH [--clock FILE]` projects a small model of seats and their runtimes (`crates/cardo-proof/src/seats.rs`) through a `LedgerIngest` feed over cardo's own ledger:
- Its tables are `proof_seats` and `proof_runtimes`, its ledger is `seats` and its provider is `proofseat`. The operation `proofseat.project` declares `reports_catch_up`, and both node types declare `live_until`.
- A runtime sits under its seat in the hierarchy `proofseat.lineage` and holds a `seat_ref` reference with `on_delete: cascade`. Both are upserted as key-addressed targets (ingest §2.1.1), so `remove` appends one row that names only the seat.
- A seat's runtimes share its `live_until`, so a seat's change also names its runtimes. The bootstrap reads only what is live at the clock's now.
- `cardo-proof seats --ledger PATH put SEAT STATUS [LIVE_UNTIL] | runtime | runtime-first | remove | bulk | delete SEQ | compact SEQ | prune SEQ` writes the store.
- `--clock FILE` reads now from FILE, for both the runtime and the projector.

## 10. Not built

- A generic live predicate: `live_until` is a time, and the projector computes it.
- Rows from other machines.
