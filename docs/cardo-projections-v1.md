# cardo projections v1: rebuildable graphs fed from a product store

Status: approved by Daedalus, 2026-10-19. Record: `architecture/contracts/cardo-projections-v1.yaml`.
Amended 2026-11-09 by `architecture/contracts/cardo-ingest-unit-isolation-v1.yaml`.

## 0. What this covers

cardo is the lattice programs grow on (`decisions.md`, first entry). A projection is the opening a product's own store grows into: a graph its feeds keep equal to that store.

A projection is a rebuildable graph that mirrors state a product keeps in its own store. Only ingest writes it, and a rebuild from the store equals the live graph. This spec owns the rules for:
- in-process Rust ingest workers (B1, §1);
- ledger-backed ingest (S5, §2), its resync passes (§2.1) and its reset (B3, §3);
- live-set sweeps (B4, §4);
- projection rules and the `bootstrapping` signal (B6, §5);
- the safe read-only open of a SQLite file another process owns (B7, §6), and readers outside the daemon (E4, §7).

It builds on ingest (`cardo-ingest-v1.md`), whose feed machinery is unchanged: coalescing, the scheduler, `ingest.status`, `ingest.settled`, the cursor-fenced commit, reset and `ingest_reset_loop`. The cursor rule, `LedgerSource`, the fence and must-see are `cardo-subscriptions-v1.md`. The wire shapes are `cardo-wire-v2.md` §13 (retired with protocol 2; kept at the `protocol-2` tag). The how-to is `cardo-app-guide.md` §9.8 and §10.

The praesidium kernel (`~/praesidium/praesidium-kernel`) is a product that serves a projection: its `praesidium` graph is `ingest_only`, fed by in-process workers.

## 1. B1: in-process ingest workers

`CoreAdapter::in_process_worker(provider, factory)` registers a provider whose calls are answered by a Rust `WorkerCall` (`cardo-runtime/src/core_adapter.rs`) instead of a process.

- `factory: Fn() -> Box<dyn WorkerCall> + Send + Sync`. The worker is created when the provider is enabled and replaced when it reloads, the same lifecycle as `CoreAdapter::worker(provider, config)`.
- The provider's operations are declared as usual (`ProviderDeclarations`, with `kind: ingest`), and the declaration is checked as for any provider.
- Ingest runs call the worker on a spawned thread, outside the owner (`start_run` in `core_adapter/ingest.rs`), so an in-process worker never runs on the owner thread. A panic in it ends the process with a reason (`fatal_on_panic`).
- **Timeout.** cardo can't kill a thread. An in-process worker must honour the `timeout` it is passed and return `worker_timeout` itself. A call that overruns is still awaited. `ingest.status`'s `current_run` is `{started_at_ms, running_ms, overrun}`, and `overrun` is true once the call has outlived the runtime's call timeout, so an overrun can be seen and never wedges the feed silently.

## 2. S5: ledger-backed ingest

`cardo_runtime::ingest::LedgerIngest<S: LedgerSource, P: Projector>` is a `WorkerCall` for one ingest operation. A product registers it with `in_process_worker`. It is the cursor rule of `cardo-subscriptions-v1.md` §5.1 run by the ingest scheduler: the cursor lives in the graph's `cardo.ingest_cursor` node (ingest v1's cursor boundary) instead of in C3, and every step past the bootstrap goes through `next_step`. So ledger-backed ingest has the same never-skip, coverage and reset semantics as a cursored subscription, implemented once.

```rust
pub trait Projector: Send {
    /// One page of the projection's current state, read at call time in its own short
    /// read transaction (B7). The first page also returns the ledger cursor `at` read in
    /// that same transaction. Later pages are fresh reads, never a held snapshot.
    fn bootstrap(&mut self, page: Option<Value>, limit: usize) -> Result<BootstrapPage, ProjectorError>;
    /// Steady state: rows after the cursor. Returns ingest edits and how many rows it handled (a prefix).
    fn apply(&mut self, rows: &[LedgerRow], limit: usize) -> Result<Applied, ProjectorError>;
}
pub struct BootstrapPage { pub edits: Vec<Value>, pub next: Option<Value>, pub at: Cursor }
pub struct Applied { pub edits: Vec<Value>, pub handled: usize }
```

`LedgerIngest::new(operation, source, projector)` reads with filter `{}` and 200 rows a read; `.filter(..)`, `.batch(..)` and `.idle_every(..)` change that. `apply` handles at least one row and at most all of them; anything else is the error `projector_result_invalid`. For a projector over an S2 ledger, `Ledger::position(conn)` reads `{incarnation, head}` inside the caller's transaction, for a bootstrap's `at`.

The cursor value stored in the graph is one of:
- `{"bootstrap": {"at": Cursor, "page": Value}}` while bootstrapping;
- `{"incarnation", "seq"}` afterwards.

A `call` maps onto ingest v1's result `{edits, cursor, more}`, or a reset (§3):

| Cursor | What the call does |
|---|---|
| none | `bootstrap(None)`. The result's cursor is `bootstrap{at, page: next}`, or `at` itself when there is no next page. `more` is true on every bootstrap page, the last included, so the replay from `at` starts at once rather than at the next wake or interval. |
| `bootstrap{…}` | `bootstrap(page)`: a fresh read of the next key range at call time. The stored cursor `at` is kept, and replay from it covers events since the first page. |
| `{incarnation, seq}` | `next_step`. `Rows` calls `apply`, and the cursor becomes the last handled row, or `through` when every row was handled; `more` is true when the batch was full or `apply` handled only a prefix. `Idle` advances the cursor to `through` at most once per `idle_every` (default 60 s, the default scheduler interval), so an idle filter doesn't commit on every wake; `more` is false. `Reset` and `Fail` answer a reset (§3). |

**Events name keys; the projector re-reads state.** For each row, `apply` re-reads the current state of the keys the row names, in a short read transaction on the product's store, and emits upserts of that state, or removes for keys that no longer exist. It never folds deltas. Three things follow:
- replaying a row is harmless;
- the overlap between a paged bootstrap and the first rows after `at` converges;
- a pruned or compacted row costs nothing, because the state it pointed at is read directly.

This is why a projector is never must-see and why its source can be in another file (`cardo-subscriptions-v1.md` §3).

**Filter.** A `LedgerIngest` reads under the one filter it is built with. A product that changes it changes the feed's config too, so attach resets the feed (`config_changed`); `filter_changed` can't arise from a stored ingest cursor.

**Wake.** `ingest::forward_wake(source, waker, (document_id, binding))` forwards the source's `Wake` to `ingest.wake` for that feed, on its own thread, through the runtime's `IngestWaker`. The scheduler interval is the safety net, as for every feed.

### 2.1 Resync passes: keys whose only event was deleted unread

Re-reading named keys covers replay, overlap and compaction. It does not cover a row the projector never read. An owner may delete rows above the floor, and a projector's source can't fence those deletes (its `fence_database` is `None`; `cardo-subscriptions-v1.md` §2.1 invariant 9). So a key whose only event was deleted before ingest read it is never named, and the live graph never learns of it.

The remedy is the projection's own state read, repeated:
- The runtime runs a **resync pass** every `resync_every_ms`, an option of `ingest.attach` (`cardo-wire-v2.md` §13 (retired with protocol 2; kept at the `protocol-2` tag)). The default is off, for sources that never delete above the floor. The praesidium kernel attaches its feeds with 10 min.
- A pass runs the same paged `bootstrap` as a fresh start, but against the live graph: no reset, no cursor change. A page call carries `resync: {page}`, and `LedgerIngest` answers it with `Projector::bootstrap`'s `{edits, next}`, ignoring `at`. Its upserts are idempotent.
- A feed that reports catch-up (§5) starts a pass only once it has caught up. While a pass runs, its pages alternate with the steady-state calls a wake or a full batch asks for, so neither starves. A reset or re-attach abandons the pass. Its state is in memory, so a restart starts the schedule over.
- The runtime records the `(type, key)` of every upsert the feed commits while the pass runs, by a page or by a step.
- The pass's last page commits, in its own batch, a `remove_by_key` for every node stamped with this feed's `source` that the pass didn't record, that the batch didn't touch, and that a sweep (§4) didn't already remove.
- Quarantined keys count as recorded. How quarantine is stored, cleared and committed with the cursor node is `cardo-ingest-v1.md` §3.3.

**Ordering: no page writes state older than what the feed has committed.** A feed's calls are serialized: ingest v1 §4 coalescing runs at most one run of a feed at a time, and a run's commit settles before the next run starts. Every page, whether bootstrap or resync, is read at its own call time, in its own read transaction, after every earlier commit of that feed. Every `apply` also re-reads state at its call time. So whichever of a page or an `apply` writes a key last also read it last, and the graph's value for every key is the newest value any of its runs has read. A resync pass never holds a snapshot across pages, and its pages carry no snapshot of their own.

After any pass that started after the last delete, the live graph equals a rebuild. Between passes, a key whose only event was deleted unread is missing for at most the resync interval plus one pass. A pass costs one bootstrap. `ingest.status` reports the last pass and its `added` and `removed` counts under `resync` (`cardo-wire-v2.md` §13 (retired with protocol 2; kept at the `protocol-2` tag)): `added` counts upserts of keys the graph didn't hold, and `removed` counts the last page's removes.

**A read-only source.** A projector over another process's store reads it through B7's open (§6), and its `LedgerSource` answers `fence_database() -> None`. The how-to is `cardo-app-guide.md` §9.8.

## 3. B3: reset

A reset is ingest v1's reset, unchanged. A reset answer from the worker makes the runtime remove the cursor node and every node stamped with the feed's `source`, in one commit (`reset_commit` in `core_adapter/ingest.rs`). The feed then bootstraps from a null cursor. `ingest_reset_loop` still refuses a second reset right after one.

`LedgerIngest` answers `{"reset": true, "reason": "<reason>"}` when `next_step` returns `Reset` or `Fail`. The reason is `next_step`'s:
- `incarnation_changed`;
- `below_floor`;
- `ahead_of_head`.

The runtime accepts that and the bare `{"reset": true}` of ingest v1's programs. A projector has no `on_reset` choice: its reset is always a rebuild from state. `ingest.status` reports `last_reset_reason`: the provider's reason, `provider` when it gave none, or `config_changed` when an attach reset the feed.

## 4. B4: live-set sweeps

A projection's live set can be defined by time: a node is a member until a moment passes, not only until an event removes it. The projector can't express that with removes alone.

- **Declaration.** An observation node type may declare `live_until: "<domain attribute>"`. The attribute holds an RFC 3339 time, or `null` for "live until removed". The projector computes it.
- **In every ingest commit of a feed**, the runtime does two things in the same batch as the upserts:
  - it adds `remove_by_key` for every node of a `live_until` type, stamped with this feed's `source`, whose `live_until` is at or before now;
  - it **turns** any upsert in the batch whose `live_until` has already passed into a `remove_by_key` for that key. Dropping it would leave an older live version of the node in place (for example `live_until: null`), so the conversion is what makes the batch's last word for that key "gone".

  An expired node therefore leaves in the same receipt as everything else, whether its expiry came from time or from the change being applied, and an old row replayed during catch-up never re-adds a dead node.
- **The batch's word wins.** A sweep never removes a key the batch itself upserts or removes, after an expired upsert's conversion.
- **A feed removes only what it holds.** A `remove_by_key`, explicit or from expiry, for a key whose node another feed stamped is dropped from the batch.
- **Sweeps without events.** For each feed with `live_until` types, the runtime keeps the earliest pending `live_until`, recomputed after every settled run, attach and reset. When the poll tick passes it by the runtime's clock, the tick wakes the feed, subject to its backoff. A run whose provider returns no edits still commits when the sweep has removes.
- **The clock** is injectable (`CoreAdapter::with_clock`; `cardo_runtime::clock` holds the `Clock` type and the RFC 3339 parse and format), so a test can compare at a fixed time.
- **Latest version per key** needs nothing new: an upsert on a natural key replaces the older node.

## 5. B6: projection rules and `bootstrapping`

**Only ingest writes a projection.** `document.open` takes `ingest_only: true`, which requires `rebuildable: true`. Every command to an `ingest_only` graph but `ids.provision` and an `effect: read` operation is refused `projection_read_only` before it stages, so the refusal names the rule rather than the write's own shape. A rebuildable graph that product operations also write is not opened `ingest_only`.

**Node ids are scoped to one host incarnation.** A `durability: none` (rebuildable) graph mints its node ids again when it rebuilds, so after a restart the same id can name a different node. A consumer that persists a reference across incarnations keys it on the type's declared `natural_key` and re-resolves after an incarnation change: a changed `host_incarnation` (wire v2 §3.5), or any reconnect where it did not record the incarnation the id was read in.

**A mirrored fact changes through the owner's op.** A product operation on a projection is a call to the owner of the store, `fences_on: none`, which writes the store. The change comes back through ingest. No transaction spans a store and a graph (ingest v1 §1.1).

**`bootstrapping`**:
- **Catch-up is an explicit report, not batch size.** An ingest operation may declare `reports_catch_up: true`. Its result then carries `caught_up: bool`, and the runtime trusts nothing else; `more` keeps its scheduling meaning only. `LedgerIngest` declares it and answers as follows:
  - **After a fresh start or reset**, it answers `caught_up: true` on the call that commits the last bootstrap page. That page's state snapshot is current as of its cursor `at`, so nothing before `at` is unread.
  - **After resuming from a stored ledger cursor**, the runtime passes `catch_up: {target}` on every call until the feed answers `caught_up: true` after a committed (or unchanged) run. `LedgerIngest` samples `{incarnation, head}` on the first replay call after the attach, when `target` is `null`, and reports it as `catch_up_target`; the runtime keeps the first one until the next attach or reset. `LedgerIngest` answers `caught_up: true` on the first call whose committed cursor is at or past that target, so a continuously busy source still finishes. A prefix-only `apply` leaves the cursor before the target and keeps `caught_up: false`. While catching up, an idle read that reaches the target advances the cursor despite `idle_every`, so the throttle can't hold the flag.
- **The flag.** A rebuildable graph has a `bootstrapping` flag once it has a feed and every feed declares `reports_catch_up`. An `ingest_only` graph has it also from its open, and whenever it has no feed; it is then true.
  - It is true after an attach or a reset.
  - It becomes false when every feed has answered `caught_up: true` since its last attach or reset.

  A graph with a feed that doesn't declare `reports_catch_up` carries no flag, and its readiness stays product-defined. Where the flag is carried on the wire is `cardo-wire-v2.md` §13 (retired with protocol 2; kept at the `protocol-2` tag).
- **Every change of the flag is an event**, in either direction: `document.bootstrapping {document_id, bootstrapping}` on the stream. The open of an `ingest_only` graph emits `{true}`. An attach that turns a ready graph back to bootstrapping emits it at the attach, so a mount never holds a stale `false`. A change to "no flag" emits nothing.
- **A host's ready line means accepting.** It is printed after the bind and never waits for bootstrap, so a host supervisor's start timeout can't kill a kernel that is still rebuilding. The how-to is `cardo-app-guide.md` §3.1.

## 6. B7: safe read-only open of a foreign SQLite

`cardo_store::foreign::open_readonly(state_root, relative, opts) -> Result<ReadOnlyStore, ForeignError>`:
1. **Locate through the state root.** `relative` is a path under the product's declared `state_root`. An absolute path or a `..` component is refused (`foreign_path_invalid`). cardo never searches for or guesses a filename.
2. **Never create.** A missing file is refused (`store_missing`), and so is a zero-length file (`store_empty`). The check happens before the open, and the open flags can't create a file either.
3. **Open read-only, as a URI.** The flags are `SQLITE_OPEN_READ_ONLY | SQLITE_OPEN_URI | SQLITE_OPEN_NO_MUTEX`, and the name is `file:<percent-encoded absolute path>?mode=ro`. A bare path with `?mode=ro` and no URI flag makes SQLite create a file literally named that.
4. **Short reads.** `ReadOnlyStore::read(|tx| -> T)` runs one deferred read transaction and ends it when the closure returns. `T` is owned, so rows are copied out. `opts.max_read` (default 250 ms) bounds SQLite execution through a progress handler, and a read that ran past it answers `read_overrun`, even if the closure returned a value, and is counted in `ReadOnlyStore::status()`. cardo can't preempt Rust code that holds the transaction between statements, so the promise is that **SQLite execution is bounded and every overrun is reported**, not that the snapshot is never held longer. `busy_timeout` is short (default 50 ms), because a read-only reader in WAL mode doesn't wait on writers.
5. **Test isolation.** `opts.isolation` is either `Production` or `Test`. Under `Test`, `open_readonly` refuses (`live_root_refused`) any `state_root` that isn't under the process's temp directory or one of `opts.fixture_dirs`. Every fixture uses `Test`, so a test pointed at a live state root fails before it opens anything.

## 7. E4: readers outside the daemon

A product's store may be opened read-only by other processes. Each of them uses B7's open, or follows the same rules: cardo never takes a write lock on a store it doesn't own, and a reader copies rows out inside the read and processes them after the transaction ends. A product that runs `PRAGMA wal_checkpoint(TRUNCATE)` must expect readers; bounded reads keep the checkpoint from waiting long, and cardo makes no other promise. The how-to is `cardo-app-guide.md` §4.

## 8. Guards

| Guard | Claim | Where graded |
|---|---|---|
| **F2** | A rebuilt projection equals the live one, including after a resync pass for a key whose only event was deleted unread, and with a key updated between a pass's pages. | wire class `rebuild_live`, `cardo-wire-v2.md` §13 (retired with protocol 2; kept at the `protocol-2` tag) |
| **Ingest class, extended** | A Rust feed that resumes after a restart loses no fact, and resumes rather than resets. | wire class `ingest_ledger` in `conformance/wire_suite.py`, which owns its host as `durable` does; its break is the `break_proxy.py` mode `drop_cursor_write`. The runtime-level test is `crates/cardo-proof/tests/ledger_ingest.rs` |
| **B6** | `bootstrapping` is true until every feed reports catch-up, then false, and each transition is an event. | wire class `bootstrapping`, `cardo-wire-v2.md` §13 (retired with protocol 2; kept at the `protocol-2` tag) |
| **B7** | Missing and zero-length files are refused and never created, a long read is bounded, and a live root is refused under test isolation. | `crates/cardo-store/tests/foreign.rs`; break `creating_open` in cardo-store's `redproof` feature |

The wire classes' break modes, and the `redproof` features of cardo-runtime and cardo-proof that hold the host breaks, are in `cardo-wire-v2.md` §13 (retired with protocol 2; kept at the `protocol-2` tag).

## 9. The cardo-proof seat model

The wire classes of §8 serve `cardo-proof serve --ledger PATH [--clock FILE]`, which projects a seat model in that file (`crates/cardo-proof/src/seats.rs`) through a `LedgerIngest` feed over an S2 ledger:
- tables `proof_seats` and `proof_runtimes`, ledger `seats`, provider `proofseat`. `proofseat.project` declares `reports_catch_up`, and both seat types declare `live_until`.
- A runtime sits under its seat in `proofseat.lineage` and holds a `seat_ref` reference with `on_delete: cascade`, both upserted as key-addressed targets (ingest v1 §2.1.1), so `remove` appends one row naming the seat only. A seat's runtimes share its `live_until`, so a seat's change also names its runtimes. The bootstrap reads only the live set at the clock's now.
- It is written by `cardo-proof seats --ledger PATH put SEAT STATUS [LIVE_UNTIL] | runtime | runtime-first | remove | bulk | delete SEQ | compact SEQ | prune SEQ`.
- `--clock FILE` reads now from FILE, for both the runtime and the seat model's projector.

## 10. Not built

- Federation rows for other nodes (G12).
- A generic live predicate language: `live_until` is a time, and the projector computes it.
