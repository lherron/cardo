# cardo projections v1: rebuildable documents fed from a product store

> Amendment 2026-11-02 (P-00919, T-12361; kernel record r1.9): HRC’s projection moved to the praesidium kernel, document `praesidium`, with `seat`, `runtime` and `generation` types at `~/praesidium/var/run/praesidium/kernel.sock`. Earlier HRC document and process descriptions below are historical. A5 is closed (T-11426, 9cc10d1); `bench/hrc_a5.py` is retired. Live conformance: `python3 conformance/wire_suite.py --target praesidium --workdir DIR`.

Status: **APPROVED r2.1** by Daedalus (EN-32454, 2026-10-19; record `architecture/contracts/cardo-projections-v1.yaml`, pinned to f5c7fcc). Author clod@cardo:primary. Spec 1 is APPROVED r3.1 (EN-32431, 4e0fa76). r2 answers Daedalus's REJECT (EN-32440), flaws F1–F6: resync passes for keys whose events were deleted unread (§2.1), expired upserts become removes (§4), catch-up is an explicit target rather than `more` (§5), both bootstrapping transitions are events (§5), `max_read` is promised only for what SQLite can bound (§6), and B7's red proof uses an open that really creates (§8). r2.1 states the page-ordering contract that makes resync convergent (§2.1, EN-32447). Task T-11416, campaign `cardo/pre-hrc` (P-00863). This is spec 2 of `docs/explorations/pre-hrc-cardo-gaps.md` (§9 item 4): items S5, B1, B3, B4, B6, B7 and E4, with guard F2. It amends `docs/cardo-ingest-v1.md` and builds on spec 1 (`docs/cardo-subscriptions-v1.md`: `LedgerSource`, `next_step`, S2) and on the restart contract (`docs/explorations/restart-contract.md` R1–R3).

## 0. Why and scope

HRC's stage-1 shadow projector (hrc-rust-migration.md §3) is a Rust `hrc-kernel`. It reads `state.sqlite` read-only and serves one rebuildable document, `hrc`, which holds the node types `hrc.seat`, `hrc.runtime` and `hrc.project`; loggia mounts it as `<mount>:hrc` (ecosystem contract r5.1 §7). Today ingest runs only through a process worker (`cardo-execution/src/worker.rs`). There is no generic "still bootstrapping" signal, a live set can't shrink with time, and nothing makes a read-only open of another product's database safe.

In scope:
- an in-process Rust ingest worker (B1);
- ledger-backed ingest that uses spec 1's cursor rule (S5);
- reset carried over (B3);
- live-set sweeps (B4);
- projection rules and the `bootstrapping` signal (B6, R1–R3);
- safe read-only open of a foreign SQLite (B7);
- the outside-readers rule (E4);
- the rebuild-equals-live guard (F2).

Out of scope:
- HRC's projector itself, which is HRC's stage 1;
- A5 measurements;
- the HrcProfile (F7);
- S7 durable wire replay.

Nothing in ingest v1's binding machinery changes. Coalescing, the scheduler, `ingest.status`, `ingest.settled`, the cursor-fenced commit, reset and `ingest_reset_loop` (`core_adapter/ingest.rs:123-790`) all stay as they are. This spec adds a worker kind, a ledger-backed ingest worker, and three additions to the commit and read path.

## 1. B1: in-process ingest workers

`CoreAdapter::in_process_worker(provider, factory)` registers a provider whose calls are answered by a Rust `WorkerCall` (`core_adapter.rs:32-43`) instead of a process.

- `factory: Fn() -> Box<dyn WorkerCall> + Send + Sync`. The worker is created when the provider is enabled and replaced when it reloads, the same lifecycle as `worker(provider, config)` (`core_adapter.rs:273-291`).
- The provider's operations are declared as usual (`ProviderDeclarations`, with `kind: ingest`), and the declaration is checked as for any provider.
- Ingest runs already call the worker on a spawned thread, outside the owner (`start_run`, `core_adapter/ingest.rs:466-543`), so an in-process worker never runs on the owner thread. A panic in it ends the process with a reason (`fatal_on_panic`, A2).
- **Timeout.** cardo can't kill a thread. An in-process worker must honour the `timeout` it is passed and return `worker_timeout` itself. A call that overruns is still awaited. Status shows the binding running, with `running_since`, so an overrun can be seen and never wedges the binding silently.

## 2. S5: ledger-backed ingest

`cardo_runtime::ingest::LedgerIngest<S: LedgerSource, P: Projector>` is a `WorkerCall` for one ingest operation. A product registers it with `in_process_worker`. It is spec 1's cursor rule run by the ingest scheduler: the cursor lives in the document's `cardo.ingest_cursor` node (ingest v1's cursor boundary) instead of in C3, and every step goes through `next_step` (spec 1 §5.1). So ingest on S3 has the same never-skip, coverage and reset semantics as a cursored subscription, implemented once.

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

The cursor value stored in the document is one of:
- `{"bootstrap": {"at": Cursor, "page": Value}}` while bootstrapping;
- `{"incarnation", "seq"}` afterwards.

A `call` maps onto ingest v1's result `{edits, cursor, more}`, or `{"reset": true}`:

| Cursor | What the call does |
|---|---|
| none | `bootstrap(None)`. The result's cursor is `bootstrap{at, page: next}`, or `at` itself when there is no next page. `more` is true while pages remain. |
| `bootstrap{…}` | `bootstrap(page)`: a fresh read of the next key range at call time. The stored cursor `at` is kept, and replay from it covers events since the first page. |
| `{incarnation, seq}` | `next_step`. `Rows` calls `apply`, and the cursor becomes the last handled row, or `through` when every row was handled. `Idle` advances the cursor to `through`, at most once per scheduler interval, so an idle filter doesn't commit on every wake. `Reset` and `Fail` answer `{"reset": true}` (§3). `more` is true when the batch was full. |

**Events name keys; the projector re-reads state.** For each row, `apply` re-reads the current state of the keys the row names (a seat and a runtime), in a short read transaction on the product's store, and emits upserts of that state, or removes for keys that no longer exist. It never folds deltas. Three things follow:
- replaying a row is harmless;
- the overlap between a paged bootstrap and the first rows after `at` converges;
- a pruned or compacted row costs nothing, because the state it pointed at is read directly.

This is why a projector is never must-see (spec 1 §3) and why its source can be in another file.

### 2.1 Resync passes: keys whose only event was deleted unread

Re-reading named keys covers replay, overlap and compaction. It does not cover a row the projector never read. Spec 1 lets an owner delete rows above the floor, and a projector's source can't fence those deletes (its `fence_database` is `None`). So a key whose only event was deleted before ingest read it is never named, and the live document never learns of it. HRC's interior prunes make this real for a projector that was down long enough.

The remedy is the projection's own state read, repeated:
- `LedgerIngest` runs a **resync pass** every `resync_every`, declared per binding. HRC's projector uses 10 min; the default is off, for sources that never delete above the floor.
- A pass runs the same paged `bootstrap` as a fresh start, but against the live document: no reset, no cursor change. Its upserts are idempotent.
- The runtime records the keys each page upserts. Keys that `apply` upserts during the pass count too. Quarantined keys also count as recorded for the unrecorded sweep, preserving their last committed state when an edit refuses (ingest v1 §3.3, `cardo.ingest-unit-isolation-v1`).
- The pass's last page commits, in its own batch, a `remove_by_key` for every node stamped with this binding's `source` that the pass didn't record. An entry clears only when its own node's edit commits, or at pass end when it was not re-emitted and has no document node. Successful recovery of a former unit neighbour never clears it.
- Every Page that changes quarantine puts the cursor node in that same commit, with the cursor value unchanged, under its existing cursor-node fence. A metadata-only last Page still commits that put. A quarantined node may remain stale beyond the normal repair interval until a later touch or pass successfully settles it.

**Ordering: no page writes state older than what the binding has committed.** A binding's calls are serialized: ingest v1 §4 coalescing runs at most one run of a binding at a time, and a run's commit settles before the next run starts. Every page, whether bootstrap or resync, is read at its own call time, in its own read transaction, after every earlier commit of that binding. Every `apply` also re-reads state at its call time. So whichever of a page or an `apply` writes a key last also read it last, and the document's value for every key is the newest value any of its runs has read. A resync pass never holds a snapshot across pages, and its pages carry no snapshot of their own.

After any pass that started after the last delete, the live document equals a rebuild. Between passes, a key whose only event was deleted unread is missing for at most `resync_every` plus one pass. A pass costs one bootstrap: for HRC that is about a hundred seats and their runtimes in one short read. `ingest.status` reports `last_resync_at` and the counts the pass added and removed. F2 is graded after a pass (§8).

**The source is read-only.** HRC's projector implements `LedgerSource` over `hrc_events` through B7's open (§6). `fence_database()` is `None`, and its wake is the follow stream `GET /v1/events/bounded-stream?follow=true&ledgerIncarnationId=…&afterSeq=…` (hrc-rust-migration.md r2.2 §3).

**Wake.** `LedgerIngest` forwards the source's `Wake` to `ingest.wake` for its binding (the existing `IngestWaker`, `ingest.rs:29-41`). The scheduler interval is the safety net, as for every binding.

## 3. B3: reset

A reset is ingest v1's reset, unchanged. `{"reset": true}` from the worker makes the runtime remove the cursor node and every node stamped with the binding's `source`, in one commit (`reset_commit`, `core_adapter/ingest.rs:741-790`). The binding then bootstraps from a null cursor. `ingest_reset_loop` still refuses a second reset right after one.

`LedgerIngest` answers reset when `next_step` returns `Reset` or `Fail`:
- `incarnation_changed`: HRC's `ledgerReplaced`;
- `below_floor`;
- `ahead_of_head`;
- `filter_changed`.

A projector has no `on_reset` choice: its reset is always a rebuild from state. Reasons are recorded in `ingest.status` as `last_reset_reason`.

## 4. B4: live-set sweeps

HRC's live set is "a live runtime, or activity in the last 24 h, taking the latest generation per seat" (hrc-rust-migration.md §3, T-10833): 9,742 seats ever, against about a hundred live. Membership ends with time, not only with an event, so the projector can't express it with removes alone.

- **Declaration.** An observation node type may declare `live_until: "<domain attribute>"`. The attribute holds an RFC 3339 time, or `null` for "live until removed". HRC sets it to the end of the 24 h activity window, or `null` while the seat's runtime is live.
- **In every ingest commit of a binding**, the runtime does two things in the same batch as the upserts:
  - it adds `remove_by_key` for every node of a `live_until` type, stamped with this binding's `source`, whose `live_until` is at or before now;
  - it **turns** any upsert in the batch whose `live_until` has already passed into a `remove_by_key` for that key. Dropping it would leave an older live version of the node in place (for example `live_until: null`), so the conversion is what makes the batch's last word for that key "gone".

  An expired seat therefore leaves in the same receipt as everything else, whether its expiry came from time or from the change being applied, and an old row replayed during catch-up never re-adds a dead seat.
- **Sweeps without events.** For each binding with `live_until` types, the runtime keeps the earliest pending `live_until`. When the poll tick passes it, the tick wakes the binding. A run whose provider returns no edits still commits when the sweep has removes. That is a change to `commit_run`'s "no edits and the cursor didn't change" early return (`core_adapter/ingest.rs:655-658`).
- **The clock** is injectable (`CoreAdapter::with_clock`), so F2 can compare at a fixed time.
- **Latest generation per seat** needs nothing new: the natural key is `sessionRef`, so an upsert replaces the older generation.

## 5. B6: projection rules and `bootstrapping`

**Only ingest writes a projection.** `document.open` takes `ingest_only: true`, which requires `rebuildable: true`. A commit to an `ingest_only` document from anything but an ingest run is refused `projection_read_only`. Foundry's rebuildable document is not `ingest_only`, because `seat.publish` writes it (embedding guide §5.2), so nothing changes for foundry. HRC's `hrc` document is `ingest_only`.

**Node ids are scoped to one host incarnation.** A `durability: none` (rebuildable) document mints its node ids again when it rebuilds, so after a restart the same id can name a different node. A consumer that persists a reference across incarnations keys it on the type's declared `natural_key` and re-resolves after an incarnation change: a changed `host_incarnation` (wire v2 §3.5), or any reconnect where it did not record the incarnation the id was read in.

**A mirrored fact changes through the owner's op.** An HRC op is a thin call to HRC's API, `fences_on: none` (hrc-rust-migration.md §3, stage 1b), which writes the store. The change comes back through ingest. No transaction spans a store and a document (ingest v1 §1.1).

**`bootstrapping`** (restart contract R1–R3):
- **Catch-up is an explicit report, not batch size.** An ingest operation may declare `reports_catch_up: true`. Its result then carries `caught_up: bool`, and the runtime trusts nothing else; `more` keeps its scheduling meaning only. `LedgerIngest` declares it and answers as follows:
  - **After a fresh start or reset**, it answers `caught_up: true` on the call that commits the last bootstrap page. That page's state snapshot is current as of its cursor `at`, so nothing before `at` is unread.
  - **After resuming from a stored ledger cursor**, it samples `head()` once when the binding attaches (`catch_up_target`, reported in `ingest.status`). It answers `caught_up: true` on the first call whose committed cursor is at or past that target, so a continuously busy source still finishes. A prefix-only `apply` leaves the cursor before the target and keeps `caught_up: false`.
- **R2.** A rebuildable document whose every binding declares `reports_catch_up` has a `bootstrapping` flag:
  - it is true from open, and true again after a reset or after a new binding attaches;
  - it becomes false when every binding has answered `caught_up: true` since its last attach or reset.

  The flag appears in `resync`'s document entries and in every `document.query` result for that document. A document with a binding that doesn't declare `reports_catch_up` (foundry's Python ingest) carries no flag, and its readiness stays product-defined, as today.
- **R3.** Every change of the flag, in either direction, is a change event `document.bootstrapping {document_id, bootstrapping}` on the stream. An attach that turns a ready document back to bootstrapping emits it at the attach, so a mount never holds a stale `false`.
- **R1.** A host's ready line means accepting. It is printed after the bind and never waits for bootstrap. A host supervisor's 30 s timeout (loggia `UIKernelSupervisor.swift:23`) can't then kill a kernel that is still rebuilding. This is a host obligation, written into the embedding guide; cardo-ui and cardo-proof follow it already (restart contract §3 row 4).

`bootstrapping`, `document.bootstrapping`, `reports_catch_up`/`caught_up`, `ingest_only` and `live_until` are additive wire v2 amendments (a field, an event kind, an open option and a declaration key). They are recorded here, and P4 (T-11406) notes them in the ecosystem contract.

## 6. B7: safe read-only open of a foreign SQLite

`cardo_store::foreign::open_readonly(state_root, relative, opts) -> Result<ReadOnlyStore, ForeignError>`:
1. **Locate through the state root.** `relative` is a path under the product's declared `state_root`. An absolute path or a `..` component is refused (`foreign_path_invalid`). cardo never searches for or guesses a filename. HRC's state root holds a 0-byte `hrc.sqlite` decoy next to the real `state.sqlite`, and the product names the right one.
2. **Never create.** A missing file is refused (`store_missing`), and so is a zero-length file (`store_empty`). The check happens before the open, and the open flags can't create a file either.
3. **Open read-only, as a URI.** The flags are `SQLITE_OPEN_READ_ONLY | SQLITE_OPEN_URI | SQLITE_OPEN_NO_MUTEX`, and the name is `file:<percent-encoded absolute path>?mode=ro`. A bare path with `?mode=ro` and no URI flag makes SQLite create a file literally named that.
4. **Short reads.** `ReadOnlyStore::read(|tx| -> T)` runs one deferred read transaction and ends it when the closure returns. `T` is owned, so rows are copied out, and work on them happens after the transaction. `opts.max_read` (default 250 ms) is enforced in the two ways SQLite allows:
   - a progress handler interrupts statement execution once the deadline has passed (SQLite calls it only while a statement is being prepared or stepped);
   - the elapsed time is checked when the closure returns, and an overrun answers `read_overrun`, even if the closure returned a value, and is counted in status.

   cardo can't preempt Rust code that holds the transaction between statements. So the promise is that **SQLite execution is bounded and every overrun is reported**, not that the snapshot is never held longer. The rule for callers (E4) is to copy out inside the closure and process afterwards. `busy_timeout` is short (default 50 ms), because a read-only reader in WAL mode doesn't wait on writers.
5. **Test isolation.** `opts.isolation` is either `Production` or `Test`. Under `Test`, `open_readonly` refuses (`live_root_refused`) any `state_root` that isn't under the process's temp directory or an explicitly allowed fixture directory. Every fixture uses `Test`. A test that mistakenly points at `~/praesidium/var/state` fails before it opens anything.

## 7. E4: readers outside the daemon

This is a written rule, in the embedding guide and here. A product's store may be opened read-only by other processes, such as HRC's CLI, its prune job, its capture verifier and the shadow projector. Each of them uses B7's open, or follows the same rules. cardo never takes a write lock on a store it doesn't own. A cardo reader's SQLite execution is bounded by B7's `max_read`, every overrun is reported, and readers copy rows out and process them after the transaction ends. A product that runs `PRAGMA wal_checkpoint(TRUNCATE)` must expect readers. Bounded reads keep the checkpoint from waiting long, and cardo makes no other promise.

## 8. Guards

Each guard is red-proven on its own class assertion.

| Guard | Claim | Grade | Break mode |
|---|---|---|---|
| **F2** | A rebuilt projection equals the live one. | A generic guard over any rebuildable document, run on cardo-proof with a `LedgerIngest` binding over an S2 ledger and a small seat model. It drives appends, interior deletes, compaction and `live_until` expiry at a fixed clock. It snapshots the document's observation nodes by `(type, natural key)` with their payload and domain attributes, restarts the process (`durability: none`, so it opens empty) and lets it bootstrap and catch up to the same head. The diff must be empty. A deleted-unread leg deletes a key's only event before ingest reads it. The diff is empty after the next resync pass, and a break mode `no_resync` leaves it non-empty. An interleaving leg runs Daedalus's ordering (EN-32447): a pass starts, K is updated and its event is applied between pages, and K's page commits later. The final value is the newer one, and the break mode `snapshot_pages` (every page served from the first page's snapshot) makes the diff non-empty. | `skip_sweep`: B4's removes aren't added, so the live document keeps an expired seat that the rebuild doesn't have |
| **Ingest class, extended** | A Rust binding that resumes after a restart loses no fact. | The ingest conformance class runs a `LedgerIngest` binding. It is killed mid-catch-up, restarted, and every row's key is present after catch-up. | `drop_cursor_write`: the commit omits the cursor node, so the restart re-bootstraps and the class assertion on "resumed, not reset" fails |
| **B6** | `bootstrapping` is true until every binding reports catch-up, then false, and each transition is an event. | A wire test against cardo-proof. `document.query` reads `bootstrapping: true` during a slow bootstrap. A prefix-only `apply` before the target keeps it true. One `document.bootstrapping {false}` event arrives, and later queries read false. A second binding's attach emits `document.bootstrapping {true}` at once. An `ingest_only` document refuses a `node.put`. | `more_means_caught_up`: the flag clears on `more: false` |
| **B7** | Missing and decoy files are refused and never created, a long read is bounded, and a live root is refused under test isolation. | `cardo-store` tests over temp roots. | `creating_open`: skip the existence pre-check and open with rusqlite's default flags (`READ_WRITE | CREATE`) and the bare name `<path>?mode=ro`, which SQLite treats as a literal filename. That is the open that really creates the file (https://www.sqlite.org/c3ref/open.html). The class assertion is "after the refused open, no file exists at either name", and it fails |

## 9. Build split

| Build | Items | Depends on |
|---|---|---|
| **2a** T-11417 | B1 in-process worker; S5 `LedgerIngest` and `Projector`; B3; the ingest class extension; a cardo-proof binding over S2 | spec 1's 1b (S2) and 1c (`next_step`) |
| **2b** T-11418 | B4 sweeps and `live_until`; resync passes (§2.1); B6 (`ingest_only`, `reports_catch_up` and `caught_up`, `bootstrapping`, `document.bootstrapping`); F2 | 2a |
| **2c** T-11419 | B7 `foreign::open_readonly`; E4 in the embedding guide | nothing; it can start as soon as this spec is approved |

**2a as built (T-11417).** Where the build settles a detail §1–§3 leave open:
- **Last bootstrap page.** Its answer carries `more: true` too, so the replay from `at` starts at once rather than at the next wake or interval. That replay is usually one idle call.
- **Reset reason.** `LedgerIngest` answers `{"reset": true, "reason": "<next_step's reason>"}`. The runtime accepts that and the bare `{"reset": true}` of ingest v1's process workers, and `ingest.status` reports `last_reset_reason`: the provider's reason, `provider` when it gave none, or `config_changed` when an attach reset the binding.
- **Overrun.** `ingest.status`'s `current_run` is `{started_at_ms, running_ms, overrun}`, and `overrun` is true once the call has outlived the runtime's call timeout.
- **Idle advance.** `LedgerIngest::idle_every` (default the 60 s default interval) bounds it per binding config, since a worker call doesn't carry the binding's interval.
- **Filter.** A `LedgerIngest` reads under one filter it is built with. A product that changes it changes the binding's config too, so attach resets the binding (`config_changed`); `filter_changed` can't arise from a stored ingest cursor.
- **Wake.** `ingest::forward_wake(source, waker, (document_id, binding))` forwards the source's `Wake` on its own thread.
- **Projector reads.** `Ledger::position(conn)` reads an S2 ledger's `{incarnation, head}` inside the caller's transaction, for a bootstrap's `at`.
- **cardo-proof.** `serve --ledger PATH` also projects a seat model in that file (`seats.rs`): tables `proof_seats` and `proof_runtimes`, ledger `seats`, provider `proofseat`, written by `cardo-proof seats --ledger PATH put | runtime | runtime-first | remove | bulk …`. A runtime sits under its seat in `proofseat.lineage` and holds a `seat_ref` reference with `on_delete: cascade`, both upserted as key-addressed targets (ingest §2.1.1), so `remove` appends one row naming the seat only.
- **Ingest class extension.** It is the wire class `ingest_ledger`, which owns its host as `durable` does. `drop_cursor_write` is a `break_proxy.py` mode, like every wire break: it strips the `cardo.ingest_cursor` node from the saved file before the restarted host reopens it, which is what a host whose commits omitted the cursor leaves on disk. Under it the class fails on "resumed, not reset". The runtime-level test is `crates/cardo-proof/tests/ledger_ingest.rs`.

**2b as built (T-11418).** Where the build settles a detail §2.1, §4 and §5 leave open:
- **Resync is the runtime's schedule.** `resync_every` is `ingest.attach`'s `resync_every_ms` (at least 1 s; absent is off). The runtime runs the pass: a page call carries `resync: {page}` and `LedgerIngest` answers it with `Projector::bootstrap`'s `{edits, next}`, ignoring `at`. A reporting binding starts a pass only once it has caught up. While a pass runs, its pages alternate with the steady-state calls a wake or a full batch asks for, so neither starves. A reset or re-attach abandons the pass; its state is in memory, so a restart starts the schedule over.
- **What a pass records.** Every upsert the binding commits while the pass runs, by a page or a step, records its `(type, key)`. The last page's commit removes every stamped node that wasn't recorded, wasn't touched by that batch, and wasn't already swept. `added` counts upserts of keys the document didn't hold; `removed` counts those removes.
- **Sweeps.** A sweep never removes a key the batch itself upserts or removes; the batch's word for that key wins, after an expired upsert's conversion. The earliest pending `live_until` is recomputed after every settled run, attach and reset, and makes an idle binding due on the poll tick by the runtime's clock, subject to its backoff. `skip_sweep` turns off the removes, the conversion and that wake together, as a host without B4.
- **The catch-up target.** The runtime passes `catch_up: {target}` on every call of a reporting binding until it answers `caught_up: true` after a committed (or unchanged) run. `LedgerIngest` samples `{incarnation, head}` on the first replay call after the attach, when `target` is `null`, and reports it as `catch_up_target`; the runtime keeps the first one until the next attach or reset. While catching up, an idle read that reaches the target advances the cursor despite `idle_every`, so the throttle can't hold the flag.
- **The flag without bindings.** An `ingest_only` document has `bootstrapping: true` from its open until its bindings catch up, and again whenever it has no binding. Any other rebuildable document has the flag only once it has a binding and every binding reports catch-up, so foundry's document never carries it. The open of an `ingest_only` document emits `document.bootstrapping {true}`; a change to "no flag" emits nothing.
- **`ingest_only` refuses before staging.** Every command but `ids.provision` and an `effect: read` operation is refused `projection_read_only` before it stages, so the refusal names the rule rather than the write's own shape.
- **The clock.** `cardo_runtime::clock` holds the `Clock` type and the RFC 3339 parse and format. cardo-proof's `serve --ledger PATH --clock FILE` reads now from FILE, for both the runtime and the seat model's projector.
- **The seat model.** A seat may carry `live_until` (`seats put SEAT STATUS [LIVE_UNTIL]`), and its runtimes share it, so a seat's change also names its runtimes. The bootstrap reads only the live set at the clock's now, and every upsert carries `live_until`. `seats delete SEQ`, `compact SEQ` and `prune SEQ` are the interior delete, compaction and prune F2 drives. `proofseat.project` declares `reports_catch_up`, and both seat types declare `live_until`.
- **Guards.** F2 is the wire class `rebuild_live` and B6 the wire class `bootstrapping` (wire v2 §13). `no_resync` is a `break_proxy.py` mode; `skip_sweep`, `snapshot_pages` and `more_means_caught_up` are host breaks in cardo-runtime's and cardo-proof's `redproof` feature (`CARDO_RUNTIME_BREAK`, `CARDO_PROOF_BREAK`), which `just conformance` builds as `target/debug/cardo-proof-redproof`. B6's red leg is a resumed binding behind a writer that outpaces ingest: every batch is full, so `more` never goes false and the flag never clears under the break.

## 10. Deferred

- HRC's projector and its `Projector` implementation (HRC stage 1).
- Federation rows for other nodes (G12).
- Durable wire replay (S7).
- A5 measurements.
- The HrcProfile (F7).
- A generic live predicate language: `live_until` is a time, and the projector computes it.
