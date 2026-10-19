# cardo projections v1: rebuildable documents fed from a product store

Status: **draft r1, for Daedalus** (clod@cardo:primary, 2026-10-19). Spec 1 is APPROVED r3.1 (EN-32431, 4e0fa76). Task T-11416, campaign `cardo/pre-hrc` (P-00863). This is spec 2 of `docs/explorations/pre-hrc-cardo-gaps.md` (§9 item 4): items S5, B1, B3, B4, B6, B7 and E4, with guard F2. It amends `docs/cardo-ingest-v1.md` and builds on spec 1 (`docs/cardo-subscriptions-v1.md`: `LedgerSource`, `next_step`, S2) and on the restart contract (`docs/explorations/restart-contract.md` R1–R3).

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
    /// Fresh start: the projection's current state, read from the product's store in
    /// one read transaction, plus the ledger cursor at that same snapshot. Paged.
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
| `bootstrap{…}` | `bootstrap(page)`, which continues the same snapshot cursor `at`. |
| `{incarnation, seq}` | `next_step`. `Rows` calls `apply`, and the cursor becomes the last handled row, or `through` when every row was handled. `Idle` advances the cursor to `through`, at most once per scheduler interval, so an idle filter doesn't commit on every wake. `Reset` and `Fail` answer `{"reset": true}` (§3). `more` is true when the batch was full. |

**Events name keys; the projector re-reads state.** For each row, `apply` re-reads the current state of the keys the row names (a seat and a runtime), in a short read transaction on the product's store, and emits upserts of that state, or removes for keys that no longer exist. It never folds deltas. Three things follow:
- replaying a row is harmless;
- the overlap between a paged bootstrap and the first rows after `at` converges;
- a pruned or compacted row costs nothing, because the state it pointed at is read directly.

This is why a projector is never must-see (spec 1 §3) and why its source can be in another file.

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
  - it drops any upsert in the batch whose `live_until` has already passed.

  An expired seat therefore leaves in the same receipt as everything else, and an old row replayed during catch-up never re-adds a dead seat.
- **Sweeps without events.** For each binding with `live_until` types, the runtime keeps the earliest pending `live_until`. When the poll tick passes it, the tick wakes the binding. A run whose provider returns no edits still commits when the sweep has removes. That is a change to `commit_run`'s "no edits and the cursor didn't change" early return (`core_adapter/ingest.rs:655-658`).
- **The clock** is injectable (`CoreAdapter::with_clock`), so F2 can compare at a fixed time.
- **Latest generation per seat** needs nothing new: the natural key is `sessionRef`, so an upsert replaces the older generation.

## 5. B6: projection rules and `bootstrapping`

**Only ingest writes a projection.** `document.open` takes `ingest_only: true`, which requires `rebuildable: true`. A commit to an `ingest_only` document from anything but an ingest run is refused `projection_read_only`. Foundry's rebuildable document is not `ingest_only`, because `seat.publish` writes it (embedding guide §5.2), so nothing changes for foundry. HRC's `hrc` document is `ingest_only`.

**A mirrored fact changes through the owner's op.** An HRC op is a thin call to HRC's API, `fences_on: none` (hrc-rust-migration.md §3, stage 1b), which writes the store. The change comes back through ingest. No transaction spans a store and a document (ingest v1 §1.1).

**`bootstrapping`** (restart contract R1–R3):
- **R2.** A rebuildable document is `bootstrapping: true` from open, and again after a reset, until every binding attached to it has reached its catch-up point. A binding reaches it at the first run that settles with `more: false` after its bootstrap pages are done, so its cursor is a ledger cursor and it has caught up to the head of that read. A binding attached later makes the document `bootstrapping` again until it catches up, which is honest. The flag appears in `resync`'s document entries and in every `document.query` result for that document.
- **R3.** The change from true to false is a change event of kind `document.bootstrapped {document_id}` on the stream, so a mount or watcher learns it without polling. A change back to true happens through a reset receipt, which mounts already see.
- **R1.** A host's ready line means accepting. It is printed after the bind and never waits for bootstrap. A host supervisor's 30 s timeout (loggia `UIKernelSupervisor.swift:23`) can't then kill a kernel that is still rebuilding. This is a host obligation, written into the embedding guide; cardo-ui and cardo-proof follow it already (restart contract §3 row 4).

`bootstrapping`, `document.bootstrapped`, `ingest_only` and `live_until` are additive wire v2 amendments (a field, an event kind, an open option and a declaration key). They are recorded here, and P4 (T-11406) notes them in the ecosystem contract.

## 6. B7: safe read-only open of a foreign SQLite

`cardo_store::foreign::open_readonly(state_root, relative, opts) -> Result<ReadOnlyStore, ForeignError>`:
1. **Locate through the state root.** `relative` is a path under the product's declared `state_root`. An absolute path or a `..` component is refused (`foreign_path_invalid`). cardo never searches for or guesses a filename. HRC's state root holds a 0-byte `hrc.sqlite` decoy next to the real `state.sqlite`, and the product names the right one.
2. **Never create.** A missing file is refused (`store_missing`), and so is a zero-length file (`store_empty`). The check happens before the open, and the open flags can't create a file either.
3. **Open read-only, as a URI.** The flags are `SQLITE_OPEN_READ_ONLY | SQLITE_OPEN_URI | SQLITE_OPEN_NO_MUTEX`, and the name is `file:<percent-encoded absolute path>?mode=ro`. A bare path with `?mode=ro` and no URI flag makes SQLite create a file literally named that.
4. **Short reads.** `ReadOnlyStore::read(|tx| …)` runs one deferred read transaction, bounded by `opts.max_read` (default 250 ms) through a progress handler. An overrun interrupts the read and answers `read_overrun`. A long reader therefore can't pin the WAL and hold back the owner's checkpoints. `busy_timeout` is short (default 50 ms), because a read-only reader in WAL mode doesn't wait on writers.
5. **Test isolation.** `opts.isolation` is either `Production` or `Test`. Under `Test`, `open_readonly` refuses (`live_root_refused`) any `state_root` that isn't under the process's temp directory or an explicitly allowed fixture directory. Every fixture uses `Test`. A test that mistakenly points at `~/praesidium/var/state` fails before it opens anything.

## 7. E4: readers outside the daemon

This is a written rule, in the embedding guide and here. A product's store may be opened read-only by other processes, such as HRC's CLI, its prune job, its capture verifier and the shadow projector. Each of them uses B7's open, or follows the same rules. cardo never takes a write lock on a store it doesn't own, and a cardo reader's transaction is bounded by B7's `max_read`. A product that runs `PRAGMA wal_checkpoint(TRUNCATE)` must expect readers. Bounded reads keep the checkpoint from waiting long, and cardo makes no other promise.

## 8. Guards

Each guard is red-proven on its own class assertion.

| Guard | Claim | Grade | Break mode |
|---|---|---|---|
| **F2** | A rebuilt projection equals the live one. | A generic guard over any rebuildable document, run on cardo-proof with a `LedgerIngest` binding over an S2 ledger and a small seat model. It drives appends, interior deletes, compaction and `live_until` expiry at a fixed clock. It snapshots the document's observation nodes by `(type, natural key)` with their payload and domain attributes, restarts the process (`durability: none`, so it opens empty) and lets it bootstrap and catch up to the same head. The diff must be empty. | `skip_sweep`: B4's removes aren't added, so the live document keeps an expired seat that the rebuild doesn't have |
| **Ingest class, extended** | A Rust binding that resumes after a restart loses no fact. | The ingest conformance class runs a `LedgerIngest` binding. It is killed mid-catch-up, restarted, and every row's key is present after catch-up. | `drop_cursor_write`: the commit omits the cursor node, so the restart re-bootstraps and the class assertion on "resumed, not reset" fails |
| **B6** | `bootstrapping` is true until catch-up, then false, with one event. | A wire test against cardo-proof: `document.query` reads `bootstrapping: true` during a slow bootstrap. Exactly one `document.bootstrapped` arrives, and later queries read false. An `ingest_only` document refuses a `node.put`. | `flag_on_attach`: the flag clears when the binding attaches instead of at catch-up |
| **B7** | Missing and decoy files are refused and never created, a long read is bounded, and a live root is refused under test isolation. | `cardo-store` tests over temp roots. | `bare_mode_ro`: open without `SQLITE_OPEN_URI`, so a file is created |

## 9. Build split

| Build | Items | Depends on |
|---|---|---|
| **2a** T-11417 | B1 in-process worker; S5 `LedgerIngest` and `Projector`; B3; the ingest class extension; a cardo-proof binding over S2 | spec 1's 1b (S2) and 1c (`next_step`) |
| **2b** T-11418 | B4 sweeps and `live_until`; B6 (`ingest_only`, `bootstrapping`, `document.bootstrapped`); F2 | 2a |
| **2c** T-11419 | B7 `foreign::open_readonly`; E4 in the embedding guide | nothing; it can start as soon as this spec is approved |

## 10. Deferred

- HRC's projector and its `Projector` implementation (HRC stage 1).
- Federation rows for other nodes (G12).
- Durable wire replay (S7).
- A5 measurements.
- The HrcProfile (F7).
- A generic live predicate language: `live_until` is a time, and the projector computes it.
