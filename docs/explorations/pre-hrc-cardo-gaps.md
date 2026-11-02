# Pre-HRC cardo gaps: what cardo must do before the HRC port

> Amendment 2026-11-02 (P-00919, T-12361; kernel record r1.9): HRC’s projection moved to the praesidium kernel, document `praesidium`, with `seat`, `runtime` and `generation` types at `~/praesidium/var/run/praesidium/kernel.sock`. Earlier HRC document and process descriptions below are historical. A5 is closed (T-11426, 9cc10d1); `bench/hrc_a5.py` is retired. Live conformance: `python3 conformance/wire_suite.py --target praesidium --workdir DIR`.

Status: r6, 2026-10-19, clod@cardo:primary. Campaign P-00862. Scope: **cardo work only.** The HRC migration (stages, the strangler, the Rust front, install and fleet, the TS end-to-end gate) is a separate document owned by mable@hrc-runtime: `hrc-runtime/docs/proposals/hrc-rust-migration.md`. HRC-facing facts were checked with mable@hrc-runtime:primary (EN-32339, EN-32342). r5 made event subscriptions (G1) the first track (r4 had reduced them to a cursor table). r6 takes mable's LedgerSource and S3 findings over the live hrc_events (EN-32353): hole-tolerant semantics, batch handlers, an external-effect mode, and a retention fence.

## 0. Rulings this rests on

- **Q1 (T-11381): library.** HRC becomes a Rust binary that embeds `cardo-runtime`, as foundry does.
- **Port first, consolidate later** (Lance, 2026-10-19). HRC's processes stay as they are today, because there is no good strategy yet for restarting HRC with brokers inside it. In-process brokers, aspc and the plugin host (G4, G5's JS host, Q5) are deferred until a broker-restart finding exists.

Assumptions about HRC, confirmed with mable: HRC keeps its own SQLite store (`state.sqlite`, 20 GB), its `hrcSeq` plus incarnation ledger stays the event record, its HTTP API stays, and federation stays HRC code.

What HRC needs from cardo:
- **event subscriptions** over a durable ledger (§1);
- **a projection document**, `hrc`, with node types `hrc.seat` (keyed by sessionRef), `hrc.runtime` (keyed by runtimeId) and `hrc.project` (keyed by projectId), that loggia mounts (HRC migration §3);
- a cardo wire socket for mounts and generated agent tools;
- shared SQLite primitives.

The first consumer that tests all of this is a read-only shadow projector over `state.sqlite`, built on the HRC side.

## 1. Track S: event subscriptions (G1, the top item)

The target is `diagrams/kernel-event-subscriptions.png`:
- a durable ledger commits into the change bus;
- a **cursored** subscription resumes from its committed cursor after a reload, a lag or a restart;
- a handler commits its effect and its cursor in one transaction;
- the lossy **live** class stays, for foundry-style steers and for panes.

Today cardo has only the live class, in three forms:
- `KernelClient::subscribe`, which resubscribes on `Lagged` and skips;
- the memory-only wire ring (4096 events / 32 MB), where a cursor off the ring means resync;
- seqs that restart from zero with every new `host_incarnation`.

There is no durable resume point except the ingest cursor (G1, T-11390).

**The library-model shape.** A cursor must point into something that survives a restart. That is the product's ledger, not cardo's in-memory seq. cardo therefore defines the source as an interface and does not own the table. HRC implements it over `hrc_events` without moving that table (mable, EN-32339 #6). cardo ships a reference implementation for its own tests, for cardo-proof, and for ACP later. The durable journal (semantics §12) stays deferred: **the product's ledger is the journal.**

| # | Work | Why HRC needs it | Gap |
|---|---|---|---|
| S0 | **Finding (T-11390): the subscription model.** It fixes: the two classes (`live`: from now, lossy, lag means resubscribe and skip; `cursored`: from a committed cursor, never skips, at-least-once to the handler); what a cursor points into (`{source, incarnation, seq}` in a product ledger); why the deferred journal is not forced; and the answers to Q2 (each product's ledger is its own record, and the ring is a mount change stream) and Q8 (a cursor past retention or across an incarnation change answers `reset` under the consumer's declared policy). | Everything else in this track rests on it. | G1, Q2, Q8 |
| S1 | **`LedgerSource` interface**: `incarnation()`, `head()`, `read_after(cursor, filter, limit)`, `retained_from()`, and a post-commit `wake`. A product implements it over its own table. **The semantics are hole-tolerant** (mable, EN-32353, from the live `hrc_events`, where 1.58 M rows span seq 1,501–3,040,223):
- seq is monotonic and never reused, but **not dense**;
- `read_after` returns the next *existing* rows with a seq above the cursor;
- a hole is never a loss signal;
- `retained_from` is a floor, not a promise that every row above it still exists;
- an owner may delete rows above the floor;
- payloads may be compacted in place, but seq, kind and identity never change;
- `head` must never move backwards (HRC takes it from `sqlite_sequence`, not from `max(seq)`).

Check the names against HRC's production `invocation.eventsSince` (`currentSeq`, `retentionFloorSeq`; `external-registration-attach.ts:86-94`). | HRC implements it over `hrc_events` (`hrcSeq` and `ledger_incarnation_id`) and calls `wake` from its post-commit hub (`lifecycle-append-hub.ts`). The shadow projector implements it read-only, with `GET /v1/events/bounded-stream?follow=true&ledgerIncarnationId&afterSeq` as the wake (mable, EN-32380; migration r2.2). | G1 |
| S2 | **Reference ledger** (in `cardo-store`): a product-neutral append table with dense seq, a per-database incarnation, append inside the caller's transaction, and a post-commit hub that announces in seq order only after commit. It implements S1, and it **supports deleting interior rows and compacting payloads**, so tests over it exercise holes and a dense seq never leaks into F0 or F3 as an assumption. HRC doesn't adopt it during the port. Once HRC's Rust ledger exists it is checked against it, and ACP adopts it. | It lets cardo grade S3 without HRC, and gives cardo-proof a durable source. | G1, G9 |
| S3 | **Cursored subscription (in-process Rust)**: `subscribe_cursored(source, consumer, filter, handler)`. On start it reads the consumer's committed cursor (C3), replays `read_after`, then joins live. **On lag it never drops**: it falls back to pulling from the source, then rejoins. The handler receives **a batch** of events (bounded by count, for example HRC's 200-per-commit tail) and **the product transaction**. Each event arrives at least once and in order. A handler result is one of three:
- **advance**: the handler did its effect;
- **skip**: nothing to do;
- **uncertain**: an effect that may already have happened is recorded as uncertain and not redone.

All three commit the cursor in the same transaction. Two effect modes:
- **DB-only**: the effect and the cursor are in one transaction. Examples are the projector and HRC's transcript indexer.
- **External**: the transaction commits a C4 key or an intent row, never the effect itself. The effect then runs, and the cursor commits after it. A replay that finds an existing intent checks for evidence first (landed, not written, or otherwise uncertain), and a reconciler owns uncertain intents once the cursor has passed them. It is only for targets that answer promptly and dedupe on a key, such as a post to wrkq keyed by `hrcSeq`. A target that can stall, such as envelope presentation into a pane, takes a DB-only intent plus a C6 worker instead (P2 §4, S0 §4). This is the shape D-journal will take; until it lands, HRC keeps its own intent rows.

Backpressure is pull-based, so a slow handler slows only itself. A per-row status work queue (HRC's broker-event projection) is not a cursored subscription and stays out of S3; it is C6-shaped. | This is what HRC's projector, presentation, and ledger followers become. It is the diagram's "effect + cursor" line. | G1 |
| S4 | **The live class, named and documented**: today's `KernelClient::subscribe` behaviour as the `live` class, with exactly one `Lagged`, a resubscribe, and an explicit skip. Foundry watches and loggia panes stay on it. | Every subscription has to state which class it is, so a lossy one is never mistaken for a durable one. | G1 |
| S5 | **Ingest as a cursored subscription**: Rust ingest bindings (B1) are built on S3, as a cursored subscription whose sink is a document and whose cursor commits in the document. One mechanism, not two. | The HRC projector is exactly this. | G1, G9 |
| S6 | **Subscription registry and status**: each subscription registers with the kernel (consumer, class, source, filter), and `subscriptions.status` reports cursor, head, lag, last handler error and retries. It is listed in discovery, so "who listens to X?" becomes a query. | Agents debugging delivery (the injector incidents) need "is the consumer behind, and why?" without reading code. | Q9 (the registry half), Q6 |
| S7 | **Wire: cursored replay past the ring.** `events.subscribe {after}` on a source that declares itself durable replays from the ledger when the cursor is off the ring, instead of refusing `lag`. Discovery declares per source `durability: ring | ledger` and its retention. The ring keeps its role for documents. | It lets a mounted agent or a loggia pane follow HRC events through the cardo wire without HRC's HTTP API. It also retires "replay past the ring is unsupported" for durable sources (ecosystem contract §10). | G1 |
| S8 | **Per-document ring quota**: each document gets its own share of the ring, or discovery declares the bound per document. | The chatty runtimes document must not evict seat replay. | G2 |
| S9 | **Shape constraint for provider subscriptions**: S3's handler contract (ordered, at-least-once, effect and cursor in one transaction, reload resumes from the cursor) is the one G3 will expose to providers. Nothing is built for providers now. | It keeps the deferred plugin work from needing a second subscription model. | G3 (shape only) |

## 2. Findings (no code)

| # | Finding | Campaign task |
|---|---|---|
| P1 | **Restart contract.** A kernel restart mints a new `host_incarnation`, ring cursors go stale, and mounts resync. **Cursored subscriptions resume from their committed cursors** (S3). The order is: socket accepting, then projections bootstrapping (reads answer `bootstrapping: true`), then ready. Brokers reattach on their own clock. Write this first: HRC restarts on every install that touches the daemon. | G11 |
| P2 | **Delivery promises (Q3).** Pane input is at-most-once with the uncertainty surfaced. Dispatch and steer are at-least-once, deduplicated by key. Receipts are idempotent at wrkq. Cite T-09875, T-08394, T-08401 and T-10233. S0 depends on it. | T-11383 |
| P3 | **Supervision, scoped.** launchd stays HRC's supervisor. Exec-in-place isn't needed while brokers stay out of process. | T-11400 |
| P4 | **Revise ecosystem contract §7 step 4** to this shape, and §10's "replay past the ring" to cover durable sources (S7). | — |
| P5 | **Re-scope the campaign** per §8. | P-00862 |

## 3. Embedding: cardo inside a large async product

| # | Work | Why | Gap |
|---|---|---|---|
| A1 | **`cardo-runtime-tokio` adapter**: `KernelClient` calls you can await, `Subscription`, `resume` and cursored subscriptions as `Stream`s, and `WireServer` stoppable from async code. The core stays synchronous. | HRC is an async HTTP server; blocking on the owner channel would starve it. | — |
| A2 | **Owner panic policy**: an owner-thread panic ends the process with a reason on stderr; audit the wire and adapter for panics an input can trigger. | A dead owner behind a live HTTP server looks healthy to launchd. | Q4 (in-process) |
| A3 | **Embedding guide**: git-rev pinning, crate composition, the product store beside the kernel, `with_current`, unfenced product ops, Rust bindings, and implementing `LedgerSource`. | One embedding style, not two. | — |
| A4 | **One bundled SQLite** with FTS5 and JSON1, pinned across the workspace and the products that embed cardo. | HRC's `transcript_turns_fts`. | — |
| A5 | **Performance budget**: a projection at the live-set size and at 10× it; commit rate at 10/s sustained and 50/s burst; query and subscribe fan-out; rebuild time; and cursored catch-up throughput over `hrc_events`-sized history (1.58 M rows). Recorded, not gated. | Never measured at this shape. | — |

## 4. Projections: rebuildable documents fed from a product store (G9 reframed)

| # | Work | Why | Gap |
|---|---|---|---|
| B1 | **Rust ingest bindings** on S3/S5: an in-process handler, off the owner thread, behind the existing binding machinery (coalescing, scheduler, `ingest.status`, `ingest.settled`). Today ingest runs only in a Python worker. | The projector at `{incarnation, hrcSeq}`, with no extra process. | G9, G5 (in-process Rust) |
| B3 | **Reset for Rust handlers**: the existing `{"reset": true}` and `ingest_reset_loop` (`core_adapter/ingest.rs:621-629`), carried over to B1. | A ledger replacement changes the incarnation. | Q8 |
| B4 | **Live-set sweeps**: rows that leave a declared live set are removed in the same commit as the upserts. | 9.7 k seats ever; about a hundred live. | — |
| B6 | **Written rules for projections**: only ingest writes a projection; a mirrored fact changes through the owner's op; reads during a rebuild show `bootstrapping`. | It rules out transactions spanning a document and a store. | G9 |
| B7 | **Safe read-only open of a foreign SQLite**: locate the file through the product's state root; open with `SQLITE_OPEN_READONLY` and a `file:` URI (a bare `?mode=ro` path creates an empty database); keep read transactions short; test fixtures never point at a live root. | The shadow projector's `LedgerSource`. | — |
| E4 | **Readers outside the daemon** (a doc rule): a product's store may be opened read-only by other processes, and cardo never holds a write lock on it. | HRC's CLI, prune job and capture verifier. | — |

## 5. `cardo-store`: SQLite primitives over the product's own connection

| # | Primitive | Gap |
|---|---|---|
| C1 | **Migrations runner**: a numbered ledger, `BEGIN IMMEDIATE` batches, table rebuilds one at a time with foreign keys off; only the owner migrates and readers behind the schema refuse; a product can hold migrations back while an older binary shares the file. | — |
| C3 | **Consumer cursors**: `{consumer, source, incarnation, seq}` committed in the consumer's transaction, with the cold-start policy declared. This is S3's resume point. It also provides **`min_consumer_cursor(source)`** over the consumers registered as must-see (S6), which a product's delete paths use as a **retention fence**: rows above the slowest must-see cursor are not deleted. A consumer that isn't registered as must-see accepts that pruned rows are never seen, which is fine for a projector that re-reads state. | G1, Q8 |
| C4 | **Idempotency keys**: a unique `(scope, key)`, and the key is the identity (T-07407): a replay answers from the stored result and never performs again, with no request-content comparison; retention is declared. These are S3's effect dedupe. | G7 |
| C5 | **Durable timers and periodic tasks**: `fire_at` rows committed with state, overdue rows fire once on start; registered intervals with a status op. | G10 (durable half) |
| C7 | **Retention helpers**: chunked deletes, `incremental_vacuum` drain, and `retained_from()` kept accurate for S1. | Q8 |

## 6. Wire and evidence

| # | Work | Gap |
|---|---|---|
| D1 | **Idempotency on wire ops**: an op declares `idempotency: {field}` and dedupes through C4, so a call cut off by `registry_generation_moved` is safe to resend. | G7 |
| D2 | **Cause on receipts**: an optional `cause` (the ledger seq of the event the handler was processing, an envelope id or an action id), carried on the receipt and on `ingest.settled`. S3 fills it in automatically for cursored handlers. | Q6 |

## 7. Conformance and guards (G13)

| # | Claim | Grade |
|---|---|---|
| F0 | **A cursored subscription never skips**: across a lag, a provider reload and a kernel restart, the handler sees every *existing* ledger event after its committed cursor, in order, with interior holes and compacted payloads present in the source. A must-see consumer's unconsumed rows survive pruning (the C3 fence). | cardo-store and runtime test over S2 with holes; break mode drops the pull fallback |
| F1 | A cursored handler that crashes between effect and cursor sees the event again, and its C4 key stops the effect from repeating. | test with a kill between handler and commit |
| F2 | A rebuilt projection equals the live projection. | generic guard for rebuildable documents |
| F3 | A cursor that meets an incarnation change, or falls behind `retained_from`, resets under its declared policy and never silently skips. | cardo-store test plus ingest class |
| F4 | The post-commit hub never announces an uncommitted row, and never announces out of order. | S2 property test with a kill between commit and announce |
| F5 | `events.subscribe {after}` off the ring on a durable source replays from the ledger; on a ring-only source it still refuses `lag`. | `replay` class extended; break mode answers `lag` for durable sources |
| F6 | An idempotent op resent after a generation move lands once. | wire class; break mode drops the key |
| F7 | The wire suite gains an `HrcProfile` (seat attach with the `[hostSessionId, generation, runtimeId]` fence), graded once the shadow projector exists. | `wire_suite.py` |

## 8. What happens to the rest of the campaign

| Task | Disposition before HRC |
|---|---|
| Q1 | Ruled: library. |
| Q2 | S0: each product's ledger is its own record; the ring is a mount change stream. |
| Q3 | P2. |
| Q4 | Moot for the port (separate processes), except A2. |
| Q5, G4, G5 JS host, G10 on reload | Deferred with consolidation, until the broker-restart finding. |
| Q6 | D2 and S6. |
| Q7 | Not needed: projections are rebuildable, and a reload rebuilds them. |
| Q8 | S0, C3, C7, B3. |
| Q9 | S6 (registry and discovery); declarations by providers wait for G3. |
| G1 | **Track S.** |
| G2 | S8. |
| G3 | Shape fixed by S9; build deferred with consolidation. |
| G5 process worker for any executable | After HRC, only if ACP supervises gateway-discord. |
| G6 | After HRC, with ACP's injector (the action journal on a product connection). |
| G7 | C4 and D1. |
| G8 | Moot. |
| G9 | S2, S5, B1–B7. |
| G10 | C5; timers that survive reload are deferred. |
| G11 | P1 and P3. |
| G12 | Unsupported: federation stays HRC code. |
| G13 | F0–F7. |

After HRC, for ACP: a leased work queue, the action journal on a product connection (G6), and the process worker for any executable (G5). ACP also adopts S2 as its ledger.

## 9. Order and how each item ships

1. **Findings:** P1, P2, then S0 (which needs P2), then P3, P4 and P5.
2. **Direct builds:** A1, A2 and A4; A3 alongside them.
3. **Spec 1 to Daedalus: cardo subscriptions v1.** S1–S4, S6, S9, C3, C4, C7, with F0, F1, F3 and F4. This is the top item, and it carries the store primitives it needs.
4. **Spec 2 to Daedalus: projections from a product store.** S5, B1, B3, B4, B6, B7, E4, with F2. It builds on spec 1.
5. **Direct builds, or small specs:** S7 with F5, S8, C1, C5, D1 with F6, D2.
6. **Measured and graded on the shadow projector** once HRC builds it: A5, F2 on real data, F7.

The HRC port can start once items 1–5 have landed. Item 6 runs alongside the port's first stage.

## 10. Task index

Findings (campaign P-00862): P1+P3 T-11400, P2 T-11383, S0 T-11390.

Build campaign `cardo/pre-hrc`:

| Item(s) | Task |
|---|---|
| P4 ecosystem contract | T-11406 |
| A1 tokio adapter | T-11407 |
| A2 panic policy | T-11408 |
| A3 embedding guide | T-11409 |
| A4 SQLite FTS5 | T-11410 |
| Spec 1: subscriptions v1 | T-11411 |
| 1a: C3, C4, C7 | T-11412 |
| 1b: S1, S2, F4 | T-11413 |
| 1c: S3, S4, F0, F1, F3 | T-11414 |
| 1d: S6 | T-11415 |
| Spec 2: projections | T-11416 |
| 2a: S5, B1, B3 | T-11417 |
| 2b: B4, B6, F2 | T-11418 |
| 2c: B7, E4 | T-11419 |
| S7 + F5 | T-11420 |
| S8 | T-11421 |
| C1 | T-11422 |
| C5 | T-11423 |
| D1 + F6 | T-11424 |
| D2 | T-11425 |
| A5 | T-11426 |
| F7 | T-11427 |

**Status, 2026-10-19 (branch `pre-hrc`):**
- **Done:** items 1–5 of §9.
  - The findings P1–P4 and S0.
  - Spec 1 (APPROVED r3.1) and spec 2 (APPROVED r2.1).
  - The builds A1–A4, C1, C5, 1a–1d and 2a–2c.
  - The wire amendments S7, S8, D1 and D2.
  - New, from P1: the host_incarnation fix (T-11428, K1–K4) and its loggia side (T-11429, K5).
- **Open:** item 6 only, A5 (T-11426) and F7 (T-11427). Both wait for HRC's stage-1 shadow projector.

**Status, 2026-10-20 (`main`; pre-hrc fast-forwarded at 1796e1c):** item 6, measured on HRC's stage-1 kernel (hrc-runtime T-11442).
- **F7 done** (T-11427, 4719099). `wire_suite.py --target hrc` runs the installed hrc-kernel on a private socket over `conformance/hrc_fake.py`, a fake HRC API built from recorded real responses: 9/9 green, 13 N/A derived, and 5/5 red under break. The live kernel is graded read-only (envelope plus discovery equality). It caught HRC handing out an attach descriptor for an ended tmux window, fixed in hrc-runtime 5f7e1bc9.
- **A5 done** (T-11426, 9cc10d1; `just bench-hrc-a5`; numbers in the task's artifact_dir). At 10× the live set: rebuild 1.41 s, commit to subscriber p50 1.1 s at 10/s, catch-up 197 rows/s. The projector's per-batch full read of HRC state dominates every figure (hrc-runtime T-11451). Cardo findings: T-11449 (per-subscriber memory scales with document size and isn't released on close; 21.5 GB at 500 subscribers at 10×) and T-11450 (a full owner queue is reported as "owner stopped").
- **Open:** F2 on real data (T-11447). rebuild_live and bootstrapping are graded only on cardo-proof's seat ledger, not on HRC's own projector.

Deferred in P-00862 (label `deferred-consolidation`): T-11385 Q5, T-11392 G3, T-11393 G4, T-11394 G5, T-11395 G6, T-11399 G10.
