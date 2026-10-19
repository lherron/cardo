# Pre-HRC cardo gaps: what cardo must do before the HRC port

Status: r4, 2026-10-19, clod@cardo:primary. Campaign P-00862. Scope: **cardo work only.** The HRC migration (stages, the strangler, the Rust front, install and fleet, the TS end-to-end gate) is a separate document owned by mable@hrc-runtime: `hrc-runtime/docs/proposals/hrc-rust-migration.md`. HRC-facing facts were checked with mable@hrc-runtime:primary (EN-32339, EN-32342).

## 0. Rulings this rests on

- **Q1 (T-11381): library.** HRC becomes a Rust binary that embeds `cardo-runtime`, as foundry does.
- **Port first, consolidate later** (Lance, 2026-10-19). HRC's processes stay as they are today, because there is no good strategy yet for restarting HRC with brokers inside it. The work for in-process brokers, aspc and plugins (G3, G4, G5's JS host, G10 on reload, Q5) is deferred until a broker-restart finding exists.

Assumptions about HRC, confirmed with mable:
- HRC keeps its own SQLite store (`state.sqlite`, 20 GB).
- Its `hrcSeq` plus incarnation ledger stays the event record.
- Its HTTP API stays.
- Federation stays HRC code.

What HRC needs from cardo:
- **Projection documents:** cardo documents that mirror HRC's live state, `hrc.seat` keyed by sessionRef and `hrc.runtime` keyed by runtimeId.
- A cardo wire socket for loggia mounts and generated agent tools.
- Shared SQLite primitives.

The first consumer that tests all of this is a read-only shadow projector over `state.sqlite` (HRC-side). It is the proving target for most items below.

## 1. Findings (no code), first

| # | Finding | Campaign task |
|---|---|---|
| P1 | **Restart contract.** A kernel restart mints a new `host_incarnation`, every wire cursor goes stale, and mounts resync. The order is: socket accepting, then projections bootstrapping (reads answer `bootstrapping: true`), then ready. Brokers reattach on their own clock and never wait on cardo. Write this first: HRC restarts on every install that touches the daemon, so mounts will see restarts routinely. | G11 |
| P2 | **Delivery promises (Q3).** Pane input is at-most-once with the uncertainty surfaced, never retried automatically once it may have been written. Dispatch and steer are at-least-once, deduplicated by key. Receipts are idempotent at wrkq. Cite T-09875, T-08394, T-08401 and T-10233. P2 must precede the C4/D1 specs. | T-11383 |
| P3 | **Supervision, scoped (G11).** launchd stays HRC's supervisor. Exec-in-place is not needed while brokers stay out of process. The foundry host pattern stays for kernels a host starts. | T-11400 |
| P4 | **Revise ecosystem contract §7 step 4**, which currently says "a rebuildable document fed from ACP", to this shape: HRC embeds cardo and its projections are fed from its own store. | — |
| P5 | **Re-scope the campaign** per §6: record each moot or deferred gap on its task, with its reason. | P-00862 |

## 2. Embedding: cardo inside a large async product

| # | Work | Why HRC needs it | Gap |
|---|---|---|---|
| A1 | **`cardo-runtime-tokio` adapter**: `KernelClient` calls you can await without blocking a worker, `Subscription` and `resume` as a `Stream`, and `WireServer` stoppable from async code. The core stays synchronous. | HRC is an async HTTP server with hundreds of streams; blocking on the owner channel would starve it. | — |
| A2 | **Owner panic policy**: an owner-thread panic ends the process with a reason on stderr, and an audit removes panics an input can trigger in the wire and adapter. | A dead owner behind a live HTTP server looks healthy to launchd. | Q4 (the in-process part) |
| A3 | **Embedding guide**: git-rev pinning (foundry's rule), crate composition, the product store beside the kernel, `with_current`, unfenced product ops (`fences_on: none`), Rust bindings. | One embedding style, not two. | — |
| A4 | **One bundled SQLite** with FTS5 and JSON1, pinned across the workspace and the products that embed cardo. | HRC uses `transcript_turns_fts`. | — |
| A5 | **Performance budget**: a projection at the live-set size (tens to low hundreds of seats plus their runtimes) and at 10× that; commit rate at 10/s sustained and 50/s in bursts; `document.query` and `query.subscribe` fan-out; rebuild time. Recorded, not gated. | It has never been measured at this shape, and rebuild time adds to restart time. | — |

## 3. Projections: rebuildable documents fed from a product store

This is G9 reframed. Documents are derived from the product's store, rebuildable and with durability `none`, so no transaction ever has to span a document and the store.

| # | Work | Why | Gap |
|---|---|---|---|
| B1 | **Rust ingest bindings**: an in-process `IngestHandler`, run off the owner thread, behind the existing binding machinery. Cursor in; upserts, `remove_by_key` and the next cursor out; commit under the cursor-node fence; coalescing, scheduler, `ingest.status` and `ingest.settled` unchanged. Today ingest runs only in a Python worker. | The projector reads HRC's SQLite at `{incarnation, hrcSeq}` with no extra process. | G9, G5 (in-process Rust) |
| B2 | **Public product waker**: the product calls `IngestWaker` from its own code, after its own commit or from following its own event stream. | The stage-1 wake follows `/v1/events/follow`; later wakes come from HRC's post-commit hub. | — |
| B3 | **Reset for Rust handlers**: carry the existing `{"reset": true}` / `ingest_reset_loop` behaviour (`core_adapter/ingest.rs:621-629`) over to B1. | A ledger replacement changes the incarnation. | Q8 |
| B4 | **Live-set sweeps**: remove rows that leave a declared live set in the same commit as the upserts, so a projection holds the current situation only. | HRC has 9.7 k seats ever, but the live set is about a hundred. | — |
| B5 | **Per-document ring quota**: each document gets its own share of the ring, or discovery declares the bound per document. | The chatty runtimes document must not evict seat replay. | G2 |
| B6 | **Written rules for projections**: only ingest writes a projection; a mirrored fact changes through the owner's op; reads during a rebuild show `bootstrapping`. | It closes off a transaction spanning a document and a store for good. | G9 |
| B7 | **Safe read-only open of a foreign SQLite** (helper plus rules): locate it via the product's state root, never by guessing a filename; `SQLITE_OPEN_READONLY` with a `file:` URI (a bare `?mode=ro` path creates an empty database); keep read transactions short so readers don't pin the WAL; test fixtures never point at a live root. | The shadow projector, and E4. | — |
| E4 | **Readers outside the daemon** (doc rule): a product's store may be opened read-only by other processes, and cardo never holds a write lock on it. | HRC's CLI, prune job and capture verifier. | — |

## 4. `cardo-store`: SQLite primitives over the product's own connection

The crate is product-neutral. Every primitive works inside a transaction the product supplies, so the product's rows, cursors and timers commit together.

| # | Primitive | Gap |
|---|---|---|
| C1 | **Migrations runner**: a numbered ledger, a batch under `BEGIN IMMEDIATE`, table rebuilds one at a time with foreign keys off, only the owner migrates, readers behind the schema refuse. A product can hold migrations back while an older binary still shares the file. | — |
| C3 | **Durable consumer cursors**: `{consumer, source, incarnation, seq}` committed in the consumer's transaction, `reset` on an incarnation mismatch, cold start (from the beginning or from the head) declared explicitly. | G1, Q8 |
| C4 | **Idempotency keys**: a unique `(scope, key)` plus `request_hash`; a replay answers from the stored result; a hash mismatch refuses; retention is declared (forever, or a window). | G7 |
| C5 | **Durable timers and periodic tasks**: `fire_at` rows committed with state, with overdue rows firing once on start; registered intervals with a status op (last run, error, next due). This generalizes the ingest poll-tick scheduler. | G10 (the durable half) |
| C7 | **Retention helpers**: chunked deletes that bound how long the write lock is held, and a freelist drain with `incremental_vacuum`. | — |

## 5. Wire and evidence

| # | Work | Gap |
|---|---|---|
| D1 | **Idempotency on wire ops**: an op declares `idempotency: {field}` in discovery, and its binding dedupes through C4, so a call cut off by `registry_generation_moved` is safe to resend. | G7 |
| D2 | **Cause on receipts**: an optional `cause` the product supplies (a ledger seq, an envelope id, an action id), carried on the receipt and on `ingest.settled`. | Q6 |

## 6. Conformance and guards

| # | Claim | Grade | Gap |
|---|---|---|---|
| F1 | A Rust ingest binding resumes from its cursor after a restart and loses no fact. | ingest class; break mode drops the cursor write | G13 |
| F2 | A rebuilt projection equals the live projection. | a generic guard for any rebuildable document: snapshot, restart, rebuild, diff | G13 |
| F3 | A cursor that meets an incarnation change resets and never skips. | cardo-store test plus ingest class | G13 |
| F4 | An idempotent op resent after a generation move lands once. | wire class; break mode drops the key | G13 |
| F5 | The wire suite gains an `HrcProfile` (seat attach with the `[hostSessionId, generation, runtimeId]` fence), graded once the shadow projector exists. | `wire_suite.py` | G13 |

## 7. What happens to the rest of the campaign

| Task | Disposition before HRC |
|---|---|
| Q1 | Ruled: library. |
| Q2 | Answered: each product's ledger is its own record; the ring is a mount change stream. |
| Q3 | P2. |
| Q4 | Moot for the port (separate processes), except for A2. |
| Q5, Q9, G3, G4, G5 JS host, G10 on reload | Deferred with consolidation, until the broker-restart finding. |
| Q6 | D2. |
| Q7 | Not needed: projections are rebuildable, and a reload rebuilds them. |
| Q8 | C3 and B3. |
| G1 | C3. The durable wire journal stays deferred. |
| G2 | B5. |
| G5 process worker for any executable | After HRC, only if ACP supervises gateway-discord. |
| G6 effects (the action journal for product effects) | After HRC, with ACP's injector. |
| G7 | C4 and D1. |
| G8 | Moot. |
| G9 | B1–B7. |
| G10 | C5 (durable timers); timers that survive reload are deferred. |
| G11 | P1 and P3. |
| G12 | Unsupported: federation stays HRC code. |
| G13 | F1–F5. |

Cardo work that is **after HRC, for ACP**: the append ledger plus post-commit hub (lifted from HRC's Rust ledger once it exists), a leased work queue, the action journal on a product connection (G6), and the process worker for any executable (G5).

## 8. Order and how each item ships

1. **Findings:** P1, then P2, P3, P4 and P5.
2. **Direct builds:** A1, A2 and A4; A3 alongside them.
3. **Spec 1 to Daedalus, Rust ingest and projections:** B1–B4, B6, B7, E4, with F1–F3. Then build it.
4. **Spec 2 to Daedalus, `cardo-store`:** C1, C3, C4, C5, C7, with F3's store half. It can be written in parallel with spec 1, after P2.
5. **Direct builds:** B5, D1 (after C4), D2, F4.
6. **Measured and graded on the shadow projector** once HRC builds it: A5, F2 on real data, F5.

The HRC port can start once items 1–5 have landed. Item 6 runs alongside the port's first stage.
