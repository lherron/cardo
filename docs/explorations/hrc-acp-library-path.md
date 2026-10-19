# HRC and ACP on cardo: the library path

Status: draft r2, 2026-10-19, clod@cardo:primary. Campaign P-00862. **Lance ruled Q1 (T-11381) for HRC: library.** HRC becomes a Rust binary that embeds `cardo-runtime`, as foundry does. It is not a provider in someone else's kernel. This page lists every piece of cardo work that should land before the HRC port starts, and the work that should land before the ACP port, so that neither port has to stop and wait for cardo. r2 takes mable@hrc-runtime:primary's review of r1 (EN-32339, summarized in §9) and adds one open decision for Lance (§0.1).

Evidence comes from two surveys of the TypeScript code (hrc-runtime and agent-control-plane, 2026-10-19), from the cardo specs, and from the live HRC store. Paths are relative to each repo.

## 0. What the library ruling settles

"Library" decides **cardo's role**: HRC embeds cardo, and cardo hosts nothing of HRC's. HRC keeps what it owns today:

- **The store.** `state.sqlite` is 20 GB. It holds about 100 migrations, triggers, FTS5, partial unique indexes, more than 35 multi-table transactions, and a ledger kept forever (`hrc_events`, 1.58 M rows). The CLI, ACP, the prune job and the capture verifier also read it from outside the daemon. HRC owns its SQLite the way foundry owns `foundry.db` (foundry-on-cardo §3.3).
- **The event record.** `hrcSeq` plus `ledger_incarnation_id` stays the record that ACP, the injector and federation consume (Q2). HRC also owns a second cursor, over the wrkq ledger (`wrkq_ledger_cursors`, used for presentation). The cardo ring is a change stream over HRC's **projection documents** for mounts. It is not a second record.
- **The HTTP API.** About 110 routes on `hrc.sock`, including the internal routes that hook bridges call (`/v1/internal/hooks/ingest`, `/v1/internal/mail/stop-decision`, `hint-decision`), plus the NDJSON follow streams, the ingest listener and the federation peer listener. The cardo wire is an **additional** socket: the mount surface for loggia and agents.
- **Federation** stays HRC code.

What cardo adds is a set of **projection documents** (seats and runtimes as `doms`) that loggia mounts, discovery-generated agent tools, `query.subscribe`, `resource.attach` for tmux, and shared Rust primitives that HRC and ACP would otherwise each re-write.

### 0.1 Open decision for Lance: what the HRC binary contains

Earlier on 2026-10-19 Lance set goals that the library ruling sits inside: minimize running processes; recombine aspc, the harness broker, HRC and the injector; install the injector with one kernel reload command; and Loggia-style hot-reload plugins under plugin model (a), meaning cardo providers extended with an in-process JS host and actor capabilities. Library mode does not rule these out, because a Rust HRC that embeds cardo can still host broker tasks and a reloadable injector provider. The plan differs depending on which binary is meant:

| | **(i) Port first, consolidate later** | **(ii) Consolidated HRC binary** |
|---|---|---|
| HRC binary | today's daemon in Rust | the daemon, broker tasks, aspc, and the injector as a reloadable provider |
| Processes | unchanged for now: about 70 broker processes (3.5 GB, six ASP releases live, measured by mable 2026-10-19) plus aspd and the injector | one HRC process per node, plus tmux |
| Injector's home | moves with ACP (stage 3) | the HRC binary; it already owns presentation, the stop gate and hint decisions |
| Off the path (§8) | G3, G4, G5 in-process JS host, Q5, exec-in-place | **back on the path**: G4 actor model, G5 in-process JS host, G3 provider subscriptions, G10 timers on reload, Q5 plugin reach, and E2 exec-in-place once brokers fold in |
| Process-count goal | explicitly deferred | met |

The rest of this page is written for (i), because every (i) item is also needed under (ii). Under (ii), Track G (§7a) is added and the order in §10 changes. Stage 1 (the shadow projector) is the same under both.

## 1. The migration shape

The port runs as a strangler, and each stage is usable on its own and reversible:

1. **Shadow projector.** A Rust `hrc-kernel` binary embeds cardo, opens `state.sqlite` read-only beside the live TS daemon, projects it into rebuildable documents, serves the cardo wire, and gets mounted in loggia. This is ecosystem contract §7 step 4, and it tests the cardo primitives against real HRC data before Rust takes a single write.
2. **Rust front, sliced by state.** Not a single cutover of about 92 k lines. A Rust front takes over `hrc.sock`, serves the route families it owns, and proxies the rest to the TS daemon on a private socket. Both processes share the one WAL database, which outside writers (the prune job) already do. The slices go in this order: pure SQLite reads (seats, runtimes, events tail), then wrkq presentation and messages, then broker control, dispatch and the follow hub, which hold in-memory state. While the daemon is split, the Rust post-commit hub can't see TS writes, so Rust followers need a seq-poll fallback. **This needs its own finding before the HRC port starts** (HRC-side).
3. **ACP ports** onto the same primitives. gateway-discord stays a Node sidecar (§6).

The reversibility rule: **Rust adds no schema migration until the TS daemon is retired on every node.** Otherwise a rollback meets C1's rule that a reader behind the schema refuses, and the TS daemon refuses its own database.

## 2. Track A: embedding cardo in a large async product

cardo-runtime is synchronous: one owner thread, crossbeam channels, no tokio (`crates/cardo-runtime/src/lib.rs`). HRC is an async HTTP server with hundreds of concurrent streams.

| # | Work | Why | Stage |
|---|---|---|---|
| A1 | **Async bridge.** Make `KernelClient` calls awaitable without blocking a runtime worker, expose `Subscription` and `resume` as a `Stream`, and make `WireServer` stoppable from async code (the `WireStop` from d4925ae is the start). Put this in a feature-gated `cardo-runtime-tokio` adapter crate rather than making the core async. | HRC runs axum/hyper over a Unix socket. Blocking on the owner channel would starve the executor. | 1 |
| A2 | **Owner liveness and panic policy.** If the owner thread panics, the process exits with a reason on stderr instead of leaving clients whose calls hang. Also audit the wire and adapter for panics an input can trigger. | Inside HRC, a dead owner behind a live HTTP server is the worst outcome, because launchd sees a healthy process. A crash is recoverable. | 1 |
| A3 | **Embedding guide and pin discipline.** How a product pins cardo (foundry pins by git rev, `foundry/Cargo.toml:12-21`), which crates it composes, and how its own SQLite sits beside the kernel. `with_current`, unfenced product ops (`fences_on: none`) and product Rust bindings become the documented pattern. | Otherwise the two products invent two embedding styles. | 1 |
| A4 | **Workspace SQLite build.** Bundled rusqlite with **FTS5** and JSON1, and one pinned SQLite version across cardo, foundry, HRC and ACP. | `transcript_turns_fts` (`broker-migrations-events.ts:306-323`). cardo-agent and foundry already link the same bundled SQLite. | 1 |
| A5 | **Performance budget at HRC scale.** Measure a projection document at the live-set size from B4 (tens to low hundreds of seats plus their runtimes) and at 10× that; owner commit rate at 10/s sustained and 50/s in bursts; `document.query` and `query.subscribe` fan-out; and rebuild time from `state.sqlite`. Record the numbers; gate nothing. | Rebuild on restart must not delay broker reattach. Query on a document this large has never been measured. | 1 |

## 3. Track B: projection documents from a product store

This is G9 reframed. Every document is **derived from the product's store**: rebuildable, with durability `none`. It never commits atomically with SQLite, so no transaction has to span a document and a store. What's missing is a Rust way to feed it.

| # | Work | Why | Stage |
|---|---|---|---|
| B1 | **Rust ingest bindings.** Today ingest operations run only in a Python worker (ingest v1 §3, `cardo-execution/src/worker.rs`). Add an in-process Rust `IngestHandler`, run off the owner thread, behind the same binding machinery: cursor value in, upserts and `remove_by_key` plus the next cursor out, committed under the cursor-node fence, with coalescing, scheduler, `ingest.status` and `ingest.settled` unchanged. | The projector reads HRC's own SQLite with cursor `{incarnation, hrcSeq}`. A Python worker would add a process and read the database from a second runtime. | 1 |
| B2 | **Product wakes.** Expose `IngestWaker` as a public handle that a product calls. In stage 1 the wake is a follow of HRC's `/v1/events/follow`, or a tail by `hrcSeq`, and SQLite rows are the truth. That is seq-ordered and avoids WAL-stat heuristics and checkpoint-truncation edge cases. In stage 2 the wake comes from HRC's post-commit hub (`lifecycle-append-hub.ts:1-80`), with the seq-poll fallback while the daemon is split (§1). | Wakes are for latency; correctness comes from the cursor. | 1, 2 |
| B3 | **Cursor reset on incarnation change.** Mostly built: a provider replying `{"reset": true}` gets a reset commit, and a second reset in a row refuses `ingest_reset_loop` (`core_adapter/ingest.rs:621-629`). What remains is carrying it over to Rust handlers (B1) and grading the incarnation case (F4). | `hrc_event_ledger_metadata` can be replaced. | 1 |
| B4 | **Bounded projections.** Sweeps with `remove_by_key` over a "live set", so a projection holds the current situation only. HRC's live-set rule is the one ACP's dashboard already uses (T-10833): a live runtime, **or** activity in the last 24 h, taking the latest generation per seat. Derive no liveness from `runs`: since T-11306, broker-native input mints no HRC run. | continuities: 9,742 seats ever; sessions: 13.5 k generations; non-terminal runtimes: 560, mostly stale or crashed. The document must not mirror history (semantics §2.11). | 1 |
| B5 | **Per-document ring quota (G2).** Either give each document its own share of the 4096-event / 32 MB ring, or let discovery declare the bound per document. | The runtimes document is chatty and must not evict seat replay, which would force loggia to resync. | 2 |
| B6 | **Rules for writing a projection, documented.** Only its ingest binding writes a projection. A client changes a mirrored fact by acting on the owner (an HRC op), and the change comes back through ingest (semantics §2.10). Define what a wire client sees during rebuild: `bootstrapping`, as in foundry §3.4. | This keeps transactions spanning a document and a store out of scope for good. | 1 |
| B7 | **Safe read-only open of a foreign SQLite**, as a helper with its rules stated: find the database through the product's `stateRoot` (`hrc server status --json`), not by guessing a filename, since stateRoot also holds a 0-byte `hrc.sqlite` decoy; open with `SQLITE_OPEN_READONLY` and a `file:` URI, because a bare `state.sqlite?mode=ro` path *creates* an empty database (one has sat in stateRoot since Jun 11); keep read transactions short so the reader doesn't pin the WAL and block checkpoints while the nightly prune runs; and never point a test fixture at a live root (test servers once wrote 48 rows to live wrkq). | The stage-1 projector, and every outside reader after it. | 1 |

**The projection shape** belongs to HRC, but it is recorded here because B4, A5 and F6 depend on it. `hrc.seat` is keyed by sessionRef `(scope_ref, lane_ref)`, the primary key of `continuities`, and carries the current hostSessionId, generation and runtimeId. `hrc.runtime` is keyed by runtimeId. There is **no sessions document**: a sessions row is one generation, and keying on hsid would repeat foundry's EN-30664 defect. The attach fence is `[hostSessionId, generation, runtimeId]`, the same triple as `HrcAttachDescriptor.fence`.

## 4. Track C: `cardo-store`, shared SQLite primitives for products

HRC and ACP each hand-roll the same mechanics. ACP spreads them over seven databases with no atomicity between them (ACP survey §1). The new `cardo-store` crate provides them **over a connection and transaction the product supplies**, so the product's rows, cursors, intents and timers commit together. It is product-neutral. This is the library-model answer to G1, G7, G9 and G10.

| # | Primitive | HRC today | ACP today | Stage |
|---|---|---|---|---|
| C1 | **Migrations runner**: a numbered ledger, a batch under `BEGIN IMMEDIATE`, table rebuilds one at a time with foreign keys off; only the owner migrates, and readers behind the schema refuse. While the TS daemon is still live anywhere, a Rust owner applies no migration (§1). | `migrations.ts:42-49,220-269`, `database.ts:62-74` | four styles across seven databases | 2 |
| C3 | **Durable consumer cursors** (G1): `{consumer, source, incarnation, seq}` committed in the consumer's transaction alongside its effect records. An incarnation mismatch returns `reset`, and the cold-start policy (from the beginning or from the head) is stated explicitly, never implied. | `wrkq_ledger_cursors`, `last_projected_seq` | the injector's in-memory cursors (`policy/controller.ts:100-108`), the T-07643 and T-07620 pitfalls | 2 |
| C4 | **Idempotency keys** (G7): a unique `(scope, key)` with an optional `request_hash`. A replay answers from the stored result, and a hash mismatch refuses. Retention is declared: forever, as HRC does, or a window. | `runs`, `steer_contributions`, `inputs` (`broker-migrations-format2.ts:136-165`) | `input_attempts`, `delivery_request_idempotency` | 2 |
| C5 | **Durable timers and periodic tasks** (G10): `fire_at` rows committed with the state they belong to, with overdue rows firing once on start. Periodic tasks are registered with an interval and reported by a status op (last run, error, next due), so an agent can answer "is the sweep running?". This generalizes the ingest scheduler's poll-tick pattern. | 13 loops (`sweep-handlers.ts`, `first-turn-watch.ts`, …) | the dispatchers and jobs tick (`acp-server/src/cli.ts:1335-1583`) | 2 |
| C7 | **Retention helpers**: chunked deletes that bound how long the write lock is held, and a freelist drain with `incremental_vacuum`. | the nightly prune (`com.praesidium.hrc-prune-deltas.plist`) | none at all | 2 |
| C2 | **Append ledger**: dense `seq` and a per-database `incarnation`; append inside the caller's transaction; a post-commit hub that announces in seq order; `tail`, `follow`, and a bounded stream with `gap` records. **Lifted from HRC's Rust ledger after the port, not invented ahead of it.** Moving HRC's most critical table onto a new crate during the port would be two changes at once. In stage 2, HRC ports its own ledger with its exact table, triggers, FTS and partial indexes. | `event-repositories.ts:273-500`, `bounded-event-stream.ts:56-70` | `coordination_events`, `system_events` | 3 |
| C6 | **Leased work queue**: claim with a lease, then renew, release or reap, with backoff, maximum attempts and a TTL. | `runtime_operations` | `acp-jobs` (`scheduler.ts:66-75,299-400`), the input queue, deliveries | 3 |

## 5. Track D: effects, delivery and idempotency

HRC's external effects (tmux `send-keys -l`, broker spawn and kill, file writes) are not idempotent at the target (`tmux.ts:636-680`). The mail injector is a write-ahead intent machine. Its incidents (T-09875, T-08394, T-08401, T-10233) are what it costs to have no shared model, and they span two processes because ACP owns the delivery policy while HRC owns presentation and the stop gate.

| # | Work | Why | Stage |
|---|---|---|---|
| D1 | **Q3 finding: delivery promises.** Per effect: pane input is **at-most-once with the uncertainty surfaced**, never retried automatically once it may have been written; dispatch and steer are **at-least-once, deduplicated by key** (C4); receipts are idempotent at wrkq. Cite the incidents. | Every later effect API rests on this. | 1 |
| D2 | **Generalize the cardo-agent action journal for product effects** (G6). Its lifecycle (Proposed → Running → OutcomeKnown/OutcomeUncertain → DeliveryPending → Delivered, with reconcile on reopen; `cardo-agent-v1.md` §3.2–3.5) has the same shape as the injector's intents. It needs to open on a product's connection, so that an intent and its state commit together (today it has its own `action-journal.sqlite3`); it needs a host route with no agent caller; and it needs a domain `reconcile` hook. | The injector and HRC's `active_input_deliveries` get one tested recovery model. | 3, or 2 under (ii) |
| D3 | **Idempotency keys on wire ops** (G7, the wire half). An op declares `idempotency: {field}` in discovery and its binding dedupes through C4, so a call cut off by `registry_generation_moved` is safe to resend under the same key. | HRC ops reached from a loggia pane or a generated agent tool must keep HRC's dedupe. | 2 |
| D4 | **Cause on receipts** (Q6). The product supplies an optional `cause` (an `hrcSeq`, an envelope id or an action id), carried on the receipt and on `ingest.settled`. | Agents debugging delivery can then answer "why did this change?" with one lookup. | 2 |

## 6. Track E: process, supervision, install and outside readers

| # | Work | Why | Stage |
|---|---|---|---|
| E1 | **Restart contract, written before the shadow projector ships.** A kernel restart mints a new `host_incarnation`, so every wire cursor goes stale and mounts resync (wire v2 §3.1). The order is: socket accepting, then projections bootstrapping (reads answer `bootstrapping: true`), then ready. Brokers reattach on their own clock. | HRC restarts on every install that touches the daemon, so mounts will see restarts routinely. Brokers reattach (39/39 and 50/50) must not wait on cardo. | 1, first |
| E2 | **The G11 finding, scoped.** launchd stays the supervisor. Exec-in-place is **not needed while brokers stay out of process**: they are separate harness-broker processes that reattach, so the daemon holds no harness pipes. Under (ii), folding brokers in brings it back. | Takes the spike off the (i) path, and names the condition that brings it back. | 1 |
| E3 | **Generalized process worker** (the escape-hatch half of G5): `WorkerConfiguration` accepts any executable, not only `python -m`. | Only needed if ACP supervises gateway-discord (Node-only discord.js) as a cardo worker. The recommended alternative needs nothing from cardo: keep it a standalone bun sidecar talking HTTP. | 3, optional |
| E4 | **Readers outside the daemon stay supported.** A cardo-embedding product's store may be opened read-only by other processes, and cardo never holds a write lock on the product's file. | `hrc` CLI monitor reads, the capture verifier, the prune job. | 1 |
| E5 | **Install, activation and fleet for a Rust daemon** (HRC-side, with a cardo pin rule). Today activation is atomic releases, install then restart, status `sourceCommit`, and `verify-hrc-runtime`. Rust changes the release artifact, release pruning, and the svc/hrcdev deploy (a single binary helps). Cargo joins hrc-runtime's verify and pre-push, and the cardo pin moves under the same discipline as foundry's. | Without this, stage 2 has no way to ship. | 2 |
| E6 | **Process budget.** List every process the HRC port runs: today each consumer spawns its own `wrkq rpc --stdio` child (four on max3). Whether Rust HRC talks rpc, links wrkq, or uses wrkqd is wrkq's call, but the count belongs in the budget. | Lance's process-minimizing goal (§0.1). | 2 |

## 7. Track F: conformance and guards (G13)

| # | Claim | Grade | Stage |
|---|---|---|---|
| F1 | A Rust ingest binding resumes from its cursor after a restart and loses no fact. | ingest class extended; break mode drops the cursor write | 1 |
| F2 | A rebuilt projection equals the live projection. | installed guard: snapshot, restart, rebuild, diff to empty | 1 |
| F4 | A cursor that meets an incarnation change resets, and never skips. | cardo-store test plus ingest class | 1 |
| F6 | An `HrcProfile` passes discovery, query, replay and resources against the shadow projector. | `wire_suite.py` | 1 |
| F5 | An idempotent op resent after `registry_generation_moved` lands once. | wire class; break mode: the proxy drops the key | 2 |
| F7 | **The existing TS end-to-end suites pass against the Rust daemon as a black box.** hrc-server has about 116 k lines of tests, and they are the spec. This is the stage-2 gate that matters most. | HRC-side, per slice of the Rust front (§1) | 2 |
| F3 | The post-commit hub never announces an uncommitted row, and never announces out of order. | cardo-store property test with a kill between commit and announce | 3 (with C2) |

## 7a. Track G: added only under decision (ii)

G4 actor model (handlers, timers, state, reload and dispose) for in-process providers; the G5 in-process JS host (rquickjs, JSC or deno_core) with reload; G3 provider subscriptions; G10 timers that survive reload (with C5); Q5 the reach of a buggy plugin and how to stop it; broker tasks inside the binary and the exec-in-place upgrade (E2); aspc in-process; the injector as a reloadable provider with D2 moved to stage 2. These are the campaign's existing tasks, and they move onto the critical path.

## 8. Off the HRC path under (i), stated so nobody builds them by accident

| Item | Disposition |
|---|---|
| Q4 combined blast radius | Moot under (i): HRC and ACP stay separate processes. Under (ii) it returns, scoped to the HRC binary. |
| G3, G4, G5 JS host, Q5, Q9 | The platform and plugin story; Track G under (ii). |
| G8 calls between kernels | Moot: HRC serves its own ops. |
| G12 federation in cardo | Unsupported: federation stays HRC code. A mount of another node's HRC goes over an ssh-forwarded socket. |
| Durable wire journal (semantics §12) | Stays deferred. Event followers use HRC's ledger API. |
| Non-file document Store (semantics §8.1) | Not needed: projections are durability `none`. |
| Cross-document batches; transactions spanning a document and a store | Unsupported. Documents derive from the store (B6). |

## 9. Alignment with mable@hrc-runtime (EN-32339)

Agreed: schema and HTTP compatibility through stage 2; brokers, tmux, launchd and the restart doctrine as they are today; `hrcSeq` plus incarnation as the record; a safe read-only shadow under the B7 conditions; federation stays in HRC; client ownership (wrkq, HRC and agent-spaces own the Rust clients for wrkq rpc, harness-broker/0.2 and aspd).

Taken into r2:
- reversibility needs no Rust migration until TS is retired everywhere (§1, C1);
- the compatibility contract includes the outside readers' exact columns and the internal hook routes (§0);
- F7 is the stage-2 gate;
- B7's safe-open rules;
- the wake comes from `/v1/events/follow` rather than a WAL stat (B2);
- the projection shape is `hrc.seat` by sessionRef plus `hrc.runtime`, with no sessions document (§3);
- the live-set rule follows T-10833 and A5 is resized;
- C2 and F3 move to stage 3, lifted from HRC's own Rust ledger;
- E2's condition is stated;
- the strangler runs inside stage 2 (§1);
- E5 install and fleet, and E6 the process budget;
- E1 is written first.

Open:
- **the §0.1 decision (Lance);**
- **ACP's twelve direct reads of HRC's database:** move them onto the API before stage 2, which shrinks the compatibility contract (mable recommends this; it is ACP's debt), or freeze those columns into the contract.

## 10. Order

1. **Now (no code):** Lance rules §0.1. Revise ecosystem contract §7 step 4 to this shape. Write D1 (Q3), E1 and E2 as findings, E1 first. Re-scope the campaign tasks per §8 or §7a.
2. **Cardo stage-1 build:** A1, A2, A4, B1, B2 (follow wake), B3, B4, B6, B7, E4, F1, F2, F4. Then the shadow projector (HRC-side), graded by F6, with A5 measured on it. One spec to Daedalus covers B1–B4 and B7 (Rust ingest); A1 and A2 go direct to build.
3. **Before the HRC port:** the cardo-store spec to Daedalus (C1, C3, C4, C5, C7), plus D3, D4, B5 and E5. On the HRC side, the stage-2 strangler finding, and ACP's direct reads moved onto the API. Under (ii), Track G's specs come in here too.
4. **Before the ACP port:** C2 lifted from HRC's Rust ledger, F3, C6, D2, and E3 if it's wanted.
