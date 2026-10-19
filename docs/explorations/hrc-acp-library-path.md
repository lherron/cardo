# HRC and ACP on cardo: the library path

Status: draft r1, 2026-10-19, clod@cardo:primary. Campaign P-00862. **Lance ruled Q1 (T-11381) for HRC: library.** HRC becomes a Rust binary that embeds `cardo-runtime`, as foundry does. It is not a provider inside a shared platform kernel. This page lists every piece of cardo work that should land before the HRC port starts, and the work that should land before the ACP port, so that neither port has to stop and wait for cardo. Assumptions about HRC and ACP are being checked with mable@hrc-runtime:primary (§9).

Evidence comes from two surveys of the TypeScript code (hrc-runtime and agent-control-plane, 2026-10-19), from the cardo specs, and from the live HRC store. Paths are relative to each repo.

## 0. What the library ruling settles

HRC keeps what it owns today, and cardo does not take any of it over:

- **The store.** `state.sqlite` is 20 GB. It holds about 100 migrations, triggers, FTS5, partial unique indexes, more than 35 multi-table transactions, and a ledger kept forever (`hrc_events`, 1.58 M rows; about 27 k on the last day, peaking around 600 a minute). The CLI, ACP, the prune job and the capture verifier also read it from outside the daemon. A whole-document snapshot store cannot hold this, and it doesn't need to. HRC owns its SQLite the way foundry owns `foundry.db` (foundry-on-cardo §3.3).
- **The event record.** `hrcSeq` plus `ledger_incarnation_id` remains the record that ACP, the mail injector and federation consume (Q2). The cardo ring is a change stream over HRC's *projection documents* for mounts. It is not a second record.
- **The HTTP API.** About 110 routes on `hrc.sock`, NDJSON follow streams, the ingest listener and the federation peer listener. hrc-sdk, hcs (Go), ACP and agent-loop call them. The Rust HRC serves the same API, so its clients don't change. The cardo wire is an *additional* socket, the mount surface for loggia and agents.
- **Process model and federation.** launchd KeepAlive, `server.lock`, brokers in leased tmux servers that outlive a restart and reattach by `eventsSince(lastProjectedSeq)`, and federation v1.3. All of this is HRC code ported as HRC code.

What cardo adds to HRC is a set of **projection documents** (live sessions, runtimes, seats and brokers as `doms`) that loggia mounts, discovery-generated agent tools, `query.subscribe`, `resource.attach` for tmux, and shared Rust primitives that HRC and ACP would otherwise each re-write.

The ruling also takes these questions off the HRC path (§8): Q4 (the combined blast radius; HRC and ACP stay separate processes), G8 (calls between kernels), the exec-in-place spike in G11, and the plugin-platform gaps (G3, G4, the JS host in G5, Q5, Q9).

## 1. The migration shape this plan serves

The port runs as a strangler. Each stage is usable on its own and reversible:

1. **Shadow projector.** A Rust `hrc-kernel` binary embeds cardo, opens `state.sqlite` **read-only** beside the live TS daemon, projects it into rebuildable documents, serves the cardo wire, and gets mounted in loggia. This is ecosystem contract §7 step 4, and it tests every cardo primitive below against real HRC data before Rust takes a single write.
2. **Rust HRC takes writes.** It is the same binary with the ported server. The schema is the same and the HTTP API is the same, so the shadow projector becomes the in-process projector, and its wake comes from the commit hub instead of from WAL polling.
3. **ACP ports to the same primitives** (cardo-store ledger, cursors, intents and queues). gateway-discord stays a Node sidecar (§6).

Every item below says which stage needs it.

## 2. Track A: embedding cardo in a large async product

cardo-runtime is synchronous: one owner thread, crossbeam channels, no tokio (`crates/cardo-runtime/src/lib.rs`). Foundry is small enough for that not to matter. HRC is an async HTTP server with hundreds of concurrent streams.

| # | Work | Why HRC/ACP needs it | Stage |
|---|---|---|---|
| A1 | **Async bridge.** Make `KernelClient` calls awaitable without blocking a runtime worker, expose `Subscription` and `resume` as a `Stream`, and make `WireServer` stoppable from async code (the `WireStop` from d4925ae is the start). Prefer a feature-gated `cardo-runtime-tokio` adapter crate over making the core async. | HRC runs axum/hyper over a Unix socket. Blocking the owner channel from request handlers would starve the executor. | 1 |
| A2 | **Owner liveness and panic policy.** If the owner thread panics, the process ends (abort, with a reason on stderr) rather than leaving a client whose calls hang. Also audit the wire and adapter for panics an input can trigger. | Inside HRC, a dead owner with a live HTTP server is the worst outcome: launchd sees a healthy process. A crash is recoverable because brokers reattach. | 1 |
| A3 | **Embedding guide and pin discipline.** Write up how a product pins cardo (foundry pins by git rev, `foundry/Cargo.toml:12-21`), which crates it composes, and how its own SQLite sits beside the kernel. Make foundry's `with_current` hook, unfenced product ops (`fences_on: none`) and product Rust bindings the documented pattern rather than folklore. | Two products would otherwise invent two embedding styles. | 1 |
| A4 | **Workspace SQLite build.** Enable `bundled` rusqlite with **FTS5** (and keep JSON1), then pin one SQLite version across cardo, foundry, HRC and ACP. | HRC uses `transcript_turns_fts` (`broker-migrations-events.ts:306-323`). cardo-agent and foundry already link the same bundled SQLite (`foundry/Cargo.toml:21`). | 1 |
| A5 | **Performance budget at HRC scale.** Measure: a projection document of about 3 k sessions plus about 300 runtimes (live counts: 2,472 active sessions, about 350 non-terminated runtimes); commit rate on the owner at 10 commits/s sustained and 50/s burst; `document.query` and `query.subscribe` fan-out on that document; and rebuild time from `state.sqlite` at startup. Record the numbers; gate nothing (semantics §11.2 style). | HRC restart must be fast enough that broker reattach isn't delayed by a projection rebuild. Query on a large document has never been measured. | 1 |

## 3. Track B: projection documents from a product store

This is G9 reframed. The library model doesn't need a kernel-owned store or a transaction spanning a document and a store. A **document is always derived from the product's store**, rebuildable and with durability `none`, so it never has to commit atomically with SQLite. What's missing is a Rust way to feed it.

| # | Work | Why | Stage |
|---|---|---|---|
| B1 | **Rust ingest bindings.** Today an ingest operation runs only in a Python worker (ingest v1 §3, `cardo-execution/src/worker.rs`). Add an in-process `IngestHandler` (Rust, run off the owner thread) behind the same binding machinery: a cursor value in, upserts and `remove_by_key` plus the next cursor out, committed under the cursor node fence, with coalescing, scheduler, `ingest.status` and `ingest.settled` unchanged. | The HRC projector reads HRC's own SQLite with cursor `{incarnation, hrcSeq}`. A Python worker per HRC kernel would add a process for no reason, and it would read the database from another runtime. | 1 |
| B2 | **Product wakes.** Expose `IngestWaker` as a public handle that a product calls after its own commit (HRC's `LifecycleAppendHub` fires post-commit in seq order, `lifecycle-append-hub.ts:1-80`). For stage 1, provide a generic SQLite source that wakes on a WAL change (stat the `-wal` file on the poll tick). | Stage 1 has no hub, because the TS daemon is the writer. Stage 2 has one. | 1 (WAL), 2 (hub) |
| B3 | **Cursor reset on incarnation change.** This is mostly built: a provider replying `{"reset": true}` gets a reset commit, and a second reset in a row is refused as `ingest_reset_loop` (`core_adapter/ingest.rs:621-629`). What remains is carrying the reset over to Rust handlers (B1) and grading the incarnation case (F4). | `hrc_event_ledger_metadata` can be replaced (`schema-migrations-session-index.ts:511-518`), and the ACP mobile projector already handles `producer_incarnation_changed`. | 1 |
| B4 | **Bounded projections.** Natural-key upsert works today. Add `remove_by_key` sweeps keyed on a "live set" so that a projection holding only *active* sessions drops rows that leave it, plus a declared size note in discovery. | Sessions are never deleted (11 k archived). The document must hold the current situation only (semantics §2.11), not 13.5 k sessions. | 1 |
| B5 | **Per-document ring quota (G2).** Either give each document a share of the 4096-event / 32 MB ring, or let discovery declare the bound per document. | An HRC kernel serves runtimes (chatty: broker projections arrive at up to about 10/s) next to sessions and seats. The runtimes document must not push the other documents' replay off the ring and force loggia to resync. | 2 |
| B6 | **Rules for writing a projection, documented.** A projection is written only by its ingest binding. A client edit to a mirrored fact acts on the owner (an HRC op), and the change comes back through ingest (semantics §2.10). Spell out what a wire client sees during a rebuild: `bootstrapping`, as in foundry §3.4. | This keeps the "document plus store transaction" out of scope for good. | 1 |

## 4. Track C: `cardo-store`, shared SQLite primitives for products

HRC and ACP each hand-roll the same mechanics, ACP in seven separate databases with no atomicity between them (the ACP survey, §1). A new crate, `cardo-store`, provides them **over a connection and transaction the product supplies**, so the product's rows, cursors, intents and timers commit together. It is product-neutral and knows no HRC vocabulary. This is the library-model answer to G1, G7, G9 and G10.

| # | Primitive | HRC today | ACP today | Stage |
|---|---|---|---|---|
| C1 | **Migrations runner**: a numbered ledger table, a batch under `BEGIN IMMEDIATE`, one-at-a-time table rebuilds with foreign keys off, only the owner migrates and other readers refuse a schema that is behind. | `migrations.ts:42-49,220-269`, `database.ts:62-74` | four styles across seven DBs | 2 |
| C2 | **Append ledger**: dense `seq`, a per-database `incarnation`, an append inside the caller's transaction, a **post-commit hub** that announces in seq order only after commit, `tail` (reverse paging), `follow` (replay then live, deduplicated at the high-water mark) and a **bounded stream** with `gap` records. | `event-repositories.ts:273-500`, `bounded-event-stream.ts:56-70`, `contracts-events.ts:111-146` | `coordination_events`, `system_events` | 2 |
| C3 | **Durable consumer cursors** (G1): `{consumer, source, incarnation, seq}` committed in the consumer's transaction with its effect records. An incarnation mismatch returns `reset`. The cold-start policy (from the beginning vs from the head) is explicit, never implicit. | `wrkq_ledger_cursors`, `last_projected_seq` | the injector's in-memory cursors (`policy/controller.ts:100-108`), the T-07643 and T-07620 pitfalls | 2 (ACP critical) |
| C4 | **Idempotency keys** (G7): a unique `(scope, key)` with an optional `request_hash`. A replay answers from the stored result, and a different hash refuses. The retention is declared: forever (HRC's choice) or a window. | `runs`, `steer_contributions`, `inputs` (`broker-migrations-format2.ts:136-165`) | `input_attempts`, `delivery_request_idempotency` | 2 |
| C5 | **Durable timers and periodic tasks** (G10): `fire_at` rows committed with state; on start, overdue ones fire once; periodic tasks registered with an interval and reported in a status op (last run, error, next due) so an agent can answer "is the sweep running?". This is the ingest scheduler's poll-tick pattern, generalized. | 13 loops (`sweep-handlers.ts`, `first-turn-watch.ts`, …) | the 2 s and 5 s dispatchers and the jobs tick (`acp-server/src/cli.ts:1335-1583`) | 2 |
| C6 | **Leased work queue**: claim with a lease, then renew, release or reap, with backoff, max attempts and a TTL. | `runtime_operations` | `acp-jobs` (`scheduler.ts:66-75,299-400`), the input queue, deliveries | 3 |
| C7 | **Retention helpers**: chunked deletes that bound how long the write lock is held, plus a freelist drain with `incremental_vacuum`. | the nightly prune (`com.praesidium.hrc-prune-deltas.plist`, `:121-191`) | none at all (the ACP survey, §1) | 2 |

Decision for Lance: whether HRC adopts C2 for `hrc_events` itself or ports its own ledger code and only shares C1, C3 and C7. The ledger's columns are HRC's, so C2 must take a table the product declares rather than own the schema. The question is open with mable (§9).

## 5. Track D: effects, delivery and idempotency

HRC's external effects are tmux `send-keys -l`, broker spawn and kill, and file writes. None of them is idempotent at the target (`tmux.ts:636-680`). The ACP mail injector is a write-ahead intent machine: commit the intent, call the door, attach the submission, then landing, receipt, uncertain, and a retry capped at 3 strikes. Its incidents (T-09875, T-08394, T-08401, T-10233) are the cost of having no shared model.

| # | Work | Why | Stage |
|---|---|---|---|
| D1 | **Q3 finding: delivery promises.** Per effect: pane input is **at-most-once plus surfaced uncertainty** (never auto-retried after it may have been written), dispatch and steer are **at-least-once deduplicated by key** (C4), and receipts are idempotent at wrkq. Cite the incidents. This is a finding, not code. | Every later effect API depends on this. | 1 |
| D2 | **Generalize the cardo-agent action journal for product effects** (G6). Its lifecycle (Proposed, Running, OutcomeKnown or OutcomeUncertain, DeliveryPending, Delivered, with reconcile on reopen; `cardo-agent-v1.md` §3.2–3.5) matches the injector's intents almost exactly. Needed: the journal opens on a product's connection so intent and state commit together (it has its own `action-journal.sqlite3` today), a host route with no agent caller, and a domain `reconcile` hook. | It gives the injector and HRC's `active_input_deliveries` one tested recovery model instead of two hand-written ones. | 3 |
| D3 | **Idempotency keys on wire ops** (G7, the wire half). An op declares `idempotency: {field}` in discovery; the binding dedupes through C4; a reload-cut call (`registry_generation_moved`) is safe to resend with the same key. | HRC ops exposed on the cardo wire (dispatch or steer from a loggia pane, or a discovery-generated agent tool) must keep HRC's dedupe. | 2 |
| D4 | **Cause on receipts** (Q6). An optional `cause` value the product supplies (an `hrcSeq`, an envelope id, an action id) is carried on the receipt and on `ingest.settled`, so "why did this node change?" is answered with one lookup. | It is the cheapest piece of the Q6 tracing story, and agents debugging the injector need it. | 2 |

## 6. Track E: process, supervision and outside readers

| # | Work | Why | Stage |
|---|---|---|---|
| E1 | **Restart contract, written down.** A kernel restart mints a new `host_incarnation`; every wire cursor goes stale; mounts resync (wire v2 §3.1). Projection documents rebuild before the wire socket accepts. Brokers are HRC's and reattach on their own clock. Pin down that order: socket accepting, then projections bootstrapping (reads answer `bootstrapping: true`), then ready. | The HRC restart doctrine (brokers reattach, measured 39/39 and 50/50) must not wait on cardo. | 1 |
| E2 | **The G11 finding scoped to HRC.** launchd stays the supervisor, and exec-in-place is not needed because brokers live in tmux, not in the daemon's pipes. Keep the foundry host pattern for kernels a host starts. | It takes the exec-in-place spike off the critical path. | 1 |
| E3 | **Generalized process worker** (the escape-hatch half of G5): `WorkerConfiguration` takes any executable, not only `python -m` (`cardo-execution/src/worker.rs`). | It is needed only if ACP supervises gateway-discord (discord.js, Node-only) as a cardo worker. The recommended alternative is for it to stay a standalone bun sidecar talking HTTP, which needs nothing from cardo. | 3, optional |
| E4 | **Readers outside the daemon stay supported.** Document that a cardo-embedding product's store may be opened read-only by other processes (CLI, ACP, prune), and that cardo itself never holds a write lock on the product's file. | `hrc` CLI monitor reads, ACP's twelve direct reads (`real-launcher.ts:557…`) and the capture verifier. | 1 |

## 7. Track F: conformance and guards (G13)

Each claim gets a class with a break mode or an installed-surface guard. Only the claims Lance would notice are included.

| # | Claim | Grade | Stage |
|---|---|---|---|
| F1 | A Rust ingest binding resumes from its cursor after a restart and loses no fact. | ingest class extended; break mode: drop the cursor write | 1 |
| F2 | A rebuilt projection equals the live projection. | installed guard: snapshot the live projection, restart, rebuild, diff to empty | 1 |
| F3 | The post-commit hub never announces an uncommitted row, and never announces out of order. | cardo-store property test with a kill between commit and announce | 2 |
| F4 | A cursor across an incarnation change resets and never skips. | cardo-store test plus ingest class | 1 |
| F5 | An idempotent op resent after `registry_generation_moved` lands once. | wire class; break mode: the proxy drops the key | 2 |
| F6 | An HRC wire profile (`HrcProfile`) passes discovery, query, replay and resources against the shadow projector. | `wire_suite.py` | 1 |

## 8. Off the HRC path, stated so nobody builds them by accident

| Item | Disposition |
|---|---|
| Q4 combined blast radius | Moot: HRC and ACP remain separate processes. The wrkq CLI is unaffected. |
| G3 provider subscriptions, G4 actor model, G5 in-process JS host, Q5 plugin reach, Q9 subscriptions in discovery | The platform and plugin story. Not needed to port HRC or ACP; they keep their campaign tasks. |
| G8 calls between kernels | Moot for HRC: it serves its own ops. Foundry's steer hop is foundry's question. |
| G11 exec-in-place upgrade | Not needed (E2). |
| G12 federation in cardo | Unsupported: HRC federation stays HRC code. A loggia mount of another node's HRC goes over an ssh-forwarded socket when that is wanted, not through federation in cardo. |
| Durable wire journal (semantics §12) | Stays deferred. Event followers use HRC's ledger API. The ring is enough for mounts of projection documents. |
| Non-file document Store (semantics §8.1) | Not needed: projections are durability `none`. |
| Cross-document batches, transactions spanning a document and a store | Unsupported. Documents derive from the store (B6). |

## 9. Assumptions for mable@hrc-runtime to check

1. The Rust HRC keeps the `state.sqlite` schema and the HTTP API compatible through stage 2, so hrc-sdk, hcs, ACP and the outside readers don't change.
2. Brokers, tmux leases, launchd and the restart doctrine port unchanged, and no exec-in-place is needed.
3. `hrcSeq` plus incarnation stays the event record for ACP and federation, and the cardo ring serves only mounts of projection documents.
4. A read-only shadow projector over the live WAL database is safe beside the TS daemon (the outside readers already do this).
5. The first projection documents are live sessions, runtimes and seats. Transcripts and the full history stay out of documents.
6. Whether HRC wants C2 (the shared ledger) or only C1, C3 and C7.
7. The mail injector's intents map onto the action journal lifecycle (D2), and the injector moves with ACP, not with HRC.
8. Federation stays HRC code (§8).
9. Rust clients for `wrkq rpc --stdio`, harness-broker/0.2 and aspd belong to wrkq, HRC and agent-spaces respectively, not to cardo.

## 10. Order

1. **Now (no code):** record the Q1 ruling; revise ecosystem contract §7 step 4 from "fed from ACP" to this shape; write D1 (Q3) and E1/E2 as findings; re-scope the campaign's tasks per §8.
2. **Cardo stage-1 build:** A1, A2, A4, B1, B2 (WAL), B3, B4, B6, E4, F1, F2, F4, then the shadow projector (an HRC-side task) graded by F6, with A5 measured on it. One spec to Daedalus covers B1–B4 (Rust ingest); A1 and A2 are small enough for a direct build.
3. **Cardo stage-2 build:** the `cardo-store` spec to Daedalus (C1–C5, C7, F3), plus D3, D4, B5 and B2 (hub). The HRC port starts after this.
4. **Cardo stage-3 build:** C6, D2 and E3 if wanted. The ACP port starts after this.
