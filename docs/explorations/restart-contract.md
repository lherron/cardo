# Restart contract (P1) and supervision (P3)

> Amendment 2026-11-02 (P-00919, T-12361; kernel record r1.9): HRC’s projection moved to the praesidium kernel, document `praesidium`, with `seat`, `runtime` and `generation` types at `~/praesidium/var/run/praesidium/kernel.sock`. Earlier HRC document and process descriptions below are historical. A5 is closed (T-11426, 9cc10d1); `bench/hrc_a5.py` is retired. Live conformance: `python3 conformance/wire_suite.py --target praesidium --workdir DIR`.

Status: r1, 2026-10-19, clod@cardo:T-11400. Campaign P-00862. Finding, no code. It answers items P1 and P3 of `pre-hrc-cardo-gaps.md` (r6) §2. Lance's port-first ruling (§0 there) frames it. The HRC side is mable@hrc-runtime's `hrc-runtime/docs/proposals/hrc-rust-migration.md` (r2.1); this page cites that document but does not edit it.

Evidence pins: cardo `0b95b6a`, loggia `c7ace7b`, foundry `8c27576`, hrc-runtime `3663ffa4`. Paths are relative to each repo. Each requirement is tagged with where it lands:
- **[spec 1]**: cardo subscriptions v1 (T-11411);
- **[spec 2]**: projections from a product store (T-11416);
- **[direct]**: a direct cardo build outside both specs;
- **[loggia]**, **[HRC]**: the other owners;
- **[exists]**: true at HEAD, with no work owed.

## 0. Result in brief

1. **The first clause of P1 is not true today.** A kernel restart does not mint a new `host_incarnation`: every owner starts at the constant `1`. The resume path therefore cannot tell a new process from the old one, and a mount can resume mid-stream against a different process with no resync. Reproduced below (§1.2). The fix is small, and it is a **[direct]** prerequisite of HRC stage 1, because the stage-1 projector restarts while loggia has it mounted.
2. **Most of the startup order already exists mechanically**: hosts open documents, bind, print a ready line, and ingest runs asynchronously after that. **Two things are missing**: the generic `bootstrapping` read signal, with a defined point where it ends (**[spec 2]**), and the rule that the ready line never waits for bootstrap (**[spec 2]**, with **[spec 1]** supplying the catch-up status).
3. **Cursored subscriptions (S3) resume from the product ledger's cursor and never from anything the kernel process mints.** HRC's ledger incarnation is minted once per database, so an HRC restart resumes and never resets (§2).
4. **Brokers already reattach on HRC's clock, with cardo nowhere on that path.** HRC's warmup runs after its socket accepts and gates only broker input. Requirement: it stays that way when the Rust front embeds cardo (§4).
5. **P3 holds.** launchd keeps supervising hrc-server. The only state exec-in-place would carry across a restart is the listener fd and in-memory state that the contract already rebuilds. Exec-in-place matters only for in-process brokers, which are deferred (G0) (§5).

## 1. What a cardo kernel restart does today

### 1.1 Mechanics at HEAD

| Fact | Evidence |
|---|---|
| The owner's seq starts at 0 in every process. | `crates/cardo-runtime/src/lib.rs:1019` (`seq: 0`), `:1916-1919` (`next_seq`) |
| `host_incarnation` is the constant `1` in every process. Nothing assigns it again. | `lib.rs:988` (field), `:1023` (`incarnation: 1`); no other assignment in the crate |
| Every event body and snapshot carries that constant. | `lib.rs:303` (`event_body`), `:1788-1792` (`snapshot`), `:1804-1808` (`capture`) |
| `resync` returns `{cursor, documents}` and no incarnation. | `crates/cardo-runtime/src/wire.rs:786-807` |
| `events.subscribe {after}` checks `after` only against this process's ring bounds (`after > newest \|\| after < evicted_through` refuses). A cursor from an earlier process that happens to fall within those bounds is accepted. | `lib.rs:1752-1765` |
| The ring is memory-only and starts empty. | `lib.rs:981-987`, `:1020-1022` |
| Every `document.open` mints a new session (wall-clock nanos, pid, counter), so a restarted host serves a reopened document under a new session. | `crates/cardo-core/src/document.rs:963-971` |
| A durability-`none` document opens empty, so its bindings bootstrap. | `crates/cardo-runtime/src/core_adapter.rs:794-806`; `docs/cardo-ingest-v1.md` §2.2 |
| On the wire, a fence's `host_incarnation` is filled from the server's own snapshot, so the owner's `host_incarnation_conflict` check (`lib.rs:1217-1221`) cannot fire for a wire client. Across a restart, a stale wire write is refused `stale_session` instead. | `wire.rs:746-749`; `core_adapter.rs:369-378` |
| Wire v2 §3.1 rules that a restart restarts the seq space **and mints a new `host_incarnation`**, and that a client seeing it change resyncs. The code implements the first half only. | `docs/cardo-wire-v2.md` §3.1 |

How loggia's mount recovers (`Sources/MountKit/Mount.swift`):
- On reconnect it resumes `events.subscribe {after: previousCursor}` (`:197`, `:207-215`, recorded as `reattached: in_ring`).
- It runs `resync` only on a `lag` refusal (`:216-225`).
- It detects a new process in two ways: a `host_incarnation` change on an event (`:351-354`), or the cursor going backwards on a `resync` (`:302-304`). An in-ring resume triggers neither.

### 1.2 Reproduction

`cardo-ui` was built from `0b95b6a`. The script started it, ran `resync` and `events.subscribe {after: 0}`, stopped it, started it again on the same socket and state directory, and then subscribed with the first process's cursor. Output, trimmed:

```json
"process1": {"pid": 1591, "resync_cursor": 8, "documents": {"ui": ["s-18e00adc9b711620-637-0", 0]},
             "event_host_incarnations": [1], "resync_keys": ["cursor", "documents"]},
"process2": {"pid": 1717, "resync_cursor": 8, "documents": {"ui": ["s-18e00adcb9baa060-6b5-0", 0]},
             "event_host_incarnations": [1],
             "subscribe_after_process1_cursor": {"ok": true, "result": {"cursor": 8, "replayed": 0}}}
```

- Both processes stamp `host_incarnation: 1`.
- The new process accepts the old process's cursor 8 as on the ring and replays nothing, although the `ui` document now has a different session.
- A mount resuming this way keeps the old session and the old rows, and its `generation` counter does not move.

**Consequence for HRC stage 1.** A projector restart rebuilds its `none` document from empty, committing many receipts during bootstrap. A loggia mount that reconnects (backoff 0.5 s to 8 s, `Mount.swift:40`) after the new process has passed the mount's old cursor resumes at that cursor. It then misses every earlier receipt of the rebuild, including removals, and shows the old rows until something forces a `resync`. For `cardo-ui` the window is narrower: the mount must have seen no write since the start before the restart. It is the same defect.

### 1.3 Requirements: incarnation and mount resync

| # | Requirement | Lands |
|---|---|---|
| K1 | The owner mints `host_incarnation` at `RuntimeOwner::start` as a `u64` that differs from every earlier process of the same kernel: wall-clock nanoseconds at start, the same source `mint_session` uses. It is not persisted and not configured. | [direct] |
| K2 | `resync` and the `events.subscribe` reply carry `host_incarnation`. | [direct] |
| K3 | `events.subscribe` accepts `incarnation` beside `after`. If it differs from the current incarnation, the subscribe refuses `lag`, with details `{after, incarnation, current_incarnation}`. The connection stays reusable, as for an off-ring refusal today. The argument stays optional so current clients keep working. This is HRC's own rule on `/v1/events/bounded-stream`: "a replacement at this seam must never make the numeric cursor admissible" (`hrc-server/src/event-handlers.ts:584-594`). | [direct] |
| K4 | Wire class assertion: restart `cardo-proof` between a `resync` and a resume. `{after: c, incarnation: old}` refuses `lag`. Break mode: the proxy strips `incarnation`, and the check goes red. §1.2 is the red proof against today's code. | [direct] |
| K5 | The mount stores the incarnation from `resync` and sends it on every resume. The "cursor went backwards" heuristic (`Mount.swift:302-304`) can then go. | [loggia] |
| K6 | Write fencing is unchanged. A wire client's write from before the restart is refused `stale_session` by the new session (`core_adapter.rs:369-378`). K1 does not change how fences are checked. | [exists] |

K1 to K4 belong with T-11420, which already changes `events.subscribe {after}`, but they cannot wait for its slot (§9 item 5). HRC stage 1 needs them, and S7 is a stage-2 item. I recommend a separate small task, before stage 1.

## 2. Cursored subscriptions (S3): what restart requires

S3 does not exist yet: there is no `LedgerSource` or `subscribe_cursored` in `crates/`. Today's only durable resume point is the ingest cursor node, which commits in the document (`docs/cardo-ingest-v1.md` §1.1, §3.2; `core_adapter/ingest.rs:229-276`).

| # | Requirement | Lands |
|---|---|---|
| C1 | A cursored subscription resumes from its C3 cursor `{consumer, source, incarnation, seq}` in the product store. It never uses `host_incarnation`, the ring, or anything else a kernel process mints. A kernel restart therefore never resets a cursored subscription by itself. | [spec 1] |
| C2 | The `incarnation` in a C3 cursor is the **ledger's**. HRC mints `ledger_incarnation_id` once per database, in migration `0044` (`hrc-store-sqlite/src/migrations/schema-migrations-session-index.ts:507-519`). An HRC restart keeps it, so a consumer resumes with no rebuild (migration §3 gate 4). Only a database replacement changes it, and that resets under the declared policy (F3). | [spec 1] (shape); [exists] (HRC) |
| C3 | On start, a subscription reads its cursor and compares the incarnation with `source.incarnation()`, resetting on a mismatch (F3). It then pulls `read_after` up to `head()`, and only then joins live. The post-commit wake hub is in memory and starts empty, so start never waits for a wake, and the pull covers whatever was committed while the process was down. | [spec 1] |
| C4 | An external-effect handler cut off by a restart, after its intent commit and before its cursor commit, sees the event again. It finds its intent or C4 key and answers `uncertain`, never redoing the effect. F1 grades it with a kill. | [spec 1] |
| C5 | Subscriptions are runtime state, as ingest bindings are (ingest v1 §3.2, last bullet). The product registers them again at start. S6 status reports each one as catching up until its cursor reaches the `head()` sampled when it started. That is the catch-up point §3 uses. | [spec 1] |
| C6 | F0's restart leg is a real process boundary: drop the `RuntimeOwner`, start a new one against the same store file, and check that no existing event is skipped. An owner reset inside one process doesn't count. | [spec 1] |
| C7 | Starting a subscription and its catch-up never gate the socket bind or the ready line. Catch-up runs off the owner thread (B1), so wire reads keep answering. | [spec 1] |

## 3. Startup order

The contract is: the socket accepts, then projections bootstrap (reads answer `bootstrapping: true`), then the kernel is ready.

| Step | Today | Requirement |
|---|---|---|
| 1. Compose the owner and enable the registry. | Exists: `crates/cardo-ui/src/main.rs:124-138`, `crates/cardo-proof/src/serve.rs:27-34`. | [exists] |
| 2. Open documents. A persistent document loads from its file; a `none` projection opens empty. | Exists: `cardo-ui/src/main.rs:140-146`; `core_adapter.rs:794-806`. | [exists] |
| 3. Bind the wire socket and accept. | Exists, after step 2: `cardo-ui/src/main.rs:148`, `cardo-proof/src/serve.rs:37`, foundry `crates/foundry-kernel/src/main.rs:372`. Foundry takes its subscriptions before the bind so nothing after start is missed (`:355-366`). | [exists] |
| 4. Ready line. | Exists: cardo-ui prints `{"status": "serving", …}` after the bind (`main.rs:148-153`), and foundry prints `{"ready": …}` (`main.rs:389-397`). A host supervisor waits on it for at most 30 s (loggia `Sources/Host/UIKernelSupervisor.swift:23`, `:182-185`). | **R1:** the ready line means "accepting". It is printed after the bind and never waits for bootstrap: a full rebuild over `hrc_events`-sized history (A5, not yet measured) can outlast the 30 s timeout, and the supervisor would then kill a healthy kernel. [spec 2] |
| 5. Bindings and cursored subscriptions catch up while the socket answers. | Mechanically, this already exists. Ingest runs from the owner's poll loop after the bind (`lib.rs:1067-1090`), so reads are answered while a binding bootstraps. Foundry relies on this. | [exists] for ingest; C7 for S3. |
| 6. Reads answer `bootstrapping: true`. | **Not in cardo.** Foundry has it as product code: `situation.read` requires a `bootstrapping` field (`crates/foundry-domain/src/declarations.rs:344-346`), derived from whether the ingest cursor node is absent or still listing (`crates/foundry-domain/src/situation.rs:20-29`). Its watch matcher suppresses matches while it is set (`crates/foundry-kernel/src/watches.rs:283`). | **R2:** cardo reports `bootstrapping` per rebuildable document on every read of it: in `resync`'s document entries and in `document.query`'s result. It is set from open until every binding that feeds the document has reached its catch-up point (C5). [spec 2] (B6) |
| 7. Ready (`bootstrapping: false`). | Not in cardo. | **R3:** the change to `false` is visible on the event stream, so a mount or watcher learns it without polling. The spec picks the event. [spec 2] |

What a mount sees while a document bootstraps:
- It attaches, receives partial rows with `bootstrapping: true`, and receipts fill in the rest. It needs no special reconnect.
- A burst of bootstrap commits can push a slow mount off the ring. The mount then resyncs, which is correct but costly. The per-document ring quota (S8) bounds this, and A5 measures it.

## 4. Brokers reattach on their own clock

HRC today (`hrc-server/src`):

| Fact | Evidence |
|---|---|
| `hrc.sock` accepts from the `HrcServerInstance` constructor, before warmup starts. | `index.ts:477`, `:507-514` (`Bun.serve`), then `:652` (warmup) |
| Warmup reattaches to out-of-process brokers over their unix sockets, replaying `invocation.eventsSince(lastProjectedSeq)`. A miss is never fatal, and the lazy reattach on dispatch is the backstop. | `startup-reconcile.ts:558-570`, `:615-616`, `:637-641` (`broker.warmup.complete`); `broker/controller/bc-attach.ts:61`, `:119` |
| Brokers live in leased tmux servers, outside the daemon. | `broker/runtime-hosting.ts:397`; migration §0 |
| Only broker input waits on warmup. | `turn-admission/routes/broker-headless-input-turn.ts:151-155` (and the interactive twin) |
| `server.start.ready` comes after warmup. | `index.ts:912`, `:945` |
| Measured: 39/39 and 50/50 attached after forced restarts. | `var/agents/references/conventions-full.md:40` |

| # | Requirement | Lands |
|---|---|---|
| H1 | Stage 1. The projector is a separate process that opens `state.sqlite` read-only (B7), so it cannot block warmup, and warmup cannot block it. | [exists] by construction |
| H2 | An HRC restart drops the projector's follow connection. The projector reconnects from its committed cursor on `GET /v1/events/bounded-stream?follow=true&ledgerIncarnationId=…&afterSeq=…` (`server-exact-routes.ts:59-61`; `event-handlers.ts:476-600`) and resumes with no rebuild (C2, migration §3 gate 4). On an incarnation mismatch the route refuses `CURSOR_INVALID` or signals `ledgerReplaced`, so the projector resets and never skips. Confirmed by mable on EN-32380: migration r2.1 had named a nonexistent `/v1/events/follow`, which r2.2 (`0894ed1e`) corrects. The plain `/v1/events?follow=true` (`event-handlers.ts:272-344`) has no incarnation check and is not the projector's route. | [HRC] |
| H3 | Stage 2 onwards. When the Rust front embeds cardo, the kernel's start, its projection bootstrap and its S3 catch-up run beside the warmup chain, and nothing in that chain waits on them. `server.start.ready` and broker input never wait on `bootstrapping`, and cardo's start never waits on `brokerWarmupComplete`. | [HRC], resting on C7 and R1 |

## 5. P3: supervision, scoped to the port

**launchd stays HRC's supervisor.**
- `launchd/com.praesidium.hrc-server.plist:36-57` sets `KeepAlive`, `RunAtLoad`, `ThrottleInterval 10` and `ExitTimeOut 45`.
- SIGTERM runs a graceful shutdown (`hrc-cli/src/cli/handlers-server.ts:727-728`).
- Installs are atomic releases followed by a restart (`conventions-full.md:38`).
- Cardo adds no supervisor. It owes launchd one thing: a process that cannot serve must exit, because a dead owner behind a live HTTP server looks healthy to KeepAlive. That is A2 (T-11408).

**Exec-in-place isn't needed while brokers stay out of process.** It preserves file descriptors across a restart. Here is what a cardo kernel holds across one, and how each piece recovers without exec-in-place:

| Held by the kernel | Recovery without exec-in-place |
|---|---|
| Listener fd | Clients get ECONNREFUSED for about a second. Mounts already retry with backoff (`Mount.swift:10-14`, `:40`). |
| Client connections | Dropped. Mounts reattach: an in-ring resume, or a `resync` once K1 to K5 hold. |
| Ring and seq | Memory-only. Wire v2 §3.1 rules that they restart, and K1 makes the restart visible. |
| Projection documents | Durability `none`, rebuilt (R2, R3). |
| Cursored subscriptions | Resume from C3 (C1 to C3). |
| Broker pipes | **None.** Brokers are separate processes reached over their own sockets, and they reattach (§4). |

Exec-in-place would buy the first row only, which costs a second of reconnect. It becomes relevant only when brokers or their harness pipes live inside the binary, which is consolidation trigger G0 (migration §8). It stays deferred.

**The foundry host pattern stays for kernels a host starts.** loggia supervises `cardo-ui` this way (`UIKernelSupervisor.swift:5-11`):
- a lease file;
- the ready line before anything attaches;
- restart on an unrequested exit, with backoff 0.5 s to 8 s;
- at most five restarts a minute.

The stage-1 projector uses the same pattern (migration §3 "Lifecycle"; §10 recommends Loggia over launchd until a second consumer exists). R1 is the projector's obligation under it. The pattern adds no launchd service and changes no restart authority.

## 6. Work this finding creates

| Item | Where |
|---|---|
| K1 to K4 (minted incarnation, carried on `resync` and subscribe, refused on mismatch, wire class) | New small cardo task, a prerequisite of HRC stage 1. Recommended to clod@cardo:primary. |
| K5 (mount sends the incarnation) | loggia, after K1 to K4. |
| C1 to C7 | Spec 1 (T-11411), in 1c (T-11414) and 1d (T-11415). |
| R1 to R3 | Spec 2 (T-11416), in 2b (T-11418, B6). |
| H2 (the follow route) | Settled: bounded-stream, in migration r2.2. Nothing is owed in cardo. `pre-hrc-cardo-gaps.md` S1 is corrected to match. |
| H3 | HRC stage 2. Nothing is owed in cardo beyond C7 and R1. |
