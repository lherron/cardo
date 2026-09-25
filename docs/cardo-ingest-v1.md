# cardo ingest v1

Status: **draft, revision 2** (mable, 2026-09-25): Lance's answers of 2026-09-25 folded in; one advisory Daedalus pass, reviewed with Lance before any change. Nothing here is built. It builds on `cardo-core-semantics-v1.md` at 7555777 and changes none of its rulings. It builds four items that semantics defers "until Foundry adopts": natural keys and upsert (§2.11, §3.3), rebuildable documents and durability `none` (§2.12, §8.1), and the `node` and `absent` read predicates of the node-scoped fence (§4.1). Everything else here is new.

## 0. Why and scope

Foundry and HRCMac each keep a **situational document**: mirrored facts owned by other systems (wrkq tasks, HRC sessions, git, `just` runs) plus observations (semantics §2.9–2.12). They share most of their sources. Lance's direction, 2026-09-25:
- The base ingest facility lives in cardo, so every consumer gets it.
- **Near-realtime by default**, unless a source cannot support it.
- Every source is ours, so each one can offer a **cursor** and **replay**.
- Both pull and push are supported.

In scope: ingest bindings, ingest runs, wakes and coalescing, the scheduler, sources (long-lived watchers), status and events, **event subscription over cardo-wire** (§7.1), and the core pieces they need.

Out of scope:
- the adapters themselves: they are ordinary extension packages (§9);
- the `key`, `children` and `all` predicates, automatic read recording, and general rebase for arbitrary writes.

## 1. The model in one paragraph

An **ingest operation** is an extension operation of a special kind. Given its **cursor value** (read from the document by the runtime and passed in as an argument), it reads what changed at its source since then and returns idempotent **upsert** and **remove-by-key** edits plus the new cursor. It never reads the document. A **binding** attaches one ingest operation to one open document. Three things **wake** a binding: its **source** (a long-lived watcher process that can only wake), an external `ingest.wake` call (a git hook, a `just` observer), and the **scheduler** (a safety-net interval). Wakes coalesce, so a binding runs at most once at a time, plus at most one follow-up. The commit stores the new cursor in the same atomic batch, fenced only on the cursor node. Push supplies the latency and the cursor supplies the correctness: a lost wake costs latency, never data.

## 1.1 Who owns what

"Ingest" names two things here. The **ingest runtime** is cardo's generic machinery, and it knows no source. An **ingest provider** is one source's adapter, a Python extension.

| Layer | Owns | Does not own |
|---|---|---|
| **cardo-core** (§2), useful to any writer, not ingest-specific | natural keys, `upsert`, `remove_by_key`; rebuildable documents and durability `none`; the `node` / `absent` fence predicates | anything about sources, cursors or wakes |
| **ingest runtime** (cardo-runtime + cardo-execution, §3–§7) | bindings; reading and writing each binding's cursor node; the run loop and its cursor-fenced commit; wake coalescing; the scheduler; starting, restarting and reloading source processes; `ingest.*` operations, status and events | what a cursor means, what to read, what the facts are |
| **ingest provider** (Python extension, one per source) | the ingest operation: given a cursor value, read the source and return edits plus the next cursor; the cursor's format and meaning; bootstrap from the current state; the observation node types and their natural keys; the source watcher's logic for *when* to wake | the document, other bindings, whether a run is in flight, retry or timing |
| **product** (Foundry, HRCMac) | which documents to open, which bindings to attach, their config and intervals | ingest mechanics |

- **Coalescing is ingest-specific, and it lives in the ingest runtime.** Only the runtime knows whether a run is in flight, and every provider would otherwise re-implement it. A watcher may still debounce its own wakes, but nothing depends on that.
- **The cursor boundary.** The provider never sees the document. The runtime reads the binding's cursor node from the document, passes the cursor **value** to the provider as an argument, and writes the returned cursor back in the same commit as the facts. The document is simply where the runtime keeps the cursor. It is there because the cursor and the facts must commit, persist, rebuild and reset together: a cursor kept anywhere else could get ahead of or fall behind the data after a crash, and a rebuilt `none` document would need its cursors reset separately.

## 2. Core additions

### 2.1 Natural keys and upsert (builds semantics §2.11 and §3.3 as written)

- A node-type declaration may give `natural_key`: an ordered list of payload or domain-attribute field names whose kinds are `string`, `integer`, `enum` or `boolean`.
- The kernel keeps a per-document index `(type, key values) → node id` and refuses a commit that would make two nodes of one type share a key (`natural_key_conflict`).
- New core edit kinds:
  - `upsert {type, key: {field: value}, payload, domain}`: if a node of `type` with that key exists, replace its payload and domain attributes and keep its id; otherwise create the node with an id from `ids.provision`. The key fields in `payload` and `domain` must equal `key` (`natural_key_mismatch`).
  - `remove_by_key {type, key}`: delete the node with that key if there is one; if there isn't, do nothing. Declared `on delete` reference rules apply as for any delete.
- Both are idempotent, so replaying a range of a source is harmless.
- The receipt reports upserted nodes as created or touched, as usual.

### 2.2 Rebuildable documents and durability `none` (builds semantics §2.12 and §8.1)

- `document.open` accepts `rebuildable: true` and `durability: {"mode": "none"}`. `none` requires `rebuildable`.
- A rebuildable document may contain only node types declared `observation: true` plus `cardo.ingest_cursor` (§3.2). Any other type is refused (`not_rebuildable`). This makes "can be re-ingested" checkable instead of a promise.
- A `none` document starts empty at every open. Every binding's cursor is therefore absent, and each binding bootstraps (§3.3).

### 2.3 Node-scoped fence: the `node` and `absent` predicates only

- The fence form `{kind: "node_scoped", document_id, session, reads: [...]}` is added, with the predicates `node(X) @ r` and `absent(X)` from semantics §4.1. Nodes already carry `updated_revision` (§2.2).
- `key`, `children` and `all` stay deferred until a writer needs them.
- Commit under a node-scoped fence follows semantics §4.2's rule: **never swap a stale candidate**. If the document moved but the predicates hold, commit re-applies the batch to live state and re-runs checks, and the receipt says `rebased: true`. For a batch of upserts and removes by key, re-applying is exact by construction.
- v1 uses this fence only for ingest commits (§3.3). The wire accepts it for any write, so a later decisions writer can use it without a new form.

## 3. Ingest operations and bindings

### 3.1 The ingest operation

A provider declares an operation with `kind: "ingest"`, an input schema for its **binding configuration**, and the node types it writes. The worker receives:

```json
{"cursor": <json or null>, "config": <binding config>, "limit": <max edits>}
```

and returns:

```json
{"cursor": <json>, "edits": [<upsert | remove_by_key>], "more": <bool>}
```

- `cursor: null` means **bootstrap**. The operation reads the source's current state, returns edits that describe it, and returns the source's current cursor. This is the "list" of list-and-watch: a rebuild never replays history from the beginning.
- `more: true` means the batch hit `limit`. The runtime commits it and immediately runs again. Large catch-ups become a series of bounded commits rather than one huge batch.
- The cursor is opaque JSON owned by the source. The kernel stores it and compares it only for equality.
- An ingest operation receives **no document snapshot**, only the cursor value the runtime read for it. It cannot read the document, so it cannot hold a stale premise about it. A source whose logic needs the document is not an ingest source.
- Edits may only use upsert or remove-by-key, on the node types the operation declares (`ingest_edit_refused`).

### 3.2 Bindings

- `ingest.attach {document_id, binding, operation, config, interval_ms?, source?: bool}` attaches a binding. `binding` is a name that is unique per document. It creates no nodes.
- The cursor lives **in the document**, as the node type `cardo.ingest_cursor` with natural key `(binding)` and payload `{cursor, operation, generation}`. The cursor and the content it describes therefore persist, rebuild and roll back together, in one atomic commit.
- `ingest.detach {document_id, binding}` stops the binding and its source. `document.close` detaches every binding on that document. Detaching leaves the cursor node in place, so a re-attach resumes.
- Bindings are runtime state, not persisted. A product re-attaches its bindings at startup. That list is product configuration.

### 3.3 One run

1. The owner reads the binding's cursor node: its value and `updated_revision`, or its absence.
2. The provider worker runs the ingest operation **outside the write lane**, so a slow source read never blocks other writers to the document.
3. The runtime stages the returned edits plus an upsert of the cursor node, fenced `node(cursor) @ r`, or `absent(cursor)` when bootstrapping.
4. Stage, checks and commit follow semantics §4.2. Commits to other nodes in between rebase; they do not refuse.
5. If the cursor predicate fails (the cursor moved or the document was reset), the batch is discarded without a receipt and the binding is marked dirty (§4). The next run reads the new cursor.
6. A worker error, timeout or registry-generation change discards the batch as for any extension operation. The binding records the error and retries with backoff (1 s doubling to 60 s), and any wake resets the backoff.

## 4. Wakes and coalescing

Each binding has one state: `idle`, `running`, or `running + dirty`.

| Event | idle | running | running + dirty |
|---|---|---|---|
| wake | → running | → running + dirty | no change |
| run settles | – | → idle (or → running if `more`) | → running |

- Every wake carries no payload. The cursor makes hints unnecessary, and leaving them out keeps the operation the only source of truth.
- A burst of any size becomes at most two runs.
- Wakes come from:
  - **the source** (§5);
  - **`ingest.wake {document_id, binding}`**, a runtime and wire operation. It is not a write and takes no fence. A git hook or a `just` observer is a one-line wire call;
  - **the scheduler** (§6);
  - **lifecycle**: attach, a source (re)start, and a provider reload each wake the binding, so every change of code or process catches up at once.

## 5. Sources (new)

A **source** is a long-lived watcher process, declared by the provider beside its ingest operation (`source: {entry}`). It exists only to say "something changed".

- **Process:** cardo-execution starts one source process per binding that has `source: true`, separate from the provider's request worker, so watching never blocks ingest calls. It receives the binding config on stdin as one JSON line.
- **Protocol:** the source writes JSON lines to stdout. The only message is `{"wake": {}}`. Anything else is a protocol violation: the process is killed and restarted, and the violation is reported in status. A source has no path to the document.
- **Supervision:** if the process exits or is killed, it is restarted with backoff (1 s doubling to 60 s, reset after 60 s of healthy running). Each (re)start wakes the binding, and the cursor covers whatever changed while it was down.
- **Hot reload:** `registry.reload` of the provider kills the binding's source, starts the new code, and wakes the binding. A run in flight under the old generation is discarded at commit (semantics §3.2), then re-run.
- **Correctness does not depend on the source.** A source that misses events, dies or is not declared costs only latency until the next wake or scheduler tick.

## 6. Scheduler

- Every binding has a safety-net interval: `interval_ms`, default 60,000 ms, and never below 1,000 ms. The interval is measured **from the binding's last settled run, whatever woke it**. It is not a fixed clock: every settled run restarts it. A binding whose source keeps waking it never sees a scheduler tick, and a quiet binding sees one every 60 s.
- A binding without a source is pure pull, and its interval is its latency. A binding with a source is near-realtime, and the interval only bounds the damage of a missed wake.
- The scheduler is one timer thread in cardo-runtime that posts wakes to the owner. It never runs anything itself.

## 7. Status and events

- `ingest.status {document_id?}` lists each binding with: operation and generation; state; cursor revision; last run start, settle, result and edit count; last error and the backoff remaining; and source state (`running` / `restarting` / `none`) with its restart count.
  - This is how a reader answers "is this situation current?" without trusting the data blindly.
- Every settled run publishes `ingest.settled {document_id, binding, receipt_id?, edits, cursor_changed, error?}` in order on the runtime event stream (semantics §7.3). Source restarts and protocol violations publish `ingest.source`.

### 7.1 Event subscription over cardo-wire (new; lifts wire §8's deferral)

Near-realtime ingest is worth little if a reader outside the kernel process has to poll. The Foundry host, which steers seats on watched changes, and the HRCMac UI both read over the wire.

- `events.subscribe {from?: cursor, documents?: [id], kinds?: [kind]}` turns **that connection** into an event stream. The response is `{ok: true, result: {cursor}}`, and every later line on the connection is `{"event": {cursor, kind, document_id?, ...}}`. The connection then accepts no more requests, so the one-response-per-request rule still holds on every request connection.
- Kinds are the runtime's published events (semantics §7.3): `receipt`, `result.settled`, `ingest.settled`, `ingest.source`. The event body is exactly what the in-process subscriber sees.
- `from` resumes after a cursor. A cursor older than the retained window, or a subscriber whose bounded queue overflows, gets `{"event": {kind: "lag"}}` and the stream closes. The client then calls `resync` on a request connection (current documents plus cursor) and subscribes again from that cursor. This is the in-process rule (semantics §7.3) on a socket. A slow subscriber never stalls commands.
- Unknown filter keys or kinds are refused (`invalid_argument`), as for every wire input.

## 8. Near-realtime latency (measured, no target)

Lance has no strict latency requirement yet. The E2E suite still **records** wake to commit (a source wake for a one-fact change, stopped at the commit receipt) and commit to subscriber event, so there is a baseline for a regression to be seen against. Nothing passes or fails on the numbers.

## 9. Adapters are extensions, not cardo

cardo ships the mechanism and knows no product. The adapters are ordinary extension packages (Python providers with an ingest operation, a source and observation node types). **They live in Foundry for now** (Lance, 2026-09-25) and can move to a shared package when HRCMac adopts. Foundry and HRCMac then enable the same packages and attach their own bindings.

- Every source must offer a cursor with replay. Confirming that for each source, and building the gaps, is a Foundry task.
- `wrkp log --after CURSOR` is already one cursor-able, merged project timeline: wrkq mutations, git commits (`wrkp git` hooks), HRC `session.*` facts, and any fact posted with `wrkp post`. A source with no cursor of its own, such as `just`, is expected to post its facts to wrkp instead of getting a direct integration with the kernel (Lance's direction; to be settled in that task). One wrkp provider can then cover several sources with one cursor.

## 10. Deferred

| Deferred | Trigger |
|---|---|
| `key`, `children`, `all` predicates; automatic read recording; general rebase | a decisions writer that contends |
| Payloads on wakes (hints, event batches) | a source whose delta cannot be read back through its cursor |
| Several workers per provider | a provider whose ingest calls queue behind each other |
| Write-lane bounds (Daedalus F3) | a real backlog |

## 11. Rulings (Lance, 2026-09-25)

1. Adapters live in Foundry for now (§9).
2. The safety-net interval defaults to 60 s since the last settled run (§6).
3. Event subscription over the wire is in this build (§7.1).
4. No latency target; the latency is measured and recorded (§8).

## 12. Build and grade

- **Reference host:** `cardo-proof serve` gains an `nvingest` provider. It is a toy source over a local append-only file, with its cursor as a byte offset. It has an ingest operation, a source that watches the file, and one observation type with a natural key.
- **Conformance** (`wire_suite.py`, new class `ingest`) covers:
  - attach bootstraps;
  - an append plus a source wake commits, and the latency is recorded;
  - a wake burst coalesces to at most two runs;
  - killing the source restarts it and loses no fact;
  - dropping all wakes still converges on the scheduler tick;
  - `ingest.wake` over the wire works without a fence;
  - a reload of the provider catches up;
  - a `none` document reopened empty rebuilds to the same nodes;
  - removing a line's fact removes the node;
  - an ingest edit on an undeclared type is refused;
  - an upsert key conflict is refused;
  - an `events.subscribe` stream delivers the receipt and `ingest.settled` in cursor order, resumes from a cursor, and ends with `lag` then recovers through `resync` when overflowed.

  `break_proxy.py --mode ingest` must turn the class red.
- **Unit coverage in core:** the natural-key index, upsert/remove idempotence, the `node`/`absent` predicates with rebase on commit, and `not_rebuildable`.
- **Artifact:** the suite writes `var/ingest-e2e/<timestamp>.json` with each check and the recorded latencies (wake to commit, commit to subscriber event).
