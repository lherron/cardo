# cardo ingest v1

> Amendment 2026-11-02 (P-00919, T-12361; kernel record r1.9): HRC’s projection moved to the praesidium kernel, document `praesidium`, with `seat`, `runtime` and `generation` types at `~/praesidium/var/run/praesidium/kernel.sock`. Earlier HRC document and process descriptions below are historical. A5 is closed (T-11426, 9cc10d1); `bench/hrc_a5.py` is retired. Live conformance: `python3 conformance/wire_suite.py --target praesidium --workdir DIR`.

Status: **approved by Lance, revision 4** (mable, 2026-09-25). This revision adopts Daedalus's two advisory passes (R-00170, EN-17362 and EN-17371), reviewed with Lance. **Built and graded green on 2026-09-25** (T-08919–T-08923, a698a36..8a94b0e; grade in `var/wrkq-artifacts/T-08923/GRADE.md`). Revisions made during the build: the scheduler runs on the owner's poll tick (§6), and a lagged subscription ends (semantics §7.3). It builds on `cardo-core-semantics-v1.md` at 7555777. It changes one ruled rule, by Lance's ruling of 2026-09-25: the extension-operation lifecycle for ingest calls (§3.4). It builds four items that semantics defers "until Foundry adopts": natural keys and upsert (§2.11, §3.3), rebuildable documents and durability `none` (§2.12, §8.1), and the `node` and `absent` read predicates of the node-scoped fence (§4.1). Everything else here is new.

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

An **ingest operation** is an extension operation of a special kind. Given its **cursor value** (read from the document by the runtime and passed in as an argument), it reads what changed at its source since then and returns idempotent **upsert** and **remove-by-key** edits plus the new cursor. It never reads the document. A **binding** attaches one ingest operation to one open document. Three things **wake** a binding: its **source** (a long-lived watcher process that can only wake), an external `ingest.wake` call (a git hook, a `just` observer), and the **scheduler** (a safety-net interval). Wakes coalesce, so a binding runs at most once at a time, plus at most one follow-up. The commit stores the new cursor in the same atomic batch, fenced only on the cursor node. Push supplies latency and the cursor supplies correctness for committed units. On an edit refusal, valid units commit atomically and refused units retain their last committed state in a durable, visible per-node quarantine (§3.3). The cursor can therefore advance past refused edits: those nodes may remain stale until a later touch or resync repairs them. A lost wake still costs latency; quarantine explicitly qualifies the former “never data” guarantee.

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

#### 2.1.1 Key-addressed targets in upsert (T-12184, contract `cardo.upsert-keyed-targets-v1`)

A writer that writes by natural key never learns ids. `upsert` therefore lets it name a parent or a reference target by key.

- **A target** is `{"type": T, "key": {field: value, ...}}`: the live node of keyed type `T` whose natural key equals `key`. Its key is checked as an upsert's key is (`natural_key_undeclared`, `natural_key_mismatch`).
- **Placement.** `upsert` takes an optional `hierarchies: {<hierarchy>: {"parent": <target> | null}}`; `parent` is required.
  - A created node goes under the resolved parent in each named hierarchy and is a root in the others.
  - On an existing node, a named hierarchy is re-linked to the resolved parent, and `null` makes it a root. A hierarchy that isn't named keeps its link.
  - A link equal to the node's current one is not a change.
  - The new link has no `order`, so an `authored`-sorted hierarchy refuses it (`order_missing`). An unknown hierarchy refuses as any unknown declaration does. Parent admission, `root_not_allowed` and `hierarchy_cycle` are unchanged.
- **References.** In `payload` and `domain`, wherever the node type's schema declares a node id, the value may be a target instead: a `reference` value or any item of a list reference, a `reference_or_literal`'s `{"ref": <target>}`, and a `port_reference`'s `{"node": <target>, "port": p}`, at any declared depth. The node stores the resolved id, and the usual reference rules (target admission, ports, dangling references, `on_delete`) apply to it. A target-shaped object anywhere the schema declares no reference is ordinary data and is stored as written.
- **Resolution** happens when the upsert applies, before its node is written, through the candidate's natural-key index. It sees the batch's earlier edits, so a batch that upserts a parent and then its children commits as one. It runs again when a node-scoped batch is rebased onto live state (§2.3).
- **`unknown_target`.** A target with no live node at that point refuses the batch. The refusal's message and its one violation name the edit and the path in it, and the message gives the type and key: `edits[1].hierarchies.proofseat.lineage.parent: no live proofseat.seat has the key {"seat":"ghost"}`. A path in `payload` reads `edits[0].payload.many[1]`. Resolution follows batch order, so a target that a later edit of the same batch creates is unknown too: a writer emits parents first.
- **Idempotence.** The identical-replace check compares the resolved values and links, so replaying an upsert whose targets resolve to the same ids changes nothing.
- **Not supported:** forward targets within a batch; keyed placement in `authored`-sorted hierarchies; targets in any edit kind but `upsert`; id stability across rebuilds or any record of which key an id came from. A stored reference is an id: when its target is later replaced, the normal reference rules apply, not the key. Ids are minted per document and per build.
- Discovery declares `hierarchies` on the `upsert` edit kind and `unknown_target` in the error vocabulary. Node-type discovery still describes stored values, which are ids. Ingest passes `hierarchies` and targets through unchanged and still stamps `source` (§3.2).
- **cardo-proof's seat model** adopts it: a `proofseat.runtime` upsert names its seat as its `proofseat.lineage` parent and as its `seat_ref` domain reference (`on_delete: cascade`). (`seat` itself is the seat type's key field, so the reference can't share that name in the family's domain.) A removed seat appends one ledger row, and its runtimes leave with it through the cascade. The `keyed_*` classes in `conformance/wire_suite.py` grade this end to end. Doms links every node in every registered hierarchy, so once `proofseat.lineage` is declared, nonvisual-domain's `put` and `create` root a new node in each registered hierarchy (`Node::rooted`), as `upsert` always has.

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

- **The cursor contract:** a stored cursor never covers source state that has not been emitted yet. Replaying from it may re-deliver some changes that were already emitted, which is harmless because the edits are idempotent. Every rule below follows from this, and it is what makes "a lost wake costs latency, never data" true.
- `cursor: null` means **bootstrap**, the "list" of list-and-watch, so a rebuild never replays history from the beginning. The provider:
  1. captures the source's change cursor `C0` **before** reading anything;
  2. lists the current state as edits;
  3. when the listing is complete, returns `C0`, not the source's cursor at the end of the listing.

  A change made during the listing is at or after `C0`, so the next run replays it. If the listing already included it, replaying it again is harmless, because upsert and remove-by-key are idempotent.
- `more: true` means the batch hit `limit`. The runtime commits it and immediately runs again. A catch-up of any size becomes a series of bounded commits. A split **bootstrap** returns a provider-defined *listing* cursor that resumes the listing and carries `C0`, for example `{"listing_after": <last key>, "then": C0}`. The final batch of the listing returns `C0` itself. The source's live cursor is never stored before the listing is complete.
- The cursor is opaque JSON owned by the provider. The kernel stores it and compares it only for equality. A provider that is handed a cursor it cannot interpret, for example after changing its cursor format, returns `{"reset": true}`. The runtime then **resets the binding** (§3.2) and it bootstraps.
- An ingest operation receives **no document snapshot**, only the cursor value the runtime read for it. It cannot read the document, so it cannot hold a stale premise about it. A source whose logic needs the document is not an ingest source.
- Edits may only use upsert or remove-by-key, on the node types the operation declares (`ingest_edit_refused`).

### 3.2 Bindings

- `ingest.attach {document_id, binding, operation, config, interval_ms?, source?: bool}` attaches a binding. `binding` is a name that is unique per document. It creates no nodes.
- The cursor lives **in the document**, as the node type `cardo.ingest_cursor` with payload `{binding, cursor, operation, config}`. The cursor and the content it describes therefore persist, rebuild and roll back together, in one atomic commit.
- The cursor node has a **fixed id**, `ingest-cursor:<binding>`, rather than a provisioned one. The runtime writes it with a runtime-internal **put by id**: it creates the node on the first run and replaces its payload after that. It is never upserted by natural key, because upsert mints a new id when it creates a node. The first-run fence can therefore name it: `absent(ingest-cursor:<binding>)` is exactly "this binding has no cursor". This needs no `key` predicate.
- **Every node an ingest run writes is stamped with its binding.** The runtime sets the observation `source` attribute (semantics §2.9) to the binding name on each upsert. A provider cannot choose it.
- **Resetting a binding** removes, in one commit, the cursor node and **every node whose `source` is that binding**. The binding then bootstraps. The situational document never keeps facts from a stream that no longer feeds it. It is briefly empty for that binding until the bootstrap commits, which is acceptable for a situational document.
- `ingest.detach {document_id, binding}` stops the binding and its source. `document.close` detaches every binding on that document. Detaching leaves the cursor node in place.
- **A cursor belongs to one stream definition.** On attach, if a cursor node exists and its stored `operation` and `config` equal the new ones (plain JSON equality), the binding resumes from it. Otherwise the runtime **resets the binding** (below). A binding name reused for another stream, such as project A becoming project B, therefore never feeds A's cursor to B's stream. A provider **reload** keeps the cursor, because the stream definition hasn't changed, and a provider that can no longer read it returns `reset` (§3.1).
- Bindings are runtime state, not persisted. A product re-attaches its bindings at startup. That list is product configuration.

### 3.3 One run

1. The owner reads the binding's cursor node: its value and `updated_revision`, or its absence.
2. The provider worker runs the ingest operation **outside the write lane**, so a slow source read never blocks other writers to the document.
3. The runtime stages the returned edits plus a put of the cursor node by its fixed id, fenced `node(ingest-cursor:<binding>) @ r`, or `absent(ingest-cursor:<binding>)` when bootstrapping. The staging and commit run inside the write lane.
4. Stage, checks and commit follow semantics §4.2. A successful whole batch keeps the original fast path: one receipt, no partitioning. Commits to other nodes in between rebase; they do not refuse. A resync Page normally puts no cursor; whenever quarantine changes, it puts the cursor with its value unchanged under the same cursor-node fence.
5. If the cursor predicate fails (the cursor moved or the document was reset), the batch is discarded without a receipt and the binding is marked dirty (§4). The next run reads the new cursor.
6. A worker error, timeout or registry-generation change discards the batch as for any extension operation. The binding records the error and retries with backoff (1 s doubling to 60 s), and any wake resets the backoff.

**Edit refusal isolation** (approved contract `cardo.ingest-unit-isolation-v1`, T-12769 r2). Only a staging or edit-check refusal triggers partitioning, after expiry and sweeps. Units are connected components among nodes the run touches: edits to the same node join, as do a touched parent and child in any hierarchy, or touched nodes linked by a declared payload or domain reference. Both incoming and pre-run relationships count. An unchanged ancestor never joins independent units. The runtime cursor put belongs to no unit.

Each unit stages alone against the pre-run document. Refused units retain every node's committed state; passing units stage together in original edit order plus the cursor put, then commit as one receipt under the original fence. The receipt and query diffs contain committed nodes only. The entire run remains refused, with no cursor movement or quarantine write, if every unit refuses, the resulting quarantine exceeds 1,024 nodes, or the combined passing set refuses. Provider errors, timeouts, edit limits, answer decode failures, cursor conflicts, registry changes and resets retain whole-run behavior.

**Durability and recovery.** The cursor payload optionally carries `quarantine`, one entry per refused node: `{type, key, error: {code, message}, since_ms, last_ms, attempts}`. Every node in a refused unit gets that unit's refusal. Re-refusal preserves `since_ms`, updates `last_ms` and the error, and increments `attempts` once per run. Empty quarantine is absent. Every committed addition, update or clearance puts the cursor in that same commit. Steps carry their new cursor; Pages retain its value, including Pages whose only edit is the metadata put.

Recovery is per node: only that node's own committed edit clears its entry. A successful edit to a former unit neighbour does not clear it. A resync's final page also drops an entry if the pass never re-emitted it and no document node exists. Quarantined keys count as recorded for the unrecorded sweep, protecting their last committed state. Untouched entries persist. Reset removes the cursor and quarantine along with the binding's nodes. Cardo schedules no extra retry; a later touch, walk or product-driven wake supplies recovery.

**Explicitly unsupported:** cross-unit conflicts that pass alone but fail together; field-level isolation; scheduled quarantine retries; partial resets or quarantine surviving reset; more than 1,024 quarantined nodes per binding; historical quarantine audit. These boundaries are unchanged from the approved contract.

### 3.4 Declared exception: ingest calls run outside the write lane

Ruled semantics §4.3 and §6.2 say an extension operation receives a snapshot and runs its worker call inside the per-document write lane. Today's CoreAdapter holds the lane for the whole pending worker operation. **Ingest operations are an exception (Lance, approved 2026-09-25):**
- The provider call receives no snapshot and runs **outside** the lane. It does source I/O only, and holds no premise about the document other than the cursor value it was handed.
- Only the commit enters the lane (`WriteLanes::blocks`/`park`, cardo 111fbaf). There it re-checks the cursor fence, then stages, checks and commits as usual.
- Why: a slow source read would otherwise block every writer to the document for its whole duration, and near-realtime ingest for one source would starve the others.
- Soundness: the provider reads nothing from the document, so the cursor fence is its complete premise. Rebasing upsert and remove-by-key batches onto live state is exact (§2.3).
- Every other extension operation keeps the ruled lifecycle.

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
- The scheduler lives in cardo-runtime and never runs anything itself: it only wakes. **As built (T-08921, approved by mable 2026-09-25):** it is not a separate timer thread. The owner checks each binding's deadline on its poll tick, which it takes at least every `control_poll_millis`, even under continuous traffic. A timer thread would only post into the same polled channel.

## 7. Status and events

- `ingest.status {document_id?}` lists each binding with: operation and generation; state; cursor revision; last run start, settle, result and edit count; last error and the backoff remaining; and source state (`running` / `restarting` / `none`) with its restart count.
  - This is how a reader answers "is this situation current?" without trusting the data blindly.
- Every binding's status includes `quarantine` (the committed cursor node's list, `[]` when empty) and `quarantined` (its length in nodes). Status never reports an uncommitted quarantine. A partial run's `last_run.result` remains `committed`.
- Every settled run publishes `ingest.settled {document_id, binding, result, receipt_id?, edits, cursor_changed, quarantined?, cause?, error?}` (`cause`: wire v2 §12, from an optional `cause` in the ingest result) in order on the runtime event stream (semantics §7.3). `edits` counts only committed provider/sweep edits, excluding the cursor put. `quarantined`, present only when non-zero, counts nodes quarantined or re-refused by this run; it does not count untouched prior entries. Partial success has `result: "committed"`. Source restarts and protocol violations publish `ingest.source`.

Profiling additions (T-12424) preserve every existing status/event field:
`cursor_bytes` is the byte length of the committed cursor's compact UTF-8 JSON,
computed only when status is requested; it is `null` when no cursor node is
committed (a committed JSON `null` cursor has size 4). `last_run.duration_ms`
is monotonic elapsed wall time from run start through settlement, including
queue waits. `last_run.cpu_ms` sums measured worker call and owner commit CPU,
with `null` when unavailable; it excludes external worker processes and
unmeasured owner scheduling work. Milliseconds may be fractional. `last_run`
remains `null` until a run settles. Per-binding call/commit/settle/run spans and
rate-limited slow-run warnings are specified in wire v2 §14; settlement events
are unchanged.

### 7.1 Event subscription over cardo-wire (new; lifts wire §8's deferral)

Near-realtime ingest is worth little if a reader outside the kernel process has to poll. The Foundry host, which steers seats on watched changes, and the HRCMac UI both read over the wire.

- `events.subscribe {documents?: [id], kinds?: [kind]}` turns **that connection** into an event stream. It must be the **first request on its connection**; anywhere else it is refused (`invalid_argument`), and the connection carries on as a request connection. The response is the ordinary wire §1 success, `{id, ok: true, result: {cursor}}`, with `id` echoed. Every later line is `{"event": {cursor, kind, document_id?, ...}}`, covering events after `cursor`. The connection serves no further operations: each request line sent after the subscribe, including one already pipelined, is answered in order with a refusal, `{id, ok: false, error: {code: "connection_subscribed", ...}}`, interleaved with the events. Every request therefore gets exactly one in-order response (wire §1).
- Kinds are the runtime's published events (semantics §7.3): `receipt`, `result.settled`, `ingest.settled`, `ingest.source`. The event body is exactly what the in-process subscriber sees.
- **No replay from a cursor.** The runtime keeps no event history; subscribing starts at the current cursor. A subscriber whose bounded queue overflows gets `{"event": {kind: "lag"}}` and the stream closes. After a lag or any disconnect, the client:
  1. subscribes again;
  2. calls `resync` on a request connection, which returns the current documents plus the cursor;
  3. ignores streamed events whose cursor is at or before the resync cursor.

  Subscribing first means nothing falls between the resync and the stream. This matches the in-process rule (semantics §7.3): an overflowed subscription ends with exactly one lag, and recovery is a new subscription, which in process returns the snapshot and cursor in one step. A slow subscriber never stalls commands.
- Replay from a cursor, which would need a retained event window, is deferred (§10) until a reader needs individual missed events rather than the current state.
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
| Event replay from a cursor (a retained event window) | a reader that needs individual missed events, not the current state |
| Payloads on wakes (hints, event batches) | a source whose delta cannot be read back through its cursor |
| Several workers per provider | a provider whose ingest calls queue behind each other |
| Write-lane bounds (Daedalus F3) | a real backlog |

## 11. Rulings (Lance, 2026-09-25)

1. Adapters live in Foundry for now (§9).
2. The safety-net interval defaults to 60 s since the last settled run (§6).
3. Event subscription over the wire is in this build (§7.1).
4. No latency target; the latency is measured and recorded (§8).
5. Daedalus pass 1 (EN-17362): findings 1–5 adopted as fixes (§3.1, §3.2, §3.3, §3.4, §7.1), and finding 6 narrowed by dropping cursor replay (§7.1, §10).
6. Daedalus pass 2 (EN-17371): the cursor is written by id, not upserted (§3.2, §3.3); a binding reset also removes the nodes its `source` stamps (§3.2); requests after a subscribe get in-order refusals (§7.1); the wording of the cursor contract is softened (§3.1).
7. The §3.4 lane exception is approved. The spec is approved for build.

## 12. Build and grade

- **Reference host:** `cardo-proof serve` gains an `nvingest` provider. It is a toy source over a local append-only file, with its cursor as a byte offset. It has an ingest operation, a source that watches the file, and one observation type with a natural key.
- **Conformance** (`wire_suite.py`, new class `ingest`) covers:
  - attach bootstraps, including a split bootstrap (`limit` 1) with a source append during the listing, and no fact is lost;
  - re-attaching with a changed config removes the old cursor and every node that binding wrote, then bootstraps; re-attaching with the same config resumes;
  - a request pipelined after `events.subscribe` gets an in-order `connection_subscribed` refusal;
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
  - an `events.subscribe` stream delivers the receipt and `ingest.settled` in cursor order; a subscribe that isn't the first request is refused, and an overflowed stream ends with `lag` and recovers through subscribe then `resync` with no gap.

  `break_proxy.py --mode ingest` must turn the class red.
- **Unit coverage in core:** the natural-key index, upsert/remove idempotence, the `node`/`absent` predicates with rebase on commit, and `not_rebuildable`.
- **Artifact:** the suite writes `var/ingest-e2e/<timestamp>.json` with each check and the recorded latencies (wake to commit, commit to subscriber event).
