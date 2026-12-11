# cardo ingest v1

Status: approved by Lance, 2026-09-25. Amended by the unit-isolation contract `cardo.ingest-unit-isolation-v1` (record `architecture/contracts/cardo-ingest-unit-isolation-v1.yaml`).

## 0. Why and scope

cardo is a kernel and kernel modules (`decisions.md`, first entry). A feed is one of its openings, and this spec describes it: how facts owned elsewhere reach a graph through an ingest operation. A feed is what the code and the protocol 2 wire call an ingest binding; its wire name stays `binding`.

Foundry and the praesidium kernel each keep a **situational graph**: mirrored facts owned by other systems (wrkq tasks, HRC seats and runtimes) plus observations (semantics §2.9–2.12). This spec builds on `cardo-core-semantics-v1.md` and makes one exception to a ruled rule there: the program-operation lifecycle, for ingest calls (§3.4). The design rules:
- The base ingest facility lives in cardo, so every consumer gets it.
- **Near-realtime by default**, unless a source cannot support it.
- Every source is ours, so each one can offer a **cursor** and **replay**.
- Both pull and push are supported.

In scope: ingest feeds, ingest runs, wakes and coalescing, the scheduler, sources (long-lived watchers), status and events, and the core pieces they need.

Out of scope:
- the adapters themselves: they are ordinary program packages (§9);
- the `key`, `children` and `all` predicates, automatic read recording, and general rebase for arbitrary writes.

## 1. The model in one paragraph

An **ingest operation** is a program operation of a special kind. Given its **cursor value** (read from the graph by the runtime and passed in as an argument), it reads what changed at its source since then and returns idempotent **upsert** and **remove-by-key** edits plus the new cursor. It never reads the graph. A **feed** attaches one ingest operation to one open graph. Three things start a run: a **wake** from the feed's **source** (a long-lived watcher process that can only wake), a wake from an external `ingest.wake` call (a git hook, a `just` observer), and the **scheduler** (a safety-net interval). Wakes coalesce, so a feed runs at most once at a time, plus at most one follow-up. The commit stores the new cursor in the same atomic batch, fenced only on the cursor node. Push supplies latency and the cursor supplies correctness for committed units. On an edit refusal, valid units commit atomically and refused units retain their last committed state in a durable, visible per-node quarantine (§3.3). The cursor can therefore advance past refused edits: those nodes may remain stale until a later touch or resync repairs them. A lost wake costs only latency; quarantine is the one case where a node's data can stay behind its source.

## 1.1 Who owns what

"Ingest" names two things here. The **ingest runtime** is cardo's generic machinery, and it knows no source. An **ingest provider** is one source's adapter: a program, or a Rust `WorkerCall` registered with `CoreAdapter::in_process_worker` (`cardo-projections-v1.md` §1).

| Layer | Owns | Does not own |
|---|---|---|
| **cardo-core** (§2), useful to any writer, not ingest-specific | natural keys, `upsert`, `remove_by_key`; rebuildable graphs and durability `none`; the `node` / `absent` fence predicates | anything about sources, cursors or wakes |
| **ingest runtime** (cardo-runtime + cardo-execution, §3–§7) | feeds; reading and writing each feed's cursor node; the run loop and its cursor-fenced commit; wake coalescing; the scheduler; starting, restarting and reloading source processes; `ingest.*` operations, status and events | what a cursor means, what to read, what the facts are |
| **ingest provider** (one per source) | the ingest operation: given a cursor value, read the source and return edits plus the next cursor; the cursor's format and meaning; bootstrap from the current state; the observation node types and their natural keys; the source watcher's logic for *when* to wake | the graph, other feeds, whether a run is in flight, retry or timing |
| **product** (Foundry, the praesidium kernel) | which graphs to open, which feeds to attach, their config and intervals | ingest mechanics |

- **Coalescing is ingest-specific, and it lives in the ingest runtime.** Only the runtime knows whether a run is in flight, and every provider would otherwise re-implement it. A watcher may still debounce its own wakes, but nothing depends on that.
- **The cursor boundary.** The provider never sees the graph. The runtime reads the feed's cursor node from the graph, passes the cursor **value** to the provider as an argument, and writes the returned cursor back in the same commit as the facts. The graph is simply where the runtime keeps the cursor. It is there because the cursor and the facts must commit, persist, rebuild and reset together: a cursor kept anywhere else could get ahead of or fall behind the data after a crash, and a rebuilt `none` graph would need its cursors reset separately.

## 2. Core additions

### 2.1 Natural keys and upsert (semantics §2.11 and §3.3)

- A node-type declaration may give `natural_key`: an ordered list of payload or domain-attribute field names whose kinds are `string`, `integer`, `enum` or `boolean`.
- The kernel keeps a per-graph index `(type, key values) → node id` and refuses a commit that would make two nodes of one type share a key (`natural_key_conflict`).
- Core edit kinds:
  - `upsert {type, key: {field: value}, payload, domain}`: if a node of `type` with that key exists, replace its payload and domain attributes and keep its id; otherwise create the node with an id from `ids.provision`. The key fields in `payload` and `domain` must equal `key` (`natural_key_mismatch`).
  - `remove_by_key {type, key}`: delete the node with that key if there is one; if there isn't, do nothing. Declared `on delete` reference rules apply as for any delete.
- Both are idempotent, so replaying a range of a source is harmless.
- The receipt reports upserted nodes as created or touched, as usual.

#### 2.1.1 Key-addressed targets in upsert (contract `cardo.upsert-keyed-targets-v1`)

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
- **Not supported:** forward targets within a batch; keyed placement in `authored`-sorted hierarchies; targets in any edit kind but `upsert`; id stability across rebuilds or any record of which key an id came from. A stored reference is an id: when its target is later replaced, the normal reference rules apply, not the key. Ids are minted per graph and per build.
- Discovery declares `hierarchies` on the `upsert` edit kind and `unknown_target` in the error vocabulary. Node-type discovery still describes stored values, which are ids. Ingest passes `hierarchies` and targets through unchanged and still stamps `source` (§3.2).
- **cardo-proof's seat model** adopts it: a `proofseat.runtime` upsert names its seat as its `proofseat.lineage` parent and as its `seat_ref` domain reference (`on_delete: cascade`). (`seat` itself is the seat type's key field, so the reference can't share that name in the family's domain.) A removed seat appends one ledger row, and its runtimes leave with it through the cascade. The `keyed_*` classes grade this end to end (`docs/cardo-wire-v3.md` §23–§26). The graph links every node in every registered hierarchy, so once `proofseat.lineage` is declared, nonvisual-domain's `put` and `create` root a new node in each registered hierarchy (`Node::rooted`), as `upsert` always has.

### 2.2 Rebuildable graphs and durability `none` (semantics §2.12 and §8.1)

- `graph.open` accepts `rebuildable: true` and `durability: {"mode": "none"}`. `none` requires `rebuildable`.
- A rebuildable graph may contain only node types declared `observation: true` plus `cardo.ingest_cursor` (§3.2). Any other type is refused (`not_rebuildable`). This makes "can be re-ingested" checkable instead of a promise.
- A `none` graph opens empty unless initialized with admitted inline content (semantics §8.1). An empty graph has no feed cursors, so each attached feed bootstraps (§3.3).

### 2.3 Node-scoped fence: the `node` and `absent` predicates only

- The fence takes the predicates `node(X) @ r` and `absent(X)` from semantics §4.1. The wire form is in `docs/cardo-wire-v3.md` §5.
- `key`, `children` and `all` are not built (§10).
- Commit under a node-scoped fence follows semantics §4.2's rule: **never swap a stale candidate**. If the graph moved but the predicates hold, commit re-applies the batch to live state and re-runs checks, and the receipt says `rebased: true`. For a batch of upserts and removes by key, re-applying is exact by construction.
- Ingest commits use this fence (§3.3). The rules for which writes accept it are in semantics §4.1.

## 3. Ingest operations and feeds

### 3.1 The ingest operation

A provider declares an operation with `kind: "ingest"`, an input schema for its **feed configuration**, and `writes`, the node types it writes. Each `writes` type must have a natural key and a string `source` domain attribute, or the provider's activation is refused (`operation_writes`, `natural_key_required`, `ingest_source_attribute`). An ingest operation runs only through a feed: calling it as a command refuses `invalid_argument`. The worker receives:

```json
{"cursor": <json or null>, "config": <binding config>, "limit": 1000}
```

and returns:

```json
{"cursor": <json, never null>, "edits": [<upsert | remove_by_key>], "more": <bool>}
```

Optional additions, owned elsewhere: a `cause` on the answer (`docs/cardo-wire-v3.md` §18); the `catch_up` input and the `caught_up` and `catch_up_target` answers of an operation that declares `reports_catch_up`, and the `resync: {page}` input with its `{edits, next}` answer (the operations and events in §3.1 and §7.1 and the grading contract in `docs/cardo-wire-v3.md` §19–§22; `cardo-projections-v1.md` §2.1, §4 and §5 for resync passes, live sets and catch-up). An answer of any other shape is a run error (`worker_result_invalid`).

- **The cursor contract:** a stored cursor never covers source state that has not been emitted yet. Replaying from it may re-deliver some changes that were already emitted, which is harmless because the edits are idempotent. Every rule below follows from this, and it is why a lost wake costs latency and not data.
- `cursor: null` means **bootstrap**, the "list" of list-and-watch, so a rebuild never replays history from the beginning. The provider:
  1. captures the source's change cursor `C0` **before** reading anything;
  2. lists the current state as edits;
  3. when the listing is complete, returns `C0`, not the source's cursor at the end of the listing.

  A change made during the listing is at or after `C0`, so the next run replays it. If the listing already included it, replaying it again is harmless, because upsert and remove-by-key are idempotent.
- `more: true` asks the runtime to run again immediately after the batch commits. A provider may ask for another run even when the edits did not reach `limit`, for example on the last page of a ledger bootstrap (projections v1 §2). A catch-up of any size becomes a series of bounded commits. A split **bootstrap** returns a provider-defined *listing* cursor that resumes the listing and carries `C0`, for example `{"listing_after": <last key>, "then": C0}`. The final batch of the listing returns `C0` itself. The source's live cursor is never stored before the listing is complete.
- The cursor is opaque JSON owned by the provider. The kernel stores it and compares it only for equality. A provider that is handed a cursor it cannot interpret, for example after changing its cursor format, returns `{"reset": true}`, optionally with a string `reason` (`cardo-projections-v1.md` §3). The runtime then **resets the feed** (§3.2) and it bootstraps. A second reset right after one is a run error (`ingest_reset_loop`).
- An ingest operation receives **no graph snapshot**, only the cursor value the runtime read for it. It cannot read the graph, so it cannot hold a stale premise about it. A source whose logic needs the graph is not an ingest source.
- Edits may only use upsert or remove-by-key, on the node types the operation declares, and an upsert may not set `source` (§3.2). More than `limit` edits, or any other edit, is a run error (`ingest_edit_refused`).

### 3.2 Feeds

The runtime shapes below use `document_id`. Protocol 3 uses `graph` for that field in requests, responses and events (`docs/cardo-wire-v3.md` §19).

- `ingest.attach {document_id, binding, operation, config, interval_ms?, source?: bool, resync_every_ms?}` attaches a feed. `binding` is a name that is unique per graph. It creates no nodes.
  - `interval_ms` is §6's interval. `resync_every_ms` (at least 1,000; off when absent) runs resync passes (`cardo-projections-v1.md` §2.1).
  - `source: true` starts the operation's source (§5). It refuses `source_unknown` when the operation declares no source and `source_unavailable` when the host registered no source process configuration for the provider (`CoreAdapter::source_worker`).
  - `config` is checked against the operation's input schema. A blank `binding`, an interval below its minimum, or an operation that is not an ingest operation refuses `invalid_argument`.
  - The attach goes through the graph's write lane. Attaching a feed that is already attached replaces it. Every attach wakes the feed.
  - Result: `{document_id, binding, resumed, reset, receipt_id}`. `receipt_id` is the reset commit's receipt, or `null`.
- The four `ingest.*` commands take no fence (`invalid_target`) and refuse an unknown argument (`invalid_input`). `ingest.detach` and `ingest.wake` refuse a feed that is not attached (`binding_unknown`). They and `ingest.status` do not wait for the lane.
- The cursor lives **in the graph**, as the node type `cardo.ingest_cursor` with payload `{binding, cursor, operation, config, quarantine?}` (`quarantine`: §3.3). The cursor and the content it describes therefore persist, rebuild and roll back together, in one atomic commit. The type belongs to the runtime's base provider `cardo`, which is in the registry from generation 0, so no product declares it.
- The cursor node has a **fixed id**, `ingest-cursor:<binding>`, rather than a provisioned one. The runtime writes it with a runtime-internal **put by id**: it creates the node on the first run and replaces its payload after that. It is never upserted by natural key, because upsert mints a new id when it creates a node. The first-run fence can therefore name it: `absent(ingest-cursor:<binding>)` is exactly "this feed has no cursor". This needs no `key` predicate.
- **Every node an ingest run writes is stamped with its feed.** The runtime sets the observation `source` attribute (semantics §2.9) to the feed name on each upsert. A provider cannot choose it. A run's `remove_by_key` for a node that another feed stamped is dropped: a feed removes only what it holds or what no feed holds.
- **Resetting a feed** removes, in one whole-graph commit, the cursor node and **every node whose `source` is that feed**. The feed then bootstraps. The situational graph never keeps facts from a stream that no longer feeds it. It is briefly empty for that feed until the bootstrap commits, which is acceptable for a situational graph.
- `ingest.detach {document_id, binding}` stops the feed and its source, and answers `{document_id, binding, detached: true}`. `document.close` detaches every feed on that graph. Detaching leaves the cursor node in place.
- **A cursor belongs to one stream definition.** On attach, if a cursor node exists and its stored `operation` and `config` equal the new ones (plain JSON equality), the feed resumes from it. Otherwise the runtime **resets the feed** (above). A feed name reused for another stream, such as project A becoming project B, therefore never feeds A's cursor to B's stream. A provider **reload** keeps the cursor, because the stream definition hasn't changed, and a provider that can no longer read it returns `reset` (§3.1).
- Feeds are runtime state, not persisted. A product re-attaches its feeds at startup. That list is product configuration.

### 3.3 One run

1. The owner reads the feed's cursor node: its value and `updated_revision`, or its absence.
2. The provider worker runs the ingest operation **outside the write lane**, so a slow source read never blocks other writers to the graph.
3. The runtime stages the returned edits plus a put of the cursor node by its fixed id, fenced `node(ingest-cursor:<binding>) @ r`, or `absent(ingest-cursor:<binding>)` when bootstrapping. The staging and commit run inside the write lane.
4. Stage, checks and commit follow semantics §4.2. A successful whole batch keeps the original fast path: one receipt, no partitioning. Commits to other nodes in between rebase; they do not refuse. A resync Page normally puts no cursor; whenever quarantine changes, it puts the cursor with its value unchanged under the same cursor-node fence. If there are no edits and neither the cursor nor the quarantine changed, the run settles `unchanged` without a commit.
5. If the cursor predicate fails (`stale_read`: the cursor moved or the feed was reset), the registry generation moved during the call, or the graph was closed or reopened, the batch is discarded without a receipt. The run settles `discarded` and the feed runs again at once, with no backoff.
6. A worker error, a timeout or a whole-run refusal (below) discards the batch. The feed records the error and retries with backoff: 1 s doubling to 60 s. A wake (§4) resets the backoff; the retry itself and the scheduler (§6) do not.

**Edit refusal isolation** (contract `cardo.ingest-unit-isolation-v1`). Only a staging or edit-check refusal triggers partitioning, after expiry and sweeps. Units are connected components among nodes the run touches: edits to the same node join, as do a touched parent and child in any hierarchy, or touched nodes linked by a declared payload or domain reference. Both incoming and pre-run relationships count. An unchanged ancestor never joins independent units. The runtime cursor put belongs to no unit.

Each unit stages alone against the pre-run graph. Refused units retain every node's committed state; passing units stage together in original edit order plus the cursor put, then commit as one receipt under the original fence. The receipt and query diffs contain committed nodes only. The entire run remains refused, with no cursor movement or quarantine write, if every unit refuses, the resulting quarantine exceeds 1,024 nodes, or the combined passing set refuses. Provider errors, timeouts, edit limits, answer decode failures, cursor conflicts, registry changes and resets retain whole-run behavior.

**Durability and recovery.** The cursor payload optionally carries `quarantine`, one entry per refused node: `{type, key, error: {code, message}, since_ms, last_ms, attempts}`. Every node in a refused unit gets that unit's refusal. Re-refusal preserves `since_ms`, updates `last_ms` and the error, and increments `attempts` once per run. Empty quarantine is absent. Every committed addition, update or clearance puts the cursor in that same commit. Steps carry their new cursor; Pages retain its value, including Pages whose only edit is the metadata put.

Recovery is per node: only that node's own committed edit clears its entry. A successful edit to a former unit neighbour does not clear it. A resync's final page also drops an entry if the pass never re-emitted it and no graph node exists. Quarantined keys count as recorded for the unrecorded sweep, protecting their last committed state. Untouched entries persist. Reset removes the cursor and quarantine along with the feed's nodes. Cardo schedules no extra retry; a later touch, walk or product-driven wake supplies recovery.

**Explicitly unsupported:** cross-unit conflicts that pass alone but fail together; field-level isolation; scheduled quarantine retries; partial resets or quarantine surviving reset; more than 1,024 quarantined nodes per feed; historical quarantine audit.

### 3.4 Declared exception: ingest calls run outside the write lane

Ruled semantics §4.3 and §6.2 say a program operation receives a snapshot and runs its worker call inside the per-graph write lane: `CoreAdapter` holds the lane for the whole pending worker operation. **Ingest operations are an exception:**
- The provider call receives no snapshot and runs **outside** the lane, on its own thread. It does source I/O only, and holds no premise about the graph other than the cursor value it was handed.
- Only the commit enters the lane (`WriteLanes` in `crates/cardo-runtime/src/lane.rs`). If a command holds the lane, the commit parks behind it in order. There it re-checks the cursor fence, then stages, checks and commits as usual.
- Why: a slow source read would otherwise block every writer to the graph for its whole duration, and near-realtime ingest for one source would starve the others.
- Soundness: the provider reads nothing from the graph, so the cursor fence is its complete premise. Rebasing upsert and remove-by-key batches onto live state is exact (§2.3).
- Every other program operation keeps the ruled lifecycle.

## 4. Wakes and coalescing

Each feed has one state: `idle`, `running`, or `running_dirty` (the names `ingest.status` reports).

| Event | `idle` | `running` | `running_dirty` |
|---|---|---|---|
| wake | → `running` | → `running_dirty` | no change |
| run settles | – | → `idle`, or → `running` (below) | → `running` |

- A settled run starts the next one at once when it was `running_dirty`, when it committed with `more`, when it settled `reset` or `discarded`, or while a resync pass has pages left (`cardo-projections-v1.md` §2.1).
- Every wake carries no payload. The cursor makes hints unnecessary, and leaving them out keeps the operation the only source of truth.
- A burst of any size becomes at most two runs.
- Wakes come from:
  - **the source** (§5);
  - **`ingest.wake {document_id, binding}`**, a runtime and wire operation. It is not a write and takes no fence. It answers `{document_id, binding, state}`. A git hook or a `just` observer is a one-line wire call;
  - **`CoreAdapter::ingest_waker()`**, in process: a `Send + Clone` `IngestWaker` whose `wake(document_id, binding)` is the same wake from any thread;
  - **lifecycle**: attach, a source (re)start, and a provider reload each wake the feed, so every change of code or process catches up at once.
- The scheduler (§6) starts runs too, but a scheduled start is not a wake: it leaves the backoff as it is.

## 5. Sources

A **source** is a long-lived watcher process, declared by the provider on its ingest operation as exactly `source: {entry: <string>}`. It exists only to say "something changed".

- **Process:** the runtime starts one source process per feed that has `source: true`, separate from the provider's request worker, so watching never blocks ingest calls. It runs `entry` under the process configuration the host registered for the provider (`CoreAdapter::source_worker`). It receives the feed config on stdin as one JSON line. Stdin then stays open, and the source must exit when it reaches EOF, so a host that dies leaves no watcher. Stderr goes to the host's log.
- **Stdio protocol:** the source writes JSON lines to stdout. The only message is `{"wake": {}}`. Anything else is a stdio protocol violation: the process is killed and restarted, and the violation is reported in status. A source has no path to the graph.
- **Supervision:** if the process exits or is killed, it is restarted with backoff (1 s doubling to 60 s, reset after 60 s of healthy running). Each (re)start wakes the feed, and the cursor covers whatever changed while it was down. Detach, `document.close`, `registry.disable` and shutdown stop the process and reap it.
- **Hot reload:** `registry.reload` of the provider kills the feed's source, starts the new code, and wakes the feed. A run in flight under the old generation is discarded at commit (§3.3), then re-run.
- **Correctness does not depend on the source.** A source that misses events, dies or is not declared costs only latency until the next wake or scheduled run.

## 6. Scheduler

- Every feed has a safety-net interval: `interval_ms`, default 60,000 ms, and never below 1,000 ms. The interval is measured **from the feed's last settled run, whatever started it**. It is not a fixed clock: every settled run restarts it. A feed whose source keeps waking it never has a scheduled run, and a quiet feed has one every 60 s.
- A feed without a source is pure pull, and its interval is its latency. A feed with a source is near-realtime, and the interval only bounds the damage of a missed wake.
- The scheduler lives in cardo-runtime and is not a thread. An idle feed is due at its backoff retry if it has one, and otherwise at the earliest of its interval, its resync pass and its `live_until` sweep (the last two: `cardo-projections-v1.md` §2.1 and §4). The adapter reports the earliest of these as its next deadline (`DispatchAdapter::next_deadline`), the owner sleeps until then, and its poll starts the due feeds.
- Nothing waits for a tick: a provider's answer, a posted wake and a source's status change each wake the owner at once. `RuntimeConfig.control_poll_millis` is only a ceiling: the owner polls the adapter at least that often, even under continuous traffic.

## 7. Status and events

- `ingest.status {document_id?}` answers `{bindings: [...]}`, one entry per feed (of that graph, when given). This is how a reader answers "is this situation current?" without trusting the data blindly. Each entry carries:
  - `document_id`, `binding`, `operation`, `provider`, `config`, `interval_ms`;
  - `generation`: the registry generation its last run started under;
  - `state`: `idle`, `running` or `running_dirty` (§4);
  - `cursor` and `cursor_revision`: the committed cursor node's value and `updated_revision`, both `null` when there is no cursor node;
  - `runs {started, settled}`, which keep counting across a re-attach;
  - `last_run`: the last settled run, as its `ingest.settled` body without `document_id`, `binding` and `quarantined`, plus `started_at_ms`, `settled_at_ms`, `duration_ms` and `cpu_ms`. `null` until a run settles;
  - `current_run`: `{started_at_ms, running_ms, overrun}` for the run in flight, or `null`. `overrun` is true once the call has outlived the runtime's call timeout;
  - `last_error` `{code, message}` and `backoff_ms`, the time left before the retry (0 when none);
  - `next_tick_ms`: the time left before the interval's run; `null` unless the feed is idle with no retry pending;
  - `last_reset_reason`: `config_changed` for an attach's reset, else the provider's `reason`, or `provider` when it gave none;
  - `source {state: "none" | "running" | "restarting", restarts, pid?, backoff_ms?, error?}`. `pid` is present only while running;
  - `cursor_bytes`: the byte length of the committed cursor's compact UTF-8 JSON, computed when status is requested. It is `null` when no cursor node is committed, and 4 for a committed JSON `null` cursor.
- `last_run.duration_ms` is monotonic elapsed wall time from run start through settlement, including queue waits. `last_run.cpu_ms` sums measured worker-call and owner-commit CPU, with `null` when unavailable; it excludes external worker processes and unmeasured owner scheduling work. Milliseconds may be fractional. The per-feed spans and slow-run warnings are in `docs/cardo-wire-v3.md` §27.
- Projection status adds `caught_up`, `catch_up_target`, `live_until_next_ms` and `resync` (`cardo-projections-v1.md` §2.1, §4 and §5). See §3.3 for `quarantine` and `quarantined`.
- Every settled run publishes `ingest.settled {document_id, binding, result, receipt_id?, edits, cursor_changed, quarantined?, cause?, error?}` in order on the runtime event stream (semantics §7.3), after the run's receipt.
  - `result` is `committed`, `unchanged`, `reset`, `discarded` or `error`. Partial success (§3.3) is `committed`.
  - `receipt_id` is present for `committed`, and for a `reset` that committed.
  - `edits` counts only committed provider and sweep edits, excluding the cursor put.
  - `cursor_changed` is true for a commit that moved the cursor and for every `reset`.
  - `quarantined`, present only when non-zero, counts nodes quarantined or re-refused by this run; it does not count untouched prior entries.
  - `cause` comes from the ingest answer (`docs/cardo-wire-v3.md` §18).
  - `error` is `{code, message}` for `error`, and `{code: "discarded", message}` for `discarded`.
- A source restart or stdio protocol violation publishes `ingest.source {document_id, binding, state, restarts, pid, backoff_ms, error, violation}`; `pid` and `error` are `null` when there is none.
- In process these are `ChangeKind::IngestSettled` and `ChangeKind::IngestSource`, with the body under `detail`.

### 7.1 Event subscription over cardo-wire

A reader outside the kernel process follows ingest without polling through `events.subscribe`. The wire owns its shape: `docs/cardo-wire-v3.md` §11 for the stream, its filters, overflow and cursor replay, and §12 for restart recovery. Ingest adds two event kinds to it, `ingest.settled` and `ingest.source`, whose bodies are §7's.

## 8. Near-realtime latency (measured, no target)

There is no latency target. The `ingest` class (§12) **records** wake to commit (a source wake for a one-fact change, stopped at the commit receipt) and commit to subscriber event, so there is a baseline for a regression to be seen against. Nothing passes or fails on the numbers.

## 9. Adapters are programs, not cardo

cardo ships the mechanism and knows no product. An adapter is an ordinary provider: an ingest operation, optionally a source, and observation node types. Each product owns its own. Foundry's are Python process providers in the Foundry repo. The praesidium kernel's are in-process Rust projectors over `LedgerIngest`, the one generic piece cardo ships (`cardo-projections-v1.md` §2).

- Every source must offer a cursor with replay.

### 9.1 A declared source in another kernel

`app.json` feeds accept `source: {app, owner?, ledger}` or
`source: {app, owner?, query: {type, where?, graph?}}` on the same node.
`cardo.sources.app` is the shipped adapter: a program under the existing
supervisor, discovering its source in the live registry. The module's
unfenced read mapper takes `rows: list` and returns ingest edits. Ledger rows
are payloads; query rows carry their ordinary query shape, with `removed: true`
for removals. The generated ingest operation declares the destination types
and uses the existing run, validation, lane, source stamping and atomic
content-and-cursor commit (§3). A checkpoint is never stored in the program's
memory or an instance database. Its stream identity excludes consumer paths,
so it moves with its whole graph. Source ledger rows stay in the source store.

A fresh ledger feed starts at the retained floor. Subsequent runs read
exclusively after the committed `{incarnation, seq}`. Pruning or replacement
refuses `source_lag`; it never resets without reconciliation. Query feeds
commit their previous state with each bounded page, then compute the next
diff from that checkpoint. Upserts use the declared natural key.

A live source needing an owner refuses load with `owner_required` when none
is named. A source outage leaves the consumer serving, publishes
`source_unavailable` in `health` and `status`, and exits the source process
only after answering that refusal. The supervisor retries with its backoff;
a restart reattaches the same stream and resumes its graph checkpoint.
Unload detaches and stops; reload replaces the captured mapper and feeds.
`registry.discover` lists declared-source feeds (`name`, `graph`, `operation`,
`source`, `state`), and each node type lists its `address_fields`.

The stdlib `conformance/joints_suite.py` proves gate 4 and red-proves three
faults: an unchecked address schema, a commit conditioned on destination
availability, and a rewound feed checkpoint that repeats a committed row.

## 10. Deferred

None of these is built.

| Deferred | Trigger |
|---|---|
| `key`, `children`, `all` predicates; automatic read recording; general rebase | a decisions writer that contends |
| Payloads on wakes (hints, event batches) | a source whose delta cannot be read back through its cursor |
| Several workers per provider | a provider whose ingest calls queue behind each other |
| Write-lane bounds (semantics §4.3) | a real backlog |

## 12. Reference provider and conformance

- **Reference provider:** `cardo-proof serve` enables `nvingest` (`crates/cardo-proof/src/nvingest_worker.py`, `nvingest_source.py`): a toy source over a local append-only file, with its cursor as a byte offset, a source that watches the file, and one observation type with a natural key. `crates/cardo-proof/src/nvingest_worker.py` and `crates/cardo-proof/src/nvingest_source.py` define the reference fixture's config and line format.
- **Conformance:** `conformance/wire_suite.py --class ingest` runs the `ingest` cases in `conformance/wire_ingest.py`. It covers:
  - attach bootstraps, including a split bootstrap (`limit` 1) with a source append during the listing, and no fact is lost;
  - re-attaching with a changed config removes the old cursor and every node that feed wrote, then bootstraps; re-attaching with the same config resumes;
  - a request pipelined after `events.subscribe` gets an in-order `connection_subscribed` refusal;
  - an append plus a source wake commits, and the latency is recorded;
  - a wake burst coalesces to at most two runs;
  - killing the source restarts it and loses no fact;
  - dropping all wakes still converges on the scheduler tick;
  - `ingest.wake` over the wire works without a fence;
  - a reload of the provider catches up;
  - a `none` graph reopened empty rebuilds to the same nodes;
  - removing a line's fact removes the node;
  - an ingest edit on an undeclared type is refused;
  - an upsert key conflict is refused;
  - an `events.subscribe` stream delivers the receipt and `ingest.settled` in cursor order; a subscribe that isn't the first request is refused, and an overflowed stream ends with `lag` and recovers through subscribe then `resync` with no gap.

  `break_proxy.py --mode ingest` turns the class red.
- **Artifact:** the suite writes `var/ingest-e2e/<timestamp>.json` with each check and the recorded latencies (§8).
