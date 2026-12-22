# cardo ingest v1

Ingest is how facts owned by another system reach a graph and stay current there.

## 0. Why and scope

A **feed** connects a source to a graph through an **ingest operation**. This spec covers feeds, their runs, wakes and coalescing, the scheduler, source processes, status and events. It builds on `cardo-core-semantics-v1.md`; terms are in `cardo-lattice-v1.md` §1. On the wire and in code a feed is called a `binding`.

Two rules shape it:
- **Near-realtime by default**, unless a source cannot support it. Both pull and push work.
- **Every adapter must be able to continue from a cursor**, by replaying its source's changes or by comparing the source's state with what it last emitted. The runtime cannot check this.

The adapters themselves are out of scope (§9), and so is what §10 lists.

## 1. The model in one paragraph

The runtime reads a feed's **cursor** from the graph and passes its value to the ingest operation. The operation reads what changed at its source since then, and returns **upsert** and **remove-by-key** edits plus a new cursor. It never reads the graph. A run starts on a **wake**, for example from the feed's source process or an `ingest.wake` call, or when the **scheduler** finds the feed due. Wakes coalesce: a feed has at most one run in flight and one follow-up. Each commit stores the edits and the new cursor in one atomic batch, fenced only on the cursor node. So a lost wake costs latency, not data. The one case where a node can stay behind its source is an edit the graph refuses, which is quarantined visibly (§3.3).

## 1.1 Who owns what

The **ingest runtime** is cardo's generic machinery and knows no source. An **ingest provider** is the adapter for one source: a program, or a Rust `WorkerCall` (projections §1).

| Layer | Owns | Does not own |
|---|---|---|
| **cardo-core** (§2) | natural keys, `upsert`, `remove_by_key`; what a rebuildable graph admits; the `node` and `absent` predicates | anything about sources, cursors or wakes |
| **ingest runtime** (cardo-runtime and cardo-execution, §3–§7) | feeds; reading and writing each cursor node; the run loop and its commit; coalescing; the scheduler; source processes; `ingest.*` operations, status and events | what a cursor means, what to read, what the facts are |
| **ingest provider** | the ingest operation; the cursor's format and meaning; bootstrap from the current state; the observation types and their natural keys; *when* its source wakes | the graph, other feeds, whether a run is in flight, retry and timing |
| **product** | which graphs to open, which feeds to attach, their config and intervals | ingest mechanics |

The cursor lives in the graph so that it commits, persists, rebuilds and resets together with the facts it describes. Kept anywhere else, it could get ahead of or behind the data after a crash.

## 2. Core additions

### 2.1 Natural keys and upsert (semantics §2.11 and §3.3)

Natural keys, `upsert` and `remove_by_key` are in core semantics §2.11.

#### 2.1.1 Key-addressed targets in upsert

A writer that writes by natural key never learns ids. So `upsert` lets it name a parent or a reference target by key.

- **A target** is `{"type": T, "key": {field: value, ...}}`: the live node of keyed type `T` with that natural key. Its key is checked as an upsert's key is (`natural_key_undeclared`, `natural_key_mismatch`).
- **Placement.** `upsert` takes an optional `hierarchies: {<hierarchy>: {"parent": <target> | null}}`; `parent` is required.
  - A created node goes under the resolved parent in each named hierarchy and is a root in the others.
  - On an existing node, a named hierarchy is re-linked to the resolved parent, and `null` makes the node a root. A hierarchy that isn't named keeps its link.
  - A link equal to the node's current one is not a change.
  - The new link has no `order`, so an `authored`-sorted hierarchy refuses a parent `order_missing`. An unknown hierarchy is refused `unknown_declaration`. Parent admission, `root_not_allowed` and `hierarchy_cycle` apply as usual.
- **References.** In `payload` and `domain`, a target may stand wherever the schema declares a node id, at any depth: a `reference` value or any item of a list reference, a `reference_or_literal`'s `{"ref": <target>}`, and a `port_reference`'s `{"node": <target>, "port": p}`. The node stores the resolved id, and the usual reference rules apply to it. A target-shaped object anywhere else is ordinary data and is stored as written.
- **Resolution** happens when the upsert applies, before its node is written, and sees the batch's earlier edits. A batch that upserts a parent and then its children commits as one. Resolution runs again when a batch is rebased.
- **`unknown_target`.** A target with no live node at that point refuses the batch. The message and its one violation name the edit and the path, and the message gives the type and key: `edits[1].hierarchies.proofseat.lineage.parent: no live proofseat.seat has the key {"seat":"ghost"}`. A target that a later edit of the same batch creates is unknown too, so emit parents first.
- **Idempotence.** Replaying an upsert whose targets resolve to the same ids changes nothing.
- **Not supported:** targets created later in the batch; keyed placement under a parent in `authored`-sorted hierarchies; targets in any edit but `upsert`. The graph keeps no record of the key an id came from: if a target is later replaced, the normal reference rules apply.
- **Discovery** declares `hierarchies` on the `upsert` edit kind and `unknown_target` among the errors. Node-type discovery still describes stored values, which are ids.

### 2.2 Rebuildable graphs and durability `none` (semantics §2.12 and §8.1)

Both are in core semantics. What matters here: a `none` graph that opens empty has no cursors, so each attached feed bootstraps (§3.1).

### 2.3 Node-scoped fence: the `node` and `absent` predicates only

The fence is in core semantics §4.1. Ingest commits use it (§3.3).

## 3. Ingest operations and feeds

### 3.1 The ingest operation

A provider declares an operation with `kind: "ingest"`, an input schema for its **feed configuration**, and `writes`, the node types it writes. Each of those types must have a natural key and a string `source` domain attribute, or activation is refused (`operation_writes`, `natural_key_required`, `ingest_source_attribute`). An ingest operation runs only through a feed: calling it as a command refuses `invalid_argument`.

The provider receives:

```json
{"cursor": <json or null>, "config": <feed config>, "limit": 1000}
```

and returns:

```json
{"cursor": <json, never null>, "edits": [<upsert | remove_by_key>], "more": <bool>}
```

An answer of any other shape is a run error (`worker_result_invalid`), except for these additions:
- `cause` on the answer (`cardo-wire-v3.md` §18);
- `{"reset": true}`, below;
- the `resync: {page}` input and its `{edits, next}` answer (projections §2.1);
- the `catch_up` input and the `caught_up` and `catch_up_target` answers (projections §5).

Rules for the provider:

- **A stored cursor never covers source state that has not been emitted.** Replaying from it may deliver some changes twice, which is harmless because the edits are idempotent.
- **`cursor: null` means bootstrap**: list the current state instead of replaying history. The provider
  1. captures the source's change cursor `C0` **before** reading anything;
  2. lists the current state as edits;
  3. returns `C0` when the listing is complete, not the source's cursor at the end of the listing.

  A change made during the listing is at or after `C0`, so the next run replays it.
- **`more: true`** asks for another run right after this batch commits. A provider may ask even when it returned fewer than `limit` edits. A large catch-up becomes a series of bounded commits.
- **A split bootstrap** returns a *listing* cursor of its own design that resumes the listing and carries `C0`, for example `{"listing_after": <last key>, "then": C0}`. The last batch returns `C0`. The live cursor is never stored before the listing is complete.
- **The cursor is opaque JSON** that the provider owns. The kernel stores it and compares it only for equality. A provider that cannot interpret a cursor, for example after changing its format, returns `{"reset": true}` with an optional string `reason`. The runtime resets the feed (§3.2) and it bootstraps. A second reset right after one is a run error (`ingest_reset_loop`).
- **The provider cannot read the graph.** It gets no snapshot, only the cursor value. A source whose logic needs the graph is not an ingest source.
- **Edits** may only be upserts or removes by key, on the types the operation declares, and an upsert may not set `source`. Any other edit, or more than `limit` edits, is a run error (`ingest_edit_refused`).

### 3.2 Feeds

The shapes below are protocol 3's. In-process Rust requests, results and events use `document_id` where the wire has `graph`.

**`ingest.attach {graph, binding, operation, config, interval_ms?, source?: bool, resync_every_ms?}`** attaches a feed. `binding` is the feed's name, unique per graph.
- `interval_ms` is the safety-net interval (§6). `resync_every_ms`, at least 1,000 and off when absent, runs resync passes (projections §2.1).
- `source: true` starts the operation's source process (§5). It is refused `source_unknown` when the operation declares no source, and `source_unavailable` when the host registered no source process configuration for the provider (`CoreAdapter::source_worker`).
- `config` is checked against the operation's input schema (`input_schema`). A blank `binding`, an interval below its minimum or an operation that is not an ingest operation is refused `invalid_argument`.
- The attach goes through the graph's write lane. Attaching a feed that is already attached replaces it. Every attach wakes the feed, and none creates a node.
- The result is `{graph, binding, resumed, reset, receipt_id}`. `receipt_id` is the reset commit's receipt, or `null`.

**`ingest.detach {graph, binding}`** stops the feed and its source, and answers `{graph, binding, detached: true}`. It leaves the cursor node in place. `graph.close` detaches every feed on the graph.

`ingest.wake` is in §4 and `ingest.status` in §7. The four commands take no fence (`invalid_target`) and refuse an unknown argument (`invalid_input`). Detach and wake refuse a feed that is not attached (`binding_unknown`). Detach, wake and status do not wait for the write lane.

**The cursor node** has type `cardo.ingest_cursor`, which the base provider declares, and payload `{binding, cursor, operation, config, quarantine?}`. Its id is fixed: `ingest-cursor:<binding>`. The runtime creates it on the first run and replaces its payload after that. Because the id is fixed, `absent(ingest-cursor:<binding>)` means exactly "this feed has no cursor".

**Stamping.** The runtime sets `source` to the feed's name on every node a run writes. A `remove_by_key` for a node another feed stamped is dropped: a feed removes only what it holds or what no feed holds. An upsert is not limited this way: it takes the node over.

**Resetting a feed** removes the cursor node and **every node stamped with that feed**, in one whole-graph commit. The feed then bootstraps. Its part of the graph is empty until that commits.

**A cursor belongs to one stream.** On attach, if the stored `operation` and `config` equal the new ones by plain JSON equality, the feed resumes from its cursor. Otherwise the runtime resets the feed, so a reused feed name never gives one stream's cursor to another. Reloading the provider keeps the cursor.

**Feeds are not persisted.** They are attached again at each start. cardo-app does this for the feeds a kernel or module declares.

### 3.3 One run

1. The owner reads the cursor node's value and `updated_revision`, or its absence.
2. The provider runs the ingest operation outside the write lane (§3.4).
3. The runtime stages the edits plus a write of the cursor node, fenced `node(ingest-cursor:<binding>) @ r`, or `absent(…)` when bootstrapping. It stages and commits inside the lane.
4. Checks and commit follow core semantics §4.2. A batch that passes whole makes one receipt. The edits are staged against the graph as it is when the provider answers, so commits to other nodes during the call do not matter. If there are no edits and neither the cursor nor the quarantine changed, the run settles `unchanged` without a commit.
5. If the cursor predicate fails (`stale_read`) or the registry generation moved during the call, the batch is discarded without a receipt. The run settles `discarded` and the feed runs again at once, with no backoff. If the feed was attached again or detached during the call, or its graph was closed, the old run is dropped without an event.
6. A provider error, a timeout or a whole-run refusal discards the batch. The feed records the error and retries with backoff, 1 s doubling to 60 s. A wake resets the backoff, and a wake during the failing run starts the next one at once. The retry itself and the scheduler do not reset it. A committed or unchanged run clears the backoff and `last_error`; a reset or discarded run does not.

**Edit refusal isolation.** When staging or an edit check refuses the batch, the runtime splits it into units, after sweeps (projections §4) are added.
- A unit is a connected group of the nodes the run touches. Edits to the same node join. So do a touched parent and child in any hierarchy, and touched nodes linked by a declared reference. Links from before the run and from the incoming edits both count. An unchanged ancestor does not join two units.
- Each unit stages alone against the graph as it was before the run. The units that pass are staged together in their original edit order, with the cursor write, and commit as one receipt under the original fence. The receipt and query diffs show only committed nodes.
- Every node of a refused unit keeps its committed state and is **quarantined**.
- The whole run is refused, with no cursor movement and no quarantine written, if every unit is refused, if the quarantine would exceed 1,024 nodes, or if the passing units are refused together.
- Provider errors, timeouts, too many edits, malformed answers, cursor conflicts, registry changes and resets are never split.

**Quarantine** is a list in the cursor node's payload, one entry per refused node: `{type, key, error: {code, message}, since_ms, last_ms, attempts}`.
- Every node in a refused unit gets that unit's refusal. A node refused again keeps `since_ms`, updates `last_ms` and the error, and adds one to `attempts` per run.
- Every change to the quarantine writes the cursor node in that same commit. A page of a resync pass normally writes no cursor; when its quarantine changes, it writes the cursor node with the cursor value unchanged. An empty quarantine is absent.
- An entry is cleared only by a committed edit of that node, not of its neighbours. The last page of a resync pass also drops an entry if the pass never emitted that key and the graph holds no such node. Other entries persist. A reset removes the quarantine with the feed's nodes.
- cardo schedules no extra retry. A later change to the node, a resync pass or a wake the product sends repairs it.

**Not supported:** isolating units that pass alone but fail together; isolating single fields; scheduled quarantine retries; partial resets; more than 1,024 quarantined nodes per feed; a history of past quarantine.

### 3.4 Declared exception: ingest calls run outside the write lane

A whole-snapshot worker operation holds the graph's write lane for its whole call (core semantics §4.3, §6.2). An ingest call does not, and it gets no snapshot. It runs on its own thread and only does source I/O, so a slow source never blocks other writers.

Only the commit enters the lane. If a command holds the lane, the commit waits behind it in order, then checks the cursor fence, stages and commits. This is safe because the provider reads nothing from the graph: the cursor fence is its complete premise.

## 4. Wakes and coalescing

Each feed has one state: `idle`, `running` or `running_dirty`.

| Event | `idle` | `running` | `running_dirty` |
|---|---|---|---|
| wake | → `running` | → `running_dirty` | no change |
| run settles | – | → `idle`, or → `running` (below) | → `running` |

- A settled run starts the next one at once when it was `running_dirty`, when it committed with `more`, when it settled `reset` or `discarded`, or while a resync pass has pages left.
- A burst of wakes during one run adds at most one more run.
- A wake carries no payload. The cursor says what to read.
- Wakes come from:
  - **the source** (§5);
  - **`ingest.wake {graph, binding}`**, which is not a write and takes no fence. It answers `{graph, binding, state}`. A git hook can call it;
  - **`CoreAdapter::ingest_waker()`** in process: an `IngestWaker`, `Send + Clone`, whose `wake(graph, binding)` works from any thread;
  - **lifecycle**: an attach, a source start or restart, and any change of the registry generation.
- A scheduled run (§6) is not a wake: it leaves the backoff as it is.

## 5. Sources

A **source** is a long-lived watcher process that exists only to say "something changed". The provider declares it on its ingest operation as exactly `source: {entry: <string>}`.

- **Process.** The runtime starts one source process per feed that has `source: true`, separate from the provider's own process. It runs `entry` under the configuration the host registered (`CoreAdapter::source_worker`). The source receives the feed's config on stdin as one JSON line. Stdin then stays open, and the source must exit at EOF, so a host that dies leaves no watcher. Stderr is the host's own.
- **Stdio protocol.** The source writes JSON lines to stdout, and the only message is `{"wake": {}}`. Anything else is a violation: the process is killed and restarted, and status reports it.
- **Supervision.** A source that exits or is killed is restarted with the backoff of programs §2. On Windows, a process that cannot be contained is not retried (state `refused`). Each start wakes the feed. Detach, `graph.close`, `registry.disable` and shutdown stop the process and reap it.
- **Hot reload.** `registry.reload` of the provider kills the source, starts the new code and wakes the feed. A run in flight under the old generation is discarded at commit and run again.
- **Correctness does not depend on the source.** One that misses events, dies or is not declared costs latency until the next wake or scheduled run.

## 6. Scheduler

- Every feed has a safety-net interval, `interval_ms`, of at least 1,000 ms. The default is 60,000 ms in `ingest.attach` and 1,000 ms for a feed in a module's manifest. It is measured **from the feed's last settled run, whatever started it**. A feed whose source keeps waking it never has a scheduled run.
- For a feed without a source, the interval is its latency. For a feed with one, it bounds the damage of a missed wake.
- An idle feed is due at its backoff retry if it has one. Otherwise it is due at the earliest of its interval, its resync pass and its `live_until` sweep (projections §2.1 and §4). The owner sleeps until the earliest deadline (`DispatchAdapter::next_deadline`).
- A provider's answer, a posted wake and a source's status change each wake the owner at once. `RuntimeConfig.control_poll_millis` is a ceiling: the owner polls at least that often, even under continuous traffic.

## 7. Status and events

`ingest.status {graph?}` answers `{bindings: [...]}`, one entry per feed:
- `graph`, `binding`, `operation`, `provider`, `config`, `interval_ms`;
- `generation`: the registry generation its last run started under;
- `state` (§4), or `source_unavailable` while the last error is that code;
- `cursor` and `cursor_revision`: the committed cursor node's value and `updated_revision`, both `null` when there is no cursor node;
- `cursor_bytes`: the length of the committed cursor as compact UTF-8 JSON, `null` with no cursor node;
- `runs {started, settled}`, which keep counting across a re-attach;
- `last_run`: the last settled run as its `ingest.settled` body without `graph`, `binding` and `quarantined`, plus `started_at_ms`, `settled_at_ms`, `duration_ms` and `cpu_ms`; `null` until a run settles;
- `current_run`: `{started_at_ms, running_ms, overrun}`, or `null`. `overrun` is true once the call has outlived the runtime's call timeout;
- `last_error` `{code, message}`, and `backoff_ms`, the time left before the retry (0 when none);
- `next_tick_ms`: the time left before the interval's run; `null` unless the feed is idle with no retry pending;
- `last_reset_reason`: `config_changed` for an attach's reset, otherwise the provider's `reason`, or `provider` when it gave none;
- `source {state: "none" | "running" | "restarting" | "refused", restarts, pid?, backoff_ms?, error?}`; `pid` is present only while running;
- `quarantine` and `quarantined` (§3.3);
- `caught_up`, `catch_up_target`, `live_until_next_ms` and `resync` (projections §2.1, §4 and §5).

`last_run.duration_ms` is monotonic wall time from the run's start to its settlement, queue waits included. `last_run.cpu_ms` sums the measured CPU of the worker call and the owner's commit, and is `null` when unavailable; it excludes external processes and unmeasured scheduling on the owner. Both may be fractional. Per-feed spans and slow-run warnings are in `cardo-wire-v3.md` §27.

Every settled run that was not dropped (§3.3) publishes **`ingest.settled {graph, binding, result, receipt_id?, edits, cursor_changed, quarantined?, cause?, error?}`** on the event stream (core semantics §7.3), after the run's receipt:
- `result` is `committed`, `unchanged`, `reset`, `discarded` or `error`. A partial success is `committed`.
- `receipt_id` is present for `committed`, and for a `reset` that committed.
- `edits` counts committed provider and sweep edits, not the cursor write.
- `cursor_changed` is true for a commit that moved the cursor and for every `reset`.
- `quarantined`, present only when non-zero, counts the nodes this run quarantined or refused again.
- `cause` comes from the ingest answer (`cardo-wire-v3.md` §18).
- `error` is `{code, message}` for `error`, and `{code: "discarded", message}` for `discarded`.

A source restart or stdio violation publishes **`ingest.source {graph, binding, state, restarts, pid, backoff_ms, error, violation}`**; `pid` and `error` are `null` when there is none.

In process these are `ChangeKind::IngestSettled` and `ChangeKind::IngestSource`, with the body under `detail`.

### 7.1 Event subscription over cardo-wire

A reader outside the kernel follows both events through `events.subscribe` (`cardo-wire-v3.md` §11 and §12).

## 8. Near-realtime latency (measured, no target)

There is no latency target. The `ingest` wire class (§12) records the time from a client's wake to settlement, from a source's append to settlement, and from settlement to the subscriber's event. Nothing passes or fails on the numbers.

## 9. Adapters are programs, not cardo

cardo ships the mechanism and knows no product. An adapter is an ordinary provider that a product owns: an ingest operation, observation types and optionally a source. cardo ships two generic pieces: `LedgerIngest` for a product's own ledger (projections §2), and the adapter below for another kernel.

### 9.1 A declared source in another kernel

A module's manifest can feed a graph from another kernel on the same machine. The feed's `source` is `{app, owner?, ledger}` or `{app, owner?, query: {type, where?, graph?}}`. `cardo-app-guide.md` §15 shows the declaration and its mapper. The runtime rules are:

- `cardo.sources.app` is the shipped adapter. It is a supervised program (programs §2) that finds the other kernel in the live registry.
- The mapper is one of the module's unfenced read operations. It takes `rows: list` and returns ingest edits. Ledger rows are payloads. Query rows have their usual shape, with `removed: true` for removals.
- The generated ingest operation declares the destination types and uses the ordinary run and commit of §3. The position in the source is the feed's cursor. It identifies the stream without the consumer's paths, so it moves with its whole graph. Ledger rows stay in the source's store.
- A new ledger feed starts at the retained floor, then reads only after the committed `{incarnation, seq}`. If the source ledger was pruned past the cursor or replaced, the feed is refused `source_lag`. It never resets by itself.
- A query feed reads the whole query each run. Its cursor holds the rows it last emitted, and it emits the differences in bounded pages.
- A live source that needs an owner refuses the load `owner_required` when none is named.
- While the source is down, the consumer keeps serving and `health` and `status` show `source_unavailable`. The adapter answers that refusal, then exits. The supervisor restarts it with its backoff, and it resumes from the cursor.
- Unload detaches and stops the feed. Reload replaces the mapper and the feeds.
- `registry.discover` lists these feeds (`name`, `graph`, `operation`, `source`, `state`), and each node type lists its `address_fields`.

`conformance/joints_suite.py` grades this, and shows that it fails for an unchecked address schema, for a commit that depends on the destination being up, and for a rewound cursor that repeats a committed row.

## 10. Deferred

None of these is built.

| Deferred | Until |
|---|---|
| The `key`, `children` and `all` predicates (core semantics §12) | a writer contends for the same collections |
| Payloads on wakes | a source's changes cannot be read back through its cursor |
| Several workers per provider | a provider's ingest calls queue behind each other |
| Write-lane bounds (core semantics §12) | a real backlog |

## 12. Reference provider and conformance

- **Reference provider.** `cardo-proof serve` enables `nvingest`: a source over a local append-only file, with a byte offset as its cursor and one observation type. `crates/cardo-proof/src/nvingest_worker.py` and `nvingest_source.py` define its config and line format.
- **Conformance.** `conformance/wire_suite.py --class ingest` runs the cases in `conformance/wire_ingest.py`:
  - attach bootstraps, and a split bootstrap (one fact per page) with an append during the listing loses no fact;
  - re-attaching with a changed config removes the old cursor and every node the feed wrote, then bootstraps; with the same config it resumes;
  - a request sent after `events.subscribe` on the same connection gets an in-order `connection_subscribed` refusal;
  - an append plus a source wake commits, and the latency is recorded;
  - a burst of wakes becomes at most two runs;
  - killing the source restarts it and loses no fact;
  - with every wake dropped, the scheduler still converges;
  - `ingest.wake` works without a fence;
  - a provider reload catches up;
  - a `none` graph reopened empty rebuilds to the same nodes;
  - removing a line's fact removes the node;
  - an edit on an undeclared type, and a create with a key another node holds, are refused;
  - a stream delivers the receipt and `ingest.settled` in cursor order; a subscribe that is not the first request is refused; an overflowed stream ends with `lag`, and subscribing again then `resync` leaves no gap.

  `break_proxy.py --mode ingest` must make the class fail.
- The suite writes each check and the latencies to `var/ingest-e2e/<timestamp>.json`.
