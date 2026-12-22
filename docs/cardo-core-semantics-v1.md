# cardo-core semantics v1: graphs, transactions and the Registry

This spec defines the part of cardo everything else rests on: the graph model, the transactions that change a graph, and the Registry of declarations they read.

## 0. Scope

cardo is a kernel and kernel modules (`decisions.md`). It is **not an agent runtime**. This document covers:

- the graph model
- the Registry, schemas and the content model
- the Graph guard: fence, stage and commit, history and receipts
- validation layers and operations, including program operations
- the ownership rules the core depends on
- persistence order and unavailable content
- the boundary with derived work
- the adoption check and measured performance

Specified elsewhere:
- the wire contract and its conformance suite (`cardo-wire-v3.md`)
- programs (`cardo-programs-v1.md`), ingest (`cardo-ingest-v1.md`), durable subscriptions (`cardo-subscriptions-v1.md`) and projections (`cardo-projections-v1.md`)
- the agent effect layer (`cardo-agent-v1.md`)

Terms are defined in `cardo-lattice-v1.md` §1. Two matter most here:
- **Provider:** anyone who contributes declarations to the Registry: the base provider `cardo`, a kernel's built-in, a module, a program.
- **Rules:** a kernel's Rust layer (`Rules`), holding its edit kinds and its whole-graph validation.

A graph was once called a document, and its data `doms`. Some stored and in-process names keep those words: `cardo_doms`, `document_id`.

## 1. Layering

```
cardo-core           graph data · Registry & schemas · Graph (fence, stage/commit, history, receipts)
                     · persistence · id provisioning                             no cardo dependency
cardo-store          SQLite primitives over a product's connection · ledgers     no cardo dependency
cardo-execution      jobs & currentness · providers, workers, programs           depends on core
cardo-runtime        owner & admission · operations · events · ingest · the wire depends on core, execution, store, local
cardo-runtime-tokio  async adapter                                               depends on runtime, store
cardo-agent          effect authority for agent tool calls                       depends on agent-contracts, local
cardo-app            a kernel's lifecycle, openings, registry record; the parts  depends on core, execution, runtime, store
cardo-local          local sockets, the same on Unix and Windows                 no cardo dependency
```

The other crates are clients, reference kernels and small companions of these.

`cardo-core` must never depend on a product, on Python, on a GUI or on an agent runtime. `just check` enforces the allowed direct dependencies of local, core, execution and runtime (`scripts/check_layering.py`) and keeps the agent crates apart from core, execution and runtime (`scripts/check_agent_boundary.py`). The wire is a module of `cardo-runtime`, not a crate.

## 2. The graph model

### 2.1 Every graph has one model

Every graph is a set of **typed nodes** that link to each other through **declared reference fields**. Its data is `GraphData` (`cardo_core::graph_data`).
- Parent links form declared **hierarchies**: single-valued, acyclic and optionally ordered. A kernel may declare none, one or several, so a graph is not a single tree.
- The kernel owns the *structure*. What a node *means* is opaque to it.
- The model is required for every kernel.

### 2.2 The three layers of a node

| Layer | Owned and checked by | Contents |
|---|---|---|
| Kernel attributes | cardo-core | `id`, `type`, `schema_version`, `provider`; `created_revision` and `updated_revision` (used by node-scoped fences, §4.1); for each declared hierarchy, the node's parent and, if the hierarchy is ordered, its order key |
| Domain attributes (`domain_attributes`) | the kernel, against the declared schema of the node's family | what several types share, for example a position or a `display_name` |
| Payload | the type's provider, against the type's declared payload schema | what one type holds, for example a rectangle's width and height |

References are typed fields in the domain attributes or the payload. The kernel finds them through the schemas (§3.3), so rules write no code to report them.

### 2.3 Hierarchies

A hierarchy declaration gives a name, whether it is ordered, its **sort key** if ordered, and what deleting a parent does: `refuse` (the default) or `cascade`.

For every declared hierarchy the kernel enforces that a node has exactly one parent or is a root, that the parent exists, and that there are no cycles. Every node has an entry in every registered hierarchy, whichever provider declared it (`hierarchy_missing`), so code that creates nodes must root them in the hierarchies it does not use; `upsert` does. Deleting a parent is refused `delete_has_child` while children remain, unless the hierarchy declares `cascade`, the same delete names them, or an earlier edit in the batch deleted or reparented them. A cascade names the deleted children in the candidate change set.

The sort key is one of:
- the authored order key. `order_between` generates variable-length base-62 keys, so inserting between siblings renumbers nothing;
- a domain sort key, `sort_key: {"domain": …}`, which names one or more domain-attribute paths, separated by commas. The kernel compares the values, scalars directly and arrays item by item and then by length, and breaks ties by id. A missing value sorts first.

For example, a drawing kernel can declare `group`, unordered, for logical membership, and `owner`, ordered, for visual containment.

### 2.4 Identity

- Every node has an id, either written by the client or provisioned. There is **one namespace per graph** across every node type. A create with a duplicate id is refused. That is the only check on an id a client writes.
- Ids are stable across save and load.
- An id like `box-1.caption` is a naming convention only. The kernel gives dots no meaning.
- **`ids.provision {count, prefix?}`**, addressed to a graph, returns ids that are unique in the graph and were never issued, used or deleted in the current session. One call reserves at most 10,000 ids; a larger `count` is refused `invalid_input`. Unused provisioned ids expire with the session. "Never reused" holds for provisioned ids; it is not enforced on ids a client writes.
- A load or reset starts a new session with a fresh issued set, which excludes every id present in the loaded graph. An id deleted in an earlier session may be provisioned again. That is safe because history is cleared on load.
- `GraphData::copy_subtree` copies a subtree, provisions new ids and rewrites every declared reference inside the copy. It is a Rust function, not a wire operation.

### 2.5 Payload representation

Domain attributes and payloads are stored as **JSON values**. Rust rules read them through **typed views**, decoded on access and cached per node revision. Program payload schemas are declared at run time, so the stored form cannot be a Rust type.

### 2.6 Derived data never enters the graph

1. The graph holds only authored values and **observations** (§2.9), not values computed from the graph itself. The kernel cannot tell them apart, so this is a rule for the people who write edits.
2. Evaluation never writes to the graph. Results live in cardo-execution, each bound to the graph fence and registry generation it was computed under (§9).
3. Keeping a computed value takes an explicit edit. Make it from a *current* result.
4. Save never writes derived results, and load never requires evaluation.

### 2.7 What is not a node

- Large binary assets live outside the graph, and nodes refer to them. cardo ships no asset store.
- Dense numeric data, such as points and strokes, stays inside a payload.
- Short-lived view state, such as focus or filter text, stays outside the graph.

### 2.8 Structural sharing

Staged copies and history entries share structure through persistent maps and shared node storage. Copying the whole graph for each stage is not acceptable (§11.2).

### 2.9 Observations

An observation records a fact about an **external system**, such as "the build passed at commit 83c4484". It is not derived from the graph and cannot be recomputed from it.

A node type is an observation type when its declaration sets `observation: true`. Only observation types may live in a rebuildable graph (§2.12) or declare `live_until` (projections §4), and an observation type may not admit the generic `node.*` operations.

Provenance is the product's rule. A type may declare domain attributes such as `observed_at` so a reader can judge whether an observation still applies. The kernel does not interpret them. The runtime knows only `source`, which it stamps on nodes an ingest run writes (ingest §3.2), and the attribute a type names as `live_until`.

### 2.10 Mirrored data

A node may mirror a fact another system owns. An ingest adapter keeps such nodes current. To change the fact, a client acts on the system that owns it, and the change returns through ingest. This is a convention: the kernel does not enforce who may write which node, because writers are trusted local code. The exception is an `ingest_only` graph, which refuses writes from anything but ingest (projections §5).

### 2.11 Upsert by natural key: current situation, not a ledger

A node type may declare a **natural key**: an ordered list of payload or domain-attribute field names whose kinds are `string`, `integer`, `enum` or `boolean`. The kernel indexes `(type, key values)` per graph and refuses a commit that would give two nodes of one type the same key (`natural_key_conflict`).

Two core edit kinds write by key:
- `upsert {type, key: {field: value}, payload, domain?}`. If a node of `type` with that key exists, its payload and domain attributes are replaced and it keeps its id. Otherwise the node is created with a provisioned id. The key fields in `payload` and `domain` must equal `key` (`natural_key_mismatch`). An upsert can also name a parent or a reference target by key (ingest §2.1.1).
- `remove_by_key {type, key}` deletes the node with that key, or does nothing if there is none. The `on delete` reference rules apply as for any delete.

Both are idempotent, so replaying a range of a source is harmless. The receipt lists an upserted node as created or touched, or not at all if nothing changed.

A new observation therefore overwrites the previous one, and the graph holds the **current situation only**. Use a ledger for a time series. Open an observation graph with history policy `none`; the default is `full`.

### 2.12 Rebuildable graphs

A graph may be opened **rebuildable** (`rebuildable: true`). It then admits only observation types (§2.9) and the runtime's own `cardo.ingest_cursor` node; any other node is refused `not_rebuildable`. Its sources can always fill it again. That is why it may use durability `none` (§8.1), which other graphs may not. With another durability it is restored from its file, and a corrupt file refuses the open as for any graph.

## 3. Registry and schemas

### 3.1 The Registry is data

The Registry holds declarations and handler identities. It runs nothing.

- Its **families**, keyed by name, are node types, node families, edit kinds, operations, errors, ports, hierarchies, checks, guides, and open families a provider defines. Types, families, edit kinds, operations and ports carry their schemas.
- Rust providers declare statically. Programs declare when activated.
- The runtime supplies a base provider, `cardo`, at generation 0, so the first `registry.enable` answers generation 1. It declares the `cardo.ingest_cursor` type, the `upsert` and `remove_by_key` edit kinds and the error vocabulary, and no operations. Type names starting `cardo.` are reserved to it. Reloading or disabling it is refused `activation_refused`, with rule `reserved_provider`.
- A name collision refuses the colliding provider's entire activation.
- There is one **snapshot per generation**. Enabling, disabling or reloading a provider produces a new snapshot with a higher generation. A snapshot is never edited in place.

### 3.2 The Context

- Every rules call (`apply`, `validate`) receives the **Context**: the immutable Registry snapshot at one generation.
- A stage records that generation. Commit refuses if the current one differs (`registry_generation_moved`).
- Undo and redo restore state **verbatim** and never validate again. A node the current snapshot cannot interpret becomes unavailable content (§8.2).

**Changing a type.** Reloading a changed type checks the stored nodes in every open graph against the proposed schema.
- If they fail and the version is unchanged, the reload is refused `type_change_needs_version`.
- If the version was raised without a complete declared payload migration, the reload is refused `type_change_strands_nodes`.
- Every rewrite is checked against the new schema and the graph rules before any graph commits. The migrated payload and `schema_version` move together, in one ordinary history commit per graph. Undo restores both, and the old version is then unavailable content.
- A storage failure after the checks ends the owner. It is not a refused reload that keeps serving.
- The internal entry points are `CoreEdit::MigratePayload`, `Graph::stage_migrations` and `Graph::open_migrating`. No wire edit produces them.

### 3.3 Schema content model v1

| Kind | Options |
|---|---|
| `number`, `integer` | min, max, exclusive bounds, default, unit label |
| `boolean` | default |
| `string` | nonblank, pattern, max length |
| `enum` | closed value list |
| `object` | closed field list (unknown fields refused); `required` and `nullable` name fields |
| `array` | item schema, max length |
| `reference` | allowed target node types or capabilities; on delete of the target: `refuse`, `clear` or `cascade`; cardinality one or list |
| `reference-or-literal` | a reference as above, or an inline value of a declared schema |
| `port reference` | a reference plus a port name, where the target type declares the port |
| `json` | none: any non-null value, unchecked and never searched for references |
| `map` | string keys and values of one schema, which holds no references; `nullable_values` lets an entry hold `null` |
| `address` | a node in another kernel: `{mount, owner?, graph, id}`; `type` names the expected type |
| `file_in`, `file_out` | a file on the kernel's machine, `{"path": <absolute>}`; only in an operation's input or output respectively |

**Values:**
- A reference is an id string, or an array of ids when its cardinality is list. A reference-or-literal is `{"ref": id}` or `{"literal": value}`. A port reference is `{"node": id, "port": name}`, or an array of those.
- An absent field is unset. `null` is a value only in a field its object names `nullable` or in an entry of a `nullable_values` map. It is stored as written and is distinct from absent. A non-null entry must still satisfy the schema.
- `default` is declarative only. The checker never fills one in; a graph stores only what was written.
- An address needs nonblank strings for `mount`, `graph` and `id`, allows a nonblank `owner` and admits no other field. The checker never connects to the destination and applies no reference rules to it. `type` is metadata, shown in discovery and the card for payload fields (`cardo-lattice-v1.md` §7.1).

Declarations use the same JSON form for built-in, module and program providers. Unknown keys are refused.

**A node-type declaration** gives:
- its name and `schema_version`, and optional opaque `metadata`;
- the payload schema, and the domain-attribute schema from the kernel's family declaration;
- capabilities, which are tags such as `placed` that references can target;
- ports, each a name and a result schema;
- the allowed parent types per hierarchy, and whether the type may be a root;
- `validate`: whether its program checks each created or changed node (§4.3);
- an optional natural key (§2.11);
- `observation` (§2.9), and for an observation an optional `live_until` attribute (projections §4);
- `edits`: whether the generic `node.*` operations may change it (`cardo-wire-v3.md` §14);
- `attachable`: whether `resource.attach` answers for it (`cardo-wire-v3.md` §29);
- a description and advisory presentation hints (`cardo-wire-v3.md` §4).

**Not in v1:** inheritance and subtyping, computed fields, and cross-field rules, which belong in a program's `validate`. Nothing declares a schema for a whole graph. Queries are a wire operation (`cardo-wire-v3.md` §10).

## 4. The Graph guard

### 4.1 Fence

A fence says what state a write was based on. `WholeGraphFence { graph_id, session, revision }` is checked in **every build**.

| Event | graph id | session | revision |
|---|---|---|---|
| create | new | new | 0 |
| commit, undo, redo | same | same | +1; never goes backwards |
| stale write (old session or revision) | refused, no change | | |
| registry generation moved between stage and commit | refused, no change | | |
| load or reset | same, or the loaded id | **new** | **restored from the saved graph** |
| save | same | same | same |

**Node-scoped fence.** Some writes accept a narrower fence: the graph identity, the session and `reads`, a set of **read predicates** stating every premise the edit rests on, including that something is absent.

| Predicate | Holds when |
|---|---|
| `node(X) @ r` | node X exists with `updated_revision` r |
| `absent(X)` | no node with id X exists |

- The write is refused as stale if any predicate no longer holds. Commits to unrelated nodes do not invalidate it.
- The rules still validate the whole candidate, so cross-node rules hold however narrow the fence is.
- The receipt records which form of fence was used.
- Rust-bound operations, Python handlers and the `node.*` operations accept a node-scoped fence. Undo, redo and whole-snapshot worker operations (§6.2) take only a whole-graph fence and refuse a node-scoped one `invalid_argument`.
- For Python write handlers the kernel records reads itself (`cardo-lattice-v1.md` §3.3). Point reads become `node` and `absent` predicates. Each type a handler queries becomes an internal premise, `all(T)`: at stage, the handler's snapshot must match the live nodes of that type. `all(T)` is not a wire predicate. Other callers supply their own predicates.
- Three more predicates, `key`, `children` and `all`, are not built (§12).

**Who presents a fence.**
- A wire client must present one for a graph edit. The whole-graph fence is the usual one. The wire forms are in `cardo-wire-v3.md` §4–§5.
- An in-process client may pass an explicit `target: current`, and the receipt records the revision the edit landed on. A wire client that sends `current` is refused `fence_required`. A host may map named operations to `current` for requests that carry no target (`WireServer::with_current`).
- Omitting the fence never means last-write-wins.
- A session held from before a restart or a load never matches. The session is a fence, not a credential.
- The kernel's incarnation is not part of the fence; it belongs to cardo-runtime.

### 4.2 Stage and commit

1. **Fence check.** A stale target is refused.
2. **Copy** the graph, structurally shared.
3. **Apply.** The rules decode the edits and apply them to the candidate only.
4. **Structural checks.** Natural keys (§2.11), hierarchies (§2.3) and reference targets (§3.3). A duplicate id is already refused in step 3.
5. **Schema checks.** Every created or changed node's payload and domain attributes are checked against their schemas. A type missing from the Context is refused at that node.
6. **Rules validate.** The kernel's whole-graph rules run on every load and stage, including batches made only of core edits. A load always checks the whole graph. A stage does too by default; rules whose `apply` already validated the candidate may check only the changed nodes (`validate_staged`).
7. **Program checks** are queued for each created or changed node whose type declares `validate`, and for any named checks the rules prepare (§4.3).
8. **Commit.** Check the fence and the generation again, write the store in per-commit mode (§8.1), swap, issue a receipt and push history.

**A stale candidate is never swapped in.** A candidate may be swapped in only if the graph is still at the revision it was staged from. If the graph has moved but a node-scoped fence still holds, commit **re-stages**: it applies the batch's edits to the live state, runs steps 3–6 again, and the receipt records `rebased: true`. A stage with program checks outstanding and a queued batch (`cardo-wire-v3.md` §7.1) are not rebased, and a rebase that changes a node needing a check is refused `extension_checks_pending`.

A batch targets **exactly one graph** and is atomic: one revision, or nothing.

### 4.3 Asynchronous program checks: the per-graph write lane

- Steps 1–6 run synchronously on the owner. If program checks are needed, the stage is **parked** while the program runs them.
- While a stage is parked, **other commands on the same graph queue** behind it in admission order. Writes then run against the current revision, so a whole-graph fence that went stale meanwhile is refused then. Without the queue, fast writes would keep making slow-checked ones stale.
- Snapshots, commands for other graphs, provider reloads, event delivery, `ingest.wake`, `ingest.detach` and `ingest.status` do not wait.
- When the checks complete, commit checks the generation again, because a provider may have reloaded, and commits or refuses.
- A check that times out or is cancelled refuses the batch with no change.
- A whole-snapshot worker operation (§6.2) holds the lane for its whole call. A Python handler's call and an ingest call (ingest §3.4) run outside it, and only their commits enter it.
- The lane has no capacity limit, wait deadline or fairness guarantee (§12).

### 4.4 History

- The policy is declared when the graph is opened: `none`, `bounded(n)` or `full`, the default.
- Entries are structurally shared before and after snapshots. They are in memory only, cleared on load and never persisted.
- Undo and redo restore captured state. They never run an operation or a provider again.
- A new edit after an undo discards the redo branch.

### 4.5 Receipts

Every commit, undo and redo returns a receipt and emits it as an event (§7.3). It holds:
- `receipt_id`, `document_id` and `kind`: commit, undo or redo
- operation name and client role
- session and registry generation, and the form of fence used
- revision before and after
- created, touched and deleted node ids
- `redo_branch_discarded`, undo and redo depth
- for undo and redo, `restores_receipt_id`
- when they apply: `rebased`, the command's `cause` (`cardo-wire-v3.md` §18), and a `summary` value from the rules

Receipts are in memory. A durable record is a product's own ledger (`cardo-subscriptions-v1.md`) or the agent action journal (`cardo-agent-v1.md`).

## 5. Validation layers

| Layer | Written by | Runs where | Sees | Catches |
|---|---|---|---|---|
| Schema checks | nobody: derived from declarations | kernel | one node's fields | kinds, ranges, enums, required and unknown fields, reference targets |
| Program `validate` | program author (Python) | program | one node of its own type, read-only | rules about one object that a schema cannot state, such as a corner radius of at most half the shorter side |
| Rules `validate` | kernel (Rust), or a module's `rules.py`, which replaces it for that module's graphs (`cardo-lattice-v1.md` §3.4) | owner thread, which waits for `rules.py` | the whole graph at load; the whole candidate at stage unless the rules narrow it (§4.2 step 6) | rules across nodes |

A module can also declare named checks on single values (`cardo-lattice-v1.md` §3.15).

If a schema can express a rule, declare it. Put a rule about one object in the program, and a rule about relationships or the whole graph in the rules.

## 6. Operations

### 6.1 Handlers

An operation is a declaration plus exactly one handler.
- The declaration gives its name, description, input and output schemas, kind (command or ingest), effect (read or write), and how it is addressed (`fences`: by graph, or by mount with no graph fence). It may add idempotency, held-answer and ingest fields (`cardo-wire-v3.md` §4, §16 and §28; ingest §3.1).
- A Rust-bound handler runs on the owner, after the fence check where the operation takes one, with access to the graph and the kernel services. A program's handler runs in its own process (§6.2). Handlers are trusted code: capabilities are not scoped per operation.
- Discovery and agent tool surfaces are generated from these declarations.
- Rust providers register an operation by binding a Rust handler.

### 6.2 Program operations

A program may register operations, with schemas declared in the Registry. One addressed to a graph runs in the program on a read-only snapshot, `{"fence", "generation", "nodes", "history"}`, and its arguments. `history` carries `undo_depth` and `redo_depth` from the same graph state (`cardo-wire-v3.md` §6.1). The operation returns **proposed edits**, which commit through the normal path. It never touches state directly, and undo never runs it again.

There are two forms:

| | Python handler (`@operation`) | Whole-snapshot worker operation |
|---|---|---|
| Host side | what cardo-app sets up for modules and programs | a worker a host registers itself, with `CoreAdapter::worker` or `in_process_worker`. One registered with `call_worker` follows the other column |
| Receives | `{arguments, snapshot, caller, owner}`, plus `record_scans` for a write | `{snapshot, arguments}` |
| Returns | `{value, edits?, reads?, scans?}` | exactly `{fence, generation, edits, value}`: the fence and generation it was given |
| Commits under | the caller's whole-graph fence, or else a node-scoped fence of what it read | the whole-graph fence |
| Write lane (§4.3) | for the commit only | for the whole call |
| Edits | core edits, or the rules' own edits, not both | the rules' own edits |

A fence the caller sends to a Python handler is checked when the call is dispatched and again when its edits are staged. A whole-graph fence is stale if the graph moved at all. A node-scoped one is checked together with what the handler read. A handler that proposes no edits is not checked again.

Unknown keys in an answer are refused. A read returns its value with the fence it read; a worker operation's read must return an empty `edits`. `cardo-programs-v1.md` §4.5 describes the Python side.

A program error, timeout, cancel, stale fence or moved generation discards the edits without a receipt.

An ingest operation is a different shape: it gets no snapshot, and its call runs outside the lane (ingest §3).

## 7. Runtime rules the core depends on

### 7.1 Ownership

- One owner thread in cardo-runtime owns every graph open on it. A process may run several owners, each on its own thread, behind one socket (`cardo-wire-v3.md` §2).
- `Graph` is plain synchronous data with no locks and no async. It must be `Send`, not `Sync`. Commands arrive as messages.

### 7.2 Many graphs

- The owner routes a fenced request by the fence's graph id. Each graph has its own session, revision, history, receipts and issued ids.
- There are no cross-graph batches.
- `graph.open` and `graph.close` are the wire lifecycle (`cardo-wire-v3.md` §8).

### 7.3 Events

Every commit, undo, redo and settled result is published in order to subscribers, with a cursor. A slow subscriber never stalls commands, because each has a bounded queue. On overflow the subscription ends with exactly one Lagged, delivered after the changes already queued and without waiting for a later change. To recover, subscribe again, which returns a snapshot and a cursor atomically. A lagged subscription is never re-armed; a resync taken on it is only a snapshot.

## 8. Persistence and unavailable content

### 8.1 Durability modes

Each graph declares one durability mode when it is opened:

- **Per-commit**, the default for a kernel's graphs (`FileStore::new(path, format)`, attached with `Graph::set_store`): commit, undo and redo write the store after all checks and before the swap. A store failure refuses the commit and leaves the graph in memory unchanged.
- **Explicit save** (`save(graph_data, path, format)`): commits live in memory until a `save` operation runs.
- **None** (rebuildable graphs only, §2.12): never persisted. The graph opens empty, or from admitted inline content (`cardo-lattice-v1.md` §9.1.1).

Per-commit mode survives a crash for every acknowledged commit. Explicit save survives one for each acknowledged save. Graphs persist independently: there is no atomic save across graphs.

**Writing.** Both modes that write use `write_durable(path, bytes)`:
1. Write a temporary file in the destination directory. It is named `.<name>.cardo-tmp.<pid>.<nanos>` and created with `create_new`.
2. **Full-sync** the file. On macOS that means `F_FULLFSYNC`, which `File::sync_all` uses there; plain `fsync` does not flush the drive cache.
3. Rename it over the destination.
4. On Unix, **sync the directory**, then acknowledge.
5. On Windows, acknowledge after the rename. There is no directory sync, and `DirectorySynced` is never emitted. This covers process crashes on local NTFS, not the directory entry under power loss.

A failure before the rename leaves the destination unchanged and removes the temporary file. If the directory sync fails after the rename, the destination may already hold the new bytes. Both modes then refuse `store_write_failed` with `effect: "unknown"` and `persistence_uncertain: true` in its details. The graph in memory has not moved, but reopening the file may yield the new revision, so read before repeating the write. In Rust, a per-commit refusal of this kind has the rule `persist::STORE_WRITE_UNCERTAIN`. Load never reads temporary files; the next write removes stale ones.

Explicit-save lifecycle, destination locks and guarded close are in `cardo-wire-v3.md` §8.1. A `none` graph with no source and an explicit-save graph with no path create no file and take no lock.

**Loading.** `load(path, format)` returns the `GraphData`, and `Graph::open` or `load` admits it. The graph keeps its id and revision and starts a new session. Inline initialization uses `decode(bytes, format)` and the same admission, migrations and rules included. It is not an edit and makes no receipt.

**The file.** cardo defines one codec; a kernel owns only its format identity and version. The file is pretty JSON, with nodes in id order and a trailing newline:

`{"cardo_doms": 1, "format": <identity>, "format_version": <n>, "document_id", "revision", "nodes": [<node>]}`

- Unknown top-level or node keys are refused `codec_invalid`. A format or version other than the declared one, or a `cardo_doms` other than 1, is refused `format_unsupported`. Malformed JSON and duplicate node ids are refused too.
- Issued ids are not saved.
- **Numbers are parsed exactly.** serde_json's default float parse is best-effort, and would change some values on every load and save. The workspace leaves its `float_roundtrip` feature off, because a library's feature is forced on every consumer. So the codec reads each layer as raw text and parses numbers with std. Do not simplify `decode` to `serde_json::from_slice`; `crates/cardo-core/tests/persist.rs` fails if you do.

`crates/cardo-core/tests/crash.rs` kills a real child process before the rename, after it, and after the directory sync but before the acknowledgement. Reopening yields exactly the old or the new revision.

### 8.2 Unavailable content

A node whose type or `schema_version` is absent from the Context:
- is **kept**, **saved verbatim** and **inspectable**;
- refuses edits that touch it (`node_unavailable`), except a declared migration (§3.2).

Discovery counts such nodes per type. The refusal extends to nodes that refer to it directly through a **required** reference. The rest of the graph stays editable. Load preserves unavailable content and still applies the codec, structure, schema and graph checks.

## 9. Boundary with derived work

cardo-execution owns jobs, currentness and results (`cardo-lattice-v1.md` §9.5).
- A job binds the graph fence, the registry and provider generations, and the product's own context for the question.
- An edit or a provider change makes older jobs obsolete at once. A late result is never published as current.
- The job table decides what is current. Consumers read that state and do not add freshness rules of their own.

A product that wants readers to see an outcome without consulting execution publishes it as an observation, upserted by natural key.

## 11. Adoption and performance

### 11.1 Positive adoption gate

A kernel can link cardo and still keep a revision counter or undo stack of its own. So `scripts/check_graph_adoption.py`, run by `just check`, scans the reference kernel in `crates/nonvisual-domain`. It fails if the rules declare a revision counter, undo stack or commit of their own, or if the graph is not a cardo `Graph`. Each product carries its own scan and an unused-dependency check (`cargo machete` here).

### 11.2 Performance budget

`cargo run --release --locked -p cardo-core --example perf` measures a synthetic 10,000-node graph with two hierarchies, JSON payloads and declared references. It runs through the Graph guard with full history. These are medians of five runs on arm64 with Rust 1.98.1, on a machine busy with other builds. No gate enforces the budget.

| Measure | Measured | Budget |
|---|---|---|
| stage and commit, 1 node | 0.34 ms | < 16 ms |
| stage and commit, 100 nodes | 1.5 ms | < 20 ms |
| undo | about 1 µs | < 1 ms |
| retained history, per entry | about 14 KiB | < 32 KiB |
| typed-view decode, cold | 0.36 µs | < 20 µs |
| typed-view decode, cached | 0.035 µs | < 2 µs |

## 12. Specified, not built

| Not built | Section | Until |
|---|---|---|
| The read predicates `key(T, K)` (no node, or node X, has natural key K), `children(P, H) @ c` (the children of P in hierarchy H and their order are unchanged) and `all(T) @ t` (the set of nodes of type T is unchanged). They need a children-revision per parent per hierarchy, bumped when membership or order changes, and a type-revision per type, bumped when a node of it is created, changed or deleted | §4.1 | a writer contends for the same collections |
| Automatic read recording outside Python handlers | §4.1 | the same |
| Rebase for a stage whose program checks have not finished | §4.2 | the same |
| Write-lane capacity, wait deadline and fairness | §4.3 | a real backlog |
| A store other than a file. `CommitStore` is the interface and `FileStore` its only implementation | §8.1 | a product needs one |
| Trials: keeping a stage to evaluate and then commit. `graph.batch` has a dry run (`cardo-wire-v3.md` §7.1) | — | a consumer needs it |
| Persisted core receipts | §4.5 | — |

## 13. Decision log

Each decision is now stated in the section it governs. Project-wide rulings are in `decisions.md`.
