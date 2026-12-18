# cardo-core semantics v1: graphs, transactions and the Registry


Status: ruled by Lance (2026-09-24, task T-08874) and built. §13 records each ruling. §12 lists what is specified here but not built.

## 0. Scope

cardo is a kernel and kernel modules (`decisions.md`, first entry). This spec describes the part every opening rests on: the graph model and the transaction authority, plus the Registry they read. cardo is **not an agent runtime**. It covers:

- the graph model
- the Registry, schemas and the content model
- the Graph guard: fence, stage/commit, history and receipts
- validation layers and operations, including program operations
- runtime ownership rules that the core depends on
- persistence ordering and unavailable content
- the boundary with derived work
- adoption gates and a performance budget plan

Specified elsewhere:
- the wire contract and its conformance suite (`docs/cardo-wire-v3.md` §0)
- ingest (`cardo-ingest-v1.md`), durable subscriptions (`cardo-subscriptions-v1.md`) and projections (`cardo-projections-v1.md`)
- the agent effect layer (`cardo-agent-v1.md`)
- how each product adopts cardo, which is that product's own work

Terms:
- **Kernel:** what a product builds on cardo and an operator addresses by name: the arris kernel (arris alone names the drawing product); Foundry; the praesidium kernel; Loggia's `ui` kernel; the nonvisual reference kernel. A running copy is an instance.
- **Graph:** a set of typed nodes joined by declared references, under one fence. It was called the document, and its data `doms`; the saved file keeps the `cardo_doms` key (§8.1).
- **Provider:** anyone who contributes declarations to the Registry: the base provider `cardo`, a kernel's built-in, a module's, a program's.
- **Rules:** a kernel's Rust layer (`Rules`), holding its edit kinds and its whole-graph validation.
- **Program:** a Python child the kernel supervises. As a provider it contributes node types, validation, evaluation and operations.
- **Handler:** the code behind one operation.
- **Client:** anything that asks for a change: GUI, agent tool, CLI, socket, Python client.

## 1. Layering

```
cardo-core           graph data · Registry & schemas · Graph (fence, stage/commit, history, receipts)
                     · persistence · id provisioning                             no cardo dependency
cardo-store          SQLite primitives over a product's connection · ledgers     no cardo dependency
cardo-execution      jobs & currentness · providers, workers, programs           depends on core
cardo-runtime        owner & admission · operations · events · ingest · the wire depends on core, execution, store
cardo-runtime-tokio  async adapter                                               depends on runtime, store
cardo-agent          effect authority for agent tool calls                       depends on cardo-agent-contracts only
cardo-app            a kernel's lifecycle, openings, registry record; the parts    depends on core, runtime
```

**RULED (C-24854).** `cardo-core` must never depend on a product, on Python, on a GUI, or on an agent runtime. `just check` enforces the allowed dependencies of core, execution and runtime (`scripts/check_layering.py`) and keeps the agent crates apart from them (`scripts/check_agent_boundary.py`). The wire is a module of `cardo-runtime`, not a crate.

## 2. The graph model

### 2.1 Every graph has one model

Every kernel's graph is a set of **typed nodes** that link to each other through **declared reference fields**. Its data is `GraphData` (`cardo_core::graph_data`).
- Some reference fields are declared as **hierarchies**. A hierarchy is single-valued, acyclic, and optionally ordered.
- The kernel owns the *structure*. Node *meaning* stays opaque to it.
- The model is required for every kernel. Foundry's graph is shallow: situational nodes with few or no hierarchies.
- It is a graph, deliberately not a "DOM": not a single browser tree. A kernel may declare zero, one or several hierarchies.

### 2.2 The three layers of a node

| Layer | Owned and checked by | Contents |
|---|---|---|
| Kernel attributes | cardo-core | `id`, `type`, `schema_version`, `provider`; `created_revision` and `updated_revision` (used by node-scoped fences, §4.1); for each declared hierarchy, the node's parent and (if the hierarchy is ordered) its order key |
| Domain attributes (`domain_attributes`, the stored name) | the kernel, against its declared node-family schema | e.g. arris placement transform, plane/depth, attachment points, `display_name` |
| Payload | the type's provider, against its declared payload schema | e.g. `arris.rectangle` width, height, fill, corner radius |

References are typed fields in the domain-attribute or payload layers. The kernel finds them through the schemas (§3.3). Rules write no references hook and no payload hook.

### 2.3 Hierarchies

A hierarchy declaration gives:
- a name,
- whether it is ordered,
- if ordered, its **sort key**;
- its parent deletion policy: `refuse` (default) or `cascade`.

For every declared hierarchy, the kernel enforces: the parent exists, there is exactly one parent or the node is a root, and there are no cycles. Deleting a parent refuses while dependent children remain unless the same batch deletes or reparents them, or that hierarchy declares `cascade`; cascading deletion names the children in the candidate change set. The `order_between` helper generates variable-length base-62 authored keys, so inserting between siblings does not renumber them. A domain sort key (`sort_key: {"domain": …}`) names one or more domain-attribute paths; the kernel compares their JSON scalar values and breaks ties by id.

The arris mapping keeps today's structure unchanged:
- `group` is logical membership, unordered. It replaces `parent_group`.
- `owner` is visual containment, ordered. It replaces `placement.owner`, and its order key replaces `placement.order`.
- **Planes (RULED):** plane stays a domain attribute. The `owner` hierarchy sorts page-level children by `(plane index, order)`, and ground-sorted surfaces sort by depth fields through a sort key the kernel declares. There are no plane subtrees.
- **Symbols (RULED):** definitions sit under a `defs` root in the `owner` hierarchy and are never painted directly. An instance is a placed node with a `definition` reference (on delete: refuse) and an overrides payload.

Field mapping for arris (RULED, C-24852):
- `parent_group` becomes the `group` parent.
- `placement.owner` and `placement.order` become the `owner` parent and order key.
- transform, plane and attachments become domain attributes.
- `bindings` and `style_bindings` become reference fields.
- edge `source` and `target` become **reference-or-literal** fields.

### 2.4 Identity

- Every node has an id. Ids are client-authored as today, or provisioned (below).
- There is **one namespace per graph** across every node type.
- A create with a duplicate id is refused. No other identity gates are added.
- Ids are stable across save and load.
- Composite ids (`box-1.caption`) are a naming convention only. The kernel gives dots no meaning.
- **`ids.provision(document_id, count, prefix?)`** returns ids that are unique in the graph and were never issued, used or deleted in the current session. One call reserves at most 10,000 ids; a larger `count` is refused `invalid_input`. How the client uses them is up to the client. Unused provisioned ids expire with the session. "Never reused" is a property of provisioned ids, not a rule enforced on client-authored ids.
- **RULED (C-24854):** a new session, started by load or reset, begins a fresh issued set that always excludes ids present in the loaded graph. Ids deleted in an earlier session may be provisioned again. This is safe because history is cleared on load.
- **RULED (C-24854):** copy-with-remap is a generic graph-data function (`GraphData::copy_subtree`), not a runtime or wire operation. It provisions new ids and rewrites every reference inside the copied subtree using the declared reference fields.

### 2.5 Payload representation

Domain attributes and payloads are stored as **JSON values in the graph**, with **typed views** that Rust rules decode on access and cache per node revision.

Reasons:
- Program payload schemas are declared at runtime from Python, so they are dynamic anyway.
- Making the graph generic over each kernel's Rust node enum would complicate the kernel for one consumer.

### 2.6 Derived data never enters the graph

1. The graph holds only authored values and **observations** (§2.9). Values computed *from the graph itself* never enter it.
2. Evaluation never writes to the graph. Results live in cardo-execution, keyed by node id, graph revision and registry generation.
3. Keeping a computed value requires an explicit edit, and that edit requires a *current* result. This generalizes arris's "materialise on detach" rule.
4. Save never writes derived results.
5. Load never requires evaluation.

### 2.7 What is not a node

- Large binary assets live in an asset store and are referenced from nodes.
- Dense numeric data (points, strokes) stays inside a payload.
- Ephemeral view state (focus, sidebar geometry, filter typing) stays outside the graph.

### 2.8 Structural sharing

Staging copies and history entries must share structure: persistent maps and shared node storage. Whole-graph deep copies per stage are not acceptable (see §11.2).

### 2.9 Observations

An observation records a fact about an **external system**. It is not derived from the graph, and it cannot be recomputed from it. Examples:
- "`just verify` ran green at 07:01 at commit 83c4484"
- "kernel.rs is 1,034 lines with complexity 108 at commit 83c4484"
- "T-08872 is in progress"

Observation nodes are allowed in a graph. A node type is an observation type when its declaration sets `observation: true`. The kernel reads that flag in two places: only observation types may live in a rebuildable graph (§2.12), and an observation type may not admit the generic `node.*` operations.

Provenance is a product rule. A type may declare domain attributes such as `observed_at` and `about` (a commit sha, a task id) so a reader can judge whether an observation still applies; the kernel does not interpret them. The one attribute the runtime knows is `source`: a type written by an ingest operation declares a string `source` domain attribute, and the runtime stamps it (ingest v1 §3.1).

### 2.10 Mirrored data

Much of a situational graph **mirrors** facts owned elsewhere: wrkq tasks, HRC sessions, git, `just` runs.
- An ingest adapter keeps these nodes current.
- To change such a fact, a client acts on the system that owns it, and the change returns through ingest.
- This is a convention and a product responsibility. The kernel does not enforce who may write which node (C-24856: enforcement was rejected as security theater). Writers are trusted local code.

### 2.11 Upsert by natural key: current situation, not a ledger

- A node type may declare a **natural key**: a list of payload or domain-attribute fields, e.g. `(recipe)` for a `check` observation or `(path)` for a `file_metric`.
- The kernel enforces natural-key uniqueness per type per graph.
- An **`upsert`** edit names the type and the key values:
  - if a node with that key exists, its fields are replaced and it keeps its id;
  - otherwise the node is created, with an id from `ids.provision`.
- An `upsert` may name a parent per hierarchy, and a reference target, by type and natural key instead of by id. The kernel resolves each one to the live node's id when the edit applies, in batch order, and refuses `unknown_target` if no live node has that key. It stores the id. Ingest v1 §2.1.1 has the rules.
- The next `just verify` observation therefore **overwrites** the previous one.
- A graph holds the **current situation only**. It is never a time series or a ledger. History policy `none` is the expected setting for observation graphs. Any time series a product wants lives outside cardo.

### 2.12 Rebuildable graphs

A graph may be declared **rebuildable**. It then admits only nodes of observation types (§2.9) and the kernel's own ingest cursor; any other node is refused `not_rebuildable`. On loss or corruption it is re-created empty and re-ingested from its sources rather than restored. Its durability mode may therefore be `explicit save` or `none` (§8.1).

## 3. Registry and schemas

### 3.1 The Registry is data

The Registry holds declarations and handler identities. It runs nothing.

- **Families**, keyed by name: node types, node families, edit kinds, operations, errors, ports, hierarchies, and open families a provider defines.
- Each declaration carries its schema.
- Rust providers declare statically. Programs declare when activated.
- The runtime composes its own base provider, `cardo`, into the Registry at generation 0, so the first `registry.enable` answers generation 1. It declares the `cardo.ingest_cursor` type, the `upsert` and `remove_by_key` edit kinds and the error vocabulary, and no operations. Type names starting `cardo.` are reserved to it, and reloading or disabling it is refused `reserved_provider`. A name collision refuses the colliding provider's entire activation.
- One **composed snapshot per generation**.
- Any provider enable, disable or reload produces a **new** snapshot with a higher generation. A snapshot is never edited in place.

### 3.2 The Context

- Every rules call (`apply`, `validate`) receives the **Context**: the immutable Registry snapshot at generation *g*.
- A Stage records *g*. Commit refuses if the current generation differs (`registry_generation_moved`).
- Undo and redo restore state **verbatim** and never re-validate. Nodes that the current snapshot cannot interpret become unavailable content (§8.2).

Reloading a changed type checks stored nodes in all open graphs against the
proposed schema. A failing unchanged version refuses `type_change_needs_version`;
a raised version without a complete declared payload migration refuses
`type_change_strands_nodes`. Every rewrite is checked against the new schema
and graph rules before any graph commits. Migration payload and schema version
move together in one ordinary history commit per graph. Undo restores both
verbatim; the old version is then unavailable content under §8.2. Storage failure
after checking ends the owner; it is not a refused reload that keeps serving.
`CoreEdit::MigratePayload`, `Graph::stage_migrations` and
`Graph::open_migrating` implement this internal transition and have no wire edit decoder. Ordinary stage, commit, undo and cold admission without a declared migration retain their rules.

### 3.3 Schema content model v1

The `address` kind (`{"kind":"address","type":NAME?}`) is a cross-kernel
value `{mount, owner?, graph, id}`: required nonblank strings for mount, graph
and id, an optional nonblank owner, and no other fields. `type` is declaration
metadata, not a local or foreign reference constraint. The checker never
connects to its destination or applies local reference deletion rules to it.
Discovery exposes address fields and the generated card names their declared
types (`cardo-lattice-v1.md` §7.1; `Schema::Address`).


**Field kinds:**

| Kind | Options |
|---|---|
| `number`, `integer` | min, max, exclusive bounds, default, unit label |
| `boolean` | default |
| `string` | nonblank, pattern, max length |
| `enum` | closed value list |
| `object` | closed field list (unknown fields refused); `required` and `nullable` name fields. A nullable field stores an explicit `null` as authored, distinct from absent, because a kernel may distinguish explicit none from unset (D2.b) |
| `array` | item schema, max length |
| `reference` | allowed target node types or capabilities; on delete of target: `refuse` \| `clear` \| `cascade`; cardinality one \| list |
| `reference-or-literal` | a reference as above, or an inline value of a declared schema (arris edge endpoints) |
| `port reference` | a reference plus a port name, where the port is declared by the target type |
| `json` | none: any non-null value, unchecked, never walked for references. For opaque product values such as nonvisual `value` and arris symbol overrides (D2.a) |
| `map` | string keys, values of one schema (no references); `nullable_values` lets an entry hold an explicit `null`, distinct from an absent key, while every non-null entry still satisfies the values schema (protocol 3.4, T-13680) |

**Wire values:** a reference is an id string, or an array of ids when its cardinality is list. A reference-or-literal is `{"ref": id}` or `{"literal": value}`. A port reference is `{"node": id, "port": name}`, or an array of those. `null` is never a value except in a field its object declares `nullable` or an entry of a map declared `nullable_values`, and an absent field means unset. `default` is declarative only: the checker never fills one in, and a graph stores only what was authored. The declarations use the same JSON form for built-in providers (through serde) and for module and program providers, and unknown keys are refused.

**A node-type declaration** gives:
- the payload schema;
- the domain-attribute schema, from the kernel's family declaration;
- capabilities, which are interface-like tags such as `placed` or `captionable`;
- ports (name plus result schema);
- the allowed parent types per hierarchy;
- whether the type may be a root;
- `validate`: whether its program declares a `validate`, so each created or changed node of the type queues a program check (§4.2 step 7);
- an optional **natural key** (§2.11);
- `observation` (§2.9), and for an observation an optional `live_until` attribute (projections v1 §4);
- `edits`: whether the kernel's generic `node.*` operations may change it (`docs/cardo-wire-v3.md` §14);
- `attachable`: whether `resource.attach` answers for it (`docs/cardo-wire-v3.md` §29);
- a description and advisory presentation hints (`docs/cardo-wire-v3.md` §4).

**A hierarchy declaration** gives: its name; ordered or not; and its sort key, which is either the authored order key or a key the kernel declares.

**Excluded from v1:** inheritance and subtyping (capabilities cover the need), computed or derived fields, and cross-field rules (they stay in program `validate`). Queries over a graph are a wire operation (`graph.query`, `docs/cardo-wire-v3.md` §10), not part of the content model.

**Unchanged:** schemas describe payloads, domain attributes, edit wire shapes and operation inputs and outputs. Nothing declares a schema for a whole graph; the graph model provides its structure.

## 4. The Graph guard

### 4.1 Fence

`WholeGraphFence { graph_id, session, revision }` is checked in **every build**.

| Event | graph id | session | revision |
|---|---|---|---|
| create | new | new | 0 |
| commit, undo, redo | same | same | +1; never goes backwards |
| stale write (old session or revision) | refused, no change | | |
| registry generation moved between stage and commit | refused, no change | | |
| load / reset | same (or the loaded id) | **new** | **restored from the saved graph** |
| save | same | same | same |

- **Node-scoped fence (RULED C-24855, C-24856).** A write that accepts a node-scoped fence presents the graph identity, session and `reads`. `reads` is a set of **read predicates** stating every premise the writer based its edit on, including premises about absence and collections. **Built: `node` and `absent`.** The `key`, `children` and `all` predicates and the two revisions they need are specified but not built, and automatic read recording is built only for Python write handlers (below; §12):

  | Predicate | Holds when |
  |---|---|
  | `node(X) @ r` | node X exists with `updated_revision` r |
  | `absent(X)` | no node with id X exists |
  | `key(T, K) absent` / `key(T, K) = X` | no node of type T has natural key K / the node with that key is X |
  | `children(P, H) @ c` | parent P's child set and order in hierarchy H is unchanged since children-revision c |
  | `all(T) @ t` | the set of nodes of type T is unchanged since type-revision t |

  - The deferred collection predicates would require a **children-revision** per parent per hierarchy (bumped when membership or order changes) and a **type-revision** per node type (bumped when a node of that type is created, changed or deleted).
  - The write is refused as stale if any predicate no longer holds.
  - Automatic read recording is built for Python write handlers only (lattice §3.3): their point reads become `node`/`absent` predicates, and each type they query is held as an internal `all(T)` premise. That premise is checked at stage by comparing the handler's snapshot with the live nodes of that type, not by a type-revision. It is not a wire predicate. Other callers supply their own predicates on operations that accept a node-scoped fence.
  - Commits to unrelated nodes (an ingest adapter's observations, or another client editing a different box) no longer invalidate it.
  - The whole-graph fence stays the default. Program operations, undo and redo take only a whole-graph fence and refuse a node-scoped one `invalid_argument`; Rust-bound operations and the `node.*` operations accept it.
  - Rules `validate` still runs on the whole candidate, so cross-node rules hold regardless of how narrow the fence is.
  - The receipt records which fence form was used.
- **Wire form.** For graph writes, the wire accepts a `whole_graph` fence with `graph`, `session` and `revision`, or a `node_scoped` fence with `graph`, `session` and `reads` (`docs/cardo-wire-v3.md` §5). Unknown keys and kinds are refused. A session held from before a restart or a load never matches.
- The host incarnation is not part of the fence; it belongs to cardo-runtime.
- The session is a fence, not a credential.
- **Fence on writes (RULED C-24854, A3 #5):**
  - Wire clients must present a fence for graph edits. Operation addressing and the wire's fence requirements are defined in `docs/cardo-wire-v3.md` §4–§5.
  - In-process clients such as the GUI may pass an explicit `target: current`; the receipt records the revision the edit landed on. A wire client that sends `current` is refused `fence_required`. A host may map named operations to `current` for requests that carry no target (`WireServer::with_current`).
  - Omitting the fence never means last-write-wins.

### 4.2 Stage and commit

1. **Fence check.** A stale target is refused.
2. **Copy** the graph (structurally shared).
3. **Apply.** Edits are decoded into the rules' edit kinds and applied by the rules to the candidate only.
4. **Schema checks.** Every created or changed node's payload and domain attributes are checked against their declared schemas. A type missing from the Context is refused at that node.
5. **Structural checks.** Hierarchy invariants (§2.3), reference targets and cardinality (§3.3), and the identity namespace (§2.4).
6. **Rules validate.** The kernel's whole-graph rules, run on every stage and load, including batches made only of core edits. Load always checks the whole graph. At stage the default is the same whole-graph check; rules whose `apply` already validated the candidate may check only the changed nodes (`validate_staged`).
7. **Program checks.** Queued for each changed node whose type declares a program `validate` (§4.3).
8. **Commit.** Re-check the fence and the generation; push history; swap; issue a receipt.

**Never swap a stale candidate (RULED C-24856).** Swapping in a candidate is allowed only if the graph is still at the revision the candidate was staged from.
- If the graph has moved on and the fence still holds (possible with node-scoped fences), commit **re-stages**: it re-applies the batch's edits to the live state and re-runs steps 3–6. Program checks are not re-run: a stage with checks outstanding is not rebased, and a rebase that changes a node needing a check is refused `extension_checks_pending`.
- The receipt records `rebased: true`.
- A retained candidate can therefore never erase a commit made after it was staged.

A batch targets **exactly one graph** (RULED, C-24850). A batch is atomic: one revision, or nothing.

### 4.3 Asynchronous program checks: the per-graph write lane

- Steps 1–6 run synchronously on the owner.
- If program checks are needed, the stage is **parked** and the checks run in the program.
- While a stage is parked, **other writes to the same graph queue** behind it in admission order, then run against the current revision, so a whole-graph fence that went stale meanwhile is refused then. Snapshots, commands for other graphs, provider reloads, event delivery and `ingest.wake`, `ingest.detach` and `ingest.status` do not wait.
- When the checks complete, commit re-checks the generation (a provider may have reloaded) and commits or refuses.
- Checks have a timeout. A timeout or a cancel refuses the batch with no change.
- Queue capacity, queue-wait deadlines and fairness guarantees (Daedalus F3) are not built, and wait for a real backlog (C-24856).
- Program operations (§6.2) use the same lane. Ingest operations are the one exception: the provider call runs outside the lane (ingest v1 §3.4).

Rationale: letting other writes interleave would repeatedly refuse slow-check batches behind fast ones (starvation). The lane keeps the fence re-check trivial and the model simple.

### 4.4 History

- The policy is declared per graph when it is opened: `none` | `bounded(n)` | `full`.
- Entries are structurally shared before/after snapshots. They are in memory only, cleared on load, and never persisted.
- Undo and redo restore captured state and **never re-run** an operation or a provider.
- A new edit after an undo discards the redo branch.
- History policy `none` is the expected setting for a rebuildable observation graph (§2.11).

### 4.5 Receipts

Every commit, undo and redo returns a receipt and emits it as an event (§7.3). Fields:
- `receipt_id`, `document_id`
- operation name, client role
- session, registry generation
- revision before → after
- created, touched and deleted node ids
- `redo_branch_discarded`, undo and redo depth

Receipts are not durable in core (§12).
Receipts may carry an optional rules summary value from the validated stage.

## 5. Validation layers

| Layer | Written by | Runs where | Sees | Catches |
|---|---|---|---|---|
| Schema checks | nobody: derived from declarations | kernel | one node's fields | kinds, ranges, enums, required and unknown fields, reference targets |
| Program `validate` | program author (Python) | program | one node of its own type, read-only | per-object rules a schema cannot state (e.g. corner radius ≤ ½ min(width, height)) |
| Rules `validate` | kernel (Rust) | owner thread | the whole graph at load; the whole candidate at stage unless the rules narrow it (§4.2 step 6) | cross-node rules (e.g. edge endpoints attachable, style slots resolvable) |

Rule of thumb: a rule the schema can express is declared, not coded. A rule about one object goes in the program. A rule about relationships or the whole graph goes in the rules.

## 6. Operations

### 6.1 Handlers

An operation is a declaration plus exactly one handler.
- The declaration gives: name, description, input schema and output schema, plus what changes how the operation is run: its kind (command or ingest), effect (read or write), how it is addressed (`fences`: by graph, or by mount with no graph fence), and optional idempotency, held-answer and ingest fields (`docs/cardo-wire-v3.md` §4, §16 and §28; ingest v1 §3.1).
- The handler runs on the owner, after the fence check where the operation takes one, with access to the graph and the kernel services. There is no per-operation capability scoping; handlers are trusted code (C-24856).
- Discovery and agent tool surfaces are generated from these declarations.

### 6.2 Program operations

Programs may register graph-addressed operations. Such an operation:
- is declared with schemas in the Registry and runs in the program;
- receives a read-only snapshot plus its arguments: `{"snapshot": {"fence", "generation", "nodes", "history"}, "arguments"}`. The history readback carries `undo_depth` and `redo_depth` from the same graph state (`docs/cardo-wire-v3.md` §6.1);
- returns a **proposed edit batch** carrying the fence and generation it read at: exactly `{"fence", "generation", "edits", "value"}`, with unknown keys refused. The kernel's decoder turns `edits` into its rules' edits;
- enters the write lane for a write (§4.3) and commits through the normal path. A read returns its value with the fence it read and must supply an empty `edits` array;
- never touches state directly;
- is never re-run by undo.

A program error, timeout, cancel, stale fence or moved generation discards the batch without a receipt.

An ingest operation is a program operation of a different shape: no snapshot, and its call runs outside the lane (ingest v1 §3).

Rust providers register operations by binding a Rust handler.

## 7. Runtime rules the core depends on

### 7.1 Ownership

- One owner thread in cardo-runtime owns every graph open on that owner. A process may run several owners, each on its own thread, behind one socket (`docs/cardo-wire-v3.md` §2).
- `Graph` is plain synchronous data with no locks and no async.
- Commands arrive as messages.
- Graphs must be `Send`, not `Sync`.

### 7.2 Many graphs

- The owner holds graph id → `Graph` and routes a fenced request by the fence's graph id.
- The wire exposes graph lifecycle through `graph.open` and `graph.close` (`docs/cardo-wire-v3.md` §8).
- Each graph has its own session, revision, history, receipts and id-provision set.
- There are no cross-graph batches.

### 7.3 Events

Every commit, undo, redo and settled result is published in order to subscribers, with a cursor. A slow subscriber never stalls commands: each has a bounded queue. On overflow the subscription ends with exactly one Lagged, delivered after the changes already queued and without waiting for a later change. Recover by subscribing again, which returns a snapshot and cursor atomically. A lagged subscription is never re-armed; a snapshot (resync) taken on it is only a snapshot.

## 8. Persistence and unavailable content

### 8.1 Durability modes

Each graph declares one durability mode when it is opened:

- **Per-commit** (for example cardo-ui's `ui` graph): the store write happens inside commit, after all checks and before the swap. A store failure refuses the commit and leaves state unchanged.
- **Explicit save** (arris): commits live in memory until a `save` operation runs.
- **None** (rebuildable graphs only, §2.12): never persisted; re-ingested on start or initialized with admitted inline observation content.

All modes that write use one routine (RULED C-24856):
1. Write a temporary file in the destination directory.
2. **Full-sync** the file. On macOS that means `F_FULLFSYNC`; plain `fsync` does not flush the drive cache.
3. Rename it over the destination.
4. On Unix, **sync the directory** before acknowledging.
5. On Windows, acknowledge after the flushed file replaces the destination in step 3. Windows omits the directory sync and never emits `DirectorySynced`. This covers process crashes on local NTFS. There is no guarantee for the directory entry under power loss.

A failure before rename leaves the existing destination unchanged. A directory-sync failure after rename may leave changed destination bytes and is reported as uncertain, without a claim of unchanged bytes or a confirmed new saved baseline. Only per-commit mode claims crash durability for every acknowledged commit; explicit save claims it for the save alone. Protocol 3.5 explicit-save baseline, destination lock handoff and guarded lifecycle actions are owned by wire v3 §8.1; they do not add recovery machinery.

- Graphs persist independently. There is no atomic save across graphs.
- cardo defines one generic native codec. Kernels own only their format identity and version.
- **No migration (RULED, C-24851):** cardo-based arris starts a fresh native format. v1–v10 graphs are read with an old binary.

**In `cardo_core::persist`:**
- **Per-commit:** attach `FileStore::new(path, format)` with `Graph::set_store`. Commit, undo and redo each write before the swap.
- **Explicit save:** `save(graph_data, path, format)`.
- **Load:** `load(path, format)` returns the `GraphData`, and `Graph::open` or `load` admits it. The graph keeps its id and revision and starts a new session. Runtime inline initialization calls `decode(bytes, format)` and the same saved-graph admission, including migrations and rules. It is not an edit or a synthetic receipt. Source-free `none` and pathless explicit-save openings create no file lock or backing file; actual source/durability paths and managed persisted graphs retain their locks.
- **The routine** is `write_durable(path, bytes)`.
  - Its temp file is `.<name>.cardo-tmp.<pid>.<nanos>`, created with `create_new`, then full-synced with `File::sync_all`. On Apple platforms std implements that as `fcntl(F_FULLFSYNC)`.
  - A failure before the rename removes the temp file.
  - Load never reads temp files. The next write removes stale ones; one owner thread per graph (§7.1) means no live write owns them.
  - A directory-sync error after the rename is returned unacknowledged. A per-commit write then refuses while the file already holds the new revision. Reopening yields the new revision, which is still "old or new".
- **The file:** pretty JSON with nodes in id order and a trailing newline:
  `{"cardo_doms": 1, "format": <identity>, "format_version": <n>, "document_id", "revision", "nodes": [<node>]}`.
  - Unknown top-level or node keys are refused (`codec_invalid`), as are a format or format version other than the declared one and any `cardo_doms` other than 1 (`format_unsupported`). Truncated or malformed JSON and duplicate node ids are refused too.
  - Session state (issued ids) is not saved.
- **Numbers are parsed exactly.** serde_json's default float parse is best-effort, and the workspace deliberately omits `float_roundtrip` (T-08873). Without an exact parse, about one computed f64 in ten would change text on every load and save, so unavailable layers would not be saved verbatim. So the codec reads each layer as raw text (serde_json's additive `raw_value` feature) and parses numbers with std. Do not "simplify" `decode` back to `serde_json::from_slice`: `tests/persist.rs` fails if you do.
- **Crash proof:** `tests/crash.rs` SIGKILLs a real child process in three places: before the rename, after the rename, and after the directory sync but before the acknowledgement. Reopening yields exactly the old or the new revision.

### 8.2 Unavailable content

A node whose type or `schema_version` is absent from the Context:
- is **kept**, **saved verbatim** and **inspectable**;
- refuses edits that touch it;
- is skipped by evaluation, which reports an explicit `unavailable` result.

The refusal also extends to nodes that depend on it through a **required** reference, found from the declared references. The rest of the graph stays editable. Load preserves unavailable content and still applies the codec, structure, schema and graph admission checks (§4.2 and §8.1).

## 9. Boundary with derived work

cardo-execution owns jobs, currentness and results.
- A job binds the graph fence, the registry generation and the inputs it read.
- An edit or a provider change makes older jobs obsolete immediately, and a late result is never published as current.
- There is one currentness predicate. Consumers do not invent competing freshness rules (shadow-architecture §4).

Foundry's persisted currentness (HEAD, config revision, entry version, handler digest) is the first requirement this boundary must satisfy. That design belongs to the execution spec, not this one. When a run settles, Foundry publishes its outcome as an observation node (§2.9, upserted by natural key), so readers see the current situation without consulting execution.

## 11. Adoption and performance

### 11.1 Positive adoption gate

P-00520 extracted a core that its original product never adopted, and it passed on preservation alone. So adoption is gated positively: a source scan proves that a kernel's rules declare no revision counter, undo stack or commit of its own and that its graph is a cardo `Graph`, and the scan is shown to fail when a local undo stack is restored. In this repo the scan is `scripts/check_graph_adoption.py` over the nonvisual reference kernel, run by `just check`; each product carries its own.

Every consumer workspace also runs an unused-dependency gate (`cargo machete` here), because a declared-but-unused dependency is how P-00520's graph checks were satisfied.

### 11.2 Performance budget

A reproducible release example (`cargo run --release --locked -p cardo-core --example perf`) exercises a 10,000-node synthetic graph with `group` and ordered `owner` links, JSON payloads, and declared references. On arm64 / Rust 1.98.1, as medians of five runs, stage + commit (copy, apply, full checks, install) took 5.73 ms for one node and 4.74 ms for 100 nodes. Restoring a shared snapshot took 3 µs; retained history cost was approximately 13 KiB per entry, measured by RSS delta across 1,000 entries. Typed-view decode averaged 0.201 µs cold and 0.016 µs cached across 1,000 nodes.

Through the Graph guard (fence check, stage, full checks, commit with full history), medians of five runs were 4.9 ms for one node and 6.4 ms for 100 nodes, undo about 1 µs and about 13.5 KiB per retained history entry, all within the thresholds below.

Thresholds on this fixture (not enforced by a gate): one-node stage + commit <16 ms, 100-node <20 ms, undo <1 ms, history <32 KiB/entry, cold typed-view decode <20 µs, cached <2 µs. `im::OrdMap` was selected over `rpds::HashTrieMap`: 1,000 clone-and-edit operations on 10,000 keys took 297 µs versus 353 µs in a small local comparison, and `im` provides deterministic ordered iteration.

## 12. Specified, not built

| Not built | Spec | Until |
|---|---|---|
| The `key`, `children` and `all` read predicates as wire predicates, children- and type-revisions, automatic read recording outside Python handlers (lattice §3.3), and rebase for stages with program checks | §4.1, §4.2 | a decisions writer that contends |
| Write-lane bounds: capacity, wait deadline, fairness (Daedalus F3) | §4.3 | a real backlog |
| A store other than a file. `CommitStore` is the interface; `FileStore` is its only implementation | §8.1 | a product needs one |
| Trials (retained stages, re-stage on apply). Removed 2026-09-25 by Lance's ruling; no consumer | — | a consumer needs evaluate-before-commit |
| A persisted record of core receipts. Receipts and events are core's evidence surface and live in memory. Durable records are a product's own ledger (`cardo-subscriptions-v1.md`) and the agent action journal (`cardo-agent-v1.md`) | §4.5 | — |

## 13. Decision log

| Id | Decision | Status |
|---|---|---|
| A1 | Every graph is one typed-node model; node meaning opaque; required for every kernel | RULED C-24848, amended C-24851, named C-24853 |
| A1.a | Hierarchies declared; arris `group` + `owner`; three node layers; field mapping | RULED C-24852 |
| A1.b | Symbols under a `defs` root; planes as a domain attribute with hierarchy sort keys | RULED C-24852 |
| A1.c | Identity reuses arris rules; `ids.provision`; no extra gates | RULED C-24852 |
| A1.d | JSON payloads with typed views | RULED C-24851, C-24854 |
| A1.e | Structural sharing; no migration; derived data never in the graph; non-node data | RULED C-24851, C-24854 |
| A2 | Immutable Context per generation; generation re-checked at commit; verbatim undo | RULED C-24854 |
| A3 | `{document_id, session, revision}` in every build; load restores revision; explicit `current` only in-process | RULED C-24854 |
| A4 | One owner thread, synchronous data, `Send` not `Sync` | RULED C-24854 |
| A4.a | Many graphs per runtime; no cross-graph batches | RULED C-24850 |
| B1 | Per-graph write lane for asynchronous program checks | RULED C-24854 |
| B2 | Per-graph history policy; structurally shared; in memory | RULED C-24854 |
| B3 | Receipt fields; emitted as events | RULED C-24854 |
| B4 | Trials as retained stages with full re-check | RETIRED (Lance 2026-09-25) |
| C1 | Per-commit or explicit-save durability; one atomic write routine; independent graphs | RULED C-24854 |
| C2 | Per-node unavailable content, extended over required references | RULED C-24854 |
| D1 | Program operations return proposed edits | RULED C-24849 |
| D2 | Keyed Registry families; declarations carry schemas; snapshot per generation; content model v1 | RULED C-24854 |
| D2.a | `json` field kind | mable T-08883 |
| D2.b | `nullable` object fields | mable T-08875 |
| F1 | Foundry's graph is the project situational model; fitkit config outside the graph | RULED C-24855 |
| F2 | Observations with provenance allowed in a graph | RULED C-24855 |
| F3 | Mirrored data is a convention; no kernel write-authority enforcement | RULED C-24855, amended C-24856 |
| F4 | Node-scoped fences (A3 extension) with read predicates (node, absence, natural key, children, type set); automatic reads for program operations | RULED C-24855, C-24856 |
| F5 | Upsert by natural key; current situation only, never a ledger | RULED C-24855 |
| F6 | Rebuildable graphs; durability `none` allowed for them | RULED C-24855 |
| R1 | Never swap a stale candidate; re-stage against live state | RULED C-24856 (Daedalus F2) |
| R2 | Durable write: full sync, rename, directory sync, then ack | RULED C-24856 (Daedalus F5) |
| R3 | Write-lane bounds (capacity, wait deadline, fairness) | DEFERRED C-24856 (Daedalus F3); not built |
| R4 | No mirror authority enforcement or operation facets | RULED C-24856 (Daedalus F4 rejected) |
