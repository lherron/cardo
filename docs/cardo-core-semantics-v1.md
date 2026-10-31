# cardo-core semantics v1: documents, `doms`, transactions and the Registry

Status: **ruled by Lance; out for an ad-hoc Daedalus consult**, 2026-09-24. Task T-08874, campaign P-00545 (`arris/cardo-core-extraction`).
Every decision is ruled. Each carries the T-08874 comment id where it was recorded. C-24854 accepts every decision this draft first marked as a recommendation. C-24855 adds the Foundry situational model, observations, node-scoped fences, upsert by natural key and rebuildable documents. C-24856 disposes of the Daedalus consult (EN-17050): F1, F2 and F5 adopted; F3 deferred; F4 rejected. The same pass removed mirror authority enforcement and operation facets.
Daedalus's findings on this draft are advisory. Lance and clod review them together and decide whether to adopt them.

## v1 build scope (C-24859)

Lance delegated simplification to clod and mable, and v1 builds only what arris and the nonvisual proof need. Everything below the line stays specified, but its **build is deferred until Foundry adopts cardo**, or until the named trigger fires. None of these deferrals reverses a ruling.

**Built in v1:** all of §2 except natural keys, upsert and rebuildable documents; all of §3 except the natural-key declaration; the whole-document fence (§4.1) as a **tagged fence type** on the wire and in the API; stage/commit (§4.2) with the v1 commit rule "commit only if the revision is unchanged"; history and receipts (§4.4–4.5); validation layers (§5); operation binding and extension operations (§6); the runtime rules (§7); explicit and per-commit durability, the durable write routine, the generic codec and per-node unavailable content (§8).

**Deferred:**

| Deferred | Spec | Until |
|---|---|---|
| Node-scoped fences with the `node` and `absent` predicates, and rebase on commit | §4.1, §4.2 | **Landed** (ingest v1 §2.3, T-08919) |
| The `key`, `children` and `all` predicates, children/type revisions, automatic read recording, general rebase for extension operations | §4.1, §4.2 | a decisions writer that contends |
| Per-document write lane | §4.3 | **Landed** (T-08888, 10d55ba) |
| Natural keys, `upsert` and `remove_by_key` | §2.11, §3.3 | **Landed** (ingest v1 §2.1, T-08919) |
| Rebuildable documents and durability `none` | §2.12, §8.1 | **Landed** (ingest v1 §2.2, T-08919) |
| Non-file Store interface | §8.1 | Foundry adoption |
| Write-lane bounds (Daedalus F3) | §4.3 | a real backlog, after the lane exists |
| Trials (retained stages, re-stage on apply) | Retired §4.6 | Removed 2026-09-25 by Lance's ruling; no consumer. Trigger: a consumer needs evaluate-before-commit. Prior design: C-24854 B4, git history. |
| A separate asset store for large binaries. v1 embeds each asset as an `asset` node (media type plus base64 data), so a document stays one self-contained file | §2.7 | a document's size demands it (mable, T-08875) |

## 0. Scope

cardo is the shared kernel for Praesidium applications. It is **not an agent runtime**. This spec fixes the semantics of the document model and the transaction authority, plus the Registry they read. It covers:

- `doms`, the document model
- the Registry, schemas and the content model
- the Document guard: fence, stage/commit, history and receipts
- validation layers and operations, including extension operations
- runtime ownership rules that the core depends on
- persistence ordering and unavailable content
- the boundary with derived work
- adoption gates and a performance budget plan

Out of scope, each with its own task or spec:
- the wire contract and conformance suite (T-08877)
- moving arris client verbs into extension operations (T-08879)
- arris adopting `doms` (T-08875) and reducing the arris host to a facade (T-08876)
- Foundry's move to a Rust kernel child (Foundry T-08829)
- the resident/agent layer and the Journal (deferred, see §12)

Terms:
- **Consumer / product:** arris, the drawing product (arris names only the product, never the kernel); Foundry; HRCMac; the nonvisual reference domain.
- **Domain:** a product's Rust layer, holding its node families, edit kinds and rules.
- **Extension:** a Python package running in a worker process that contributes node types, validation, evaluation and operations.
- **Client:** anything that asks for a change: GUI, agent tool, CLI, socket, Python client.

## 1. Layering

```
cardo-core       doms · Registry & schemas · Document (fence, stage/commit, history, receipts)
                 · persistence interface · id provisioning
cardo-execution  jobs & currentness · providers & workers                    depends on core
cardo-runtime    owner & admission · operations · events                     depends on core, execution
cardo-wire       protocol & discovery                                        depends on runtime
```

**RULED (C-24854).** This is the target dependency order. `cardo-execution` uses the core whole-document fence payload. `cardo-runtime` gains core and execution dependencies when its owner and adapter use those crates (T-08885); it has no unused forward edges in the meantime. `cardo-wire` does not exist yet. `cardo-core` must never depend on a product, on Python, on a GUI, or on an agent runtime. `just check` enforces the allowed dependency boundary.

## 2. `doms`: the document model

### 2.1 Every document is a `doms` graph (RULED, C-24851, C-24852, C-24853)

Every consumer's document is a `doms`: a graph of **typed nodes** that link to each other through **declared reference fields**.
- Some reference fields are declared as **hierarchies**. A hierarchy is single-valued, acyclic, and optionally ordered.
- The kernel owns the *structure*. Node *meaning* stays opaque to it.
- `doms` is required for every product. Foundry's is shallow: situational nodes with few or no hierarchies.
- The name is `doms`, deliberately not "DOM": this is not a single browser tree. A product may declare zero, one or several hierarchies.
- The earlier "opaque `D::State` plus optional forest" model (C-24848) is superseded. The forest's records, groups and bindings are subsumed by nodes, hierarchies and reference fields.

### 2.2 The three layers of a node (RULED, C-24852)

| Layer | Owned and checked by | Contents |
|---|---|---|
| Kernel attributes | cardo-core | `id`, `type`, `schema_version`, `provider`; `created_revision` and `updated_revision` (used by node-scoped fences, §4.1); for each declared hierarchy, the node's parent and (if the hierarchy is ordered) its order key |
| Domain attributes | the domain, against its declared node-family schema | e.g. arris placement transform, plane/depth, attachment points, `display_name` |
| Extension payload | the extension, against its declared payload schema | e.g. `arris.rectangle` width, height, fill, corner radius |

References are typed fields in the domain-attribute or payload layers. The kernel finds them through the schemas (§3.3). Domains write no references hook and no payload hook.

### 2.3 Hierarchies (RULED, C-24852)

A hierarchy declaration gives:
- a name,
- whether it is ordered,
- if ordered, its **sort key**;
- its parent deletion policy: `refuse` (default) or `cascade`.

For every declared hierarchy, the kernel enforces: the parent exists, there is exactly one parent or the node is a root, and there are no cycles. Deleting a parent refuses while dependent children remain unless the same batch deletes or reparents them, or that hierarchy declares `cascade`; cascading deletion names the children in the candidate change set. The `order_between` helper generates variable-length base-62 authored keys, so inserting between siblings does not renumber them. A domain sort key names one or more domain-attribute paths; the kernel compares their JSON scalar values and breaks ties by id.

The arris mapping keeps today's structure unchanged:
- `group` is logical membership, unordered. It replaces `parent_group`.
- `owner` is visual containment, ordered. It replaces `placement.owner`, and its order key replaces `placement.order`.
- **Planes (RULED):** plane stays a domain attribute. The `owner` hierarchy sorts page-level children by `(plane index, order)`, and ground-sorted surfaces sort by depth fields through a sort key the domain declares. There are no plane subtrees.
- **Symbols (RULED):** definitions sit under a `defs` root in the `owner` hierarchy and are never painted directly. An instance is a placed node with a `definition` reference (on delete: refuse) and an overrides payload.

Field mapping for arris (RULED, C-24852):
- `parent_group` becomes the `group` parent.
- `placement.owner` and `placement.order` become the `owner` parent and order key.
- transform, plane and attachments become domain attributes.
- `bindings` and `style_bindings` become reference fields.
- edge `source` and `target` become **reference-or-literal** fields.

### 2.4 Identity (RULED, C-24852)

- Every node has an id. Ids are client-authored as today, or provisioned (below).
- There is **one namespace per document** across every node type.
- A create with a duplicate id is refused. No other identity gates are added.
- Ids are stable across save and load.
- Composite ids (`box-1.caption`) are a naming convention only. The kernel gives dots no meaning.
- **`ids.provision(document_id, count, prefix?)`** returns ids that are unique in the document and were never issued, used or deleted in the current session. One call reserves at most 10,000 ids; a larger `count` is refused `invalid_input`. How the client uses them is up to the client. Unused provisioned ids expire with the session. "Never reused" is a property of provisioned ids, not a rule enforced on client-authored ids.
- **RULED (C-24854):** a new session, started by load or reset, begins a fresh issued set that always excludes ids present in the loaded document. Ids deleted in an earlier session may be provisioned again. This is safe because history is cleared on load.
- **RULED (C-24854):** copy-with-remap is a generic operation. It provisions new ids and rewrites every reference inside the copied subtree using the declared reference fields.

### 2.5 Payload representation (RULED C-24851, C-24854)

Domain attributes and extension payloads are stored as **JSON values in `doms`**, with **typed views** that Rust domains decode on access and cache per node revision.

Reasons:
- Extension payload schemas are declared at runtime from Python, so they are dynamic anyway.
- Making `doms` generic over each domain's Rust node enum would complicate the kernel for one consumer.

We revisit this only if the performance budget (§11.2) shows decode cost matters.

### 2.6 Derived data never enters `doms` (RULED C-24851, C-24854)

1. `doms` holds only authored values and **observations** (§2.9). Values computed *from the document itself* never enter it.
2. Evaluation never writes to `doms`. Results live in cardo-execution, keyed by node id, document revision and registry generation.
3. Keeping a computed value requires an explicit edit, and that edit requires a *current* result. This generalizes arris's "materialise on detach" rule.
4. Save never writes derived results.
5. Load never requires evaluation.

### 2.7 What is not a node (RULED, C-24851)

- Large binary assets live in an asset store and are referenced from nodes.
- Dense numeric data (points, strokes) stays inside a payload.
- Ephemeral view state (focus, sidebar geometry, filter typing) stays outside the document. This is the HRCMac view-state split.

### 2.8 Structural sharing (RULED, C-24851)

Staging copies and history entries must share structure: persistent maps and shared node storage. Whole-document deep copies per stage are not acceptable (see §11.2).

### 2.9 Observations (RULED C-24855)

An observation records a fact about an **external system**. It is not derived from the document, and it cannot be recomputed from it. Examples:
- "`just verify` ran green at 07:01 at commit 83c4484"
- "kernel.rs is 1,034 lines with complexity 108 at commit 83c4484"
- "T-08872 is in progress"

Observation nodes are allowed in `doms`. Their types declare three provenance domain attributes:
- `observed_at`
- `source`: which adapter observed it
- `about`: what it describes, e.g. a commit sha or a task id

A reader can therefore judge whether an observation still applies, for example whether it is still about HEAD. Currentness of observations is a product rule; the kernel does not interpret provenance.

### 2.10 Mirrored data (RULED C-24855, C-24856)

Much of a situational document **mirrors** facts owned elsewhere: wrkq tasks, HRC sessions, git, `just` runs.
- An ingest adapter keeps these nodes current.
- To change such a fact, a client acts on the system that owns it, and the change returns through ingest.
- This is a convention and a product responsibility. The kernel does not enforce who may write which node (C-24856: enforcement was rejected as security theater). Writers are trusted local code.

### 2.11 Upsert by natural key: current situation, not a ledger (RULED C-24855)

- A node type may declare a **natural key**: a list of payload or domain-attribute fields, e.g. `(recipe)` for a `check` observation or `(path)` for a `file_metric`.
- The kernel enforces natural-key uniqueness per type per document.
- An **`upsert`** edit names the type and the key values:
  - if a node with that key exists, its fields are replaced and it keeps its id;
  - otherwise the node is created, with an id from `ids.provision`.
- An `upsert` may name a parent per hierarchy, and a reference target, by type and natural key instead of by id. The kernel resolves each one to the live node's id when the edit applies, in batch order, and refuses `unknown_target` if no live node has that key. It stores the id. Ingest v1 §2.1.1 has the rules.
- The next `just verify` observation therefore **overwrites** the previous one.
- `doms` holds the **current situation only**. It is never a time series or a ledger. History policy `none` is the expected setting for observation documents. Any time series a product wants lives outside cardo.

### 2.12 Rebuildable documents (RULED C-24855)

A document containing only mirrored and observation nodes may be declared **rebuildable**. On loss or corruption it is re-created empty and re-ingested from its sources rather than restored. Its durability mode may therefore be `explicit save` or `none` (§8.1).

## 3. Registry and schemas

### 3.1 The Registry is data (RULED C-24854)

The Registry holds declarations and handler identities. It runs nothing.

- **Families**, keyed by name: node types, edit kinds, operations, errors, ports, hierarchies.
- Each declaration carries its schema.
- Rust domains declare statically. Extensions declare when activated. A name collision refuses the colliding provider's entire activation.
- One **composed snapshot per generation**.
- Any provider enable, disable or reload produces a **new** snapshot with a higher generation. A snapshot is never edited in place.

"Catalogue" (today's arris `TypeCatalogue`, `EdgeCatalogue` and `TreatmentCatalogue`) and core's static `ComposedRegistry` are both replaced by this one Registry.

### 3.2 The Context (RULED C-24854, A2)

- Every domain call (`apply`, `validate`) receives the **Context**: the immutable Registry snapshot at generation *g*.
- A Stage records *g*. Commit refuses if the current generation differs (`registry_generation_moved`).
- Undo and redo restore state **verbatim** and never re-validate. Nodes that the current snapshot cannot interpret become unavailable content (§8.2).

### 3.3 Schema content model v1 (RULED C-24854)

**Field kinds:**

| Kind | Options |
|---|---|
| `number`, `integer` | min, max, exclusive bounds, default, unit label |
| `boolean` | default |
| `string` | nonblank, pattern, max length |
| `enum` | closed value list |
| `object` | closed field list (unknown fields refused); `required` and `nullable` name fields. A nullable field stores an explicit `null` as authored, distinct from absent, because a domain may distinguish explicit none from unset (D2.b) |
| `array` | item schema, max length |
| `reference` | allowed target node types or capabilities; on delete of target: `refuse` \| `clear` \| `cascade`; cardinality one \| list |
| `reference-or-literal` | a reference as above, or an inline value of a declared schema (arris edge endpoints) |
| `port reference` | a reference plus a port name, where the port is declared by the target type |
| `json` | none: any non-null value, unchecked, never walked for references. For opaque domain values such as nonvisual `value` and arris symbol overrides (D2.a) |

**Wire values (T-08883):** a reference is an id string, or an array of ids when its cardinality is list. A reference-or-literal is `{"ref": id}` or `{"literal": value}`. A port reference is `{"node": id, "port": name}`, or an array of those. `null` is never a value except in a field its object declares `nullable`, and an absent field means unset. `default` is declarative only: the checker never fills one in, and a document stores only what was authored. The declarations use the same JSON form for Rust domains (through serde) and for extensions, and unknown keys are refused.

**A node-type declaration** gives:
- the payload schema;
- the domain-attribute schema, from the domain's family declaration;
- capabilities, which are interface-like tags such as `placed` or `captionable`;
- ports (name plus result schema);
- the allowed parent types per hierarchy;
- whether the type may be a root;
- `validate`: whether its extension declares a `validate`, so each created or changed node of the type queues an extension check (§4.2 step 7; T-08884);
- an optional **natural key** (§2.11).

**A hierarchy declaration** gives: its name; ordered or not; and its sort key, which is either the authored order key or a key the domain declares.

**Excluded from v1:** inheritance and subtyping (capabilities cover the need), computed or derived fields, cross-field rules (they stay in extension `validate`), and selectors or queries.

**Unchanged:** schemas describe payloads, domain attributes, edit wire shapes and operation inputs and outputs. Nothing declares a schema for a whole document; `doms` provides its structure.

## 4. The Document guard

### 4.1 Fence (RULED C-24854, A3)

`Fence { document_id, session, revision }`, checked in **every build**. Today's release-build hole (a `debug_assert` only) is closed.

| Event | document_id | session | revision |
|---|---|---|---|
| create | new | new | 0 |
| commit, undo, redo | same | same | +1; never goes backwards |
| stale write (old session or revision) | refused, no change | | |
| registry generation moved between stage and commit | refused, no change | | |
| load / reset | same (or the loaded id) | **new** | **restored from the saved document** |
| save | same | same | same |

- **Node-scoped fence (RULED C-24855, C-24856).** Instead of the whole-document revision, a write may present `{document_id, session, reads}`. `reads` is a set of **read predicates** stating every premise the writer based its edit on, including premises about absence and collections:

  | Predicate | Holds when |
  |---|---|
  | `node(X) @ r` | node X exists with `updated_revision` r |
  | `absent(X)` | no node with id X exists |
  | `key(T, K) absent` / `key(T, K) = X` | no node of type T has natural key K / the node with that key is X |
  | `children(P, H) @ c` | parent P's child set and order in hierarchy H is unchanged since children-revision c |
  | `all(T) @ t` | the set of nodes of type T is unchanged since type-revision t |

  - The kernel keeps a **children-revision** per parent per hierarchy (bumped when membership or order changes) and a **type-revision** per node type (bumped when a node of that type is created, changed or deleted).
  - The write is refused as stale if any predicate no longer holds.
  - **Extension operations get their predicates recorded automatically** from what they read through their read-only snapshot, so they cannot under-declare. Wire clients declare their own; soundness is relative to what they declare.
  - Commits to unrelated nodes (an ingest adapter's observations, or another client editing a different box) no longer invalidate it.
  - The whole-document fence stays the default.
  - Domain `validate` still runs on the whole candidate, so cross-node rules hold regardless of how narrow the fence is.
  - The receipt records which fence form was used.
- **Wire form (T-08884).** A write names a `Target`: `"current"`, or `{"fence": {"kind": "whole_document", "document_id", "session", "revision"}}`. The `kind` tag leaves room for the node-scoped variant; unknown keys and kinds are refused. Sessions are minted from wall-clock nanoseconds, process id and a process counter, so a session held from before a restart or a load never matches.
- The host incarnation is not part of the fence; it belongs to cardo-runtime.
- The session is a fence, not a credential.
- **Fence on writes (RULED C-24854, A3 #5):**
  - Wire clients (agents, sockets, extension operations) must present a fence.
  - In-process clients such as the GUI may pass an explicit `target: current`; the receipt records the revision the edit landed on.
  - Omitting the fence never means last-write-wins.

### 4.2 Stage and commit

1. **Fence check.** A stale target is refused.
2. **Copy** the document (structurally shared).
3. **Apply.** Edits are decoded into the domain's edit kinds and applied by the domain to the candidate only.
4. **Schema checks.** Every created or changed node's payload and domain attributes are checked against their declared schemas. A type missing from the Context is refused at that node.
5. **Structural checks.** Hierarchy invariants (§2.3), reference targets and cardinality (§3.3), and the identity namespace (§2.4).
6. **Domain validate.** Whole-document rules, run on every stage and load, including batches made only of core edits.
7. **Extension checks.** Queued for each changed node whose type declares an extension `validate` (§4.3).
8. **Commit.** Re-check the fence and the generation; push history; swap; issue a receipt.

**Never swap a stale candidate (RULED C-24856).** Swapping in a candidate is allowed only if the document is still at the revision the candidate was staged from.
- If the document has moved on and the fence still holds (possible with node-scoped fences), commit **re-stages**: it re-applies the batch's edits to the live state and re-runs steps 3–7. Extension checks re-run only for nodes whose inputs changed.
- The receipt records `rebased: true`.
- A retained candidate can therefore never erase a commit made after it was staged.

A batch targets **exactly one document** (RULED, C-24850). A batch is atomic: one revision, or nothing.

### 4.3 Asynchronous extension checks: the per-document write lane (RULED C-24854, B1)

- Steps 1–6 run synchronously on the owner.
- If extension checks are needed, the stage is **parked** and the checks run in the worker.
- While a stage is parked, **other writes to the same document queue** behind it. Reads, and writes to other documents, continue.
- When the checks complete, commit re-checks the generation (a provider may have reloaded) and commits or refuses.
- Checks have a timeout. A timeout or a cancel refuses the batch with no change.
- Queue capacity, queue-wait deadlines and fairness guarantees (Daedalus F3) are **deferred** until the rest of the spec is settled and a real backlog is observed (C-24856).
- Extension operations (§6.2) use the same lane.

Rationale: letting other writes interleave would repeatedly refuse slow-check batches behind fast ones (starvation). The lane keeps the fence re-check trivial and the model simple.

### 4.4 History (RULED C-24854, B2)

- The policy is declared per document when it is opened: `none` | `bounded(n)` | `full`.
- Entries are structurally shared before/after snapshots. They are in memory only, cleared on load, and never persisted.
- Undo and redo restore captured state and **never re-run** an operation or a provider.
- A new edit after an undo discards the redo branch.
- Expected policies: arris full, HRCMac bounded, Foundry none for its rebuildable observations document and bounded for its decisions document (§10).

### 4.5 Receipts (RULED C-24854, B3)

Every commit, undo and redo returns a receipt and emits it as an event (§7.3). Fields:
- `receipt_id`, `document_id`
- operation name, client role
- session, registry generation
- revision before → after
- created, touched and deleted node ids
- `redo_branch_discarded`, undo and redo depth

Receipts are not durable in core; see the Journal (§12).
Receipts may carry an optional domain summary value from the validated stage.

## 5. Validation layers

| Layer | Written by | Runs where | Sees | Catches |
|---|---|---|---|---|
| Schema checks | nobody: derived from declarations | kernel | one node's fields | kinds, ranges, enums, required and unknown fields, reference targets |
| Extension `validate` | extension author (Python) | worker | one node of its own type, read-only | per-object rules a schema cannot state (e.g. corner radius ≤ ½ min(width, height)) |
| Domain `validate` | product (Rust) | owner thread | the whole candidate | cross-node rules (e.g. edge endpoints attachable, style slots resolvable) |

Rule of thumb: a rule the schema can express is declared, not coded. A rule about one object goes in the extension. A rule about relationships or the whole document goes in the domain.

## 6. Operations

### 6.1 Operation binding (RULED C-24854; lifts nonvisual's `OperationBinding`)

An operation is a declaration plus exactly one handler.
- The declaration gives: name, input schema, output schema.
- The handler runs on the owner, after the fence check, with access to the document and the kernel services. There is no per-operation capability scoping; handlers are trusted code (C-24856).
- Discovery and agent tool surfaces are generated from these declarations.

### 6.2 Extension operations (RULED, C-24849)

Extensions may register operations. Such an operation:
- is declared with schemas in the Registry and runs in the worker;
- receives a read-only snapshot plus its arguments;
- returns a **proposed edit batch** carrying the fence and generation it read at;
- enters the write lane (§4.3) and is committed through the normal path;
- never touches state directly;
- is never re-run by undo.

Rust domains keep registering operations through operation binding.

## 7. Runtime rules the core depends on

### 7.1 Ownership (RULED C-24854, A4 base)

- One owner thread in cardo-runtime owns every open document.
- `Document` is plain synchronous data with no locks and no async.
- Commands arrive as messages.
- Documents must be `Send`, not `Sync`.

### 7.2 Many documents (RULED, C-24850)

- The owner holds `document_id → Document` and routes each request by the fence's `document_id`.
- `document.open` and `document.close` are runtime operations.
- Each document has its own session, revision, history, receipts and id-provision set.
- There are no cross-document batches.

### 7.3 Events

Every commit, undo, redo and settled result is published in order to subscribers, with a cursor. A slow subscriber never stalls commands: each has a bounded queue. On overflow the subscription ends with exactly one Lagged, delivered after the changes already queued and without waiting for a later change. Recover by subscribing again, which returns a snapshot and cursor atomically. A lagged subscription is never re-armed; a snapshot (resync) taken on it is only a snapshot. (Revised under T-08923, EN-17454.)

## 8. Persistence and unavailable content

### 8.1 Durability modes (RULED C-24854, C1)

Each document declares one durability mode when it is opened:

- **Per-commit** (Foundry, HRCMac): the store write happens inside commit, after all checks and before the swap. A store failure refuses the commit and leaves state unchanged.
- **Explicit save** (arris): commits live in memory until a `save` operation runs.
- **None** (rebuildable documents only, §2.12): never persisted; re-ingested on start.

All modes that write use one routine (RULED C-24856):
1. Write a temporary file in the destination directory.
2. **Full-sync** the file. On macOS that means `F_FULLFSYNC`; plain `fsync` does not flush the drive cache.
3. Rename it over the destination.
4. **Sync the directory**, so the rename itself survives a crash.
5. Only then acknowledge.

A failure leaves the existing destination unchanged. Only per-commit mode claims crash durability for every acknowledged commit; explicit save claims it for the save alone.

- Documents persist independently. There is no atomic save across documents.
- `doms` defines one generic native codec. Domains own only their format identity and version.
- **No migration (RULED, C-24851):** cardo-based arris starts a fresh native format. v1–v10 documents are read with an old binary.

**Built (T-08886), `cardo_core::persist`:**
- **Per-commit:** attach `FileStore::new(path, format)` with `Document::set_store`. Commit, undo and redo each write before the swap.
- **Explicit save:** `save(doms, path, format)`.
- **Load:** `load(path, format)` returns the `Doms`, and `Document::open` or `load` admits it. The document keeps its id and revision and starts a new session.
- **The routine** is `write_durable(path, bytes)`.
  - Its temp file is `.<name>.cardo-tmp.<pid>.<nanos>`, created with `create_new`, then full-synced with `File::sync_all`. On Apple platforms std implements that as `fcntl(F_FULLFSYNC)`.
  - A failure before the rename removes the temp file.
  - Load never reads temp files. The next write removes stale ones; one owner thread per document (§7.1) means no live write owns them.
  - A directory-sync error after the rename is returned unacknowledged. A per-commit write then refuses while the file already holds the new revision. Reopening yields the new revision, which is still "old or new".
- **The file:** pretty JSON with nodes in id order and a trailing newline:
  `{"cardo_doms": 1, "format": <identity>, "format_version": <n>, "document_id", "revision", "nodes": [<node>]}`.
  - Unknown top-level or node keys are refused (`codec_invalid`), as are a format or format version other than the declared one and any `cardo_doms` other than 1 (`format_unsupported`). Truncated or malformed JSON and duplicate node ids are refused too.
  - Session state (issued ids) is not saved.
- **Numbers are parsed exactly.** serde_json's default float parse is best-effort, and the workspace deliberately omits `float_roundtrip` (T-08873). Without an exact parse, about one computed f64 in ten would change text on every load and save, so unavailable layers would not be saved verbatim. So the codec reads each layer as raw text (serde_json's additive `raw_value` feature) and parses numbers with std. Do not "simplify" `decode` back to `serde_json::from_slice`: `tests/persist.rs` fails if you do.
- **Crash proof:** `tests/crash.rs` SIGKILLs a real child process in three places: before the rename, after the rename, and after the directory sync but before the acknowledgement. Reopening yields exactly the old or the new revision.

### 8.2 Unavailable content (RULED C-24854, C2)

A node whose type or `schema_version` is absent from the Context:
- is **kept**, **saved verbatim** and **inspectable**;
- refuses edits that touch it;
- is skipped by evaluation, which reports an explicit `unavailable` result.

The refusal also extends to nodes that depend on it through a **required** reference, found from the declared references. The rest of the document stays editable. This replaces arris's whole-document refusal. A load never fails because a type is unavailable; it fails only on structural or codec errors.

## 9. Boundary with derived work

cardo-execution owns jobs, currentness and results.
- A job binds the document fence, the registry generation and the inputs it read.
- An edit or a provider change makes older jobs obsolete immediately, and a late result is never published as current.
- There is one currentness predicate. Consumers do not invent competing freshness rules (shadow-architecture §4).

Foundry's persisted currentness (HEAD, config revision, entry version, handler digest) is the first requirement this boundary must satisfy. That design belongs to the execution spec, not this one. When a run settles, Foundry publishes its outcome as an observation node (§2.9, upserted by natural key), so readers see the current situation without consulting execution.

## 10. How each consumer maps

| | arris | Foundry | HRCMac |
|---|---|---|---|
| `doms` shape | page/surface/defs roots; `group` + `owner` hierarchies; objects, edges, styles, symbols as nodes | project situational model: mirrored work items and assignments (wrkq, HRC), check observations (`just verify`), code metrics (per file), plus owned decisions (holds, sequencing). Fitkit config stays in Foundry's store, outside `doms` | workspace nodes; pane-layout split tree as children; plugin membership nodes |
| revision | session-scoped today; persisted in the new format | session-scoped for the rebuildable observation document; persisted for owned decisions | persisted (`WorkspaceFile.revision`) |
| history | full | none (observations); bounded (decisions) | bounded |
| durability | explicit save | none / rebuildable (observations); per-commit (decisions) | per-commit (JSON) |
| Context generation | provider generation | adapter and node-type declaration generation | plugin inventory generation |
| outside `doms` | evaluated geometry, render results | fitkit config, any time series, full finding lists | view state, plugin storage |

## 11. Adoption and performance

### 11.1 Positive adoption gate (required by T-08875)

P-00520 extracted a core that its original product never adopted, and it passed on preservation alone. So T-08875 must pass a **positive** gate:
- a source scan proving the arris domain declares no revision counter, undo stack or commit of its own, and that its document is a cardo `doms` document;
- a **falsification**: restore a local undo stack and show the gate fail.

Every consumer workspace adds an unused-dependency gate, because a declared-but-unused dependency is how P-00520's graph checks were satisfied.

### 11.2 Performance budget (T-08882 measurement)

A reproducible release example (`cargo run --release --locked -p cardo-core --example perf`) exercises a 10,000-node synthetic document with `group` and ordered `owner` links, JSON payloads, and declared references. On arm64 / Rust 1.98.1, as medians of five runs, stage + commit (copy, apply, full checks, install) took 5.73 ms for one node and 4.74 ms for 100 nodes. Restoring a shared snapshot took 3 µs; retained history cost was approximately 13 KiB per entry, measured by RSS delta across 1,000 entries. Typed-view decode averaged 0.201 µs cold and 0.016 µs cached across 1,000 nodes.

Through the Document guard (T-08884: fence check, stage, full checks, commit with full history), medians of five runs were 4.9 ms for one node and 6.4 ms for 100 nodes, undo about 1 µs and about 13.5 KiB per retained history entry, all within the thresholds below.

Proposed v1 thresholds on this fixture: one-node stage + commit <16 ms, 100-node <20 ms, undo <1 ms, history <32 KiB/entry, cold typed-view decode <20 µs, cached <2 µs. A miss reopens only the typed-view cache of §2.5. The JSON layers stay serializable as authored. `im::OrdMap` was selected over `rpds::HashTrieMap`: 1,000 clone-and-edit operations on 10,000 keys took 297 µs versus 353 µs in a small local comparison, and `im` provides deterministic ordered iteration. Full measurements and method: `var/wrkq-artifacts/T-08882/PERF.md`.

## 12. Deferred and open

- **Journal / evidence**: a durable accepted/committed/replied record. It is deferred. Receipts and events are cardo's evidence surface; product journals stay in the product.
- **Selectors / queries** over `doms` for agents: deferred.
- **Wire contract**: T-08877, in `docs/cardo-wire-v1.md`, graded by `conformance/wire_suite.py`.
- **Client verbs as extension operations**: T-08879.
- **Toolchain**: the declared rust-version 1.84 is false, since the reference domain needs 1.86 or later. Decide together with the workspace edition.

## 13. Decision log

| Id | Decision | Status |
|---|---|---|
| A1 | Every document is a `doms` graph; node meaning opaque; required for every product | RULED C-24848, amended C-24851, named C-24853 |
| A1.a | Hierarchies declared; arris `group` + `owner`; three node layers; field mapping | RULED C-24852 |
| A1.b | Symbols under a `defs` root; planes as a domain attribute with hierarchy sort keys | RULED C-24852 |
| A1.c | Identity reuses arris rules; `ids.provision`; no extra gates | RULED C-24852 |
| A1.d | JSON payloads with typed views | RULED C-24851, C-24854 |
| A1.e | Structural sharing; no migration; derived data never in `doms`; non-node data | RULED C-24851, C-24854 |
| A2 | Immutable Context per generation; generation re-checked at commit; verbatim undo | RULED C-24854 |
| A3 | `{document_id, session, revision}` in every build; load restores revision; explicit `current` only in-process | RULED C-24854 |
| A4 | One owner thread, synchronous data, `Send` not `Sync` | RULED C-24854 |
| A4.a | Many documents per runtime; no cross-document batches | RULED C-24850 |
| B1 | Per-document write lane for asynchronous extension checks | RULED C-24854 |
| B2 | Per-document history policy; structurally shared; in memory | RULED C-24854 |
| B3 | Receipt fields; emitted as events | RULED C-24854 |
| B4 | Trials as retained stages with full re-check | RETIRED (Lance 2026-09-25) |
| C1 | Per-commit or explicit-save durability; one atomic write routine; independent documents | RULED C-24854 |
| C2 | Per-node unavailable content, extended over required references | RULED C-24854 |
| D1 | Extension operations return proposed edits | RULED C-24849 |
| D2 | Keyed Registry families; declarations carry schemas; snapshot per generation; content model v1 | RULED C-24854 |
| D2.a | `json` field kind | mable T-08883 |
| D2.b | `nullable` object fields | mable T-08875 |
| F1 | Foundry's document is the project situational model; fitkit config outside `doms` | RULED C-24855 |
| F2 | Observations with provenance allowed in `doms` | RULED C-24855 |
| F3 | Mirrored data is a convention; no kernel write-authority enforcement | RULED C-24855, amended C-24856 |
| F4 | Node-scoped fences (A3 extension) with read predicates (node, absence, natural key, children, type set); automatic reads for extension operations | RULED C-24855, C-24856 |
| F5 | Upsert by natural key; current situation only, never a ledger | RULED C-24855 |
| F6 | Rebuildable documents; durability `none` allowed for them | RULED C-24855 |
| R1 | Never swap a stale candidate; re-stage against live state | RULED C-24856 (Daedalus F2) |
| R2 | Durable write: full sync, rename, directory sync, then ack | RULED C-24856 (Daedalus F5) |
| R3 | Write-lane bounds (capacity, wait deadline, fairness) | DEFERRED C-24856 (Daedalus F3) |
| R4 | No mirror authority enforcement or operation facets | RULED C-24856 (Daedalus F4 rejected) |
| V1 | v1 build scope: Foundry-only surface and the write lane deferred (see top of document) | DECIDED C-24859 (delegated to clod and mable) |
