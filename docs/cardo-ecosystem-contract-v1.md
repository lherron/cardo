# cardo ecosystem contract v1: kernels, hosts and the three kinds of verb

Status: r5.1, approved by Daedalus 2026-10-19; amended 2026-11-02. Record: `architecture/contracts/cardo-ecosystem-v1.yaml`. Rulings by Lance are marked **RULED**.

This page fixes the shared vocabulary and the split between the kernel side (cardo and its wire) and the host side (Loggia, the generic UI host, in its own repo). It builds on `cardo-core-semantics-v1.md`, `cardo-wire-v1.md`, `cardo-wire-v2.md`, `cardo-ingest-v1.md` and `cardo-agent-v1.md`. Diagram: `diagrams/ecosystem-contract.arris.json` (PNG beside it).

## 0. The claim, and the principle it serves

**The principle (RULED, Lance 2026-10-15): an agent self-modifies the UI and iterates with the user.** Every decision below is in service of that loop. A person sits with a mounted kernel and says what they want to see; an agent reads the kernel's discovered schema, writes or edits a plugin, a pane or a hot Swift surface, the running Loggia picks it up without a rebuild, the agent screenshots it, and the two iterate. The kernel side exists so the agent can learn any document without reading product source; the host side exists so the agent's change lands in the window the person is looking at.

Three rules follow from the principle and bind Loggia:

- **Every surface is hot.** Plugins (JS), islands (HTML) and native-hot Swift surfaces reload in the running app. Loggia is a developer's instrument, built and signed on the machine it runs on and never distributed, so native-hot is always on.
- **Every door is open to an agent.** `loggia` CLI: `eval`, `tree get/query/op/subscribe`, `registry dump`, `plugins reload`, `native build/watch`, `pane/window screenshot`, `methods`, and the mount verbs `mount add/ls/rm`, `discover`, `query`, `op`; file-drop hot reload; discovery on every mount. An agent needs nothing that a person at the keyboard has and the CLI lacks.
- **Every change is visible.** Screenshot gates decode pixels; a hot reload answers with a receipt; `registry dump` shows the contribution landed. The agent proves its change the way a guard would.

The claim: every kernel in the collective speaks one wire, and a host draws any kernel from its discovered schema. Membership is graded, not declared: a process is a kernel when it passes cardo wire conformance, and a host is a host when its UI document passes the same classes. §7 lists the kernels and the host.

## 1. Vocabulary

| term | meaning |
|---|---|
| **kernel** | a cardo host process that owns one or more documents and serves the wire on a Unix socket. Membership is passing `conformance/wire_suite.py`. |
| **document** | a `doms` graph under one owner, addressed by `document_id`, fenced by `{session, revision}` (semantics §4.1). |
| **host** | a process that mounts kernels and renders their documents for a person, and that serves its own **UI document** through a kernel it runs or attaches to. |
| **UI document** | the host's tree (window, workspace, slot, tab, container, leaf) and its mounts as a cardo document, `document_id: ui`. It is served by a kernel like any other document. |
| **mount** | one attached kernel socket under a host-local **mount name**, bound to the `document_id`s it serves, held in the host's **mount table** with a generation per attach. Mount names are unique in one host; `mount add` with a name in use refuses `mount_exists`. The same kernel binary may be mounted twice under two names. Documents are always addressed `<mount>:<document_id>`; a bare `document_id` is never a selector. (Not "port": `port` is a reference kind in `cardo-core/src/schema.rs`.) |
| **domain verb** | an operation that fences on a kernel's document. Owned by the kernel. Example: `nonvisual.apply_batch`. |
| **view verb** | an operation that fences on the UI document. Owned by the host. Example: `ui.apply_batch`, which Loggia's `tree op` issues. |
| **binding** | a view verb whose arguments hold a plain address `{mount, document_id, id}` into a mounted document ("show this record in this leaf"). It is a view verb; it is not named after the domain. The address is ordinary payload in the `ui` domain, not a cardo reference: cardo references are document-local (`cardo-core/src/schema.rs`, `doms.rs`) and no kernel validates or cascades across processes. The host owns a binding's liveness (§3.2). |
| **host verb** | an operation on the host process with no document: `plugins.reload`, `logs.tail`, screenshots, `eval`. Served beside the wire on the control socket, never as a document op. |
| **discovery** | the wire's description of a kernel: operations, node types, hierarchies, edit kinds, error vocabulary, and whether each operation takes a fence (wire v2 §1). |
| **live query** | a filtered read over one document that returns rows and a cursor, and a subscription that delivers diffs for the same filter (wire v2 §2). |
| **ring** | the bounded, in-memory event history a kernel serves on `events.subscribe {after}`; lag only when the cursor has fallen off it and the source is ring-only (§5, §10). It is a mount change stream, not a ledger. |
| **resource** | a node type a kernel declares attachable with a transport: what a host's resource leaf shows (wire v2 §18). `tmux-attach` is the one transport served; `canvas-stream` is reserved and refused at `registry.enable`. |
| **hint** | an optional, advisory presentation field on a node-type declaration (`title_field`, `summary_fields`, `icon`, `sort`). Never a pane, layout or widget. |

## 2. Process model **RULED**

Kernels and hosts are socket-attached processes with independent lifecycles. A host never assumes a kernel is its child: foundry's kernel is a long-running resident, arris's is started per document, the UI document's kernel may be started by the host or found running. The host's mount table records, per mount, the socket path, the generation of the current attach and the `document_id`s served; it reattaches with the recovery the wire specifies (wire v1 §9; wire v2 §3.2, §3.5).

Lifecycle supervision (lease, ready line, crash backoff, restart within a bridge bound) is the foundry host pattern (foundry `architecture/contracts/foundry-on-cardo-v1.md` §6) and is reused, not respecified. A host that starts a kernel supervises it; a host that attaches to a resident does not.

A mount opens nothing. Its documents are whatever the kernel has open; `resync` is the mount's first snapshot and cursor, and `events.subscribe {after}` follows it. A kernel whose document is not open yet is a valid, empty mount. A client may open a document over the mount: `document.open` creates one, and restores a saved one only when it carries `source`.

## 3. Three kinds of verb, routed by the fence

One flat command namespace that tells the three kinds apart by name prefix is what this contract rules out. It replaces naming with declaration:

1. **Every operation is addressed to a mount, and declares whether it takes a fence.** A client addresses an op as `<mount>:<document_id>` for a document op or `<mount>` for a kernel op that takes no document (`registry.discover`, `registry.reload`, foundry's `watch.set`, which fences on nothing because watches live in foundry's SQLite store). The host routes by the address: `ui` is the reserved mount name of `cardo-ui`, every other name is a row in the mount table. The fence is the kernel's check, never the host's router. Discovery carries `fences_on: "document" | "none"` and `effect: read | write` per operation (wire v2 §1.1) so that tool generation and renderers know which ops need a fence and which write. `fences_on` is a kind, not an id: a kernel's declarations do not know which documents will be open, and the address already names the document. There is no routing by name prefix.
2. **An address is declared content, and the host owns its liveness.** Protocol 3 declares a field as `{"kind":"address","type":NAME?}`, with value `{mount, owner?, graph, id}`. The schema checks shape only; no commit checks another app, waits on it, or cascades across it. Discovery lists a type's address fields and their optional target type. `cardo <mount> resolve ID FIELD` follows a populated field, sending its owner on the destination request. `check-addresses` scans values and counts their destinations, reporting an absent node or graph as `dangling` and a non-live mount as `unreachable`. `cardo map` shows declared fields and app-source feed edges; it never infers destinations from schemas. Loggia's existing protocol 2 `{mount, document_id, id}` leaf payload and its liveness rendering remain host state until that host converts.
3. **Host verbs are not document ops.** They keep their own namespace on the control socket and are not graded by wire conformance.
4. **Host inventory is host state, on the bridge.** The plugin inventory, the mount table and the command catalog are published to plugins as `loggia.plugins`, `loggia.mounts` and `loggia.commands`, each a snapshot plus subscribe. They are not kernel documents and are not addressed as mounts.

A plugin, an agent and the CLI are all clients of the same socket; none of them needs to know which process serves which document.

## 4. The hinge, held

A kernel declares schema and hints. A host decides rendering. A kernel never names a pane, a layout, a widget or a theme. The generic renderers (list, detail, tree, inspector) draw from discovered types and hints; islands (HTML panes) and native-hot code cover what schema cannot draw. A kernel that wants a specific picture ships a plugin for the host; it does not push the picture through the wire.

Hints are optional, so the zero-hint path is defined: the generic renderers show a node's `id` as its title and a one-line JSON summary of its payload as its body, ordered by id. A kernel that declares `title_field` or `summary_fields` replaces that; one that declares nothing still renders.

## 5. The wire

The wire's shapes, classes and break modes are owned by `cardo-wire-v1.md` and `cardo-wire-v2.md`. This contract rules only the following about it:

- **A class that cannot go red is not a class.** Every wire behaviour is a conformance class with a `break_proxy.py` mode that turns it red.
- **The ring bound is 4096 events or 32 MB (RULED)**, declared in discovery so a client can size its own catch-up. The bound applies to each document's lane (wire v2 §3.6).
- **Generic node verbs are opt-in per type.** A type declares `edits: generic` or `edits: domain_only`; the generic verbs go through `Domain::validate` like any edit (wire v2 §7).
- **Resources are the one item that pulls product transports toward the wire**, so the transport set is closed (wire v2 §18).
- **Out of the wire**: a durable journal of cardo's own (the product's ledger is the journal; semantics §12), auth (§10), client SDK generation, cross-kernel references other than from the UI document (§10).

## 6. The host: Loggia **RULED**

The generic host is **Loggia** (a loggia is an open gallery that overlooks), in its own repo, `~/praesidium/loggia`. What it ships (Swift kits, plugins, leaf kinds, guards) is that repo's to state; its build spec is `loggia/docs/loggia-phase1-spec.md`, which cites this page. This contract lives in cardo (**RULED**).

Native-hot is always on (§0). Loggia builds with hardened runtime off and ad-hoc signing (loggia `project.yml`), because hardened runtime, library validation and a sandbox each block `dlopen` of a freshly built dylib. Loggia makes no claim to run anywhere but macOS.

What the contract places on the host:

1. **The UI document is a cardo document** served by a kernel (§2). Tree ops, their revision checks and their receipts are the wire's fence, receipt and `query.subscribe` on `document_id: ui`. Loggia keeps focus authority, geometry and the pane law in process; they are host state, not document state.
2. **Mounts are the only door to kernel data.** Kernel documents reach plugins only through live queries on `<mount>:<document_id>`; there is no fixed snapshot of any kernel's state for a plugin to depend on. Host inventory (`loggia.plugins`, `loggia.mounts`, `loggia.commands`, §3.4) is host state and stays a snapshot-plus-subscribe.
3. **Every fence comes from a read.** Documents are addressed `<mount>:<document_id>`. `ctx.query(doc, filter)` answers `{rows, cursor, fence}`: `fence` is the whole-document fence the rows were read at, and each row carries its `revision`, so a per-row edit can present the node-scoped read `{kind: "node", id, revision}` (semantics §3.1). `ctx.subscribe(doc, filter, cb)` delivers diffs that carry the same. `ctx.op(doc, name, args, {fence})` takes a fence that came from a read, complete: a whole-document fence is the read's `{document_id, session, revision}`, a node-scoped fence is the read's `{document_id, session}` plus `reads` built from row revisions, as `cardo_core::NodeScopedFence` requires. The bridge never completes a fence from a later snapshot; an incomplete fence is passed through and refused by the kernel (`invalid_target`). There is no verb that hands out a "latest" fence, because a fence detached from the values it was read with is how a write silently overwrites a newer value. A stale read answers `stale_revision` or `stale_read`; a fence read before a kernel restart or a document reload answers `stale_session`. A call against a mount that is down answers `{ok: false, error: {code: "mount_unavailable"}}` and is never queued.
4. **Mounts persist in the UI document** as `mount` nodes (`socket`, served `document_id`s, last generation), declared by the `ui` domain (wire v2 §4.2), so a relaunch restores mounts and the tree together under one fence. **RULED** (Lance, 2026-10-15): one document, one fence, one restore path, and `mount add` is a tree op an agent sees in `registry dump` like everything else. The one cost, `cardo-ui` up before any other mount attaches, is already true because Loggia supervises it (§11).

## 7. Kernels and the host

Each kernel is a target of `conformance/wire_suite.py --target`.

| kernel | target | what it serves |
|---|---|---|
| `cardo-proof serve` | `cardo` | the reference host and the nonvisual reference domain; it opens no document of its own |
| `cardo-ui` | `cardo-ui` | Loggia's UI document, `ui` (§11) |
| `foundry-kernel` | `foundry` | one resident process; a rebuildable document `observations:<project>` and a `kernel.sock` per open project (foundry repo) |
| `arris serve` | `arris` | an arris document; the arris profile stays its own (wire v1 §10) |
| raspd | `aspd` | agent-spaces' front door, served from an ASP release |
| the praesidium kernel | `praesidium` | HRC's projection: one rebuildable, ingest-only document, `praesidium`, at `~/praesidium/var/run/praesidium/kernel.sock`. Its node types include `seat`, `runtime` and `generation`; a client addresses `<mount>:praesidium` and selects a type with `document.query {type}`. HRC's own store stays the record; the kernel is fed from HRC's HTTP API (repo `~/praesidium/praesidium-kernel`). |

The host is Loggia (§6). It mounts any of these by socket path and name.

The agent side is unchanged by this page: tools are generated from discovery (arris `catalog.rs`, foundry `tools.rs`), writes ride the effect wire (`cardo-agent-v1.md`), and foundry's watch/steer bridge is the agent's subscription in the same way a pane is the person's.

## 8. Gates

Each product claim is an installed-surface guard in the loggia repo with a falsification run (`--falsify`). Latency is recorded, never gated.

1. A generic inspector island renders and edits the nonvisual reference domain with zero domain-specific code (`scripts/gate1-inspector.sh`).
2. A plugin reads a second kernel's document and follows its diffs with the mount made by CLI alone and no change to host Swift (`scripts/gate2-mount.sh`).
3. Reconnect inside the ring resumes without a resync; past the ring a ring-only source resyncs; a kernel restart is seen; all are observable from the client (`scripts/gate3-replay.sh`, break mode: eat the ring). A durable source replays past the ring instead, graded by the wire suite's `durable` class.
4. A stale fence on the UI document refuses and changes nothing (`scripts/gate4-ui-fence.sh`).
5. Loggia's plugins run with no `hrc` global on the bridge, and each one's contributions appear in `registry dump` (`scripts/gate5-plugins.sh`; falsified by reintroducing one `hrc.state` read).
6. A foundry seat opens as a resource leaf and survives a respawn by re-attaching (`scripts/gate6-resource-leaf.sh`; wire v2 §18).
7. An arris canvas renders in a pane from CLI commits (`scripts/gate7-arris-canvas.sh`).

The loop in §0, run end to end against `cardo-proof`, is `scripts/walkthrough-guard.sh`. Its first product use is the file-loc dashboard over the foundry mount (loggia `plugins/foundry/file-loc`).

### Amendment 2026-11-02: live praesidium coverage

`python3 conformance/wire_suite.py --target praesidium --workdir DIR` grades the installed praesidium kernel read-only (`conformance/praesidium_live.py`). It starts no host, changes no bindings or providers, and never restarts the live kernel. It uses only reads, a `resource.attach` descriptor read that opens no attachment, and a deliberately malformed fenced `node.set` that must refuse `projection_read_only`. It observes settled bootstrap status, `seat`/`runtime`/`generation` queries and a naturally occurring seat diff. Observing `bootstrapping: false` does not prove the startup transition, and no live seat is deleted to manufacture a test. No generation-fence comparison exists in HRC or the kernel, so the attach case checks the declared fence fields and that supplied fences are refused.

What a controlled fixture proves and the live suite cannot is graded on these subjects instead:

| Claim the live suite cannot make | Wire clause | Subject in `wire_suite.py` |
| --- | --- | --- |
| Provider enable/disable/reload, registry generation and stale provider handles | wire v1 discovery/generation; wire v2 §1 | `cardo` and `cardo-ui` discovery/generation |
| Controlled creation, numeric ordering and paging after a deliberate commit, subscription insert/update/filter-exit and reset on document close | wire v2 §2.3 | `cardo` query; `cardo-ui` query |
| Ring resume, forced overflow/off-ring lag and resync following controlled commits | wire v2 §3 | `cardo` replay |
| Owned process restart, new incarnation/session and cursor disposition | wire v2 §3.5 | `cardo` restart; `aspd` restart |
| Allocating a tmux resource, deliberate respawn, ended-window refusal and reserved transport activation refusal | wire v2 §18 | `cardo` resources |
| Controlled commit/delivery performance counters | wire v2 §14 | `cardo` perf; `aspd` perf |
| Durable source, cause, ledger ingest, forced rebuild/bootstrap and keyed batches | their own specs | `cardo` (the `cardo-proof` fixtures) |

Client-write fence, revision, atomicity and persistence classes, generic node edits and structured edit refusals do not apply to an ingest-only document.

## 10. Explicitly unsupported

- A kernel naming a pane, layout, widget or theme. Hints are advisory and closed (§1).
- Replay past the ring from a ring-only source: an off-ring cursor answers `lag` and the client resyncs. A source that declares itself durable (`durability: ledger`, wire v2 §3.7) replays past the ring from the product's ledger instead. A durable journal of cardo's own is not built.
- Authentication or authorization in the kernel or the wire. Trust is carried by the transport (ssh, HRC federation). The session is a fence, not a credential (wire v1 §3).
- Cross-document references enforced by any kernel: validation, on-delete cascade or refusal across processes. An address is shape-checked content (§3 item 2); no kernel validates its destination. Any app may declare address fields.
- A document selector without a mount name. `document_id` is unique only within one kernel; across mounts it is not, by design, and the contract never relies on it being so.
- Generic verbs on a type declared `edits: domain_only`.
- A second host kind (TUI, iOS, web) in this contract. The host grade (§0) is defined so one can exist; none is specified.
- Feature flags.

## 11. The UI kernel **RULED**

The UI document is served by `cardo-ui`, a Rust kernel with a `ui` domain crate inside cardo (`crates/cardo-ui`, `crates/ui-domain`). Loggia starts and supervises it when none is running (foundry's host pattern, §2) and attaches instead when one is already serving. Loggia therefore owns two processes (`Loggia.app`, `cardo-ui`) and mounts kernels it does not own.

## 13. Review history

The approvals, rejections and their dispositions are in the record, `architecture/contracts/cardo-ecosystem-v1.yaml` (`decision_history`, `review_disposition`).
