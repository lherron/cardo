# cardo ecosystem contract v1: kernels, hosts and the three kinds of verb

> Amendment 2026-11-02 (P-00919, T-12361; kernel record r1.9): HRC’s projection moved to the praesidium kernel, document `praesidium`, with `seat`, `runtime` and `generation` types at `~/praesidium/var/run/praesidium/kernel.sock`. Earlier HRC document and process descriptions below are historical. A5 is closed (T-11426, 9cc10d1); `bench/hrc_a5.py` is retired. Live conformance: `python3 conformance/wire_suite.py --target praesidium --workdir DIR`.

Status: r5.1, 2026-10-19. Author mable; r5 amendment by clod (T-11406). r5.1 APPROVED by daedalus at 21542cb (EN-32412; record architecture/contracts/cardo-ecosystem-v1.yaml, 8265e9c); r4.2 APPROVED at e2950c8 (EN-30364, fff24ce). r5 changes §7 step 4 and §10 to the library shape HRC is being ported to, and notes three additive wire items (§5); nothing else moves. Dispositions in §13. This page fixes the shared vocabulary and the split between the kernel side (cardo, wire v2) and the host side (loggia, the generic UI host built fresh from HRCMac's generic Swift in its own repo). The two build specs that follow cite it; neither restates it. Rulings by Lance on 2026-10-15 are marked **RULED**.

It builds on `cardo-core-semantics-v1.md`, `cardo-wire-v1.md`, `cardo-ingest-v1.md` and `cardo-agent-v1.md`. Where it names a wire behaviour that does not exist yet, that is wire v2 work (§5). Diagram: `diagrams/ecosystem-contract.arris.json` (PNG beside it); the two thinking-draft frames that preceded this page are in `hrc-ios/diagrams/ecosystem/`.

## 0. The claim, and the principle it serves

**The principle (RULED, Lance 2026-10-15): an agent self-modifies the UI and iterates with the user.** Every decision below is in service of that loop. A person sits with a mounted kernel and says what they want to see; an agent reads the kernel's discovered schema, writes or edits a plugin, a pane or a hot Swift surface, the running loggia picks it up without a rebuild, the agent screenshots it, and the two iterate. The kernel side exists so the agent can learn any document without reading product source; the host side exists so the agent's change lands in the window the person is looking at. The first real exercise of the loop is a dashboard for one fitkit measurement (file-loc) over the mounted foundry kernel, built entirely from loggia's doors (§8, exit proof).

Three rules follow from the principle and bind loggia:

- **Every surface is hot.** Plugins (JS), islands (HTML) and native-hot Swift surfaces reload in the running app. HRCMac gates native-hot to Debug builds and serves only the compiled fallback in Release; loggia removes that gate. Loggia is a developer's instrument, signed for the machine it runs on, never a TestFlight product, so native-hot is always on.
- **Every door is open to an agent.** `loggia` CLI: `eval`, `tree get/query/op/subscribe`, `registry dump`, `plugins reload`, `native build/watch`, `pane/window screenshot`, `methods`, and the mount verbs `mount add/ls/rm`, `discover`, `query`, `op`; file-drop hot reload; discovery on every mount. An agent needs nothing that a person at the keyboard has and the CLI lacks. The worked example is `loggia-first-mount-walkthrough.md`.
- **Every change is visible.** Screenshot gates decode pixels; a hot reload answers with a receipt; `registry dump` shows the contribution landed. The agent proves its change the way a guard would.

The claim: every kernel in the collective speaks one wire, and a host draws any kernel from its discovered schema. Membership is graded, not declared: a process is a kernel when it passes cardo wire conformance, and a host is a host when its UI document passes the same classes. Three products already pass the kernel grade (`cardo-proof`, `arris serve`, `foundry-kernel`); nothing passes the host grade yet, because the only host (HRCMac) keeps its UI document in a hand-written Swift store that reimplements the kernel's primitives.

## 1. Vocabulary

| term | meaning |
|---|---|
| **kernel** | a cardo host process that owns one or more documents and serves the wire on a Unix socket. Membership is passing `conformance/wire_suite.py`. |
| **document** | a `doms` graph under one owner, addressed by `document_id`, fenced by `{session, revision}` (semantics §4.1). |
| **host** | a process that mounts kernels and renders their documents for a person, and that serves its own **UI document** through a kernel it runs or attaches to. |
| **UI document** | the host's tree (window, workspace, slot, tab, container, leaf) as a cardo document, `document_id: ui`. It is served by a kernel like any other document. |
| **mount** | one attached kernel socket under a host-local **mount name**, bound to the `document_id`s it serves, held in the host's **mount table** with a generation per attach. Mount names are unique in one host; `mount add` with a name in use refuses `mount_exists`. The same kernel binary may be mounted twice under two names (two project foundries both serve a document named `observations`). Documents are always addressed `<mount>:<document_id>`; a bare `document_id` is never a selector. (Not "port": `port` is a reference kind in `cardo-core/src/schema.rs`.) |
| **domain verb** | an operation that fences on a kernel's document. Owned by the kernel. Example: `nonvisual.apply_batch`, `watch.set`, `mutation.apply_batch`. |
| **view verb** | an operation that fences on the UI document. Owned by the host. Example: `tree.op`, `workspace.switch`, `theme.set`. |
| **binding** | a view verb whose arguments hold a plain address `{mount, document_id, id}` into a mounted document ("show this record in this leaf"). It is a view verb; it is not named after the domain. The address is ordinary payload in the `ui` domain, not a cardo reference: cardo references are document-local (`cardo-core/src/schema.rs`, `doms.rs`) and no kernel validates or cascades across processes. The host owns a binding's liveness (§3.2). |
| **host verb** | an operation on the host process with no document: `plugins.reload`, `logs.tail`, screenshots, `eval`. Served beside the wire on the control socket, never as a document op. |
| **discovery** | the wire's description of a kernel: operations, node types, hierarchies, edit kinds, error vocabulary, and the document each operation fences on. |
| **live query** | a filtered read over one document that returns rows and a cursor, and a subscription that delivers diffs for the same filter. |
| **ring** | the bounded, in-memory event history a kernel serves on `events.subscribe {after}`; lag only when the cursor has fallen off it and the source is ring-only (§5, §10). It is a mount change stream, not a ledger. |
| **resource** | a node type a kernel declares attachable with a transport (`tmux-attach`, `canvas-stream`): what a host's resource leaf shows. Phase 3 (§5). |
| **hint** | an optional, advisory presentation field on a node-type declaration (`title_field`, `summary_fields`, `icon`, `sort`). Never a pane, layout or widget. |

## 2. Process model **RULED**

Kernels and hosts are socket-attached processes with independent lifecycles. A host never assumes a kernel is its child: foundry's kernel is a long-running resident watching a project, arris's is started per document, the UI document's kernel may be started by the host or found running. The host's mount table records, per mount, the socket path, the generation of the current attach and the `document_id`s served; it reattaches with the same recovery the wire already specifies (subscribe again, `resync`, discard events at or before the resync cursor; wire v1 §9).

Lifecycle supervision (lease, ready line, crash backoff, restart within a bridge bound) is the foundry host pattern (`foundry-on-cardo-v1.md` §6) and is reused, not respecified. A host that starts a kernel supervises it; a host that attaches to a resident does not.

A mount opens nothing. Its documents are whatever the kernel has open; `resync` is the mount's first snapshot and cursor, and `events.subscribe {after}` follows it. A kernel whose document is not open yet is a valid, empty mount.

## 3. Three kinds of verb, routed by the fence

The convolution in HRCMac today is one flat command namespace holding all three kinds, distinguished only by prefix (`session.new` is a domain verb, `session.openWindow` a binding, `session.parseScope` a pure function). The contract replaces naming with declaration:

1. **Every operation is addressed to a mount, and declares what it fences on.** A client addresses an op as `<mount>:<document_id>` for a document op or `<mount>` for a kernel op that takes no document (`registry.discover`, `registry.reload`, foundry's `watch.set`, which fences on nothing because watches live in foundry's SQLite store). The host routes by the address: `ui` is the mount name of `cardo-ui`, every other name is a row in the mount table. The fence is the kernel's check, never the host's router. Discovery carries `fences_on: <document_id | "none">` and `effect: read | write` per operation (foundry's tool table already carries `effect`) so that tool generation and renderers know which ops need a fence and which write. There is no routing by name prefix.
2. **A binding is a view verb with an address argument, and the host owns its liveness.** The UI document's leaf nodes hold `{mount, document_id, id}` as plain payload. Loggia keeps a live query open on each mounted document for the ids its leaves bind; a diff that removes a bound id, or a mount that goes unavailable, is rendered by the host ("record gone", "mount down") and recorded on the leaf. No kernel is asked to validate or cascade a reference it cannot see; that is explicitly unsupported (§10).
3. **Host verbs are not document ops.** They keep their own namespace on the control socket and are not graded by wire conformance.
4. **Host inventory is host state, on the bridge.** The plugin inventory, the mount table and the command catalog are published to plugins as `loggia.plugins`, `loggia.mounts` and `loggia.commands`, each a snapshot plus subscribe. They are what plugin-manager and palette read today under `hrc.state.plugins`; they are not kernel documents and are not addressed as mounts.

A plugin, an agent and the CLI are all clients of the same socket; none of them needs to know which process serves which document.

## 4. The hinge, held

A kernel declares schema and hints. A host decides rendering. This is HRCMac's data/render split extended to the kernel boundary: a kernel never names a pane, a layout, a widget or a theme. The generic renderers (list, detail, tree, inspector) draw from discovered types and hints; islands (HTML panes) and native-hot code cover what schema cannot draw. A kernel that wants a specific picture ships a plugin for the host; it does not push the picture through the wire.

Hints are optional, so the zero-hint path is defined: the generic renderers show a node's `id` as its title and a one-line JSON summary of its payload as its body, ordered by id. A kernel that declares `title_field` or `summary_fields` replaces that; one that declares nothing still renders.

## 5. Wire v2, phased

Each item is a new conformance class with a `break_proxy.py` mode that turns it red. A class that cannot go red is not a class.

**Phase 1, what a mount needs**

| class | behaviour |
|---|---|
| `discovery` (widened) | node types with field schemas, hierarchies, edit kinds, error codes, descriptions, hints; per operation `fences_on` and `effect`. Generated agent tools and generic renderers both read this list. |
| `query` | `document.query {document_id, type, where, fields, order, limit, after}` returns rows and a cursor. `query.subscribe` with the same filter delivers diffs tagged with the receipt that caused them. Shape lifted from HRCMac `tree.query` / `tree.subscribe`. |
| `replay` | `events.subscribe {after: cursor}` serves from the ring; a cursor on the ring resumes without a resync; a cursor off it answers `lag` and the client resyncs, unless the source declares itself durable (below). The ring bound (4096 events or 32 MB, RULED) is declared in discovery as `ring: {events, bytes}` so a client can size its own catch-up. Shape lifted from HRCMac `AcpEventBroker` (cursor, gap, incarnation). |

**Phase 2, what a generic editor needs**

| class | behaviour |
|---|---|
| `node_verbs` | `node.set`, `node.patch`, `node.link`, `node.unlink`, `node.remove` for any declared type whose declaration says `edits: generic`. They go through `Domain::validate` like any edit; a type declared `edits: domain-only` refuses them with `edit_refused`. |
| `refusal_detail` | `error.details` carries the structured violations `{path, rule, message, fix?}` that core already computes and the wire currently drops (`core_adapter.rs::refused`). |

**Phase 3, resources** — a node type may declare `attachable: {transport}`; the host's resource leaf asks the mount for an attach descriptor. Specified only after phases 1–2 are graded on two kernels, because it is the one item that pulls product transports toward the wire.

**Additive items after approval (r5).** Each is recorded in its own spec; this page only notes them so the shared boundary is complete:

- **Subscriptions in discovery** (`cardo-subscriptions-v1.md` §7, S4 and S6). Discovery gains one optional `subscriptions` key, one entry per registered cursored subscription `{consumer, class, source, filter, must_see, mode}` plus a summary `{class: "live", count}`; the ring entry gains `"class": "live"`; and the read-only built-in `subscriptions.status {consumer?}` reports each consumer's cursor, head, lag, state and last error. No existing shape changes.
- **`host_incarnation` minted per process** (T-11428, `explorations/restart-contract.md` K1–K4). Today every owner starts at the constant `1`, so a restarted kernel accepts an old process's cursor as on its ring and a mount silently misses the rebuild. The fix restores wire v2 §3.1 as ruled: the owner mints `host_incarnation` at start, `resync` and the `events.subscribe` reply carry it, and `events.subscribe` takes an optional `incarnation` beside `after` and refuses `lag` when it does not match. The argument is optional, so a client that sends none behaves as today; only a client presenting an old incarnation sees the new refusal. Recorded in `cardo-wire-v2.md` §3; loggia's mount sends the incarnation on resume (K5, a loggia task).
- **Durable replay past the ring** (S7, T-11420). Discovery declares per source `durability: ring | ledger` and its retention. A cursor off the ring on a `ledger` source replays from the product's ledger (`LedgerSource::read_after`) instead of refusing `lag`; a `ring` source keeps the refusal. The `replay` class is extended to grade both (F5). The mechanism is T-11420's, reviewed on the wire thread.

Out of wire v2: a durable journal of cardo's own (still deferred, semantics §12; the product's ledger is the journal, S0 §7), auth (§10), client SDK generation (its own task once discovery is rich enough to generate from), cross-kernel references other than from the UI document (§10).

## 6. The host: loggia **RULED**

The generic host is **loggia** (a loggia is an open gallery that overlooks). It is a fresh copy of HRCMac's generic Swift out of `hrc-ios` into its own repo, with every HRC-specific plugin and event source left behind until the HRC kernel exists (§7, order 4). HRCMac stays as it is in `hrc-ios` and keeps driving praesidium while loggia is built; the two share no code path and no migration.

What loggia takes is the Swift host, unchanged in kind: `PluginKit` (JSContext per plugin, watchdog, registry, dispatcher, receipts, logs, storage, watcher, safe mode; ~13.5k lines), the UI tree (`Content/`, ~4.8k), `IslandKit` (~4.7k), the native-hot tier and SDK (`NativeHot/`, `HotSurfaces/`, `NativePluginSDK/`, ~7.3k), `DesignSystem` and the tokens, `ControlKit` and the `hrcmac` CLI renamed `loggia` (~3.2k), and the guard and falsification discipline. The plugin layer it takes is small, measured on 2026-10-15 against the 24 shipped packages (~13.5k lines of JS): **log-viewer** (335) and **workspace-manager** (31) copy untouched; **plugin-manager** (468) and **palette** (820) copy with one rename, `hrc.state.plugins` → `loggia.plugins` (their snapshot-and-subscribe on the plugin inventory, `plugin-manager/mac/plugin.js:41-44`, `panes/manager/pane.js:357-369`, `palette/mac/panes/commands/pane.js:600,708`, is host inventory and stays, §3.4), palette also losing its session-scoped entries; **placement** (205) is the leaf-placement policy and branches on the `session` leaf kind, so it is rewritten for loggia's leaf kinds (`empty`, `island`, `resource`) rather than copied; **theme-presets** keeps its themes and drops its layout presets, which name HRC panes. About 1.9k lines in all. `workspace-provisioner` stays (its templates are all HRC and product workspaces), and so does `hello-loop` (a sample written against `hrc.state`; loggia gets a fresh sample against its own bridge).

What loggia leaves behind: `Host/` (the gateway supervisor, session store and attach router; ~10.8k lines, most of the HRC vocabulary), `Stores/`, `Screens/`, `Attach/`, the shared `GatewayClient` (~7.6k), `AcpEventBroker` and `ProjectEventBroker` as event sources (the ring's *shape* is lifted into wire v2 §5, the ACP transport is not), the `hrc.*` bridge namespaces (`hrc.state`, `hrc.acpEvents`, `hrc.projectEvents`, `hrc.rest`, `hrc.actions`), the `session` and `shell` leaf kinds, the typed HRC models in the native SDK, the project colour catalog, and every HRC/wrkq plugin (`session-*`, `agent-*`, `wrkq-*`, `wrkp-log`, `ui-concierge`, `acp-event-*`; ~11.5k lines). `Terminal/` and the vendored GhosttyKit xcframework stay behind too, pending Lance's call: the shell leaf is generic, but its attach routing is HRC and the xcframework is the repo's heaviest build dependency; it returns as the first resource leaf in phase 3. None of this is carried forward against the current, non-cardo HRC; it returns as the HRC mount plugin when HRC is a kernel.

**iOS constraints left behind (RULED, Lance 2026-10-15: carry forward no iOS constraint loggia does not want).** HRCMac is one target in an XcodeGen project whose first product is an iPhone app, and several of its rules exist only for that. Loggia drops them, measured against `hrc-ios/project.yml` and `HRCMac/Sources` on 2026-10-15:

- **The Debug-only native-hot gate.** 13 `#if DEBUG` sites in 8 files, the whole `NativeHot/` tier among them; Release serves the compiled fallback only. Loggia has one build configuration and native-hot is always on (§0). The signing layer already permits it: HRCMac builds with `ENABLE_HARDENED_RUNTIME: NO`, ad-hoc signing (`CODE_SIGN_IDENTITY: "-"`), no App Sandbox and no entitlements file; loggia keeps exactly that and never adopts hardened runtime, library validation or a sandbox, because each one blocks `dlopen` of a freshly built dylib.
- **The shared project.** `IPHONEOS_DEPLOYMENT_TARGET`, `PrivacyInfo.xcprivacy`, ATS rules in the iOS `Info.plist`, `CODE_SIGN_STYLE: Automatic` for the App Store targets, and `GatewayClient` compiled into the Mac target by file path. Loggia is its own project with one app target, the CLI and the test target; `xcodegen` stays because it works, the iOS settings do not.
- **Release machinery.** TestFlight tagging, ASC upload, the signing runbook and the device-validation gate are hrc-ios doctrine for a distributed app. Loggia is never distributed; it is built and signed on the machine that runs it.
- **Simulator doctrine.** UDID rules and "verify in the simulator" apply to the iPhone app. Loggia's verification surface is the running app plus `loggia` screenshots and `registry dump`.
- **"PluginKit depends only on Foundation + JavaScriptCore."** This rule stays, but for layering (tests with no window server, ~5 s), not for an iOS port. Loggia makes no claim to run anywhere but macOS, and the host grade (§0) is what a second host kind would pass, not a shared binary.

Three changes to what is taken:

1. **The UI document is a cardo document** served by a kernel (§2), not `WorkspaceModel` + `ContentStore`. `tree.op`, `ifRevision`, receipts and `tree.subscribe` become the wire's fence, receipt and `query.subscribe` on `document_id: ui`. Loggia keeps focus authority, geometry and the pane law in process; they are host state, not document state, exactly as `ui-tree.md` already splits them.
2. **Mounts are the only door to kernel data.** Kernel documents reach plugins only through live queries on `<mount>:<document_id>`; there is no fixed snapshot of any kernel's state for a plugin to depend on. Host inventory (`loggia.plugins`, `loggia.mounts`, `loggia.commands`, §3.4) is host state and stays a snapshot-plus-subscribe. The leaf kinds are `empty`, `island` and `resource` (phase 3).
3. **The bridge drops the HRC vocabulary, and every fence comes from a read.** Documents are addressed `<mount>:<document_id>`. `ctx.query(doc, filter)` answers `{rows, cursor, fence}`: `fence` is the whole-document fence the rows were read at, and each row carries its `revision`, so a per-row edit can present the node-scoped read `{kind: "node", id, revision}` (semantics §3.1). `ctx.subscribe(doc, filter, cb)` delivers diffs that carry the same. `ctx.op(doc, name, args, {fence})` takes a fence that came from a read, complete: a whole-document fence is the read's `{document_id, session, revision}`, a node-scoped fence is the read's `{document_id, session}` plus `reads` built from row revisions, as `cardo_core::NodeScopedFence` requires. The bridge never completes a fence from a later snapshot; an incomplete fence is passed through and refused by the kernel (`invalid_target`). There is no verb that hands out a "latest" fence, because a fence detached from the values it was read with is how a write silently overwrites a newer value. A stale read answers `stale_revision` or `stale_read`, which is the kernel doing its job. `ctx.mounts` as §3.4. A call against a mount that is down answers `{ok: false, error: {code: "mount_unavailable"}}` and is never queued. Contributions, commands, storage, logs and `eval` as today.
4. **Mounts persist in the UI document** as `mount` nodes (`socket`, served `document_id`s, last generation), declared by the `ui` domain, so a relaunch restores mounts and the tree together under one fence. **RULED** (Lance, 2026-10-15, after approval): proposed by the walkthrough, ruled in because it is the simpler design, one document, one fence, one restore path, and `mount add` becomes a tree op an agent sees in `registry dump` like everything else. The one cost, `cardo-ui` up before any other mount attaches, is already true because loggia supervises it (§2). The `ui` domain (T-10990) declares the `mount` node type; T-10994 carries it.

**RULED** that this contract lives in cardo while loggia is set up; loggia's build spec lives in the loggia repo and cites this page.

## 7. Consumers, in order **RULED**

| order | step | what it proves |
|---|---|---|
| 1 | `cardo-proof serve` (nonvisual domain) mounted in loggia | a generic inspector renders and edits a document with zero domain code; the UI document lives in `cardo-ui` |
| 1b | **foundry uplift**: `foundry-kernel` adopts wire v2 phase 1 (widened discovery with hints, `query`, `replay`); its own grade stays green | a product kernel meets the new classes without a host in the room; this is cardo-side work, done before any loggia work touches foundry |
| 2 | `foundry-kernel` mounted in loggia; the **file-loc dashboard** built as the first UI | a resident kernel mounted with its own lifecycle; the agent's steers and the host's panes are two subscribers to one event; the loop in §0 runs end to end as a loggia-only activity with no loggia rebuild |
| 3 | `arris serve` | a document with a resource (canvas) and a rich edit vocabulary; the arris profile stays its own (wire v1 §10) |
| 4 | HRC | HRC becomes a Rust binary that embeds `cardo-runtime` as a library, as foundry does (Q1, T-11381). It serves one rebuildable projection document, `hrc` (durability `none`), fed from HRC's own store (`state.sqlite`, whose `hrc_events` ledger stays the event record) through a cursored subscription. The document holds three node types, `hrc.seat` (natural key sessionRef), `hrc.runtime` (runtimeId) and `hrc.project` (projectId); a client addresses `<mount>:hrc` and selects a type with `document.query {type}`, as for any kernel (§1, §3.1). The document and its types are HRC's (`hrc-rust-migration.md` §3). The port and its stages are HRC's (`hrc-runtime/docs/proposals/hrc-rust-migration.md`); what cardo builds first is `explorations/pre-hrc-cardo-gaps.md` (campaign `cardo/pre-hrc`). The port itself is not in this contract's scope. | a product kernel whose documents are projections of a ledger the product owns, mounted with the product's own lifecycle; replay past the ring from a durable source (§10) |

The agent side is unchanged by this page: tools are generated from discovery (arris `catalog.rs`, foundry `tools.rs`), writes ride the effect wire (`cardo-agent-v1.md`), and foundry's watch/steer bridge is the agent's subscription in the same way a pane is the person's.

## 8. Gates

Five product claims. Each is a conformance class or an installed-surface guard with a falsification run. Latency is recorded, never gated.

1. A generic inspector island renders and edits the nonvisual reference domain with zero domain-specific code (phase 1 + 2 classes against `cardo-proof`).
2. A plugin mounts a second kernel with no change to host Swift.
3. Reconnect inside the ring resumes without a resync; past the ring a ring-only source resyncs; both are observable from the client (`replay` class, break mode: eat the ring). A durable source replays past the ring instead, graded by the same class's F5 extension (T-11420).
4. A stale fence on the UI document refuses and changes nothing (the existing `fence` class run against loggia's UI kernel).
5. The plugins copied from HRCMac (log-viewer, workspace-manager, plugin-manager and palette with the `loggia.plugins` rename, placement rewritten, theme-presets' themes) run in loggia with no `hrc` global on the bridge, and each one's contributions appear in `registry dump` (host guard; falsified by reintroducing one `hrc.state` read).

**Exit proof for the campaign (after 1b, §7):** with foundry mounted and loggia running, an agent given only the `loggia` CLI and the mount's discovery builds a file-loc dashboard (the `fitkit.finding` / `metric.window` rows for one project, live) as a plugin, iterates it at least once on the person's feedback, and screenshots the result, **with no loggia rebuild and no loggia source change**. The guard records: the discovery call, each hot-reload receipt, the `registry dump` showing the contribution, the two screenshots, and the elapsed time (recorded, not gated). Falsification: disable the watcher; the second reload must not land.

## 9. Lift sources

Builders lift these, they do not reinvent them: `AcpEventBroker` (ring, cursor, gap, incarnation; `HRCMac/Sources/PluginKit/AcpEvent*.swift`), `tree.query` / `tree.subscribe` (`HRCMac/Sources/Content/UITreeIndex.swift`), foundry's tool table with `effect` (`crates/foundry-domain/src/tools.rs`), arris's tools-from-discovery (`codex-prototype/crates/arris-agent-arris/src/catalog.rs`), foundry's host supervision (`foundry/host/src/{kernel,lease}.ts`), cardo's conformance harness (`conformance/wire_suite.py`, `break_proxy.py`).

## 10. Explicitly unsupported

- A kernel naming a pane, layout, widget or theme. Hints are advisory and closed (§1).
- Replay past the ring from a ring-only source: an off-ring cursor answers `lag` and the client resyncs. A source that declares itself durable (`durability: ledger`, §5, S7) replays past the ring from the product's ledger instead. A durable journal of cardo's own stays deferred.
- Authentication or authorization in the kernel or the wire. Trust is carried by the transport (ssh, HRC federation). The session is a fence, not a credential (wire v1 §3).
- Cross-document references enforced by any kernel: validation, on-delete cascade or refusal across processes. A binding is host-owned payload (§3.2); no kernel sees another kernel's documents. Bindings from anywhere other than the UI document into mounted documents.
- A document selector without a mount name. `document_id` is unique only within one kernel; across mounts it is not, by design (two project foundries), and the contract never relies on it being so.
- Generic verbs on a type declared `edits: domain-only`.
- A second host kind (TUI, iOS, web) in this contract. The host grade (§0) is defined so one can exist; none is specified.
- Feature flags.

## 11. Decisions

Recorded (Lance, 2026-10-15):

- Process model: socket-attached cardo hosts with independent lifecycles; no child-process assumption (§2).
- Consumer order: cardo-proof, foundry, arris, then HRC cardo-ized (§7).
- The spec lives in cardo; the generic host is **loggia**, a fresh copy of HRCMac's generic Swift in its own repo, with the HRC plugins and event sources left behind; HRCMac stays in `hrc-ios` as the working driver meanwhile (§6).
- "mount", not "port" (§1).

- The principle: an agent self-modifies the UI and iterates with the user; every surface hot, every door open, every change visible (§0). Native-hot is always on in loggia.
- `Terminal/` + GhosttyKit stay behind; first resource leaf in phase 3 (§6).
- Ring bound: 4096 events or 32 MB per kernel, declared in discovery.
- The UI document is served by `cardo-ui`, a `cardo-proof`-style Rust kernel with a `ui` domain crate inside cardo, started and supervised by loggia when none is running (foundry's host pattern); loggia attaches instead when one is already serving. At the end of phase 1 loggia owns two processes (`Loggia.app`, `cardo-ui`) and mounts kernels it does not own (§2).
- A foundry uplift step (1b) precedes mounting foundry (§7).
- Mounts persist in the UI document as `mount` nodes declared by the `ui` domain (§6.4). Ruled after daedalus approval; a clarification of an item he read as a non-blocker (§13), not a scope change.

Recorded (2026-10-19, for r5):

- Q1 (T-11381): library. HRC embeds `cardo-runtime`; it is consumer 4 in §7, in the same order.
- Port first, consolidate later (Lance, 2026-10-19): HRC's processes stay as they are, and in-process brokers are deferred. Nothing in this page depends on them.

Open, for Lance: none. The page is ready for daedalus.

## 12. Build split and review

| track | repo | review seat | tasks |
|---|---|---|---|
| wire v2 phase 1 (`discovery`, `query`, `replay`) + reference host `ui` domain | cardo | `daedalus@cardo:T-…` | one spec, one task per class, each with its break mode |
| wire v2 phase 2 (`node_verbs`, `refusal_detail`) | cardo | same thread | after phase 1 is graded on `cardo-proof` and foundry |
| loggia: fresh copy of the generic Swift, mount table, UI document on the wire, HRC left behind | `loggia` | `daedalus@loggia:T-…` | the copy and the bridge rename can start now; the mount table starts when phase 1 lands; gates 2, 4 and 5 live here |
| HRC port (Rust binary embedding cardo) | hrc-runtime | mable@hrc-runtime | not in scope; cardo's prerequisites are campaign `cardo/pre-hrc` (`explorations/pre-hrc-cardo-gaps.md`) |

Daedalus verifies the two build specs against this page; this page itself goes to him once, with the open decisions ruled.

## 13. Review dispositions

**r3.1 → r4 (EN-30358, REJECT with four flaws).**

- **F1, cross-document binding claimed to ride cardo references.** Accepted as a factual error in r3.1: cardo references are document-local. Fixed by simplification, not machinery: a binding is plain `{mount, document_id, id}` payload in the `ui` domain (§1), and the host owns liveness through the live queries it already holds on each mounted document (§3.2). Kernel-enforced cross-process references are explicitly unsupported (§10); no kernel will be asked to see another kernel's documents.
- **F2, plugin-manager and palette need the plugin inventory the page removed.** Accepted: the inventory is host state, not HRC. r3.1's "no fixed state snapshot" was too broad; it now says no fixed snapshot of *kernel* state. Host inventory is `loggia.plugins`, `loggia.mounts`, `loggia.commands` on the bridge (§3.4), and the two plugins copy with that rename (§6, gate 5).
- **F3, unfenced kernel operations have no routing destination.** Resolved at r3.2 (f45d0f2, before this ruling was read) and tightened here: ops are addressed to a mount, `<mount>:<document_id>` or `<mount>` alone; the address routes, the fence is the kernel's check (§3.1). `watch.set` stays an unfenced domain verb owned by foundry; nothing about its producer contract changes. The ownership framing is not accepted: the kernel owns the verb, the address names the destination, and there is no third party.
- **F4, `document_id` is not unique across mounts.** Resolved at r3.2 by `<mount>:<document_id>` addressing and made explicit here: mount names are host-local and unique, a duplicate `mount add` refuses `mount_exists`, bindings store the mount name, and a bare `document_id` is never a selector (§1, §10). No ecosystem-wide uniqueness constraint and no generation-tagged identity: two project foundries serving `observations` is the normal case and the address already distinguishes them.

**r3.2 → r4.1 (EN-30359, REJECT; F1–F4 as above, plus).**

- **F5, the example pairs stale read values with a fresh fence.** Accepted as a defect in the bridge *shape*, not as a race loggia will meet in the exit proof: it needs two writers on one record inside the window between a diff reaching the mount and the island applying it, and the exit proof has one person and one agent. No gate is added for it. The shape is fixed because it made the wrong thing easy: `ctx.fence(doc)` is removed; every read returns the fence it was taken at and every row its revision; the example edits with the row's node-scoped read, so a concurrent change to that row refuses `stale_read` and a change to another row does not (§6.3, walkthrough §5).
- **Fixture correction.** Accepted: `cardo-proof serve` opens no document and restores nothing on restart. The walkthrough now has the agent open and seed `d-1` over the mount (`document.open` with per-commit durability to a file, then `apply_batch`), and re-open it after a restart; the new session makes every pre-restart fence stale, which is the designed behaviour, and bindings by id survive because the file did. This is consistent with §2: the *mount* opens nothing; a client may.
- The persisted mount nodes, zero-hint fallback, CLI mount selection, `mount_unavailable` and the ring-bound declaration were read as non-blockers and stay as written.

**r4.1 → r4.2 (EN-30361, REJECT on F5 only; F1–F4 resolved).**

- **F5, second cycle: the per-row example dropped the read's session.** Accepted as a bug in the example, not a new scenario: the node-scoped fence it showed had `kind` and `reads` only, and cardo's `NodeScopedFence` is `{document_id, session, reads}`; the wire would have refused it `invalid_target`. The contract's rule ("every fence comes from a read") was right and the example did not follow it. Fixed: the example passes `rows.fence.document_id` and `rows.fence.session` with the row's read, and §6.3 states that the bridge passes fences through complete and never fills a field from a later snapshot. With the session carried, the restart case is what the page always claimed: a pre-restart fence is refused `stale_session`. Escalated to Lance by daedalus under the two-cycle rule; Lance's instruction was to fix it as an example error, which this is.
- **Nonbinding corrections.** Both taken: restore after a restart is `document.open` *with* `source` (without it the adapter creates an empty document and only sets the per-commit destination); the leftover `--fence latest` is gone and the mount result before the client open shows no documents.

**r4.2 → r5 (amendment, T-11406; P4 of `explorations/pre-hrc-cardo-gaps.md`).** Not a response to a rejection: the contract was approved at r4.2, and two of its statements no longer match the shape HRC is being ported to.

- **§7 step 4.** r4.2 described HRC as "a rebuildable document fed from ACP", written before Q1 was ruled. Q1 (T-11381) ruled library: HRC is a Rust binary that embeds cardo and serves one projection document, `hrc`, with node types `hrc.seat`, `hrc.runtime` and `hrc.project`, fed from its own store. The consumer order (RULED) does not change; step 4 is still fourth and the port is still out of scope. §12's HRC row and §11's recorded decisions follow.
- **§10, replay past the ring.** r4.2 made it unsupported outright, because a durable journal was deferred. S0 (`explorations/g1-durable-consumer-subscriptions.md` §7–§8, the Q2 answer) keeps cardo's journal deferred but makes the product's ledger the durable record. So replay past the ring stays unsupported for ring-only sources and becomes supported for a source that declares itself durable (S7, T-11420). §1's `ring`, §5's `replay` row and gate 3 are changed to match; the gate adds no new claim, it names T-11420's extension of the same class.
- **§5, three additive wire items.** Subscriptions in discovery and `subscriptions.status` (spec 1 §7), `host_incarnation` minted per process (T-11428), and durable replay (T-11420). Each is specified and reviewed in its own document; the contract notes them so the boundary it fixes is complete. The only new refusal is K3's `lag` on an incarnation mismatch, and a client meets it only by presenting an incarnation, which no existing client does; it restores wire v2 §3.1 as ruled rather than changing it.

**r5 → r5.1 (EN-32405, REJECT on F1).**

- **F1, document identity conflated with node type.** Accepted as a factual error: r5 called `hrc.seat`, `hrc.runtime` and `hrc.project` documents, but HRC's migration (`hrc-rust-migration.md` r2.2 §3) specifies one rebuildable document, `hrc`, holding those three node types under their natural keys. A client following r5 would have addressed `<mount>:hrc.seat`. Fixed: §7 step 4 names the one document and its three types, and says a client addresses `<mount>:hrc` and selects a type with `document.query {type}`, which is the §1–§3 addressing unchanged. The same wording in `explorations/pre-hrc-cardo-gaps.md` §0, which r5 copied, is corrected with it.

## Amendment 2026-11-02 — HRC projection conformance subject

P-00919 step 6 / T-12361, confirmed by Rector EN-41867; kernel record r1.9.
The `hrc` document retires. The focused `praesidium` live suite uses only
reads and a deliberately malformed fenced `node.set` probe that must refuse
`projection_read_only` (and cannot edit even a writable document). It starts
no host, changes no bindings or providers, and never restarts the live kernel.
It observes a fresh settled local ingest run, settled bootstrap status,
`seat`/`runtime`/`generation` queries, and a naturally occurring seat diff.
Observing `bootstrapping: false` does not prove the startup transition.

The former scratch HRC subject is removed, rather than graded green by these
weaker observations. Historical contract clauses remain unchanged:

| Scratch HRC claim losing its subject | Contract clause | Remaining subject in `wire_suite.py` |
| --- | --- | --- |
| Provider enable/disable/reload, registry generation and stale provider handles | wire v1 discovery/generation; wire v2 §1 | `cardo` and `cardo-ui` discovery/generation |
| Controlled seat/runtime creation and context readings, numeric ordering and paging after a deliberate commit, subscription insert/update/filter-exit and reset on document close | wire v2 §2.3 | `cardo` query; `cardo-ui` query |
| Ring resume, forced overflow/off-ring lag and resync following controlled commits | wire v2 §3 | `cardo` replay |
| Owned process restart, new incarnation/session and cursor disposition | wire v2 §3.5 | `cardo` restart; `aspd` restart |
| Allocating a tmux resource, normal mode, deliberate respawn/fence-field change, ended-window refusal and reserved transport activation refusal | wire v2 phase 3 §1 and §3 | `cardo` resources |
| Controlled commit/delivery performance counters | wire v2 §14 | `cardo` perf; `aspd` perf |
| Generation-fence comparison on resource attach | No generation-fence comparison exists in HRC or the kernel | The live case checks declaration/descriptor fence fields and existing fence refusals; generic `cardo` resources retains deliberate respawn coverage |

G1 released on 2026-11-02 (Rector EN-41941, installed kernel 94e7d6f).
`attach_descriptor_modes_and_fence_refusals` checks the three declared fence
fields, the descriptor bindingFence, successful unfenced hrcpty descriptors
in read-only/normal/take-control modes, and HRC-identical rejection of
supplied fences. No generation-fence comparison exists in HRC or the kernel.
This descriptor read does not open an attachment or execute its argv. Remote
seats remain unsupported for local attach; tmux is stub-proven in T-12357
only. Deliberate respawn and ended-window behavior remain generic coverage.
Client-write fence/revision/atomicity/persistence, generic node edits and
structured edit refusals were already N/A for HRC's ingest-only declarations.
Durable-source/cause/ledger-ingest, forced rebuild/bootstrap and keyed batch
classes use their existing `cardo-proof` fixtures; they gain no live HRC
coverage here. Their generic `cardo` subjects remain. The old no-remove
exception still applies: no live seat is deleted to manufacture a test.

A5's question is closed: the original §3/§9 measurement record in
`explorations/pre-hrc-cardo-gaps.md` (historically line 210) cites T-11426,
9cc10d1. `bench/hrc_a5.py` is a dated retirement notice; the original driver
and measured shapes remain available in git history and the task artifacts.
