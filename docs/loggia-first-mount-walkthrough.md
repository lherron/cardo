# Loggia first mount: what an agent does, step by step

> Amendment 2026-11-02 (P-00919, T-12361; kernel record r1.9): HRC’s projection moved to the praesidium kernel, document `praesidium`, with `seat`, `runtime` and `generation` types at `~/praesidium/var/run/praesidium/kernel.sock`. Earlier HRC document and process descriptions below are historical. A5 is closed (T-11426, 9cc10d1); `bench/hrc_a5.py` is retired. Live conformance: `python3 conformance/wire_suite.py --target praesidium --workdir DIR`.

Status: worked example for `cardo-ecosystem-contract-v1.md`, 2026-10-15. A simulation of consumer 1 (§7): loggia running, `cardo-proof serve` as the mounted kernel, an agent at the `loggia` CLI, a person at the window. Every step names what it needs from the contract; the gaps it found are listed at the end and were folded into the contract the same day.

The nonvisual reference domain (`crates/nonvisual-domain`) has four record families, `metric`, `ledger`, `signal`, `memo`, each a root node type with payload `{value: json}` and no hints, and the edit kinds `nonvisual.put {id, family, value}`, `nonvisual.remove {id}` and `nonvisual.create`. Its operations are `nonvisual.apply_batch`, `nonvisual.inspect` and `nonvisual.summarize`.

## 0. Preconditions

```
cardo-proof serve --socket ~/praesidium/var/run/nv/kernel.sock      # the kernel; it opens no document of its own
open -a Loggia                                                       # starts and supervises cardo-ui on ui.sock
loggia methods                                                       # the CLI teaches itself
```

`cardo-proof serve` enables the nonvisual provider and starts with an empty document map (`serve.rs`, `main.rs`); it seeds nothing and restores nothing by itself. So the fixture is opened and seeded by the agent over the mount, after step 1:

```
loggia op nv document.open - <<'JSON'
  {"document_id": "d-1", "durability": {"mode": "per_commit", "path": "~/praesidium/var/nv/d-1.doms.json"}}
JSON
loggia op nv:d-1 nonvisual.apply_batch --fence read - <<'JSON'
  {"edits": [{"kind": "nonvisual.put", "id": "m-1", "family": "metric", "value": {"name": "file-loc", "n": 412}},
             {"kind": "nonvisual.put", "id": "m-2", "family": "metric", "value": {"name": "file-loc", "n": 88}}]}
JSON
```

(`--fence read` means the CLI reads the document first and presents the fence it read; there is no "latest fence" shortcut on the CLI either.)

Person: "Mount that and show me what's in it."

## 1. Mount

```
loggia mount add nv --socket ~/praesidium/var/run/nv/kernel.sock
→ {mount: "nv", generation: 1, documents: [], cursor: 0}
```

What happens: loggia connects, runs `resync` (wire v1 §9) for the first snapshot and cursor, then `events.subscribe {after: 0}`. The mount's documents are whatever the kernel has open, which for the reference host is none until the client opens one (§0); loggia opens nothing itself. After the §0 open and seed, `loggia mount ls` shows `documents: [{document_id: "d-1", revision: 2, session: "s-…"}]`. The mount is recorded as a `mount` node in the UI document so a relaunch restores it with the tree.

Needs: `resync` (exists), `events.subscribe` with `after` (`replay`, phase 1), a `mount` node type in the `ui` domain.

## 2. Discover

```
loggia discover nv
→ operations: [{name: "nonvisual.apply_batch", fences_on: "d-1", effect: "write", input: {…}}, {name: "nonvisual.inspect", fences_on: "d-1", effect: "read"}, …]
  node_types:  [{name: "metric", payload: {value: json}, root: true, hints: {}}, {name: "ledger", …}, {name: "signal", …}, {name: "memo", …}]
  edit_kinds:  [{name: "nonvisual.put", schema: {id, family, value}, required: [id, family]}, {name: "nonvisual.remove", …}, …]
  errors:      [{code: "stale_revision"}, {code: "nonvisual.provider_failed", message: "a native provider call failed"}, …]
  ring:        {events: 4096, bytes: 33554432}
```

Today's discovery returns only `{name, provider, input, output}` per operation (`core_adapter.rs:271`). The agent could call `apply_batch` but could not learn that `metric` exists or what a `put` looks like without reading Rust. This step is the whole reason for the widened `discovery` class.

Needs: `discovery` (phase 1).

## 3. Look before drawing

```
loggia query nv d-1 --type metric --limit 20
→ {rows: [{id: "m-1", type: "metric", revision: 9, payload: {value: {name: "file-loc", n: 412}}}, …], cursor: 41}
```

No hints are declared, so the generic renderer's fallback applies: `id` as the title, a one-line JSON summary of `payload` as the body. The agent sees that `value` is an object with `name` and `n`, which is what it will sort on.

Needs: `query` (phase 1); a sane zero-hint rendering rule (§4).

## 4. The first pane, hot

The agent writes three files and nothing else:

```
~/.loggia/plugins/nv-metrics/mac/plugin.json
  {"id": "nv-metrics", "name": "NV metrics", "panes": {"board": {"title": "Metrics", "placement": "main"}}}

~/.loggia/plugins/nv-metrics/mac/plugin.js
  loggia.register({ id: "nv-metrics", register(ctx) {
    ctx.contribute.pane({ id: "board", title: "Metrics", placement: "main" })
  }})

~/.loggia/plugins/nv-metrics/mac/panes/board/pane.js
  const doc = "nv:d-1"
  const rows = await ctx.query(doc, { type: "metric" })
  render(rows.rows)
  ctx.subscribe(doc, { type: "metric" }, diff => patch(diff))
```

FSEvents reloads the plugin (~200 ms, the HRCMac number). Then the agent places it and looks:

```
loggia registry dump | grep nv-metrics:board          # the contribution landed
loggia tree op --batch - <<'JSON'
  {"op": "apply", "target": "hrc-dev/main", "children": [{"leaf": {"kind": "island", "binding": {"pane": "nv-metrics:board"}}}], "ifRevision": 7}
JSON
→ {receipt: {revision: 8}}                            # a view verb, fenced on ui, served by cardo-ui
loggia pane screenshot nv-metrics:board /tmp/v1.png
```

Person looks at the window and at `/tmp/v1.png`.

Needs: `ctx.query` / `ctx.subscribe` on the bridge with `<mount>:<document_id>` addressing; `tree op` routed to `ui.sock`; file-drop reload; `pane screenshot`.

## 5. Iterate on the person's word

Person: "Sort by `n`, biggest first, and let me change a number in place."

The agent edits `pane.js`: sorts on `payload.value.n`, adds an input per row whose change handler writes back:

```
// `rows` is the query result this table was rendered from; `rows.fence` is the
// whole-document fence it was read at ({document_id, session, revision}), and
// each `row` carries the revision it was read at.
const r = await ctx.op(doc, "nonvisual.apply_batch", {
  edits: [{ kind: "nonvisual.put", id: row.id, family: "metric", value: { ...row.payload.value, n } }]
}, { fence: { kind: "node_scoped", document_id: rows.fence.document_id, session: rows.fence.session,
              reads: [{ kind: "node", id: row.id, revision: row.revision }] } })
if (!r.ok) showRefusal(r.error)   // stale_read: this row changed under you; stale_session: the document was reloaded; re-render and retry
```

The fence is the read's own session plus the row's own revision, exactly the `NodeScopedFence` cardo requires (`cardo-core/src/lib.rs`): a concurrent change to *this* row refuses `stale_read`, a reload of the document refuses `stale_session`, and a change to another row does not interfere. The value, the session and the revision all come from the same read; the bridge never fills any of them in from a later snapshot, so there is no way to pair a stale value with a fresh fence.

Save → reload → `loggia pane screenshot nv-metrics:board /tmp/v2.png`. Person: "good."

Needs: rows that carry their revision and `ctx.op(doc, name, args, {fence})` on the bridge; the kernel's existing node-scoped fence (semantics §3.1); in phase 2, `refusal_detail` so a bad `value` shows its field instead of a sentence.

## 6. Prove it is live, from outside the window

```
loggia op nv:d-1 nonvisual.apply_batch --fence read - <<'JSON'
  {"edits": [{"kind": "nonvisual.put", "id": "m-1", "family": "metric", "value": {"name": "file-loc", "n": 9001}}]}
JSON
→ {ok: true, receipt: {revision: 13}}
loggia pane screenshot nv-metrics:board /tmp/v3.png     # m-1 is now at the top
```

The pane moved because `query.subscribe` delivered the diff; nothing polled. Kill and restart `cardo-proof serve`: the mount reattaches and resyncs to an empty kernel (the reference host restores nothing by itself), the pane shows "document not open", and the agent re-opens `d-1` *from its saved file*, which is a different request from step 0's create: `document.open {document_id: "d-1", source: "~/praesidium/var/nv/d-1.doms.json", durability: {mode: "per_commit", path: …}}`. Without `source`, `document.open` creates an empty document and only sets the per-commit destination (`core_adapter.rs`); with it, the saved nodes and revision are restored under a new session. Every fence read before the restart carries the old session and is refused `stale_session` by the kernel, by design, and the pane re-renders from the resync. A write attempted while the kernel was down was refused by the bridge with `mount_unavailable`, not queued and not lost silently.

Needs: `query.subscribe` (phase 1); `replay` for the in-ring case; a `mount_unavailable` refusal on the bridge.

## 7. Relaunch

Quit Loggia, open it again. `cardo-ui` restores the UI document from its per-commit file: the tab, the island leaf bound to `nv-metrics:board`, and the `nv` mount node. Loggia reattaches the mount, the pane reloads, `/tmp/v4.png` matches `/tmp/v3.png` within antialiasing.

Elapsed for steps 1–6 is recorded in the guard's report, not gated.

## What the walkthrough found

Everything in steps 1–7 was either already in the contract (`discovery`, `query`, `replay`, routing by fence, screenshots, hot reload) or missing in a way a builder would have had to invent. The misses, now in the contract:

1. **A mount opens nothing.** Its documents are what the kernel has open; `resync` is the first snapshot (§2).
2. **Mounts persist as `mount` nodes in the UI document**, so tree and mounts restore together and are fenced together (§6). Proposed by the walkthrough, not yet RULED.
3. **Bridge verbs**: `ctx.query` and `ctx.subscribe` whose rows carry the fence they were read at, `ctx.op` taking a fence from a read, `<mount>:<document_id>` addressing (also what resolves daedalus F3 and F4), and a `mount_unavailable` refusal (§6). There is no "latest fence" verb: daedalus F5 showed that pairing a value from one read with a fence from another is a lost update, so the shape forbids it.
7. **The reference host is an empty kernel.** `cardo-proof serve` opens and restores nothing; the walkthrough's agent opens and seeds the document over the mount, and re-opens it after a restart (daedalus's fixture correction).
4. **CLI verbs**: `mount add/ls/rm`, `discover`, `query`, `op` beside the HRCMac set (§0).
5. **Zero-hint rendering** is defined: id as title, one-line JSON summary of payload (§4).
6. **Discovery declares the ring bound** so a client can size its own catch-up (§5).
