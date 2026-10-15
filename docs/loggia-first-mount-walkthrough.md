# Loggia first mount: what an agent does, step by step

Status: worked example for `cardo-ecosystem-contract-v1.md`, 2026-10-15. A simulation of consumer 1 (§7): loggia running, `cardo-proof serve` as the mounted kernel, an agent at the `loggia` CLI, a person at the window. Every step names what it needs from the contract; the gaps it found are listed at the end and were folded into the contract the same day.

The nonvisual reference domain (`crates/nonvisual-domain`) has four record families, `metric`, `ledger`, `signal`, `memo`, each a root node type with payload `{value: json}` and no hints, and the edit kinds `nonvisual.put {id, family, value}`, `nonvisual.remove {id}` and `nonvisual.create`. Its operations are `nonvisual.apply_batch`, `nonvisual.inspect` and `nonvisual.summarize`.

## 0. Preconditions

```
cardo-proof serve --socket ~/praesidium/var/run/nv/kernel.sock      # the kernel; it opens document d-1
open -a Loggia                                                       # starts and supervises cardo-ui on ui.sock
loggia methods                                                       # the CLI teaches itself
```

Person: "Mount that and show me what's in it."

## 1. Mount

```
loggia mount add nv --socket ~/praesidium/var/run/nv/kernel.sock
→ {mount: "nv", generation: 1, documents: [{document_id: "d-1", revision: 12, session: "s-…"}], cursor: 41}
```

What happens: loggia connects, runs `resync` (wire v1 §9) for the first snapshot and cursor, then `events.subscribe {after: 41}`. The mount's documents are whatever the kernel has open; loggia opens nothing. The mount is recorded as a `mount` node in the UI document so a relaunch restores it with the tree.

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
const fence = await ctx.fence(doc)                      // {document_id, session, revision} from the mount's latest snapshot
const r = await ctx.op(doc, "nonvisual.apply_batch", {
  edits: [{ kind: "nonvisual.put", id: row.id, family: "metric", value: { ...row.payload.value, n } }]
}, { fence })
if (!r.ok) showRefusal(r.error)                          // e.g. stale_revision: someone else moved the document
```

Save → reload → `loggia pane screenshot nv-metrics:board /tmp/v2.png`. Person: "good."

Needs: `ctx.fence(doc)` and `ctx.op(doc, name, args, {fence})` on the bridge; the kernel's existing fence refusal; in phase 2, `refusal_detail` so a bad `value` shows its field instead of a sentence.

## 6. Prove it is live, from outside the window

```
loggia op nv nonvisual.apply_batch --fence latest - <<'JSON'
  {"edits": [{"kind": "nonvisual.put", "id": "m-1", "family": "metric", "value": {"name": "file-loc", "n": 9001}}]}
JSON
→ {ok: true, receipt: {revision: 13}}
loggia pane screenshot nv-metrics:board /tmp/v3.png     # m-1 is now at the top
```

The pane moved because `query.subscribe` delivered the diff; nothing polled. Kill and restart `cardo-proof serve`: the mount reattaches, resyncs, and the pane re-renders from the snapshot; a write made while it was down was refused by the bridge with `mount_unavailable`, not lost silently.

Needs: `query.subscribe` (phase 1); `replay` for the in-ring case; a `mount_unavailable` refusal on the bridge.

## 7. Relaunch

Quit Loggia, open it again. `cardo-ui` restores the UI document from its per-commit file: the tab, the island leaf bound to `nv-metrics:board`, and the `nv` mount node. Loggia reattaches the mount, the pane reloads, `/tmp/v4.png` matches `/tmp/v3.png` within antialiasing.

Elapsed for steps 1–6 is recorded in the guard's report, not gated.

## What the walkthrough found

Everything in steps 1–7 was either already in the contract (`discovery`, `query`, `replay`, routing by fence, screenshots, hot reload) or missing in a way a builder would have had to invent. The misses, now in the contract:

1. **A mount opens nothing.** Its documents are what the kernel has open; `resync` is the first snapshot (§2).
2. **Mounts persist as `mount` nodes in the UI document**, so tree and mounts restore together and are fenced together (§6). Proposed by the walkthrough, not yet RULED.
3. **Bridge verbs**: `ctx.query`, `ctx.subscribe`, `ctx.fence`, `ctx.op` with `<mount>:<document_id>` addressing (also what resolves daedalus F3 and F4), and a `mount_unavailable` refusal (§6).
4. **CLI verbs**: `mount add/ls/rm`, `discover`, `query`, `op` beside the HRCMac set (§0).
5. **Zero-hint rendering** is defined: id as title, one-line JSON summary of payload (§4).
6. **Discovery declares the ring bound** so a client can size its own catch-up (§5).
