# cardo wire v2, phase 1: discovery, query, replay, and the `ui` domain

Status: r1, 2026-10-15. Author mable. Build spec for campaign P-00826 tasks T-10987 (`discovery`), T-10988 (`query`), T-10989 (`replay`) and T-10990 (`cardo-ui`). It cites `cardo-ecosystem-contract-v1.md` (r4.2, approved; "the contract") and `cardo-wire-v1.md` ("v1") and restates neither. Where this page fixes a detail the contract left open, it says **RULED** (mable, under Lance's 2026-10-15 grant to rule spec detail inside the approved contract without a daedalus cycle). Review seat: none; the contract was the reviewed design.

Everything here is additive to v1. A v1 client keeps working against a v2 kernel, with one exception named in §1.1 (the shape of `registry.discover`'s result), and the suite's profile says which shape a target speaks.

## 0. Phase 1 in one table

| class | new wire behaviour | break mode (`break_proxy.py --mode`) | task |
|---|---|---|---|
| `discovery` | `registry.discover` returns one object: operations with `fences_on` and `effect`, node types with payload schemas and hints, hierarchies, edit kinds, errors, `ring` | `discovery`: removes the write op **and** empties `node_types` | T-10987 |
| `query` | `document.query` (rows + whole-document fence + cursor), `query.subscribe` (snapshot, then diffs tagged with the causing receipt) | `query`: drops every `diff` line on a `query.subscribe` connection | T-10988 |
| `replay` | `events.subscribe {after}` replays from a bounded ring; off the ring refuses `lag` | `replay`: answers every `events.subscribe` that carries `after` with `lag` (eats the ring) | T-10989 |
| all of the above | `cardo-ui serve` passes the full suite with the `ui` domain | — | T-10990 |

Each class is a function of the same name in `conformance/wire_suite.py` and runs against every cardo target (`cardo-proof`, `cardo-ui`, later `foundry-kernel`). **RULED:** arris's profile keeps the v1 `discovery` shape and skips the three phase 1 classes until consumer 3 (contract §7); the profile carries `WIRE = 1 | 2` and the suite grades the v2 classes only where `WIRE == 2`. A target may never speak v2 for one class and v1 for another.

**Kernels without client writes (RULED 2026-10-15, T-10998).** A kernel whose discovery declares no operation with `effect: write` and `fences_on: document` other than ingest-kind ops (foundry-kernel: observations are written only by ingest) cannot make the claims `fence`, `revision`, `atomicity` and `persistence` grade, so the suite reports them `N/A <target> <class>: no client write op declared`, counted apart from green and red. The suite derives this from `registry.discover`, never from a profile constant, so a kernel that later declares a fenced write op is graded on it automatically. No kernel grows a write surface for the grader's sake.

`just conformance` grows a red leg for the wire suite, modelled on the agent effect suite's `--prove-red` (`agent_effect_suite.py:643-699`): for each of the three new classes it starts `break_proxy.py --mode <class>` in front of the served host, runs `wire_suite.py --class <class>` through the proxy, requires red, and writes `var/wire-red/<class>.red.log` (`{class, break_mode, went_red, at, failure}`). That is the artifact each task's done-when names. The existing hand-run modes stay runnable by hand.

## 1. `discovery` (widened) — T-10987

### 1.1 Result shape

`registry.discover` still takes `{}` and no fence (`invalid_input` otherwise). Its result becomes one object:

```json
{
  "wire": 2,
  "generation": 7,
  "providers": [{"name": "cardo", "version": "1"}, {"name": "nonvisual", "version": "0.1.0"}],
  "ring": {"events": 4096, "bytes": 33554432},
  "operations": [
    {"name": "nonvisual.apply_batch", "provider": "nonvisual", "kind": "command",
     "fences_on": "document", "effect": "write",
     "description": "apply a batch of nonvisual edits",
     "input": {"kind": "object", "fields": {"edits": {"kind": "array", "items": {"kind": "json"}}}, "required": ["edits"]},
     "output": {"kind": "object", "fields": {}}},
    {"name": "document.query", "provider": "cardo", "kind": "command", "fences_on": "none", "effect": "read",
     "description": "filtered read over one document", "input": {"...": "§2.1"}, "output": {"...": "§2.1"}}
  ],
  "node_types": [
    {"name": "metric", "provider": "nonvisual", "schema_version": 1, "family": null,
     "description": "one measured value",
     "payload": {"kind": "object", "fields": {"value": {"kind": "json"}}},
     "parents": {}, "root": true, "natural_key": [], "observation": false,
     "capabilities": [], "ports": {},
     "edits": "domain_only",
     "hints": {}}
  ],
  "node_families": [{"name": "…", "provider": "…", "domain_attributes": {"…": "schema"}}],
  "hierarchies": [{"name": "tree", "provider": "ui", "ordered": true, "sort_key": "authored", "on_delete": "cascade"}],
  "edit_kinds": [{"name": "nonvisual.put", "provider": "nonvisual", "description": "…", "schema": {"kind": "object", "…": "…"}}],
  "errors": [{"code": "stale_revision", "provider": "cardo", "description": "the fence's revision is not the document's"}]
}
```

Rules:

- Every array is sorted by `name` (`code` for errors), and every entry carries its `provider`. The base provider `cardo` (`registry.rs`, `Registry::with_base`) is listed like any other, so `cardo.ingest_cursor` appears in `node_types`.
- `operations` lists **every** operation the kernel answers, built-ins included: `document.open`, `document.close`, `document.save`, `document.inspect`, `document.query`, `document.undo`, `document.redo`, `ids.provision`, `registry.discover`, `registry.enable`, `registry.disable`, `registry.reload`, `resync`, `events.subscribe`, `query.subscribe`, `session.shutdown`, under provider `cardo`. Their `input` schemas are the serde structs the adapter already enforces (`OpenArgs` etc., `deny_unknown_fields`), written as closed `object` schemas; `durability` and `history` on `document.open` may be `{"kind": "json"}` with the shape in `description`. `kind` is `command` or `ingest` (today's `OperationKind`, now always present).
- `fences_on` is `"document"` or `"none"`. **RULED:** the contract's `fences_on: <document_id | "none">` is read as a kind, not an id: a kernel's declarations do not know which documents will be open, and `<mount>:<document_id>` already names the document. `"document"` means the operation is addressed `<mount>:<document_id>`: a write presents a fence on that document, a read names it in its arguments. `"none"` means it is addressed `<mount>` alone and refuses a fence with `invalid_target`. Declared operations are `document` unless their declaration says otherwise (a new optional field `fences: "document" | "none"`, default `document`; foundry's `watch.set` will declare `none`). Built-ins:

  | built-in | fences_on | effect |
  |---|---|---|
  | `document.open`, `document.close`, `document.save` | `document` (they name the document in args; a fence is refused `invalid_target`, v1) | `write` |
  | `document.inspect`, `document.query` | `document` (named in args, no fence) | `read` |
  | `document.undo`, `document.redo`, `ids.provision` | `document` (fence required) | `write` |
  | `registry.*`, `resync`, `events.subscribe`, `query.subscribe`, `session.shutdown` | `none` | `read` (`registry.enable/disable/reload`: `write`) |

- `effect` is `read` or `write`. For declared operations it comes from a new declaration field `effect` (`OperationDeclaration`, optional, **default `write`**: a tool generator that does not know is told the conservative thing). nonvisual declares `inspect` and `summarize` as `read`. `nvext.stamp` and ingest-kind ops are `write`.
- `description` is a new optional string on `OperationDeclaration`, `NodeTypeDeclaration` and `EditKindDeclaration`; `ErrorDeclaration.description` already exists. Absent descriptions are serialised as `""`, never omitted, so a generator never branches on presence.
- `hints` is a new closed object on `NodeTypeDeclaration` (`deny_unknown_fields`): `{title_field?: string, summary_fields?: [string], icon?: string, sort?: {field: string, dir: "asc" | "desc"}}`. Field names are dotted paths into `payload` (or `domain.<field>` for a family attribute). `registry.enable`/`reload` refuse a hint naming a field the payload schema does not declare (`activation_refused`, rule `hint_field`). Hints are advisory (contract §1, §4); nothing in the kernel reads them.
- `edits` is a new enum on `NodeTypeDeclaration`, `generic | domain_only`, default `domain_only`. Phase 1 only declares and reports it; phase 2's `node_verbs` acts on it. It is in the shape now so phase 2 does not change discovery.
- `ring` is the kernel's event ring bound (§3), `{events, bytes}`, both positive integers. A kernel without a ring (none exists after T-10989) would report `{"events": 0, "bytes": 0}`; the class refuses that.
- `wire: 2` is the shape marker. `generation` is the registry generation, the same number `registry.*` answers.

The `Schema` content model is v1's (`schema.rs`), unchanged; it is what appears under `payload`, `input`, `output`, `schema`, `domain_attributes`.

### 1.2 Class assertions

The `discovery` function keeps v1's three checks (names non-empty, unique, write op present with an input) and adds, for `WIRE == 2` profiles:

1. The result is an object with exactly the keys in §1.1 and `wire == 2`.
2. Every operation has `fences_on ∈ {document, none}`, `effect ∈ {read, write}`, a `kind`, a `provider`, a string `description`, and `input`/`output` that parse as schemas (object kind at the top). Every built-in in the table above is present with the listed `fences_on`/`effect`.
3. The write op's `effect` is `write`; the profile's read op (`nonvisual.inspect` on cardo-proof; `document.inspect` on any target) is `read`.
4. `node_types` is non-empty, each entry has the keys in §1.1, `payload.kind == "object"`, `edits ∈ {generic, domain_only}`, and `hints` has only the four allowed keys. Every type named in a hierarchy `parents` map names a declared hierarchy.
5. `edit_kinds` contains every kind the profile's write op accepts (cardo-proof: `nonvisual.put`, `nonvisual.remove`, `nonvisual.create`, `upsert`, `remove_by_key`); each has an object `schema`.
6. `errors` contains the profile's stale codes (`stale_revision`, `stale_session`, `stale_read`) and `lag`, each with a non-empty description.
7. `ring.events ≥ 1` and `ring.bytes ≥ 1`, and both equal what the `replay` class observes (§3.3 cross-checks the declared bound).
8. Disabling the write op's provider (`generation` class machinery) removes its node types and edit kinds as well as its operations; enabling restores them.

Break: `--mode discovery` removes the write op from `operations` (v1 behaviour, now against `result.operations`) and sets `node_types` to `[]`. Checks 3, 4 and 5 go red.

### 1.3 Implementation notes (not contract)

`CoreAdapter::discovery()` (`core_adapter.rs:271-283`) is replaced by a projection of the whole `RegistrySnapshot` (`registry.rs:434-465`: `providers`, `node_families`, `node_types`, `hierarchies`, `edit_kinds`, `operations`, `errors`) plus a hand-built list of the built-ins and the ring bound passed in from `RuntimeConfig`. `agent_tools()` (285) returns `operations` only, unchanged in shape for the agent crates, which keep reading `{name, input}`. `Entry<T>` does not serialise; project it. The `cardo` base declarations gain `description`s and the `lag` error. nonvisual (`contribution()`, `lib.rs:408-501`) adds `effect`, `description` and keeps `hints: {}` (the zero-hint path, contract §4, is exercised by the reference domain on purpose). foundry's declarations are not touched here (T-10998). `wire_suite.py:151-153` and `break_proxy.py --mode discovery` read `result.operations` when the result is an object.

## 2. `query` — T-10988

### 2.1 `document.query`

A read, `fences_on: document`, no fence (`invalid_target` if one is present). Arguments, closed:

```json
{"document_id": "d-1",
 "type": "metric",                              // optional; one node type name
 "where": {"value.name": "file-loc"},           // optional; equality on dotted paths into payload (or "domain.<attr>"); every pair must hold
 "fields": ["value.name", "value.n"],           // optional; payload projection, dotted paths; absent or [] = whole payload
 "order": [{"field": "value.n", "dir": "desc"}], // optional; fields are "id", "revision" or a dotted payload path; default [{"field": "id", "dir": "asc"}]
 "limit": 200,                                  // optional; default 200, max 5000; above max refuses invalid_argument
 "after": "p:…"}                                // optional; the `next` token of the previous page
```

Result:

```json
{"fence": {"document_id": "d-1", "session": "s-…", "revision": 12},
 "cursor": 41,
 "rows": [{"id": "m-1", "type": "metric", "revision": 9, "payload": {"value": {"name": "file-loc", "n": 412}},
           "domain": {}, "links": {"tree": {"parent": null, "order": null}}}],
 "next": null}
```

- `fence` is the whole-document fence the rows were read at (contract §6.3), taken from the same owner snapshot as `rows` and `cursor`. `cursor` is the event cursor of that snapshot, the number `events.subscribe {after: cursor}` continues from (§3).
- A row carries `id`, `type`, `revision` (the node's `updated_revision`, the value a `{"kind": "node", "id", "revision"}` read predicate compares against, v1 §3.1), `payload` (whole, or projected to `fields`; a projected path that a row lacks is omitted from that row), `domain` (family attributes, `{}` when none) and `links` (one entry per registered hierarchy: `{parent, order}`).
- Comparison for `where` is JSON equality. Ordering compares numbers as numbers, strings as strings, `null`/absent last, and ties by `id` ascending, so a page sequence is total. `order` on a path with mixed types compares by JSON type rank (`null < bool < number < string < array < object`) then value.
- Paging: when more rows match than `limit`, `next` is an opaque string token; passing it as `after` with the **same** `type`, `where`, `fields`, `order` and `limit` returns the following page under the same `fence` if the document has not moved, else refuses `stale_page` with `details: {fence}` so the client restarts. A token with a different filter refuses `invalid_argument`. `after` without a prior page refuses `invalid_argument`. **RULED** that `after` is a page token, not a row id: a sort by a payload field has no id to resume from.
- Unknown `document_id` refuses `document_unknown`; a `type` not declared refuses `unknown_declaration`; a `where`/`fields`/`order` path that no declared type has is **not** refused (payloads of `json` kind are open) and simply matches nothing.
- An unavailable document (v1 §9 `resync`'s `error` entry) refuses with that document's error.

### 2.2 `query.subscribe`

Like `events.subscribe` (v1 §9): must be the first request on a connection, every later line gets `connection_subscribed`, the connection carries one subscription. Arguments: `document_id`, `type`, `where`, `fields`, exactly as `document.query` (no `order`, `limit`, `after`; present refuses `invalid_argument`).

Reply: `{"id", "ok": true, "result": {"fence", "cursor", "rows"}}` — the full matching row set at subscribe time, same shape as `document.query` with no paging (a filter matching more than 5000 rows refuses `invalid_argument`, rule `subscribe_too_wide`; narrow it). Then the connection emits lines:

```json
{"diff": {"cursor": 44, "receipt_id": "rcp-7", "cause": "<command uuid>",
          "fence": {"document_id": "d-1", "session": "s-…", "revision": 13},
          "upsert": [ {row}, {row} ], "remove": ["m-3"]}}
```

- A `diff` is emitted for every commit, undo or redo on the document whose effect changes the filtered projection: a matching row created or changed (`upsert`, full row), a row that stopped matching or was deleted (`remove`). A commit that changes nothing in the projection emits nothing. `receipt_id` and `cause` are the causing receipt's (`Receipt.receipt_id`, the command id); `fence` is the document fence **after** that commit; `cursor` is the event cursor of the receipt event. Diffs for one connection are in cursor order.
- When the document is closed or reopened (session changes: `document.closed`, `document.opened`, or a load): one line `{"diff": {"cursor", "reset": true, "fence": <new fence or null when closed>, "rows": [ … full set … ]}}`. A client replaces its set.
- Overflow: the same bounded queue as `events.subscribe`; on overflow the connection emits `{"event": {"kind": "lag"}}` and closes, and the client re-subscribes (its reply is a fresh snapshot, so no `after` is needed here).
- `document_unknown` for an unknown document; the subscription on a document that is not open yet is **refused** (a mount is allowed to have no documents, contract §2; a plugin subscribes when `loggia.mounts` shows the document, or re-tries on `document.opened` from `events.subscribe`). **RULED.**

### 2.3 Class assertions

1. `document.query` with no filter on a document of three committed nodes returns three rows ordered by id, each with `id/type/revision/payload/domain/links`, a `fence` equal to `document.inspect`'s `{document_id, session, revision}`, and a `cursor` equal to a fresh `resync`'s cursor when nothing moved.
2. `type` filters; `where` on a nested path filters; `fields` projects; `order` desc on a numeric path orders numerically (10 before 9); `limit: 1` yields `next`, and paging through yields every row exactly once; a commit between pages refuses `stale_page`.
3. A row's `revision` presented as a `node` read predicate in a node-scoped fence commits; after a commit touching that row, the same predicate refuses `stale_read` (ties the row to the fence machinery, contract §6.3).
4. `query.subscribe` replies with the snapshot; a commit creating a matching node yields one `diff` with that row in `upsert`, `receipt_id` equal to the commit's receipt, `fence.revision` equal to `revision_after`; a commit touching only a non-matching node yields no diff within 500 ms; a delete yields `remove`; a payload change that leaves the filter yields `remove`.
5. Undo yields a diff restoring the row. Closing the document yields a `reset` with `fence: null`.
6. A fence on `document.query` refuses `invalid_target`; `order` on `query.subscribe` refuses `invalid_argument`; a second request on a subscribed connection refuses `connection_subscribed`.

Break: `--mode query` forwards `query.subscribe` and its reply but drops every `{"diff": …}` line. Check 4 goes red.

### 2.4 Implementation notes

Both verbs are served in `wire.rs` (like `resync` and `document.inspect`) from an owner snapshot (`client.snapshot()`, `ServiceSnapshot.documents[*].authored` is the full node list) — not as registry operations, so they need no fence routing and are present on every kernel. `query.subscribe` holds one runtime subscription (as `watch()` does), keeps the last filtered row set per connection, and diffs it on every `Receipt`/`DocumentOpened`/`DocumentClosed` event for its document; the receipt event already carries the whole node list (`DocumentReadback.authored`), so no second read is needed and the diff is consistent with the receipt it is tagged with. The page token encodes `{fence, filter hash, offset}`. The filter helpers (`type`, `where`, `fields`, `order`) are one module shared by both verbs and unit-tested on fixed node sets, including the mixed-type ordering rule.

## 3. `replay` — T-10989

### 3.1 The ring

Every kernel keeps a ring of the event lines it has emitted, bounded by `events` (default **4096**) and `bytes` (default **33554432**, the serialised line length summed), whichever is hit first; the oldest line is evicted. The bound is `RuntimeConfig` fields (`ring_events`, `ring_bytes`), set by the composing binary, and is what discovery reports as `ring` (§1.1). The ring holds the serialised `{"event": …}` body for every change the owner captures (all `ChangeKind`s), so a replayed line is byte-identical to the live one.

Cursors are the owner's `seq` (v1 §9): strictly increasing, not dense (terminal replies consume seqs), unique per kernel incarnation. **RULED:** a kernel restart starts the seq space from zero again and mints a new `host_incarnation`; the event body already carries `host_incarnation`, and a client that sees it change treats every cursor it holds as off the ring and resyncs.

### 3.2 `events.subscribe {after}`

`events.subscribe` gains one optional argument, `after` (non-negative integer), beside `documents` and `kinds`.

- `after` **on the ring** — `after ≥` the cursor of the newest *evicted* line (or nothing has been evicted) and `after ≤ newest` (**RULED** at landing, 9713c12: cursors are not dense, so "oldest ≤ after + 1" would refuse valid resumes): reply `{"cursor": <newest>, "replayed": <n>}` and emit, before any live event, every retained line with `cursor > after`, filtered by `documents`/`kinds`, in cursor order. `n` is the count after filtering. Live events follow with no gap, because the subscription is taken under the same lock as the ring read. `after == newest` is a valid resume that replays nothing.
- `after` **off the ring** (older than the oldest retained line, or greater than `newest`): refuse `{"code": "lag", "message": "…", "details": {"after", "oldest", "newest"}}`. **The connection stays open and unsubscribed**; the client runs `resync` on another connection and then subscribes again, with `after: <resync cursor>` (which is on the ring whenever the resync was taken after the ring's oldest line, the normal case) or with no `after`. **RULED:** off-ring is a refusal on the subscribe, not an event, so a client learns it on the request it made and the connection is reusable.
- No `after`: v1 behaviour, reply `{"cursor"}` and live events only.
- Overflow of a live subscriber keeps v1's shape: `{"event": {"kind": "lag"}}` then close. Recovery is now `events.subscribe {after: <last cursor seen>}` on a new connection, without a `resync` when the gap is on the ring. The `lag` event body gains `{"after": <last delivered cursor>}` so the client need not track it.

`lag` is added to the base provider's `errors`. `resync` is unchanged.

### 3.3 Class assertions

1. Subscribe, read cursor `c0`; on another connection commit three times (receipts `r1..r3`); close the stream. Subscribe `{after: c0}`: reply has `replayed == 3` (with `kinds: ["receipt"]`) and `cursor ≥` the third receipt's cursor; the three replayed lines are byte-identical (as parsed JSON) to the lines the first stream saw, in order; a fourth commit then arrives live on the same connection.
2. Subscribe `{after: <cursor of r2>}` replays exactly `r3`. Subscribe `{after: newest}` replays nothing and still delivers the next live event.
3. Subscribe `{after: newest + 1_000_000}` refuses `lag` with `details.after/oldest/newest`; the same connection then accepts `events.subscribe {}` (reusable after the refusal).
4. Declared bound: `registry.discover`'s `ring.events` equals the bound the kernel was composed with, and `ring.bytes` likewise. Eviction is proven in cardo-runtime unit tests at a small bound (`ring_events: 8`): after 9 captures the oldest cursor is off the ring and `after: 0` answers `lag`; the bytes bound is tested the same way with a 1-line budget. **RULED** that the wire class does not fill a 4096-event ring; eviction is the unit test's job.
5. Overflow (a reader that stops reading while the suite commits past `subscription_capacity` on a `cardo-proof` composed with the default 4096 — reuse the ingest class's existing lag check machinery) ends with a `lag` event carrying `after`, and `events.subscribe {after}` with that value resumes with no resync and no missing receipt.

Break: `--mode replay` answers any `events.subscribe` that carries `after` with a `lag` refusal (details filled with plausible numbers) and never forwards it; subscribes without `after` are forwarded. Checks 1, 2 and 5 go red.

### 3.4 Implementation notes

The ring lives in the owner (`lib.rs` next to `subscribers`/`seq`): `capture()` serialises the event body once (the wire's `event_body()` moves into the runtime or is duplicated for the ring), pushes `(seq, bytes)` into a `VecDeque`, evicts by both bounds, then fans out as today. `Subscription::resume(after)` returns either `Lagged{oldest, newest}` or the retained lines plus a live subscription taken atomically. `wire.rs` `events.subscribe` parses `after`, maps `Lagged` to the refusal and leaves the connection in the unsubscribed state. `RuntimeConfig` gains the two bounds; `cardo-proof` and `cardo-ui` pass 4096 / 32 MiB; tests pass small ones.

## 4. The `ui` domain and `cardo-ui` — T-10990

### 4.1 What it is

A domain crate `crates/ui-domain` (provider `ui`) and a binary crate `crates/cardo-ui` with one command, `cardo-ui serve --socket PATH --state DIR`. It composes `CoreAdapter<UiDomain>` exactly as `cardo-proof` composes nonvisual (`main.rs:122-176`, `serve.rs:16-43`) with `Format::new("ui", 1)`, no workers, no ingest, no extension ops, `RuntimeConfig` as cardo-proof's plus the ring bound. On start it opens the document `ui` per-commit at `<state>/ui.doms.json`, passing `source` when the file exists (the `agent_serve.rs:263-273` pattern, which is what survives SIGKILL), and prints `{"status": "serving", "socket", "pid", "document": "ui", "revision"}` as its ready line. Loggia reads that line (contract §2; loggia's supervision is T-10994). `--state` defaults to `~/.loggia/ui` — **RULED**; loggia passes it explicitly.

It passes every class in the suite, v1's seven and §1–3 here, as target `cardo-ui` (a third profile, `UiProfile`, with `write_op = "ui.apply_batch"`, the edit kinds in §4.3 and the ui document `ui` as its fixture document; the suite's generic `doc(stem)` helper opens scratch documents under other ids, which the kernel allows since `document.open` is a built-in). No `ingest` class.

### 4.2 Node types and hierarchy

One hierarchy, `tree`: `{ordered: true, sort_key: "authored", on_delete: "cascade"}`. Node ids are client-chosen strings (HRCMac's tree already names nodes; `ids.provision` is available). Payload schemas, all closed objects; `description` and `hints` as shown:

| type | root | parents (`tree`) | payload | hints |
|---|---|---|---|---|
| `window` | yes | — | `{title: string}` | `title_field: title` |
| `workspace` | no | `window` | `{name: string (nonblank), color: string?, archived: boolean}` | `title_field: name`, `summary_fields: [color]` |
| `slot` | no | `workspace` | `{placement: enum[left, main, right, bottom], shown: boolean}` | `title_field: placement` |
| `tab` | no | `slot` | `{title: string?, layout: string?, color: string?, hidden: boolean}` (`layout` names a plugin layout contribution; null = split tree) | `title_field: title` |
| `container` | no | `tab, container` | `{direction: enum[horizontal, vertical], ratio: number (0 < r < 1)}` | — |
| `leaf` | no | `tab, container` | `{kind: enum[empty, island, resource], binding: object {pane: string?, mount: string?, document_id: string?, id: string?}, state: json}` | `title_field: binding.pane` |
| `mount` | yes | — | `{name: string (nonblank), socket: string (nonblank), documents: array[string], generation: integer ≥ 0}` with `natural_key: [name]` | `title_field: name`, `summary_fields: [socket, generation]` |

These are HRCMac's node kinds (`UITreeIndex.build()`, `ContentRecords`) with the HRC fields (`project`, session/shell bindings) removed. Node ids are the client's; loggia keeps HRCMac's id scheme (`window:main`, `ws:<id>`, `slot:<ws>:<placement>`, tab ids, `leaf:<uuid>`).

**RULED** on what belongs to the document and what the host keeps in process (contract §6.1 names focus, geometry and the pane law as host state): the document holds structure (who is under whom, in what order), identity (`binding`), and plugin-owned leaf `state` (opaque json, what HRCMac stores per leaf today). It does **not** hold window frames, slot widths, scroll positions, focus or selection; those are host state keyed by node id, exactly the `ui-tree.md` split (`WorkspaceGeometry`). **RULED** that a container's split `ratio` is in the document: HRCMac persists it with the tree (`workspace-content.json`), it is what a relaunch must restore, and one restore path was the reason for putting mounts in the document too. The pane law (exactly one slot per placement per workspace; a `container` has exactly 2 children; a `leaf` of kind `island` has `binding.pane`; a `leaf` of kind `resource` has `binding.mount` and `binding.id`) is validated in `UiDomain::validate` on the whole candidate and refuses `edit_rejected` with the rule name (`pane_law/one_main`, `pane_law/container_arity`, `pane_law/island_binding`, `pane_law/resource_binding`). `mount` nodes are roots beside windows; T-10994 writes them. `leaf.binding` fields are plain payload (contract §3.2): the kernel validates shape, never existence.

The `ui` domain declares `edits: domain_only` on every type in phase 1 (phase 2 may flip `leaf.state` and `mount` to `generic`). Its errors: `edit_rejected` (with the rule names above in the message until phase 2's `refusal_detail`), `ui.unknown_node`.

### 4.3 Operations and edit kinds

One write operation, `ui.apply_batch {edits: [edit]}` (`fences_on: document`, `effect: write`), result `{}` beside the core receipt, and the edit kinds (every one `deny_unknown_fields`):

| kind | schema | semantics (via `Candidate`) |
|---|---|---|
| `ui.create` | `{id: string (nonblank), type: enum[the seven], payload: object, parent: string?, order: string?}` | `candidate.create(Node::new(id, type, 1, "ui", payload))` with `tree` link `{parent, order}`; `order` required when `parent` is set (`order_missing`), must be absent for roots; `parent: null` requires a root type (`root_not_allowed`, kernel) |
| `ui.patch` | `{id: string, set: object, unset: array[string]?}` | `set_field`/`remove_field` on the payload layer, dotted paths; type-schema validation is the kernel's |
| `ui.move` | `{id: string, parent: string?, order: string?}` | `set_link(id, "tree", Link{parent, order})`; a cycle is the kernel's `hierarchy_cycle` |
| `ui.remove` | `{id: string}` | `delete([id])`; children cascade (hierarchy `on_delete: cascade`) |
| `upsert`, `remove_by_key` | kernel kinds (v1 §3.1) | for `mount` (natural key `name`); refused `natural_key_undeclared` on the others |

No read operations are declared: reads are `document.inspect` and `document.query` (§2). `order` values are the kernel's fractional keys (`doms::order_between`); the client computes them from the neighbours' `links.tree.order` it read, which is why rows carry `links`.

### 4.4 Done-when for T-10990

`just conformance` serves `cardo-ui` beside `cardo-proof` and runs `wire_suite.py --target cardo-ui` green (seven v1 classes + three phase 1 classes), plus the red leg for the three classes against cardo-ui; the artifact paths (`var/wire-red/cardo-ui/<class>.red.log`) go in the task comment. Also: kill `cardo-ui` with SIGKILL after three commits, restart with the same `--state`, and `document.inspect ui` shows revision 3 and the same nodes under a new session (the agent suite's crash leg, done by hand and recorded in the comment with the two inspect outputs). An `install-ui` recipe installs the binary beside `cardo-proof`.

## 5. Order and independence

T-10987, T-10988 and T-10989 touch `cardo-runtime` (`wire.rs`, `lib.rs`, `core_adapter.rs`), `cardo-core/registry.rs` (T-10987 only), `nonvisual-domain` (T-10987 only), the suite and the proxy. They are independent in behaviour and run in parallel in three worktrees; conflicts are confined to `wire.rs` dispatch arms, `wire_suite.py`'s `CLASSES` list and `break_proxy.py`'s `choices`, and are resolved at landing by rebase onto `origin/main`, one landing at a time. T-10990 depends on all three for its full grade but its crate work (`ui-domain`, `cardo-ui serve`, the v1 seven classes green) starts now in its own worktree; it rebases and runs the three new classes when they land. The `just conformance` red leg (§0) is T-10987's to add (first to need it); the other two add their modes to it.

## 6. Explicitly unsupported in phase 1

- `where` operators other than equality; joins; aggregation. A dashboard that needs a sum reads rows and sums.
- Replay past the ring; a durable journal (contract §10).
- Resuming a `query.subscribe` by cursor; it re-snapshots instead (§2.2).
- A ring shared across kernel restarts; incarnation change means resync (§3.1).
- Discovery of per-document state (which documents are open is `resync`'s job).
- Hints beyond the four names; a kernel naming a pane or layout (contract §10).
- Generic edit verbs (`node.set` …): phase 2.
