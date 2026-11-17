# cardo wire v2

Status: authored by mable, 2026-10-15, under the approved ecosystem contract (`architecture/contracts/cardo-ecosystem-v1.yaml`), and amended through 2026-11-12. Each amendment's approval record is under `architecture/contracts/cardo-wire-v2-*.yaml`. This page and its companion describe protocol 2; protocol 3 is `docs/cardo-wire-v3.md`, served beside it.

It cites `cardo-ecosystem-contract-v1.md` ("the contract") and `cardo-wire-v1.md` ("v1") and restates neither. **RULED** marks a detail this page fixes that the contract left open.

v1's envelope, fence, revision, atomicity, persistence and generation rules stand. Beyond what it adds, v2 changes five things a v1 client can see:

- `registry.discover`'s result is one object (§1.1). A profile's `WIRE` says which shape its target speaks, and the suite grades the v2 classes only where `WIRE == 2`. A target never speaks v2 for one class and v1 for another.
- The `events.subscribe` and `resync` replies carry `host_incarnation` (§3.2, §3.5).
- The `lag` event carries `after` (§3.2).
- A `documents` filter no longer passes the `result.settled` of a command addressed to another document (§3.6).
- A request may carry a top-level `cause` (§12).

## 0. The classes

Each class is a function of the same name in `conformance/wire_suite.py`. A break mode is a `conformance/break_proxy.py --mode` value.

| class | section | break mode(s) |
|---|---|---|
| `discovery` | §1 | `discovery`, `discovery_errors` |
| `query` | §2 | `query` |
| `replay` | §3 | `replay` |
| `restart` | §3.5 | `restart` |
| `durable` | §3.7 | `durable` |
| `node_verbs` | §7 | `node_verbs` |
| `refusal_detail` | §8 | `refusal_detail` |
| `idempotency` | §10 | `idempotency` |
| `subscriptions` | §11 | `subscriptions` |
| `cause` | §12 | `cause` |
| `ingest_ledger` | projections v1 §8 | `drop_cursor_write` |
| `rebuild_live` | §13 | `skip_sweep`, `no_resync`, `snapshot_pages` |
| `bootstrapping` | §13 | `more_means_caught_up` |
| `keyed_one_batch` | §13 | none |
| `keyed_unknown_target` | §13 | none |
| `keyed_cascade` | §13 | none |
| `keyed_relink` | §13 | none |
| `perf` | §14 | `no_span` |
| `routing` | §15 | `routing`, `owner_inspect`, `unowned_detach` |
| `held_answers` | §17 | `held` |
| `resources` | §18 | `resources` |

**N/A is derived (v1, "The grader").** Each section says where its class is N/A. The client-write rule is stated here because it also covers v1's classes. **RULED:** a kernel whose discovery declares no command operation with `effect: write` and `fences_on: document` from a provider other than `cardo` has no client write surface, so `fence`, `revision`, `atomicity`, `persistence` and `refusal_detail` report `N/A <target> <class>: no client write op declared`. The kernel's own built-ins and ingest-kind operations are not a client write surface. The suite derives this from `registry.discover`, never from a profile constant, so a kernel that later declares a fenced write operation is graded on it automatically. No kernel grows a write surface for the grader's sake.

**The red leg.** `wire_suite.py --prove-red` runs each class above that has a break mode behind `break_proxy.py --mode <mode>` in front of the served host and requires it red; a crash is not red. It writes `<log-dir>/<class>.red.log`, or `<class>.<mode>.red.log` for a class with several modes, as `{class, break_mode, went_red, claim, at, failure}`. A class that is N/A on a target has no red leg there. `just conformance` runs it for cardo-proof (`var/wire-red`) and cardo-ui (`var/wire-red/cardo-ui`).

## 1. `discovery`

**RULED (owner dialect):** when an owner's discovery declares
`document.inspect` under a provider other than `cardo`, the wire dispatches
that operation to the selected owner with its arguments untouched. Discovery
lists one `document.inspect` row under that provider, using its declaration.
Without such a declaration the wire's built-in inspect remains the fallback.
This exception applies only to `document.inspect`; every other built-in stays
wire-owned, and host-operation collisions still refuse `duplicate_operation`.

### 1.1 Result shape

`registry.discover` takes `{}` and no fence (`invalid_input` otherwise). Its result is one object:

```json
{
  "wire": 2,
  "fence_kinds": ["whole_document", "node_scoped"],
  "generation": 7,
  "providers": [{"name": "cardo", "version": "1"}, {"name": "nonvisual", "version": "0.1.0"}],
  "ring": {"events": 4096, "bytes": 33554432, "per": "document", "class": "live"},
  "operations": [
    {"name": "nonvisual.apply_batch", "provider": "nonvisual", "kind": "command",
     "fences_on": "document", "effect": "write",
     "description": "apply a batch of nonvisual edits",
     "input": {"kind": "object", "fields": {"edits": {"kind": "array", "items": {"kind": "json"}}}, "required": ["edits"]},
     "output": {"kind": "object", "fields": {}},
     "idempotency": null, "reports_catch_up": false, "holds": false},
    {"name": "document.query", "provider": "cardo", "kind": "command", "fences_on": "document", "effect": "read",
     "description": "filtered read over one document", "input": {"...": "§2.1"}, "output": {"...": "§2.1"},
     "idempotency": null, "reports_catch_up": false, "holds": false}
  ],
  "node_types": [
    {"name": "metric", "provider": "nonvisual", "schema_version": 1, "family": null,
     "description": "one measured value",
     "payload": {"kind": "object", "fields": {"value": {"kind": "json"}}},
     "parents": {}, "root": true, "natural_key": [], "observation": false, "live_until": null,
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
- `operations` lists **every** operation the kernel answers, built-ins included, under provider `cardo` (the one exception is the `document.inspect` ruling above). The built-ins are the ones in the table below. `resource.attach` is listed only where a node type is attachable (§18), and `subscriptions.status` only where the kernel has a subscription registry (§11). A built-in's `input` is a closed `object` schema; `durability` and `history` on `document.open` are `{"kind": "json"}` with the shape in `description`. `kind` is `command` or `ingest`; every built-in is `command`. Each entry also carries `idempotency` (§10), `reports_catch_up` (§13) and `holds` (§17).
- `fences_on` is `"document"` or `"none"`. **RULED:** the contract's `fences_on: <document_id | "none">` is read as a kind, not an id: a kernel's declarations do not know which documents will be open, and `<mount>:<document_id>` already names the document. `"document"` means the operation is addressed `<mount>:<document_id>`: a write presents a fence on that document, a read names it in its arguments. `"none"` means it is addressed `<mount>` alone and refuses a fence with `invalid_target`. Declared operations are `document` unless their declaration says otherwise (the optional field `fences: "document" | "none"`, default `document`). Built-ins:

  | built-in | fences_on | effect |
  |---|---|---|
  | `document.open`, `document.close`, `document.save` | `document` (they name the document in args; a fence is refused `invalid_target`, v1) | `write` |
  | `document.inspect`, `document.query` | `document` (named in args, no fence) | `read` |
  | `document.undo`, `document.redo`, `ids.provision` | `document` (fence required) | `write` |
  | `registry.*`, `resync`, `events.subscribe`, `query.subscribe`, `session.shutdown` | `none` | `read` (`registry.enable/disable/reload`: `write`) |
  | `node.set`, `node.patch`, `node.link`, `node.unlink`, `node.remove` (§7) | `document` (fence required) | `write` |
  | `ingest.attach`, `ingest.detach`, `ingest.wake` | `document` — addressed to their document by `document_id` in args, **but they present no fence** and refuse one with `invalid_target` (v1 §9.1) | `write` |
  | `ingest.status`, `perf.snapshot` (§14), `subscriptions.status` (§11) | `none` | `read` |
  | `resource.attach` (§18) | `document` (named in args; a fence is refused `invalid_target`) | `read` |

  **RULED:** `fences_on: document` states where an operation is addressed, not whether it is fenced. A router injects no `document_id` into a `fences_on: none` operation and no fence into an operation whose `kind` is `ingest`. For an operation a provider declares, a fence is required iff `fences_on == document && effect == write && kind != ingest`. For a built-in, the table says whether it takes one.

- `effect` is `read` or `write`. For declared operations it comes from the declaration field `effect` (`OperationDeclaration`, optional, **default `write`**: a tool generator that does not know is told the conservative thing). nonvisual declares `inspect` and `summarize` as `read`. `nvext.stamp` and ingest-kind ops are `write`.
- `description` is an optional string on `OperationDeclaration`, `NodeTypeDeclaration`, `EditKindDeclaration` and `ErrorDeclaration`. Absent descriptions are serialised as `""`, never omitted, so a generator never branches on presence.
- `hints` is a closed object on `NodeTypeDeclaration` (`deny_unknown_fields`): `{title_field?: string, summary_fields?: [string], icon?: string, sort?: {field: string, dir: "asc" | "desc"}}`. Field names are dotted paths into `payload` (or `domain.<field>` for a family attribute). `registry.enable`/`reload` refuse a hint naming a field the payload schema does not declare (`activation_refused`, rule `hint_field`). Hints are advisory (contract §1, §4); nothing in the kernel reads them.
- `edits` is an enum on `NodeTypeDeclaration`, `generic | domain_only`, default `domain_only`. The generic node verbs act on it (§7).
- `live_until` on a node type is §13's.
- `ring` is the kernel's event ring bound (§3), `{events, bytes, per, class}`. `events` and `bytes` are positive integers. `per` is §3.6's. `class` is `"live"` (`cardo-subscriptions-v1.md` §7).
- `fence_kinds` lists the fence kinds the kernel accepts, a non-empty subset of `whole_document` and `node_scoped` (v1 §3). A check that presents a node-scoped read is N/A where `node_scoped` is absent.
- `sources` (§3.7) and `subscriptions` (§11) are optional keys.
- `wire: 2` is the shape marker. `generation` is the registry generation, the same number `registry.*` answers.

The `Schema` content model (`schema.rs`) is what appears under `payload`, `input`, `output`, `schema`, `domain_attributes`.

### 1.2 Class assertions

The `discovery` function keeps v1's three checks (names non-empty, unique, write op present with an input) and adds, for `WIRE == 2` profiles:

1. The result is an object with exactly the keys in §1.1 (`sources` and `subscriptions` may be absent) and `wire == 2`.
2. Every operation has `fences_on ∈ {document, none}`, `effect ∈ {read, write}`, a `kind`, a `provider`, a string `description`, and `input`/`output` that parse as schemas (object kind at the top). Every built-in in the first four rows of the table above is present with the listed `fences_on`/`effect`.
3. The write op's `effect` is `write`; the profile's read op (`nonvisual.inspect` on cardo-proof; `document.inspect` on any target) is `read`.
4. `node_types` is non-empty, each entry has the keys in §1.1, `payload.kind == "object"`, `edits ∈ {generic, domain_only}`, and `hints` has only the four allowed keys. Every type named in a hierarchy `parents` map names a declared hierarchy.
5. `edit_kinds` contains every kind the profile's write op accepts (cardo-proof: `nonvisual.put`, `nonvisual.remove`, `nonvisual.create`, `upsert`, `remove_by_key`); each has an object `schema`.
6. `errors` contains the profile's stale codes (`stale_revision`, `stale_session`, `stale_read`) and `lag`, each with a non-empty description.
7. `ring.events ≥ 1` and `ring.bytes ≥ 1`, `per` is `kernel` or `document` where present, and `class` is `live` where present; §3.3 cross-checks the declared bound. `fence_kinds` is a non-empty subset of the two kinds.
8. Enabling the suite's probe provider `wiresuite` adds its node types, edit kinds and hierarchies, with hints, `edits` and description as declared; disabling it removes them. Enabling it with a hint that names an undeclared field refuses `activation_refused` (`hint_field`). A profile whose kernel has its own provider lifecycle (arris) runs this check with that vocabulary.
9. Every refusal code observed by the suite is in discovery's `errors`. `Wire` collects replies across connections and classes, including subscription and pipelined replies; discovery grades last to check the whole run.

Break: `--mode discovery` removes the write op from `operations` and sets `node_types` to `[]`. Checks 3, 4 and 5 go red. A second leg, `--mode discovery_errors`, removes `malformed_request` from `errors` while leaving its wire refusal intact; check 9 goes red even when discovery runs alone.

## 2. `query`

Both verbs are answered by the wire from an owner snapshot, not as registry operations, so every kernel has them.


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

- `fence` is the whole-document fence the rows were read at (contract §6.3), taken from the same owner snapshot as `rows` and `cursor`. `cursor` is the event cursor of that snapshot, the number `events.subscribe {after: cursor}` continues from (§3). Arris projects the outward fence as `{document_id, session_token, expected_revision}` with wire revision = core + 1; the query, subscription snapshot/diff/reset and stale-page refusal all use that spelling, so its read fence is presentable unchanged to a write (T-11004, ruling EN-30587).
- A row carries `id`, `type`, `revision` (the node's `updated_revision`, the value a `{"kind": "node", "id", "revision"}` read predicate compares against, v1 §3.1), `payload` (whole, or projected to `fields`; a projected path that a row lacks is omitted from that row), `domain` (family attributes, `{}` when none) and `links` (one entry per registered hierarchy: `{parent, order}`).
- Comparison for `where` is JSON equality. Ordering compares numbers as numbers, strings as strings, `null`/absent last, and ties by `id` ascending, so a page sequence is total. `order` on a path with mixed types compares by JSON type rank (`null < bool < number < string < array < object`) then value.
- Paging: when more rows match than `limit`, `next` is an opaque string token; passing it as `after` with the **same** `type`, `where`, `fields`, `order` and `limit` returns the following page under the same `fence` if the document has not moved, else refuses `stale_page` with `details: {fence}` so the client restarts. A token with a different filter refuses `invalid_argument`. `after` without a prior page refuses `invalid_argument`. **RULED** that `after` is a page token, not a row id: a sort by a payload field has no id to resume from.
- Unknown `document_id` refuses `document_unknown`; a `type` not declared refuses `unknown_declaration`; a `where`/`fields`/`order` path that no declared type has is **not** refused (payloads of `json` kind are open) and simply matches nothing.
- An unavailable document (§3.2, `resync`'s `error` entry) refuses with that document's error.

### 2.2 `query.subscribe`

Like `events.subscribe` (§3.2): must be the first request on a connection, every later line gets `connection_subscribed`, the connection carries one subscription. Arguments: `document_id`, `type`, `where`, `fields`, exactly as `document.query` (no `order`, `limit`, `after`; present refuses `invalid_argument`).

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

## 3. `replay`

### 3.1 The ring

Every kernel keeps a ring of the event lines it has emitted, bounded by `events` (default **4096**) and `bytes` (default **33554432**, the serialised line length summed), whichever is hit first; the oldest line is evicted. The bound applies to each lane (§3.6). The bound is `RuntimeConfig` fields (`ring_events`, `ring_bytes`), set by the composing binary, and is what discovery reports as `ring` (§1.1). The ring holds the serialised `{"event": …}` body for every change the owner captures (all `ChangeKind`s), so a replayed line is byte-identical to the live one.

Cursors are the owner's `seq`: strictly increasing, not dense (terminal replies consume seqs), unique per kernel incarnation. **RULED:** a kernel restart starts the seq space from zero again and mints a new `host_incarnation` (§3.5); the event body carries `host_incarnation`, and a client that sees it change treats every cursor it holds as off the ring and resyncs.

### 3.2 `events.subscribe` and `resync`

`events.subscribe` turns its connection into an event stream. It must be the first request on the connection; on a routed socket an `owner.select` may come before it (§15). Anywhere else it refuses `invalid_argument`, and the connection continues as a request connection.

Its arguments are all optional: `documents` and `kinds` (arrays of strings), `after` (a non-negative integer), `incarnation` (§3.5), and `source` and `filter` (§3.7). An unknown key or an unknown kind refuses `invalid_argument`, which spends the connection. The accepted `kinds` are `receipt`, `result.settled`, `ingest.settled` and `ingest.source`.

The reply is `{"id", "ok": true, "result": {"cursor", "host_incarnation"[, "replayed"]}}`. Then the connection emits `{"event": {"cursor", "kind", "cause", "host_incarnation", "document_id"?, ...}}` lines. The body carries the runtime change's fields, including `detail`. `documents` drops an event only when it has a `document_id` outside the list, and `kinds` drops events outside the list. An event without a document id passes the document filter, and `lag` passes both. Every later request line, including pipelined lines, gets an in-order `connection_subscribed` refusal. Event and refusal lines are serialized on the socket.

- `after` **on the ring** — `after ≥` the cursor of the newest *evicted* line (or nothing has been evicted) and `after ≤ newest` (**RULED** at landing, 9713c12: cursors are not dense, so "oldest ≤ after + 1" would refuse valid resumes): reply `{"cursor": <newest>, "replayed": <n>}` and emit, before any live event, every retained line with `cursor > after`, filtered by `documents`/`kinds`, in cursor order. `n` is the count after filtering. Live events follow with no gap, because the subscription is taken under the same lock as the ring read. `after == newest` is a valid resume that replays nothing.
- `after` **off the ring** (older than the oldest retained line, or greater than `newest`): refuse `{"code": "lag", "message": "…", "details": {"after", "oldest", "newest"}}`. **The connection stays open and unsubscribed**; the client runs `resync` on another connection and then subscribes again, with `after: <resync cursor>` (which is on the ring whenever the resync was taken after the ring's oldest line, the normal case) or with no `after`. **RULED:** off-ring is a refusal on the subscribe, not an event, so a client learns it on the request it made and the connection is reusable.
- No `after`: live events only.
- Overflow of a live subscriber: the queue is bounded. The stream emits the events already queued, then `{"event": {"kind": "lag", "after": <last delivered cursor>}}`, and closes, even when no later change happens. Recovery is `events.subscribe {after: <that cursor>}` on a new connection, without a `resync` when the gap is on the ring.

`resync`, on a request connection, takes no arguments (`invalid_argument` otherwise) and returns `{cursor, host_incarnation, documents}` from one runtime snapshot. `documents` is keyed by document id. Each available entry has the `document.inspect` result fields, `{document_id, session, revision, registry_generation, nodes}`, plus `bootstrapping` where the document has that flag (§13). An unavailable entry has the same identity and revision fields, plus `error: {code, message, details}` in place of `nodes`; `document.inspect` refuses that document with the same error. The result contains no persistence or job fields. To recover without a cursor on the ring: subscribe again, resync, then discard stream events at or before the resync cursor.

`lag` is in the base provider's `errors`.

### 3.3 Class assertions

1. Subscribe, read cursor `c0`; on another connection commit three times (receipts `r1..r3`); close the stream. Subscribe `{after: c0}`: reply has `replayed == 3` (with `kinds: ["receipt"]`) and `cursor ≥` the third receipt's cursor; the three replayed lines are byte-identical (as parsed JSON) to the lines the first stream saw, in order; a fourth commit then arrives live on the same connection.
2. Subscribe `{after: <cursor of r2>}` replays exactly `r3`. Subscribe `{after: newest}` replays nothing and still delivers the next live event.
3. Subscribe `{after: newest + 1_000_000}` refuses `lag` with `details.after/oldest/newest`; the same connection then accepts `events.subscribe {}` (reusable after the refusal).
4. Declared bound: `registry.discover`'s `ring.events` equals the bound the kernel was composed with, and `ring.bytes` likewise. Eviction is proven in cardo-runtime unit tests at a small bound (`ring_events: 8`): after 9 captures the oldest cursor is off the ring and `after: 0` answers `lag`; the bytes bound is tested the same way with a 1-line budget. **RULED** that the wire class does not fill a 4096-event ring; eviction is the unit test's job.
5. Overflow (a reader that stops reading while the suite commits past `subscription_capacity`) ends with a `lag` event carrying `after`, and `events.subscribe {after}` with that value resumes with no resync and no missing receipt.

Break: `--mode replay` answers any `events.subscribe` that carries `after` with a `lag` refusal (details filled with plausible numbers) and never forwards it; subscribes without `after` are forwarded. Checks 1, 2 and 5 go red.

### 3.5 The restart is visible (`host_incarnation`)

A restarted kernel's ring starts again from zero, so the previous process's cursor can fall on the new ring. The incarnation keeps the new process from accepting it.

- **K1.** The owner mints `host_incarnation` once, at `RuntimeOwner::start`: wall-clock microseconds since the Unix epoch. It is not persisted and not configured. Microseconds rather than `mint_session`'s nanoseconds keep it below 2^53, so a JSON client that reads numbers as doubles (Swift's `JSONSerialization`, JavaScript) holds it exactly.
- **K2.** `resync`'s result and the `events.subscribe` reply carry `host_incarnation` (§3.2).
- **K3.** `events.subscribe` accepts an optional `incarnation` (non-negative integer) beside `after`; `incarnation` without `after` is `invalid_argument`. When it differs from the current incarnation, the subscribe refuses `{"code": "lag", "details": {"after", "incarnation", "current_incarnation"}}` whatever the ring holds. As with an off-ring `after`, the connection stays open and unsubscribed. Without `incarnation`, `after` behaves as in §3.2. A client that resumes across restarts sends the incarnation from its `resync`.
- **K6.** Write fencing is unchanged: a wire write from before a restart is refused `stale_session` by the new session.

Class assertions (`restart`, in the replay section of `wire_suite.py`). The class starts its own host from `target/debug/<host_binary>` (`cardo-proof`, or `cardo-ui` with a state directory) on a private socket, so it grades N/A on a target the suite cannot start (foundry, arris).
1. In process 1, after a commit: `resync` carries an integer `host_incarnation`, and `events.subscribe {after: <cursor>, incarnation: <it>}` resumes with a reply carrying the same `host_incarnation`.
2. The host is stopped and started again on the same socket and state. Process 2 commits until its cursor reaches process 1's cursor `c`, then repeats check 1. Its `host_incarnation` differs from process 1's, and `c` lies on its ring.
3. `events.subscribe {after: c, incarnation: <process 1's>}` refuses `lag` with details exactly `{after, incarnation, current_incarnation}`. On the same connection, `{after: c, incarnation: <process 2's>}` then resumes: the connection is reusable, and only the incarnation refused the cursor.
4. `events.subscribe {incarnation}` without `after` refuses `invalid_argument`.

Break: `--mode restart` strips `incarnation` from every `events.subscribe` before forwarding, so check 3's stale resume reaches the host as a bare `{after: c}` and is accepted. Check 3 goes red. Because the class serves its own host, the red leg puts the break in front of that host (`Run.front`); the proxy dials the host per connection, so it spans the restart.

Reasons.
- **The incarnation check is in the wire, not the owner.** The incarnation is constant for a process's life, so `KernelClient` carries it and `events.subscribe` compares it before `resume`.
- **Why `lag` and not a new code.** A client's recovery is identical: resync, then subscribe again. A replacement at this seam never makes the numeric cursor admissible.

### 3.6 A ring lane per document

Approved 2026-10-19 (`architecture/contracts/cardo-wire-v2-ring-lanes.yaml`). Under one bound shared by every document, a chatty document evicts a quiet document's lines, and a client following only the quiet document refuses `lag` although nothing it asked for was lost. Lanes isolate documents from each other. The lines of one document share its lane whatever their node type.

- **L1. Lanes.** The ring is a set of lanes: one per open document, plus one **kernel lane**. A line's document is its event body's `document_id` (§3.1: the readback's id, else `detail.document_id`). A line goes to its document's lane when that lane exists. Otherwise it goes to the kernel lane. `result.settled` carries `document_id` too: the document its command addressed, which is the fence's `document_id`, else a string `args.document_id`. It is omitted when the command named no document. So a write's settlement falls in its document's lane, or in the kernel lane when that document has none. As a consequence, a subscriber that filters by `documents` no longer receives other documents' settlements, live or replayed. That narrowing is what the filter says. The kernel lane holds the lines with no `document_id`. These are `registry.changed`, `availability.changed`, `actor.reset`, and the settlements of commands that name no document (`registry.*`, cancels, lifecycle). All of these follow operator actions, not a document's traffic. It also holds the lines of documents that have no lane: the settlement of the command that closed a document, a refusal addressed to an id that is not open, and a straggler after a close. It also takes the lines of a document whose adapter never emitted `document.opened`; such a document shares the kernel lane. Each lane is bounded on its own by `RuntimeConfig.ring_events` and `ring_bytes` (defaults 4096 / 33554432), whichever is hit first, oldest line evicted. Each lane records its **floor**: the cursor of the newest line it evicted (0: none). A lane holds every one of its lines above its floor.
- **L2. A lane lives from open to close.** A `document.opened` line creates its document's lane, with `retired_through` as its floor (below), and is the lane's first line. A `document.closed` line is the lane's last: it is retained, and then the lane is dropped. Its cursor becomes the owner's single **`retired_through`**, the cursor of the newest retirement. Lines for that id after the close go to the kernel lane (L1). Ring state is therefore at most (open documents + 1) lanes, each within the bound, plus one number. Nothing a client sends creates a lane, because only an open creates one.
- **L3. Resume reads the lanes its filter admits.** `events.subscribe {after, documents?}` (§3.2) consults the kernel lane plus, with `documents`, the lane of each named id, or `retired_through` for a named id that has no lane (closed, or never opened). Without `documents`, it consults every lane and `retired_through`. `after` is on the ring iff `after ≤ newest` and `after ≥` every consulted floor. Then the reply replays every consulted lane's line with `cursor > after`, merged in cursor order and filtered by `kinds` as before, and the live subscription is taken in the same owner turn. Every retained line is in exactly one lane. A line the filter admits has either no `document_id` or a named one, and either way it is in the kernel lane or a named document's lane, both of which are consulted. A dropped line is below its lane's floor (eviction) or at or below `retired_through` (retirement), and both are consulted. So nothing the filter admits is missing, and the merge repeats nothing. Otherwise it refuses `lag` with §3.2's details, where `oldest` is the oldest retained line, among the consulted lanes, above the highest consulted floor (`newest` when there is none). `incarnation` (§3.5) is checked first, as now.
- **L4. Discovery.** `ring` carries `"per": "document"`: the bound applies to each lane as in L1. `per` is optional; absent (or `"kernel"`) means a single ring shared by every document.

Class assertions.
- `replay` check 4 compares `ring` with the profile's `RING`, which carries `per: "document"`.
- The isolation itself is a `cardo-runtime` unit test at a small bound (§3.3's ruling: the wire class does not fill a 4096-line lane). With `ring_events: 4`, a cursor `c` is taken on document A, then 20 commands addressed to document B each capture a line and a `result.settled`, and A captures 2. `resume(c, {A})` replays exactly A's 2 lines plus nothing of B, and `resume(c)` with no filter refuses `lag` because B's lane passed `c`. A second test covers L2. Commands addressed to 20 never-opened ids create no lane, and their settlements are in the kernel lane. After B closes, `resume(c, {A})` still replays, while `resume(c)` and `resume(c, {B})` lag. After B reopens and captures past the bound, A is still unaffected.
- A single-document stream sees exactly §3.2's behaviour.

Reasons.
- **Why a per-document bound and not shares of one ring.** Shares (evict from the lane that holds the most) give a quiet document a guarantee of total / N, where N is however many documents are open; it shrinks as documents open, and discovery cannot state it as a number. A fixed bound per lane is a number discovery declares and a client can rely on whatever other documents do. The price is memory proportional to open documents, which L2 bounds: a kernel that serves one document has one lane beside the kernel lane, and cardo-ui has what a person opens.
- **What a client gets only by filtering.** A subscriber without `documents` asked for the chatty document too, so its resume still lags when the chatty lane has passed its cursor; that is the contract, not a loss. The isolation is for a client that names its documents.
- **A close makes older cursors lag.** A resume whose cursor predates the newest close refuses `lag`. That covers an unfiltered resume, a resume naming a closed or never-opened document, and a resume naming a document whose lane was created after that close. A resume that names only documents whose lanes predate the close is unaffected. The recovery is §3.2's resync, which also tells the client which documents are open. Per-id floors would narrow this, but they grow with every id a kernel ever closed (F2). Closes are operator actions, rare beside document traffic.
- **One narrowing.** A `documents`-filtered subscriber does not receive settlements of commands addressed to other documents (L1). The wire's own command replies come from the owner's reply channel, not the stream. `events.subscribe` already takes `documents`.
- **What the kernel lane still shares.** A client that sends a stream of commands addressed to ids that are not open fills the kernel lane, which every resume consults, so it can make every resume lag. That is confined to traffic no open document produces, and a misbehaving client could do worse by flooding a real document.
- **One seq space.** One counter per kernel incarnation, not dense, shared by all lanes. A cursor stays a kernel-wide position; the lanes only decide which floors a resume consults.

### 3.7 Ledger sources replay past the ring

Approved (`architecture/contracts/cardo-wire-v2-ledger-replay.yaml`). The ring holds what one process emitted (§3.5), so a cursor off it, or from before a restart, refuses `lag` and the client resyncs. A product kernel that keeps its events in a durable ledger of its own (S1, `LedgerSource`, `cardo-subscriptions-v1.md`) serves them as a source, and a client resumes from that ledger and does not resync.

- **R1. Sources.** An `events.subscribe` connection follows one source. `kernel` is the kernel's own stream (§3.1–§3.6), durability `ring`, and is unchanged. A product registers **ledger sources** when it composes the kernel. Each is an S1 `LedgerSource` under a name, with a filter schema and a retention description. The product builds one `LedgerSources` value and hands it to the adapter, which declares it in discovery, and to the wire server, which serves it. Names are nonblank and unique, and `kernel` is reserved. The set is fixed for the process: it is not a provider declaration, so `registry.*` never changes it and `generation` doesn't move for it.
  **A document is never a ledger source.** A document's lines (receipts, opens, closes, settlements) are kernel lines cut on the owner, and making them durable would be cardo's own journal, which stays deferred (contract §10). A projection document's durable history is the ledger it projects: a client follows that source for the history and `query.subscribe` (§2.2) for the projection. The praesidium kernel registers `mail.events` as a ledger source. This is how a kernel learns that events are ledger-backed: the product says so, per source, at composition.
- **R2. Discovery.** One optional key, `sources`, sorted by `name`, one entry per source including `kernel`:
  ```json
  "sources": [
    {"name": "kernel", "durability": "ring",
     "retention": {"events": 4096, "bytes": 33554432, "per": "document", "class": "live"}},
    {"name": "mail.events", "durability": "ledger",
     "filter": {"kind": "object", "fields": {"kinds": {"kind": "array", "items": {"kind": "string"}}}},
     "retention": {"description": "pruned by the product's prune job, never above the must-see fence"}}
  ]
  ```
  `durability` is `ring` or `ledger`. A `ring` source's `retention` is its ring bound and equals `ring`. A `ledger` source's `retention` is the product's policy in words. Its live `floor` comes in the subscribe reply, and the `floor` or `head` that refused a cursor comes in that `lag` refusal. Neither is in discovery: discovery is answered on the owner thread, which never reads a product database (`cardo-subscriptions-v1.md` §7), and clients cache it per `generation`. `filter` is the schema of the source-defined filter (S1 invariant 8), `{"kind": "json"}` when the product declares none. `kernel` has no `filter`. `errors` has the base codes `source_unknown` and `source_unavailable`.
- **R3. The cursor.** A ledger source's cursor is the ledger's own `{incarnation, seq}`: C3's `Cursor` under S1 invariants 1, 4 and 7, with `incarnation` a string and `seq` an integer. It is neither the kernel's seq nor tied to `host_incarnation`. Any kernel process that serves the same ledger accepts it, so it survives a restart that makes every kernel cursor lag (§3.5). A connection carries one source, so a kernel cursor and a ledger cursor never meet in one stream.
- **R4. `events.subscribe {source}`.** Optional arguments: `source` (string, default `kernel`) and, for a ledger source, `filter` (json, default `{}`). `after` and `incarnation` keep their names, and for a ledger source `incarnation` is the ledger's string. For a ledger source:
  - `after` and `incarnation` come together. Either one alone refuses `invalid_argument`. A bare seq is never admissible, because a replaced ledger reuses seq values.
  - `documents` and `kinds` refuse `invalid_argument`, because they filter kernel lines. `filter` on `kernel` refuses `invalid_argument` too. A filter the source rejects refuses `invalid_argument` with `details: {rule: "filter"}`. As on the kernel stream, `invalid_argument` spends the connection.
  - An unknown name refuses `source_unknown`. A source that can't answer refuses `source_unavailable`. These two leave the connection open and unsubscribed, as `lag` does.

  Admission with `after` reads one batch `b = read_after(after, filter, limit)`. `b`'s snapshot (S1 invariant 2) decides the first two refusals, and each refusal's details come from `b` alone:
  - If `b.incarnation` is not `incarnation`, it refuses `lag` with `details: {source, after, incarnation, current_incarnation}`.
  - If `after < b.floor`, retention has passed the cursor, and it refuses `lag` with `details: {source, after, floor}`.
  - For a cursor ahead of the ledger, admission then reads `h = head()` and then `incarnation()`. If that incarnation is not `b.incarnation`, the ledger was replaced during admission, and admission starts over (at most three times, then `source_unavailable`). Otherwise `h` is a head of `b`'s incarnation taken at or after `b`'s snapshot, and head never moves backwards (S1 invariant 5). So `after > h` proves `after` is ahead of every seq that incarnation had allocated at `b`, and it refuses `lag` with `details: {source, after, head: h}`. This is S3's `ahead_of_head` check (spec 1 §5.2).
  - Otherwise it replies `{"source", "incarnation": b.incarnation, "cursor": after, "floor": b.floor, "host_incarnation"}` and streams, with `b` as the stream's first batch.

  Admission without `after` reads `i = incarnation()`, then `h = head()`, then `b = read_after(h, filter, limit)`. If `b.incarnation` is not `i`, admission starts over as above. Otherwise no replacement happened between the two incarnation reads, so `h` belongs to `b`'s incarnation, and the stream starts after `h` with `b` as its first batch. The reply's `cursor` is `h`. Both brackets rely on the meaning of an incarnation: a replacement mints one that was never used before. S2 uses a fresh UUID. A C3 cursor `{incarnation, seq}` depends on the same property.

  Lines are in seq order:
  ```json
  {"event": {"kind": "ledger.row", "source": "mail.events", "incarnation": "…", "cursor": 1502,
             "row": {"kind": "…", "identity": {"…": "…"}, "payload": "…"}}}
  {"event": {"kind": "caught_up", "source": "mail.events", "incarnation": "…", "cursor": 3040223}}
  ```
  `caught_up` is sent once, at the first read that returns no rows. That is the predicate on which S3's driver stops pulling and waits (spec 1 §5.4), and S1's conformance kit counts an empty read as caught up (`conformance.rs`). Every row before it was delivered while the stream pulled without waiting, and every row after it arrived after a wait. Its `cursor` is the stream's cursor at that read: the highest `scanned_through` so far, a valid resume point past holes and filtered-out rows. A client resumes from the newest `cursor` it has seen on either kind of line.
- **R5. Replay joins live because both are one loop.** The connection pumps `read_after` from its cursor. It writes the batch's rows and moves the cursor to `max(cursor, scanned_through)`. If the batch had rows, it reads again at once. If it was empty, it waits for the source's `wake` or a 250 ms poll and then reads again. This is S3's rule, so it needs no truncation signal from the source: a full page, and a page that a source capped below `limit`, are both followed by another read. The price is one empty read at the end of each burst. Replay and live are the same call in the same loop, so there is no seam between them to lose or repeat a row. S1 invariant 3 rules out a gap: every matching row in `(cursor, scanned_through]` was in the batch, and none can appear there later. The cursor only rises, which rules out a repeat. The ring is never consulted for a ledger source, so "off the ring" has no meaning there: every cursor inside the ledger's retention resumes. The pump runs on the connection's thread and never on the owner's. A slow client slows only its own pump, because the socket pushes back, so a ledger stream never overflows into `lag`.
  A stream ends with one line and a close when its next read shows the cursor is no longer valid. After a replacement it sends `{"event": {"kind": "lag", "source", "after": <cursor>, "incarnation", "current_incarnation"}}`. When retention has passed the cursor (a prune ahead of a stalled reader) it sends `{"event": {"kind": "lag", "source", "after", "floor"}}`. In both lines the details come from that one batch. A `source_unavailable` read is retried with backoff, from 250 ms doubling to 5 s, and never skips. To recover from `lag`, the client subscribes without `after` and re-reads state from the product's projection. A cursor that retention has passed is gone, which is F3's rule for a cursored consumer.
- **R6. Ring sources keep the refusal.** `kernel` behaves exactly as §3.2, §3.5 and §3.6 say: an off-ring cursor refuses `lag`. So does a kernel whose discovery has no `sources` key.

The built-in `events.subscribe` declares these arguments and reply fields in discovery's `input` and `output`.

Class assertions (`durable`). Like `restart`, the class serves its own host: `cardo-proof serve --socket S --ledger L` registers L's S2 ledger `proof` as a ledger source. `cardo-proof ledger --ledger L append | delete | prune` is the product writing from another process, so the class exercises the poll path. The hub's wake is a cardo-runtime test. The class is N/A where the profile serves no ledger (cardo-ui, foundry, arris).
1. Discovery's `sources` has `kernel` (`ring`, with `retention` equal to `ring`) and `proof` (`ledger`, a string `retention.description`, an object `filter` schema).
2. **Off the ring replays.** The class takes c0 = `{incarnation, cursor}` from a subscribe without `after`, then appends `ring.events + 64` rows, more lines than a kernel lane holds, and deletes one interior row. `{source, after: c0, incarnation}` streams every row that still exists, once each, in seq order and without the hole, then `caught_up`. A row appended next arrives live on the same connection.
3. A resume after the i-th row replays exactly the rows after it.
4. **Across a restart.** After the host restarts with a new `host_incarnation`, the c0 resume replays the same rows.
5. **Refusals.** A different `incarnation` refuses `lag` with exactly `{source, after, incarnation, current_incarnation}`. An `after` beyond the head refuses `lag` with exactly `{source, after, head}`. After `prune --through s`, an `after` below the floor refuses `lag` with exactly `{source, after, floor}`. Each refused connection then subscribes again. `after` without `incarnation`, and `documents` on a ledger source, refuse `invalid_argument`. An unknown source refuses `source_unknown`.
6. **Ring-only still refuses.** `{source: "kernel", after: newest + 1_000_000}` refuses `lag` with §3.2's details.

Rust tests (`crates/cardo-proof/tests/ledger_wire.rs`) cover what the wire class can't drive from outside, over S2 with its hub. A hub-announced append reaches a caught-up stream. A replacement mid-stream ends it with the incarnation `lag` line and a close. A prune ahead of a stalled reader ends it with the floor `lag` line.

Break: `--mode durable` answers every `events.subscribe` that names a ledger source and carries `after` with a `lag` refusal (plausible details) and never forwards it. Everything else is forwarded. Check 2 goes red.

Reasons.
- **Why a ledger source has no ring.** A ring in front of a ledger is a cache of it. Joining the two would put two cursor spaces and a race at the seam, which R5 avoids by having none. The ring would save reads, and each read is an indexed range read on the source's connection, which is cheap for a handful of subscribers. One pump shared per `(source, filter)` would change the implementation, not the wire.
- **Why one source per connection.** Interleaving ledger rows into the kernel stream would need a composite cursor and a merge order between a kernel seq and a ledger seq, and nothing defines one. A client that wants both opens two connections, as it already does for `query.subscribe`.
- **Why `lag` and not a new code.** The client's recovery has the same shape as §3.2's, and clients already handle `lag`. `details.source` tells a ledger lag from a kernel lag.
## 4. The `ui` domain and `cardo-ui`

### 4.1 What it is

A domain crate `crates/ui-domain` (provider `ui`) and a binary crate `crates/cardo-ui` with one command, `cardo-ui serve --socket PATH [--state DIR]`. It composes `CoreAdapter<UiDomain>` as `cardo-proof` composes nonvisual, with `Format::new("ui", 1)`, no workers, no ingest, no extension ops, `RuntimeConfig` as cardo-proof's plus the ring bound. On start it opens the document `ui` per-commit at `<state>/ui.doms.json`, passing `source` when the file exists, so a SIGKILLed host restarts at the last committed revision under a new session. It prints `{"status": "serving", "socket", "pid", "document": "ui", "revision"}` as its ready line. Loggia reads that line (contract §2). `--state` defaults to `~/.loggia/ui` — **RULED**; loggia passes it explicitly.

It is the suite's target `cardo-ui` (profile `UiProfile`, with `write_op = "ui.apply_batch"`, the edit kinds in §4.3 and the ui document `ui` as its fixture document; the suite's generic `doc(stem)` helper opens scratch documents under other ids, which the kernel allows since `document.open` is a built-in). No `ingest` class.

### 4.2 Node types and hierarchy

One hierarchy, `tree`: `{ordered: true, sort_key: "authored", on_delete: "cascade"}`. Node ids are client-chosen strings (`ids.provision` is available). Payload schemas, all closed objects; `description` and `hints` as shown:

| type | root | parents (`tree`) | payload | hints |
|---|---|---|---|---|
| `window` | yes | — | `{title: string}` | `title_field: title` |
| `workspace` | no | `window` | `{name: string (nonblank), color: string?, archived: boolean}` | `title_field: name`, `summary_fields: [color]` |
| `slot` | no | `workspace` | `{placement: enum[left, main, right, bottom], shown: boolean}` | `title_field: placement` |
| `tab` | no | `slot` | `{title: string?, layout: string?, color: string?, hidden: boolean, kind: enum[plain, project]?, project: string?}` (`layout` names a plugin layout contribution, absent = split tree; a project tab names its project) | `title_field: title` |
| `container` | no | `tab, container` | `{direction: enum[horizontal, vertical], ratio: number (0 < r < 1)}` | — |
| `leaf` | no | `tab, container` | `{kind: enum[empty, island, resource, shell], binding: object {pane: string?, instance: string?, mount: string?, owner: string?, document_id: string?, id: string?, type: string?, key: json?, cwd: string?}, state: json}` | `title_field: binding.pane` |
| `mount` | yes | — | `{name: string (nonblank), socket: string (nonblank), documents: array[string], generation: integer ≥ 0}` with `natural_key: [name]` | `title_field: name`, `summary_fields: [socket, generation]` |

**RULED** on what belongs to the document and what the host keeps in process (contract §6.1 names focus, geometry and the pane law as host state): the document holds structure (who is under whom, in what order), identity (`binding`), and plugin-owned leaf `state` (opaque json). It does **not** hold window frames, slot widths, scroll positions, focus or selection; those are host state keyed by node id. **RULED** that a container's split `ratio` is in the document: it is what a relaunch must restore. The pane law (one `main` slot required and at most one slot per placement per workspace; a `container` has exactly 2 children; a `leaf` of kind `island` has `binding.pane`; a `leaf` of kind `resource` has `binding.mount` and `binding.id`) is validated in `UiDomain::validate` on the whole candidate and refuses `edit_rejected` with the rule name (`pane_law/one_main`, `pane_law/container_arity`, `pane_law/island_binding`, `pane_law/resource_binding`). `mount` nodes are roots beside windows; the host writes them. `leaf.binding` fields are plain payload (contract §3.2): the kernel validates shape, never existence. A resource binding may carry the bound row's `type` and its natural `key` (`{field: value}`) beside `id`, so the host can re-resolve `id` after an incarnation change (projections v1 §5); neither is required.

An optional string `binding.owner` records the owner on the bound mount. Absence keeps the mount's existing default routing. It is plain persisted identity: the kernel validates string shape, never resolves the owner or stores its liveness. The host uses it when addressing the binding. The `mount` node is unchanged.

The `ui` domain declares `leaf` and `mount` as `edits: generic` and the rest `domain_only` (§7.1). Its own error is `ui.unknown_node`; a pane-law refusal is the base provider's `edit_rejected`, with the rule name in the message.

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

## 6. Explicitly unsupported

- `where` operators other than equality; joins; aggregation. A dashboard that needs a sum reads rows and sums.
- Replay past the ring from a ring source; a durable journal (contract §10). A ledger source replays past the ring (§3.7).
- Resuming a `query.subscribe` by cursor; it re-snapshots instead (§2.2).
- A ring shared across kernel restarts; incarnation change means resync (§3.1).
- Discovery of per-document state (which documents are open is `resync`'s job).
- Hints beyond the four names; a kernel naming a pane or layout (contract §10).

## 7. Phase 2: `node_verbs`

Generic edits for any declared type whose declaration says `edits: generic` (§1.1), so a generic editor (loggia's doms inspector) can write without a domain edit kind.

### 7.1 Operations

Five built-in write operations under provider `cardo`, `fences_on: document`, `effect: write`, each taking `args.target` (whole-document or node-scoped fence, v1 §3) and committing through the owning domain's `validate` like any edit (semantics: they are `CoreEdit`s staged on the candidate, then `Domain::validate` runs on the whole candidate; a domain that refuses, refuses):

| op | args (closed) | semantics | refusals beyond the kernel's |
|---|---|---|---|
| `node.set` | `{document_id, id, type, payload, domain?, links?}` | create the node (`Node::new(id, type, schema_version, provider, payload)`) or replace its payload and domain layers whole; `links` is `{hierarchy: {parent, order}}`; on create the node is a root in every hierarchy `links` omits (a `root: false` type then refuses `root_not_allowed`), and on replace an omitted hierarchy keeps its link; an omitted `domain` keeps the node's current layer (`{}` on create) | `edit_refused` (type is `domain_only`), `node_type_mismatch` (existing node of another type) |
| `node.patch` | `{document_id, id, set?: {path: value}, unset?: [path]}` | `set_field` / `remove_field` on the payload layer by dotted path; at least one of `set`/`unset` | `edit_refused`, `node_missing` |
| `node.link` | `{document_id, id, hierarchy, parent, order?}` | `set_link(id, hierarchy, Link{parent: Some, order})` | `edit_refused`, `node_missing`, the hierarchy rules (`parent_missing`, `parent_not_allowed`, `parent_type`, `order_missing`, `order_on_unordered`, `hierarchy_cycle`) |
| `node.unlink` | `{document_id, id, hierarchy}` | `set_link(id, hierarchy, Link{parent: None, order: None})`, i.e. make it a root | `edit_refused`, `node_missing`, `root_not_allowed` |
| `node.remove` | `{document_id, id}` | `delete([id])`; children follow the hierarchy's `on_delete` | `edit_refused`, `node_missing`, `delete_has_child` |

Rules:

- `edit_refused` is a new base-provider error: `{code: "edit_refused", details: {type, edits: "domain_only"}}`. The check runs before staging, so nothing changes. A type unknown to the registry refuses `unknown_declaration`.
- Natural keys: `node.set` on a keyed type is allowed and goes through the same key checks as `upsert` (`natural_key_conflict` etc.); `node.patch` of a key field, and `node.set` changing a natural-key field of an existing node, refuse `natural_key_mismatch`.
- Observation types (`observation: true`) and `cardo.*` types are `domain_only` regardless of declaration (`registry.enable` refuses `edits: generic` on them, `activation_refused`, rule `generic_edits_reserved`).
- A receipt is issued as for any commit; `operation` is the verb name. `query.subscribe` diffs follow as for any commit.
- The reference domain declares `metric` and `ledger` as `edits: generic`, `signal` and `memo` as `domain_only`, so the class can see both answers on one kernel. `ui` declares `leaf` and `mount` generic (loggia's inspector edits leaf `state` and the mount table through them), the rest `domain_only` (the pane law owns them; `ui.*` edit kinds stay the door). foundry declares nothing generic (observations are ingest-owned).

### 7.2 Class assertions

1. `node.set` creates a `metric` node under a whole-document fence; `document.inspect` shows it with the given payload; the receipt's `created` names it. `node.set` again with a changed payload replaces it (`touched`).
2. `node.patch {set: {"value.n": 5}}` changes only that path; `unset` removes a path; a patch on a missing node refuses `node_missing` and changes nothing.
3. `node.link`/`node.unlink` on the `wiresuite` probe provider's hierarchies (§1.2 check 8): link a child under a parent, inspect shows the link; unlink makes it a root; an ordered hierarchy carries the order and refuses `order_missing` without one; unlinking a `root: false` type refuses `root_not_allowed` (the probe's `wiresuite.leaf` on cardo-proof; a `leaf` in the `tree` hierarchy on `cardo-ui`, since a node is linked in every hierarchy).
4. `node.remove` deletes; on the probe's `wiresuite.tree` hierarchy (`on_delete: refuse`), removing a parent with a child refuses `delete_has_child`; on its second hierarchy `wiresuite.cascade` (`ordered`, `authored`, `on_delete: cascade`), removing a parent deletes its children in the same receipt.
5. Every verb on a `domain_only` type (`signal` on cardo-proof; `window` on cardo-ui) refuses `edit_refused` with `details.type` and changes nothing (nodes, revision and session compared before and after).
6. A node-scoped fence with a stale `node` read refuses `stale_read` on `node.patch`; a whole-document stale fence refuses `stale_revision`.
7. A domain refusal still applies — generic verbs do not bypass `validate`. On `cardo-ui`, where only `leaf` and `mount` are generic: an island leaf without `binding.pane` refuses `edit_rejected` (`pane_law/island_binding`), a leaf patched to `resource` refuses `pane_law/resource_binding`, and removing one of a container's two leaves refuses `pane_law/container_arity`.
8. `registry.enable` refuses an observation type declaring `edits: generic` (`activation_refused`, rule `generic_edits_reserved`).

The class is N/A where discovery declares no generic type (the probe aside), derived like the client-write classes.

Break: `--mode node_verbs` turns an `edit_refused` refusal into `{ok: true, result: {}}` (the proxy answers without forwarding). Check 5 goes red.

### 7.3 Implementation notes

The five verbs are registry-level built-ins dispatched in `core_adapter.rs` beside `document.undo`/`redo` (they need the fence path, so they cannot live in `wire.rs`). `core_adapter/node_verbs.rs` (`node_verbs::edits`) turns a verb into `CoreEdit`s staged on the owner's candidate, which then commits through the owning domain's `validate` like any write. `edits: generic` is read from the registry snapshot per type. Discovery lists them under `cardo` as any built-in (§1.1); `CoreAdapter::agent_tools()` includes them so generated agent tools get a generic write surface for `generic` types.

## 8. Phase 2: `refusal_detail`

`error.details` carries the structured violations core computes (`core_adapter.rs`, `refused`).

### 8.1 Shape

For every refusal whose `Refusal` carries violations, `details` is `{"violations": [{path, rule, message, fix?}]}`:

- `path` is a JSON pointer-ish dotted path to the offending value relative to the request's `args` (e.g. `edits[1].value.n`, `target.fence.revision`, `payload.title`), or `""` when the refusal is about the whole request.
- `rule` is the rule name (`schema/type`, `schema/required`, `schema/enum`, `natural_key_conflict`, `pane_law/one_main`, `hierarchy_cycle`, …) — the same string the error code or the message carried before, now addressable.
- `message` is the human sentence for that one violation.
- `fix` is optional and advisory: `{"expected": …}` or `{"use": …}` where core knows it (the schema's expected kind or enum values; the current revision for a stale fence; the existing node's type for `node_type_mismatch`).

Every refusal keeps `code` and `message` as today, so a v1 client is unchanged. A refusal with no computed violations keeps `details: {}` (e.g. `malformed_request`, `connection_subscribed`). `activation_refused` on `registry.enable`/`reload` carries one violation per rejected declaration with `path` into the declarations. `edit_rejected` from a domain's `validate` carries `{path: "", rule: <the domain's rule>, message}` unless the domain supplies paths (the `ui` domain does for the pane law: `path` is the offending node id).

### 8.2 Class assertions

1. A schema violation in the write op's edit (`value` of the wrong kind on `nonvisual.put`, or a missing required field) refuses `schema_refused` with `details.violations[0].path` naming the edit index and field, `rule` starting `schema/`, and a `fix.expected`.
2. Two violations in one batch (one per edit) are both listed, in edit order. An edit-kind schema violation is caught by the write op's input schema, so these refuse `input_schema` with `details.violations` at `edits[i].<field>`; a node payload refusal (`schema_refused`, check 1) stops at the first bad node.
3. `stale_revision` carries `violations: [{path: "target.fence.revision", rule: "stale_revision", fix: {use: <current revision>}}]`.
4. `natural_key_conflict` carries the conflicting key and the existing node id in `fix`.
5. `activation_refused` on an `enable` with a bad hint carries `path` to the hint field.
6. On `cardo-ui`, a pane-law refusal carries `path` = the offending node id and `rule` = `pane_law/<name>`.
7. Refusals with nothing to say still carry `details: {}` and the same codes as before (v1's `envelope` and `fence` classes stay green — the class asserts the suite's own earlier classes are unaffected by re-running `envelope` and `fence` after it).

Break: `--mode refusal_detail` blanks `error.details` to `{}` on every refusal. Checks 1–6 go red.

### 8.3 Implementation notes

`Refusal::InvalidCandidate` in cardo-core carries `violations` (empty for a bare-string rule), and `Violation` has an advisory `fix`; `refused()` in `core_adapter.rs` serialises them. Node-payload paths (`a.title`) are re-rooted in the adapter to the edit that wrote the node (`edits[1].payload.title`); a domain-attribute violation re-roots under `payload` as well, a known imprecision. `stale_session` carries `target.fence.session` with `fix.use`, like `stale_revision`. Activation paths are rooted at `node_types[i]`, and a hint violation names its hint key (`hints.title_field`, rule `hint_field`). `natural_key_conflict`'s violation is at the new node's id with `fix: {use: <existing id>, key: {field: value}}`. `edit_refused` from node verbs keeps its §7 details. The `ui` domain supplies the offending node id as `path` for the pane law.

The class is a client-write class: N/A, and skipped in the red leg, where discovery declares no client write op (foundry). It is also N/A where discovery's `errors` lacks `schema_refused` or `edit_refused`, as on a kernel that keeps its own refusal projection (v1 §10).

## 9. Explicitly unsupported in phase 2

- Generic verbs on observation, `cardo.*` or `domain_only` types; a `force` flag to bypass a domain's `validate`.
- Batching several `node.*` verbs in one request (one verb, one commit; a batch is a domain edit kind's job; there is no `node.batch`).
- Machine-applicable fixes (`fix` is advisory; nothing in the kernel applies it).
- Localised messages.

## 10. Amendment: idempotent operations (D1, F6)

Approved by Daedalus, 2026-10-19; record `architecture/contracts/cardo-wire-v2-idempotency.yaml`.

A worker operation that a provider reload cuts off refuses `registry_generation_moved` (semantics §3.2). Nothing landed, so the client should resend. But a client whose reply was lost, or that cannot tell a cut-off from a landing, has no safe unkeyed resend: resending against the current document lands the call a second time, and with a stale fence it refuses `stale_revision`, which a retrying client answers by refreshing its fence and landing the call again. A declared key applies C4's rule (`cardo-subscriptions-v1.md` §4): a replay under the key answers the stored result and never performs again.

- **I1. Declaration.** `OperationDeclaration` has an optional `idempotency: {field: string, horizon_s?: integer}`. `field` names a top-level field of the operation's `input` object schema whose schema is a string. `horizon_s` is at least 1 and defaults to 3600. `registry.enable` and `registry.reload` refuse `activation_refused` with rule `idempotency_field` when `field` is not such a field, and with rule `idempotency_kind` when the operation's `kind` is `ingest`. The field stays in the arguments, so the binding or worker receives the key as well (I4).
- **I2. Discovery.** Every `operations` entry carries the key `idempotency`: `null`, or `{"field": …, "horizon_s": …}` with the default filled in. Built-ins are `null`. The key is always present, like `description`, so a generator never branches on its presence. `errors` lists the base codes `idempotency_in_flight` and `idempotency_uncertain`.
- **I3. Dedupe.** A command for an operation that declares `idempotency`, whose arguments carry `field` as a string, is claimed under `(scope, key)`, with the operation's name as the scope and the field's value as the key. The claim is made before dispatch, ahead of every fence, session and schema check. The owner then acts on the key's state:
  - **No row**, or the key's last attempt was released: the command is dispatched as today, and the row is now in flight.
  - **In flight** (a live command holds the key): the command is refused `idempotency_in_flight` with details `{operation, key}`. Nothing is dispatched.
  - **Done:** the command is answered with the stored outcome, verbatim. Nothing is dispatched, so no receipt and no document event result. Its `result.settled` line is captured as for any command. On the wire, the reply is `{ok: true, result}` with the stored `result` and no `receipt` key, because the wire takes a reply's `receipt` from the receipt event its own command caused.
  - **Uncertain:** the command is refused `idempotency_uncertain` with details `{operation, key}`.

  When the claiming command terminalizes, the row settles. `Succeeded` makes it **done**, with that outcome. `Refused` and `Unavailable` **release** the key: a kernel commit is atomic, so a refused or unavailable command committed nothing, and the next claim performs. `Uncertain` makes it **uncertain**. A command without the field, or with a non-string value (which then refuses `input_schema`), is not deduped, exactly as today.
- **I4. Where the table lives: in the owner, in memory, durability none.** The owner keeps C4's table as a map keyed by `(scope, key)` and obeys C4's rules (`cardo-subscriptions-v1.md` §4). The map lives as long as the host incarnation (§3.5).
  - **Why not a product connection.** A kernel commit is a cardo document commit, not a SQLite transaction. A C4 row on a product connection cannot commit atomically with it, so a crash between the two leaves either a landed call whose row says `in_flight`, or a row whose call never landed. Neither has evidence to settle from, and the result is worse than none.
  - **What a restart forgets.** A restart mints a new `host_incarnation` and new sessions, so a resend that carries its pre-restart fence refuses `stale_session` (K6) before it could land. A client cannot send `target: "current"`: the wire refuses it with `fence_required`, because it is in-process only. A client that re-reads and presents a new valid fence does dispatch after a restart, because the map is gone. So does a request the product's `with_current` map fills with `"current"`, an op the product has declared safe without a client fence. The incarnation is the signal: a client that holds a key across a restart sees the new `host_incarnation` in `resync` and decides from the re-read state whether its call landed, as §3.5 already requires of a resuming client. Keys outlive restarts only on the durable route below.
  - **Spec 1's rule holds.** cardo-store never opens a database, and D1 opens none either: it adds no SQLite and no cardo-store dependency to cardo-runtime. (S7, §3.7, adds that dependency for the `LedgerSource` trait. cardo-runtime still opens no database.)
  - **The durable route.** An operation whose effect lives in a product's SQLite, such as a Rust binding over the product's store, receives the key in its arguments (I1). It dedupes durably with `cardo_store::idempotency` on its own connection, in its effect's own transaction. That is C4 as spec 1 built it, and the kernel's in-memory claim in front of it only answers sooner.
- **I5. Horizon.** A done row is dropped `horizon_s` after it settled, which is C4's horizon prune of a terminal row. A released key is dropped at once. Open rows (in flight, uncertain) are never dropped.
  - An in-flight row leaves only when its command terminalizes.
  - An uncertain row never leaves. The kernel has no reconciler, so no evidence can settle it and nothing expires it. It lives as long as the map, which is the host incarnation, and its key refuses `idempotency_uncertain` until then.
  - The map therefore holds the done rows settled within the horizon, the live rows, and the uncertain rows. Uncertain rows cost nothing in practice: the owner produces `Uncertain` for a command only when the adapter breaks its own work invariant (`unexpected_work`) or the owner is lost, and in the second case the incarnation is ending anyway.

**Contract on refusals.** I3 releases a key on `Refused` because a refusal means nothing landed. Every kernel commit satisfies that. An operation whose binding has effects outside the document must satisfy it too, or declare no `idempotency`.

Class `idempotency` (F6, in `wire_suite.py`). It runs on a target whose discovery declares a non-built-in operation with `idempotency`, and is N/A elsewhere (`N/A <target> idempotency: no operation declares idempotency`). On cardo-proof, the operation is `nvext.stamp`, a worker call. It declares `idempotency: {field: "request_id"}` and has three test inputs: `marker` (a path the worker writes when the call starts), `hold_ms` (how long the worker holds the call), and `tally` (stamp a new node `<id>-<n>` on each landing rather than create `<id>`, so a second landing is visible).
1. Discovery reports `nvext.stamp`'s `idempotency` as `{"field": "request_id", "horizon_s": 3600}`, and every built-in's as `null`.
2. **Cut off.** Connection A sends `nvext.stamp {target: {fence}, id, request_id: K, tally, marker, hold_ms}`, fenced at the current revision. When the marker appears, connection B sends `registry.reload` for `nvext`. A is refused `registry_generation_moved`, and the document's revision and its stamp nodes are unchanged.
3. **Resend lands.** The same request succeeds. The revision moves by one, and exactly one stamp node exists for `id`.
4. **Replay answers.** A client that lost step 3's reply refreshes its fence and resends under K. The revision and the stamp nodes are unchanged, so the call landed once, and the reply carries step 3's `result` and no `receipt`. The original request, whose fence the landing made stale, answers the same.
5. **In flight.** While a held call under a fresh key K2 is live on A, the same request on B is refused `idempotency_in_flight` with details `{operation, key}`. A then lands.
6. **Horizon.** After `nvext` is reloaded declaring `horizon_s: 1`, a call under a fresh key K3 lands. A resend at the current fence more than a second later lands again: the row was dropped. The original declaration is then reloaded.

Break: `--mode idempotency` learns each operation's declared `field` from the `registry.discover` replies it forwards, and strips that field from every later request for the operation. Step 4's refreshed resend then lands a second stamp node, and the class goes red on "the call landed once". `cardo-proof`'s worker call timeout is 3 s, so a held call (`hold_ms` 2000) is cut off by the reload and never by the timeout. The `pause` input (5 s) still exceeds it.

Dispositions.
- **Additive.** I2 adds a key to every operation entry and two codes to `errors`. I1 adds an optional declaration field. A call without a key behaves exactly as today.
- **Why the claim precedes the fence check.** The resend that matters most carries the fence its first attempt carried, which a landing made stale. Answering from the key before the fence check is what turns that `stale_revision` into the stored result. That is T-07407's rule: the key is the identity.
- **Why only `Succeeded` is stored.** Storing a refusal and replaying it would turn D1's case into a permanent `registry_generation_moved`, which is the opposite of the point. A refusal landed nothing, so releasing the key loses nothing.
- **Why `idempotency_in_flight` refuses rather than waits.** A resend racing its own first attempt is rare: a client resends after a reply or a refusal. A refusal is explicit, and the client retries after the first settles. Attaching the resend to the live command would add a second reply path to the owner for no named consumer.
- **Why the scope is the operation.** The key is a client-chosen identity, such as a UUID or an envelope id. Scoping it by operation keeps two operations' namespaces apart without comparing request contents. A key reused within one operation on another document replays the first result: the key is the identity, and Lance ruled out request comparison.
- **What D1 does not do.** It adds no durable kernel-side keys (I4), and no dedupe for ingest-kind operations, whose runs are not client calls. It adds no replay-after-restart and no wait-for-in-flight.

## 11. Amendment: subscriptions in discovery and `subscriptions.status` (S6)

Approved by Daedalus as part of spec 1, 2026-10-19; record `architecture/contracts/cardo-subscriptions-v1.yaml`. This section owns the wire shape: one optional discovery key and one read op. `cardo-subscriptions-v1.md` §7 owns the semantics.

A kernel has these only when the product composes a `cardo_store::subscribe::SubscriptionRegistry` with `CoreAdapter::subscriptions(registry)`. The product passes the same registry to `subscribe_db` and `subscribe_external`, and calls `registry.watch_cursors(source, conn_factory)` once for each source whose C3 rows it keeps. A kernel without a registry has neither key nor op, and the `discovery` class allows the key to be absent.

**Discovery.** `subscriptions` is an array. It holds one entry per running cursored subscription, `{consumer, class: "cursored", source, filter, must_see, mode: "db" | "external"}`, sorted by source and then consumer. The array ends with one `{class: "live", count}` entry, where `count` is the number of the owner's live-class subscribers (`KernelClient::subscribe` and `resume`, and so every kernel `events.subscribe` and `query.subscribe` connection). The owner reports the count to its adapter whenever it changes (`DispatchAdapter::live_subscribers`).

**`subscriptions.status {consumer?}`** is a built-in with `fences_on: none` and `effect: read`. It answers `{subscriptions: [entry], fences: {source: fence}}`. `consumer` narrows `subscriptions` to that consumer's entries, and `fences` is unaffected. Every entry carries every key below, so a reader never branches on presence:

| key | running entry | dormant entry |
|---|---|---|
| `consumer`, `class`, `source`, `filter`, `must_see` | from the declaration | from the C3 row |
| `mode` | `db` or `external` | `null` |
| `state` | `catching_up`, `running`, `waiting`, `backoff`, `failed`, `stopped` | `dormant` |
| `cursor` | `{incarnation, seq}` once the start commits, else `null` | the row's `{incarnation, seq}` |
| `head`, `floor` | the driver's last observation | the watcher's last read |
| `behind` | `head - seq`, a seq distance | the same, or `null` when the row's incarnation is not the source's |
| `catch_up_target` | `{incarnation, seq}`, the head sampled at start | `null` |
| `last_batch_at` | time or `null` | `null` |
| `last_error` | `{code, message, at}` or `null` | `null` |
| `retries` | count | `0` |
| `resets` | `{count, last_reason}` | `null` |
| `uncertain` | `{open, expired, redone, reported}` | `null` |
| `holds_fence` | this consumer's seq is the source's fence | the same, from the watcher's read |
| `failure` | `{code, reason}` when the driver stopped itself, else `null` | `null` |
| `updated_at` | `null` | the row's `updated_at` |

A dormant entry is a C3 row of a watched source that no running subscription in the registry has, matched by consumer and source. A fence is `{incarnation, seq, holder, holder_state: "running" | "dormant", as_of}`. Its `seq` and `holder` are the oldest must-see cursor at the source's current incarnation and the consumer that holds it, or `null` when nothing fences the source. `as_of` is when the watcher last read the rows. Times are UTC in SQLite's `updated_at` form, `YYYY-MM-DDTHH:MM:SS.mmmZ`.

**Freshness.** A running entry is the driver's own status: the driver refreshes `head` and `behind` after each commit, at most once per poll, while idle, and after each error, so a stalled consumer shows its lag growing. Dormant entries and fences are the registry watcher's cached read (every poll, 1 s by default; `cardo-subscriptions-v1.md` §7).

Class `subscriptions` (in `wire_suite.py`). It serves its own host, `cardo-proof serve --ledger PATH --subscriptions`, which runs two DB-only consumers of the `proof` ledger: `proof.mirror` (must-see, handles every row) and `proof.stall` (refuses every `proof.poison` row with `proof_stalled`). `cardo-proof ledger --ledger PATH register NAME` writes a must-see C3 row at the floor with no driver. The class is N/A where the suite serves no ledger, as `durable` is.
1. Discovery lists both consumers with exactly the six keys and one `{class: live, count}` entry, and `subscriptions.status` is a read built-in. Opening a kernel `events.subscribe` raises `count` by one. Closing it is not graded: the check that `count` falls again flaked under load and was deleted (T-11440, T-13549).
2. **Who listens, and how far behind.** After 40 appends, both consumers report `cursor.seq == head`, `behind: 0` and `state: waiting`, with every key. The mirror holds the fence, and the fence names it with `holder_state: running`.
3. **A stalled handler.** After one poison row and 5 more rows, the mirror reaches the head. `proof.stall` reports `state: backoff`, `last_error {code: proof_stalled, message naming the seq, at}`, `retries >= 2`, a cursor one below the poison row, and `behind == head - seq`.
4. **A dormant fence holder.** After `register proof.audit`, the audit consumer is listed with `state: dormant`, its cursor, `must_see: true`, `updated_at` and `holds_fence: true`. The fence names it as holder with `holder_state: dormant`. `{consumer: "proof.audit"}` answers that entry alone.

Break: `--mode subscriptions` is a status that knows only running drivers. It drops dormant entries and every fence a dormant consumer holds, and the class goes red on step 4's "listed dormant".

## 12. Amendment: cause on receipts and `ingest.settled` (D2)

Approved by Daedalus, 2026-10-19; record `architecture/contracts/cardo-wire-v2-cause.yaml`.

A receipt says who committed (`operation`, `client_role`, `session`) and which request did (the event line's `cause`, the kernel command id, wire v1 §9). The product's reason — the ledger event a handler was processing, the envelope an agent was answering, the action a user took — is carried on the receipt as its cause, so nobody has to correlate by time.

- **D2.1 The value.** A cause is a JSON object. The kernel carries it verbatim and never interprets it. A cause that is not an object is refused (D2.2). Two kinds of form, by convention:
  - **The ledger form** `{"source", "incarnation", "seq"}`: an S1 source name, the ledger's incarnation string and the row's seq. It is spec 1's `Cursor` with its source, the same triple C4 stores as an intent's `Origin` (`cardo-subscriptions-v1.md` §4) and §3.7 R3's ledger cursor. The incarnation keeps it unambiguous across a ledger replacement, which reuses seq values (§3.7 R4).
  - **A product form**, named by the product: `{"envelope_id": "…"}`, `{"action_id": "…"}`.
- **D2.2 Where a product supplies it.**
  - On the wire, as an envelope field beside `id`, `op` and `args`: `{"id", "op", "args", "cause"}` (the envelope also admits `client` and `caller`). It is not an argument: it concerns the commit, not the operation's input, so it never meets an input schema and never collides with an operation's own `cause` field. A `cause` that is not an object refuses `malformed_request`, as an unknown envelope field already does. A first-request `events.subscribe` or `query.subscribe` takes no `cause`: it refuses `malformed_request` there.
  - In process, `KernelCommand` has `cause: Option<Value>`.
- **D2.3 Where it is carried.** `Receipt` has an optional `cause`, present only when the command had one. So it appears in the receipt event's `detail` and in the wire reply's `receipt`, and in the `result` of an operation whose result is its receipt. Every receipt a command produces carries its cause: a commit, a worker operation's commit after the worker answers, a node verb, and `document.undo` and `document.redo` (the undo command's own cause, not the restored commit's). A command that commits nothing (a read, `registry.*`, `document.open`) carries it nowhere, and that is not a refusal, so a product can attach a cause to every call. A D1 replay commits nothing and returns no receipt (§10 I3), so it has no cause either. The event line's top-level `cause` keeps its meaning, the kernel command id. The two never share an object: the line's is the request, and the receipt's, under `detail`, is the product's reason.
- **D2.4 Ingest.** The ingest result (ingest v1 §3.1) has an optional `cause` object: `{"cursor", "edits", "more"[, "cause"]}`. A committed run's receipt carries it, and so does the run's `ingest.settled`: `{document_id, binding, result, receipt_id?, edits, cursor_changed, quarantined?, cause?, error?}`. `cause` is present only on a `committed` settlement whose receipt has one. A reset commit has none. S5's `LedgerIngest` fills it in: a replay batch's cause is the ledger form of the newest row the commit applied, `{source: LedgerSource::source(), incarnation: the batch's, seq: rows[handled - 1].seq}`. A bootstrap page and an idle advance apply no row, so they have none. A Python ingest provider may return a cause of its own.
- **D2.5 S3 fills it in.** A handler that drives kernel ops is an external-mode handler, because a kernel commit is not in the product's transaction (§10 I4). The kernel is its target, and D1's key is its dedupe. The driver runs each `perform`, including the reconciler's redo, inside a **cause scope**: the ledger form of the row being performed (the reconciler's comes from the intent's stored `Origin`). `KernelClient::request` fills an absent `cause` from the scope of the thread it is called on, and an explicit `cause` wins. So a handler that calls the kernel from `perform` gets receipts that name their row, without passing anything. A call made on another thread is not filled, and that handler passes the cause itself. `cardo_store::subscribe::cause(source, &Cursor)` builds the ledger form for any handler that does.
  A DB-only handler's effect is its own writes in the handed transaction, so the cause it records is in its own rows. `DbHandler::handle` takes the batch's `incarnation`, so those rows can carry the ledger form. A DB-only batch handles many rows in one call, so it has no scope: no single row is "the" row.
- **D2.6 Not persisted.** Receipts are not persisted (semantics §4.5), so a cause lives where its receipt does: the reply, the event stream and its ring. A durable record of why something changed is the product's: its ledger, or its own rows (D2.5).

Class `cause` (in `wire_suite.py`, beside `subscriptions`). It serves its own host, `cardo-proof serve --ledger PATH --subscriptions`, which also runs `proof.cause`, an external-mode consumer of the `proof` ledger. For each `proof.cause` row it creates the node `cause-<seq>` in the document the row's payload names, through its `KernelClient` from `perform`, passing no cause. `cardo-proof ledger --ledger PATH cause DOC` appends one such row. The class is N/A where the suite serves no ledger, as `durable` is. "Reads back" means a ledger stream `{source: "proof", after: seq - 1, incarnation}` whose first row has cursor `seq`.
1. **Product-supplied, ledger form.** After `ledger append 1` gives row r, a write to the scratch document with envelope `cause: {source: "proof", incarnation, seq: r}` answers a `receipt` whose `cause` is that object. The receipt event on a kernel stream carries it under `detail`. It reads back to row r.
2. **Product-supplied, other forms.** A write with `cause: {envelope_id: "E-<n>"}` answers it on its receipt. `document.undo` with `cause: {action_id: "A-<n>"}` answers it on the undo receipt. A write without `cause` answers a receipt without the key. `cause: "x"` refuses `malformed_request`.
3. **An S3 handler's commit.** After `ledger cause DOC` gives row s, a receipt event for DOC that created `cause-s` arrives with `detail.cause == {source: "proof", incarnation, seq: s}`, and it reads back to row s, whose kind is `proof.cause` and whose payload names DOC.
4. **`ingest.settled`.** After `cardo-proof seats --ledger PATH put` reports head h, the `proofseat` binding's committed `ingest.settled` carries `cause {source: "seats", incarnation, seq: h}`, the incarnation is the one in the binding's cursor node, and that run's receipt carries the same cause.

Break: `--mode cause` is a kernel without D2. It strips `cause` from every request envelope it forwards, and from every reply `receipt`, every receipt and `ingest.settled` `detail`, and every receipt `result` it returns. Check 1 goes red on "answers a receipt whose cause is that object".

Dispositions.
- **Additive.** One optional envelope field, one optional receipt key, one optional ingest result key and one optional `ingest.settled` key. A client that sends no `cause` sees nothing new. A kernel without D2 refuses an envelope `cause` with `malformed_request` (unknown request field), so a product never believes a cause was recorded when it was not. Discovery gains no key: a product knows which kernel it composes, and the refusal is explicit.
- **Why opaque.** The kernel never reads a cause. Validating the ledger form would only re-check what the product wrote, and would refuse forms the kernel cannot foresee. The object rule keeps every cause self-describing (`{envelope_id}`, not a bare string), so a reader branches on keys, not on guesses.
- **Why the scope and not a `perform` argument.** "S3 fills it in" (D2) means a handler gets it without plumbing. A `perform(intent, at)` argument would still need the handler to copy it into every kernel call. The scope is set only around `perform`, on the driver's own thread, and an explicit cause wins, so nothing else can pick it up.
- **Why one row and not a range on an ingest receipt.** "Reads back to its source event" needs a row that exists. The newest applied row is the event that brought the projection to this commit's state. The rows before it in the batch follow from the previous committed cursor, which is in the document.
- **Not on `query.subscribe` diffs.** A diff carries `receipt_id` and the command `cause` (§2.2). A pane that needs the product's cause reads the receipt event. No consumer has named a need for it on diffs.

## 13. Amendment: projections, live sets and `bootstrapping` (B4, B6, §2.1)

Approved by Daedalus as part of spec 2, 2026-10-19; record `architecture/contracts/cardo-projections-v1.yaml`. This section owns the wire shapes: an open option, a declaration key on node types and one on operations, an attach option, a query and resync field, and an event kind. `cardo-projections-v1.md` §2.1, §4 and §5 own the semantics.

**`document.open {…, ingest_only: true}`** requires `rebuildable: true`, and refuses `not_rebuildable` without it. Only the document's ingest runs commit to it. Every other write is refused `projection_read_only` before it stages: a write operation (one whose `effect` is `write`, Rust-bound or worker), a node verb, `document.undo` and `document.redo`. A read operation and `ids.provision` still answer. Discovery lists `ingest_only` among `document.open`'s input fields.

**Node type `live_until: "<attribute>"`.** An observation type may name one of its family's string domain attributes. That attribute holds an RFC 3339 time, or `null` for "live until removed". Activation refuses `live_until_attribute` when the type isn't an observation type or the attribute isn't a declared string domain attribute (it may be `nullable`). Every discovery node type carries `live_until`, `null` when none is declared. The runtime compares the time with its clock (`CoreAdapter::with_clock`, the system clock by default) and an unparseable value refuses the batch `ingest_edit_refused`. What every ingest commit does with it is `cardo-projections-v1.md` §4.

**Operation `reports_catch_up: true`.** Only an ingest operation may declare it; on a command, activation refuses `operation_reports_catch_up`. Every discovery operation carries `reports_catch_up`, `false` for the built-ins. The ingest call and result (ingest v1 §3.1) carry, for such an operation:
- input `catch_up: {target}` on every call until the binding has caught up since its attach or reset. `target` is the `{incarnation, seq}` the provider reported, or `null` before it has one;
- result `caught_up: bool`, required. The runtime trusts nothing else, and `more` keeps its scheduling meaning only;
- result `catch_up_target: {incarnation, seq}`, optional: the head a resumed binding sampled. The runtime keeps the first one it is given until the next attach or reset.

**`ingest.attach {…, resync_every_ms}`** (at least 1000; absent is off) runs a resync pass every interval (spec 2 §2.1). A pass's call has input `resync: {page}` (`null` for the first page, then the token the last page returned) beside `cursor`, `config` and `limit`, and its answer is `{edits, next}`, `next` being `null` after the last page. A page moves no cursor. When a pass starts and how its pages interleave with steady-state calls is spec 2 §2.1.

**`ingest.status`** carries per binding: `caught_up` (`null` for an operation that doesn't report catch-up), `catch_up_target`, `live_until_next_ms` (the earliest pending `live_until` among the binding's nodes, ms since the epoch on the runtime's clock), and `resync`, `null` when off, else `{every_ms, running: {started_at_ms, pages, recorded} | null, last_resync_at_ms, last: {started_at_ms, finished_at_ms, pages, added, removed} | null}`.

Per-unit ingest isolation (`cardo.ingest-unit-isolation-v1`; semantics in `cardo-ingest-v1.md` §3.3) adds `quarantine` and `quarantined` to every binding status. `quarantine` is read from the committed cursor node, or `[]`; `quarantined` is its node count, at most 1,024 per binding. Each entry is `{type, key, error: {code, message}, since_ms, last_ms, attempts}`, times in epoch milliseconds.

`ingest.settled` carries optional `quarantined`, the count of nodes quarantined or re-refused by this run, omitted when zero. `edits` counts committed edits only, excluding the cursor put; a partial commit keeps `result: "committed"` and one receipt for the passing units.


**`bootstrapping`.** Which documents have the flag, and when it is `true`, is `cardo-projections-v1.md` §5 (R2). Where the flag exists, `document.query`'s result carries `bootstrapping`, and so does the document's entry in `resync` and in `document.inspect`. A document without the flag carries no key.

**`document.bootstrapping {document_id, bootstrapping}`** (R3) is a change event, its body under `detail`, emitted on every change of the flag in either direction, including at the open of an `ingest_only` document, at an attach that turns a ready document back, and at a reset. A change to "no flag" emits nothing.

Two classes in `wire_suite.py` serve their own host, `cardo-proof serve --ledger PATH [--clock FILE]`, with the `proofseat` seat model (spec 2 §9); both are N/A where the suite serves no ledger, as `durable` is. `--clock FILE` reads the runtime's and the projector's now from FILE, an RFC 3339 time the class rewrites.
- `rebuild_live` (F2). Three legs, each of which drives the live `ingest_only` projection, snapshots its observation nodes by `(type, natural key)` with payload and domain attributes, restarts the host (durability `none`), rebuilds to the same head, and requires an empty diff. The main leg runs appends, interior deletes of read rows, compaction, a prune, and `live_until` expiry at a fixed clock, by time and by an expired upsert. The deleted-unread leg deletes a new key's only row and a removed key's rows before ingest reads them, and grades after a resync pass that started after the deletes. The interleaving leg (EN-32447) updates a key between a pass's pages, ahead of its page.
- `bootstrapping` (B6). `document.query` reads `true` from the open and during a slow bootstrap, an `ingest_only` document refuses a domain upsert `projection_read_only`, the events are `{true}` at the open and then one `{false}`, a re-attached binding resumes behind a backlog and samples its target, and with a writer that outpaces ingest the flag clears once the cursor reaches the target. A second binding's attach emits `{true}` at once.

Four more serve the same host to grade key-addressed targets in `upsert` (ingest v1 §2.1.1, T-12184), and are N/A on the same terms. They have no break.
- `keyed_one_batch` (G1, G2). One bootstrap run's receipt creates the seats and their runtimes, each runtime under its seat in `proofseat.lineage` with `seat_ref` holding the seat's id, and payloads as the model has them. Re-naming a seat whose state is unchanged commits a run that creates, touches and deletes only the cursor node. No observation node changes and a `query.subscribe` on either type gets no diff.
- `keyed_unknown_target` (G3). A runtime whose seat is absent refuses `unknown_target` at `edits[1].hierarchies.proofseat.lineage.parent`, and commits once the seat exists. `seats runtime-first` emits a child before its parent and is refused at `edits[0]`.
- `keyed_cascade` (G4). `seats remove` appends one row naming the seat, and the seat's runtimes leave through `seat_ref`'s `on_delete: cascade`.
- `keyed_relink` (G5). Re-upserting a runtime under another seat moves it and keeps its id.

Breaks. `rebuild_live` has one per leg, each red on its own leg's claim: `skip_sweep` (no live-set removes; "F2 main leg"), `no_resync` (`break_proxy.py` strips `resync_every_ms` from `ingest.attach`; "F2 deleted-unread leg") and `snapshot_pages` (every page from the first page's snapshot; "F2 interleaving leg"). `bootstrapping`'s is `more_means_caught_up` (the flag clears on `more: false`), red on "the flag clears once the cursor reaches the catch-up target". `skip_sweep`, `snapshot_pages` and `more_means_caught_up` are host breaks: the class serves `target/debug/cardo-proof-redproof`, built with cardo-proof's `redproof` feature, with `CARDO_RUNTIME_BREAK` and `CARDO_PROOF_BREAK` naming the mode, and `break_proxy.py` forwards unchanged. `--prove-red` writes `<class>.<mode>.red.log` for a class with several breaks.

## 14. Amendment: `perf.snapshot`, a kernel's own profile

Approved by Daedalus, 2026-10-26; record `architecture/contracts/cardo-wire-v2-perf-snapshot.yaml`.

Any agent that can reach a kernel's socket can read where that kernel's time goes. Loggia already serves a host verb under the same name (ecosystem contract §3, loggia `PerfMeter.swift`) that profiles the host process. This section is the kernel's verb. Both share the top-level shape below, so one agent recipe reads either. Loggia's host-only readings sit under `host`.

**Request.** `{"op": "perf.snapshot", "args": {}}`. It is unfenced, needs no document, and is never a kernel command: `wire.rs` answers it before dispatch, as it answers `resync` and `document.inspect`. Discovery lists it as a read operation with no document and no input fields.

**Result.**

```
{
  "taken_at_ms": <ms since the epoch>,
  "uptime_ms":   <ms since the process started>,
  "process": {
    "cpu_ms":     <user + system CPU of the whole process>,
    "max_rss_kb": <peak resident set>,
    "threads":    {"<thread name>": {"cpu_ms": n}}      // optional
  },
  "spans": {"<name>": {"count": n, "total_us": n, "max_us": n}},
  "ticks": {"<name>": n},
  "host":  { ... }                                       // optional; hosts only
}
```

**Every counter is cumulative since the process started.** There is no reset. An agent takes two snapshots and diffs them to get a window. Several agents can read one kernel, and a reset from one would silently corrupt another's window. `max_us` is the worst value since start, and it is the one field a diff cannot window.

**`process.threads`** is optional. When present, it holds the CPU of each *live* thread, keyed by thread name, with threads of the same name summed and unnamed threads under `"unnamed"`. A thread that exits takes its CPU with it, so a diff of `threads` can drop. `process.cpu_ms` stays authoritative for the total. cardo-runtime fills it on macOS (`task_threads` + `thread_info`) and Linux (`/proc/self/task`). It omits the field on any other platform.

**Thread CPU extension (T-12424).** Span objects optionally add `cpu_total_us`
and `cpu_max_us`, cumulative thread CPU in microseconds sampled with
`CLOCK_THREAD_CPUTIME_ID` around the work. Existing `count`, `total_us` and
`max_us` retain their wall-time meanings. CPU fields are omitted when no CPU
sample is available (including callers using wall-only `perf::record`). A
zero CPU sample is valid. Diff totals/counts for a window; neither maximum
can be windowed. CPU excludes other threads and external worker processes.
Nested spans overlap and must not be summed as independent costs.

Ingest spans are aggregated by binding name across documents:
`ingest.<binding>.call` measures the worker thread's call, including its worker
mutex wait; `.commit` measures owner validation, staging, commit and associated
readback; `.settle` measures owner settlement bookkeeping; `.run` measures
start-to-settle wall time (including queues) and the sum of measured worker
and owner CPU. Binding names remain subject to the same 1024-name meter cap;
new names beyond it are ignored. `owner.readback` measures document readback
serialization, `owner.capture` captures and retains one owner change, and
`owner.fanout` measures its subscriber fan-out. These also expose thread CPU.

Slow ingest runs emit a structured `warn` event `ingest.slow_run`, with
`data: {document, binding, span, wall_ms, cpu_ms, result, edits, suppressed}`.
Thresholds default to 250 ms wall or 100 ms CPU. Hosts can set both thresholds
and a logging callback through `perf::configure_slow_runs`; the default sink
is one JSON line on stderr. The callback runs outside meter locks. Each
bounded `.run` entry emits at most once per 60 seconds, immediately on its
first slow run, and carries the number suppressed since its previous warning.
Fast runs do not consume this allowance. No extra unbounded name table or
wire operation is introduced.

**Kernel spans.** cardo-runtime records these for every kernel:
- `op.<operation>`: one per wire request, from the parsed request to the written reply line, pre-dispatch verbs included (`op.perf.snapshot` too);
- `commit`: one document commit, whatever caused it: a command, a worker operation's commit, or an ingest run. It is recorded around every `Document::commit` call that cardo-runtime makes (the two in `core_adapter.rs` and the two in `core_adapter/ingest.rs`);
- `subscription.deliver`: building and writing one diff or event batch to one subscriber.

Kernels record no `ticks` of their own. The key is in the shape so hosts share it. A kernel omits `host`.

**Class `perf`** (in `wire_suite.py`), run against every target but the live read-only `praesidium` one. It uses four connections, because the counters are claimed per process and not per connection:
1. Connection R1 takes snapshot A, then closes.
2. Connection S opens with `events.subscribe` on the class's document.
3. Connection W makes one write (`profile.write`). Once S has received that write's event, W makes N `document.inspect` calls and one more request: a span lands after its reply line is written, so the later reply puts the last inspect's span in B.
4. A fresh connection R2 takes snapshot B.

B must show each of the claims, measured against A:
- `op.document.inspect.count` ≥ A's + N;
- `commit.count` and `subscription.deliver.count` each ≥ A's + 1;
- `op.perf.snapshot.count` ≥ A's + 1;
- `process.cpu_ms` ≥ A's, and `uptime_ms` > A's.

A span missing from A counts as 0. The class asserts no `op.*` for the write, because on an ingest-fed target (foundry, aspd), `profile.write` changes the source and sends `ingest.wake`; no wire request names the write op. `commit` and `subscription.deliver` grade the write on every target. In both snapshots, every span has `max_us ≤ total_us`. `registry.discover` lists `perf.snapshot`. A meter kept per connection fails the first assertion, because R2 has made no inspect calls. A meter that records only wire ops, or only command commits, fails the `commit` assertion on some target.

The break is `no_span`: the meter records nothing, which takes out every one of the span claims at once. It is red on "inspect calls are counted". It is a host break (§13): the class serves the target's `-redproof` build with the break named in its environment, so it is proven red only where the suite has that build (cardo-proof).

**Explicitly unsupported.**
- Reset, and windows kept per connection.
- Sampling profilers, stacks, flame graphs.
- History, rates and percentiles. An agent computes them from diffs.
- CPU of a provider's worker process. It is a separate process with its own pid.
- Grading span *values*. The class checks presence and monotonicity only.

## 15. Owner routing

Approved by Daedalus (EN-38785), 2026-10-29; record `architecture/contracts/cardo-wire-v2-owner-routing.yaml`. This is connection binding to one owner, independent of domain vocabulary.

**Composition.** `cardo_runtime::wire::bind_routed(router, socket)` sits beside `bind(client, socket)` and returns a `WireServer`; `server.routed_handle()` returns its cloneable `RoutedHandle`. `OwnerRouter: Send + Sync + 'static` provides `list() -> Vec<OwnerInfo>`, `select(name, client: Option<&str>, conn: ConnectionId) -> Result<KernelClient, Refusal>`, `release(conn)`, and `default() -> Option<String>`. `ConnectionId` is an opaque per-connection identity, stable until disconnect and unique within this server. `Refusal` carries code, message and JSON details. `OwnerInfo` has `name: String`, `started: bool`, and optional `attached: Vec<String>` (omitted when absent). Names are stable unique addresses within this router. Selection may lazily start an owner; the host retains selected owners. Per-name `current` and `ledger_sources` hooks retain their empty defaults and owner-local meaning. Existing `bind` configuration is unchanged.

**Host operations.** The router supplies `provider_name()`, `host_operations() -> Vec<OperationDeclaration>` and `host_op(conn, name, args) -> Result<Value, Refusal>`, with empty-operation defaults. These operations are unfenced, handled by the router with or without selection, and declared in `registry.discover` under the router provider name. Unselected discovery with no default exposes built-ins and these declarations without starting an owner; selected discovery includes them alongside the owner's declarations. Host operation names colliding with built-ins or another host declaration refuse `duplicate_operation` at socket bind; collisions with owner operations refuse `duplicate_operation` at owner binding, before replacing the prior selection, as `CoreAdapter::bind` refuses duplicate names. No lazy owner is started just to validate names. Owner catalogs can change through registry enable/reload: each selected discovery and host-operation invocation checks a fresh owner discovery snapshot before merging declarations or calling the host. A collision in that snapshot refuses `duplicate_operation` instead of publishing an ambiguous catalog or dispatching the host operation. The snapshot is the admission point for that request; later catalog changes affect subsequent requests. Other owner operations remain available to repair a colliding registry. Host operations refuse a target fence with `invalid_argument`. They do not consume the first-request subscription slot. While subscribed, only owner router built-ins are admitted; host operations retain `connection_subscribed`.

**Router operations.** These unfenced built-ins use the normal envelope and refuse unknown arguments or target fences with `invalid_argument`.

- `owner.list {}` returns `{owners: [{name, started, attached?: [label, …]}, …], default: <name or null>}`. Attached labels come from the router, not a kernel presence model.
- `owner.select {name: <string>, client?: <string>}` returns `{name: <string>}`. Client labels are at most 32 Unicode characters; nontext or longer labels refuse `invalid_input`. The router receives the label and connection identity. Unknown names refuse `owner_unknown`. Router refusal details pass through untouched. A failed selection preserves the previous binding and subscriptions. On a rebind attempt, including the same name, `release(conn)` releases the old attachment before `select` attaches the new one. A refused attempt retains the prior owner endpoint and subscriptions but its presence attachment has been released; no new attachment is recorded. No later old-selection event is emitted after acceptance. A subscribed connection gets `{event: {kind: "closed"}}` before the selection reply; only the old subscription ends. The connection becomes an ordinary unsubscribed wire connection to the selected owner. Disconnect calls `release(conn)` to release its attachment, including after implicit default selection.

**Default and admission.** An unselected connection uses `default()` for ordinary owner requests, preserving existing wire behavior. Without a default, well-formed owner requests refuse `owner_required` until selection; `details` is `selection_required() -> Option<Value>` supplied by the router, or `{}` when absent. Malformed envelopes still refuse `malformed_request`. `owner.list`, `owner.select`, host operations, unselected discovery and `session.shutdown` remain available without selection: a detach names only its own connection, so it answers `{detached: true}` and closes without selecting a default. Router operations do not consume the first-request slot: selection followed by subscription, or subscription after rebind, is valid. Ordinary owner requests retain the existing first-request subscription rule.

**Retirement.** The host calls `RoutedHandle::retire(name)`, never a client wire built-in. It removes that name from `owner.list`, closes subscriptions selected on it with the existing closed signal, clears their selections and releases their attachments. Subsequent owner requests on those connections refuse `owner_retired` with details `{name}` until successful explicit selection; they never fall back to a default. Router operations, host operations and unselected discovery remain available. Selection of a retired name refuses `owner_retired {name}` until the router's inventory lists that name again, announcing a new owner. Retirement drops the old owner's cached receipt watcher; the first selection of the replacement takes a fresh watcher. Re-listing never clears retirement on connections selected on the old owner: those must explicitly select again. Connections on other owners remain untouched. `retire` is idempotent. The fixture alone exposes a host operation to invoke it. A retire racing an in-flight select is explicitly unsupported.

**Isolation.** Selected discovery, resync, subscriptions, queries, operations, fences, rings, incarnation and receipt tracking remain owner-local. No cursor is translated. Existing classes run unmodified against the routed fixture's default.

**Host shutdown composition.** `cardo_app::process::Shutdown::wait(triggers: Vec<Shutdown>) -> String` arms all triggers and returns the first reason (or "every trigger ended" if all senders disappear). `cardo_app::process::watchdog(reason, duration) -> WatchdogGuard` starts a deadline at construction; if the guard is still live at expiry it prints the reason and exits 1. Dropping it before expiry disarms it. A late drop cannot cancel an expired deadline. These pieces work without a `WireServer` or a single owner and allow a GUI main thread and N owners. `cardo_app::process::run(server, owner, triggers, duration)` composes them: wait for triggers or wire end, arm watchdog, stop/join wire, stop/join owner, disarm.

**Explicitly unsupported.** Merged rings or cursors across owners; cross-owner fences or references; routing by `document_id` inside args; more than one owner per connection; client-initiated retirement; retire racing an in-flight select. No gates for those cases.

**Conformance class `routing`.** It serves its own fixture, `cardo-proof serve --socket PATH --routed` (owners `a`, `b`, default `a`; `--no-default` available), whose router declares the host ops `routed.inventory` and, fixture only, `routed.retire {name}` and `routed.revive {name}`. It runs on the `cardo` target and is N/A elsewhere. It grades isolation (distinct incarnations, cursors and same-named documents per owner), rebinding (a failed selection keeps the binding; a subscribed connection gets `closed` before the selection reply), and these product assertions:

1. **Host operations before selection:** the host op answers without selection and appears in discovery there.
2. **Selection metadata and release:** selecting with a client label puts it in `owner.list`; closing that connection removes it.
3. **Selection refusal details:** router selection refusal details reach the client unchanged, and `owner_required` carries router details.
4. **Owner retirement:** retiring a selected owner closes its subscription and makes its connection refuse `owner_retired {name}`; another owner's connection remains usable.
5. **Owner inspect (§1):** an owner that declares `document.inspect` under its own provider answers it in its declared shape with the arguments untouched; the other owner keeps the built-in.
6. **Detach needs no owner:** on the no-default fixture, `session.shutdown` on an unselected connection answers `{detached: true}` and the server closes the connection.

**Breaks.** Three, each red on its own claim; `--prove-red` writes `routing.<mode>.red.log`. `routing` swallows the fixture retirement op and answers success without retiring (red on assertion 4, "routing owner retirement:"). `owner_inspect` answers every `document.inspect` in the built-in shape without forwarding it (red on "routing owner inspect:"). `unowned_detach` refuses `session.shutdown` with `owner_required` (red on "routing detach: session.shutdown needs no owner"). The class also re-lists `b` as a fresh owner with `routed.revive`, verifies old connections stay retired until explicit selection, then commits on the replacement and requires its receipt in the reply.


## 16. Amendment: thin receipts (D5)

Approved by Daedalus, 2026-11-04; record `architecture/contracts/cardo-wire-v2-thin-receipts.yaml`.

`DocumentReadback.extent` is `"full"` or `"changed"`.
Full readbacks retain `authored: {"nodes": [...]}`. Changed readbacks use
`authored: {"changed": [...]}` and omit `nodes`, so a delta cannot be mistaken
for a complete document. On the wire, `authored` retains its existing Rust
Result envelope (`{"Ok": ...}` or `{"Err": ...}`). Fences are unchanged.

Receipt events (including worker completion, undo/redo, ingest commits and
ingest resets) carry Changed readbacks: the whole post-commit JSON of every
surviving node in `detail.created ∪ detail.touched`, once each, in id order.
Apply `detail.deleted` first, then upsert `authored.changed`. This includes
cascades, cleared references, link/order edits and expiry. A replacement may
name the same id in deleted and created; deleted-then-changed preserves it.

DocumentOpened remains Full. DocumentClosed and IngestSource carry Changed
with an empty changed list. Snapshots, resync, document.inspect and
Subscription::initial remain Full. Seed caches from a Full read, then patch
on every receipt; close clears caches and open reseeds them. Reconstructing
a document from receipts without an initial Full read is unsupported.

`query.subscribe` uses deleted-then-changed and the existing node-local row
projection. Its upsert/remove output equals a full re-filter, including
suppression when rows do not change. Opened/Replaced reset from Full and
Closed clears rows. Live/replay bodies remain byte-identical; ring and lag
semantics are unchanged. There is one receipt shape, without per-subscriber
extent selection or field-level patches.

A consumer that caches the optional ingest cursor node handles its deletion:
a reset deleting the cursor means bootstrapping until the rebuilt cursor
commits. Wire fence consumers are unaffected.

`conformance/thin_receipts.py` records the size, exact delta, differential
query, real-time ring/perf and reset consumer gates as JSON artifacts. The
existing §2.2 query and §3.3 replay classes remain unchanged.

## 17. Amendment: held operations are answered by id (`holds`)

Approved by Daedalus (EN-52665), 2026-11-12; record `architecture/contracts/cardo-wire-v2-held-answers.yaml`. An operation may declare that it holds; the wire answers such an operation by id when it completes, and every other operation keeps v1's rule.

**Why.** Answering strictly in order means reading a line, submitting the command, waiting for the owner's reply and writing it before reading the next line. The runtime underneath is asynchronous: `KernelClient::request` returns a `SubmissionReceipt` at admission, and the reply arrives on its own channel. So an operation whose work is pending for seconds would hold the whole connection for no reason of its own. praesidium-kernel's `seat.screen` and its `.wait` operations are such operations.

- **H1. Declaration.** `OperationDeclaration` has an optional boolean `holds`, default `false`. `true` says: this operation's answer may take as long as the operation chooses, and a client must not expect it before the answers to its later requests. Only a `kind: command` operation an owner serves may declare it. `registry.enable` and `registry.reload` refuse `activation_refused` with rule `holds_kind` for an `ingest` operation. A router host operation (§15) is answered inside the router's call and cannot hold: `bind_routed` refuses a host declaration with `holds: true`, as it refuses a duplicate name. `holds` is independent of `effect` and `fences_on`.
- **H2. Discovery.** Every `operations` entry carries the key `holds`, `true` or `false`, always present. Every built-in is `false`. This is the marker a client reads to know that an operation may answer late, without being told per call. A kernel built before this amendment omits the key and answers every operation in line, so a client that talks to older kernels reads an absent `holds` as `false`.
- **H3. Admission stays in line.** For every request, held or not, the wire does in line and in the order the lines arrived everything it does today up to and including admission: parsing, routing, the fence, and `KernelClient::request`. A refusal produced by any of those steps is answered in line. So commands on one connection are still admitted to the owner in the order they were sent.
- **H4. A held answer leaves the line.** When the admitted operation's current declaration has `holds: true` and the connection is not subscribed, the wire does not wait for the reply. The call becomes **outstanding** on that connection, and the wire reads the next line. When the owner's reply arrives, the wire writes the answer as one whole line. The line is exactly the one v1 would have written: same `id`, same `result`, `receipt` or `error`. Answer lines and in-line answers are serialised on the socket, never interleaved within a line.
- **H5. What order a client may rely on.** Answers to operations with `holds: false` arrive in the order of their requests, as in v1. The answer to a `holds: true` operation arrives at any point after its request was admitted, in no fixed order relative to any other answer. A client matches it by `id`, so the ids of a client's outstanding calls must differ; the wire echoes ids and does not check them.
- **H6. Bound.** A connection has at most 16 outstanding calls. At the bound the wire stops reading that connection until one is answered, which is v1's behaviour. It does not refuse. `command_capacity` still bounds admitted commands across all connections and still refuses in line.
- **H7. `owner.select` with calls outstanding.** A routed connection's `owner.select` is refused `calls_outstanding` with details `{outstanding: <n>}` while the connection has outstanding calls. Nothing is released and the binding is unchanged, unlike §15's other refused selections, because the wire refuses before it calls the router. This keeps an old owner's answers off a connection that has moved, and off a stream: a subscribe is valid only as the first request or after a selection, so with this rule a subscribed connection never has outstanding calls. `errors` lists the base code `calls_outstanding`.
- **H8. Hang-up.** When the connection ends with calls outstanding (EOF, a failed write, or `session.shutdown`, which answers `{detached: true}` and closes as today), the wire requests cancellation of each outstanding command with the runtime's existing `KernelClient::cancel` and discards their replies. What a cancelled operation does is unchanged and is the operation's own contract (`cardo-app-guide.md` §3.12, cancel). Because the wire reads while a held call is pending, it sees the hang-up when it happens, not when the reply arrives.
- **H9. Retirement and owner loss.** An outstanding call whose owner is retired or lost is answered with whatever its reply channel yields, by id, as an in-line call would be.
- **H10. v1 §1** reads: "one response per request; responses are in request order, except that the response to an operation whose discovery entry has `holds: true` may arrive after the responses to later requests (wire v2 §17)."

Class `held_answers` (in `wire_suite.py`). It runs on a target whose discovery declares a non-built-in operation with `holds: true`, and is N/A elsewhere (`N/A <target> held_answers: no operation declares holds`). On cardo-proof the operation is the read `nvext.wait {hold_ms, marker}`, a worker call that writes `marker` when it starts, holds for `hold_ms` and returns `{}` with no edits. Like every extension worker call it runs against a document's snapshot, so the class addresses it to an open document as it addresses `nvext.stamp`, and it is declared as cardo-proof's other worker read is. It declares `effect: read` and `holds: true`.
1. Discovery reports `nvext.wait` with `holds: true`, and every built-in and every other operation with `holds: false`.
2. **A fast call passes a held one.** On one connection the client sends `nvext.wait {hold_ms: 2000}` as `h1`, waits for the marker, then sends `registry.discover` as `f1`. The first line read back has id `f1`. `h1`'s answer follows, `ok: true`, no sooner than 2 s after it was sent.
3. **Undeclared operations keep their order.** Behind an outstanding `nvext.wait`, three pipelined `document.query` calls answer in the order sent.
4. **Hang-up cancels.** A connection sends `nvext.wait {hold_ms: 2000}` and closes when the marker appears. The command's `result.settled` line, read on a second connection's stream, carries the refusal code `cancelled`, and arrives within 1 s of the close, not after the 2 s hold.
5. **Selection refuses.** On the routed fixture, `owner.select` behind an outstanding `nvext.wait` is refused `calls_outstanding` with `details.outstanding == 1`. After the held answer arrives the same selection succeeds.

Break: `break_proxy.py --mode held` withholds every request line that follows a request for a `holds: true` operation (learned from the `registry.discover` replies it forwards) until that operation's answer has passed. That is v1's behaviour. Assertion 2 goes red on "the fast call answers before the held call".

Dispositions.
- **Additive for every existing client.** H2 adds a key to every operation entry and one code to `errors`. A connection sees a late answer only from an operation that declares `holds`, and a client learns which do from discovery. `wire` stays 2. A client that reads answers by position is unaffected unless it calls a declared operation and pipelines behind it.
- **Why a declaration, not `effect: read`.** A read does not imply a hold: `document.query` answers at once and gains nothing. A hold does not imply a read: an extension operation that writes is pending work too. The owner knows which of its operations hold, so it says so.
- **Why not every operation.** Answering everything as it completes is simpler to state, and it would change answer order for clients that never asked. Writes complete in admission order today because the owner serialises commits; nothing would be gained for them.
- **Why `owner.select` refuses rather than waits or cancels.** Waiting would hold a rebind for as long as the longest hold, 300 s for `seat.wait`. Cancelling makes a selection's latency depend on each operation's cancel behaviour. A refusal is immediate and the client decides.
- **A dedicated connection stays valid.** A client may still give a held call its own connection, as §3.7 says of clients that want two shapes at once. This amendment makes that unnecessary, not wrong.

Explicitly unsupported.
- Out-of-order answers for an operation that does not declare `holds`.
- A wire verb to cancel an outstanding call. A client cancels by hanging up.
- A per-call or per-connection switch to turn late answers off. A client that wants a held operation answered in line does not send behind it.
- Any hold deadline enforced by the wire. How long an operation holds is the operation's contract.
- Held calls on a subscribed connection (H7 makes the state unreachable), partial or streamed answers, and any fairness or priority among outstanding calls.
- A configurable bound. 16 is a constant until a product shows it binding.

## 18. Resources: `resource.attach` (class `resources`)

A node type may declare that a host can attach to its nodes: the contract's resource (`cardo-ecosystem-contract-v1.md` §1). The kernel then answers an attach descriptor for a node, which the host turns into a surface.

**Declaration.** `NodeTypeDeclaration` has one optional closed field:

```json
"attachable": {"transport": "tmux-attach", "fence": ["generation"]}
```

- `transport` is a closed enum (`AttachTransport`) that admits exactly `tmux-attach`. `canvas-stream` is reserved: it parses, and `registry.enable` refuses it `activation_refused`, rule `transport_unsupported`, because no kernel serves frames.
- `fence` names the payload fields whose change invalidates an issued descriptor. A host re-asks when one changes and never reuses a descriptor across the change. A `fence` naming an undeclared payload field refuses activation, rule `attach_fence_field`.

**Discovery.** A node type lists its `attachable`; the key is absent when the type is not attachable. `resource.attach` is listed under `cardo`, and dispatched, only while some enabled type declares `attachable`. `errors` lists the base codes `not_attachable` and `resource_unavailable`.

**`resource.attach {document_id, id, mode?}`** has `fences_on: document` and `effect: read`. It takes no fence (a `target` refuses `invalid_target`), commits nothing and answers no receipt. `mode` is `read-only` (the default), `normal` or `take-control`; any other value refuses `invalid_argument`. The result:

```json
{"transport": "tmux-attach", "revision": 41,
 "descriptor": {"socket": "/tmp/ws-tmux-x/t.sock", "target": "wiresuite:main", "mode": "read-only",
                "argv": ["/opt/homebrew/bin/tmux", "-S", "/tmp/ws-tmux-x/t.sock", "attach-session", "-r", "-t", "wiresuite:main"],
                "label": "wiresuite:main"}}
```

- `transport` is the type's declared transport, and `revision` is the node's `updated_revision` at issue.
- `descriptor` is what the type's attacher answers for the node in the asked mode (below).
- `handshake` is optional: `{begin, end, args?}`, naming two declared `fences_on: none` operations the host calls around the attach. cardo-proof, the praesidium kernel and Foundry answer none.
- Refusals: `node_missing` for an id the document does not hold; `not_attachable` with `details.type` when the node's type declares no `attachable`, or when the kernel composes no attacher for it; `resource_unavailable` with `details.reason` of `ended`, `remote` or `no_tty` when the node cannot be attached now.

A product composes one attacher per attachable type with `CoreAdapter::attacher`; `core_adapter/resources.rs` finds the node, checks its type and frames the answer.

**Descriptors.** The declared transport is `tmux-attach` on every kernel, and the answer's `transport` repeats it. The descriptor is the attacher's own, so the set of shapes is open: a host reads `descriptor.transport` to tell them apart and refuses one it does not know. Three are answered today:

- **tmux** (no `transport` key): `{socket, target, mode, argv?, label?}`. `target` is `<session>:<window>`, neither part empty; a bare session would land on whatever window is active. `argv`, when present, is an absolute executable `tmux` path, an attach verb, `-S` equal to `socket` and `-t` equal to `target`, with none of the suite's `FORBIDDEN_TOKENS` (detaching other clients, killing, setting options, respawning). A host validates it and never builds its own target. cardo-proof's probe type `wiresuite.terminal` (provider `wiresuite-terminal`, fence `[generation]`) answers this shape for a window on a tmux server the suite starts, with `-r` in read-only mode.
- **hrc-pty**: `{transport: "hrcpty", socket?, mode, argv, label?, bindingFence}`, HRC's own descriptor. `argv` is an `hrc-pty attach --socket <sock>` command that carries `--read-only` in read-only mode. It does not validate as the tmux shape. The praesidium kernel's `seat` (fence `[hostSessionId, generation, runtimeId]`) answers it for an hrc-pty seat, and Foundry's `work.seat` forwards it from HRC.
- **hrc-stream**: `{transport: "hrc-stream", node, argv}`, HRC's descriptor for a seat whose terminal is on another node. `node` names that node, and `argv` is an `hrc-pty attach --seat <scope> --lane <lane>` command that carries `--read-only` in read-only mode. The praesidium kernel forwards it from the local HRC unchanged, so a remote seat attaches and is not refused. cardo's suite does not grade this shape; HRC's own remote-attach acceptance does.

**Class `resources`** (in `wire_suite.py`). It runs where discovery declares an attachable type and is N/A elsewhere, derived like the client-write classes.

1. Discovery: each attachable type's `attachable` is `{transport: "tmux-attach", fence: [fields]}`; `resource.attach` is under `cardo`, `fences_on: document`, `effect: read`; both codes are base-provider errors; enabling a `canvas-stream` type refuses `activation_refused` naming `transport_unsupported`.

Steps 2–5 need a terminal the suite owns (`Profile.owns_terminal`), so they run on cardo-proof's `wiresuite.terminal` only, against a tmux server the class starts itself:

2. The answer is `{transport, revision, descriptor, handshake?}` with `revision` equal to the node's `updated_revision`. The descriptor validates as the tmux shape, names the node's socket and window, is `read-only` without a `mode`, and its target resolves on its socket. The attach changes nothing (session, revision, nodes). A handshake, if present, names two discovered `fences_on: none` operations. Asking `mode: normal` answers `normal`.
3. After a commit that changes a fence field, `resource.attach` answers the new revision.
4. A node of a type with no `attachable` refuses `not_attachable`.
5. Once the window has ended, `resource.attach` refuses `resource_unavailable` with `details.reason: ended`.

A profile whose terminals are another owner's (`owns_terminal = False`: the foundry target, whose seats' terminals are HRC's) runs step 1, `resource_unavailable {reason: ended}` on an attachable row with no terminal behind it, and step 4, and prints the steps it skipped. The hrc-pty descriptor is graded where HRC's seats are live, by `conformance/praesidium_live.py` (`--target praesidium`): each mode answers its descriptor, `bindingFence` matches the seat row's fence fields, the socket is the row's, `argv` keeps the socket and the read-only flag, and a supplied fence is refused.

Break: `--mode resources` drops the window suffix from every `resource.attach` answer's `descriptor.target`, the failure that lands a surface on a blank window. The class goes red on the target's validation.

**Explicitly unsupported.**
- `canvas-stream` or any frame transport. No kernel serves frames.
- A tmux or hrc-pty descriptor for a terminal on another node: those two shapes name a local socket. A kernel that cannot reach another node's terminal refuses `resource_unavailable` with reason `remote`; one that can answers the hrc-stream shape.
- A second resource kind (web view, PDF, image).
