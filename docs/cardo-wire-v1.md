# cardo wire contract v1

Status: T-08877, campaign P-00545. Approved by mable (EN-17232). It builds on `docs/cardo-core-semantics-v1.md` at 44f6096 or later. The semantics spec is the authority on meaning. This document fixes only what a host has to show on a socket, so that a host written in any language can be graded against it.

It is kept separate from the semantics spec for two reasons. The semantics spec names the wire contract as out of its scope (§0), and every decision in it is ruled. The wire is a projection of those decisions, and it has two things the semantics do not: an error vocabulary, and one projection per product.

**The grader** is `conformance/wire_suite.py`. It uses only the Python standard library and talks to the host over a Unix socket, never through an in-process API. Each assertion class below is a function in it with the same name. Every class runs against every target. A target's *profile* may rename operations and codes, and may encode the fence its own way. It may never skip a class or loosen an assertion. The only target-specific checks are the named projection cells.

```sh
just conformance                    # cardo: builds cardo-proof, serves it, runs the suite
python3 conformance/wire_suite.py --target arris --socket PATH --workdir DIR   # a running arris serve
```

## 1. Transport and envelope (class `envelope`)

- The transport is a Unix socket carrying JSON Lines: one JSON object per line in each direction, one response per request; responses are in request order, except that the response to an operation whose discovery entry has `holds: true` may arrive after the responses to later requests (wire v2 §17).
- A request is `{"id", "op", "args"}`. `id` is any JSON value and is echoed verbatim. `args` defaults to `{}`. Optional top-level `client` (`<name>/<version>`) and `caller` attribute the request, including subscriptions. They never change admission or operation semantics. Missing names log `unknown`; a present caller outside `[A-Za-z0-9._:@/+-]{1,128}` logs `invalid` and is still served.
- A success is `{"id", "ok": true, "result"}`.
  - A command that committed may add `"receipt"` beside `result`. The operation's declared output stays in `result`, and the receipt stays outside it.
- A refusal is `{"id", "ok": false, "error": {"code", "message", "details"}}`, with exactly those three keys. `details` is an object.
- A line that is not a JSON object answers `malformed_request` with `id: null`, and the session continues. So does a request with a field other than `id`, `op`, `args`, `client` or `caller`, and so does a request without an `op`.
- An operation that no one declares is refused with the profile's `unknown_operation` code. It is never reported as a missing argument.

Runtime requests emit `rpc.request` JSON lines through the host's configured
runtime log sink. Admitted subscriptions emit `rpc.stream.open` and
`rpc.stream.close` with full duration, with no per-event log. Successful
`perf.snapshot` and `subscriptions.status` polls are sampled once per minute
per client, caller and operation; the next line carries the intervening
`suppressed` count. Failures always log. The independent effect listener uses
the same shape on stderr with listener `effect` (runtime uses `operation`).

Hosts declare their own caller before starting workers with
`cardo_host::declare_component("component-name")`. Cardo's worker and source
commands then replace inherited `PRAESIDIUM_CALLER` with that name. Other host
child launches use `cardo_host::component_command(program)`. Undeclared hosts
preserve the inherited environment. Client caller resolution follows component,
`PRAESIDIUM_CALLER`, `ASP_HANDLE`, then `tty`/`unknown`.

## 2. Discovery (class `discovery`)

A discovery operation lists every declared operation once, by name, with its input declaration. Agent tool surfaces are generated from the same list (semantics §6.1). The document write operation must appear in it.

## 3. Fence on writes (class `fence`)

- Every write presents a fence. Semantics §4.1 defines the cardo wire form as `args.target = {"fence": {"kind": "whole_document", "document_id", "session", "revision"}}`, or the node-scoped form in §3.1:
  - unknown keys and unknown kinds are refused (`invalid_target`);
  - `"current"` is for in-process callers only, and the wire refuses it (`fence_required`).
- A write is refused, **and nothing changes** (session, revision and nodes are compared before and after), when it has:
  - an old or future revision (`stale_revision`);
  - a session the document never had (`stale_session`);
  - another document's id;
  - no fence at all (a missing fence never means last-write-wins);
  - an argument the operation does not declare. Unknown input is refused strictly on every envelope.
- The session is a fence, not a credential.

### 3.1 Node-scoped fences, natural keys and rebuildable documents (ingest v1 §2)

These are built for the ingest runtime (`cardo-ingest-v1.md` §2) and carried by the cardo reference host. The `ingest` class grades them (ingest §12, §10 below).

- **Node-scoped fence.** `args.target = {"fence": {"kind": "node_scoped", "document_id", "session", "reads": [...]}}`. A read is `{"kind": "node", "id", "revision"}` (the node exists with that `updated_revision`) or `{"kind": "absent", "id"}`. Unknown keys and unknown read kinds (`key`, `children` and `all` are deferred) are refused with `invalid_target`.
  - A predicate that no longer holds refuses `stale_read`, and nothing changes. A stale session refuses `stale_session`, as for any fence.
  - Commits to other nodes do not make it stale. If the document moved between stage and commit, commit re-applies the batch to live state and re-runs the checks, and the receipt carries `"rebased": true`. The key is omitted when false. The receipt's `fence` is `"node_scoped"`.
  - Accepted for writes made of core or Rust-bound edits. An extension (worker) operation, undo and redo refuse it with `invalid_argument`, because their premise is the whole document.
- **Edit kinds.** A domain's edit batch may carry the kernel kinds `{"kind": "upsert", "type", "key": {field: value}, "payload", "domain"?}` and `{"kind": "remove_by_key", "type", "key"}` (semantics §2.11). On the reference host they go in `nonvisual.apply_batch`'s `edits`.
  - Upsert replaces the keyed node's payload and domain attributes and keeps its id, or creates the node with a minted id `<type>-<n>`. A created node is a root in every registered hierarchy. An identical upsert changes nothing. `remove_by_key` of an absent key does nothing. The receipt reports the created, touched and deleted ids.
  - The runtime's put-by-id edit for the ingest cursor node is not a wire kind.
- **Node-type declarations** may give `natural_key: [field]` (string, integer, enum or boolean fields of the payload or domain attributes) and `observation: true`. A type named `cardo.*` is reserved to cardo and refused on `registry.enable` and `registry.reload` (`activation_refused`, rule `reserved_name`).
- **`document.open`** accepts `rebuildable: true` and `durability: {"mode": "none"}`. `none` without `rebuildable` refuses `not_rebuildable`; `none` with a `source` refuses `invalid_argument`. A `none` document opens empty every time and cannot be saved (`save_mode`).
- **New refusal codes:**

  | Code | When |
  |---|---|
  | `stale_read` | a node-scoped read predicate does not hold |
  | `natural_key_conflict` | a commit would give two nodes of one type the same key |
  | `natural_key_mismatch` | an upsert's key names other fields than the declared key, or a payload/domain key field differs from it |
  | `natural_key_missing` | a node of a keyed type lacks a key field |
  | `natural_key_undeclared` | `upsert`/`remove_by_key` on a type without a natural key |
  | `not_rebuildable` | a rebuildable document would hold a type that is not `observation: true` (or `cardo.ingest_cursor`); or `none` durability without `rebuildable` |
  | `node_type_mismatch` | put-by-id names an existing node of another type (runtime-internal) |
  | `id_reissued` | a staged upsert minted an id that `ids.provision` issued before commit; stage again |

  An upsert of an undeclared type refuses `unknown_declaration`.

## 4. Revisions and history (class `revision`)

- A created document starts at the profile's created revision.
- A commit advances the revision by exactly one and carries its own receipt id. The readback then shows that revision and the committed nodes.
- Undo and redo each advance the revision by exactly one, never backwards, and restore the authored nodes verbatim.
- After a fresh edit, redo is refused (`history_unavailable`): the edit discarded the redo branch. Undo with nothing left to undo is refused the same way. Neither refusal changes anything.

## 5. Atomic batches (class `atomicity`)

A batch commits whole or not at all. The suite sends a batch whose second edit is invalid. The host must refuse it and leave the document unchanged, including the valid first edit.

## 6. Persistence and sessions (class `persistence`)

- Save writes cardo's doms file (semantics §8.1):
  - exactly the keys `{cardo_doms: 1, format, format_version: 1, document_id, revision, nodes}`;
  - nodes in id order, then a trailing newline;
  - `revision` is the **core** revision.
- Load restores the saved revision and nodes and mints a new session, whose token starts with `s-`. A write fenced by the session from before the load is refused as stale.
- A file with another `format_version`, another `cardo_doms` or another `format` is refused with the profile's `format_unsupported` code, and the open document is untouched.

## 7. Registry generation (class `generation`)

Disabling a provider removes its declarations from discovery. Enabling it again restores them. Each change answers a generation strictly higher than the one before it.

## 8. Deferred (not graded in v1)

| Contract item (T-08877 scope list) | Why it is deferred |
|---|---|
| Receipts that separate accepted / committed / persisted / replied; journal event naming | The Journal is deferred (semantics §12). v1 grades the commit receipt and the revision only. |
| Currentness fields on results | Semantics §9 gives currentness to cardo-execution, and the reference host has no evaluation surface on the wire. Arris's `result_not_current` is product behaviour for now. |
| The `key`, `children` and `all` read predicates | Deferred until a writer that contends needs them (ingest v1 §10). `node`, `absent`, upsert and rebuildable documents are built (§3.1). |
| Generation tags on each registration and result | v1 grades only the registry-wide generation (§7). |

## 9. Event subscription (cardo-proof)

`events.subscribe` takes optional `documents` and `kinds` arrays of strings. It must be the first request on a connection. A later subscribe gets `invalid_argument` and the connection continues. Unknown filter keys and unknown kinds get `invalid_argument`. The accepted kinds are `receipt`, `result.settled`, `ingest.settled`, and `ingest.source`.

Success returns `{id, ok:true, result:{cursor}}`, then the connection emits `{event:{cursor,kind,document_id?,...}}` lines from the runtime subscription. The body carries the runtime change fields, including `detail`, without narrowing ingest fields. `documents` drops an event only when it has a `document_id` outside the list. `kinds` drops events outside the list. Events without a document id pass the document filter, and `lag` always passes both filters. Every later request line, including pipelined lines, gets an in-order `connection_subscribed` refusal. Event and refusal lines are serialized on the socket.

The queue is bounded. On overflow the stream emits the events already queued, then `{event:{kind:"lag"}}`, and closes, even when no later change happens. There is no replay. On a separate request connection, `resync` takes no arguments and returns `{cursor,documents}` from one runtime snapshot. `documents` is keyed by document id. Each available entry has exactly the `document.inspect` result fields: `{document_id,session,revision,registry_generation,nodes}`. An unavailable entry has the same identity and revision fields, plus `error:{code,message,details}` in place of `nodes`; `document.inspect` refuses that document with the same error. The result contains no persistence or job fields. To recover, subscribe again, resync, then discard stream events at or before the resync cursor.

### 9.1 Ingest operations (cardo-proof, ingest v1 §3–§7)

`ingest.attach`, `ingest.detach`, `ingest.wake` and `ingest.status` are ordinary request lines with the shapes and results in `docs/cardo-runtime-v1.md` ("Ingest runtime"). They take no `args.target`: a fence refuses `invalid_target`, and an unknown argument refuses `invalid_input`. An attach that resets returns its reset receipt as `receipt`. Calling an ingest operation directly refuses `invalid_argument` (`fence_required` first if it carries `"current"`). Settled runs reach `events.subscribe` as `ingest.settled` events whose `detail` is the settled body. Source restarts and protocol violations reach it as `ingest.source`; `ingest.status` reports the nested source state, restart count, live pid, remaining backoff and last source error. A source gets config on its first stdin line; stdin stays open, and it must exit on EOF so a killed host leaves no watcher.

The reference host enables the toy provider `nvingest` with `source: {"entry":"nvingest_source"}`. With `source:true`, that watcher polls the file and emits `{"wake":{}}` on change; the cursor remains the authority for catch-up:

- `nvingest.tail`'s config is `{path, page_size?, pause_ms?}`. `pause_ms` (at most 400, below the call timeout) holds each call open, so a wake burst lands while a run is in flight. It tails an append-only file of JSON lines, `{"op": "upsert", "key", "value"?, "type"?}` or `{"op": "remove", "key", "type"?}`, into `nvingest.fact` observations: root, natural key `key`, payload `{key, value?}`, and domain `{source}`. `type` defaults to `nvingest.fact`; naming another type forces an `ingest_edit_refused`.
- The cursor is a byte offset. Bootstrap folds the file up to its end `C0` and lists the facts in key order. A listing split by `page_size` carries `{listing_after, then: C0}` and ends at `C0`. A cursor it cannot read, or past the end of the file, answers `{reset: true}`.

## 10. Product projections

A profile is the one home of its product's wire projection. The code map, the load-receipt keys, the revision offset and the cells are listed in `conformance/wire_suite.py` (`CardoProfile`, `ArrisProfile`). They are not restated here.

### cardo (the reference host)

The server is a library: `cardo_runtime::wire::bind(client, socket)` takes an already-composed owner `KernelClient` and binds the socket, and `WireServer::run()` serves it until the listener fails (dropping the server removes the socket file). A host may add `WireServer::with_current` (runtime v1), which fills in `"current"` for ops the product maps; it is not wire contract. Any host (cardo-proof, Foundry's kernel) composes its own runtime and calls it; the wire behaviour in this document is the library's. `cardo-proof serve --socket PATH` is a thin caller: it serves the nonvisual reference domain, plus the `nvext` and `nvingest` worker providers. Its codes are the runtime's own rule names. A committing command carries the core receipt as `"receipt"` (semantics §4.5). `document.inspect {document_id}` is the readback. The seven shared classes plus the cardo-only `ingest` class (ingest v1 §12, below) are its complete grade (`just conformance`: 8/8).

The `ingest` class (`CardoProfile.EXTRA`) runs named checks, one per §12 bullet: split bootstrap with an append mid-listing, with and without a source; reset vs resume; pipelined requests after subscribe; wake → commit with latency; burst coalescing; the scheduler tick with no wake; `ingest.wake` refusals; reload catch-up, with and without a live source; `none` rebuild; line removal; undeclared type; key conflict; coherent status mid-run; stream order; lag and recovery on a quiet host; source kill with no fact lost; and append → commit with no manual wake. `rebased: true` is recorded `unreachable_over_wire`, because the lane serializes an ingest run's stage and commit. Each run writes `var/ingest-e2e/<UTC timestamp>.json` (`--artifact-dir` overrides it) with every check's status and the recorded latencies: wake → commit, commit → subscriber event, and source wake → commit. They are recorded only; no threshold applies.

### arris (the kernel attach socket of `arris serve --kernel-socket`)

arris keeps the wire its Python client already speaks. The rules its profile encodes:

- **Wire revision = core revision + 1.** This is an arris projection note, not a cardo rule. A created arris document is wire revision 1 and core revision 0. Every commit, undo and redo advances both. The saved file carries the core revision, as every doms file does. The translation lives in one place, `arris-kernel-arris-domain/src/revision.rs`. cardo's own wire carries the core revision unchanged.
- **Guard refusals get legacy names.** cardo's guard rules come out under arris's closed error vocabulary, e.g. a stale revision is `revision_conflict`. `arris_document.rs::refusal` is the one mapping, and `ArrisProfile.codes` is the table the suite checks.
- **The fence is flat.** It is spelled as the fields `document_id`, `session_token` and `expected_revision` in the arguments. A missing token refuses `session_mismatch`.
- **Persisted format.** Arris natives are cardo doms files with `format: "arris"`, `format_version: 1`. Earlier `arris.prototype.document` v1–v10 natives are refused, and are read only by the standalone converter or an older build.
- The cells, each named in `ArrisProfile.CELLS`:
  - **wire is core + 1**, checked against the saved file;
  - **the load receipt has a fixed shape.** It always carries `edge_count`, `edges`, `unavailable_edge_requirements`, `surface_count` and `surfaces`, zero or empty when there are none;
  - **cross-kind duplicate ids are refused.** A wire behaviour change: a group and a style sharing an id refuse `edit_rejected/duplicate_node_id`, with a `fix`;
  - four load refusals that replaced envelope-only malformations:
    - `edit_rejected/missing_parent_group`;
    - `edit_rejected/unknown_owner`;
    - `invalid_argument/native_invalid` for a duplicate node id;
    - `invalid_argument/envelope_version_unsupported` with detail `{found_format, found_version, fix}`.

**Arris before T-08876.** The prior build accepted undeclared top-level arguments and still published trial operations. T-08876 makes the former refuse and removes the latter before its 14-cell grade.

## 10. Proving the suite can fail

`conformance/break_proxy.py --mode <class>` sits in front of a real host and breaks exactly one class; `cells` breaks the projection cells. Every class, run through its mode, goes red: the seven classes and `ingest` against the cardo reference host, and the cells against arris. `--mode ingest` eats `ingest.wake` (it answers a plausible ok without forwarding) and drops `ingest.settled` from subscribed streams. That turns wake_commit_latency, stream_order, burst, wake_over_wire, remove_line and undeclared_type red. The hosts themselves carry no breakage switch.
