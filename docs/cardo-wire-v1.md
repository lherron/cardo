# cardo wire contract v1

Status: approved by mable (EN-17232). This is the base wire contract: the envelope, the fence, revisions, atomic batches, persistence, registry generation and the product projections. `docs/cardo-wire-v2.md` holds everything added since. This page and its companion describe protocol 2; protocol 3 is `docs/cardo-wire-v3.md`, served beside it.

It builds on `docs/cardo-core-semantics-v1.md`, which is the authority on meaning. This document fixes only what a host has to show on a socket, so that a host written in any language can be graded against it.

It is kept separate from the semantics spec for two reasons. The semantics spec names the wire contract as out of its scope (§0), and every decision in it is ruled. The wire is a projection of those decisions, and it has two things the semantics do not: an error vocabulary, and one projection per product.

**The grader** is `conformance/wire_suite.py`. It uses only the Python standard library and talks to the host over a Unix socket, never through an in-process API. Each assertion class below is a function in it with the same name.

- **Targets.** `cardo` (cardo-proof), `cardo-ui`, `arris`, `foundry`, `aspd` and `praesidium`. `praesidium` is a read-only live suite (`conformance/praesidium_live.py`): it starts no host and has no red leg. The others are served targets, and every class runs against each of them.
- **Profiles.** A target's *profile* may rename operations and codes, and may encode the fence its own way. It never loosens an assertion. The only target-specific checks are the named projection cells.
- **N/A.** A class grades N/A, counted apart from green and red, where the suite derives that the target gives it nothing to grade: from the target's discovery (for example, no client write operation declared) or from what the suite can serve for it (wire v2 §0). One exception is declared and not derived: aspd's `query` and `replay`, which its `aspd_projection` cell grades over raspd's own rows.

```sh
just conformance        # cardo-proof and cardo-ui: the suite and its red leg (wire v2 §0), then the agent effect and program suites
just conformance-live   # other projects' installed kernels: aspd and praesidium
python3 conformance/wire_suite.py --target arris --socket PATH --workdir DIR   # a running arris serve
```

## 1. Transport and envelope (class `envelope`)

- The transport is a Unix socket carrying JSON Lines: one JSON object per line in each direction, one response per request; responses are in request order, except that the response to an operation whose discovery entry has `holds: true` may arrive after the responses to later requests (wire v2 §17).
- A request is `{"id", "op", "args"}`. `id` is any JSON value and is echoed verbatim. `args` defaults to `{}`. Optional top-level `client` (`<name>/<version>`) and `caller` attribute the request, including subscriptions. They never change admission or operation semantics. A request other than a subscribe may also carry a top-level `cause`, a JSON object (wire v2 §12). Missing names log `unknown`; a present caller outside `[A-Za-z0-9._:@/+-]{1,128}` logs `invalid` and is still served.
- A success is `{"id", "ok": true, "result"}`.
  - A command that committed may add `"receipt"` beside `result`. The operation's declared output stays in `result`, and the receipt stays outside it.
- A refusal is `{"id", "ok": false, "error": {"code", "message", "details"}}`, with exactly those three keys. `details` is an object.
- A line that is not a JSON object answers `malformed_request` with `id: null`, and the session continues. So does a request with a field other than `id`, `op`, `args`, `cause`, `client` or `caller`, a `cause` that is not an object, and a request without an `op`.
- An operation that no one declares is refused with the profile's `unknown_operation` code. It is never reported as a missing argument.

Runtime requests emit `rpc.request` JSON lines through the host's configured
runtime log sink. Admitted subscriptions emit `rpc.stream.open` and
`rpc.stream.close` with full duration, with no per-event log. Successful
`perf.snapshot` and `subscriptions.status` polls are sampled once per minute
per client, caller and operation; the next line carries the intervening
`suppressed` count. Failures always log. The independent effect listener uses
the same shape on stderr with listener `effect` (runtime uses `operation`).

Hosts declare their own caller before starting workers with
`cardo_runtime::declare_component("component-name")`. Cardo's worker and source
commands then replace inherited `PRAESIDIUM_CALLER` with that name. Other host
child launches use `cardo_runtime::component_command(program)`. Undeclared hosts
preserve the inherited environment. Client caller resolution follows component,
`PRAESIDIUM_CALLER`, `ASP_HANDLE`, then `tty`/`unknown`.

## 2. Discovery (class `discovery`)

A discovery operation lists every operation once, by name, with its input declaration, and the document write operation appears in it. Agent tool surfaces are generated from the same list (semantics §6.1). Wire v2 §1 owns the result's shape and the rest of the class's assertions.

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

`cardo-ingest-v1.md` §2 owns the semantics. This section fixes the wire shapes and refusal codes, which the cardo reference host carries. The `ingest` class grades them (§10).

- **Node-scoped fence.** `args.target = {"fence": {"kind": "node_scoped", "document_id", "session", "reads": [...]}}`. A read is `{"kind": "node", "id", "revision"}` (the node exists with that `updated_revision`) or `{"kind": "absent", "id"}`. Unknown keys and unknown read kinds (`key`, `children` and `all` are deferred) are refused with `invalid_target`.
  - A predicate that no longer holds refuses `stale_read`, and nothing changes. A stale session refuses `stale_session`, as for any fence.
  - Commits to other nodes do not make it stale. If the document moved between stage and commit, commit re-applies the batch to live state and re-runs the checks, and the receipt carries `"rebased": true`. The key is omitted when false. The receipt's `fence` is `"node_scoped"`.
  - Accepted for writes made of core or Rust-bound edits, including the generic node verbs (wire v2 §7). An extension (worker) operation, undo and redo refuse it with `invalid_argument`, because their premise is the whole document.
- **Edit kinds.** A domain's edit batch may carry the kernel kinds `{"kind": "upsert", "type", "key": {field: value}, "payload", "domain"?, "hierarchies"?}` and `{"kind": "remove_by_key", "type", "key"}` (semantics §2.11). On the reference host they go in `nonvisual.apply_batch`'s `edits`.
  - Upsert replaces the keyed node's payload and domain attributes and keeps its id, or creates the node with a minted id `<type>-<n>`. `hierarchies` is `{<hierarchy>: {"parent": <target> | null}}` and places the node under a parent named by type and natural key (ingest v1 §2.1); a created node is a root in every hierarchy it does not name. A target with no live node refuses `unknown_target`. An identical upsert changes nothing. `remove_by_key` of an absent key does nothing. The receipt reports the created, touched and deleted ids.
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
- On the reference host:
  - `document.open {document_id, history?, source?, durability, rebuildable?, ingest_only?}` answers the new document's fence. `durability` is `{"mode": "explicit_save", "path"?}`, `{"mode": "per_commit", "path"}` or `{"mode": "none"}` (§3.1); `ingest_only` is wire v2 §13's. A `source` with `explicit_save` and no `path` becomes the save path. It refuses `document_open` (already open), `format_required` (a `source` or `per_commit` on a host composed with no format) and `document_id_mismatch` (the file's id differs from the argument).
  - `document.save {document_id, path?}` answers `{document_id, path}` and remembers `path` as the document's save path.
  - `document.close {document_id}` answers `{document_id}`, or refuses `document_unknown`.
  - All three refuse a fence (`invalid_target`) and an unknown field (`invalid_input`).

## 7. Registry generation (class `generation`)

Disabling a provider removes its declarations from discovery. Enabling it again restores them. Each change answers a generation strictly higher than the one before it. On the reference host, `registry.enable` and `registry.reload` (a provider's declarations) and `registry.disable {provider}` take no fence (`invalid_target`) and answer `{generation}`.

## 8. Deferred (not built)

| Contract item | State |
|---|---|
| Receipts that separate accepted / committed / persisted / replied; journal event naming | Not built. The Journal is deferred (semantics §12). A receipt is the commit receipt; wire v2 §12 and §16 own what it and its event carry. |
| Currentness fields on results | Not built: no wire result carries them. Semantics §9 gives currentness to cardo-execution. Arris's `result_not_current` is product behaviour. |
| The `key`, `children` and `all` read predicates | Not built, until a writer that contends needs them (ingest v1 §10). `node` and `absent` are built (§3.1). |
| Generation tags on each registration | Not built. A receipt and each `document.inspect` and `resync` document carry `registry_generation`; the suite grades the registry-wide generation (§7). |

## 9. Event subscription

Wire v2 §3 owns `events.subscribe`, the event line, replay, `lag` and `resync`. The `ingest` class (§10) grades the stream on the reference host: pipelined requests after a subscribe, stream order, and lag and recovery.

### 9.1 Ingest operations (cardo-proof, ingest v1 §3–§7)

`ingest.attach`, `ingest.detach`, `ingest.wake` and `ingest.status` are ordinary request lines with the shapes and results in `cardo-ingest-v1.md` §3.2 (attach, detach), §4 (wake) and §7 (status, events). They take no `args.target`: a fence refuses `invalid_target`, and an unknown argument refuses `invalid_input`. An attach that resets returns its reset receipt's id as `receipt_id` in the result. Calling an ingest operation directly refuses `invalid_argument` (`fence_required` first if it carries `"current"`). Settled runs reach `events.subscribe` as `ingest.settled` events whose `detail` is the settled body. Source restarts and protocol violations reach it as `ingest.source`; `ingest.status` reports the nested source state, restart count, live pid, remaining backoff and last source error. A source gets config on its first stdin line; stdin stays open, and it must exit on EOF so a killed host leaves no watcher.

The reference host enables the toy provider `nvingest` with `source: {"entry":"nvingest_source"}`. With `source:true`, that watcher polls the file and emits `{"wake":{}}` on change; the cursor remains the authority for catch-up:

- `nvingest.tail`'s config is `{path, page_size?, pause_ms?}`. `pause_ms` (at most 400, below the call timeout) holds each call open, so a wake burst lands while a run is in flight. It tails an append-only file of JSON lines, `{"op": "upsert", "key", "value"?, "type"?}` or `{"op": "remove", "key", "type"?}`, into `nvingest.fact` observations: root, natural key `key`, payload `{key, value?}`, and domain `{source}`. `type` defaults to `nvingest.fact`; naming another type forces an `ingest_edit_refused`.
- The cursor is a byte offset. Bootstrap folds the file up to its end `C0` and lists the facts in key order. A listing split by `page_size` carries `{listing_after, then: C0}` and ends at `C0`. A cursor it cannot read, or past the end of the file, answers `{reset: true}`.

## 10. Product projections

A profile is the one home of its product's wire projection. The code map, the load-receipt keys, the revision offset and the cells are listed in `conformance/wire_suite.py` (`CardoProfile`, `ArrisProfile`). They are not restated here.

### cardo (the reference host)

The server is a library: `cardo_runtime::wire::bind(client, socket)` takes an already-composed owner `KernelClient` and binds the socket, and `WireServer::run()` serves it until the listener fails (dropping the server removes the socket file). A host may add `WireServer::with_current`, which fills in `"current"` for ops the product maps; it is not wire contract. `bind_routed` serves several owners on one socket (wire v2 §15). Any host (cardo-proof, Foundry's kernel) composes its own runtime and calls it; the wire behaviour in this document is the library's. `cardo-proof serve --socket PATH` is a thin caller: it serves the nonvisual reference domain, plus the `nvext` and `nvingest` worker providers and the attachable `wiresuite.terminal` probe type. Its other flags (`--routed`, `--ledger`, `--subscriptions`, `--clock`) compose what the wire v2 classes need. Its codes are the runtime's own rule names. A committing command carries the core receipt as `"receipt"` (semantics §4.5). `document.inspect {document_id}` is the readback. Its grade is the seven classes above, the cardo-only `ingest` class (ingest v1 §12, below) and the wire v2 classes (wire v2 §0).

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

## 11. Proving the suite can fail

`conformance/break_proxy.py --mode <class>` sits in front of a real host and breaks exactly one class; `cells` breaks the projection cells. `wire_suite.py --prove-red`, which `just conformance` runs, proves each class red behind its mode: this document's `envelope`, `fence`, `revision`, `atomicity`, `persistence` and `generation`, `ingest` on the reference host, and the wire v2 classes (wire v2 §0). The client-write classes are skipped where the target declares no client write operation. Only `cells`, against arris, is run by hand. `--mode ingest` eats `ingest.wake` (it answers a plausible ok without forwarding) and drops `ingest.settled` from subscribed streams. That turns wake_commit_latency, stream_order, burst, wake_over_wire, remove_line and undeclared_type red. The hosts themselves carry no breakage switch.
