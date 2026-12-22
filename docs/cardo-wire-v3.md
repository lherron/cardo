# cardo wire, protocol 3

This page is the whole wire for protocol 3: what a client sends to a kernel over a socket, and what the kernel answers. It is enough to write a client or a server in any language.

It fixes only what is visible on the socket. [`cardo-core-semantics-v1.md`](cardo-core-semantics-v1.md) is the authority on what fences, commits, the registry, history, receipts and persistence mean. [`cardo-ingest-v1.md`](cardo-ingest-v1.md), [`cardo-projections-v1.md`](cardo-projections-v1.md) and [`cardo-subscriptions-v1.md`](cardo-subscriptions-v1.md) own the semantics of ingest, projections and ledger sources, and this page owns their wire shapes. [`cardo-lattice-v1.md`](cardo-lattice-v1.md) §1 is the vocabulary; "lattice" below means that document.

The reference hosts are `cardo-proof`, a test domain, and `cardo-ui`, the UI graph (§31). Both serve protocol 3, and no other version is served.

**Versions.** The current version is **3.12**. Within protocol 3, names, codes and schemas are only added.

- A client ignores response members it does not know.
- An older kernel may refuse a request or declaration member that is newer than it is.
- The prose of a description (of an operation, type, error or guide) may change at any minor version. Code generated from discovery must not depend on it.

Members added by each minor version:

| Minor | Members and behavior | Contract |
|---|---|---|
| 3.1 | `metadata` objects on providers and types. Provider `checks: [{name}]`, named value predicates. Type `validate: true`. Refusal `check_missing`. | §4.5; lattice §3.13–§3.15 |
| 3.2 | Request member `target`, which keeps the fence apart from an operation input that is also named `target`. A fence in `args.target` is still accepted where `target` is not an input. | §1, §5, §7.1 |
| 3.3 | `graph.open.initial`: open a graph from a complete document sent inline. It excludes `source`. | §8 |
| 3.4 | Map schema member `nullable_values`, false by default. True admits null entries, which are distinct from absent keys. | §4 |
| 3.5 | Persistence facts on each graph, lock handoff on save, guarded close, and replacement of an open graph under the same id. | §8.1 |
| 3.6 | An optional whole-graph fence on `graph.save`, for save, save-as and copy. | §8.2 |
| 3.7 | `history: {undo_depth, redo_depth}` on graph readbacks and on the snapshots given to a module's graph handlers. | §6.1 |
| 3.8 | Operation `errors: [{code, description}]` in declarations and discovery. Refusals `operation_unimplemented`, `command_template_invalid`, `command_var_unknown`, `command_executable_relative`, `command_graph_operation`, `definition_mismatch`, `command_output_invalid` and `command_failed`. | §4; lattice §3.5.1 |
| 3.9 | Request member `credential`. Refusal `credential_unknown`. | §1.2 |
| 3.10 | `modules` and `modules_failed` in `kernel.status`, and `modules` in the `record` it answers. Rows have the shape of `dirs` and `dirs_failed` rows. A module whose last hot edit was refused while its earlier version still serves stays under `modules`, with its serving state and `refused_edit: {code, message, violations, at}`. `modules_failed` lists only refused modules that serve nothing. `dirs` and `dirs_failed` keep their own split. | lattice §9 |
| 3.11 | `module: "<name>"` on a provider in discovery and on each operation a module provides: its interface operations, its command bindings, and its programs' operations, an entry program's included. It is absent for built-ins and for providers compiled into a kernel. Provider names do not change. A module's `kernel.status` row lists every operation it provides. `registry.discover` takes `module` beside `card: true`. The owner card is grouped by module, and the kernel's lifecycle operations are on the base card. | §4.1, §4.2 |
| 3.12 | `build` in the registry record and in `kernel.status`'s `record`. `version` on `modules`, `modules_failed` and `dirs` rows, and on the registry record's `dirs` rows. Each is null when it is not known. | lattice §4, §10 |

## A worked exchange

This exchange is real output from the reference host. Build and start it from the repository root:

```sh
cargo build -p cardo-proof
export CARDO_PROOF_PYTHON="$(command -v python3)"
export CARDO_PROOF_PACKAGE_DIR="$PWD/crates/cardo-execution/python"
target/debug/cardo-proof serve --socket /tmp/cardo.sock --root /tmp/cardo-root
```

Then connect to `/tmp/cardo.sock` and send one JSON object per line. `printf '{"id":1,"op":"owner.list"}\n' | nc -U /tmp/cardo.sock` sends one. Below, `>` marks a line the client sends and `<` the line the kernel answers. The markers are not on the wire.

**Discover.** The client asks which owners the kernel serves, then reads the declaration of one node type. `registry.discover` with no arguments answers the whole catalogue (§4).

```text
> {"id": 1, "op": "owner.list"}
< {"id":1,"ok":true,"result":{"default":"proof","owners":[{"name":"proof","started":true}]}}
> {"id": 2, "op": "registry.discover", "args": {"type": "metric"}}
< {"generation":5,"id":2,"ok":true,"result":{"generation":5,"node_type":{"address_fields":[],"capabilities":[],"description":"A nonvisual metric record.","edits":"generic","family":null,"hints":{},"live_until":null,"name":"metric","natural_key":[],"observation":false,"parents":{},"payload":{"fields":{"value":{"description":"The record's value, any JSON; absent when unset.","kind":"json"}},"kind":"object"},"ports":{},"provider":"nonvisual","root":true,"schema_version":1}}}
```

`edits: "generic"` means the built-in `node.*` operations may write this type (§14).

**Open a graph and read it.** The read returns rows and the fence they were read at.

```text
> {"id": 3, "op": "graph.open", "args": {"graph": "notes", "durability": {"mode": "explicit_save"}}}
< {"generation":5,"id":3,"ok":true,"result":{"graph":"notes","kind":"whole_graph","revision":0,"session":"s-18f371adccbb0b78-130a8-0"}}
> {"id": 4, "op": "graph.query", "args": {"graph": "notes", "type": "metric"}}
< {"generation":5,"id":4,"ok":true,"result":{"cursor":4,"fence":{"graph":"notes","kind":"whole_graph","revision":0,"session":"s-18f371adccbb0b78-130a8-0"},"next":null,"rows":[]}}
```

**Write.** The client sends that fence back unchanged as `target.fence`. The answer carries a receipt.

```text
> {"id": 5, "op": "node.set", "target": {"fence": {"graph": "notes", "kind": "whole_graph", "revision": 0, "session": "s-18f371adccbb0b78-130a8-0"}}, "args": {"graph": "notes", "id": "m1", "type": "metric", "payload": {"value": 3}}}
< {"generation":5,"id":5,"ok":true,"receipt":{"client_role":"runtime","created":["m1"],"deleted":[],"fence":"whole_graph","graph":"notes","kind":"commit","operation":"node.set","receipt_id":"rcp-1","redo_branch_discarded":0,"redo_depth":0,"registry_generation":5,"revision_after":1,"revision_before":0,"session":"s-18f371adccbb0b78-130a8-0","touched":[],"undo_depth":1},"result":{"client_role":"runtime","created":["m1"],"deleted":[],"fence":"whole_graph","graph":"notes","kind":"commit","operation":"node.set","receipt_id":"rcp-1","redo_branch_discarded":0,"redo_depth":0,"registry_generation":5,"revision_after":1,"revision_before":0,"session":"s-18f371adccbb0b78-130a8-0","touched":[],"undo_depth":1}}
```

A `node.*` operation's result is its receipt, so the same object appears twice.

**A stale write is refused.** The graph is now at revision 1. A second write with the old fence changes nothing, and the refusal says what to do.

```text
> {"id": 6, "op": "node.set", "target": {"fence": {"graph": "notes", "kind": "whole_graph", "revision": 0, "session": "s-18f371adccbb0b78-130a8-0"}}, "args": {"graph": "notes", "id": "m1", "type": "metric", "payload": {"value": 4}}}
< {"error":{"code":"stale_revision","details":{"violations":[{"fix":"present revision 1 from a fresh read of the graph","message":"Graph \"notes\": the fence names revision 0; the graph is at 1.","path":"target.fence.revision","rule":"stale_revision"}]},"message":"Graph \"notes\": the fence names revision 0; the graph is at 1."},"generation":5,"id":6,"ok":false}
```

**Read again.** The new fence is at revision 1, and the next write uses it.

```text
> {"id": 7, "op": "graph.query", "args": {"graph": "notes", "type": "metric"}}
< {"generation":5,"id":7,"ok":true,"result":{"cursor":11,"fence":{"graph":"notes","kind":"whole_graph","revision":1,"session":"s-18f371adccbb0b78-130a8-0"},"next":null,"rows":[{"domain":{},"id":"m1","links":{},"payload":{"value":3},"revision":1,"type":"metric"}]}}
> {"id": 8, "op": "session.shutdown"}
< {"id":8,"ok":true,"result":{"detached":true}}
```

## 0. Grading

`conformance/wire_suite.py` grades a kernel. It uses only the Python standard library and talks to the kernel over its socket, never through an in-process API. Four classes are in `conformance/discovery_suite.py` and one is in `conformance/long_suite.py`. Each class is a function that checks the section named beside it. That function is the full list of what the class asserts.

```sh
just conformance    # every class green, and every break below red, on both reference hosts
python3 conformance/wire_suite.py --target cardo --socket PATH --workdir DIR
python3 conformance/discovery_suite.py --target cardo --socket PATH --workdir DIR
```

- **Targets.** `cardo` is `cardo-proof serve --routed`. `cardo-ui` is the `cardo-ui` kernel. `live` is any running kernel, read-only (`just conformance-live PATH`). `--class NAME` runs one class.
- **Several hosts.** `--socket` repeats. The classes then spread over several hosts of one build and one set of flags, one class at a time per host, with `discovery` last. Each socket needs a directory of its own.
- **Profiles.** Cardo keeps the reference profiles. A product keeps its own profile and fixtures, and passes them with `--profile FILE`.
- **N/A.** A class is N/A, counted apart from green and red, when the target gives it nothing to grade. The suite derives this from the target's discovery and from what the profile can serve.
  - A client write operation is a `command` with `effect: write` and `fences_on: graph` from a provider other than `cardo`. A kernel that declares none is N/A for `fence`, `revision`, `atomicity`, `persistence` and `refusal_detail`. The report line is `N/A <target> <class>: no client write op declared`.
  - Built-ins and ingest operations are not a client write surface. No kernel needs to add one for the suite's sake.
- **Red proofs.** `--prove-red` runs each class that has a break mode against a kernel that is broken in that way, and requires the class to fail on its own claim. A crash does not count. A class that is N/A on a target has no red proof there.
  - Most breaks are modes of `conformance/break_proxy.py`, a proxy in front of the served kernel. Those marked *host* are inside the kernel (§20).
  - `wire_suite.py` and `discovery_suite.py` write `<log-dir>/<class>.red.log`, or `<class>.<mode>.red.log` for a class with several modes, as `{class, break_mode, went_red, claim, at, failure}`. `just conformance` leaves them under `var/wire-red/v3`.

| class | section | break mode(s) | what the break does |
|---|---|---|---|
| `envelope` | §1 | `envelope` | answers an unparseable line with id `"0"`, not `null` |
| `owners` | §2 | `owners` | strips `owner` from every request |
| `routing` | §3 | `routing`, `unowned_detach` | swallows the fixture's retirement; refuses `session.shutdown` with `owner_required` |
| `discovery` | §4 | `discovery`, `discovery_errors` | drops the write operation and empties `node_types`; drops `malformed_request` from `errors` |
| `undescribed_argument` | §4.3 | `undescribed` | answers that refusal as a success |
| `examples` | §4.3 | `example` | answers that refusal as a success |
| `narrow_reads` | §4.1 | `narrow` | forwards every discovery read as `{}` |
| `card` | §4.2 | `card_budget` | pads every card past its budget |
| `fence` | §5 | `fence` | answers a stale-fence refusal as a success |
| `revision` | §6 | `revision` | reports a commit one revision too far |
| `atomicity` | §7 | `atomicity` | commits the first edit of a refused batch |
| `batch` | §7.1 | `batch_partial`, `batch_blind` | lands the calls before the refused one; reverses every batch's calls |
| `persistence` | §8 | `persistence` | changes a saved file's revision |
| `generation` | §9 | `generation` | answers every registry change with generation 1 |
| `query` | §10 | `query` | drops every `diff` line |
| `replay` | §11 | `replay`, `read_settlement_value` | answers every subscribe with `after` with `lag`; gives a settled read a `value` of null |
| `restart` | §12 | `restart` | strips `incarnation` from every subscribe |
| `durable` | §13 | `durable` | answers every ledger subscribe with `after` with `lag` |
| `node_verbs` | §14 | `node_verbs` | answers `edit_refused` as a success |
| `refusal_detail` | §15 | `refusal_detail` | blanks every `details` |
| `refusal_shape` | §15 | none | |
| `idempotency` | §16 | `idempotency` | strips the declared key field from requests |
| `subscriptions` | §17 | `subscriptions` | drops dormant entries and their fences |
| `cause` | §18 | `cause` | strips every cause in both directions |
| `ingest` | §19 | `ingest` | swallows `ingest.wake` and drops `ingest.settled` |
| `ingest_ledger` | §20 | `drop_cursor_write` | drops an ingest run's cursor write |
| `rebuild_live` | §21 | `skip_sweep` (host), `no_resync`, `snapshot_pages` (host) | each fails one leg of §21 |
| `bootstrapping` | §22 | `more_means_caught_up` (host) | clears the flag on `more: false` |
| `keyed_one_batch` | §23 | none | |
| `keyed_unknown_target` | §24 | none | |
| `keyed_cascade` | §25 | none | |
| `keyed_relink` | §26 | none | |
| `perf` | §27 | `no_span` (host) | records no spans |
| `long_operations` | §28.1 | `long_serial`, `long_timeout_restarts_handler`, `long_cancel_leaves_process` (host) | each breaks one lifecycle or ordering rule of §28.1 |
| `held_answers` | §28 | `held` | withholds later requests until the held answer has passed |
| `resources` | §29 | `resources` | drops the window from `descriptor.target` |

On a kernel whose graph accepts only ingest, `batch` runs behind `batch_readonly` instead of its two modes. `ingest` is the reference host's own class and is not run on `cardo-ui`. `perf` has no red proof on `cardo-ui`.

## 1. Transport and envelope (class `envelope`)

**Lines.** The transport is a Unix socket carrying JSON Lines: one JSON object per line in each direction.

- Each request gets one response. Responses come in request order, except that the response to an operation declared `holds: true` may come after the responses to later requests (§28).
- A blank line is skipped and gets no answer.
- If the owner is lost during a call, the kernel closes the connection with no response.

**A request** is `{"id", "op", "args"}`. `id` is any JSON value and is echoed verbatim. `args` defaults to `{}`. The optional members are:

| member | value | meaning |
|---|---|---|
| `target` | `{"fence": {...}}` | the fence of this request (since 3.2; §5), apart from the operation's inputs in `args` |
| `owner` | non-empty string | the owner addressed (§2) |
| `caller` | any JSON value | who is calling |
| `client` | string, `<name>/<version>` by convention | the calling program, for logs only |
| `cause` | JSON object | why, on any request but a subscribe (§18) |
| `credential` | string | a module's credential (since 3.9; §1.2) |

- `caller` is opaque. Cardo does not interpret it or enforce authority with it. The host may replace it through its Caller opening ([`cardo-app-guide.md`](cardo-app-guide.md)), and handlers and `call.started` get the admitted value. A product's own code may act on it.
- `client` never changes admission or what an operation does.

**A success** is `{"id", "ok": true, "result"}`, plus:

- `generation`, the registry generation, when the request reached an owner (§9);
- `receipt`, when a command committed. The operation's declared output stays in `result`. The built-ins `node.*`, `graph.undo` and `graph.redo` answer the receipt itself as `result` too;
- `fence`, on a provider's graph read (§4.4).

**A refusal** is `{"id", "ok": false, "error": {"code", "message", "details"}}`, with exactly those three keys in `error`, plus `generation` when the request reached an owner. `details` is an object, and §15 says what it holds.

**Malformed requests** refuse `malformed_request`, and the session continues:

- a line that is not a JSON object or not UTF-8, with `id: null`;
- any member other than those above;
- a `cause` that is not an object, an `owner` that is not a non-empty string, or a `credential` that is not a string;
- a missing `op`, or one that is not a string.

**Unknown names.** An operation no one declares refuses `unknown_operation`, whatever its arguments. Spellings from protocol 2 are refused, not translated: operations `document.*` and `owner.select` refuse `unknown_operation`; the argument `document_id` refuses `invalid_input` on an owner's operations; the fence kind `whole_document` refuses `invalid_target`; `events.subscribe {documents}` refuses `invalid_argument`; and an operation declared with `fences: "document"` refuses `invalid_input` at `registry.enable` and `registry.reload`.

**The first request.** A subscribe must be the first request on its connection (§10, §11). `owner.list`, a host operation (§3), a blank line, `owner_required` and `owner_unknown` do not use up the first request. Any other request does, a malformed one included.

**Logs.** A kernel writes one JSON line per request, `rpc.request`, to its host's log sink.

- `op` is the name the client sent. A missing `client` or `caller` logs `unknown`. A `caller` that is not a string matching `[A-Za-z0-9._:@/+-]{1,128}` logs `invalid`, and the request is still served.
- An admitted subscription logs `rpc.stream.open` and `rpc.stream.close`, the latter with the stream's full duration. Its events are not logged one by one.
- Successful `perf.snapshot` and `subscriptions.status` calls are logged at most once a minute per client, caller and operation. The next line carries the `suppressed` count. Failures are always logged.

**File descriptors.** A server that runs out keeps its open connections and accepts again when a descriptor frees. Until then new connections wait unanswered, except that macOS closes the one whose accept failed. It logs `rpc.accept_waiting` at `warn`, at most every ten seconds. `App::run` raises the process's soft open-file limit at start, up to 65536 within the hard limit, and logs `open_file_limit.raised`. Child processes inherit it.

**Naming the caller.**

- A client library that is given no caller resolves one, in this order: the component the process declared (Rust only), `CARDO_CALLER`, `PRAESIDIUM_CALLER`, `ASP_HANDLE`, then `tty` or `unknown`. It passes over an environment value that the log would call `invalid`. This holds for the `cardo` CLI, `cardo_client` and Python's `cardo.live.Client`. Set `CARDO_CALLER` to name your own program; the other two variables are older names.
- A Rust host declares its component with `cardo_runtime::declare_component("component-name")` before it starts workers.
- A child process that cardo starts gets its caller in `PRAESIDIUM_CALLER`: the host's component, or with none, the caller the host itself was started with. It never inherits `CARDO_CALLER`, which a program that knows only the older name could not override. A host starts its other children with `cardo_runtime::component_command(program)` for the same effect.

### 1.2 Module credentials

A kernel that hosts modules may issue an opaque string `credential` to each handler worker, long-call process and program it starts.

- **Delivery.** The launch configuration carries the credential and the module's public identity, `{module, metadata}`, from its manifest. The environment carries neither the credential nor an instruction to forward it.
- **Use.** A client opened from that configuration sends the credential on every request to the socket named in the same configuration. Other clients omit it and are admitted as ordinary callers.
- **Check.** The kernel resolves a presented credential before dispatch on every path, including discovery, `owner.list`, graph watches and ledger follows. It refuses `credential_unknown` when no running process matches. A kernel with no module host refuses every credential.
- **Identity.** The identity comes from the issuing host's manifest, and caller admission can use it. With no Caller opening it replaces the request's `caller`. A `caller` label cannot select a module identity.
- **Log.** A request whose credential resolved logs `caller: "module:<name>"` and a `module` field. Only a resolved credential sets that field, so a client that labels itself `module:x` can be told apart.
- **Lifetime.** A credential expires when its process stops, and a restart gets a new one. It is valid only on the issuing kernel's own socket.
- **Secrecy.** Forwarded requests, logs, discovery, status, refusals, receipts and call records omit it. A provider receives the caller the kernel admitted, not the credential.

A kernel older than 3.9 refuses the member with `malformed_request`. See [lattice §9.6](cardo-lattice-v1.md#96-the-module-host).

## 2. Owners are named on every request (class `owners`)

A kernel serves one owner or several. An owner is one thread inside a kernel that owns a set of graphs. Graph names are unique within an owner, not within a kernel. Nothing is selected per connection: each request names its owner, and a disconnect loses nothing.

- **Routing.** A request with `owner` goes to that owner. A request without one goes to the default owner. With no default, it refuses `owner_required`. A name the kernel does not list refuses `owner_unknown`. Both refusals carry `details: {owners: [<live names>], violations: [{path: "owner", rule: <code>, message, fix}]}`, and the fix names an owner to send.
- **`owner.list {}`** needs no owner. It answers `{owners: [{name, started, attached?}], default: <name or null>}`. `attached` holds the router's own presence labels, and is omitted when the router reports none. Any argument refuses `invalid_argument`. It is answered on a subscribed connection too. It is not listed in discovery.
- **Discovery** describes the owner the request reaches (§4). With no owner named and no default, a `cardo-app` kernel answers from one immutable catalogue shared by the whole kernel, whether it has no owners or several. Those answers contain no owner's graph, fence or jobs, and their history for `since` is separate from any named owner's. It never picks an owner to stand in for the kernel. A router built without that hook refuses `owner_required`.
- **Subscriptions** carry `owner` once, on the subscribe, and stay with that owner for their life (§11).
- **`session.shutdown`** needs no owner. It answers `{detached: true}` and closes the connection. Calls still held on the connection are cancelled and not answered.
- **Isolation.** An owner's graphs, discovery, resync, subscriptions, queries, operations, fences, rings, incarnation and receipts are its own. No cursor is translated between owners. A fence from one owner is refused by another exactly as a foreign fence is (§5).
- **One owner.** `cardo_runtime::wire3::bind(client, owner, socket)` names its single owner, which is also the default. The reference hosts name theirs `proof` and `ui`.

The class serves its own `cardo-proof serve --routed` hosts (owners `a` and `b`, default `a`), one of them with `--no-default`. It is N/A on other targets.

## 3. Router composition (class `routing`)

This section is for a Rust host that serves several owners on one socket. It composes them with `cardo_runtime::wire3::bind_routed(router, socket)`, which returns a `WireServer`. `server.routed_handle()` returns that server's cloneable `RoutedHandle`. The router implements `cardo_runtime::wire::OwnerRouter` (`Send + Sync + 'static`):

- **`list() -> Vec<OwnerInfo>`**, where `OwnerInfo` is `{name, started, attached?}`. Names are stable, unique addresses within the router.
- **`default() -> Option<String>`**.
- **`select(name, client, conn) -> Result<KernelClient, Refusal>`** resolves an owner for a request on connection `conn`, and may start it. The wire calls it with `client: None` for each request to an owner the router lists. A refusal's own `details` members reach the client, with violations completed as §15 says.
- **`release(conn)`** is called when the connection ends.
- **`current(name)`** and **`ledger_sources(name)`** are the per-owner forms of `WireServer::with_current` and `with_ledger_sources` (§30).

**Host operations** are the router's own: `provider_name()`, `host_operations() -> Vec<OperationDeclaration>` and `host_op(conn, name, args) -> Result<Value, Refusal>`.

- The router answers them whether or not the request names an owner. They take no fence (`invalid_argument`). Discovery lists them under the router's provider name.
- `host_provider(name)` names the provider for one operation, `provider_name()` by default. So one router can serve operations of several providers, such as `cardo-app`'s `kernel.*` and an app's own unfenced handlers.
- A host operation that collides with a built-in or with another host operation refuses at bind, `duplicate_operation`. One that declares `holds: true` refuses at bind, `holds_host`.
- A collision with an owner's operation refuses `duplicate_operation` on discovery and on calls that reach that owner, and no ambiguous catalogue is published. It is checked against the owner's current registry generation.
- `host_answered(conn, name)` is called once, after a successful answer has been written. It is for an operation whose effect must follow its answer, such as `kernel.stop`.

**Retirement.** The host retires an owner with `RoutedHandle::retire(name)`. A client cannot.

- Every subscription bound to the owner ends. The stream may deliver that owner's last lines, then sends `{"event": {"kind": "closed"}}`. The connection then takes requests again and may subscribe again.
- From then on, a request naming the owner refuses `owner_unknown`, and a request with no owner never falls back to it, until the router lists the name again. That announces a new owner. The router must stop listing the name for retirement to hold.
- Other owners are untouched. `retire` is idempotent.

**Host shutdown composition.** A `cardo-app` kernel ([`cardo-app-guide.md`](cardo-app-guide.md) §3.1) stops on SIGTERM, SIGINT, `kernel.stop` or a failure. Under one watchdog it stops and joins the wire, stops its services in reverse order, stops and joins the owner, and removes its registry record. A stop caused by a failure keeps the record, with state `failed`. A host that composes the parts itself drives the same steps with `cardo_app::parts::Wire::stop` and `join`, `Kernel::shutdown` and `cardo_app::process::watchdog`.

The class runs on `cardo-proof serve --routed`, whose router declares `routed.inventory`, `routed.retire {name}` and `routed.revive {name}` for it. It is N/A on other targets.

## 4. Discovery (class `discovery`)

`registry.discover` describes the owner the request reaches, with the router's host operations merged in. It takes `{}` or one narrow read (§4.1), and no fence (`invalid_argument`). With `{}` it answers one object. This one is real, cut to one entry per list and one hierarchy added from `cardo-ui`:

```json
{
  "protocol": {"major": 3, "minor": 12},
  "generation": 5,
  "fence_kinds": ["whole_graph", "node_scoped"],
  "ring": {"bytes": 33554432, "class": "live", "events": 4096, "per": "graph"},
  "batch_seconds_max": 30,
  "providers": [
    {"name": "cardo", "version": "1"},
    {"name": "nonvisual", "version": "0.1.0"}
  ],
  "operations": [
    {"name": "nonvisual.inspect", "provider": "nonvisual", "kind": "command", "fences_on": "graph", "effect": "read", "description": "Read every record in the graph.", "examples": [{"args": {}, "note": "every record"}], "holds": false, "idempotency": null, "input": {"fields": {}, "kind": "object"}, "long": false, "output": {"fields": {"records": {"description": "Every record, in id order.", "items": {"description": "One record.", "fields": {"family": {"description": "The record's family, which is its node type.", "kind": "enum", "values": ["metric", "ledger", "signal", "memo"]}, "id": {"description": "The record's node id.", "kind": "string", "nonblank": true}, "value": {"description": "The record's value, any JSON; absent when unset.", "kind": "json"}}, "kind": "object", "required": ["id", "family"]}, "kind": "array"}}, "kind": "object", "required": ["records"]}, "replaces": [], "reports_catch_up": false, "timeout": null}
  ],
  "node_types": [
    {"name": "metric", "provider": "nonvisual", "description": "A nonvisual metric record.", "address_fields": [], "capabilities": [], "edits": "generic", "family": null, "hints": {}, "live_until": null, "natural_key": [], "observation": false, "parents": {}, "payload": {"fields": {"value": {"description": "The record's value, any JSON; absent when unset.", "kind": "json"}}, "kind": "object"}, "ports": {}, "root": true, "schema_version": 1}
  ],
  "node_families": [
    {"name": "nvingest.fact", "provider": "nvingest", "domain_attributes": {"fields": {"source": {"kind": "string", "nonblank": true}}, "kind": "object", "required": ["source"]}}
  ],
  "hierarchies": [
    {"name": "tree", "provider": "ui", "on_delete": "cascade", "ordered": true, "sort_key": "authored"}
  ],
  "edit_kinds": [
    {"name": "nonvisual.remove", "provider": "nonvisual", "description": "Delete a record.", "schema": {"fields": {"id": {"description": "The record's node id.", "kind": "string", "nonblank": true}}, "kind": "object", "required": ["id"]}}
  ],
  "errors": [
    {"code": "stale_revision", "provider": "cardo", "description": "the fence's revision is not the graph's"}
  ],
  "feeds": [],
  "sources": [
    {"name": "kernel", "durability": "ring", "retention": {"bytes": 33554432, "class": "live", "events": 4096, "per": "graph"}}
  ],
  "subscriptions": [
    {"class": "live", "count": 0}
  ]
}
```

**The whole object**

- `protocol` is the protocol's version. A minor version adds operations, optional fields and error codes. A major version changes or removes them.
- `generation` is the registry generation, the number `registry.*` answers (§9).
- `fence_kinds` is a non-empty subset of `whole_graph` and `node_scoped` (§5).
- `ring` is the bound on the owner's event ring (§11): positive `events` and `bytes`, `class: "live"`, and `per`. `per: "graph"` means each graph's lane is bounded on its own. `per` absent or `"kernel"` means one shared ring.
- `batch_seconds_max` is the deadline of one batch, in whole seconds (§7.1).
- `feeds` lists feeds from other kernels ([below](#kernel-source-discovery-lattice-71)). `sources` (§13) lists what a client can follow. `subscriptions` (§17) is absent where the kernel has no subscription registry.
- `providers` entries are `{name, version}`, with `metadata` (§4.5) and `module` when there are any. The base provider `cardo` is listed like any other, and so are its declarations, such as the node type `cardo.ingest_cursor`.
- Lists are sorted by `name`, and `errors` by `code`. Each entry of `operations`, `node_types`, `node_families`, `hierarchies`, `edit_kinds` and `errors` names its `provider`.

**An operation**

- `operations` lists every operation the owner answers. Built-ins are listed under provider `cardo`. `resource.attach` is listed only where a node type is attachable (§29), and `subscriptions.status` only where the kernel has a subscription registry (§17).
- No provider may rename, alias or shadow a built-in.
- `kind` is `command` or `ingest`. Every built-in is a `command`.
- `effect` is `read` or `write`. A declaration that does not say is `write`.
- `fences_on` is `graph` or `none`: a kind, not an id. A declaration that does not say is `graph`.
  - `graph` means the operation is addressed to a graph. A write presents a fence on it, and a read names it as `graph` in its arguments.
  - `none` means the operation is addressed to the owner alone and takes no fence. A fence refuses `invalid_target` or, on `registry.discover`, `resync`, `perf.snapshot`, `events.subscribe` and host operations, `invalid_argument`.
- An operation that a provider declares needs a fence exactly when `fences_on == graph && effect == write && kind != ingest`. Built-ins follow this table:

  | built-in | fences_on | effect | fence |
  |---|---|---|---|
  | `graph.open`, `graph.close` | `graph` | `write` | none: a fence refuses `invalid_target` |
  | `graph.save` | `graph` | `write` | optional, whole-graph (since 3.6, §8.2) |
  | `graph.inspect`, `graph.query` | `graph` | `read` | none |
  | `graph.undo`, `graph.redo`, `ids.provision`, `graph.batch` | `graph` | `write` | required |
  | `node.set`, `node.patch`, `node.link`, `node.unlink`, `node.remove` (§14) | `graph` | `write` | required |
  | `ingest.attach`, `ingest.detach`, `ingest.wake` (§19) | `graph` | `write` | none: a fence refuses `invalid_target` |
  | `resource.attach` (§29) | `graph` | `read` | none: a fence refuses `invalid_target` |
  | `registry.enable`, `registry.disable`, `registry.reload` | `none` | `write` | none |
  | `registry.discover`, `resync`, `events.subscribe`, `query.subscribe`, `session.shutdown` | `none` | `read` | none |
  | `ingest.status`, `perf.snapshot`, `subscriptions.status` | `none` | `read` | none |

- A built-in that takes no fence names its graph as `graph` in its arguments. `graph` at the top of any operation's arguments is cardo's address for the graph, so a provider must not declare a top-level input field named `graph`.
- `input` and `output` are schemas. A built-in's `input` is a closed `object` schema. `durability` and `history` on `graph.open` are declared `{"kind": "json"}`, with their shape in `description`.
- `idempotency` (§16), `reports_catch_up` (§22) and `holds` (§28) are on every entry. `long`, `timeout` (§28.1) and `replaces` are on every entry that is not a built-in.
- `replaces: [old.operation, ...]` lists retired names. A call to a missing operation refuses `unknown_operation`, and when a declared operation lists that name in `replaces`, the fix names the successor. A replaced name that is still live, or that has two successors, refuses `activation_refused`.
- `examples` is `[{args, note?}]`, `[]` when there are none (§4.3). Built-ins have none.
- `errors: [{code, description}]` (since 3.8) lists refusal codes the operation says it may return. It is absent when it declares none.
- There is no hint for command lines. A client builds its commands from the schema alone.

**Node types and other declarations**

- `description` is an optional string on an operation, node type or edit kind, served as `""` when absent. An error's description is required.
- `edits` is `generic` or `domain_only`, the default (§14). `live_until` is in §21 and `attachable` in §29. `metadata` and `validate` (§4.5) and `attachable` are absent when not declared.
- `hints` is a closed object: `{title_field?, summary_fields?, icon?, sort?: {field, dir: asc | desc}}`. Field names are dotted paths into `payload`, or `domain.<field>`. `registry.enable` and `registry.reload` refuse a hint that names an undeclared field (`activation_refused`, rule `hint_field`). Nothing in the kernel reads hints.
- `address_fields` is computed ([below](#kernel-source-discovery-lattice-71)).
- `errors` lists every code cardo itself can refuse with, whether or not this kernel uses it.

**Schemas.** The content model (`crates/cardo-core/src/schema.rs`) is what appears under `payload`, `input`, `output`, `schema` and `domain_attributes`. Its kinds are `number`, `integer`, `boolean`, `string`, `enum`, `object`, `array`, `reference`, `reference_or_literal`, `port_reference`, `address`, `json`, `map`, `file_in` and `file_out`. Every schema node may carry `description`, served only when it is non-empty. A `json` value is never null.

- **`map`** is `{"kind": "map", "values": <schema>, "nullable_values"?: true}`. The value is an object with string keys. Each value satisfies `values`, checked at `<path>.<key>`.
  - `values` may not hold references (`activation_refused`, rule `map_reference`), whatever `nullable_values` says.
  - `nullable_values: true` (since 3.4) admits an entry whose value is `null`. It is kept verbatim and is distinct from an absent key. Every other entry still satisfies `values`. When the member is absent or false, a null entry is refused. It is omitted when false.
  - The map itself is never null.
- **`file_in`** and **`file_out`** hold `{"path": <absolute path>}`, a file on the kernel's own filesystem, and nothing else.
  - An absolute path starts with `/`. There is no form that carries bytes, and no size limit. Any other value is a schema violation (`schema/kind`).
  - `file_in` belongs in an operation's `input` and `file_out` in its `output`. The other way round, or either in a node payload, refuses `activation_refused`, rule `file_kind`.
  - The kernel never reads or writes the file for a provider. The handler does.
- **`address`** is `{"kind": "address", "type"?}`. Its value is `{mount, owner?, graph, id}`, which names a node in any kernel.

Checking whether an operation exists reads the owner's catalogue. It admits no command, settles nothing and moves no event cursor. An adapter without `DispatchAdapter::inspect_discovery` falls back to `registry.discover`.

**Checks.** The class numbers its assertions:

1. The result has the members shown above. `sources` and `subscriptions` may be absent. `protocol` is `{major: 3, minor: 12}`.
2. Operation names are non-empty and unique. Each entry has valid `fences_on` and `effect`, a `kind`, a `provider`, a string `description`, an `output`, and an `input` that is an object schema. The built-ins from `graph.*`, `ids.*`, `registry.*`, `resync`, the subscribes and `session.shutdown` are present as the table lists them.
3. The profile's write operation is present as a `write` with an input, and its read operation (`nonvisual.inspect` on `cardo-proof`, `graph.inspect` on `cardo-ui`) as a `read`.
4. `node_types` is non-empty and each entry is well formed. Every type that `parents` names is under a declared hierarchy.
5. `edit_kinds` holds every kind the write operation accepts, each with an object `schema`.
6. `errors` holds `stale_revision`, `stale_session`, `stale_read` and `lag`, each with a description.
7. `ring` and `fence_kinds` are as above.
8. Enabling the suite's provider `wiresuite` adds its declarations as declared, and disabling it removes them. A hint on an undeclared field is refused.
9. Every refusal code seen anywhere in the run is in `errors`, and so are `owner_required` and `owner_unknown`. This is why the class runs last.

### 4.1 Narrow reads (class `narrow_reads`)

`registry.discover` takes at most one of these arguments. Each answers from the same catalogue as `{}`, and every result carries `generation`. The operation's own entry declares them in its `input`.

| argument | result |
|---|---|
| `{operation: NAME}` | `{generation, operation: <the entry of operations>}` |
| `{type: NAME}` | `{generation, node_type: <the entry of node_types>}` |
| `{guide: NAME}` | `{generation, guide: {name, provider, text}}` |
| `{since: GENERATION}` | `{generation, since, whole: false, added, changed, removed}`, or `{generation, since, whole: true, discovery: <the whole result>}` |
| `{card: true}` | `{generation, card: {owner, text, tokens, budget, cut}, guides: [{name, provider}]}` (§4.2) |
| `{card: true, module: NAME}` | `{generation, card: {owner, module, text, tokens, budget, cut}, guides: [{name, provider}]}`, one module's card (since 3.11) |
| `{card: "base"}` | `{generation, card: {text, tokens, budget, cut}}`, the base card (§4.2) |

- **Refusals.** An unknown name refuses `unknown_declaration`, with one violation at `operation`, `type`, `guide` or `module`. The fix names a declared one, or for `module` lists the loaded modules. Everything else refuses `invalid_argument` with a fix that lists these forms: two arguments other than `module` beside `card: true`, an unknown argument, an empty name, a `since` that is not a non-negative integer, or a `card` that is neither `true` nor `"base"`.
- **`since`** compares `providers`, `operations`, `node_types`, `node_families`, `hierarchies`, `edit_kinds` (by `name`) and `errors` (by `code`). `added` and `changed` map each of these to its whole entries, and `removed` to the names that are gone. One with nothing to report is absent.
  - The kernel keeps the last 16 discoveries it answered per owner, and starts afresh when an owner is retired. It answers any other generation whole, including one it has never answered.
  - Only the registry generation versions discovery. Opening or closing a graph changes no entry. The live state in `feeds` and `subscriptions` changes without a new generation, and `since` does not report it.
- **Guides** are declarations, `[{name, text}]`. Names are unique across providers and text is not blank (`activation_refused`, rules `collision` and `blank_guide`). A module's `guides/` files are declared this way. The whole result does not list them: `{card: true}` lists their names, and `{guide}` reads one.

### 4.2 The card (class `card`)

A card is the compact text an operator loads to use a kernel. It is generated from discovery by `cardo_runtime::wire3::card`, never written by hand.

**An owner's card** (`{card: true}`):

- The first line is `owner <name> · protocol 3.12 · generation <n> · graphs: <open graphs>`.
- Then comes one section per module, in name order, and then one per provider that is not a module. A module that has an entry program is one section under the module's name, whichever provider its operations are under.
- A section starts with `module <name> <version> · <first line of its guide>` or `provider <name> <version>`, leaving out a part that has nothing to say. A module's version is its interface provider's. Its guide is the one named after it, or else its first.
- Below the heading come:
  - one line per node type, `name(fields) key: … under <hierarchy>: <parents> generic  description`;
  - one line per operation, `name(arguments) <effect>[, ingest][, no graph][, holds][, N examples]  description`;
  - one line per other guide, `name: first line`;
  - one line of the section's own error codes.
- A signature lists required fields bare, then optional fields with `?`. A declared `default` is shown as `=value`.
- A module with nothing under its heading gets no section. Its name goes on one closing line, `modules without operations: <names>`. A provider with nothing to list has no section.
- Built-ins, base errors, the base provider's types and the lifecycle operations are left to the base card. The lifecycle operations are provider `kernel`'s `call.cancel`, `call.list`, `kernel.health`, `kernel.load`, `kernel.reload`, `kernel.status`, `kernel.stop` and `kernel.unload`.

**One module's card** (`{card: true, module: NAME}`, `cardo <mount> card MODULE`) is the owner card's first line and that module's section, with descriptions as declared. It works for a module that has no section on the owner card.

**The base card** (`{card: "base"}`) is what is the same in every kernel. It has fixed lines for addressing, what a kernel and a module are, how to learn a kernel, fences, writes, the refusal shape and the CLI's exit codes. It lists the names of every built-in that every kernel has (not `resource.attach` or `subscriptions.status`), of the lifecycle operations, and the base types. It points to `describe NAME` for signatures, prose and examples. It is built in process from the base provider (`cardo_runtime::wire3::card::base()` needs no kernel), so it is the same on every kernel of one cardo version. Its budget is 1,500.

**Budget.** Tokens are estimated by rule (`card::estimate_tokens`), not with a model's tokenizer. A word (letters and `_`) is one token per six characters, rounded up. A run of digits is one per three. Every other visible character is one. Whitespace is free.

- An owner card's budget is `40 × (operations + types) + 100 + 30 × sections`: 100 for the first line, and `40 × (its operations + its types) + 30` for each section. A module without a section still counts as one. A module card's budget is `40 × (its operations + its types) + 100`.
- Each section is fitted on its own, at the first of four levels that fits: as declared; descriptions cut to their first sentence; first sentences, with each signature cut to a count of its fields, and a type's addresses, key and parents left out; names only.
- If the whole is still over, the largest section that can be cut further is cut, until the whole fits. Budget left over then restores cut sections one level at a time, the cheapest first.
- When a section is cut, the first line ends `· cut: <sections> to first sentences; <sections> to first sentences and field counts; <sections> to names`, naming only the levels used. A module card is cut as a whole, and its first line ends `· cut to <level>: <tokens> tokens over <budget>`.
- In the answer, `tokens` is the estimate for the text served, `budget` is the total, and `cut` says whether anything was cut.

### 4.3 Described arguments and checked examples (classes `undescribed_argument`, `examples`)

- **`undescribed_argument`.** `registry.enable` and `registry.reload` refuse a provider that has an operation with an undescribed input field, at any depth: object fields, array items and map values. The refusal is `activation_refused`, with one violation per field at `operations[i].input.fields.<name>[.items.fields.<name>…]`, rule `undescribed_argument`, and the fix `give <name> a description: one sentence on what the value means`. Its message has one line per field, with the operation's name and the input path. The check runs before the owner sees the request, so a refused provider changes nothing. A `cardo-app` kernel applies the same rule at start to the providers compiled into it, and at load to a module's handlers.
- **`examples`.** At enable and reload, each example's `args` is checked against its operation's input. A mismatch refuses `activation_refused` at `operations[i].examples[j].args.<path>`, rule `example`, and changes nothing.

The classes also require the profile's own provider to describe every input field and to give every operation at least one example.

### 4.4 The file kinds on the reference host

`cardo-proof`'s `nonvisual` provider has one operation of each file kind, so that a client has something real to call. Both are addressed by `graph`.

- `nonvisual.export {}` is a read. It writes every record of the graph as a JSON array of `{id, family, value?}` to a new file in the kernel's temporary directory, and answers `{file: {path}, count}`.
- `nonvisual.import {file: {path}}` is a fenced write. It puts every record of such a file in one commit and answers `{touched}`. A file it cannot read, or that is not such an array, refuses `nonvisual.file_unreadable` at `file.path`.
- `nonvisual.summarize` answers `by_family`, a `map` of counts.

**The fence of a provider's read.** A read that a provider declares on a graph may omit `target` to read the graph as it is now. The answer carries the fence of the state it read as top-level `fence`, beside `result`, so the operation's output schema is unchanged. A read that sends a fence is held to it, and a stale one refuses `stale_revision`. A client may not send `"current"`. A write still needs the fence its declaration calls for.

### 4.5 Metadata and value checks (protocol 3.1)

**Metadata.** A provider and a node type may each declare `metadata`, a JSON object. Cardo requires only that it is an object and never interprets it. Loading, reloading or unloading a provider publishes or removes it together with the declarations, in one registry generation. A refused change leaves the serving generation as it was. Discovery serves it as `providers[].metadata` and `node_types[].metadata`, and the card does not mention it. It is for handlers: a fact an operator needs belongs in a description, schema, guide or operation too.

**Value checks.** A provider may declare `checks`, a list of `{name}`. A node type may declare `validate: true`, false by default and shown in discovery only when true.

- A module defines a check with `@check(name)` in `checks/*.py`. A module's type with `validate: true` must have a check of the same name, or the load refuses.
- That check gets each node of the type that a write creates or changes, in any graph, before the commit. Rust rules can also prepare checks, as `{provider, check, value, path}`.
- A missing provider, or a prepared check that is not declared, refuses `check_missing`, naming both. A value that fails refuses `extension_validation_refused`, with every check's violations in the shape of §15. Nothing is committed, and a batch dry run runs the checks too.
- A check receives a value and a read-only registry, and no graph.
- Checks do not run when a saved file is opened, when a migration rewrites nodes, or on ingest. An ingest edit that creates or changes a node of a `validate: true` type refuses `ingest_edit_refused`.

There is no wire operation for checks. Lattice §3.15 and [`cardo-app-guide.md`](cardo-app-guide.md) §11 say how to write them.

## 5. Fences on writes (class `fence`)

A fence names the state a client observed. Every write to a graph presents one. A write whose fence is stale when the kernel dispatches it is refused and changes nothing. For built-ins and Rust handlers the fence then holds until the commit. For a module's Python handlers it does not; see [below](#a-modules-python-handlers).

**Where fences come from.** A read's fence is `{"kind": "whole_graph", "graph", "session", "revision"}`, and a client sends it back unchanged. `graph.inspect`, `graph.query`, `resync` entries, subscription diffs and the details of `stale_page` all carry `fence` in this shape, and the result of `graph.open` is one.

**Where the fence goes.**

- Send it as the request's top-level `target`: `{"fence": {...}}` (since 3.2). `graph` stays inside `args`. If both name a graph they must agree, or the write refuses `cross_graph_batch`.
- The older place, `args.target`, is still accepted, except on an operation of a provider other than `cardo` that declares an input named `target`. There `args.target` is that input, and the fence goes only at the top level.
- Giving the fence in both places refuses `invalid_argument`.
- In a batch, the batch carries the fence. A call may contain `args.target` only as such a declared input.

**Refusals.** Each of these changes nothing: not the session, the revision or any node.

- No fence refuses `target_required`. A missing fence never means last write wins. The violation is at `target.fence`, and its fix says to read the graph and send the fence that read returns. The CLI also prints `pass --fence TOKEN from a read of this graph`.
- An old or future revision refuses `stale_revision`. Its message and violation name the graph, the revision presented and the current one.
- A session the graph does not have refuses `stale_session`. The session is checked before the revision. It is a fence, not a credential.
- A fence that names another graph is refused: `cross_graph_batch` when it disagrees with `args.graph`, `graph_unknown` when no such graph is open, otherwise `stale_session`.
- An unknown key or fence kind refuses `invalid_target`. So does a missing member.
- `target: "current"` refuses `fence_required`. Only code inside the kernel's process may use it.
- An argument the operation does not declare is refused: `input_schema` on a provider's operation, `invalid_input` on a built-in.

**Node-scoped fence.** `{"kind": "node_scoped", "graph", "session", "reads": [...]}` holds a write to the nodes it depends on, not to the whole graph.

- A read is `{"kind": "node", "id", "revision"}`, meaning the node exists with that `updated_revision`, or `{"kind": "absent", "id"}`. Other keys and read kinds refuse `invalid_target`; `key`, `children` and `all` are not built.
- A read that no longer holds refuses `stale_read`, and nothing changes. Commits to other nodes do not make the fence stale.
- If the graph moves between stage and commit, the commit applies the edits again to live state and repeats the checks. Its receipt then carries `"rebased": true`, which is omitted when false.
- The receipt says `fence: "node_scoped"`.
- It is accepted for writes made of core or Rust edits, the node operations (§14) included, and for a loaded module's handlers. `graph.undo` and `graph.redo` refuse it `invalid_argument`, because they restore the whole graph, and so does an operation served by a worker that the host configured.

#### A module's Python handlers

The kernel checks the caller's fence when it dispatches the call. The handler then runs on a snapshot, and other writers to the graph do not wait for it. Its edits commit under a node-scoped fence made of the nodes the handler read, the types it queried, and the caller's own `reads` if the caller sent a node-scoped fence.

So another write that lands while the handler runs refuses the call with `stale_read` only if it touches one of those. Otherwise the call commits on the newer graph, even when the caller sent a whole-graph fence. The receipt shows it: `fence` is `"node_scoped"`, and `revision_before` may be later than the revision the caller sent. The kernel's rules still run on the graph as it is at the commit.

A caller that needs more has two ways to get it:

- **Hold the whole graph.** Send the call in a `graph.batch` of one with a whole-graph fence (§7.1). Other writers wait until it commits, and its receipt says `fence: "whole_graph"`. An operation with `idempotency` or `holds` cannot run in a batch.
- **Name what matters.** Send a node-scoped fence whose `reads` are the nodes the decision rests on. They are checked again at the commit.

The author of a handler gets the same protection by reading, in the handler, whatever the result depends on.

**Edit kinds of the kernel.** A domain's edit batch may accept these beside its own. On the reference host they go in `nonvisual.apply_batch`'s `edits`. Semantics are in core semantics §2.11.

- `{"kind": "upsert", "type", "key": {field: value}, "payload", "domain"?, "hierarchies"?}` finds a node by its natural key. It replaces the node's payload and domain attributes and keeps its id, or creates the node with a minted id, `<type>-<n>`. Omitting `domain` sets the domain attributes to `{}`.
- `hierarchies` is `{<hierarchy>: {"parent": <target> | null}}`. It places the node under a parent named by type and natural key ([`cardo-ingest-v1.md`](cardo-ingest-v1.md) §2.1). A created node is a root in every hierarchy it does not name. A target with no live node refuses `unknown_target`.
- `{"kind": "remove_by_key", "type", "key"}` removes a node. For an absent key it does nothing.
- An identical upsert changes no node. The write still commits, so the revision advances.
- The receipt lists the created, touched and deleted ids.
- Putting a node by id, which the runtime uses for the ingest cursor, is not an edit kind. Use `node.set` (§14).

**Keys on a node type.** `natural_key: [field]` names string, integer, enum or boolean fields of the payload or the domain attributes. `observation: true` marks a type that can be rebuilt from its source. A type named `cardo.*` is reserved: `registry.enable` and `registry.reload` refuse it (`activation_refused`, rule `reserved_name`).

| code | when |
|---|---|
| `stale_read` | a node-scoped read no longer holds |
| `natural_key_conflict` | two nodes of one type would have one key |
| `natural_key_mismatch` | an upsert's `key` names fields other than the declared key, or a key field in its content differs |
| `natural_key_missing` | a node of a keyed type lacks a key field |
| `natural_key_undeclared` | `upsert` or `remove_by_key` on a type without a key |
| `not_rebuildable` | a type that is not an observation, in a rebuildable graph (§8) |
| `node_type_mismatch` | a put by id onto an existing node of another type, as `node.set` can do |
| `id_reissued` | a staged upsert minted an id that `ids.provision` issued before the commit; send the write again |
| `unknown_declaration` | an upsert of an undeclared type |

## 6. Revisions and history (class `revision`)

- A created graph starts at revision 0. One opened from a saved document starts at that document's revision (§8).
- A commit advances the revision by exactly one and has a receipt id. A read then shows that revision and the committed nodes. Receipt ids are counted per open graph, so they repeat across graphs and after a reopen.
- A successful write that proposes no edit commits nothing: it has no receipt and the revision stays.
- `graph.undo` and `graph.redo` also advance the revision by exactly one, never backwards, and restore the authored nodes verbatim.
- A fresh edit discards what could be redone, so `graph.redo` after it refuses `history_unavailable`. So does `graph.undo` with nothing left to undo. Neither refusal changes anything.

### 6.1 History readback (protocol 3.7)

`history: {undo_depth, redo_depth}` says how many steps the owner has kept. Both are non-negative integers. It is on `graph.inspect`, on each available graph in `resync`, on the `readback` of events (§32), and on the snapshot given to a module's graph handler. The counts come from the same owner state as the revision and fence beside them, and full and changed readbacks of one state agree.

- **What is kept.** The graph's history policy decides: `"full"` keeps every step, `{"bounded": n}` at most `n` undo steps, and `"none"` nothing, so both counts are 0. Opening, loading or replacing a graph starts a new session with empty history. A migration at open is a commit, so it can leave one step. A commit clears redo.
- **When it is absent.** The owner gave no observation: a kernel older than 3.7, a closed graph, a synthetic readback, or the candidate given to a rule. `0` is a measured count. A client must not put zeros, a receipt's `undo_depth` and `redo_depth`, or revision arithmetic in its place. A receipt's depths describe the state that receipt acknowledged.
- **It grants nothing.** A depth is no ownership, reservation or right to undo another client's step. `graph.undo` and `graph.redo` still need a current whole-graph fence. One observed before another client moved the graph refuses `stale_revision`, or `stale_session` after a replacement, whatever the depths are now.
- **In a batch.** A worker's snapshot holds the nodes as the earlier calls left them, under the committed graph's fence. Its `history` is the committed graph's too. Dry runs, stages and candidates get no receipt and no history.

## 7. Atomic batches (class `atomicity`)

A write commits whole or not at all. When one edit in an operation's edit list is refused, the graph is unchanged, valid earlier edits included.

### 7.1 Queued batches (class `batch`)

`graph.batch {graph, calls: [{op, args}], dry_run?}` runs several writes on one graph as one commit.

- **What a batch runs.** A call is a node operation (§14) or a provider's operation with `kind: command`, `fences_on: graph`, `effect: write`, no `idempotency` and no `holds`. Anything else refuses the batch `batch_call_unsupported` with the call's index: a read, an unfenced operation, a host operation, an ingest operation, a keyed or held one, or any built-in other than `node.*`. Every call is checked before any call runs. A module's Python handler runs in a batch like any other, and there the batch's fence holds until the commit.
- **Arguments of a call.** They omit `graph` and the fence. A stray `graph` refuses as an undeclared argument (§5). `args.target` is accepted only as a provider operation's declared input. An unknown operation refuses `unknown_declaration`. A call to a worker that the host configured needs the batch to have a whole-graph fence (`invalid_argument`).
- **One fence** covers the batch, whole-graph or node-scoped (§5). It is checked before the first call. Without one the batch refuses `target_required`. A batch is never rebased.
- **One candidate.** The calls apply in order to one candidate, and each reads the graph as the calls before it left it. A node operation finds the nodes they set, a Rust handler's `GraphView` reads the candidate, and a worker's snapshot holds the candidate's nodes under the graph's whole fence. Schema and structure are checked as each call's edits are applied. The domain's rules run once, on the final candidate. Other writers to the graph wait from the first call to the commit.
- **One commit.** The batch makes one revision, one receipt (`operation: "graph.batch"`) and one undo step, or nothing. The answer is `{"result": {"results": [...]}, "receipt"}`, with one result per call in order. A node operation's result is `{}`, and a provider operation's is its answer. A batch whose calls propose no edit has no receipt.
- **Refusals.** A refusal from a call refuses the batch with that call's own code, message and violations, and `details.call: {index, op}`. A refusal by the final rules belongs to no call and has no `call`. A call that panics refuses `handler_panicked` with its `call`; a panic in the final rules has none (§15). Ids that a call provisioned stay issued when the batch refuses.
- **Dry run.** `dry_run: true` runs the same calls and the same checks, then stops. It makes no revision, receipt, undo step, event or derived work. It answers `{results, changed: {created: [node], changed: [node], deleted: [id]}}` with whole candidate nodes. Its refusals have the same `details.call`. Nothing is held between requests. A minted id may differ when the batch is committed, so provision an id first when a later call needs it. The CLI takes `batch FILE --fence TOKEN --dry-run`. Python's `app.batch(fence=..., live=True)` dry-runs the growing list after every call and commits when the block ends cleanly.
- **Handlers** must depend only on the candidate and their arguments. They really run in a dry run, and a later request may reuse their results.
- **Reused prefixes.** A connection may keep its last successful dry-run candidate, keyed by its fence and exact calls. A longer dry run or a commit that starts with the same calls runs only the rest. Otherwise every call runs again.
  - There is one candidate per connection. The kernel may drop it at any time, and does so on a commit, undo, redo, close, registry change or `ids.provision` for the graph. A refused dry run keeps nothing.
  - Any other command on the graph, and any batch that is not a dry run, first drops the graph's kept candidates, even if it is then refused.
  - The time the kept calls took counts against the same deadline. A timeout is wall time, so its outcome is not repeatable.
  - `Limits::batch_cache = false` turns this off for a kernel under test. Neither the wire nor a deployed kernel's configuration has a switch for it.
- **Bounds.** At most 1,000 calls (`batch_too_large`, `details: {calls, max}`), and at least one (`invalid_input`).
- **Deadline.** One deadline covers the calls, from the first to the last. Discovery declares it as `batch_seconds_max`, 30 by default (`cardo_app::Limits::batch_seconds`). A batch past it refuses `batch_timeout`, with `details.call` for the call that was running and `details.seconds`, and commits nothing.
  - A worker's call is bounded by what is left of the deadline, and by the worker-call limit. A Rust handler runs on the owner, so the deadline is judged when it returns.
  - The checks of types that declare `validate: true` run after the last call, under the worker-call limit and not the deadline.
- **CLI.** `cardo <mount> batch FILE --fence TOKEN` sends a batch from a file with one `{op, args}` per line.

## 8. Persistence and sessions (class `persistence`)

- `graph.save` writes cardo's saved-graph file (semantics §8.1). Its on-disk format is unchanged by protocol 3: exactly the keys `{cardo_doms: 1, format, format_version: 1, document_id, revision, nodes}`, nodes in id order, then a trailing newline, `revision` the core revision. Arris natives and Loggia's UI state are saved in it.
- Load restores the saved revision and nodes and mints a new session, whose token starts with `s-`. A write fenced by the session from before the load is refused as stale.
- A file with another `format_version`, `cardo_doms` or `format` is refused `format_unsupported`, and the open graph is untouched.
- `graph.open {graph, history?, source?, initial?, durability, rebuildable?, ingest_only?}` answers the new graph's fence `{kind: "whole_graph", graph, session, revision}`. `durability` is `{"mode": "explicit_save", "path"?}`, `{"mode": "per_commit", "path"}` or `{"mode": "none"}`. A `source` with `explicit_save` and no `path` becomes the save path. It refuses `graph_open` (already open), `format_required` (a `source`, `initial` or `per_commit` on a kernel composed with no format) and `graph_name_mismatch` (the file's graph differs from the argument). `rebuildable: true` and `durability: {"mode": "none"}` open a rebuildable graph: `none` without `rebuildable` refuses `not_rebuildable`, `none` with a `source` refuses `invalid_argument`, and a `none` graph cannot be saved (`save_mode`). Without `source` or `initial` it opens empty. A rebuildable graph refuses `not_rebuildable` for a type that is not `observation: true` (or `cardo.ingest_cursor`). `ingest_only` is §22's. Since protocol 3.3, `initial` supplies a complete native JSON document in the owner's declared format, mutually exclusive with `source` (`invalid_argument` before file access). It enters the existing native decoder and saved-graph admission path, retaining native numbers, format/id/revision, schema, migrations and rules. All durability modes retain their admission restrictions; inline observation content may initialize `none`. Source-free `none` and pathless `explicit_save` acquire/create no file lock or backing file. Actual source/configured durability paths and managed persisted graphs retain their locks. Inline content is never a fallback save path; later explicit `graph.save` semantics are unchanged.
- `graph.save {graph, path?}` answers `{graph, path}` and remembers `path` as the save path. `graph.close {graph}` answers `{graph}`, or refuses `graph_unknown`.
- Open and close refuse an outer fence (`invalid_target`); since 3.6 save accepts an optional whole-graph outer fence (§8.2). All three refuse unknown fields (`invalid_input`). Protocol 3.5 adds the lifecycle members and rules in §8.1; those rules supersede the unconditional close and already-open refusal only when their optional guards are present.

**Class assertions** are the rules above. Break: `--mode persistence` rewrites a saved file's revision after the kernel wrote it.

## 8.1. Explicit-save lifecycle (protocol 3.5)

Approved by Daedalus, T-13695 revision 1, EN-57162, on Mable-for-Lance scope ruling EN-57143. This completes Cardo's existing explicit-save mode for every socket, Python, CLI and native `App` client. Python-module long-call authors calling their kernel share that authority. Same-id replacement is the smallest product-sized addition for the confirmed Arris Python, GUI and resident consumers; no different-id replacement is specified. Products retain path selection and dialog policy. These are approved requirements pending implementation and independent acceptance, not a claim that protocol 3.4 already supplies them.

### 8.1.1. Per-graph authoritative persistence

Extend existing graph.inspect and each resync graph readback with optional `persistence`. CoreAdapter supplies it for every owned graph. Exact wire object:

- explicit save: `{mode: "explicit_save", active_destination: string|null, saved_revision: integer|null, dirty: boolean}`.
- per commit: `{mode: "per_commit", active_destination: string}`; no explicit-save dirty or saved_revision claim.
- none: `{mode: "none"}`.

Native GraphReadback gains optional PersistenceReadback per graph, carrying the same facts. Adapt the existing PersistenceReadback type to this mode-specific projection and remove its unproduced saved_authored/current_authored fields and unscoped singleton persistence slots from AdapterSnapshot/ServiceSnapshot/AdapterChange. The actual confirmed baseline remains private owner state. Update all workspace consumers/struct literals. Downstream source adaptations are real and must be named; do not claim Rust struct-literal compatibility. PersistenceIntent is unrelated unused command intent: no new interpretation or general save/copy/load framework; leave it unused unless removing its obsolete contract is necessary for a compiling direct consumer migration and reported explicitly.

Explicit-save dirty compares current authored nodes to last confirmed saved authored content, not current-vs-saved revision and not disk reads. Compare stable node ids, types, schema versions, provider, hierarchies/order, domain attributes and payload; exclude graph revision, per-node created_revision/updated_revision, session, caches and derived state. No nodes or baseline are exposed twice. Undo to saved authored content is clean even at a higher revision. A graph with no confirmed saved content is dirty, including empty/pathless/inline initial graphs. saved_revision remains the actual revision last confirmed saved, not the current revision after undo.

Source open with implicit save path, or explicit destination naming that same source, captures the decoded source's authored content and saved revision before migrations as its confirmed baseline; successful migrations may therefore make it dirty. If an explicit destination differs from source, it has no confirmed baseline for that destination and is dirty with saved_revision null. A configured path without a source is not evidence a file was read: baseline null until successful save. A graph opened with no source (fresh, or from `initial` content) is compared with its own content at open until its first save: it reads `dirty: false` with `saved_revision: null` until its first authored change, so closing or replacing an untouched graph needs no discard. A graph read from a source other than its destination stays dirty until saved there. Startup GraphSpec restore and dynamic graph.open must provide the same truthful facts; initial content remains unsaved. Existing GraphSpec chooses an actual restore source, so capture from that real admission path, not a synthetic client guess. Source/destination equality follows the same normalized path identity used for owned locks.

On acknowledged explicit save, active_destination becomes the successful destination; baseline and saved_revision capture exactly the graph content/revision written. Save changes no session, revision, undo history or authored receipt. Recompute/project dirty on commit/undo/redo/migration and replacement from the owner. Include persistence in native snapshots and graph-specific changes; save-only persistence updates must be observable through the existing subscription/change facility without an authored receipt or fabricated revision (a persistence-only change kind is permitted, not a new operation). Wire inspect/resync and native snapshots agree at the same owner state; query result schemas need no persistence members. Preserve existing nonpersistence read members.

### 8.1.2. Save destination ownership

Every graph.save destination must be locked before writing, including a first pathless save and save-as. Replace opaque graph_files Vec-only accounting with normalized path→owned handle accounting sufficient to reuse an overlapping lock owned by that graph, retain source/destination identity and reject conflicts with any other owner/graph. Use the existing cooperating sidecar lock primitive, not the saved file inode (rename replaces it). Normalize absolute path identity consistently, resolving existing parent/path aliases as supported locally; no new confinement policy or promise against noncooperating external writers.

Retain the old backing handles through candidate destination lock acquisition and write. Failure to acquire the destination refuses `graph_open` with destination context and no write; existing lock failure code may remain, no invented success. Pre-rename failure preserves old graph, baseline, active destination, old locks and destination bytes; release newly acquired uncommitted handles. On successful save, exchange the backing set for the new active destination (and only any independently required managed-store lock), release obsolete source/destination locks, and retain overlapping handles. Saving to the same destination must not self-conflict. Baseline/destination publication follows durable success, never precedes it.

Post-rename directory-sync failure is explicitly uncertain: preserve last confirmed baseline/revision/active destination; report write failure with `details.effect: "unknown"` and `details.persistence_uncertain: true`, never effect none/unchanged bytes. Retain ownership of both old and attempted destination locks until a subsequent acknowledged save or close resolves/releases them, preventing accidental second-writer admission. No recovery action, recovery log or automatic retry. A small internal write-stage distinction in the existing durable writer is allowed to make this truthful; ordinary pre-rename failure remains the existing store_write_failed with absent/none effect as appropriate. Update core semantics §8.1's overly broad failure sentence to distinguish before/after rename; no stronger per-commit guarantee is introduced.

### 8.1.2.1. Native copy through save (revision 2)

Approved by Daedalus, EN-57186, under Mable-for-Lance authority EN-57176. Revision 1 remains approved; this optional behavior stays in protocol 3.5.

Existing wire `graph.save {graph, path?, copy?: boolean}` and native `document.save {document_id, path?, copy?: boolean}` add only optional boolean copy. Absent/false keeps the approved save/save-as behavior. copy:true requires an explicit path (not fallback); otherwise refuse invalid_argument before writing. Normalize destination using the same identity as lock accounting. A copy to the graph's own active destination refuses invalid_argument with details.fix saying "use a plain save". Existing save_mode restriction to explicit-save graphs and format/graph existence checks remain. Malformed/nonboolean copy uses existing invalid_input. Python/CLI generic routes and any existing save helpers forward it without implementing their own native producer.

Copy writes current graph native bytes, retaining the graph's native identity, through the same codec, durable writer and destination-lock acquisition as save-as. The destination lock covers the write only and is released when the copy outcome settles; a borrowed preexisting handle remains owned for its original purpose. Old active-destination/other retained locks are untouched. Refused acquisition writes nothing. Copy success/failure never changes active_destination, confirmed saved baseline, saved_revision, dirty, session, revision, history or receipts; it emits no persistence-state change because none occurred. After a post-rename failure, report the same unknown effect/persistence_uncertain boundary but release the copy-only lock; unlike save-as no new active-destination ownership is being retained. No automatic retry or recovery machinery. Existing owned uncertainty locks are never dropped by a copy.

This completes existing explicit-save behavior for every author, socket/Python/native client and CLI user; it avoids an Arris-native producer outside Cardo's lock discipline. It is not another replacement capability and remains in protocol3.5.

### 8.1.3. Guarded close — existing operation

Wire `graph.close {graph, expected?: {session, revision}, discard?: boolean}`; native `document.close` uses document_id with identical optional members. expected is a closed object, both members required, session string and revision nonnegative integer. discard defaults false. Only literal true authorizes unsaved discard. Unknown fields/malformed guards refuse invalid_input. Supplied top-level target/fence remains invalid_target; expected is the optional lifecycle guard, not an ordinary graph write target.

Owner order: graph existence → expected session → expected revision → dirty admission → action. Reuse existing stale_session/stale_revision codes. With expected, explicit-save dirty refuses `unsaved_changes` unless discard true. No expected retains today's unconditional close, with or without discard, for compatibility. Per-commit and none have no explicit-save dirty refusal. On refusal, graph/session/history/baseline/locks remain intact. On admitted close use existing detach/stop/clear/GraphClosed behavior, including lock release. Do not introduce a client read-then-act authority.

### 8.1.4. Same-id admitted replacement — product-sized existing open extension

Wire `graph.open` retains every current member and adds optional `replace: {session, revision}` and `discard?: boolean`; native document.open uses the same fields and native document_id. replace is closed with both members required, types matching expected above. discard defaults false and true without replace refuses invalid_argument; unknown/malformed input uses existing invalid_input. Ordinary open without replace keeps existing graph_open behavior and all existing source/initial/durability restrictions. No different-id selector or temporary graph name. Requested graph must already exist for replace, else graph_unknown. Native file id still must equal requested id; graph_name_mismatch remains.

Owner checks old graph existence, old session/revision, dirty/discard rule before incoming I/O/admission. Then prepare complete candidate privately using the existing native decoder, exact numbers/format checks, migration/provider/schema/rule admission and history policy. New graph gets fresh session and loaded revision; migrations retain existing receipt semantics. Do not overwrite old graph-related maps or invalidate old pending work as preparation; source/initial ambiguity still refuses before file access. A replacement request with neither source nor initial deliberately prepares a new empty graph, following existing open semantics.

Acquire new backing locks before candidate read/admission, borrowing/reusing overlapping owned locks without dropping them. Admission/migration/refused write failures leave old Graph, session, history, baseline and lock ownership unchanged; release only new attempted handles. Migration writes, if required by existing per-commit semantics, finish before replacement publication. Reuse admitted candidate logic, not a mutate-old-then-restore scheme. Registry admission checks remain current at owner publication; no new registry expected-generation guard. Existing owner serialization, fence admission and file locks define concurrency scope; no extra race promises.

On success atomically publish candidate and its persistence baseline/destination/locks, retire old session state and release obsolete old locks. Existing GraphReplaced reducers receive one replacement transition, no artificial close/open pair and no authored receipt invented for load itself. Graph history/redo and old id reservations do not leak into new session. Invalidate old batch prefixes/stages/pending checks/writes so no old-session work can land in the new graph. Stop/detach old ingest/source ownership through existing mechanisms; new graph follows requested ingest_only/rebuildable state. Derived jobs are invalidated/cancelled via GraphReplaced; old results cannot be current in new session. Preserve existing call effect/reconciliation records rather than falsely converting a running write into known-none or erasing idempotency history.

Subscriptions themselves remain attached to the owner: dispose old-session projections by resetting to replacement rows/fence, using existing GraphReplaced wire reset reducer and native observations. No need for caller resubscribe on ordinary replacement. New fence has new session; old fences refuse stale_session. No source/provider subprocess or subscription engine duplication.

Python and CLI existing operation routes forward these members and expose persistence from the existing reads. Helper signatures may forward the same members; no client shadow baseline or new wrapper authority. Feature use requires protocol 3.5; an unsupported guarded request must never silently retry as unconditional open/close. Native uses the same owner semantics with its document vocabulary. Existing P2 requests and unconditional close remain compatible; there is no new P2 negotiation system. No disk codec version changes.

## 8.2. Observed-state save (protocol 3.6)

A fence means the state observed. Every concurrent editor, including Python-module long-call authors saving through `ctx.app`, socket Python, CLI and native `App` clients, can bind save/save-as/copy to that state through the existing optional whole-graph outer fence. Arris is the first confirmed consumer. No new save member, expected-state field, operation or writer is introduced.

At owner execution in the existing graph lane, a supplied fence must agree with the argument graph and contain graph, session and revision. Existing target extraction and stale checks run before any destination resolution, lock or write effect. Unknown graph and argument/fence disagreement retain existing refusals; stale session/revision refuses `stale_session`/`stale_revision` with current-field guidance. Refusal changes no graph/persistence/locks and creates no file or sidecar. Missing fields retain existing guard refusal semantics; node-scoped/read-predicate guards refuse `invalid_target`, because they do not bind a revision.

A current fence saves exactly that current graph state through the existing normalized destination lock, codec and durable writer. Copy keeps its existing unchanged live persistence state. No receipt, revision, retry or recovery machinery is added; post-rename uncertainty remains §8.1's. Every successful unfenced request keeps its existing meaning: current named graph at execution. Open/close's outer-fence refusals and separate lifecycle guards are unchanged. `PersistenceIntent` remains unused.

Native `CommandRequest::Guarded` and wire/Python outer `target.fence` reach this same owner admission. A module's handler can use `ctx.app.call("graph.save", {"graph": name, "path": path, "fence": observed_fence})`; public Python uses the same call, and CLI uses `op graph.save … --fence TOKEN`. New CLI/Python clients require minor >= 6 for a fenced save and never downgrade to an unfenced retry. A raw fenced save to a 3.5 host still fails safely with `invalid_target`. Unfenced copy requires only its original 3.5 support.

Protocol 2 retains its fenced `document.save` refusal: after the existing target parser and before owner submission, the P2 wire returns `invalid_target`. Preserve parser errors and successful unfenced P2 behavior. This policy is at the wire boundary; the shared owner never conditions native admission on a protocol/connection flag. Protocol-3.5's immutable tag remains unchanged; protocol-3.6 tags the independently installed graded revision.

## 9. Registry generation (class `generation`)

Owner-bound replies carry top-level `generation`, observed after the answer, including refusals and held replies. A live Python client whose reply moves it reads `registry.discover {since}` before its next call (lattice v1 §7). Replies without a resolved owner (for example malformed input or `owner_required`) cannot name a registry generation.

Disabling a provider removes its declarations from discovery; enabling it again restores them. Each change answers a generation strictly higher than the one before. `registry.enable` and `registry.reload` (a provider's declarations) and `registry.disable {provider}` take no fence (`invalid_target`) and answer `{generation}`. A declaration's operation spells `fences` as `graph` or `none` (§1). Break: `--mode generation` answers every registry change with generation 1.

## 10. Queries (class `query`)

Both are answered by the wire from an owner snapshot, not as registry operations, so every owner has them.

**`graph.query`**: a read, `fences_on: graph`, no fence (`invalid_target` if present). Arguments, closed: `graph`; `type` (one node type name); `where` (equality on dotted paths into payload, or `domain.<attr>`; every pair must hold); `fields` (payload projection, dotted paths; absent or `[]` is the whole payload); `order` (`[{field, dir}]`, fields `id`, `revision` or a dotted payload path; default `[{field: "id", dir: "asc"}]`); `limit` (default 200, max 5000; above refuses `invalid_argument`); `after` (the previous page's `next`).

Result: `{"fence": {"kind": "whole_graph", "graph", "session", "revision"}, "cursor", "rows": [...], "next"}`.
- `fence` is the whole-graph fence the rows were read at, from the same owner snapshot as `rows` and `cursor`; `cursor` is the event cursor of that snapshot, the number `events.subscribe {after: cursor}` continues from.
- A row is `{id, type, revision, payload, domain, links}`: `revision` is the node's `updated_revision` (what a node read predicate compares), `payload` whole or projected (a projected path a row lacks is omitted from it), `domain` its family attributes (`{}` when none), `links` one `{parent, order}` per registered hierarchy.
- `where` compares by JSON equality. Ordering compares numbers as numbers, strings as strings, `null`/absent last, ties by `id` ascending; mixed types compare by JSON type rank (`null < bool < number < string < array < object`) then value.
- Paging: when more rows match than `limit`, `next` is an opaque token. Passing it as `after` with the same `type`, `where`, `fields`, `order` and `limit` returns the next page under the same fence if the graph has not moved, else refuses `stale_page` with `details: {fence}`. A token with another filter, or `after` with no prior page, refuses `invalid_argument`.
- An unknown graph refuses `graph_unknown`; an undeclared `type` refuses `unknown_declaration`; a path no declared type has is not refused and matches nothing. An unavailable graph refuses with that graph's error. Where the graph has the flag, the result carries `bootstrapping` (§22).

**`query.subscribe`**: the first request on its connection (§11), with `owner` once; later lines refuse `connection_subscribed`. Arguments are `graph`, `type`, `where`, `fields` as `graph.query`; `order`, `limit` or `after` refuse `invalid_argument`. The reply is `{fence, cursor, rows}`, the whole matching set (more than 5000 rows refuses `invalid_argument`, rule `subscribe_too_wide`). Then:
- `{"diff": {"cursor", "receipt_id", "cause", "fence", "upsert": [row], "remove": [id]}}` for every commit, undo or redo whose effect changes the filtered set; `fence` is the graph's fence after that commit; diffs are in cursor order. A commit that changes nothing in the set emits nothing.
- On a close or reopen (`graph.closed`, `graph.opened`, a load): `{"diff": {"cursor", "reset": true, "fence": <new fence or null when closed>, "rows": [...]}}`; the client replaces its set.
- Overflow emits `{"event": {"kind": "lag"}}` and closes; a re-subscribe is a fresh snapshot. The query queue charges both the event and any old nodes needed to compute the diff against its byte limit (app guide §6).
- A graph that is not open refuses `graph_unknown`.

**Class assertions.**
1. `graph.query` with no filter on a graph of three committed nodes returns three rows by id with the six keys, a `fence` equal to `graph.inspect`'s `fence`, and a `cursor` equal to a fresh `resync`'s when nothing moved.
2. `type`, nested `where`, `fields`, numeric `order` desc (10 before 9) and paging with `limit: 1` (every row once); a commit between pages refuses `stale_page`.
3. A row's `revision` as a node read predicate commits; after a commit touching that row the same predicate refuses `stale_read`.
4. `query.subscribe` replies with the snapshot; a matching create yields one diff whose `receipt_id` is the commit's and `fence.revision` its `revision_after`; a non-matching commit yields no diff within 500 ms; a delete, and a change that leaves the filter, yield `remove`.
5. Undo yields a diff restoring the row; closing the graph yields a reset with `fence: null`.
6. A fence on `graph.query` refuses `invalid_target`; `order` on `query.subscribe` refuses `invalid_argument`; a second request on a subscribed connection refuses `connection_subscribed`.

Break: `--mode query` drops every `diff` line (check 4 red).

## 11. Events, replay and resync (class `replay`)

**The ring.** Each owner keeps a ring of the event lines it emitted, as a set of lanes: one per open graph plus one kernel lane, each bounded by `RuntimeConfig.ring_events` (default 4096) and `ring_bytes` (default 33554432), whichever is hit first, oldest line evicted. A line's graph is its event body's `graph`; it goes to that graph's lane when the lane exists, otherwise to the kernel lane. `result.settled` carries `graph` too, the graph its command addressed (the fence's graph, else a string `args.graph`), omitted when the command named none. The kernel lane holds lines with no `graph` (`registry.changed`, `availability.changed`, `actor.reset`, settlements of commands that name no graph) and the lines of graphs with no lane. A `graph.opened` line creates its graph's lane, with `retired_through` as its floor, and is its first line; a `graph.closed` line is its last, and then the lane is dropped and its cursor becomes the owner's `retired_through`. Each lane records its floor, the cursor of the newest line it evicted. The ring holds the serialised `{"event": …}` body of every change, so a replayed line equals the live one. Cursors are the owner's sequence: strictly increasing, not dense, unique per owner incarnation; a restart starts again from zero with a new `host_incarnation` (§12).

**`events.subscribe`** turns its connection into an event stream. It is the first request on the connection; anywhere else it refuses `invalid_argument` and the connection continues as a request connection. Its arguments are all optional: `graphs` and `kinds` (arrays of strings), `after` (a non-negative integer), `incarnation` (§12), and `source` and `filter` (§13). An unknown key or kind refuses `invalid_argument`, which spends the connection. The accepted `kinds` are `receipt`, `result.settled`, `ingest.settled`, `ingest.source`, `registry.reloaded` and `program.restarted`.

The reply is `{"id", "ok": true, "result": {"cursor", "host_incarnation"[, "replayed"]}}`. Then the connection emits `{"event": {"cursor", "kind", "cause", "host_incarnation", "graph"?, ...}}` lines: the change's fields, including `detail`; a change that carries a graph readback carries it as `readback`, with `graph` in place of `document_id`. Kinds are `receipt`, `result.settled`, `ingest.settled`, `ingest.source`, `registry.reloaded` and `program.restarted` (a loaded module's hot reload and a program's warm restart, design §3.6; their `detail` is in `docs/cardo-app-guide.md` §11, and their `registry_generation` is the generation serving after the change), `graph.opened`, `graph.closed`, `graph.replaced`, `graph.bootstrapping`, `registry.changed`, `availability.changed`, `actor.reset`, `authored.committed`, `persistence.changed`, `job.changed`, `currentness.changed`, `lag` and `closed`. A receipt's `detail` is the receipt (§18), with `graph`, `operation` and `fence` (`whole_graph`, `node_scoped` or `current`). `graphs` drops an event only when it names a graph outside the list; `kinds` drops events outside the list; `lag` passes both. Every later request line gets an in-order `connection_subscribed` refusal, except `owner.list`, which is answered. Event and refusal lines are serialised on the socket.

- **Resume on the ring.** With `after` and `graphs`, the resume consults the kernel lane and each named graph's lane (or `retired_through` for a named graph with no lane); without `graphs`, every lane and `retired_through`. `after` is on the ring iff `after ≤ newest` and `after ≥` every consulted floor. Then the reply is `{cursor: <newest>, replayed: <n>}` and, before any live event, every consulted retained line with `cursor > after`, merged in cursor order and filtered by `kinds`; live events follow with no gap, because the subscription is taken in the same owner turn as the ring read. `after == newest` replays nothing.
- **Off the ring** (older than a consulted floor, or greater than `newest`): refuses `{"code": "lag", "details": {"after", "oldest", "newest"}}`, where `oldest` is the oldest retained consulted line above the highest consulted floor. The connection stays open and unsubscribed: the client resyncs on another connection and subscribes again.
- No `after`: live events only.
- **Overflow** of a live subscriber: the stream emits the events already queued, then `{"event": {"kind": "lag", "after": <last delivered cursor>}}`, and closes. `events.subscribe {after}` with that cursor resumes without a resync when the gap is on the ring.
- A close makes older cursors lag: a resume whose cursor predates the newest close refuses `lag` unless it names only graphs whose lanes predate the close.

**Settlements** (T-14644, 2026-11-25). A `result.settled` event's `detail` is the command's outcome. A command is a read when the effect discovery advertises for its operation is `read`, cardo's built-ins (such as `ingest.status`) included; the owner decides this when it admits the command and keeps it until the command settles. A successful read's `detail` omits `value`: `{"Command": {"Read": {"fence": {…}}}}` for a fenced read and `{"Command": {"Succeeded": {}}}` for an unfenced one, and a same-key replay of a completed keyed read settles the same way. A read that is refused, cancelled, uncertain or unavailable keeps its whole `failure`. A write keeps its `value`, and so does a command whose operation discovery does not advertise. The reply to the caller still carries the result, and the settlement is still captured before the reply. A read's result is not recoverable from the event stream: a client that lost the reply repeats the read.

**`resync`** takes no arguments (`invalid_argument` otherwise) and answers `{cursor, host_incarnation, graphs}` from one owner snapshot. `graphs` is keyed by graph name; each available entry is `graph.inspect`'s result `{graph, session, revision, fence, registry_generation, nodes}` plus `bootstrapping` where the graph has the flag and the optional `persistence` and `history` (§6.1); an unavailable entry has the identity and revision fields and `error: {code, message, details}` in place of `nodes`, and `graph.inspect` refuses that graph with the same error. To recover without a cursor on the ring: subscribe, resync, then discard stream events at or before the resync cursor.

**`graph.inspect {graph}`** is the readback: `{graph, session, revision, fence, registry_generation, nodes}`, plus `persistence` (§8.1.1) and, since 3.7, `history` (§6.1) where the owner supplies them; it takes exactly `graph` (`invalid_input` otherwise) and refuses `graph_unknown` for a graph that is not open.

**Class assertions.**
1. Subscribe, read `c0`; commit three times elsewhere; close. `{after: c0, kinds: ["receipt"]}` replays exactly 3, equal as parsed JSON to the lines the first stream saw, in order, with `cursor ≥` the third receipt's; a fourth commit arrives live.
2. `{after: <r2's cursor>}` replays exactly r3; `{after: newest}` replays nothing and still delivers the next live event.
3. `{after: newest + 1_000_000}` refuses `lag` with `after/oldest/newest`, and the same connection then accepts `events.subscribe {}`.
4. `ring` in discovery equals the bound the kernel was composed with, `per: graph`. Eviction and lane isolation are `cardo-runtime` unit tests at a small bound.
5. A reader that stops reading past `subscription_capacity` ends with `lag` carrying `after`, and `events.subscribe {after}` resumes with no missing receipt.
6. A successful write's `result.settled` carries `value`; a successful `ingest.status` on the same graph settles with no `value`.

Break: `--mode replay` answers every subscribe carrying `after` with a plausible `lag` (checks 1, 2, 5 red). `--mode read_settlement_value` gives every successful settlement without a `value` a `value` of null (check 6 red).

## 12. The restart is visible (class `restart`)

- The owner mints `host_incarnation` once, at `RuntimeOwner::start`: wall-clock microseconds since the Unix epoch, below 2^53 so a client reading numbers as doubles holds it exactly. It is not persisted or configured.
- `resync` and the `events.subscribe` reply carry it.
- `events.subscribe` accepts `incarnation` (non-negative integer) beside `after`; `incarnation` without `after` refuses `invalid_argument`. When it differs from the current one, the subscribe refuses `{"code": "lag", "details": {"after", "incarnation", "current_incarnation"}}` whatever the ring holds, and the connection stays open and unsubscribed. The wire compares it before resuming.
- A write from before a restart is refused `stale_session` by the new session.

**Class assertions.** The class starts its own host from `target/debug/<host_binary>` on a private socket with `--protocol 3`.
1. After a commit, `resync` carries an integer `host_incarnation`, and `{after: <cursor>, incarnation: <it>}` resumes with the same `host_incarnation`.
2. After a stop and start on the same socket and state, the new process commits until its cursor reaches the old cursor `c`, and repeats check 1 with a different incarnation.
3. `{after: c, incarnation: <old>}` refuses `lag` with exactly `{after, incarnation, current_incarnation}`; on the same connection `{after: c, incarnation: <new>}` resumes.
4. `{incarnation}` without `after` refuses `invalid_argument`.

Break: `--mode restart` strips `incarnation` from every subscribe (check 3 red). The break sits in front of the class's own host and dials it per connection, so it spans the restart.

## 13. Ledger sources replay past the ring (class `durable`)

A product that keeps its events in a durable ledger (S1 `LedgerSource`, `cardo-subscriptions-v1.md`) serves it as a ledger source, and a client resumes from that ledger instead of resyncing.

- **Sources.** An `events.subscribe` connection follows one source. `kernel` is the owner's own stream (§11), durability `ring`. A product registers ledger sources at composition, each an S1 `LedgerSource` under a nonblank unique name (`kernel` is reserved), with a filter schema and a retention description, in one `LedgerSources` value it hands to the adapter (which declares it) and to the wire (which serves it). The set is fixed for the process; `registry.*` never changes it. A graph is never a ledger source.
- **Discovery.** Optional `sources`, sorted by `name`, one entry per source including `kernel`: `{name, durability: ring | ledger, retention, filter?}`. A `ring` source's `retention` is its ring bound and equals `ring`; a `ledger` source's is `{description}`. `filter` is the source's filter schema (`{"kind": "json"}` when none); `kernel` has none. `errors` has `source_unknown` and `source_unavailable`.
- **The cursor** of a ledger source is the ledger's own `{incarnation (string), seq (integer)}`, independent of `host_incarnation`, so it survives a kernel restart.
- **`events.subscribe {source, filter?, after?, incarnation?}`** for a ledger source: `after` and `incarnation` come together (either alone refuses `invalid_argument`); `graphs`, `kinds`, and `filter` on `kernel`, refuse `invalid_argument`; a filter the source rejects refuses `invalid_argument` with `details: {rule: "filter"}`; these spend the connection. An unknown name refuses `source_unknown`; a source that cannot answer refuses `source_unavailable`; these leave the connection open and unsubscribed. Admission with `after` reads one batch `b`: another incarnation refuses `lag` with `{source, after, incarnation, current_incarnation}`; `after < b.floor` refuses `lag` with `{source, after, floor}`; a cursor past the head (read at or after `b`'s snapshot, within the same incarnation, restarting admission at most three times) refuses `lag` with `{source, after, head}`. Otherwise the reply is `{source, incarnation, cursor: after, floor, host_incarnation}`. Without `after`, the stream starts after the head and the reply's `cursor` is it.
- **Lines** are `{"event": {"kind": "ledger.row", "source", "incarnation", "cursor", "row": {kind, identity, payload}}}` in seq order, and once, at the first read that returns no rows, `{"event": {"kind": "caught_up", "source", "incarnation", "cursor"}}`. The connection pumps `read_after` from its cursor and moves it to `max(cursor, scanned_through)`; a batch with rows is followed by another read at once, an empty one by a wait for the source's wake or 250 ms. Replay and live are one loop, so nothing is lost or repeated at a seam, and a slow client slows only its own pump. A stream ends with one `lag` line and a close when its cursor stops being valid: `{kind: lag, source, after, incarnation, current_incarnation}` after a replacement, `{kind: lag, source, after, floor}` when retention passed it. `source_unavailable` reads retry with backoff from 250 ms to 5 s.
- The `kernel` source keeps §11's refusal for an off-ring cursor, as does an owner with no `sources` key.

**Class assertions.** The class serves its own host, `cardo-proof serve --socket S --ledger L --protocol 3`, whose ledger source is `proof`, written from another process by `cardo-proof ledger --ledger L append | delete | prune`; N/A where the suite serves no ledger (cardo-ui).
1. `sources` has `kernel` (`ring`, retention equal to `ring`) and `proof` (`ledger`, a string `retention.description`, an object `filter`).
2. From c0 taken without `after`, after `ring.events + 64` appends and one interior delete, `{source, after: c0, incarnation}` streams every surviving row once, in order, then `caught_up`, and a new row arrives live.
3. A resume after the i-th row replays exactly the rows after it.
4. After a host restart, the c0 resume replays the same rows.
5. Another incarnation, an `after` past the head, and (after `prune`) an `after` below the floor each refuse `lag` with exactly their details, and each connection subscribes again; `after` without `incarnation` and `graphs` on a ledger source refuse `invalid_argument`; an unknown source refuses `source_unknown`.
6. `{source: "kernel", after: newest + 1_000_000}` refuses `lag` with §11's details.

Rust tests (`crates/cardo-proof/tests/ledger_wire.rs`) cover a hub-announced append, a mid-stream replacement and a prune ahead of a stalled reader. Break: `--mode durable` answers every ledger subscribe with `after` with a plausible `lag` (check 2 red).

## 14. Generic node operations (class `node_verbs`)

Five built-in writes under provider `cardo`, `fences_on: graph`, `effect: write`, each taking a whole-graph or node-scoped fence in `args.target`, staging core edits on the candidate and committing through the owning provider's rules like any edit, so a provider that refuses, refuses (`core_adapter/node_verbs.rs`, `node_verbs::edits`):

| op | args (closed) | semantics | refusals beyond the kernel's |
|---|---|---|---|
| `node.set` | `{graph, id, type, payload, domain?, links?}` | create the node, or replace its payload and domain layers whole; `links` is `{hierarchy: {parent, order}}`; on create the node is a root in every hierarchy `links` omits, on replace an omitted hierarchy keeps its link; an omitted `domain` keeps the current layer (`{}` on create) | `edit_refused`, `node_type_mismatch` |
| `node.patch` | `{graph, id, set?: {path: value}, unset?: [path]}` | set and remove dotted payload paths; at least one of `set`/`unset` | `edit_refused`, `node_missing` |
| `node.link` | `{graph, id, hierarchy, parent, order?}` | put the node under `parent` | `edit_refused`, `node_missing`, `parent_missing`, `parent_not_allowed`, `parent_type`, `order_missing`, `order_on_unordered`, `hierarchy_cycle` |
| `node.unlink` | `{graph, id, hierarchy}` | make it a root | `edit_refused`, `node_missing`, `root_not_allowed` |
| `node.remove` | `{graph, id}` | delete; children follow the hierarchy's `on_delete` | `edit_refused`, `node_missing`, `delete_has_child` |

- They act on a type declared `edits: generic`. Any other type refuses `edit_refused` with `details: {type, edits: "domain_only"}` before staging, so nothing changes; a type the registry does not know refuses `unknown_declaration`.
- `node.set` on a keyed type goes through the upsert key checks; `node.patch` of a key field, and a `node.set` changing an existing node's key, refuse `natural_key_mismatch`.
- Observation and `cardo.*` types are `domain_only` regardless; `registry.enable` refuses `edits: generic` on them (`activation_refused`, rule `generic_edits_reserved`).
- A receipt is issued as for any commit, with the operation's name as `operation`; query diffs follow.
- The reference domain declares `metric` and `ledger` generic and `signal` and `memo` `domain_only`; `ui` declares `leaf` and `mount` generic.

**Class assertions.** 1. `node.set` creates a `metric` (receipt `created`) and replaces it (`touched`). 2. `node.patch` `set` and `unset` change only those paths; a missing node refuses `node_missing` and changes nothing. 3. `node.link`/`node.unlink` on the `wiresuite` probe's hierarchies; an ordered hierarchy refuses `order_missing` without an order; unlinking a `root: false` type refuses `root_not_allowed` (N/A where the host declares hierarchies of its own, since the probe's `root: false` type would need a parent in each; cardo-ui proves it on its own tree). 4. `node.remove` deletes; `on_delete: refuse` with a child refuses `delete_has_child`; `cascade` deletes children in one receipt. 5. Every node operation on a `domain_only` type refuses `edit_refused` with `details.type` and changes nothing. 6. A stale node read on `node.patch` refuses `stale_read`; a stale whole-graph fence refuses `stale_revision`. 7. Provider rules still apply: on cardo-ui an island leaf without `binding.pane` refuses `edit_rejected` (`pane_law/island_binding`), a leaf patched to `resource` refuses `pane_law/resource_binding`, removing one of a container's two leaves refuses `pane_law/container_arity`. 8. `registry.enable` refuses an observation type with `edits: generic`. N/A where discovery declares no generic type, the probe aside. Break: `--mode node_verbs` answers `edit_refused` as success (check 5 red).

## 15. One refusal shape (class `refusal_detail`)

A refusal whose cause has violations carries `details: {"violations": [{path, rule, message, fix}]}`:

- `path` is a dotted path to the offending value relative to the request's `args` (`edits[1].value.n`, `target.fence.revision`, `payload.title`, `graph`, `owner`), or `""` for the whole request.
- `rule` is the rule name (`schema/type`, `schema/required`, `schema/enum`, `natural_key_conflict`, `hierarchy_cycle`, `pane_law/one_main`, …).
- `message` is the sentence for that one violation. A provider never puts structured data in it (design §8). The wire checks this on protocol 3 replies as they leave the owner (`cardo-runtime` `wire3/names.rs`, logged as `provider_contract_violation`). A refusal that leaves through cardo-agent's host (`cardo-agent-v1.md`) is not checked there.
- `fix` is a required string: one sentence that says what to send instead (design §6.2). Every violation cardo raises has one, built from what core knows: `stale_revision` names the current revision (`present revision 12 from a fresh read of the graph`), `stale_session` the current session, a schema rule the expected kind or values, `natural_key_conflict` the existing node's id and key, `owner_required`/`owner_unknown` an owner to name. A violation a provider raises with no fix is answered `fix: ""`, and the kernel logs `provider_contract_violation` (component `wire`). A provider gives one with `Refusal::invalid_fix(rule, path, message, fix)` or `Violation::with_fix(Value::String(fix))`. A provider may not carry structured data in `message` (design §6.2): a refusal or violation message that is a JSON object or array is served as written and logged `provider_contract_violation` with reason `a provider put structured data in message`; a product's own codes belong in discovery's `errors`.

A refusal keeps `code` and `message`; a refusal with no violations keeps whatever `details` it has (`{}` for `malformed_request` and `connection_subscribed`; §11's `lag` details). `activation_refused` carries one violation per rejected declaration with `path` into the declarations (`node_types[i]…`, a hint names its key, `hints.title_field`). `edit_rejected` from a provider's rules carries `{path: "", rule: <the provider's rule>, message}` unless the provider supplies paths (`ui` supplies the offending node id for the pane law). Node-payload paths are re-rooted to the edit that wrote the node (`edits[1].payload.title`); a domain-attribute violation re-roots under `payload`, a known imprecision.

**Class assertions.** 1. A schema violation in the write op's edit refuses `schema_refused` with `violations[0].path` naming the edit and field, `rule` starting `schema/` and a fix naming the expected kind. 2. Two violations in one batch are both listed in edit order (edit-kind schema violations refuse `input_schema` at `edits[i].<field>`). 3. `stale_revision` carries `{path: "target.fence.revision", rule: "stale_revision"}` and a fix containing the current revision. 4. `natural_key_conflict`'s fix contains the existing node id. 5. `activation_refused` on a bad hint carries the hint's path. 6. On cardo-ui a pane-law refusal carries `path` = the node id and `rule` = `pane_law/<name>`. 7. Every violation's `fix` is a string, non-empty for cardo's rules. 8. Refusals with nothing to say carry `details: {}`, and `envelope` and `fence` re-run green after this class. Client-write class; N/A where discovery's `errors` lacks `schema_refused` or `edit_refused`. Break: `--mode refusal_detail` blanks every `details` (checks 1–6 red).

**A panicked handler.** A panic in a Rust handler, or in an owner's rules while they apply or validate a call's candidate (including the re-run when commit rebases a node-scoped stage), refuses that call `handler_panicked`, and the kernel keeps serving (`crates/cardo-runtime/src/guard.rs`). Its details carry `panic: {payload, location}`, where `location` is `file:line:column` or null, and `effect`. A declared-write handler panic or output-schema failure is always `unknown`, including when no tracked mutation occurred: its key remains uncertain and a repeat answers `idempotency_uncertain` without invoking again. Unfenced handler panics also remain `unknown`. Other candidate-rule panics retain managed-effect accounting: `none` releases the key only when no effect may have landed. An ordinary returned refusal without tracked effects still releases its key. A panic in commit code after the rules passed ends the process. A restarted process exposes the new incarnation described in §12. Undo and redo restore history and run no product rules, so a product rules panic cannot reach them.

## 16. Idempotent operations (class `idempotency`)

- **Declaration.** An operation declaration may carry `idempotency: {field, horizon_s?}`: `field` a top-level string field of its input, `horizon_s` ≥ 1, default 3600. `registry.enable`/`reload` refuse `activation_refused` with rule `idempotency_field` when `field` is not such a field, and `idempotency_kind` for an `ingest` operation. The field stays in the arguments.
- **Discovery.** Every operation entry carries `idempotency`: `null` or `{field, horizon_s}`; built-ins are `null`. `errors` lists `idempotency_in_flight` and `idempotency_uncertain`.
- **Dedupe.** A command whose arguments carry `field` as a string is claimed under `(operation, key)` before dispatch, ahead of every fence, session and schema check. No row, or a released one: dispatched, now in flight. In flight: refused `idempotency_in_flight {operation, key}`. Done: answered with the stored result verbatim, with no `receipt` key and nothing dispatched. Uncertain: refused `idempotency_uncertain {operation, key}`. A succeeded command makes the row done; refused and unavailable release it only when no effect may have landed; uncertain or a refusal carrying `effect: unknown` makes it uncertain.
- **Where the table lives.** In the managed store (`cardo-store-v1.md` §3), shared by owner and unfenced calls. A kernel declaring idempotency gets a database automatically. Claims commit before dispatch and successful outcomes persist before answering. Finished calls replay after restart; unfinished calls become uncertain and repeat as `idempotency_uncertain`, never dispatching again. Done rows expire `horizon_s` after settlement; in-flight and uncertain rows are never pruned. Refusals release a claim only when no effect landed. A graph handler or rules panic after a managed write attempt has `effect: unknown` and retains its uncertain claim. Store and graph commits remain separate transactions. Protocol 2 embedders that supply no managed key table retain their incarnation-local keys.

**Class assertions.** On cardo-proof the operation is `nvext.stamp {target, id, request_id, tally?, marker?, hold_ms?}`. 1. Discovery reports `{field: "request_id", horizon_s: 3600}` for it and `null` for every built-in. 2. A held call cut off by a `registry.reload` of `nvext` refuses `registry_generation_moved` and changes nothing. 3. The same request lands once. 4. A resend under the same key with a refreshed fence lands nothing more and answers step 3's result with no receipt; so does the original request. 5. While a held call is live under a fresh key, the same request elsewhere refuses `idempotency_in_flight {operation, key}`. 6. With `horizon_s: 1`, a resend more than a second later lands again. N/A where no operation declares `idempotency`. Break: `--mode idempotency` strips each operation's declared field from later requests (red on "the call landed once").

**Product profiles (`cardo.wire-shared-profiles-v1`).** The assertions above are the reference case (`CardoProfile.keyed_cases`, `ReferenceStamp`). A product target supplies one keyed case per declared keyed operation (`Profile.keyed_cases`), read through its declared key field. Cutoff codes and key eligibility are observed, never stipulated; replays equal the complete first result with no receipt. A product horizon is never mutated: retention is its declaration plus a retained replay, and the expiry mechanics are a separately attributed neutral row. A missing case or hook is red, never N/A.

The additional class `durable-idempotency` (`conformance/store_suite.py`) starts
`cardo-proof store-fixture`, performs an unfenced keyed write, stops and starts
the process on the same root, and checks the repeat answers the stored result
while its durable effect count stays one. `forget_call_rows`, available only in
the reference redproof build through `CARDO_STORE_BREAK`, deletes wire-call
rows at open. The same replay assertion then fails because the handler runs
again; `just conformance` requires both the green run and this red proof.

## 17. Subscriptions in discovery and `subscriptions.status` (class `subscriptions`)

An owner has these only when the product composes a `cardo_store::subscribe::SubscriptionRegistry` with `CoreAdapter::subscriptions(registry)`; `cardo-subscriptions-v1.md` §7 owns the semantics.

- **Discovery** `subscriptions`: one `{consumer, class: "cursored", source, filter, must_see, mode: db | external}` per running cursored subscription, sorted by source then consumer, then one `{class: "live", count}` with the number of live subscribers (every kernel `events.subscribe` and `query.subscribe`).
- **`subscriptions.status {consumer?}`**, `fences_on: none`, `effect: read`, answers `{subscriptions: [entry], fences: {source: fence}}`. Every entry carries `consumer, class, source, filter, must_see, mode, state, cursor, head, floor, behind, catch_up_target, last_batch_at, last_error, retries, resets, uncertain, holds_fence, failure, updated_at`. A running entry's `state` is `catching_up | running | waiting | backoff | failed | stopped`; a dormant entry (a C3 row of a watched source with no running subscription) has `state: dormant`, `mode: null` and the row's cursor and `updated_at`. A fence is `{incarnation, seq, holder, holder_state: running | dormant, as_of}`. Times are UTC `YYYY-MM-DDTHH:MM:SS.mmmZ`.

**Class assertions.** The class serves `cardo-proof serve --ledger PATH --subscriptions --protocol 3` (consumers `proof.mirror` and `proof.stall`; `cardo-proof ledger --ledger PATH register NAME` writes a dormant must-see row); N/A where the suite serves no ledger. 1. Discovery lists both consumers with the six keys and one live entry, and opening a kernel stream raises `count` by one (closing it is not graded: that check flaked under load and was deleted, T-11440). 2. After 40 appends both report `cursor.seq == head`, `behind: 0`, `state: waiting`; the mirror holds the fence, `holder_state: running`. 3. After a poison row and 5 more, the mirror reaches the head and `proof.stall` reports `backoff`, `last_error {code: proof_stalled}`, `retries ≥ 2`, a cursor one below the poison row, `behind == head - seq`. 4. After `register proof.audit`, it is listed dormant with `holds_fence: true` and the fence names it `holder_state: dormant`; `{consumer: "proof.audit"}` answers it alone. Break: `--mode subscriptions` drops dormant entries and their fences (red on "listed dormant").

## 18. Cause on receipts (class `cause`)

- **The value.** A cause is a JSON object the kernel carries verbatim and never interprets: the ledger form `{source, incarnation, seq}` or a product form such as `{envelope_id}` or `{action_id}`.
- **Where it is supplied.** On the wire as the envelope field `cause` (§1); it is not an argument and never meets an input schema. A non-object cause refuses `malformed_request`, and so does any cause on a first-request subscribe. In process, `KernelCommand.cause`.
- **Where it is carried.** A receipt carries `cause` only when its command had one: in the receipt event's `detail`, in the reply's `receipt`, and in the `result` of an operation whose result is its receipt. Every receipt a command produces carries it: a commit, a worker operation's commit, a node operation, `graph.undo` and `graph.redo` (the undo command's own cause). A command that commits nothing carries it nowhere, and an idempotent replay has none. The event line's top-level `cause` stays the kernel command id.
- **Ingest.** An ingest result may carry `cause`; a committed run's receipt and its `ingest.settled` carry it (`{graph, binding, result, receipt_id?, edits, cursor_changed, quarantined?, cause?, error?}`). `LedgerIngest` fills it with the ledger form of the newest row the commit applied.
- **S3 fills it in.** A handler's `perform` runs inside a cause scope, the ledger form of its row, and `KernelClient::request` fills an absent cause from it; an explicit cause wins. `cardo_store::subscribe::cause(source, &Cursor)` builds the form.
- Receipts are not persisted, so a cause lives where its receipt does: the reply, the stream and the ring.

**Class assertions.** The class serves `cardo-proof serve --ledger PATH --subscriptions --protocol 3`, whose `proof.cause` consumer creates `cause-<seq>` in the graph a row names through its `KernelClient`, passing no cause. 1. A write with cause `{source: "proof", incarnation, seq: r}` answers a receipt with that cause, and its receipt event carries it under `detail`, reading back to row r. 2. `{envelope_id}` on a write and `{action_id}` on `graph.undo` come back on their receipts; no cause, no key; `cause: "x"` refuses `malformed_request`. 3. After `ledger cause G`, a receipt event that created `cause-s` carries `detail.cause == {source: "proof", incarnation, seq: s}`. 4. After `cardo-proof seats --ledger PATH put`, the `proofseat` binding's committed `ingest.settled` and its receipt carry `{source: "seats", incarnation, seq: h}`. Break: `--mode cause` strips every cause in both directions (check 1 red).

## 19. Ingest operations (class `ingest`)

`ingest.attach`, `ingest.detach`, `ingest.wake` and `ingest.status` are ordinary request lines with the shapes and results in `cardo-ingest-v1.md` §3.2, §4 and §7, where the graph is named `graph`. They take no `args.target`: a fence refuses `invalid_target`, an unknown argument `invalid_input`. An attach that resets returns its reset receipt's id as `receipt_id`. Calling an ingest operation directly refuses `invalid_argument` (`fence_required` first if it carries `"current"`). Settled runs reach `events.subscribe` as `ingest.settled`; source restarts and protocol violations as `ingest.source`. `ingest.status` reports, per binding, its `graph`, the nested source state, restart count, live pid, remaining backoff and last source error, `caught_up`, `catch_up_target`, `live_until_next_ms`, `resync`, `quarantine` and `quarantined` (§22). `ingest.attach {…, resync_every_ms}` (at least 1000) runs a resync pass every interval (projections v1 §2.1). A source gets its config on its first stdin line; stdin stays open, and it exits on EOF so a killed host leaves no watcher.

The reference host enables the toy provider `nvingest` with `source: {"entry": "nvingest_source"}`: `nvingest.tail {path, page_size?, pause_ms?}` tails an append-only file of `{"op": "upsert", "key", "value"?, "type"?}` / `{"op": "remove", "key", "type"?}` lines into `nvingest.fact` observations (root, natural key `key`, payload `{key, value?}`, domain `{source}`). The cursor is a byte offset; bootstrap folds the file to its end `C0` and lists facts in key order, a split listing carries `{listing_after, then: C0}`, and an unreadable or past-end cursor answers `{reset: true}`.

**Class assertions** (cardo-proof only, one named check per `cardo-ingest-v1.md` §12 bullet): split bootstrap with an append mid-listing, with and without a source; reset vs resume; pipelined requests after subscribe; wake → commit with latency; burst coalescing; the scheduler tick with no wake; `ingest.wake` refusals; reload catch-up with and without a live source; `none` rebuild; line removal; undeclared type; key conflict; coherent status mid-run; stream order; lag and recovery on a quiet host; source kill with no fact lost; append → commit with no manual wake. `rebased: true` is recorded `unreachable_over_wire`, because the lane serialises an ingest run's stage and commit. Each run writes `var/ingest-e2e/<UTC timestamp>.json` with each check's status and the recorded latencies, never thresholded. Break: `--mode ingest` eats `ingest.wake` with a plausible ok and drops `ingest.settled` from streams.

## 20. A Rust feed resumes after a restart (class `ingest_ledger`)

`cardo-projections-v1.md` §8 owns the claim: a Rust feed (`LedgerIngest` over an S2 ledger) that resumes after a restart loses no fact, and resumes rather than resets. The class serves its own host, `cardo-proof serve --ledger PATH --protocol 3`, with the `proofseat` binding (projections v1 §9), restarts it mid-feed and compares the projection with the ledger. The runtime-level test is `crates/cardo-proof/tests/ledger_ingest.rs`. Break: `--mode drop_cursor_write` drops the run's cursor write.

**Host breaks.** `skip_sweep`, `snapshot_pages`, `more_means_caught_up` (§21, §22) and `no_span` (§27) are breaks inside the host: the class serves `target/debug/cardo-proof-redproof`, built with cardo-proof's `redproof` feature, with `CARDO_RUNTIME_BREAK` and `CARDO_PROOF_BREAK` naming the mode, and `break_proxy.py` forwards unchanged.

## 21. Rebuilt projections equal the live one (class `rebuild_live`)

`cardo-projections-v1.md` owns the semantics (F2). The class serves `cardo-proof serve --ledger PATH [--clock FILE] --protocol 3`; `--clock FILE` reads the runtime's and the projector's now from FILE, an RFC 3339 time the class rewrites. Three legs each drive the live `ingest_only` projection, snapshot its observation nodes by `(type, natural key)` with payload and domain attributes, restart the host (durability `none`), rebuild to the same head and require an empty diff: the main leg (appends, interior deletes of read rows, compaction, a prune, `live_until` expiry by time and by an expired upsert); the deleted-unread leg (a key's only row deleted before ingest reads it, graded after a resync pass that started after the deletes); the interleaving leg (a key updated between a pass's pages). N/A where the suite serves no ledger. Breaks, each red on its leg: `skip_sweep` (host), `no_resync` (the proxy strips `resync_every_ms`), `snapshot_pages` (host).

**Node type `live_until: "<attribute>"`.** An observation type may name one of its family's string domain attributes holding an RFC 3339 time, or `null` for live until removed. Activation refuses `live_until_attribute` otherwise. Every discovery node type carries `live_until`. An unparseable value refuses the batch `ingest_edit_refused`.

## 22. `bootstrapping` (class `bootstrapping`)

- **`graph.open {…, ingest_only: true}`** requires `rebuildable: true` (`not_rebuildable` without it). Only the graph's ingest runs commit to it; every other write (a write operation, a node operation, `graph.undo`, `graph.redo`) refuses `projection_read_only` before it stages. Reads and `ids.provision` still answer.
- **`reports_catch_up: true`** may be declared only by an ingest operation (`operation_reports_catch_up` otherwise); every discovery operation carries it. The ingest call carries `catch_up: {target}` until the binding has caught up since its attach or reset, the result `caught_up: bool` (required) and optionally `catch_up_target: {incarnation, seq}`, the first of which the runtime keeps until the next attach or reset.
- **The flag.** Where it exists (projections v1 §5), `graph.query`, `graph.inspect` and the graph's `resync` entry carry `bootstrapping`; a graph without the flag carries no key. Every change of it in either direction is a `graph.bootstrapping` event with `detail: {graph, bootstrapping}`, including at the open of an `ingest_only` graph, at an attach that turns a ready graph back, and at a reset.
- **Quarantine** (`cardo.ingest-unit-isolation-v1`, ingest v1 §3.3): each binding status has `quarantine` (from the committed cursor node, or `[]`; at most 1,024) and `quarantined`; an entry is `{type, key, error: {code, message}, since_ms, last_ms, attempts}`. `ingest.settled` carries `quarantined` when non-zero; `edits` counts committed edits only.

**Class assertions.** `graph.query` reads `true` from the open and during a slow bootstrap; an `ingest_only` graph refuses a domain upsert `projection_read_only`; the events are `{true}` at the open and then one `{false}`; a re-attached binding resumes behind a backlog and samples its target; with a writer that outpaces ingest, the flag clears once the cursor reaches the target; a second binding's attach emits `{true}` at once. Break: `more_means_caught_up` (host; the flag clears on `more: false`), red on "the flag clears once the cursor reaches the catch-up target".

## 23. One batch creates seats and their runtimes (class `keyed_one_batch`)

Key-addressed targets in `upsert` (ingest v1 §2.1.1). On the `proofseat` model: one bootstrap run's receipt creates the seats and their runtimes, each runtime under its seat in `proofseat.lineage` with `seat_ref` holding the seat's id; re-naming a seat whose state is unchanged commits a run that touches only the cursor node, and a `query.subscribe` on either type gets no diff. No break.

## 24. An absent target is refused at its edit (class `keyed_unknown_target`)

A runtime whose seat is absent refuses `unknown_target` at `edits[1].hierarchies.proofseat.lineage.parent` and commits once the seat exists; `seats runtime-first` emits a child before its parent and is refused at `edits[0]`. No break.

## 25. A removed seat takes its runtimes (class `keyed_cascade`)

`seats remove` appends one row naming the seat, and the seat's runtimes leave through `seat_ref`'s `on_delete: cascade`. No break.

## 26. Re-upserting under another parent moves the node (class `keyed_relink`)

Re-upserting a runtime under another seat moves it and keeps its id. No break.

## 27. `perf.snapshot`, a kernel's own profile (class `perf`)

`{"op": "perf.snapshot", "args": {}}` is unfenced, needs no graph and is answered by the wire before dispatch. Its result is `{taken_at_ms, uptime_ms, process: {cpu_ms, max_rss_kb, threads?}, spans: {<name>: {count, total_us, max_us, cpu_total_us?, cpu_max_us?}}, ticks: {}, host?}`. Every counter is cumulative since the process started; there is no reset, and an agent diffs two snapshots for a window (`max_us` cannot be windowed). `process.threads` holds each live thread's CPU by name (macOS and Linux). `cpu_total_us` and `cpu_max_us` are thread CPU sampled around the work, omitted when unsampled.

Spans cardo-runtime records: `op.<operation>` per wire request, named by the protocol 3 operation the client sent (`op.graph.inspect`), from the parsed request to the written reply line; `commit` around every graph commit (command, worker operation or ingest run); `subscription.deliver` per diff or event batch written to one subscriber; `ingest.<binding>.call`, `.commit`, `.settle` and `.run`; `owner.readback`, `owner.capture` and `owner.fanout`. Slow ingest runs emit `warn` `ingest.slow_run` (default 250 ms wall or 100 ms CPU, at most once per 60 s per binding, configured by `perf::configure_slow_runs`).

**Class assertions.** R1 takes snapshot A; S subscribes on the class's graph; W makes one write and, once S has its event, N `graph.inspect` calls and one more request; R2 takes snapshot B. Against A: `op.graph.inspect.count ≥ A + N`, `commit.count` and `subscription.deliver.count ≥ A + 1`, `op.perf.snapshot.count ≥ A + 1`, `process.cpu_ms ≥ A`, `uptime_ms > A`; every span has `max_us ≤ total_us`; discovery lists `perf.snapshot`. Break: `no_span` (host), red on "inspect calls are counted".

## 28. Held operations are answered by id (class `held_answers`)

- An operation declaration may carry `holds: true`: its answer may take as long as it chooses, and a client does not expect it before the answers to later requests. Only a `kind: command` operation an owner serves may declare it (`activation_refused`, rule `holds_kind`, for an `ingest` one); a router host operation cannot hold. Every discovery operation carries `holds`; every built-in is `false`.
- Admission stays in line: parsing, owner routing, the fence and `KernelClient::request` happen in line and in arrival order, and their refusals are answered in line.
- When the admitted operation holds and the connection is not subscribed, the wire does not wait: the call is outstanding and the wire reads the next line. The answer, when it comes, is written as one whole line, exactly the line an in-line answer would have been. Answers to operations that do not hold arrive in request order; a held answer arrives at any point after admission, matched by `id`, so a client's outstanding ids differ.
- A connection has at most 16 outstanding calls; at the bound the wire stops reading that connection until one is answered.
- Outstanding calls may be addressed to different owners. When the connection ends with calls outstanding (EOF, a failed write, `session.shutdown`), the wire cancels each with `KernelClient::cancel` and discards their replies. An outstanding call whose owner is retired or lost is answered with whatever its reply channel yields.

**Class assertions.** On cardo-proof the operation is `nvext.wait {hold_ms, marker}` (`effect: read`, `holds: true`), addressed to an open graph. 1. Discovery reports it with `holds: true` and every other operation `false`. 2. On one connection, `registry.discover` sent behind an outstanding `nvext.wait {hold_ms: 2000}` answers first, and the held answer follows no sooner than 2 s after it was sent. 3. Three `graph.query` calls pipelined behind an outstanding wait answer in order. 4. Hanging up with a wait outstanding settles its command `cancelled` within 1 s, not after the hold. 5. On the routed fixture, a request naming owner `b` is answered behind owner `a`'s outstanding held call, and discovery's `errors` has no `calls_outstanding`. N/A where no operation declares `holds`. Break: `--mode held` withholds every line that follows a holding request until its answer has passed (red on "the fast call answers before the held call").

**Product profiles (`cardo.wire-shared-profiles-v1`).** The assertions above are the reference defaults (`CardoProfile.held_fixture`, `ReferenceHeld`). A product target supplies its own held lifecycle (`Profile.held_fixture`) for its actual declared held operation and checkpoint. The suite keeps the raw ordering and ids, correlates a native Long's cancellation by its `call.list` identity (`failure.details.call`) within a harness observation window, and grades the routed fixture as a separately attributed neutral row on an attested cardo-proof. A missing hook is red, never N/A.

### 28.1 Independent long operations (class `long_operations`)

A command declared `long: true` also declares `holds: true` and `timeout`, a positive finite number of seconds. It is either unfenced (`fences_on: none`) or a graph read. A long graph write refuses `long_write` with a fix directing it to a short write through `ctx.app`; a missing or invalid timeout refuses `invalid_timeout`.

Each Python call starts a separate process from its module's interpreter and captured source generation. It exits and is reaped before the call ends. Its deadline or `call.cancel` kills only this process: the module's short-handler process and its programs retain their processes. A reload leaves the call on its captured generation. `kernel.unload` and `kernel.stop` cancel the affected calls. Disconnect cancels that connection's held calls and preserves an uncertain durable claim when work was taken. Rust long handlers have an independent thread and must honour the supplied cancellation signal; cardo waits for the thread to return.

- `call.list {}` answers `{calls: [{call, op, directory, elapsed_ms, timeout}]}` for calls still running.
- `call.cancel {call: CALL}` waits for the worker to end, then answers `{call, cancelled: true}`. An unknown id refuses `call_unknown`.
- `call.started {call, op, caller}`, `call.progress {call, value}` and `call.ended {call, outcome}` appear on the event stream with its usual cursor and incarnation. `caller` is the admitted opaque JSON value, or `null` when absent. A host Caller opening replaces the envelope caller before dispatch; without it the envelope value passes through. Progress is an ephemeral event, not a durable output record. Running-call state changes before its event is announced. `outcome` is `succeeded` or the terminal refusal code.
- `call_cancelled` and `call_timeout` carry `details: {call, effect, violations}` with one violation whose rule is the refusal code. Its fix for `unknown` says to read back what the operation changes before repeating it and that a repeat with the same idempotency key answers `idempotency_uncertain`; for `none`, it says the call did not run and can be repeated. `effect` is `none` before the handler is taken and `unknown` after, unless a Rust handler explicitly sets it. A killed Python long call is `unknown`.
- `limits.long_calls` in the module's manifest (`module.json`, or the legacy `app.json`) bounds its independent calls, default 8; an extra call refuses `long_calls_full` before dispatch. Rust's parts and `App` opening use `Limits::long_calls`, also default 8.
- Idempotency is the same durable claim as §16: a live repeat refuses `idempotency_in_flight`; a repeat after the owning kernel died refuses `idempotency_uncertain`. A finished call replays its stored result. Calls are never resumed after kernel restart.

`conformance/long_suite.py` grades real per-call Python processes and a parts-composed Rust owner. The red reference build activates the three named host breaks through `CARDO_RUNTIME_BREAK`; each must fail its lifecycle or ordering assertion, rather than startup.

## 29. Resources (class `resources`)

- **Declaration.** A node type may declare `attachable: {transport: "tmux-attach", fence: [payload fields]}`. `transport` admits exactly `tmux-attach`; `canvas-stream` parses and is refused (`activation_refused`, rule `transport_unsupported`). A `fence` naming an undeclared payload field refuses activation (`attach_fence_field`). A host re-asks when a fence field changes and never reuses a descriptor across the change.
- **Discovery.** An attachable type lists `attachable`; `resource.attach` is listed and dispatched only while some enabled type declares it. `errors` lists `not_attachable` and `resource_unavailable`.
- **`resource.attach {graph, id, mode?}`**, `fences_on: graph`, `effect: read`, takes no fence (`invalid_target`) and commits nothing. `mode` is `read-only` (default), `normal` or `take-control`; any other value refuses `invalid_argument`. The result is `{transport, revision (the node's updated_revision at issue), descriptor, handshake?}`; `handshake` is `{begin, end, args?}` naming two `fences_on: none` operations. It refuses `node_missing`, `not_attachable` (with `details.type`, also when no attacher is composed for the type) and `resource_unavailable` (with `details.reason`: `ended`, `remote` or `no_tty`). A product composes one attacher per attachable type with `CoreAdapter::attacher` (`core_adapter/resources.rs`).
- **Descriptors** are the attacher's own, an open set read by `descriptor.transport`: tmux `{socket, target: "<session>:<window>", mode, argv?, label?}` (an `argv` is an absolute `tmux`, an attach verb, `-S` equal to `socket`, `-t` equal to `target`, none of the suite's `FORBIDDEN_TOKENS`), hrc-pty `{transport: "hrcpty", socket?, mode, argv, label?, bindingFence}`, and hrc-stream `{transport: "hrc-stream", node, argv}` for a terminal on another node.

**Class assertions.** 1. Discovery as above, and enabling a `canvas-stream` type refuses `transport_unsupported`. On cardo-proof's `wiresuite.terminal`, against a tmux server the class starts: 2. the answer has `revision` equal to the node's, a descriptor that validates, names the node's socket and window, is `read-only` by default and resolves on its socket, and the attach changes nothing; `mode: normal` answers `normal`. 3. After a commit changing a fence field, the new revision. 4. A type with no `attachable` refuses `not_attachable`. 5. Once the window has ended, `resource_unavailable {reason: ended}`. N/A where no type is attachable. Break: `--mode resources` drops the window suffix from `descriptor.target`.

## 30. The server library and reference hosts

- `cardo_runtime::wire3::bind(client, owner, socket)` takes an already-composed owner `KernelClient` and the owner's name and binds the socket; `bind_routed(router, socket)` serves a router's owners (§3). Both return a `WireServer`. `WireServer::run()` serves until the listener fails or `WireStop::stop` is called; dropping it removes the socket file. `WireServer::with_current` (fill in `"current"` for operations the product maps; not wire contract) and `with_ledger_sources` (§13) apply to a single-owner server; a routed one uses the router's `current` and `ledger_sources`.
- The Rust module is `crates/cardo-runtime/src/wire3/`. `wire3/mod.rs` owns the envelope, owner routing and the connection loop; `wire3/names.rs` is the one place protocol 3's names meet the owner's, and builds every violation's fix. Socket plumbing, held answers and subscription streams live in `wire3/transport.rs`. The ledger pump lives in `crates/cardo-runtime/src/ledger.rs`.
- `cardo-proof serve --socket PATH [--routed [--no-default]] [--ledger PATH [--subscriptions | --clock FILE]]` serves the nonvisual reference domain, the `nvext` and `nvingest` worker providers and the attachable `wiresuite.terminal` probe type, as the suite's `cardo` target and own-host classes need. Its single owner is `proof`; the routed fixture's owners are `a` and `b`.
- `cardo-ui [--socket PATH] [--root DIR] [--instance NAME]` is a `cardo-app` kernel that serves the `ui` domain (§31) with one owner, `ui`, on protocol 3. Its ready line is `{"graphs": ["ui"], "mount", "pid", "protocol": {"major": 3, "minor": 0}, "socket", "status": "serving"}`.

## 31. The `ui` domain and `cardo-ui`

`crates/ui-domain` (provider `ui`) and `crates/cardo-ui`, composed as `CoreAdapter<UiRules>` with `Format::new("ui", 1)`, no workers, no ingest. On start it opens the graph `ui` per-commit at `<root>/state/cardo-ui/<instance>/graphs/ui.doms.json` (root as `docs/cardo-lattice-v1.md` §9.1), loading it when the file exists, so a killed host restarts at its last committed revision under a new session. It is the suite's `cardo-ui` target, with write op `ui.apply_batch` and fixture graph `ui`; the suite opens scratch graphs under other names. No `ingest` class.

- One hierarchy, `tree`: ordered, `sort_key: authored`, `on_delete: cascade`. Node ids are client-chosen (`ids.provision` is available).
- Types: `window` (root; `{title}`), `workspace` (under `window`; `{name, color?, archived}`), `slot` (under `workspace`; `{placement: left | main | right | bottom, shown}`), `tab` (under `slot`; `{title?, layout?, color?, hidden, kind?: plain | project, project?}`), `container` (under `tab` or `container`; `{direction: horizontal | vertical, ratio (0 < r < 1)}`), `leaf` (under `tab` or `container`; `{kind: empty | island | resource | shell, binding: {pane?, instance?, mount?, document_id?, id?, type?, key?, cwd?}, state}`) and `mount` (root; `{name, socket, documents: [string], generation}`, natural key `name`). These are the provider's payloads and keep their field names under protocol 3. `leaf` and `mount` are `edits: generic`, the rest `domain_only`.
- The graph holds structure, identity (`binding`), plugin-owned leaf `state` and a container's split `ratio`; window frames, slot widths, scroll, focus and selection are host state keyed by node id.
- The pane law, checked in `UiRules::validate` on the whole candidate, refuses `edit_rejected` with `path` = the node id and rule `pane_law/one_main` (one `main` slot, at most one slot per placement per workspace), `pane_law/container_arity` (a container has exactly 2 children), `pane_law/island_binding` (an island leaf has `binding.pane`) or `pane_law/resource_binding` (a resource leaf has `binding.mount` and `binding.id`). Each violation carries its own fix sentence, naming the node and what to send (`ui.create a slot with placement main under workspace ws1`). Its own error is `ui.unknown_node`, with the fix to name a node the graph holds. The provider declares a guide, `layout`.
- One write operation, `ui.apply_batch {edits}` (`fences_on: graph`), answering `{}` beside the receipt, with the edit kinds `ui.create {id, type, payload, parent?, order?}` (`order` required with a parent, `order_missing`; a root type for no parent, `root_not_allowed`), `ui.patch {id, set, unset?}`, `ui.move {id, parent?, order?}` (a cycle is `hierarchy_cycle`), `ui.remove {id}` (children cascade), and the kernel's `upsert`/`remove_by_key` for `mount`. Reads are `graph.inspect` and `graph.query`; `order` values are the kernel's fractional keys, computed from the neighbours' `links.tree.order`.

## 32. Thin receipts

A graph readback has `extent` `full` or `changed`. Full readbacks carry `authored: {"nodes": [...]}`; changed readbacks carry `authored: {"changed": [...]}` and omit `nodes`; `authored` keeps its Rust result envelope (`{"Ok": ...}` or `{"Err": ...}`). Receipt events (worker completion, undo and redo, ingest commits and resets) carry changed readbacks under `readback`: the whole post-commit node of every surviving id in `detail.created ∪ detail.touched`, once each, in id order; apply `detail.deleted` first, then upsert `authored.changed`. `graph.opened` is full; `graph.closed` and `ingest.source` carry an empty changed list; snapshots, `resync` and `graph.inspect` are full. Since 3.7 every readback of an open graph, full or changed, carries the same-state `history` (§6.1); `graph.closed` carries none. Seed a cache from a full read and patch it on every receipt; close clears it and open reseeds it. `query.subscribe` deletes then upserts with the node-local row projection, equal to a full re-filter. `conformance/thin_receipts.py` records the size, delta, query, ring/perf and reset gates as JSON artifacts.

## 33. Explicitly unsupported

- Aliases between protocol 2 and protocol 3, on a socket or in a declaration; a kernel serving both on one socket.
- A per-connection owner selection; an owner's own `graph.inspect` or any provider operation that renames, aliases or shadows a built-in (design §8).
- `where` operators other than equality; joins; aggregation.
- Replay past the ring from a ring source; a durable kernel journal. A ledger source replays past the ring (§13).
- Resuming a `query.subscribe` by cursor; it re-snapshots.
- Merged rings or cursors across owners; cross-owner fences or references; routing by `graph` inside args; client-initiated retirement.
- Generic node operations on observation, `cardo.*` or `domain_only` types; a `force` flag past a provider's rules. Several `node.*` operations commit together only through `graph.batch` (§7.1).
- A batch across graphs or owners; a batch inside a batch; a stage held open between requests (design §5.7).
- Machine-applicable fixes: `fix` is a sentence, and nothing in the kernel applies it.
- Out-of-order answers for an operation that does not hold; a wire operation to cancel a call; a hold deadline enforced by the wire; a configurable outstanding bound.
- `canvas-stream` or any frame transport; a second resource kind.
- Reset of perf counters; sampling profilers; grading span values.
- Localised messages.

## 34. Deferred

| Item | State |
|---|---|
| Receipts that separate accepted / committed / persisted / replied | Not built; the journal is deferred (semantics §12). A receipt is the commit receipt. |
| Currentness fields on results | Not built; semantics §9 gives currentness to cardo-execution. |
| The `key`, `children` and `all` read predicates | Not built until a writer that contends needs them (ingest v1 §10). |
| `cardo help`, `help search` and `cardo <mount> card` | The CLI verbs that print §4.2 (design §5.2), T-13565. `cardo <mount> describe` prints §4.1's `{operation}` and `{type}` reads. |

Derived work (lattice v1 §9.5, r21) is served by kernels filling `App::derived`. Their discovery declares `job.start` (graph fence, optional opaque `context`), `job.status` (job id), `job.result` (job id, optional `allow_stale`) and `job.cancel` (job id). Commit responses and receipt details carry `scheduled: {job_id, binding}` or `scheduled: {error}`. The binding carries `fence: {graph, session, revision}`, `registry_generation` and unchanged `context`.

Protocol 3 `resync` adds a `jobs` list from the same owner snapshot: each row identifies its job, graph and revision and has one `state` (`queued`, `running`, `succeeded`, `failed`, `canceled`, `obsolete`), with no `current` member. Every state change emits `job.changed`. Invalidation caused by a commit or graph lifecycle change shares that change's cause; a completion is an independent owner event, without a graph commit. `job.result` refuses `result_not_current` unless the state is `succeeded`, or `allow_stale` is true and product invalidation explicitly retained that payload. Late bytes are released; `job.status` keeps their arrival facts and opaque diagnostics. Protocol 2's resync reply is unchanged. `conformance/derived_suite.py` grades eager commit invalidation and graph-session replacement; its two break proxies must fail those assertions.

### Kernel-source discovery (lattice §7.1)

A whole `registry.discover` includes `feeds: [{name, graph, operation, source,
state}]` for declared kernel-source bindings. `source` is `{app, owner?, ledger}`
or `{app, owner?, query}`. Feed state is current runtime state, including
`source_unavailable`, and is read each time. Each node type also includes the
read-only `address_fields: [{field, type}]` projection of its payload schema;
`type` is null when unspecified. Container paths use `[]` for array elements
and `.*` for map values. A client reconstructing declarations from discovery
omits this computed member, as it omits `provider` and `fences_on`.
Protocol 2 discovery retains its existing keys.

### Product profile applicability (T-13595)

The conformance profile owns the flags of every host argv it supplies through
`Profile.host_flags(argv)`; the default is the reference host's protocol/root
flags. A profile may return no flags. Suite-created hosts use `serve_host`.

Classes derive graph, client write, generic edit and history applicability from
native discovery and the graph policy actually opened by the profile. A kernel
without graphs, types or graph/ingest operations grades graph classes n/a with a
reason. Suite probe types cannot manufacture that capability. An ingest-only
batch or history write is graded by its clean refusal. A product write without
a generic type is still graded for batch atomicity using its own graph handler.
Node identity comparisons use the profile's logical mapping; physical ids remain
the sorting key of saved files and rows. Create-only refusal probes require a
declared create operation; upsert's replacement behaviour is not a duplicate
create error.

The repository's conformance gate also grades a served reference profile through
its shared product-host lifecycle, with module prefixes distinct from provider
fixtures. Red proofs select the applicable assertion path: writable batches prove
order and atomicity; an ingest-only batch proves the refusal shape. Classes that
need an absent capability do not enter the red-proof denominator.

Discovery compatibility: an actual configured default, including a single-owner `App` kernel, retains default-owner discovery and card identity. With no configured default, ownerless discovery uses the shared kernel catalog, including zero or multiple active owners; it never chooses a first or sole frame. Named discovery is unchanged. `Call.registry` always captures the kernel's registry.
