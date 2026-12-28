# cardo wire, protocol 3

This page is the whole wire for protocol 3: what a client sends to a kernel over a socket, and what the kernel answers. It is enough to write a client or a server in any language.

It fixes only what is visible on the socket. [`cardo-core-semantics-v1.md`](cardo-core-semantics-v1.md) is the authority on what fences, commits, the registry, history, receipts and persistence mean. [`cardo-ingest-v1.md`](cardo-ingest-v1.md), [`cardo-projections-v1.md`](cardo-projections-v1.md) and [`cardo-subscriptions-v1.md`](cardo-subscriptions-v1.md) own the semantics of ingest, projections and ledger sources, and this page owns their wire shapes. [`cardo-lattice-v1.md`](cardo-lattice-v1.md) §1 is the vocabulary; "lattice" below means that document. On this page a *host* is the program that a kernel runs in, such as a Rust binary that embeds one.

The reference hosts are `cardo-proof`, a test domain, and `cardo-ui`, the UI graph (§31). Both serve protocol 3, and no other version is served.

**Versions.** The current version is **3.14**. Within protocol 3, names, codes and schemas are only added.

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
| 3.5 | Persistence facts on each graph, lock handoff on save, `copy` on save, guarded close, and replacement of an open graph under the same id. | §8.1 |
| 3.6 | An optional whole-graph fence on `graph.save`, for save, save-as and copy. | §8.2 |
| 3.7 | `history: {undo_depth, redo_depth}` on graph readbacks and on the snapshots given to a module's graph handlers. | §6.1 |
| 3.8 | Operation `errors: [{code, description}]` in declarations and discovery. Refusals `operation_unimplemented`, `command_template_invalid`, `command_var_unknown`, `command_executable_relative`, `command_graph_operation`, `definition_mismatch`, `command_output_invalid` and `command_failed`. | §4; lattice §3.5.1 |
| 3.9 | Request member `credential`. Refusal `credential_unknown`. | §1.2 |
| 3.10 | `modules` and `modules_failed` in `kernel.status`, and `modules` in the `record` it answers. Rows have the shape of `dirs` and `dirs_failed` rows. A module whose last hot edit was refused while its earlier version still serves stays under `modules`, with its serving state and `refused_edit: {code, message, violations, at}`. `modules_failed` lists only refused modules that serve nothing. `dirs` and `dirs_failed` keep their own split. | lattice §9 |
| 3.11 | `module: "<name>"` on a provider in discovery and on each operation a module provides: its interface operations, its command bindings, and its programs' operations, an entry program's included. It is absent for built-ins and for providers compiled into a kernel. Provider names do not change. A module's `kernel.status` row lists every operation it provides. `registry.discover` takes `module` beside `card: true`. The owner card is grouped by module, and the kernel's lifecycle operations are on the base card. | §4.1, §4.2 |
| 3.12 | `build` in the registry record and in `kernel.status`'s `record`. `version` on `modules`, `modules_failed` and `dirs` rows, and on the registry record's `dirs` rows. Each is null when it is not known. | lattice §4, §10 |
| 3.13 | `log` in the registry record and in `kernel.status`'s `record`: the kernel's log file. Null when the kernel does not say. | lattice §4, §9.1 |
| 3.14 | `resync {nodes: false}` leaves out every graph's nodes. | §11 |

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

`conformance/wire_suite.py` grades a kernel. It uses only the Python standard library and talks to the kernel over its socket, never through an in-process API. Four classes are in `conformance/discovery_suite.py` and one is in `conformance/long_suite.py`. Each class checks the section named beside it. In the first two files it is a function of the same name, and that function is the full list of what the class asserts. `long_operations` is all of `long_suite.py`.

```sh
just conformance    # both reference hosts: each class green, then each class red under its breaks
python3 conformance/wire_suite.py --target cardo --socket PATH --workdir DIR
python3 conformance/discovery_suite.py --target cardo --socket PATH --workdir DIR
```

- **Targets.** `cardo` is `cardo-proof serve --routed`. `cardo-ui` is the `cardo-ui` kernel. `wire_suite.py --target live` runs three read-only checks of its own against any running kernel (`just conformance-live PATH`). `--class NAME` runs one class of `wire_suite.py`.
- **Several hosts.** `--socket` repeats. The classes then spread over several hosts of one build and one set of flags, one class at a time per host, with `discovery` last. Each socket needs a directory of its own.
- **Profiles.** A profile tells the suite how to use one target: its write operation, its fixtures and how to start it. Cardo keeps the reference profiles. A product keeps its own profile and fixtures, and passes them with `--profile FILE`.
- **N/A.** A class is N/A, counted apart from green and red, when the target gives it nothing to grade. The suite derives this from the target's discovery and from what the profile can serve.
  - A client write operation is a `command` with `effect: write` and `fences_on: graph` from a provider other than `cardo`. A kernel that declares none is N/A for `fence`, `revision`, `atomicity`, `persistence` and `refusal_detail`. The report line is `N/A <target> <class>: no client write op declared`.
  - Built-ins and ingest operations are not a client write surface. No kernel needs to add one for the suite's sake.
- **Red proofs.** `--prove-red` runs each class that has a break mode against a kernel that is broken in that way, and requires the class to fail on its own claim. A crash does not count. A class that is N/A on a target has no red proof there.
  - Most breaks are modes of `conformance/break_proxy.py`, a proxy in front of the served kernel. Those marked *host* are inside the kernel (§20).
  - `wire_suite.py` and `discovery_suite.py` write `<log-dir>/<class>.red.log`, or `<class>.<mode>.red.log` for a class with several modes, as `{class, break_mode, went_red, claim, at, failure}`. `just conformance` leaves them in `var/wire-red/v3`, `var/wire-red/v3/cardo-ui` and `var/wire-red/v3/discovery/<target>`.

| class | section | break mode(s) | what the break does |
|---|---|---|---|
| `envelope` | §1 | `envelope` | answers an unparseable line with id `"0"`, not `null` |
| `owners` | §2 | `owners` | strips `owner` from every request |
| `routing` | §3 | `routing`, `unowned_detach` | swallows the fixture's retirement; refuses `session.shutdown` with `owner_required` |
| `discovery` | §4 | `discovery`, `discovery_errors` | drops the write operation and empties `node_types`; drops `malformed_request` from `errors` |
| `undescribed_argument` | §4.3 | `undescribed` | answers an `undescribed_argument` refusal as a success |
| `examples` | §4.3 | `example` | answers an `example` refusal as a success |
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
| `ingest_ledger` | §20 | `drop_cursor_write` | strips the ingest cursor from a saved file before it is opened again |
| `rebuild_live` | §21 | `skip_sweep` (host), `no_resync`, `snapshot_pages` (host) | each fails one leg of §21 |
| `bootstrapping` | §22 | `more_means_caught_up` (host) | clears the flag on `more: false` |
| `keyed_one_batch` | §23 | none | |
| `keyed_unknown_target` | §24 | none | |
| `keyed_cascade` | §25 | none | |
| `keyed_relink` | §26 | none | |
| `perf` | §27 | `no_span` (host) | records no spans |
| `long_operations` | §28.1 | `long_serial`, `long_timeout_restarts_handler`, `long_cancel_leaves_process` (all host) | each breaks one lifecycle or ordering rule of §28.1 |
| `held_answers` | §28 | `held` | withholds later requests until the held answer has passed |
| `resources` | §29 | `resources` | drops the window from `descriptor.target` |

On a kernel with no client write operation and no generic type, `batch` runs behind `batch_readonly` instead of its two modes. `ingest` is the reference host's own class and is not run on `cardo-ui`. `perf` has no red proof on `cardo-ui`.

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

- `caller` is opaque. Before dispatch the kernel *admits* a caller for the request, which is this value unless something below replaces it. Cardo does not interpret it or enforce authority with it. The host may replace it through its Caller opening ([`cardo-app-guide.md`](cardo-app-guide.md)), and handlers and `call.started` get the admitted value. A product's own code may act on it.
- `client` never changes admission or what an operation does.

**A success** is `{"id", "ok": true, "result"}`, plus:

- `generation`, the registry generation (§9), when the request reached an owner, on every reply of a subscribed connection, and on the kernel-wide catalogue of §2;
- `receipt`, when a command committed. The operation's declared output stays in `result`. The built-ins `node.*`, `graph.undo` and `graph.redo` answer the receipt itself as `result` too;
- `fence`, on a provider's graph read (§4.4).

**A refusal** is `{"id", "ok": false, "error": {"code", "message", "details"}}`, with exactly those three keys in `error`, plus `generation` as above. `details` is an object, and §15 says what it holds.

**Malformed requests** refuse `malformed_request`, and the connection goes on:

- a line that is not a JSON object or not UTF-8, with `id: null`;
- any member other than those above;
- a `cause` that is not an object, an `owner` that is not a non-empty string, or a `credential` that is not a string;
- a missing `op`, or one that is not a string.

**Unknown names.** An operation no one declares refuses `unknown_operation`, whatever its arguments. The fix names up to three declared operations with a close name. Spellings from protocol 2 are refused, not translated: operations `document.*` and `owner.select` refuse `unknown_operation`; the argument `document_id` refuses `invalid_input` on an owner's operations, and `invalid_argument` on `registry.discover`; the fence kind `whole_document` refuses `invalid_target`; `events.subscribe {documents}` refuses `invalid_argument`; and an operation declared with `fences: "document"` refuses `invalid_input` at `registry.enable` and `registry.reload`.

**The first request.** A subscribe must be the first request on its connection (§10, §11). These do not use up the first request: `owner.list`, a host operation (§3), a blank line, a request refused because its owner could not be resolved, and a subscribe refused `lag`, `source_unknown` or `source_unavailable`. Any other request does, a malformed one included.

**Logs.** A kernel writes one JSON line per request, `rpc.request`, to its host's log sink.

- It has the `op`, `client` and `caller`, and so do the lines of a stream. `op` is the name the client sent. A missing `client` or `caller` logs `unknown`. A `caller` that is not a string matching `[A-Za-z0-9._:@/+-]{1,128}` logs `invalid`, and the request is still served.
- An admitted subscription logs `rpc.stream.open` and `rpc.stream.close`, the latter with the stream's full duration. Its events are not logged one by one.
- Successful `perf.snapshot` and `subscriptions.status` calls are logged at most once a minute per client, caller and operation. The next line carries the `suppressed` count. Failures are always logged.

**File descriptors.** A server that runs out keeps its open connections and accepts again when a descriptor frees. Until then new connections wait unanswered, except that macOS closes the one whose accept failed. It logs `rpc.accept_waiting` at `warn`, at most every ten seconds. `App::run` raises the process's soft open-file limit at start, up to 65536 within the hard limit, and logs `open_file_limit.raised`. Child processes inherit it.

**Naming the caller.**

- A client library that is given no caller resolves one, in this order: the component name the process declared (Rust only, next point), `CARDO_CALLER`, `PRAESIDIUM_CALLER`, `ASP_HANDLE`, then `tty` or `unknown`. It passes over an environment value that the log would call `invalid`. This holds for the `cardo` CLI, `cardo_client` and Python's `cardo.live.Client`. Set `CARDO_CALLER` to name your own program; the other two variables are older names. On Windows a Rust client says `tty` only for a real console, so in a Git Bash (MSYS) terminal window it says `unknown`.
- A Rust host declares its component with `cardo_runtime::declare_component("component-name")` before it starts workers.
- A child process that cardo starts never inherits `CARDO_CALLER`, because a program that knows only the older name could not override it. It gets the host's component in `PRAESIDIUM_CALLER`. If the host declared none and was itself started with `CARDO_CALLER`, the child gets that caller in `PRAESIDIUM_CALLER`. Otherwise it inherits the two older variables as they are. A host starts its other children with `cardo_runtime::component_command(program)` for the same effect.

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

- **Routing.** A request with `owner` goes to that owner. A request without one goes to the default owner. With no default, it refuses `owner_required`. A name the kernel does not list refuses `owner_unknown`. Both refusals carry `details: {owners: [<live names>], violations: [{path: "owner", rule: <code>, message, fix}]}`, and the fix names an owner to send, or with no live owner says to wait for `owner.list` to show one.
- **`owner.list {}`** needs no owner. It answers `{owners: [{name, started, attached?}], default: <name or null>}`. `attached` holds the router's own presence labels, and is omitted when the router reports none. Any argument refuses `invalid_argument`. It is answered on a subscribed connection too. It is not listed in discovery.
- **Discovery** describes the owner the request reaches (§4). With no owner named and no default, a `cardo-app` kernel answers from one immutable catalogue shared by the whole kernel, whether it has no owners or several. Those answers contain no owner's graph, fence or jobs, and their history for `since` is separate from any named owner's. It never picks an owner to stand in for the kernel. A Rust router that does not implement `OwnerRouter::app_catalog` refuses `owner_required`.
- **Subscriptions** carry `owner` once, on the subscribe, and stay with that owner for their life (§11).
- **`session.shutdown`** needs no owner. It answers `{detached: true}` and closes the connection. Calls still held on the connection are cancelled and not answered.
- **Isolation.** An owner's graphs, discovery, resync, subscriptions, queries, operations, fences, event ring (§11), incarnation (§12) and receipts are its own. No cursor is translated between owners. A fence from one owner is refused by another exactly as a foreign fence is (§5).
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
- A collision with an owner's operation refuses `duplicate_operation` on discovery and on every call that reaches that owner, except `registry.disable` and `registry.reload`, which can repair it, and no ambiguous catalogue is published. It is checked against the owner's current registry generation.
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
  "protocol": {"major": 3, "minor": 13},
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
- Lists are sorted by `name`, `errors` by `code`, and `feeds` by graph and then name. §17 gives the order of `subscriptions`. Each entry of `operations`, `node_types`, `node_families`, `hierarchies`, `edit_kinds` and `errors` names its `provider`.

**An operation**

- `operations` lists every operation the owner answers. Built-ins are listed under provider `cardo`. `resource.attach` is listed only where a node type is attachable (§29), and `subscriptions.status` only where the kernel has a subscription registry (§17).
- No provider may rename, alias or shadow a built-in. `registry.enable` and `registry.reload` refuse a declaration that uses a built-in's name with `activation_refused`, and the violation (`duplicate_operation`) names the operation. A host operation refuses `duplicate_operation`, and a module interface file `name_reserved`.
- `kind` is `command` or `ingest`. Every built-in is a `command`.
- `effect` is `read` or `write`. A declaration that does not say is `write`.
- `fences_on` is `graph` or `none`: a kind, not an id. A declaration that does not say is `graph`.
  - `graph` means the operation is addressed to a graph. A write presents a fence on it, and a read names it as `graph` in its arguments.
  - `none` means the operation is addressed to the owner alone and takes no fence. A fence refuses `invalid_target` or, on `registry.discover`, `resync`, `perf.snapshot`, `events.subscribe` and host operations, `invalid_argument`. Two exceptions: `session.shutdown` ignores a fence, and an unfenced operation that a Rust host maps to a graph's current state (`App::current`) is held to one if the client sends it.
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
- `parents` is `{<hierarchy>: {types, capabilities}}`: which nodes may be a parent, by type or by a capability they list in their own `capabilities`. `root` says whether a node may have no parent. `ports` names the points of a node that a `port_reference` can hold.
- A hierarchy's `sort_key` is `"authored"`, `{"domain": <path>}`, or null when it is not `ordered`. Its `on_delete` is `refuse` or `cascade`.
- `hints` is a closed object: `{title_field?, summary_fields?, icon?, sort?: {field, dir: asc | desc}}`. Field names are dotted paths into `payload`, or `domain.<field>`. `registry.enable` and `registry.reload` refuse a hint that names an undeclared field (`activation_refused`, rule `hint_field`). Nothing in the kernel reads hints.
- `address_fields` is computed ([below](#kernel-source-discovery-lattice-71)).
- `errors` lists the codes that cardo and the providers declare. Cardo's own are the same on every kernel. Among them are `owner_required`, `owner_unknown`, `lag`, `source_unknown`, `source_unavailable`, `idempotency_in_flight`, `idempotency_uncertain`, `not_attachable`, `resource_unavailable`, `edit_refused`, `file_exists`, and the graph codes `graph_unknown`, `graph_open`, `graph_mismatch`, `graph_name_mismatch`, `graph_required`, `graph_not_open` and `cross_graph_batch`. Treat a code that is not in the list as a plain refusal.

**Schemas.** The content model (`crates/cardo-core/src/schema.rs`) is what appears under `payload`, `input`, `output`, `schema` and `domain_attributes`. Its kinds are `number`, `integer`, `boolean`, `string`, `enum`, `object`, `array`, `reference`, `reference_or_literal`, `port_reference`, `address`, `json`, `map`, `file_in` and `file_out`. Every schema node may carry `description`, served only when it is non-empty. Core semantics §3.3 owns the kinds and their options, such as bounds, patterns and defaults.

- An **`object`** is closed: a field it does not declare is refused. `required` lists the fields that must be there, and `nullable` those that may hold null. Apart from the entries of a `nullable_values` map, no other value may be null, `json` included.
- A **`reference`** value is a node's id, or a list of ids when its `cardinality` is `list`. A **`reference_or_literal`** is `{"ref": <id>}` or `{"literal": <value>}`. A **`port_reference`** is `{"node": <id>, "port": <name>}`, or a list of them.

- **`map`** is `{"kind": "map", "values": <schema>, "nullable_values"?: true}`. The value is an object with string keys. Each value satisfies `values`, checked at `<path>.<key>`.
  - `values` may not hold references (`activation_refused`, rule `map_reference`), whatever `nullable_values` says.
  - `nullable_values: true` (since 3.4) admits an entry whose value is `null`. It is kept verbatim and is distinct from an absent key. Every other entry still satisfies `values`. When the member is absent or false, a null entry is refused. It is omitted when false.
  - The map itself is never null.
- **`file_in`** and **`file_out`** hold `{"path": <absolute path>}`, a file on the kernel's own filesystem, and nothing else.
  - An absolute path starts with `/`. There is no form that carries bytes, and no size limit. Any other value is a schema violation (`schema/kind`), whose fix is `send <path> as {"path": <an absolute path on the kernel's filesystem>}`.
  - `file_in` belongs in an operation's `input` and `file_out` in its `output`. The other way round, or either in a node payload, refuses `activation_refused`, rule `file_kind`.
  - The kernel never reads or writes the file for a provider. The handler does.
- **`address`** is `{"kind": "address", "type"?}`. Its value is `{mount, owner?, graph, id}`, all non-blank strings, which names a node in any kernel. A bad one is `schema/address`.

Checking whether an operation exists reads the owner's catalogue. It admits no command, settles nothing and moves no event cursor. An adapter without `DispatchAdapter::inspect_discovery` falls back to `registry.discover`.

**Checks.** The class numbers its assertions:

1. The result has the members shown above. `sources` and `subscriptions` may be absent. `protocol` is `{major: 3, minor: 13}`.
2. Operation names are non-empty and unique. Each entry has valid `fences_on` and `effect`, a `kind`, a `provider`, a string `description`, an `output`, and an `input` that is an object schema. The built-ins from `graph.*`, `ids.*`, `registry.*`, `resync`, the subscribes and `session.shutdown` are present as the table lists them.
3. The profile's write operation is present as a `write` with an input, and its read operation (`nonvisual.inspect` on `cardo-proof`, `graph.inspect` on `cardo-ui`) as a `read`.
4. `node_types` is non-empty and each entry is well formed. Every hierarchy that `parents` names is declared.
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

- **Refusals.** An unknown name refuses `unknown_declaration`, with one violation at `operation`, `type`, `guide` or `module`. The fix names up to three close ones, or a declared one when none is close. For `module` it lists the loaded modules. Everything else refuses `invalid_argument` with a fix that lists these forms: two arguments other than `module` beside `card: true`, an unknown argument, an empty name, a `since` that is not a non-negative integer, or a `card` that is neither `true` nor `"base"`.
- **`since`** compares `providers`, `operations`, `node_types`, `node_families`, `hierarchies`, `edit_kinds` (by `name`) and `errors` (by `code`). `added` and `changed` map each of these to its whole entries, and `removed` to the names that are gone. One with nothing to report is absent.
  - The kernel keeps the last 16 discoveries it answered per owner, and starts afresh when an owner is retired. It answers any other generation whole, including one it has never answered.
  - Only the registry generation versions discovery. Opening or closing a graph changes no entry. The live state in `feeds` and `subscriptions` changes without a new generation, and `since` does not report it.
- **Guides** are declarations, `[{name, text}]`. Names are unique across providers and text is not blank (`activation_refused`, rules `collision` and `blank_guide`). A module's `guides/` files are declared this way. The whole result does not list them: `{card: true}` lists their names, and `{guide}` reads one.

### 4.2 The card (class `card`)

A card is the compact text an operator loads to use a kernel. `cardo_runtime::wire3::card` generates it from discovery. Only the base card has fixed lines.

**An owner's card** (`{card: true}`):

- The first line is `owner <name> · protocol 3.14 · generation <n> · graphs: <open graphs>`, with `none open` when there are none, and ` (app-written)` after a graph the application writes. The card of a kernel-wide catalogue (§2) starts with `Kernel`, and its answer has no `owner` member.
- Then comes one section per module, in name order, and then one per provider that is not a module. A module that has an entry program is one section under the module's name, whichever provider its operations are under.
- A section starts with `module <name> <version> · <first line of its guide>` or `provider <name> <version>`, leaving out a part that has nothing to say. A module's version is its interface provider's. Its guide is the one named after it, or else its first.
- Below the heading come:
  - one line per node type, `name(fields) key: … under <hierarchy>: <parents> generic  description`, with ` <type>.<path> -> address(<type or *>)` before `key` for each address field;
  - one line per operation, `name(arguments) <effect>[, ingest][, no graph][, holds][, N examples]  description`;
  - one line per other guide, `name: first line`;
  - one line of the section's own error codes.
- A signature lists required fields bare, then optional fields with `?`. A declared `default` is shown as `=value`.
- A module with nothing under its heading gets no section. Its name goes on one closing line, `modules without operations: <names>`. A provider with nothing to list has no section.
- Built-ins, base errors, the base provider's types and the lifecycle operations are left to the base card. The lifecycle operations are provider `kernel`'s `call.cancel`, `call.list`, `kernel.health`, `kernel.load`, `kernel.reload`, `kernel.status`, `kernel.stop` and `kernel.unload`.

**One module's card** (`{card: true, module: NAME}`, `cardo <mount> card MODULE`) is the owner card's first line and that module's section, with descriptions as declared. It works for a module that has no section on the owner card.

**The base card** (`{card: "base"}`) is what is the same in every kernel. It has fixed lines for addressing, what a kernel and a module are, how to learn a kernel, fences, writes, the refusal shape and the CLI's exit codes. It lists, grouped as `family.{verb, verb}`, the names of every built-in that every kernel has (not `resource.attach` or `subscriptions.status`), of the lifecycle operations, and the base types. It keeps every name whatever is cut, and points to `describe NAME` for signatures, prose and examples. It is built in process from the base provider (`cardo_runtime::wire3::card::base()` needs no kernel), so it is the same on every kernel of one cardo version. Its budget is 1,500.

**Budget.** Tokens are estimated by rule (`card::estimate_tokens`), not with a model's tokenizer. A word (letters and `_`) is one token per six characters, rounded up. A run of digits is one per three. Every other visible character is one. Whitespace is free.

- An owner card's budget is `40 × (operations + types) + 100 + 30 × sections`: 100 for the first line, and `40 × (its operations + its types) + 30` for each section. A module without a section still counts as one. A module card's budget is `40 × (its operations + its types) + 100`.
- Each section is fitted on its own, at the first of four levels that fits: as declared; descriptions cut to their first sentence; first sentences, with each signature cut to a count of its fields, and a type's addresses, key and parents left out; names, with the count of fields and an operation's effect.
- If the whole is still over, the largest section that can be cut further is cut, until the whole fits. Budget left over then restores cut sections one level at a time, the cheapest first.
- When a section is cut, the first line ends `· cut: <sections> to first sentences; <sections> to first sentences and field counts; <sections> to names`, naming only the levels used. A module card is cut as a whole, and its first line ends `· cut to <level>: <tokens> tokens over <budget>`.
- In the answer, `tokens` is the estimate for the text served, `budget` is the total, and `cut` says whether anything was cut.

### 4.3 Described arguments and checked examples (classes `undescribed_argument`, `examples`)

- **`undescribed_argument`.** `registry.enable` and `registry.reload` refuse a provider that has an operation with an undescribed input field, at any depth: object fields, array items and map values. The refusal is `activation_refused`, with one violation per field at `operations[i].input.fields.<name>[.items.fields.<name>…]`, rule `undescribed_argument`, and the fix `give <name> a description: one sentence on what the value means`. Its message has one line per field, with the operation's name and the input path. The check runs before the owner sees the request, so a refused provider changes nothing. A `cardo-app` kernel applies the same rule at start to the providers compiled into it, and at load to a module's handlers. A Rust host that binds the runtime without `cardo-app` is not checked.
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
- That check gets each node of the type that a write creates or changes, in any graph, before the commit. `graph.undo` and `graph.redo` run no checks. Rust rules can also prepare checks, as `{provider, check, value, path}`.
- A missing provider, or a prepared check that is not declared, refuses `check_missing`, naming both. A value that fails refuses `extension_validation_refused`, with every check's violations in the shape of §15. Nothing is committed, and a batch dry run runs the checks too.
- A check receives a value and a read-only registry, and no graph.
- Checks do not run when a saved file is opened, when a migration rewrites nodes, or on ingest. An ingest edit that creates or changes a node of a `validate: true` type refuses `ingest_edit_refused`.

There is no wire operation for checks. Lattice §3.15 and [`cardo-app-guide.md`](cardo-app-guide.md) §11 say how to write them.

## 5. Fences on writes (class `fence`)

A fence names the state a client observed. Every write to a graph presents one. A write whose fence is stale when the kernel dispatches it is refused and changes nothing. Below, a write's edits are *staged* on a *candidate*, a private copy of the graph, and the commit makes the candidate the graph. The fence then holds until the commit. A module's Python handler lets other writers commit while it runs; see [below](#a-modules-python-handlers).

**Where fences come from.** A read's fence is `{"kind": "whole_graph", "graph", "session", "revision"}`, and a client sends it back unchanged. `graph.inspect`, `graph.query`, `resync` entries, subscription diffs and the details of `stale_page` all carry `fence` in this shape, and the result of `graph.open` is one.

**Where the fence goes.**

- Send it as the request's top-level `target`: `{"fence": {...}}` (since 3.2). `graph` stays inside `args`. If both name a graph they must agree, or the write refuses `cross_graph_batch`.
- The older place, `args.target`, is still accepted, except on an operation of a provider other than `cardo` that declares an input named `target`. There `args.target` is that input, and the fence goes only at the top level.
- Giving the fence in both places refuses `invalid_argument`.
- In a batch, the batch carries the fence. A call may contain `args.target` only as such a declared input.

**Refusals.** Each of these changes nothing: not the session, the revision or any node.

- No fence refuses `target_required`. A missing fence never means last write wins. The message says that a write presents the fence returned by a read of the graph. The violation is at `target.fence`, and its fix says to read the graph with `graph.query`, or any other read of it, and send the returned fence as `args.target.fence`. For an operation that declares a `target` input, the fix names top-level `target.fence`. A write that names no graph at all refuses `graph_required`. The CLI also prints `pass --fence TOKEN from a read of this graph`.
- An old or future revision refuses `stale_revision`. Its message and violation name the graph, the revision presented and the current one.
- A session the graph does not have refuses `stale_session`. The session is checked before the revision. It is a fence, not a credential.
- A fence that names another graph is refused: `cross_graph_batch` when it disagrees with `args.graph`, `graph_unknown` when no such graph is open, otherwise `stale_session`.
- An unknown key or fence kind refuses `invalid_target`. So does a missing member.
- `target: "current"` refuses `fence_required`. Only code inside the kernel's process may use it.
- An argument the operation does not declare is refused: `input_schema` on a provider's operation, `invalid_input` on a built-in.

**Node-scoped fence.** `{"kind": "node_scoped", "graph", "session", "reads": [...]}` holds a write to the nodes it depends on, not to the whole graph.

- A read is `{"kind": "node", "id", "revision"}`, meaning the node exists with that `updated_revision`, or `{"kind": "absent", "id"}`. Other keys and read kinds refuse `invalid_target`; `key`, `children` and `all` are not built.
- A read that no longer holds refuses `stale_read`, and nothing changes. Commits to other nodes do not make the fence stale.
- A read may be older than the graph: the write is staged on the graph as it is now. If the graph moves between stage and commit, the commit applies the edits again to live state and repeats the checks. Its receipt then carries `"rebased": true`, which is omitted when false. The kernel does the two together for a wire client, so only in-process code sees this.
- The receipt says `fence: "node_scoped"`.
- It is accepted for writes made of core or Rust edits, the node operations (§14) included, and for a loaded module's handlers. `graph.undo` and `graph.redo` refuse it `invalid_argument`, because they restore the whole graph, and so does an operation served by a worker process that a Rust host configured (`CoreAdapter`), as opposed to a loaded module.

#### A module's Python handlers

This holds for the write handlers of a module's `operations/` files and programs. The kernel checks the caller's fence when it dispatches the call. The handler then runs on a snapshot, and other writers to the graph do not wait for it. What happens when one of them commits in the meantime depends on the caller's fence:

- **Whole-graph.** The handler's edits commit under the same fence. Any other commit made while the handler ran refuses the call with `stale_revision`, exactly as if the fence had been stale when it was sent. Nothing changes, and the caller reads again and decides again.
- **Node-scoped.** The edits commit under a node-scoped fence made of the caller's `reads`, the nodes the handler read through its `graph` argument, and the types it queried there. A queried type covers every node of that type, whether or not the query matched it. A commit that touched one of those refuses the call with `stale_read`. After any other commit the call lands on the newer graph, including an edit to a node that neither the caller nor the handler read. `reads: []` holds only the session and what the handler read.

A handler that proposes no edits answers its value, whatever happened to the graph while it ran, because there is nothing to refuse. So do reads and operations that declare `fences: none`.

The kernel's rules run on the graph as it is at the commit. The call is also refused if the registry changed while it ran (`registry_generation_moved`), or if the graph was closed or replaced.

A slow handler on a graph that is written often may be refused every time under a whole-graph fence. Send a node-scoped fence whose `reads` are the nodes the decision rests on.

**Edit kinds of the kernel.** A domain's edit batch may accept these beside its own. On the reference host they go in `nonvisual.apply_batch`'s `edits`. Semantics are in core semantics §2.11.

- `{"kind": "upsert", "type", "key": {field: value}, "payload", "domain"?, "hierarchies"?}` finds a node by its natural key. It replaces the node's payload and domain attributes and keeps its id, or creates the node with a minted id, `<type>-<n>`. Omitting `domain` sets the domain attributes to `{}`.
- `hierarchies` is `{<hierarchy>: {"parent": <target> | null}}`. It places the node under a parent. A `<target>` is `{"type", "key": {field: value}}` ([`cardo-ingest-v1.md`](cardo-ingest-v1.md) §2.1). A created node is a root in every hierarchy it does not name. A target with no live node refuses `unknown_target`.
- `{"kind": "remove_by_key", "type", "key"}` removes a node. For an absent key it does nothing.
- An unknown or missing member in either edit refuses `edit_rejected`.
- An identical upsert changes no node. The write still commits, so the revision advances.
- The receipt lists the created, touched and deleted ids.
- Putting a node by id, which the runtime uses for the ingest cursor, is not an edit kind. Use `node.set` (§14).

**Keys on a node type.** `natural_key: [field]` names string, integer, enum or boolean fields of the payload or the domain attributes. `observation: true` marks a type that can be rebuilt from its source. A type named `cardo.*` is reserved: `registry.enable` and `registry.reload` refuse it (`activation_refused`, rule `reserved_name`).

| code | when |
|---|---|
| `stale_read` | a node-scoped read no longer holds |
| `natural_key_conflict` | two nodes of one type would have one key |
| `natural_key_mismatch` | the `key` of an `upsert` or `remove_by_key` names fields other than the declared key, or a key field in an upsert's content differs |
| `natural_key_missing` | a node of a keyed type lacks a key field |
| `natural_key_undeclared` | `upsert` or `remove_by_key` on a type without a key |
| `not_rebuildable` | a type that is not an observation, in a rebuildable graph (§8) |
| `node_type_mismatch` | a put by id onto an existing node of another type, as `node.set` can do |
| `id_reissued` | a staged upsert minted an id that `ids.provision` issued before the commit; send the write again |
| `unknown_declaration` | an upsert of an undeclared type |

## 6. Revisions and history (class `revision`)

- A created graph starts at revision 0. One opened from a saved document starts at that document's revision (§8).
- A commit advances the revision by exactly one and has a receipt id. A read then shows that revision and the committed nodes. Receipt ids are counted per open graph, so they repeat across graphs and after a reopen.
- A write that succeeds without proposing an edit may commit nothing. It then has no receipt and the revision stays. That is so for a module's Python handler, for a batch, and for a Rust handler that returns no edits. A Rust handler that returns an empty list of edits does commit a revision, as `nonvisual.apply_batch {"edits": []}` does.
- `graph.undo` and `graph.redo` also advance the revision by exactly one, never backwards, and restore the authored nodes verbatim.
- A fresh edit discards what could be redone, so `graph.redo` after it refuses `history_unavailable`. So does `graph.undo` with nothing left to undo. Neither refusal changes anything.

### 6.1 History readback (protocol 3.7)

`history: {undo_depth, redo_depth}` says how many steps the owner has kept. Both are non-negative integers. It is on `graph.inspect`, on each available graph in `resync`, on the `readback` of events (§32), and on the snapshot given to a module's graph handler. The counts come from the same owner state as the revision and fence beside them, and full and changed readbacks of one state agree.

- **What is kept.** The graph's history policy decides: `"full"` keeps every step, `{"bounded": n}` at most `n` undo steps, and `"none"` nothing, so both counts are 0. Opening, loading or replacing a graph starts a new session with empty history. A migration at open is a commit, so it can leave one step. A commit clears redo.
- **When it is absent.** The owner gave no observation: a kernel older than 3.7, a closed graph, a readback that was not made from an open graph, or the candidate given to a rule. `0` is a measured count. A client must not put zeros, a receipt's `undo_depth` and `redo_depth`, or revision arithmetic in its place. A receipt's depths describe the state that receipt acknowledged.
- **It grants nothing.** A depth is no ownership, reservation or right to undo another client's step. `graph.undo` and `graph.redo` still need a current whole-graph fence. One observed before another client moved the graph refuses `stale_revision`, or `stale_session` after a replacement, whatever the depths are now.
- **In a batch.** A worker's snapshot holds the nodes as the earlier calls left them, under the committed graph's fence. Its `history` is the committed graph's too. Dry runs, stages and candidates get no receipt and no history.

## 7. Atomic batches (class `atomicity`)

A write commits whole or not at all. When one edit in an operation's edit list is refused, the graph is unchanged, valid earlier edits included.

### 7.1 Queued batches (class `batch`)

`graph.batch {graph, calls: [{op, args}], dry_run?}` runs several writes on one graph as one commit.

- **What a batch runs.** A call is a node operation (§14) or a provider's operation with `kind: command`, `fences_on: graph`, `effect: write`, no `idempotency` and no `holds`. Anything else refuses the batch `batch_call_unsupported` with the call's index: a read, an unfenced operation, a host operation, an ingest operation, a keyed or held one, or any built-in other than `node.*`. Every call is checked before any call runs. A module's Python handler runs in a batch like any other, and there the batch's fence holds until the commit.
- **Arguments of a call.** They omit `graph` and the fence. A stray `graph` refuses as an undeclared argument (§5). `args.target` is accepted only as a provider operation's declared input; elsewhere it refuses `invalid_input`. An unknown operation refuses `unknown_declaration`. A call to a worker that the host configured needs the batch to have a whole-graph fence (`invalid_argument`).
- **One fence** covers the batch, whole-graph or node-scoped (§5). It is checked before the first call. Without one the batch refuses `target_required`. A batch is never rebased.
- **One candidate.** The calls apply in order to one candidate, and each reads the graph as the calls before it left it. A node operation finds the nodes they set, a Rust handler reads the candidate, and a worker's snapshot holds the candidate's nodes under the graph's whole fence. Schema and structure are checked as each call's edits are applied. The domain's rules run once, on the final candidate. Other writers to the graph wait from the first call until the batch commits, is refused or times out.
- **One commit.** The batch makes one revision, one receipt (`operation: "graph.batch"`) and one undo step, or nothing. The answer is `{"result": {"results": [...]}, "receipt"}`, with one result per call in order. A node operation's result is `{}`, and a provider operation's is its answer. A batch whose calls propose no edit has no receipt.
- **Refusals.** A refusal from a call refuses the batch with that call's own code, message and violations, and `details.call: {index, op}`. A refusal by the final rules belongs to no call and has no `call`. A call that panics refuses `handler_panicked` with its `call`; a panic in the final rules has none (§15). Ids that a call provisioned stay issued when the batch refuses, except in a dry run.
- **Dry run.** `dry_run: true` runs the same calls and the same checks, then stops. It makes no revision, receipt, undo step, event or derived work. It answers `{results, changed: {created: [node], changed: [node], deleted: [id]}}` with whole candidate nodes. Its refusals have the same `details.call`. Nothing is held between requests. A minted id may differ when the batch is committed, so provision an id first when a later call needs it. The CLI takes `batch FILE --fence TOKEN --dry-run`. Python's `app.batch(fence=..., live=True)` dry-runs the growing list after every call and commits when the block ends cleanly.
- **Handlers** must depend only on the candidate and their arguments. They really run in a dry run, and a later request may reuse their results.
- **Reused prefixes.** A connection may keep its last successful dry-run candidate, keyed by its fence and exact calls. A longer dry run or a commit that starts with the same calls runs only the rest. Otherwise every call runs again.
  - There is one candidate per connection. The kernel may drop it at any time, and does so on a commit, undo, redo, close, registry change or `ids.provision` for the graph. A refused dry run keeps nothing.
  - A batch that is not a dry run uses its own connection's candidate if it matches, and drops every other one for the graph. So does any other operation on the graph, a provider's read included, even if it is then refused. `graph.query`, `graph.inspect` and `resync` do not.
  - The time the kept calls took counts against the same deadline. A timeout is wall time, so its outcome is not repeatable.
  - `Limits::batch_cache = false` turns this off for a kernel under test. Neither the wire nor a deployed kernel's configuration has a switch for it.
- **Bounds.** At most 1,000 calls (`batch_too_large`, `details: {calls, max}`), and at least one (`invalid_input`).
- **Deadline.** One deadline covers the calls, from the first to the last. Time spent waiting for other writers does not count, and the deadline does not bound the final rules or the commit. Discovery declares it as `batch_seconds_max`, 30 by default (`cardo_app::Limits::batch_seconds`). A batch past it refuses `batch_timeout`, with `details.call` for the call that was running and `details.seconds`, and commits nothing.
  - A worker's call is bounded by what is left of the deadline, and by the worker-call limit (`cardo_app::Limits::worker_call`, 3 s by default). A Rust handler runs on the owner, so the deadline is judged when it returns.
  - The checks of types that declare `validate: true` run after the last call, under the worker-call limit and not the deadline.
- **Discovery.** `errors` lists `batch_call_unsupported`, `batch_too_large` and `batch_timeout`.
- **CLI.** `cardo <mount> batch FILE --fence TOKEN` sends a batch from a file with one `{op, args}` per line.

## 8. Persistence and sessions (class `persistence`)

**The saved file.** `graph.save` writes one graph as a JSON file. It has exactly the keys `{cardo_doms: 1, format, format_version, document_id, revision, nodes}`, nodes in id order, then a trailing newline. `format` and `format_version` are the kernel's own, `document_id` is the graph's name, and `revision` is the graph's revision, the number the wire reports. The format is the same for every protocol version (core semantics §8.1). The class expects `format_version` 1, which both reference hosts use.

**Loading** is `graph.open` with `source`. It restores the saved nodes and revision and starts a new session, whose token starts with `s-`. A migration run at open is a commit, so it adds one revision. A write fenced by a session from before the load refuses `stale_session`. A file with another `cardo_doms`, `format` or `format_version` refuses `format_unsupported`, and one that does not parse refuses `codec_invalid`. Either leaves an open graph untouched.

**`graph.open {graph, durability, history?, source?, initial?, rebuildable?, ingest_only?, replace?, discard?}`** answers the new graph's fence, `{kind: "whole_graph", graph, session, revision}`.

- **`durability`** is one of:

  | value | meaning |
  |---|---|
  | `{"mode": "explicit_save", "path"?}` | saved when a client calls `graph.save`. With no `path`, a `source` becomes the save path. |
  | `{"mode": "per_commit", "path"}` | every commit is written to `path` before it is acknowledged |
  | `{"mode": "none"}` | never saved: `graph.save` refuses `save_mode` |

- **An open does not read `path`.** To continue from an existing file, name it as `source` too. If a file is already at `path` and `source` is not that same file, the open refuses `file_exists`, whatever `initial` or another `source` holds, and the file is left as it was. A replacement (§8.1.4) may keep the file that its graph already has. Two spellings of one file, such as a symlink, count as the same.
- **`history`** is `"full"` (the default), `{"bounded": n}` or `"none"` (§6.1).
- **`source`** is a file to load. **`initial`** (since 3.3) is a complete saved document sent inline, in the same form as the file. They exclude each other: `invalid_argument`, before any file is read. `initial` passes the same admission as a file: format, id, revision, schema, migrations and rules. Integers are kept exactly. A decimal with more digits than a double holds may change in its last digit, where a file is read exactly. It is never a fallback save path. With neither, the graph opens empty.
- **`rebuildable: true`** marks a graph that can be thrown away and rebuilt, because ingest fills it (§22). It refuses `not_rebuildable` for a node whose type is not `observation: true`, other than `cardo.ingest_cursor`. `durability: none` requires it (`not_rebuildable`) and takes no `source` (`invalid_argument`), but it may take `initial`.
- **`ingest_only`** is in §22. **`replace`** and **`discard`** are in §8.1.4.
- **Locks.** An open with a `source` or a durability path locks those files (§8.1.2). A `cardo-app` kernel keeps its own graphs in one directory, and each such open also locks `<graph>.doms.json` there, the managed file. A `none` or pathless `explicit_save` open with no `source` takes no lock and creates no file.
- **Other refusals.** `graph_open`: the graph is already open, or one of its files cannot be locked, usually because another graph or kernel has it. `format_required`: a `source`, `initial` or `per_commit` on a kernel with no format. `graph_name_mismatch`: the document's graph is not the one named.

**`graph.save {graph, path?, copy?}`** answers `{graph, path}` and remembers `path` as the save path. With no path given or remembered, it refuses `save_path_required`. Only an `explicit_save` graph can be saved (`save_mode`). A graph that is not open refuses `graph_unknown`. A kernel with no format refuses `format_required`. The kernel limits no paths: a client can name any file that the kernel's user can write.

**`graph.close {graph, expected?, discard?}`** answers `{graph}`, or refuses `graph_unknown`. It detaches the graph's ingest bindings, stops their sources and releases its file locks.

Open and close refuse a fence (the request's `target`) with `invalid_target`, and save accepts one (§8.2). All three refuse unknown fields with `invalid_input`. A graph that the application itself writes refuses all three, `graph_read_only`.

## 8.1. Explicit-save lifecycle (protocol 3.5)

These rules let several clients share a graph that is saved on request, without losing each other's work. They are the same for every client: socket, Python, CLI, a module's long call, and a native Rust client. A native client uses the owner's names, `document.open`, `document.save` and `document.close` with `document_id`.

### 8.1.1. Per-graph authoritative persistence

`graph.inspect`, each available graph in `resync`, and the `readback` of an open graph's events carry `persistence`, all the same for one owner state:

- explicit save: `{mode: "explicit_save", active_destination: string|null, saved_revision: integer|null, dirty: boolean}`;
- per commit: `{mode: "per_commit", active_destination: string}`, with no claim about `dirty` or `saved_revision`;
- none: `{mode: "none"}`.

**`dirty`** says whether the graph's authored content differs from what was last confirmed saved. It compares content, not revisions, and does not read the disk. The content is node ids, types, schema versions, providers, hierarchies and order, domain attributes and payloads. Revisions, sessions, caches and derived state are left out. So undoing back to the saved content reads clean, at a higher revision.

**`saved_revision`** is the revision last confirmed saved, not the current one after an undo.

| the graph was opened | `saved_revision` | `dirty` at open |
|---|---|---|
| from a `source` that is also its save path | the file's | false, unless a migration changed it |
| from a `source` saved elsewhere | null | true, until it is saved at its destination |
| with no `source` | null | false, until its content first changes. A migration of `initial` counts as a change |

A save path with no `source` is no evidence that a file was read, so `saved_revision` stays null until a save succeeds. A graph that a kernel opens at start reports the same facts as one opened by `graph.open`.

A successful save sets `active_destination`, `saved_revision` and the saved content to exactly what was written. These, with the content last confirmed, are the graph's *saved facts* below. A save changes no session, revision, history or receipt. It is announced as a `persistence.changed` event, with no receipt. Query results carry no `persistence`.

### 8.1.2. Save destination ownership

- Every save locks its destination before it writes, a first save and a save-as included. A lock the graph already holds is reused, so saving to the same path never conflicts with itself.
- A lock is a separate file, by default in the user's cardo lock directory, and not the saved file, which each save replaces by rename. Locks work between cooperating processes. They do not protect against other programs that write the file.
- Paths are compared as absolute paths with existing aliases and symlinks resolved. The file is written at the resolved path.
- If the destination cannot be locked, the save refuses `graph_open`, with the path in `details`, and writes nothing.
- The old locks are held until the save is acknowledged. A success keeps the destination's lock, and the managed file's if there is one, and releases the rest.
- **A failure before the rename** refuses `store_write_failed`, with no `effect` in `details`. The graph, its saved facts, its locks and the destination's bytes are as they were. A destination whose directory does not exist fails this way: save does not create directories, though open does.
- **A failure after the rename** (a directory sync that fails) is uncertain. It has the same code, with `details.effect: "unknown"` and `details.persistence_uncertain: true`. The saved facts stay as last confirmed. After an uncertain save-as, the old and the attempted destination both stay locked until a later save is acknowledged, or the graph is closed or replaced. The kernel does not retry.

### 8.1.2.1. Native copy through save

`graph.save {graph, path, copy: true}` writes a copy and leaves the graph as it was. `copy` is a boolean, false by default, and anything else refuses `invalid_input`.

- It needs an explicit `path`, and that path may not be the graph's own active destination. Either refuses `invalid_argument` before writing. For the second, the fix says to use a plain save.
- The copy holds the graph's own name and revision. It goes through the same format, writer and destination lock as a save-as. A lock taken for the copy is released when the copy ends, uncertain or not. Locks the graph already held stay.
- Whether it succeeds or fails, it changes none of `active_destination`, `saved_revision`, `dirty`, session, revision, history or receipts, and it emits no event.
- A failure after the rename is reported as in §8.1.2.

### 8.1.3. Guarded close

`graph.close {graph, expected: {session, revision}, discard?: boolean}` closes only the state the client saw.

- `expected` is closed, with both members required: a string and a non-negative integer. `discard` is false by default, and only a literal `true` allows unsaved changes to be dropped.
- Refusals are checked in this order: `invalid_target` (a fence in `target`), `invalid_input`, `graph_unknown`, `stale_session`, `stale_revision`, `unsaved_changes`. The last is for an `explicit_save` graph that is dirty, without `discard`. A refusal leaves the graph, its session, history, saved facts and locks as they were.
- **Without `expected`, close is unconditional**, and drops unsaved changes with or without `discard`.

### 8.1.4. Same-id replacement

`graph.open {…, replace: {session, revision}, discard?: boolean}` replaces an open graph with another document under the same name, in one step.

- `replace` has the shape of `expected` in §8.1.3. `discard: true` without `replace` refuses `invalid_argument`. Without `replace`, an open graph refuses `graph_open`.
- The graph must be open, else `graph_unknown`. The document's own graph name must still match. There is no replacement under another name.
- With neither `source` nor `initial`, the replacement is a new empty graph.
- **Order.** The guard comes before any file is read: `invalid_target`, `invalid_input`, `invalid_argument`, `graph_unknown`, `stale_session`, `stale_revision`, `unsaved_changes`. Then come the durability rules, the locks (`graph_open`), `format_required`, decoding, `graph_name_mismatch`, and migration, schema and rules.
- **Refusal.** The replacement is prepared aside. Until it is complete the old graph is untouched: a refusal leaves its content, session, history, saved facts and locks as they were, and releases only the locks newly taken. Locks that both need are reused, never dropped.
- **Success.** The new graph appears at once, with a fresh session, the loaded revision, and its own history, saved facts and locks. Nothing of the old session survives in it: not its redo steps, its reserved ids or its staged work. Old fences refuse `stale_session`. Idempotency records do survive (§16).
- **Events.** The stream gets one `graph.replaced`, not a close and an open. It is followed by a receipt only if a migration committed. Subscriptions stay attached, and a `query.subscribe` gets a `reset` line with the new rows and fence (§10).
- **Ingest and jobs.** The old graph's ingest bindings are detached and its sources stopped, and a client attaches them again. `rebuildable` and `ingest_only` follow the request and are not inherited. Derived jobs of the old session become obsolete.

`copy`, `expected`, `replace` and `discard` need protocol 3.5. A client must not retry a guarded request as an unguarded one when the kernel is older.

## 8.2. Observed-state save (protocol 3.6)

`graph.save` accepts a whole-graph fence, as top-level `target`, for a save, a save-as and a copy. The save then writes exactly the state the client saw, or refuses.

- `graph` is required in the arguments as well as in the fence. If they differ, the save refuses `cross_graph_batch`.
- The fence is checked before the arguments, the destination, any lock and any write. A graph that is not open refuses `graph_unknown`. A stale fence refuses `stale_session` or `stale_revision`, and names the current value. A missing member refuses `invalid_target`, and so does a node-scoped fence, because it does not name a revision. A refusal changes nothing and creates no file.
- An unfenced save writes the graph as it is when the save runs.
- In Python this is `client.call("graph.save", {"graph": name, "path": path, "fence": observed_fence})`. In a module's long handler or program the client is `ctx.app`; a short handler has none. On the command line it is `cardo <mount> op graph.save … --fence TOKEN`. Rust sends `CommandRequest::Guarded`.
- The CLI and Python clients need a kernel at 3.6 or later for a fenced save, and never fall back to an unfenced one. A 3.5 kernel refuses the fence with `invalid_target`.

## 9. Registry generation (class `generation`)

- The registry generation counts changes to what a kernel declares. Every reply from an owner carries it as top-level `generation`, refusals and held replies included, read after the answer was made. A reply that reached no owner, such as `malformed_request` or `owner_required`, has none. The kernel-wide catalogue of §2 carries its own.
- A client that sees it move reads `registry.discover {since}` before its next call. Python's live client does this itself (lattice §7).
- `registry.enable` and `registry.reload` take a provider's declarations, and `registry.disable` takes `{provider}`. They take no fence (`invalid_target`) and answer `{generation}`, one higher than before. A refused change does not move it.
- Disabling a provider removes its declarations from discovery, and enabling it again restores them. Enabling one that is already enabled refuses `activation_refused`; use `registry.reload`.
- An operation's declaration spells its scope `fences: "graph"` or `"none"`, which discovery serves as `fences_on`.

## 10. Queries (class `query`)

The wire answers both of these from an owner snapshot, not as registry operations, so every owner has them.

**`graph.query`** is a read and takes no fence (`invalid_target`). An unknown argument refuses `invalid_argument`.

| argument | value |
|---|---|
| `graph` | the graph's name, required |
| `type` | one node type's name |
| `where` | `{path: value}`: equality on dotted paths into the payload, or `domain.<attr>`. Every pair must hold |
| `fields` | dotted payload paths to return, with their nesting: `["a.b"]` gives `{"a": {"b": …}}`. Absent or `[]` returns the whole payload |
| `order` | `[{field, dir?}]`: `field` is `id`, `revision`, a dotted payload path or `domain.<attr>`; `dir` is `asc` (the default) or `desc`. The default order is `id` ascending |
| `limit` | 1 to 5000, default 200. Anything else refuses `invalid_argument` |
| `after` | the previous page's `next` |

The result is `{"fence", "cursor", "rows": [...], "next"}`.

- `fence` is the whole-graph fence the rows were read at. `cursor` is the event cursor of the same snapshot, where `events.subscribe {after: cursor}` continues.
- A row is `{id, type, revision, payload, domain, links}`. `revision` is the node's `updated_revision`, the value a node-scoped read compares. A projected path that the payload lacks is left out. `domain` holds the node's domain attributes, the fields its type's family adds beside the payload, `{}` when there are none. `links` has one `{parent, order}` per registered hierarchy.
- **`where`** compares by JSON equality: `1` does not equal `1.0`, and `null` matches a null value but not an absent path.
- **Order.** Numbers compare as numbers and strings as strings. Mixed types compare by type first: `bool < number < string < array < object`. Two arrays, or two objects, compare by their JSON text. Null and absent values come last in both directions. Ties break by `id`, ascending.
- **Paging.** `next` is an opaque token when more rows match, and null on the last page. Send it as `after` with the same `graph`, `type`, `where`, `fields`, `order` and `limit`. The next page is read under the same fence, or refuses `stale_page` with `details: {fence}`, the current fence, if the graph has moved. A token used with another filter, or one that no page gave, refuses `invalid_argument`.
- **Refusals.** A graph that is not open refuses `graph_unknown`, and an undeclared `type` refuses `unknown_declaration`. A path that no type declares is not refused and matches nothing. A graph that the kernel's adapter reports as unavailable refuses with that graph's own error.
- Where the graph has the flag, the result carries `bootstrapping` (§22).

**`query.subscribe`** must be the first request on its connection. It takes `graph`, `type`, `where` and `fields` as above; `order`, `limit` and `after` refuse `invalid_argument`. It answers `{fence, cursor, rows}`, the whole matching set. More than 5000 rows refuses `invalid_argument` with rule `subscribe_too_wide`, and a graph that is not open refuses `graph_unknown`. These refusals use up the connection's first request. Later request lines refuse `connection_subscribed`, except `owner.list`. Then the kernel sends:

- **A diff**, `{"diff": {"cursor", "receipt_id", "cause", "fence", "upsert": [row], "remove": [id]}}`, for each commit, undo or redo that changes the set. `fence` is the graph's fence after that commit. Diffs come in cursor order, and a commit that changes nothing in the set sends none. A row includes its revision, so any write to a matching node sends an upsert.
- **A reset**, `{"diff": {"cursor", "reset": true, "fence", "rows"}}`, when the graph is closed, opened or replaced. The client replaces its set. After a close, `fence` is null and `rows` is empty, and the subscription stays.
- **Overflow**, `{"event": {"kind": "lag", "after"}}`, after the lines already queued. The connection then closes. Subscribe again for a fresh snapshot. Every event of the owner counts against the queue's limits (§11), and so do any old nodes needed to work out the diff (app guide §6).

`cause` here and on event lines is the id of the kernel command, or null, not the request's `cause` (§18).

**Checks.** The class numbers its assertions:

1. `graph.query` with no filter on three committed nodes returns three rows by id with the six members, `graph.inspect`'s fence, and a cursor equal to a fresh `resync`'s.
2. `type`, a nested `where`, `fields`, a numeric `order` descending (10 before 9), and paging with `limit: 1` that visits each row once. A commit between pages refuses `stale_page`.
3. A row's `revision` as a node-scoped read commits. After a commit that touches the row, the same read refuses `stale_read`.
4. `query.subscribe` answers the snapshot. A matching create sends one diff with the commit's `receipt_id` and revision. A commit that does not match sends none within 500 ms. A delete, and a change that leaves the filter, send `remove`.
5. An undo sends a diff that restores the row. Closing the graph sends a reset with `fence: null`.
6. The refusals of a fence, of `order` on a subscribe, and of a second request on a subscribed connection.

## 11. Events, replay and resync (class `replay`)

**The ring.** Each owner keeps the event lines it sent, so that a client that lost its connection can catch up.

- It is a set of lanes: one per open graph and one for the kernel. Each lane is bounded by `RuntimeConfig.ring_events` (default 4096) and `ring_bytes` (default 33554432), whichever is reached first. The oldest line goes first.
- An event about a graph goes to that graph's lane. The kernel lane holds events that name no graph (`registry.changed`, `availability.changed`, `actor.reset`, and settlements of commands that name none), and those of a graph that has no lane.
- `graph.opened` creates a graph's lane and is its first line. `graph.closed` is its last, and then the lane is dropped.
- Each lane has a floor: the cursor of the newest line it dropped. A closed graph leaves its last cursor as the owner's retired floor, and a new lane starts with that floor.
- A replayed line equals the live one.
- **Cursors** are strictly increasing but not dense, and unique within one owner incarnation. After a restart they start again from zero with a new `host_incarnation` (§12).

**`events.subscribe`** turns its connection into an event stream. It must be the first request on the connection, or it refuses `invalid_argument` and the connection goes on taking requests. All its arguments are optional:

| argument | value |
|---|---|
| `graphs` | array of names. Drops an event only if it names a graph that is not listed |
| `kinds` | array of kinds. Drops events of every other kind. Only `receipt`, `result.settled`, `ingest.settled`, `ingest.source`, `registry.reloaded` and `program.restarted` are accepted. For any other kind, leave `kinds` out |
| `after` | non-negative integer: resume after this cursor |
| `incarnation` | the incarnation `after` belongs to (§12) |
| `source`, `filter` | a ledger source (§13) |

An unknown argument or kind refuses `invalid_argument`, and the connection cannot subscribe any more.

The answer is `{"cursor", "host_incarnation"[, "replayed"]}`. Then the kernel sends lines of `{"event": {"cursor", "kind", "cause", "host_incarnation", "graph"?, "detail"?, "readback", "registry_generation", "job"}}`. `cause` and the last three are null when they do not apply. `lag` and `closed` lines have only the members shown for them.

| kind | `detail` or meaning |
|---|---|
| `receipt` | the receipt (§18), with `graph`, `operation` and `fence` (`whole_graph`, `node_scoped` or `current`) |
| `result.settled` | a command's outcome (below) |
| `ingest.settled`, `ingest.source` | §18, §19 |
| `registry.reloaded` | a loaded module's hot reload, accepted or refused |
| `program.restarted` | a program's restart. For this kind and the one above, `registry_generation` is the one serving afterwards, and the app guide §11 has `detail` |
| `graph.opened`, `graph.closed`, `graph.replaced` | a graph's lifecycle |
| `graph.bootstrapping` | §22 |
| `persistence.changed` | a save (§8.1.1) |
| `registry.changed`, `availability.changed`, `actor.reset` | the registry changed, the owner is closing, or its host reset the owner's adapter. After `actor.reset`, `resync` |
| `job.changed` | derived work ([below](#34-deferred)) |
| `call.started`, `call.progress`, `call.ended` | §28.1; their members are on the event itself, not in `detail` |
| `lag` | `{kind, after}`: the stream fell behind and closes. Every filter lets it pass |
| `closed` | `{kind}`: the owner was retired (§3). Every filter lets it pass |

`authored.committed` and `currentness.changed` are reserved, and nothing sends them today. A change that carries a graph's state has it in `readback`, in the shape of §32. Every later request line refuses `connection_subscribed`, in order, except `owner.list`, which is answered. Event lines and refusals never interleave within a line.

**Resuming.** With `after`, the kernel looks at the kernel lane and either the lanes of the `graphs` named (the retired floor stands in for a graph with no lane) or, without `graphs`, every lane and the retired floor.

- Every resume looks at the kernel lane. So when that lane drops a line, older cursors lag even for a graph that was quiet.
- **On the ring:** `after` is not above the newest cursor and not below any of those floors. The answer is `{cursor: <newest>, replayed: <n>}`. Then come the kept lines after `after`, in cursor order and filtered, and then live events with no gap. If `after` is the newest cursor, nothing is replayed.
- **Off the ring:** the subscribe refuses `lag` with `details: {after, oldest, newest}`. `oldest` is the oldest line still kept above the highest of those floors. The connection stays open and may subscribe again.
- **After a close:** a cursor from before the newest close refuses `lag`, unless the request names only graphs whose lanes are older than that close.
- **Without `after`:** live events only.
- **Overflow of a live subscriber:** the stream sends what is queued, then `{"event": {"kind": "lag", "after": <cursor>}}`, and closes. The cursor is that of the last event queued before the one that did not fit, so subscribing with it as `after` loses nothing if the gap is still on the ring. The queue holds `subscription_capacity` events or `subscription_bytes` bytes, 4096 and 33554432 by default in `cardo-app`. Every owner event counts, whatever the filters.
- **To recover without a cursor on the ring:** subscribe, call `resync` on another connection, then discard stream events at or before the resync cursor.

**Settlements.** `result.settled` says how a command ended. Its `detail` is `{"Command": {<outcome>: …}}`. A cancellation settles as `{"Cancel": …}`, and a reset of the owner as `{"Lifecycle": …}`. Its `graph` is the graph of the command's fence, or else its `graph` argument, and is omitted when there is neither.

- A successful read has no value. It is `{"Command": {"Read": {"fence": {…}}}}` for a fenced read and `{"Command": {"Succeeded": {}}}` for an unfenced one. A read is a command whose `effect` discovery says is `read`, built-ins included. The owner decides this when it admits the command. A replay of a finished keyed read settles the same way.
- A write keeps its `value`, and so does a command whose operation discovery does not list. A refused, cancelled, uncertain or unavailable command keeps its whole `failure`.
- The fence and value inside a settlement use the owner's own names, such as `document_id` and `whole_document`. Do not send that fence back.
- The caller's own reply still carries the result, and the settlement is recorded before that reply. A read's result cannot be recovered from the stream, so a client that lost the reply repeats the read.

**`resync {nodes?}`** answers `{cursor, host_incarnation, graphs, jobs}` from one owner snapshot. `graphs` is keyed by name, and each entry is what `graph.inspect` answers. An unavailable graph has its identity, its revision and `error: {code, message, details}` in place of `nodes`. `jobs` is in [§34](#34-deferred), and is `[]` on a kernel without derived work.

- **`nodes: false`** answers the same without the `nodes` member of any graph, so the reply stays small however large the graphs are. Use it to attach, to list the open graphs, or to read a cursor or a fence. An unavailable graph is then the one with `error`. The default is `true`.
- `nodes` is new in 3.14. A kernel that has it lists it in the `input.fields` of `resync` in discovery. An older one refuses it `invalid_argument`, as every kernel does any other argument.

**`graph.inspect {graph}`** answers `{graph, session, revision, fence, registry_generation, nodes}`, with `persistence` (§8.1.1), `history` (§6.1) and `bootstrapping` (§22) where the graph has them. It takes exactly `graph` (`invalid_input`), and refuses `graph_unknown` for a graph that is not open. An unavailable graph refuses with its own error.

## 12. The restart is visible (class `restart`)

- An owner makes a `host_incarnation` once, when it starts: microseconds since the Unix epoch, below 2^53 so that a client reading numbers as doubles holds it exactly. It is not saved or configured.
- `resync` and the answer to `events.subscribe` carry it, and so does every event line that has a `cursor` from the ring.
- `events.subscribe` accepts `incarnation`, a non-negative integer, beside `after`. Without `after` it refuses `invalid_argument`. If it is not the current one, the subscribe refuses `lag` with `details: {after, incarnation, current_incarnation}`, whatever the ring holds. The connection stays open and may subscribe again.
- Send `incarnation` with every resume. After a restart, a new process can reach an old cursor, and `after` alone cannot tell them apart.
- A write from before a restart refuses `stale_session` once the graph is open again.

**Checks.** The class numbers its assertions. It starts its own host.

1. After a commit, `resync` carries an integer `host_incarnation`, and a resume with it and the cursor succeeds and answers the same one.
2. After a restart on the same socket and state, the new process commits until it reaches the old cursor, and check 1 holds with another incarnation.
3. The old cursor with the old incarnation refuses `lag` with those details. On the same connection, the cursor with the new incarnation resumes.
4. `incarnation` without `after` refuses `invalid_argument`.

## 13. Ledger sources replay past the ring (class `durable`)

A kernel that keeps its events in a durable ledger can serve it as a source. A client then resumes from the ledger, not the ring, even after a kernel restart.

- **Sources.** One `events.subscribe` connection follows one source. `kernel` is the owner's own stream (§11), and is the default. A ledger source is a `LedgerSource` ([`cardo-subscriptions-v1.md`](cardo-subscriptions-v1.md)) with a unique, nonblank name other than `kernel`, a filter schema and a description of its retention. A Rust host registers its own in one `LedgerSources` value, which it gives to the adapter, which declares it, and to the wire, which serves it. A module's ledgers are added when it loads and removed when it unloads. `registry.*` never changes the set. A graph is not a ledger source.
- **Discovery.** `sources` has one entry per source, `kernel` included, sorted by name: `{name, durability: ring | ledger, retention, filter?}`. `kernel` is the one with `durability: "ring"`, and its `retention` equals `ring`. A ledger source's is `{description}`, and its `filter` is the filter's schema. `kernel` has none. `errors` lists `source_unknown` and `source_unavailable`.
- **The cursor** is the ledger's own `{incarnation (string), seq (integer)}`. It has nothing to do with `host_incarnation`.

**`events.subscribe {source, filter?, after?, incarnation?}`** follows a ledger source.

- `after` and `incarnation` go together. `filter` is `{}` by default.
- These refuse `invalid_argument` and use up the connection's first request: either of those two alone; `graphs` or `kinds`; `filter` on `kernel`; and a filter the source rejects, with `details.rule: "filter"`.
- An unknown name refuses `source_unknown`, and a source that cannot answer refuses `source_unavailable`. The connection stays open and may subscribe again.
- With `after`, these refuse `lag`, and the connection may subscribe again:

  | the cursor | `details` |
  |---|---|
  | is from another incarnation | `{source, after, incarnation, current_incarnation}` |
  | is below the ledger's floor | `{source, after, floor}` |
  | is past the head | `{source, after, head}` |

- If the ledger is replaced while the kernel is checking the cursor, it starts again. After three attempts it refuses `source_unavailable`.
- Otherwise the answer is `{source, incarnation, cursor: after, floor, host_incarnation}`. Without `after`, the stream starts after the head, and `cursor` is the head.

**The stream.**

- A row is `{"event": {"kind": "ledger.row", "source", "incarnation", "cursor", "row": {kind, identity, payload}}}`. Rows come in `seq` order.
- At the first read that finds no rows, the stream sends one `{"event": {"kind": "caught_up", "source", "incarnation", "cursor"}}`. That cursor also covers rows the filter left out.
- Replay and live rows come from one loop, so no row is lost or repeated between them. After an empty read the kernel waits for the source to wake it, or 250 ms. A slow client slows only its own stream.
- When the cursor stops being valid, the stream sends one `lag` line and closes: `{kind: lag, source, after, incarnation, current_incarnation}` after the ledger was replaced, or `{kind: lag, source, after, floor}` when retention passed the cursor.
- If the source becomes unavailable mid-stream, the kernel retries, waiting from 250 ms up to 5 s between tries, and sends nothing.
- Following a ledger this way does not protect its rows from pruning. A consumer that must see every row registers a must-see subscription ([`cardo-subscriptions-v1.md`](cardo-subscriptions-v1.md)).

The class serves its own host, `cardo-proof serve --ledger PATH`, whose source `proof` another process writes with `cardo-proof ledger --ledger PATH`. It is N/A where the suite can serve no ledger.

## 14. Generic node operations (class `node_verbs`)

These five built-ins write nodes of any type that allows it, so a kernel needs no operation of its own for simple edits. Each takes a whole-graph or node-scoped fence (§5). Each edit goes through the owning provider's rules, so what a rule refuses is refused here too.

| op | args (closed) | what it does | refusals of its own |
|---|---|---|---|
| `node.set` | `{graph, id, type, payload, domain?, links?}` | creates the node, or replaces its payload and domain attributes whole. `links` is `{hierarchy: {parent, order?}}` | `edit_refused`, `node_type_mismatch`, `root_not_allowed`, and those of `node.link` for its `links` |
| `node.patch` | `{graph, id, set?: {path: value}, unset?: [path]}` | sets, then removes, dotted payload paths. At least one of the two is required | `edit_refused`, `node_missing` |
| `node.link` | `{graph, id, hierarchy, parent, order?}` | puts the node under `parent`. Leaving out `order` drops the old one | `edit_refused`, `node_missing`, `parent_missing`, `parent_not_allowed`, `parent_type`, `order_missing`, `order_on_unordered`, `hierarchy_cycle` |
| `node.unlink` | `{graph, id, hierarchy}` | makes the node a root | `edit_refused`, `node_missing`, `root_not_allowed` |
| `node.remove` | `{graph, id}` | deletes the node. Children follow the hierarchy's `on_delete`, and a cascade deletes children of any type | `edit_refused`, `node_missing`, `delete_has_child`, `delete_refused` (a reference that refuses the delete) |

- In `node.set`, a hierarchy that `links` omits makes a new node a root there and leaves an existing node's link alone. An omitted `domain` keeps the current attributes, and is `{}` for a new node.
- They act only on a type declared `edits: generic`. Any other type refuses `edit_refused` with `details: {type, edits: "domain_only"}` before anything is staged. An undeclared type refuses `unknown_declaration`.
- A `node.patch` of a key field, or a `node.set` that changes an existing node's key, refuses `natural_key_mismatch`. Creating a node of a keyed type checks its key as any write does (§5), and content that breaks the type's schema refuses `schema_refused` (§15).
- An observation type cannot be `generic`: `registry.enable` refuses it (`activation_refused`, rule `generic_edits_reserved`). A provider cannot declare a `cardo.*` type at all (§5).
- A commit gives a receipt as any other does, with the operation's name as `operation`, and query diffs follow. An identical `node.set` changes no node but still commits a revision.
- On the reference hosts, `metric`, `ledger`, `leaf` and `mount` are generic, and `signal` and `memo` are `domain_only`.

The class is N/A where discovery declares no generic type.

## 15. One refusal shape (class `refusal_detail`)

Every refusal carries `details: {"violations": [{path, rule, message, fix}, …]}`, with at least one violation. `details` may hold other members beside it, which the section that owns the code describes. A refusal with no violations of its own gets one, with `path: ""` and the refusal's code as its `rule`.

- **`code`** says what kind of refusal it is. Branch on it. Discovery's `errors` lists the declared ones.
- **`message`** is a sentence. For `input_schema`, `output_schema`, `target_required` and `stale_revision` the kernel writes its own in place of the raiser's.
- **`path`** is a dotted path to the offending value, relative to the request's `args`: `edits[1].value.n`, `target.fence.revision`, `payload.title`, `graph`, `owner`. It is `""` for the whole request. Some refusals point elsewhere:
  - `natural_key_conflict`, and schema refusals from `node.*` and upserts, start with the node's id. So do rules that supply a node id.
  - `output_schema` starts with `output.`, and the input of an unfenced operation with `input.`
  - A node-payload path is rewritten to the edit that wrote the node (`edits[1].payload.title`) when that edit has the node's `id`. A violation in a domain attribute is placed under `payload` too, which is a known imprecision.
- **`rule`** is the rule's name: `schema/kind`, `schema/required`, `schema/enum`, `natural_key_conflict`, `hierarchy_cycle`, `pane_law/one_main`. An unfenced operation's input refuses `invalid_input` with the bare schema rule, such as `kind`, where a graph operation refuses `input_schema` with `schema/kind`.
- **`message`** in a violation is the sentence for that one violation.
- **`fix`** is one sentence that says what to send instead. It is always there and never empty. `stale_revision` names the current revision (`present revision 12 from a fresh read of the graph`), `stale_session` the current session, a schema rule the expected kind or values, `natural_key_conflict` the existing node's id and key, and `owner_required` and `owner_unknown` an owner to name.

Two codes report a broken schema. `input_schema` means that the arguments do not satisfy the operation's own `input`. `schema_refused` means that a node's payload, its domain attributes or the body of an edit does not satisfy its declared schema, and the path names the edit and the field.

**For a provider's author**

- Give each violation a fix, with `Refusal::invalid_fix(rule, path, message, fix)` or `Violation::with_fix(Value::String(fix))`. Without one the kernel sends a general sentence and logs `provider_contract_violation` (component `wire`).
- Never put structured data in a message. A message that is a JSON object or array is served as written, and logged `provider_contract_violation` with the reason `a provider put structured data in message`. Put your own codes in discovery's `errors`. Refusals that leave through the agent host ([`cardo-agent-v1.md`](cardo-agent-v1.md)) are not checked for this.
- `edit_rejected` from a provider's rules has one violation with an empty path and the code as its rule, unless the provider supplies violations of its own.
- `activation_refused` has a violation for each broken rule, with paths into the declarations: `node_types[i]…`, and for a hint its member, `hints.title_field`.

Violations in one batch of edits are all listed, in edit order. The class is a client-write class, and is N/A where `errors` lacks `schema_refused` or `edit_refused`. The class `refusal_shape` checks the shape of every refusal that the whole run saw, on every target.

**A panicked handler.** A panic in a Rust handler refuses that call `handler_panicked`, and the kernel keeps serving. So does a panic in an owner's rules while they apply or check a call's candidate, including when a commit repeats them for a rebased write.

- `details` carries `panic: {payload, location}`, where `location` is `file:line:column` or null, and `effect`, which is `none` or `unknown`.
- For a declared write that panics in its handler, `effect` is always `unknown`, even when nothing was seen to change. The same goes for one whose output fails its schema, which refuses `output_schema`. If the call was keyed (§16), its key stays uncertain, and a repeat refuses `idempotency_uncertain` without running it again. An unfenced handler that panics is `unknown` too.
- For a panic in the rules, `effect` is `none`, and the key is released, only when no effect can have landed. An ordinary refusal with no tracked effect also releases its key.
- A panic in commit code, after the rules passed, ends the process. So does one in an ingest provider or in the rules during an ingest commit. The restarted process shows a new incarnation (§12).
- Undo and redo restore history and run no rules of the product, so a panic in them cannot happen there.

## 16. Idempotent operations (class `idempotency`)

An operation can let a client name a request, so that sending it twice runs it once.

- **Declaration.** `idempotency: {field, horizon_s?}`. `field` is a top-level string field of the operation's input. `horizon_s` is at least 1, and 3600 by default. The field stays in the arguments. `registry.enable` and `registry.reload` refuse `activation_refused`, with rule `idempotency_field` when `field` is not such a field and `idempotency_kind` on an `ingest` operation.
- **Discovery.** Each operation has `idempotency`, which is `null` or `{field, horizon_s}`. Built-ins are `null`.
- **What happens to a key.** A call that has the field as a string claims `(operation, key)` before it is dispatched. A call without the field runs as if the operation were not keyed.

  | the key is | the call |
  |---|---|
  | new, or released | runs |
  | in flight | refuses `idempotency_in_flight`, with `details: {operation, key}` |
  | done | answers the stored result verbatim, with no `receipt`, and runs nothing |
  | uncertain, or cannot be looked up because the managed store fails | refuses `idempotency_uncertain`, with `details: {operation, key}` |

- **The arguments are not compared.** The same key with other arguments answers the first result.
- **Order.** The claim comes before the fence's session and revision and a graph operation's input schema are checked, so a resend under a new fence still answers the first result. A malformed fence, and an unfenced operation's input schema, are refused before the claim.
- **How it ends.** A success makes the key done. A refusal or an unavailable worker releases it only when no effect can have landed. An uncertain end, or a refusal with `effect: unknown`, makes it uncertain. The kernel cannot see an effect outside its own store and graphs. A handler that had one before it refused must say `effect: unknown` in the refusal's `details`, or the key is released and a repeat runs again.
- **Where keys are kept.** In the managed store ([`cardo-store-v1.md`](cardo-store-v1.md) §3), shared by graph and unfenced calls. A `cardo-app` kernel that declares a keyed operation gets that database by itself. A claim is stored before dispatch, and a success before it is answered. After a restart a finished call still replays, and an unfinished one is uncertain and never runs again by itself. A host that supplies no managed key table keeps keys in memory, for one incarnation.
- **How long.** Done keys expire `horizon_s` after they settle. In-flight and uncertain ones are never pruned, and there is no wire operation to clear one.
- **Not one transaction.** The store and the graph commit separately. A handler or rules panic after an attempted write to the managed store is `effect: unknown`, and its key stays uncertain.

The reference case is `cardo-proof`'s `nvext.stamp`, keyed by `request_id`. A held call that a `registry.reload` cuts off refuses `registry_generation_moved` and changes nothing. The class is N/A where no operation declares `idempotency`.

**A product's own profile** supplies one keyed case per keyed operation it declares (`Profile.keyed_cases`), read through the declared field. The suite observes when a call cuts off and which keys are eligible, and does not assume either. A replay must equal the whole first result, with no receipt. The suite never changes a product's horizon: it checks the declaration and one kept replay, and grades expiry as a separate row on an installed `cardo-proof`, which the profile names with `Profile.neutral_binding`. A missing case or hook is red, never N/A.

**`durable-idempotency`** is a further class, in `conformance/store_suite.py`. It makes an unfenced keyed write on `cardo-proof store-fixture`, restarts the process on the same root, and requires the repeat to answer the stored result with the effect still counted once. Its break, `forget_call_rows`, deletes the stored calls at open. It exists only in the red-proof build, through `CARDO_STORE_BREAK`.

## 17. Subscriptions in discovery and `subscriptions.status` (class `subscriptions`)

These show the kernel's own durable consumers of its ledgers. An owner has them only with a `SubscriptionRegistry`: `CoreAdapter::subscriptions(registry)`, or a `cardo-app` kernel that has a managed store at start. [`cardo-subscriptions-v1.md`](cardo-subscriptions-v1.md) §7 owns the meaning.

- **Discovery's `subscriptions`** has one `{consumer, class: "cursored", source, filter, must_see, mode: db | external}` per running cursored subscription, sorted by source and then consumer. Then comes one `{class: "live", count}`, the number of live subscribers of the owner (`events.subscribe` on `kernel` and `query.subscribe`).
- **`subscriptions.status {consumer?}`** is an unfenced read. It answers `{subscriptions: [entry], fences: {source: fence}}`.
  - Every entry has `consumer, class, source, filter, must_see, mode, state, cursor, head, floor, behind, catch_up_target, last_batch_at, last_error, retries, resets, uncertain, holds_fence, failure, updated_at`.
  - The `state` of a running entry is `catching_up`, `running`, `waiting`, `backoff`, `failed` or `stopped`.
  - A dormant entry is a stored cursor on a watched source that no running subscription owns. It has `state: dormant`, `mode: null`, and the stored cursor and `updated_at`.
  - `must_see` says that the source may not prune past this consumer. `head` and `floor` are the source's, `cursor` and `catch_up_target` are `{incarnation, seq}`, and `behind` is how many `seq` the cursor is short of the head. `last_error` is `{code, message, at}`, `resets` is `{count, last_reason}`, `uncertain` is `{open, expired, redone, reported}`, counting work whose outcome was lost, and `failure` is `{code, reason}`. Members that do not apply are null.
  - A fence is `{incarnation, seq, holder, holder_state: running | dormant, as_of}`. It is how far a source may be pruned. `seq`, `holder` and `holder_state` are null when nothing holds the source.
  - Times are UTC, `YYYY-MM-DDTHH:MM:SS.mmmZ`.

The class serves `cardo-proof serve --ledger PATH --subscriptions`, and is N/A where the suite can serve no ledger.

## 18. Cause on receipts (class `cause`)

A cause lets a client find its own work in the event stream.

- **The value** is a JSON object that the kernel carries verbatim and never interprets. The form for a ledger row is `{source, incarnation, seq}`. A product may use its own, such as `{action_id}`.
- **Supplying it.** On the wire it is the request's `cause` (§1). It is not an argument and no input schema sees it. A cause that is not an object refuses `malformed_request`, and so does any cause on a subscribe. In process it is `KernelCommand.cause`.
- **Where it appears.** On the receipt of the command that had one, and nowhere if it had none: in the receipt event's `detail`, in the reply's `receipt`, and in the `result` of an operation that answers its receipt. That covers commits by any operation, node operations and batches included, and `graph.undo` and `graph.redo`, which carry the undo's own cause. The reset receipt of an `ingest.attach` and the receipts of migrations do not carry it. A command that commits nothing carries it nowhere, and an idempotent replay has none.
- The event line's top-level `cause` is something else: the id of the kernel command.
- **Ingest.** An ingest result may carry `cause`. The run's receipt and its `ingest.settled` then carry it. The `detail` of `ingest.settled` is `{graph, binding, result, receipt_id?, edits, cursor_changed, quarantined?, cause?, error?}`. `LedgerIngest` sets that `cause` to the ledger form of the newest row that the commit applied.
- **Consumers.** When a subscription's handler works on a ledger row in its `perform` step, `KernelClient::request` fills an absent cause with that row's ledger form. This holds on the thread that runs `perform`, and a handler that only writes the database has no such step. An explicit cause wins. `cardo_store::subscribe::cause(source, &Cursor)` builds the form.
- Receipts are not saved, so a cause lives where its receipt does: in the reply, the stream and the ring.

The class serves `cardo-proof serve --ledger PATH --subscriptions`.

## 19. Ingest operations (class `ingest`)

An ingest binding connects a graph to an operation declared `kind: ingest`, which reads some source page by page and proposes the edits that bring the graph up to date. `cardo-ingest-v1.md` also calls it a feed. `ingest.attach`, `ingest.detach`, `ingest.wake` and `ingest.status` manage bindings, and are ordinary requests. Their arguments and results are in [`cardo-ingest-v1.md`](cardo-ingest-v1.md) §3.2, §4 and §7, where the wire's name for `document_id` is `graph`.

- They take no fence (`invalid_target`), although discovery lists the first three as `fences_on: graph` writes. An unknown argument refuses `invalid_input`.
- An attach that resets the binding answers the reset's receipt id as `receipt_id`.
- An operation declared `kind: ingest` cannot be called directly. With a good fence it refuses `invalid_argument`, and `"current"` refuses `fence_required` first.
- A settled run is an `ingest.settled` event (§18). A source's restarts and protocol violations are `ingest.source`.
- `ingest.status` reports, for each binding, its `graph`; its source's state, restart count, pid, remaining backoff and last error; and `caught_up`, `catch_up_target`, `live_until_next_ms`, `resync`, `quarantine` and `quarantined` (§22).
- `ingest.attach {…, resync_every_ms}`, at least 1000, runs a resync pass every interval: a comparison of the whole source with the graph (projections §2.1). It has nothing to do with the `resync` operation of §11.
- A source process gets its config as the first line on stdin. Stdin then stays open, and the source must exit when it closes, so that a killed kernel leaves no watcher behind.

The reference host's provider `nvingest`, with `source: {"entry": "nvingest_source"}`, is there to try this. `nvingest.tail {path, page_size?, pause_ms?}` follows an append-only file of `{"op": "upsert", "key", "value"?, "type"?}` and `{"op": "remove", "key", "type"?}` lines. It writes `nvingest.fact` observations: roots with natural key `key`, payload `{key, value?}` and domain `{source}`. Its cursor is a byte offset. Its bootstrap folds the file to its end, `C0`, and lists facts in key order. A listing split over pages carries `{listing_after, then: C0}`. A cursor that cannot be read, or is past the end, answers `{reset: true}`.

The class runs on `cardo-proof`, and its checks cover the list in `cardo-ingest-v1.md` §12. Each run writes `var/ingest-e2e/<UTC timestamp>.json` with each check's status and the latencies it saw, which are not graded. `rebased: true` is recorded as `unreachable_over_wire`, because an ingest run's stage and commit are never interleaved with another write.

## 20. A Rust feed resumes after a restart (class `ingest_ledger`)

A feed written in Rust (`LedgerIngest`) that resumes after a restart loses no fact, and resumes rather than resets. [`cardo-projections-v1.md`](cardo-projections-v1.md) §8 owns that claim. The class restarts `cardo-proof serve --ledger PATH`, with its binding `proofseat` (the model of §23), in the middle of a feed, and compares the projection with the ledger.

**Host breaks.** `skip_sweep`, `snapshot_pages`, `more_means_caught_up` and `no_span` are breaks inside the host. The class serves `cardo-proof-redproof` from `wire_suite.py --bin-dir` (`target/debug` unless given), which is `cardo-proof` built with its `redproof` feature, with `CARDO_RUNTIME_BREAK` and `CARDO_PROOF_BREAK` naming the mode. `break_proxy.py` then forwards everything unchanged. The three breaks of §28.1 use the same build and `CARDO_RUNTIME_BREAK` only.

## 21. Rebuilt projections equal the live one (class `rebuild_live`)

A projection that is thrown away and rebuilt from its ledger equals the one that was kept up live. [`cardo-projections-v1.md`](cardo-projections-v1.md) owns the semantics (claim F2).

The class serves `cardo-proof serve --ledger PATH [--clock FILE]`. With `--clock`, the runtime and the projector read the time from FILE, an RFC 3339 time that the class rewrites. Each of three legs drives a live `ingest_only` projection, records its observation nodes by type and natural key, restarts the host, rebuilds to the same head, and requires no difference:

- the main leg: appends, deletes of rows already read, compaction, a prune, and `live_until` expiry both by time and by an upsert that has already expired (break `skip_sweep`);
- the deleted-unread leg: a key whose only row was deleted before ingest read it, graded after a resync pass that started after the delete (break `no_resync`, which strips `resync_every_ms`);
- the interleaving leg: a key updated between the pages of a pass (break `snapshot_pages`).

It is N/A where the suite can serve no ledger.

**Node type `live_until: "<attribute>"`.** An observation type may name one of its family's string domain attributes. It holds an RFC 3339 time, or null for a node that lives until it is removed. Any other declaration refuses `activation_refused`, rule `live_until_attribute`. Every node type in discovery has `live_until`, null when not declared. A value that does not parse refuses the whole ingest batch, `ingest_edit_refused`.

## 22. `bootstrapping` (class `bootstrapping`)

The `bootstrapping` flag tells a reader whether a projection has caught up with its source yet.

- **`graph.open {…, ingest_only: true}`** opens a graph that only its ingest runs write. It requires `rebuildable: true` (`not_rebuildable`). Every other write refuses `projection_read_only` before it stages: provider operations, node operations, batches, `graph.undo` and `graph.redo`. Reads and `ids.provision` still answer.
- **`reports_catch_up: true`** may be declared only by an ingest operation (`activation_refused`, rule `operation_reports_catch_up`). Every operation in discovery has the member. The ingest call then carries `catch_up: {target}` until the binding has caught up since its last attach or reset. Its result must then have `caught_up: bool`, and may have `catch_up_target: {incarnation, seq}`. The runtime keeps the first target it gets until the next attach or reset. A page of a resync pass carries neither.
- **The flag.** Projections §5 says which graphs have it. On those, `graph.query`, `graph.inspect` and the `resync` entry carry `bootstrapping`. On others the key is absent. Every change, in either direction, is a `graph.bootstrapping` event with `detail: {graph, bootstrapping}`. That includes the open of an `ingest_only` graph, an attach that turns a ready graph back, and a reset. `events.subscribe` cannot name this kind in `kinds` (§11).
- **Quarantine** (ingest §3.3). A unit is a group of the nodes a run touches that belong together, through a parent or a reference. A unit that is refused does not stop the rest of its batch. The whole run fails if every unit is refused, if the list below would pass its limit, or if the units that passed are refused together. Each binding in `ingest.status` has `quarantine`, read from the committed cursor node, `[]` when empty and at most 1,024 entries, and the count `quarantined`. An entry is `{type, key, error: {code, message}, since_ms, last_ms, attempts}`. In `ingest.settled`, `quarantined` counts the nodes refused in that run, and is absent when it is zero. Its `edits` counts committed edits only.

## 23. One batch creates seats and their runtimes (class `keyed_one_batch`)

This class and the next three grade `upsert` with parents and references named by key (ingest §2.1.1). They use `cardo-proof`'s `proofseat` model, in which a seat has runtimes under it in the hierarchy `proofseat.lineage`, and a runtime's `seat_ref` holds its seat's id.

One bootstrap run creates seats and their runtimes in a single receipt, each runtime under its seat and with that seat's id in `seat_ref`. Naming a seat again without changing it commits a run that touches only the cursor node, and a `query.subscribe` on either type gets no diff.

## 24. An absent target is refused at its edit (class `keyed_unknown_target`)

A runtime whose seat is absent refuses `unknown_target` at `edits[1].hierarchies.proofseat.lineage.parent`, and commits once the seat exists. A child sent before its parent in the same batch is refused at `edits[0]`: edits apply in order.

## 25. A removed seat takes its runtimes (class `keyed_cascade`)

Removing a seat takes one edit that names the seat. Its runtimes go with it, through `seat_ref`'s `on_delete: cascade`.

## 26. Re-upserting under another parent moves the node (class `keyed_relink`)

Upserting a runtime again under another seat moves it and keeps its id.

## 27. `perf.snapshot`, a kernel's own profile (class `perf`)

`perf.snapshot {}` is an unfenced read that names no graph. Any argument refuses `invalid_argument`. The wire answers it before dispatch. It still goes to an owner, so a kernel with no default owner needs one named (§2). It answers `{taken_at_ms, uptime_ms, process: {cpu_ms, max_rss_kb, threads?}, spans: {<name>: {count, total_us, max_us, cpu_total_us?, cpu_max_us?}}, ticks: {}}`.

- Every counter runs from the start of the process and is never reset. Take two snapshots and subtract. `max_us` cannot be split that way.
- `process.cpu_ms` is the process's user and system CPU. `process.threads`, on macOS and Linux, is `{<name>: {cpu_ms}}` for the live threads. Threads of one name are added up, and those without one are under `unnamed`.
- `cpu_total_us` and `cpu_max_us` are thread CPU sampled around the work, and are absent when it was not sampled.

| span | around |
|---|---|
| `op.<operation>` | each well-formed request, by the name the client sent (`op.graph.inspect`), from the line read to the reply written. Not a successful subscribe, or a request on a subscribed connection |
| `commit` | each commit by a command, a batch, a worker operation or an ingest run. Not undo, redo or migrations |
| `subscription.deliver` | each diff or batch of events written to one subscriber |
| `ingest.<binding>.call`, `.commit`, `.settle` | one call to the ingest operation, one commit, and the settling of a run |
| `ingest.<binding>.run` | one whole ingest run, recorded when it settles |
| `owner.readback`, `owner.capture`, `owner.fanout` | the owner's work of reading a graph back and announcing changes |

A process keeps at most 1024 span names, and does not record later ones. A slow ingest run logs `ingest.slow_run` at `warn`: over 250 ms of wall time or 100 ms of CPU by default, at most once per 60 s per binding, set by `perf::configure_slow_runs`.

## 28. Held operations are answered by id (class `held_answers`)

- **Declaration.** `holds: true` says that an operation's answer may take as long as it likes, and that a client must not expect it before the answers to later requests. Only a `kind: command` operation that an owner serves may declare it (`activation_refused`, rule `holds_kind`, on an ingest operation). A router's host operation cannot hold. Every operation in discovery has `holds`, and built-ins are `false`.
- **Admission is in line.** The kernel parses, routes and admits each request in the order it arrived, and answers a refusal at that point in line. A refusal that the owner makes later, such as a stale fence or a bad argument, comes back as the held answer.
- **Answers.** While a held call is outstanding, the kernel reads and serves later requests. The held answer is one whole line, exactly what an in-line answer would have been. It can come at any time after admission, so match it by `id`, and use a different `id` for each outstanding call. Other answers come in request order.
- **Bound.** A connection has at most 16 calls outstanding. At the bound the kernel stops reading that connection until one is answered.
- Outstanding calls may be to different owners.
- **Endings.** When the connection ends (end of input, a failed write, `session.shutdown`), the kernel cancels each outstanding call and discards its answer. If an owner stops in an orderly way, its outstanding calls are refused `shutdown_cancelled`. If it is lost, the kernel closes the connection.

The reference case is `cardo-proof`'s `nvext.wait {hold_ms, marker}`. The class is N/A where no operation declares `holds`.

**A product's own profile** supplies the lifecycle of one held operation that it declares (`Profile.held_fixture`, a method of the profile, or *hook*). The suite checks the order and ids as sent, and matches the cancellation of a long operation by its id in `call.list` (`failure.details.call`), within the time it allows itself to observe. It grades the routed case as a separate row on an installed `cardo-proof`, which the profile names with `Profile.neutral_binding`. A missing hook is red, never N/A.

### 28.1 Independent long operations (class `long_operations`)

An operation declared `long: true` runs apart from the kernel's other work, for as long as its `timeout`.

- **Declaration.** It also declares `holds: true` and `timeout`, a positive finite number of seconds. A long operation without `holds: true`, a missing or invalid timeout, or a timeout on an operation that is not long refuses `invalid_timeout`. It is either unfenced or a graph read. A long graph write refuses `long_write`, and the advice is to make a short write through `ctx.app`. Over `registry.enable` both are rules under `activation_refused`.
- **A Python call** has a process of its own, started with its module's interpreter and the source that was loaded when the call began. The process exits and is reaped before the call ends. Its deadline or `call.cancel` kills this process and its group. The module's process for short handlers, and its programs, keep running. A reload does not affect a call that is running.
- **A Rust call** has a thread of its own. It must honour the cancellation signal it is given: cardo waits for the thread to return.
- **Endings.** `kernel.unload` and `kernel.stop` cancel the calls they affect. A disconnect cancels the calls held on that connection. If the work had started, a keyed call's claim stays uncertain. Calls are never resumed after a kernel restart.
- **`call.list {}`** answers `{calls: [{call, op, directory, elapsed_ms, timeout}]}` for the calls still running, those of operations bound to a command (lattice §3.5.1) included. `directory` is the module's name, or `rust` for a Rust handler.
- **`call.cancel {call}`** waits for the worker to end, then answers `{call, cancelled: true}`. An unknown id refuses `call_unknown`.
- **Events.** `call.started {call, op, caller}`, `call.progress {call, value}` and `call.ended {call, outcome}` are on the event stream, with its usual cursor and incarnation. To get them, subscribe without `kinds` (§11). `caller` is the admitted caller (§1), or null. Progress is an event and not a durable record. A call's state changes before the event that says so. `outcome` is `succeeded` or the code of the refusal.
- **`call_cancelled` and `call_timeout`** carry `details: {call, effect, violations}`, with one violation whose rule is the code.

  | `effect` | when | the fix says |
  |---|---|---|
  | `none` | the handler had not started | the call did not run and can be repeated |
  | `none` | the operation is declared `effect: read` | the read can be repeated |
  | `unknown` | a write's handler had started, a killed Python process included | read back what the operation changes before repeating it. For a keyed operation: a repeat with the same key answers `idempotency_uncertain` |

  A Rust handler may set the effect of a write itself.
- **How many at once.** `limits.long_calls` in a module's manifest bounds its calls that have a process of their own, 8 by default: long calls, and calls of operations bound to a command. The kernel's long Rust handlers share `Limits::long_calls`, also 8 by default. One more refuses `long_calls_full`, and its handler does not start.
- **Keys** work as in §16. A repeat while the call runs refuses `idempotency_in_flight`. A repeat after the kernel died refuses `idempotency_uncertain`. A finished call answers its stored result.

`conformance/long_suite.py` grades real Python processes and a Rust owner. It requires each of its three breaks (§0) to fail its own lifecycle or ordering check, not the kernel's start.

## 29. Resources (class `resources`)

A node can stand for something a client attaches to, such as a terminal. The kernel says how to reach it, and the client makes the connection.

- **Declaration.** A node type may declare `attachable: {transport: "tmux-attach", fence?: [payload fields]}`. `tmux-attach` is the only transport. `canvas-stream` is recognised and refused (`activation_refused`, rule `transport_unsupported`). A `fence` that names an undeclared payload field refuses `activation_refused`, rule `attach_fence_field`.
- **The fence fields** say when a descriptor stops being good. When one of them changes on the node, the client asks again. It never reuses a descriptor across such a change.
- **Discovery.** An attachable type has `attachable`. `resource.attach` is listed and served only while some enabled type declares it. `errors` always lists `not_attachable` and `resource_unavailable`.
- **`resource.attach {graph, id, mode?}`** is a graph read. It takes no fence (`invalid_target`) and commits nothing. `mode` is `read-only` (the default), `normal` or `take-control`, and anything else refuses `invalid_argument`.
- **The answer** is `{transport, revision, descriptor, handshake?}`. `revision` is the node's `updated_revision` when the descriptor was made. `handshake` is `{begin, end, args?}`, naming two unfenced operations.
- **Refusals.** `node_missing`. `not_attachable`, with `details.type`, also when the kernel has no attacher for the type. `resource_unavailable`, with `details.reason`: `ended`, `remote` or `no_tty`.
- **Attachers.** A Rust host composes one per attachable type, with `CoreAdapter::attacher`.
- **Descriptors** are the attacher's own, and an open set. A client that meets a shape it does not know must refuse it, because the kernel does not check descriptors. A `tmux` descriptor is `{socket, target: "<session>:<window>", mode, argv?, label?}`. Its `argv` is an absolute path to `tmux`, an attach command, `-S` equal to `socket` and `-t` equal to `target`, and it has none of the tokens that detach clients, change options, or end or restart windows (`FORBIDDEN_TOKENS` in `conformance/wire_resources.py`). A descriptor for another kind of terminal names itself in `descriptor.transport`.

The class runs on `cardo-proof`'s `wiresuite.terminal`, against a tmux server it starts. It is N/A where no type is attachable.

## 30. The server library and reference hosts

- `cardo_runtime::wire3::bind(client, owner, socket)` takes a composed owner's `KernelClient` and name, and binds the socket. `bind_routed(router, socket)` serves a router's owners (§3). Both return a `WireServer`.
- `WireServer::run()` serves until the listener fails or `WireStop::stop` is called. Dropping the server removes the socket file.
- On a server with one owner, `WireServer::with_current` fills in `"current"` for operations the host maps, which is not part of the wire contract, and `with_ledger_sources` adds sources (§13). A routed server uses the router's `current` and `ledger_sources`.
- The code is in `crates/cardo-runtime/src/wire3/`. `mod.rs` has the envelope and owner routing, `connection.rs` the connection loop, `catalogue.rs` and `card.rs` discovery, and `transport.rs` with `transport/` the socket, held answers and streams. `names.rs` is the one place where the wire's names meet the owner's, and it completes each violation with a fix when the raiser gave none (§15). The ledger stream is `crates/cardo-runtime/src/ledger.rs`.
- **`cardo-proof serve --socket PATH [--root DIR] [--routed [--no-default]] [--ledger PATH [--subscriptions | --clock FILE]]`** serves the `nonvisual` domain, the worker providers `nvext` and `nvingest`, and the attachable type `wiresuite.terminal`. Its one owner is `proof`, or with `--routed`, `a` and `b`. `--routed` and `--ledger` do not combine.
- **`cardo-ui [--socket PATH] [--root DIR] [--instance NAME]`** is a `cardo-app` kernel that serves the `ui` domain (§31) with one owner, `ui`. Its ready line is `{"graphs": ["ui"], "mount", "pid", "protocol": {"major": 3, "minor": 13}, "socket", "status": "serving"}`.

## 31. The `ui` domain and `cardo-ui`

`cardo-ui` keeps the layout of a UI as a graph: windows, workspaces, tabs and what each pane shows. The domain is `crates/ui-domain` (provider `ui`, format `ui` version 1), and the kernel is `crates/cardo-ui`. It has no workers and no ingest.

- **The graph.** At start it opens the graph `ui`, per commit, at `<root>/state/cardo-ui/<instance>/graphs/ui.doms.json` (lattice §9.1 says what the root is; the unnamed instance is `default`). It loads the file when there is one. So a kernel that was killed comes back at its last committed revision, under a new session.
- **The hierarchy** is `tree`: ordered, `sort_key: authored`, `on_delete: cascade`. Clients choose node ids, or call `ids.provision`.
- **The types.** Their payloads keep these field names under protocol 3:

  | type | under | payload |
  |---|---|---|
  | `window` | root | `{title}` |
  | `workspace` | `window` | `{name, color?, archived}` |
  | `slot` | `workspace` | `{placement: left \| main \| right \| bottom, shown}` |
  | `tab` | `slot` | `{title?, layout?, color?, hidden, kind?: plain \| project, project?}` |
  | `container` | `tab`, `container` | `{direction: horizontal \| vertical, ratio}`, with `0 < ratio < 1` |
  | `leaf` | `tab`, `container` | `{kind: empty \| island \| resource \| shell, binding, state}`, where `binding` is `{pane?, instance?, mount?, owner?, document_id?, id?, type?, key?, cwd?}` |
  | `mount` | root | `{name, socket, documents: [string], generation}`, natural key `name` |

  `leaf` and `mount` are `edits: generic`, and the others `domain_only`. With no `owner` in its binding, a leaf uses the mount's default owner.
- **What is in the graph:** structure, identity (`binding`), the `state` a plugin keeps in its leaf, and a container's `ratio`. Window frames, slot widths, scroll, focus and selection are the host's own state, keyed by node id.
- **The pane law** is checked on the whole candidate. A breach refuses `edit_rejected`, with the node's id as `path` and a fix that names the node and what to send:

  | rule | a graph must have |
  |---|---|
  | `pane_law/one_main` | one `main` slot in each workspace, and at most one slot per placement |
  | `pane_law/container_arity` | exactly 2 children in each container |
  | `pane_law/island_binding` | `binding.pane` on an island leaf |
  | `pane_law/resource_binding` | `binding.mount` and `binding.id` on a resource leaf |

- **Writing.** `ui.apply_batch {edits}` is a fenced write that answers `{}` beside the receipt. Its edit kinds are:
  - `ui.create {id, type, payload, parent?, order?}`. With a parent, `order` is required (`order_missing`). A type that cannot be a root needs a parent (`root_not_allowed`).
  - `ui.patch {id, set, unset?}`.
  - `ui.move {id, parent?, order?}`. A cycle refuses `hierarchy_cycle`.
  - `ui.remove {id}`. Its children go too.
  - `upsert` and `remove_by_key`, for `mount`.
- **Order.** `order` values are fractional keys that the client works out from the neighbours' `links.tree.order`.
- **Reading** is `graph.inspect` and `graph.query`.
- Its own refusal code is `ui.unknown_node`, whose fix is to name a node the graph holds. It declares one guide, `layout`.

## 32. Thin receipts

An event that changes a graph carries only the nodes that changed, so a client can keep a copy without reading the whole graph again. The graph's state is in the event's `readback`: `{graph, session_token, revision, extent, authored, history?, persistence?, …}`.

- `extent` is `full` or `changed`. A full readback has `authored: {"Ok": {"nodes": [...]}}`. A changed one has `authored: {"Ok": {"changed": [...]}}` and no `nodes`. A graph that could not be read has `{"Err": ...}`.
- Every `receipt` event has a changed readback: worker completions, undo and redo, ingest commits and resets included. It holds each node in `detail.created` or `detail.touched` that still exists, whole and as it is after the commit, once each, in id order.
- **To keep a copy:** start from a full read. On each receipt, delete the ids in `detail.deleted`, then upsert the nodes in `changed`. `graph.closed` clears the copy, and `graph.opened` or `graph.replaced` starts it again.
- `graph.opened` and `graph.replaced` are full. `graph.closed`, `ingest.source` and `persistence.changed` have an empty `changed`.
- `history` is there for every open graph since 3.7 (§6.1), and not on `graph.closed`.
- `graph.inspect`, and `resync` unless it is asked to leave out nodes, answer the full graph, in their own flat shape (§11).
- In a `query.subscribe` diff, apply `remove` and then `upsert`. The result equals running the query again.

## 33. Explicitly unsupported

- Aliases between protocol 2 and protocol 3, on a socket or in a declaration, or a kernel that serves both on one socket.
- Selecting an owner for a connection. An operation that renames, aliases or shadows a built-in, `graph.inspect` included (§4 says what enforces that).
- `where` operators other than equality, joins and aggregation.
- Replay past the ring from the `kernel` source, or a durable kernel journal. A ledger source replays past the ring (§13).
- Resuming a `query.subscribe` by cursor. Subscribe again for a fresh snapshot.
- Rings or cursors merged across owners, fences or references that cross owners, routing by the `graph` in the arguments, and retirement by a client.
- Generic node operations on observation, `cardo.*` or `domain_only` types, or a `force` flag past a provider's rules. Several `node.*` operations commit together only through `graph.batch` (§7.1).
- A batch across graphs or owners, a batch inside a batch, or a stage held open between requests.
- Fixes that a machine can apply. A `fix` is a sentence, and nothing in the kernel applies it.
- Answers out of order for an operation that does not hold. Cancelling one held call that is neither long nor bound to a command (§28.1): hang up instead. A deadline that the wire puts on a held call. A setting for the number of outstanding calls.
- `canvas-stream` or any other frame transport, or a second kind of resource.
- Resetting the perf counters, sampling profilers, or grading the values of spans.
- Messages in other languages.

## 34. Deferred

| Item | State |
|---|---|
| Receipts that separate accepted, committed, persisted and replied | Not built. A receipt is the receipt of a commit. The journal is deferred (core semantics §12). |
| Currentness fields on results | Not built. Core semantics §9 gives currentness to `cardo-execution`. |
| The node-scoped reads `key`, `children` and `all` | Not built until a writer that contends needs them (ingest §10). |
| Protocol 3 names throughout a settlement and in messages | Waits for protocol 4, because renaming them would break clients. The fence in `result.settled` (§11) has `document_id`, no `kind`, and `whole_document` in a handler's value. Some violation messages say "document" for a graph and `whole_document` for a `whole_graph` fence. |

**Derived work** (lattice §9.5) is built, for kernels whose Rust host supplies it (`App::derived`). A job computes a result from one state of a graph.

- Discovery then declares `job.start` (a `graph`, an optional fence, and an optional opaque `context`; with no fence it starts from the graph as it is), `job.status` (a job id), `job.result` (a job id, and an optional `allow_stale`) and `job.cancel` (a job id).
- When a commit schedules a job, the answer's `result`, if it is an object, and the receipt event's `detail` carry `scheduled: {job_id, binding}`, or `scheduled: {error}`. The `binding` is `{fence: {graph, session, revision}, registry_generation, context}`, with the context unchanged.
- `resync` answers `jobs`, from the same snapshot as its graphs. A row is `{job_id, graph, session_token, revision, epoch, state}`, where `epoch` is the registry generation. `state` is one of `queued`, `running`, `succeeded`, `failed`, `canceled` or `obsolete`. There is no `current` member.
- Every change of state is a `job.changed` event. When a commit or a change in a graph's lifecycle makes a job obsolete, the event has that change's cause. A job's completion is an event of the owner's own, and commits nothing to the graph. Its `cause` is null, or the id of whatever command the owner was running when it saw the completion.
- `job.result` refuses `result_not_current` unless the state is `succeeded`, or `allow_stale` is true and the product chose to keep that payload when it invalidated the job.
- A result that arrives too late is released. `job.status` keeps the facts of its arrival and its opaque diagnostics.

`conformance/derived_suite.py` grades this: jobs made obsolete by a commit, by replacing a graph's session and by a module's reload, each with a break that must fail.

### Kernel-source discovery (lattice §7.1)

- `feeds` in a whole `registry.discover` is `[{name, graph, operation, source, state}]`, one per declared feed from another kernel. `source` is `{app, owner?, ledger}` or `{app, owner?, query}`. `state` is the state now, `source_unavailable` included, and is read each time.
- Every node type has `address_fields: [{field, type}]`, computed from the `address` fields in its payload schema. `type` is null when the schema does not name one. In `field`, `[]` stands for the elements of an array and `.*` for the values of a map.
- A client that turns discovery back into declarations leaves out what is computed: `address_fields`, `provider`, `module` on an operation, and `fences_on`, whose value goes back as `fences`.

### Product profile applicability

These rules are for a product that runs the suite on its own kernel (§0).

- A profile owns the flags of every host command it supplies, through `Profile.host_flags(argv)`. The default is the reference host's flags, and a profile may return none. Hosts that the suite starts go through `serve_host`.
- The suite works out what applies from native discovery and from the policy of the graph the profile really opened. A kernel with no graphs, types, or graph or ingest operations is N/A for the graph classes, with a reason. The suite's own probe types cannot supply that capability.
- On an `ingest_only` graph, a batch or an undo is graded by its clean refusal. A product with a write but no generic type is still graded for batch atomicity, through its own graph handler.
- Nodes are compared by the profile's logical mapping. The sort order of saved files and rows is still by physical id.
- A probe that expects a duplicate create to be refused needs a declared create operation. An upsert that replaces is not a duplicate.
- `just conformance` also grades a served reference profile through the lifecycle that products use, with module prefixes that differ from the provider fixtures.
- A red proof picks the assertion that applies. A graph clients can write proves order and atomicity, and an `ingest_only` one proves the shape of the refusal. A class that needs a capability the kernel lacks does not count as an unproven one.

Which discovery a request without an owner gets is in §2. A handler's `Call.registry` is always the kernel's registry.
