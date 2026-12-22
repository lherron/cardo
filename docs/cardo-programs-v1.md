# cardo programs v1: hosting Python programs

A program is a CPython child process that a kernel starts, supervises, restarts and reaps. It runs its own loop and calls the kernel back over the kernel's socket.

## Why

A host that starts Python children has to settle four questions: which interpreter runs, how a child is supervised, what the child's side of the pipe looks like, and how Python talks to a kernel's socket. This contract settles them once, for every kernel. Terms are defined in `cardo-lattice-v1.md` §1. A host here is whatever starts the program, normally the kernel.

## Native Windows hosting

- Where this document says a process group is killed, Windows terminates a Job Object. The kernel puts each suspended worker, source, program or command into its own kill-on-close job before resuming it, and every descendant stays in that job. When the root exits, the rest of the tree is terminated, even if a descendant holds stdout open. Losing the kernel closes the job at once.
- A normal stop still closes stdin and allows the grace period. No console signals are used.
- Hosts need CPython 3.12 or newer. Worker requests and configuration are UTF-8.
- If a package directory cannot be renamed during installation, the install is refused `runtime_busy`.
- Module reload scans at an interval instead of taking file notifications.
- Windows will not rename a directory that is, or contains, a running process's working directory. So a module's entry program, which starts in the module directory on Unix, starts in the kernel's working directory on Windows, and `sys.path` omits that working directory. The module directory is on `sys.path` on both. Find module files through `__file__` or `config.dir`, never the working directory. Handlers, feeds and `programs/` files start in the kernel's working directory on both platforms.
- Registry discovery requires a running PID and a held instance lock. Readers allow a record to be replaced atomically while they read.

On both platforms the supervisor notices a source's exit without waiting for EOF on its stdout. On both, `cardo.local.connect(path)` returns a connected AF_UNIX socket, also usable with `asyncio.open_connection(sock=...)`. The reentry rule for short handlers (§4.5) and the wire's module credentials apply to it.

## 1. The program contract

This is what a program relies on and what a host relies on.

1. **Config.** The first line on stdin is one JSON object, the host's config for this start, passed through unchanged. The host supplies a fresh one for every start, automatic restarts included (§2). It carries the socket path and whatever identifies the program as a caller. The shell and `cardo.wire` read nothing from the environment; the live client of §4.4 does.
2. **Stop.** Stdin stays open, and EOF means exit now. To stop a program, the host closes stdin, waits a grace period it chose, then kills the process group and reaps the program. A host that dies causes the same EOF. The shell also enforces the grace period from inside (§4.1), so the group is gone in time even with no host alive to kill it.
3. **Channel.** Before any program code is imported, the shell duplicates fd 1 as the stdio protocol channel and points fd 1 at stderr. So `print()` and C-level writes to stdout land in the log. The channel carries the alive line `{"alive":{}}`, startup declarations (§4.1) and replies to host calls (item 8). Any unexpected line restarts the program with reason `violation`. A startup violations line does too, unless the host is cardo-app: it then stops the program in state `refused`, because the same code would fail again (§2).
4. **Liveness.** If the host sets a deadline and no alive line arrives within it, the host kills and restarts the program. The shell writes the first alive line after it reads the config and before it imports the program. After that, only the program's own thread writes it, at most once a second: inside every wait of `cardo.wire`, in `program.wait()` and in `program.alive()`. Waiting on the kernel therefore never counts as silence, and no background thread can hide a hang. The one unbounded step is the connect itself, which can block while the kernel's backlog is full. Set the deadline above the longest stretch the program computes between two waits. Several seconds or more is safe; near one second is not.
5. **Log.** Stderr is free-form. The host copies it to its own stderr.
6. **Restart.** Any exit restarts the program with backoff, including exit 0. A program has no "finished". Only a refused start ends it (§2).
7. **Kill-safe.** A program must be safe to kill at any instant. The grace period is a courtesy. Each process the host starts for a module leads its own process group, and every kill sends SIGKILL to that group. On Unix, a child that must outlive the program starts its own session. Windows jobs prohibit breakaway.
8. **Calls.** After the config line, each further line on stdin is one request from the host, `{"id": n, "op": "...", "args": {...}}`. The host assigns `n`, serial per child. The program answers on the channel with `{"id": n, "ok": true, "result": ...}` or `{"id": n, "ok": false, "error": {...}}`, the same lines `cardo.worker` uses (§4.3). A reply does not count as liveness. A host need not call and a program need not serve.

The host decides which programs run, what the config holds, when a changed file replaces a program, the deadline and grace values, and how a program is admitted as a caller.

## 2. `ProgramProcess` (Rust, cardo-execution)

`cardo_execution::program::ProgramProcess` supervises one program. It and `SourceProcess`, which supervises an ingest source (ingest §5), are thin entries over one private supervision loop, `Supervisor`.

- **Start.** `ProgramProcess::start(ProgramSpec)`. The spec holds the `WorkerConfiguration` from the interpreter pin (§3), the entry (a dotted Python import name, optionally `:function`; the default function is `main`), the config factory, `initial_restarts`, `alive_within: Option<Duration>`, `stop_grace: Duration`, an `updated` callback and an optional `contributions` callback, which receives the operations the program declares (§4.1) and may refuse them.
- **Config factory.** The supervisor calls this host function immediately before every spawn, and only after the previous child has been reaped. It receives the restart count and returns the config object or an error. An error is a `start_failed` with backoff. A host that gives each start its own credential mints the new one and revokes the old one here.
- **Launch.** The child is `<executable> -m cardo.program <entry> --grace-ms <stop_grace>`. The process entry is the shell and not the program, so item 3 of §1 holds even for code that runs at import.
- **Backoff.** 1 s, doubling to 60 s, reset after 60 s of uptime. A start failure, an exit, a violation and a missed deadline all use it.
- **Events.** `updates()` yields `ProgramEvent {state, pid, restarts, backoff_ms, error, reason, started_at, exit, refusal}`.
  - `state` is `running`, `restarting`, `stopped` or `refused`. A refused program is not restarted: its declarations were refused, or on Windows its process could not be contained.
  - `reason` is set when the program is not running: `exited`, `violation`, `silent`, `start_failed`, `call_timeout` or `containment_unavailable`.
  - `exit` is `{pid, status, signal, stderr_tail, at, deadline_ms}`.
  - With a `contributions` callback, `running` is sent once the declarations are accepted.
  - The `updated` callback fires after each queued event.
- **Stop.** `request_stop()` closes the child's stdin and returns. `stop()` does that, waits up to `stop_grace`, then kills the group and reaps the child. `Drop` calls `stop()`. To stop several programs in one grace period, call `request_stop()` on each, then `stop()` on each.
- **Call.** `ProgramProcess::call(op, args, deadline, done)` writes the request and returns. `done` is called exactly once, possibly before `call` returns, with the result, the handler's error object, `program_unavailable` or `call_timeout`. It runs on the supervisor's thread, so it must not block and must not call the `ProgramProcess`. `SourceProcess` has no call.
  - `program_unavailable`: no child is ready when `call` is made, or the child ends for any reason before it replies.
  - `call_timeout`: the deadline, which runs from `call`, passed. The supervisor also kills and restarts the program with reason `call_timeout`. A request that was still waiting to be written answers `program_unavailable` instead, with no restart. A handler is expected to answer from what its program already holds; one that cannot is treated as hung.
  - A reply whose id is not outstanding is a violation, including the `id: null` answer to a malformed request.
- **Replace.** There is no replace method. Stop the process and start a new one. `restarts()` returns the current count, for a host that carries it into `initial_restarts`.

An operation that needs longer than a call allows is declared long, and each call then gets its own process, running `cardo.long_handlers` (`cardo-wire-v3.md` §28.1). That process exits when its host's end of stdin closes, even while the function is blocked.

## 3. Interpreter pin and install (Rust, cardo-execution)

`cardo_execution::interpreter` records which Python a product runs, and resolves it to a `WorkerConfiguration`.

- **The file.** `<prefix>/lib/<product>/runtime.json` holds `{"python_executable", "python_version", "python_implementation"}`. Unknown keys are ignored on read, and install can merge in extra keys.
- **Install.** `install(lib_dir, interpreter, minimum_version, extra)` runs the interpreter and refuses unless it is CPython at or above the minimum. cardo's floor is 3.11 on Unix and 3.12 on Windows; a product may pass a higher one. It writes the embedded `cardo` package to `<lib_dir>/python/cardo/`, replacing the directory by rename, and writes `runtime.json` last, by rename. cardo does not provision Python: the product's install recipe names the interpreter.
- **Resolve.** `resolve(lib_dir, env_override)` takes the executable from the named environment variable when it is set, otherwise from `runtime.json`. It refuses, with a code, when the file is malformed, when the file is missing and the variable is not set, or when the executable does not exist. There is no fallback to a bare `python3`. `installed_lib(product)` finds `<prefix>/lib/<product>` from the running executable, with symlinks resolved.
- **Use.** `Pin::worker(module, extra_python_path)` returns the `WorkerConfiguration`, with the installed package directory first on the path. `Pin::probe()` runs the interpreter and reports the executable, the recorded and live versions, the implementation and where it was resolved from. A version difference is reported, not refused.
- **Module environments.** `cardo deps install DIR` uses the recorded interpreter to create `<root>/state/<module name>/venv/`, then runs `-m pip install -r requirements.txt` in it. Nothing else writes that environment.
  - Loads, handlers and programs use the environment when it was built for the same directory and its stored copy of the requirements matches the module's. Otherwise they refuse `dependencies_not_installed` and name the install command.
  - A module without requirements uses the host's pin. So does a kernel's own module, whose packages the product's installer provides (`cardo-lattice-v1.md` §3.7.1).
  - Every kernel that loads the module shares its environment. Install refuses while any live registry record lists the module. Loads and checks hold a shared lock and install an exclusive one, so that no environment is rebuilt under a process that reads it.
- **Offline check.** `cardo check DIR` runs `cardo.check` on the module's selected interpreter, without a kernel. It imports the handlers and every other Python file outside `interfaces/` and `data/`, and uses the same declaration loader and type validation as a live load. Keep a program's run loop behind a main guard so the file can be imported.
- **Source-tree runs.** `Pin::from_parts(executable, package_dir)` builds a pin with no file, for a host run from a build tree and for tests.
- **Embedding.** The package source is `crates/cardo-execution/python/cardo/`, and a `build.rs` embeds every file under it. So the installed Python always matches the cardo revision a product pins in Cargo.toml.

## 4. The `cardo` Python package

It uses the standard library only and contains no product's operation names.

### 4.1 `cardo.program`

This is the shell of §1. `python -m cardo.program <entry> --grace-ms N` takes the channel, reads the config line, writes the first alive line, starts the stdin thread and the serve thread, imports the entry and calls it with a `Program`:

- `program.config`: the config object.
- `program.alive()`: writes the alive line if a second has passed since the last one. On any thread but the program's own it does nothing, so a handler cannot keep a hung program alive.
- `program.wait(seconds)`: sleeps, writing alive, and raises `Stopped` at EOF.
- `program.stopping`: true after EOF.
- `program.app`: a client of the program's own kernel (§4.4), created on first access. The config must include the kernel's socket. A module's program may start before the kernel's socket is bound, so wait for the kernel before using it.

**Handlers in a program.** A program may declare handlers at the top level of its file with `@operation`, exactly as a module's handler file does (§4.5).
- After import and before `main(program)`, the shell derives their schemas and descriptions, sends one `{operations: [...]}` startup line and starts serving them. If a declaration is wrong it sends `{violations: [...]}` instead and waits to be stopped. Two handlers with one name are an ordinary exception: the program exits and is restarted. They must be short, not `long=True`.
- The host enables them under provider `<module>.<program>`, or `<module>.entry.<entry>` for a module's entry program. A kernel's own modules have the kernel's name in front. A program that has never declared an operation contributes no provider and does not move the registry generation.
- They run one at a time on the serve thread, beside the program's main loop. State the two share is the program's to guard. A handler calls the kernel through `ctx.app`, a fresh client for each call, present when the config includes the kernel's socket. It must not use `program.app`, which belongs to the program's thread.
- While the program is restarting, its declarations stay in discovery and calls refuse `program_unavailable`. A replacement declares its handlers before its state becomes `running`, and they replace the same provider's.

**Stopping.** The stdin thread queues request lines for the serve thread and never writes to any descriptor. At EOF it sets the stop flag, which the waits turn into `Stopped`. It waits the grace period, then kills its process group if it leads one, or else calls `os._exit`. So no blocked write can hold up the exit, and a program hung in Python code is still gone in time.
- `Stopped` subclasses `SystemExit`, so `except Exception` does not swallow it. Uncaught after EOF, it ends the process group at once.
- While the host is connected, an uncaught exception prints its traceback to stderr and exits 1, and a return from the entry exits 0. The host restarts either way.
- The shell always exits by SIGKILL or `os._exit`. Python's exit handlers do not run.

### 4.2 `cardo.wire`

`wire.connect(socket_path, program=None, timeout=30.0, transcript=None, table=None, client=None, caller=None)` returns a client. Nothing is read from the environment. A client is used from one thread.

`client` and `caller` are the wire's attribution labels (`cardo-wire-v3.md` §1). When given, every request carries them. A `caller` that is not 1 to 128 of letters, digits and `._:@/+-` is refused when the client is constructed.

`wire.over(read_fd, write_fd, …)` takes the same options and returns the same client over two descriptors the caller has opened, for a product that speaks the wire to a child over its stdin and stdout. A descriptor client never reconnects: `CallTimeout`, `Disconnected` and `ProtocolViolation` close it, and every later call raises `Disconnected`. Opening a watch or a follow on it raises `Disconnected`. The caller owns whatever is behind the descriptors.

**Calls**
- `client.call(op, args=None, timeout=None)` sends `{"id","op","args"}` and returns `result`. Ids are serial and the reply's id is checked.
- `client.query(graph, type=None, where=None, fields=None, order=None, limit=None, timeout=None)` runs `graph.query` and follows `next` to the last page. It returns `Rows(rows, fence)`. A `stale_page` refusal between two pages raises, and the caller queries again.
- **Failures.** On a `wire.connect` client, `CallTimeout`, `Disconnected` and `ProtocolViolation` close the connection, and the next call opens a new one. Nothing is retried: a write whose reply was lost has an unknown outcome. Before it sends, the client replaces a connection the kernel closed while it was idle, so the first call after a kernel restart succeeds. Any exception that leaves a call part-way, `Stopped` included, closes the connection, so a later call never reads a stale reply.
- **Refusals.** A refused call raises `Refused(message, details=None, *, request_id=None, code=None)`, with attributes `code`, `message`, `details` and `request_id`. A subclass names its code as the class attribute `code`. `cardo.operations` has a named subclass for each of the base provider's refusal codes.
- **Table.** `table` is any object with an optional `ERRORS`, a mapping from code to a `Refused` subclass, and an optional `OPERATIONS`, a container of operation names.
  - For a refusal the client raises the table's class, else cardo's own subclass, each built as `Class(message, details, request_id=...)`, else a plain `Refused` with the code. A class in `ERRORS` that does not subclass `Refused` is refused when the client is constructed.
  - With `OPERATIONS`, calling an operation that neither the table nor cardo lists raises a `Refused` before anything is sent, with code `unknown_operation`, no `request_id` and the name in `details.operation`. Without it, or with `None`, the kernel answers every call.
- **Transcript.** When a directory is given, requests and responses, subscription lines included, are appended to `requests.ndjson` and `responses.ndjson`. Each rotates at 16 MiB and keeps one previous file.

**Streams**
- `client.open_watch(graph, type=None, where=None, fields=None)` returns a `Watch` on `query.subscribe` (`cardo-wire-v3.md` §10).
- `client.open_follow(source, filter=None, after=None)` returns a `Follow` on `events.subscribe` for a ledger source (`cardo-wire-v3.md` §13).
- Each stream has a connection of its own, and exists only on a `wire.connect` client. Opening sends nothing; the first wait subscribes. `stream.close()` ends it.
- `client.wait(streams, timeout=None)` waits on every stream in the list and returns `(stream, value)` for the first that has one, or `None` when `timeout` passes. When several are ready, it serves the one served longest ago. Closed streams are skipped. With no open stream it sleeps for `timeout`, and with no timeout either it raises `ValueError`.
- `client.watch(…)` and `client.follow(…)` take the same arguments as the `open_` forms and yield one stream's values.

**A watch** yields a `Change` with `reset`, `rows`, `upsert`, `remove`, `fence`, `cursor`, `receipt_id` and `cause`. The subscribe reply and a server reset line yield a reset carrying the full row set. A diff line yields `upsert` and `remove`.

**A follow** yields an `Event` with `kind`, `source`, `cursor`, `row` and `details`.
- `after` is `None` or a mapping with exactly the keys `incarnation` (string) and `seq` (integer). Anything else raises `ValueError` at `open_follow`, and so does the source `kernel`, whose cursor dies with the incarnation; use `open_watch` for graph state. `filter` is the source's own JSON, left out of the request when `None`.
- It subscribes from its cursor when it has one. The reply sets `follow.cursor` to `{incarnation: reply.incarnation, seq: reply.cursor}` and yields nothing.
- `"row"`: a ledger row. `row` is `{kind, identity, payload}` and `cursor` is at that row.
- `"caught_up"`: the follow has reached the live end. `cursor` is there and `row` is `None`.
- `"reset"`: the only reset a follow has, caused by a `lag`, either as the subscribe's refusal or as a line. The follow subscribes again without `after` and yields one event with the reply's cursor. `details` is the refusal's `details`, or the whole `lag` line. The caller reads its state again from the product; every row after that cursor follows.
- `follow.cursor` is the newest cursor seen. It moves backwards only at a reset.

**A lost connection** is an EOF, a close, a failed reconnect or a subscribe reply that does not arrive within the client's timeout. Each stream subscribes again on its own connection, with its own backoff from 0.1 s doubling to 5 s. One stream's reconnect does not delay another's values.
- A watch then yields the new reply as a reset, as it does after a `lag`. The caller replaces its rows and has missed no final state.
- A follow subscribes from `follow.cursor` and yields nothing for the loss. No row is skipped or repeated. A kernel restart and a `source_unavailable` refusal are handled the same way.
- Any other refusal of a subscribe raises from `wait` as its `Refused` class. A line that is neither a subscription line nor the reply raises `ProtocolViolation`.

**Waits.** Every wait is a `select` of at most one second on a socket, on both platforms. When `program` is given, each tick writes the alive line when it is due and raises `Stopped` at EOF, and no `select` runs past the moment the next line is due. That is what item 4 of §1 relies on.

### 4.3 `cardo.worker`

`worker.serve(operations, to_error=None)` is the request and response loop for a worker a host registers itself (core semantics §6.2); the Rust side is `WorkerRuntime`. It takes the channel as in item 3 of §1, and reads and answers the lines of item 8. It answers a malformed line `malformed_request` and an unknown operation `unknown_operation` without ending, and exits on stdin EOF or a broken pipe.

A handler that raises is answered with the object `to_error(exc)` builds. The default, `worker.error_object`, gives `code`, `message`, `details`, `python_type` and `traceback` (its last 4096 characters). A `wire.Refused` keeps its code and details, and any other exception is `worker_failed`. A result that is not strict JSON raises `worker.InvalidResult`, which is answered `extension_contract_violation`. A product passes its own `to_error` to keep its own codes; if that function fails, the default answers.

The Rust side reads this shape with `map_backend_error`. It keeps `extension_contract_violation` as the host's contract violation, turns `invalid_argument` and `unknown_object_type` into `invalid_argument`, and reports any other code as a failed callback, with the original code, type, traceback and details inside.

### 4.4 Live discovery: `cardo.mount`, `cardo.mounts`, `app.tools`

The examples here run against the module `cardo new notes` creates, while `cardo serve notes` runs.

```python
import cardo

with cardo.mount("notes") as app:
    fence = app.ops.graph_query(graph="notes")["fence"]
    app.call("node.set", {"graph": "notes", "id": "first", "type": "notes.item",
                          "payload": {"title": "Try cardo", "done": False},
                          "target": {"fence": fence}})
    rows = app.ops.graph_query(graph="notes")
    app.call("node.patch", {"graph": "notes", "id": rows["rows"][0]["id"],
                            "set": {"done": True}, "target": {"fence": rows["fence"]}})
```

**Mounting.** `cardo.mount(name=None, *, root=None, socket=None, owner=None, program=None, table=..., **options)` finds a live kernel, reads its discovery and returns a `cardo.live.Client`. A kernel found through the registry must speak protocol 3 (`protocol_mismatch`).
- The name is `mount[@owner][/graph]`. A graph suffix sets the client's default graph. A graph request to a kernel with several owners and no default needs an owner.
- `root` defaults to `CARDO_RUN_ROOT`, then `CARDO_ROOT`, then the platform default (`cardo-lattice-v1.md` §9.1). `socket=path` skips the registry and connects directly, without the protocol check.
- `cardo.mounts(*, root=None)` reads the live registry each time and returns full records, checking each process and its lock.
- Without `caller=`, the client takes its caller from `CARDO_CALLER`.
- A program may mount another kernel. A write fence for that kernel must come from a read of that same kernel.

**Calling.** `app.ops.graph_query(...)` calls `graph.query`: dots in names become underscores. `app.ops["graph.query"]` is the exact spelling, for names that collide. Each attribute's docstring is the operation's description. `app.call(name, args)` returns the result. `app.reply(name, args)` returns the whole envelope, with any top-level fence or receipt, and `app.last_reply` keeps the latest. A client belongs to one thread and never retries.

**Arguments** are checked against the discovered schema before sending. A bad value raises `ValueError` with its path.

**Staying current.** When a reply's `generation` differs, the client refreshes its discovery before the next call or tools read, with `registry.discover {since: previous_generation}`. An operation that disappeared is still sent, so that the kernel can answer with its fix. A successor is declared with `@operation("notes.new", replaces=["notes.old"], ...)` (Rust: `OperationDeclaration::replaces`); calling the old name then refuses `unknown_operation` with a fix that names the new one. A replaced name cannot also be live, and two successors cannot claim one name; either refuses activation.

**Refusals.** Discovery builds the refusal classes. `app.errors.StaleRevision`, also `app.errors.stale_revision`, is a `cardo.wire.Refused` subclass with `code = "stale_revision"` and the error's description as its docstring. A class stays the same object across refreshes and reconnects. To use your own classes, pass `table=` with the `ERRORS` mapping of §4.2. The mapping is checked and copied when the client is made. Your class wins for its code, even one that discovery does not list. For a code it does list, both spellings under `app.errors` refer to your class. `OPERATIONS` has no effect here: this client always looks operations up in discovery.

```python
import cardo
from cardo.wire import Refused
from types import SimpleNamespace

class RevisionConflict(Refused):
    code = "stale_revision"

table = SimpleNamespace(ERRORS={RevisionConflict.code: RevisionConflict})
with cardo.mount("notes", table=table) as app:
    assert app.errors.StaleRevision is RevisionConflict
```

`cardo.use_errors(table)` sets a process-wide default for later `cardo.mount()` calls that omit `table`, including the clients behind `ctx.app` and `program.app`. Call it at import time. `table=None` uses the generated classes for one client, and `cardo.use_errors(None)` clears the default. Existing clients keep their classes.

**Tools.** `app.tools()` returns every declared operation as `{name, description, input_schema}`, where `input_schema` is JSON Schema. An unknown schema kind fails explicitly.

### 4.5 `cardo.handlers`

This is how a module declares short handlers in Python, and the process that runs them (`cardo-lattice-v1.md` §3.3; `cardo-app-guide.md` §11). cardo-app starts one such process, `python -m cardo.handlers`, for each module with a `rules.py` or Python under `operations/`, `checks/` or `migrations/`, on the interpreter §3 selects.

- **Declaring.** `from cardo import operation, Graph`, then `@operation(name, effect="write", graph=…, example=None, examples=None, long=…, idempotency=None, timeout=None, replaces=None, *, inputs=None, output=None, errors=None)`. Pass everything after `name` by keyword. `inputs` and `output` replace the inferred schemas (`cardo-lattice-v1.md` §3.3). `errors` lists the refusal codes the handler may return, as `[{code, description}]`.
  - The input schema comes from the parameters and their annotations: `str`, `int`, `float`, `bool`, `list[...]`, `dict[str, ...]`, `dict` or `Any` as `json`, `Literal[...]` as `enum`, and `X | None` as nullable. The graph parameter and `ctx` are left out. A parameter with a default is optional.
  - The description is the docstring's first paragraph, and each parameter's is its `:param name:` line. A parameter with no annotation refuses the load `unannotated_parameter`, and one with no `:param` line `undescribed_argument`. Naming rules are in `cardo-lattice-v1.md` §3.5.1.
  - A handler works on a graph by default. `graph=None` makes it unfenced.
  - `idempotency` takes the name of a top-level string input, or the declaration object of `cardo-wire-v3.md` §16.
  - `long=True` needs `ctx` and a positive finite `timeout` in seconds, and is for unfenced handlers and graph reads only (`cardo-wire-v3.md` §28.1).
- **The process** answers request lines of §4.3's shape, with `worker.runtime_info`, `worker.activate` and `worker.shutdown`. `handlers.load` imports `operations/*.py` in name order, with `operations/` first on the path, and returns `{operations, checks, violations, migrations}`. The process also runs the module's checks, rules and migrations. An operation request is `{op: <operation>, args: {arguments, caller, owner, snapshot?, record_scans?}}`.
- **The caller.** Any handler may take a parameter named `ctx`. `ctx.caller` is the opaque caller the host admitted, or `None`. It is never a client argument. A host that composes `ProgramProcess::call` itself sets it as the `caller` beside `arguments`.
- **A graph handler** gets a `Graph` over the snapshot the kernel sent: `get(id)`, `query(type=None, where=None)`, `nodes(type=None)`, `new_id(type)` and `propose(edits, value=None)`. It also has `name`, `session`, `revision`, `registry` and `history`. In an operation that a program serves, reading `registry` refuses `handler_contract`: call `registry.discover` through `ctx.app`.
  - `where` compares a dotted payload path, `domain.<attr>`, `id`, `type` or `revision`, by equality or with `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in` or `exists`.
  - A `Node` has `id`, `type`, `revision`, `payload`, `domain`, `links`, `provider`, `schema_version` and `created_revision`. `node[field]` reads the payload.
  - The nodes it hands out are recorded as reads, a `get` of a missing id as absent, and the type of each query as scanned. Under a whole-graph fence from the caller, any commit made meanwhile refuses the write with `stale_revision`. Under a node-scoped one, a change to any of these reads refuses it with `stale_read` (core semantics §4.1).
  - A write handler answers `{value, edits, reads, scans?}`. Returning a plain value proposes nothing. A read handler and an unfenced handler answer `{value}`.
- **Refusing.** `raise cardo.Refusal(code, message, fix)` answers that code with one violation that carries the fix. A `wire.Refused` that escapes keeps its own code and details. Any other exception answers `handler_failed`, with its traceback on stderr and its last 4096 characters in the details. A result that is not strict JSON answers `handler_contract`, or `handler_failed` from a program.
- **Across a reload.** A hot reload (`cardo-lattice-v1.md` §3.6) starts a fresh process for the new declarations. The old one finishes the call it is running and is shut down.
- **Never its own kernel.** A short handler has no client for its own kernel. A connection from its process to the kernel's own socket is refused `reentrant_call` at once, with the fix to declare the operation long.

## 5. cardo's own hosts

`cardo-proof`, the reference kernel, starts its Python children through the pin, and `just install-proof` runs the install. A build-tree run takes `CARDO_PROOF_PYTHON` and `CARDO_PROOF_PACKAGE_DIR`. For the gates, `cardo-proof serve --program <entry>` hosts a program with a given config, deadline and grace. `proof.programs` returns each program's last state, pid, restarts, backoff, error and reason. `proof.program_call {op, args, deadline_ms}` calls into the program and returns `{ok: true, result}` or `{ok: false, error}`.

## 6. Gates

`conformance/program_suite.py`, run by `just conformance`, grades these claims against cardo-proof. The numbered gates each have a **red** run, a deliberately broken setup in which the gate's own assertion must fail.

- **G1, lifecycle.** A program receives its config. Stopping the host ends the program, and a raw child that ignores EOF is killed when the grace period ends. After SIGKILL of the host no program process remains two seconds later, whether the program was in a wait or hung in a Python loop. A program that exits is restarted under a new pid, and `proof.programs` shows reason `exited` and a growing backoff. Red: a hung program started without the shell outlives the host.
- **G2, liveness.** A program whose loop hangs is restarted with reason `silent`. A program idle on a quiet watch, and one waiting on a call held longer than the deadline, are not. Red: no deadline set; and, for the watch and the held call, a client built without `program=`.
- **G3, channel.** A program that calls `print()` and writes raw bytes to fd 1 keeps running, and both appear in the host's stderr. A raw child that writes another line on the channel is restarted with reason `violation`. Red: the same program without the shell.
- **G4, watch.**
  - A watch yields the snapshot, then a diff for each commit. After an overflow, and after a cut connection, the next change is a reset whose rows equal `graph.query` at that fence.
  - A bad call raises the named `Refused` subclass.
  - A `wire.over` client makes a call, gets a refusal as the class its table maps, and raises `Disconnected` after the pipe closes, without reconnecting. This check runs on Unix.
  - With a table that has only `ERRORS`, an unlisted operation reaches the kernel. With `OPERATIONS`, it raises `unknown_operation` with no request id and nothing sent.
  - One wait on two watches yields each one's diffs. A short timeout returns `None` without a restart. After a cut, each watch yields its own reset.
  - Red: the proxy swallows the `lag` event and holds the connection.
- **G5, pin and install.** After an install into an empty prefix, the host runs the program on the recorded interpreter with the installed package and no source directory on the path. With `runtime.json` removed, the host refuses to start and names the file. The override variable wins over the file, and works without it. Red: `runtime.json` names a different interpreter.
- **G6, calls.**
  1. A served call returns its handler's result, and a handler that raises returns its own code.
  2. Decorated handlers are callable at startup.
  3. A handler that sleeps past the deadline yields `call_timeout`. The program's watch still delivers a commit made during the sleep, and the program restarts with reason `call_timeout`.
  4. A call during a restart is `program_unavailable`, and one after the next `running` event is answered by the new child.
  5. A program whose loop hangs is restarted with reason `silent`, even while its handler keeps answering through a wire client given `program`.

  Red: no liveness deadline, so leg 5 fails.
- **G7, follow.** It runs on `cardo-proof serve --program … --ledger L`; the suite appends with `cardo-proof ledger --ledger L append|prune`.
  1. **Replay then live, beside a watch.** A follow from a stored cursor yields each appended row once, in order, then one `caught_up`. A row appended next, and a commit to a watched graph, arrive from the same wait.
  2. Removed. Resuming a follow after a cut connection is not gated.
  3. **A kernel restart resumes from a stored cursor.** On a new host over the same ledger, a program started with the last recorded cursor gets exactly the rows appended since, with no reset.
  4. **`lag` is a reset.** When the ledger is pruned past a stalled follow, the program gets one `reset` whose `details` carry `floor`, then the next row. `open_follow("nope")` raises the `source_unknown` class from its first wait.

  Red: the proxy answers every subscribe that carries `after` with a `lag`, so leg 3 fails. Wake latency is not gated.

## 7. Explicitly unsupported

**Python and packaging**
- Provisioning CPython, embedding an interpreter, or any language but CPython.
- Resource limits or sandboxing. The process boundary contains failures, not hostile code.
- Detecting an installed package file edited by hand.

**Supervision**
- A guaranteed graceful exit (§1 item 7).
- On Unix, containing descendants that start their own session. They outlive the process group.
- On Unix, ending a program hung in native code that holds the interpreter lock after its host was killed. A live host still kills it, at the liveness deadline or at stop.
- Detecting a program whose loop turns but does the wrong thing, or one that calls `program.alive()` without making progress.
- Watching files and replacing a program, and deciding who a caller is. Both belong to the host. cardo-app watches the files of the modules a kernel loads (`cardo-lattice-v1.md` §3.6).
- Any program-to-host message on the pipe other than startup declarations, the alive line and replies.

**Host calls**
- More than one handler running at a time; streaming or partial replies; cancelling a call; retrying a call; a program calling the host over the pipe; a call into a `SourceProcess`.
- A deadline that leaves out time queued behind another call. A burst that outruns the one serve thread restarts a healthy program.

**The wire client**
- Retrying a call for the caller, and exactly-once writes.
- Following the `kernel` source, which `open_follow` refuses, or several sources on one follow.
- Committing a durable consumer cursor over the wire. A product that needs one serves its own commit operation, which calls `cardo_store::cursors::advance` in the source's fence database.
- Waiting on anything but this client's own watches and follows, and ordering between streams.
- A watch, a follow or a reconnect hook on a descriptor client.

**Windows**
- Job breakaway, and parent jobs that prohibit nesting. A failed assignment is refused `containment_unavailable`.
- Descriptor clients. `wire.over` raises `Disconnected` with `unsupported_platform` before touching either descriptor.
- Native file notifications for modules, and the developer CLI's `run`, `serve --once` and foreground modes.
