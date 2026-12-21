# cardo programs v1: hosting Python programs

Status: contract. Approved by Daedalus 2026-11-10, with amendments through A6 as of 2026-12-13 (record `architecture/contracts/cardo-programs-v1.yaml`).

## Why

cardo is a kernel and kernel modules (`decisions.md`, first entry). This contract describes the opening for a Python program: how it is started, supervised and connected to its kernel.

A product that starts Python children from a cardo host needs one answer to four questions: which interpreter, how a child is supervised, what the child's side of the pipe looks like, and how Python talks to a cardo socket. This contract is that answer. cardo-proof uses all of it. The praesidium kernel hosts its long-running programs with `ProgramProcess`. arris uses the interpreter pin, `cardo.wire` and `cardo.worker`.

A program is a CPython child that its host spawns, restarts and reaps. It runs its own loop and calls the kernel back over the kernel's socket.

## Native Windows hosting (A6)

On Windows, references below to killing a process group mean terminating a Job Object. The kernel assigns each suspended worker, source, program or command to its own kill-on-close job before resuming it. All descendants stay in that job. Root exit terminates the remaining tree even when descendants hold stdout open. Kernel loss closes the job immediately. A normal stop still closes stdin and allows the configured grace period. No console signals are required. On both platforms the supervisor observes source exit independently of stdout EOF.

Windows hosts require CPython 3.12 or newer. Worker requests and configuration use UTF-8. A blocked package rename during installation refuses with `runtime_busy`. Module reload uses interval scans. Windows will not rename a directory that is, or contains, a running process's working directory. So a module's entry program, which starts in the module directory on Unix, starts in the kernel's working directory on Windows, and `sys.path` omits that directory. Locate module files through `__file__` or `config.dir`, never the working directory. Handlers, feeds and `programs/` files start in the kernel's working directory on both platforms. Registry discovery requires a running PID and a held instance lock, and readers permit atomic record replacement.

Hosted modules can call `cardo.local.connect(path)` for a connected AF_UNIX socket, including for `asyncio.open_connection(sock=...)`. The same short-handler reentry and wire credential rules apply. The socket client uses socket I/O on both platforms.

## 1. The program contract

This is what a program relies on and what a host relies on.

1. **Config.** The first line on stdin is one JSON object, the host's config for this start of the program, passed through unchanged. The host supplies it afresh for every start, automatic restarts included (§2). The socket path and whatever identifies the program as a caller travel in it. The shell and wire transport read nothing from the environment; live registry lookup has the standard root default (§4.4).
2. **Stop.** Stdin stays open. EOF means exit now. To stop a program, the host closes stdin, waits a grace period the host sets, then kills the process group and reaps the program. Host death produces the same EOF. The shell enforces the same bound from inside: at EOF it gives the program's thread the grace period to exit, then kills its own group (§4.1). So the group is gone within the grace period of EOF whether or not a host is alive to kill it.
3. **Channel.** Before any program code is imported, the shell duplicates fd 1 as the stdio protocol channel and points fd 1 at stderr. `print()` and C-level writes to stdout therefore land in the log. The channel carries the alive line, `{"alive":{}}`, startup declarations (§4.1), and replies to host calls (item 8). Startup validation can send a violations line, which causes a restart with reason `violation`. An unexpected line also causes a violation and restart.
4. **Liveness.** If the host sets a deadline and no alive line arrives within it, the host kills and restarts the program. The shell writes the first alive line after it reads the config and before it imports the program. After that the line is written only from the program's own thread, at most once a second: by `cardo.wire` inside every wait it makes (a reply, a subscription line, an idle tick, a reconnect backoff), by `program.wait()`, and by an explicit `program.alive()`. No side thread writes it. Every wait in `cardo.wire` is bounded (§4.2), so waiting on the kernel never counts as silence and no wait hides a hang. A host sets the deadline above the longest stretch its program computes between two waits. While a program is inside a wait its alive lines are about a second apart, so a deadline of several seconds or more is safe and one near a second is not.
5. **Log.** Stderr is inherited by the host and is free-form.
6. **Restart.** Any exit restarts the program with backoff, including exit 0. A program has no "finished".
7. **Kill-safe.** A program must be safe to kill at any instant. The grace period is a courtesy. Each process the host starts for a module leads its own process group, and every kill sends SIGKILL to that group. On Unix a child that must outlive the program starts its own session. Windows jobs prohibit breakaway.
8. **Calls.** After the config line, each further line on stdin is one request from the host, `{"id": n, "op": "...", "args": {...}}`. The host assigns `n`, serial per child. The program answers on the stdio protocol channel with `{"id": n, "ok": true, "result": ...}` or `{"id": n, "ok": false, "error": {...}}`, the envelope `worker.serve` answers. A reply is not an alive line and does not count as liveness. A host need not call and a program need not serve.

The host's, not cardo's: which programs run, what the config holds, watching a program's files and deciding to replace it, the deadline and grace values, and how a program is admitted as a caller.

## 2. `ProgramProcess` (Rust, cardo-execution)

`cardo_execution::program::ProgramProcess` supervises one program. It and `SourceProcess` are thin entries over one private supervision loop, `Supervisor` (spawn, config line, held stdin, backoff, kill and reap, event queue), so there is one loop and not two.

- **Start.** `ProgramProcess::start(ProgramSpec)`. The spec holds the `WorkerConfiguration` (from the pin, §3), the entry (a dotted Python import name, optionally `:function`; default function `main`), the config factory, `initial_restarts`, `alive_within: Option<Duration>`, `stop_grace: Duration`, and an `updated` notify callback.
- **Config factory.** The config is a host function, not a value. The supervisor calls it immediately before every spawn, the first start and each automatic restart, and only after the previous child has been reaped. It receives the restart count and returns the config object or an error. An error is a `start_failed` with backoff. A host that admits each incarnation with its own credential mints the new one and revokes the old one here.
- **Launch.** The child is `<executable> -m cardo.program <entry> --grace-ms <stop_grace>`. The shell, not the program, is the process entry. That is what makes contract item 3 hold for import-time code, and the grace argument is what lets the shell enforce item 2 without the host.
- **Backoff.** Shared with `SourceProcess`: 1 s, doubling to 60 s, reset after 60 s of uptime. A start failure, an exit, a violation and a missed deadline all use it.
- **Events.** `updates()` yields `ProgramEvent {state, pid, restarts, backoff_ms, error, reason}`. `state` is `running` or `restarting`. `reason` is set on `restarting`: `exited`, `violation`, `silent`, `start_failed` or `call_timeout`. The `updated` callback fires after each queued event.
- **Stop.** `request_stop()` closes the child's stdin and returns. `stop()` does that, waits up to `stop_grace` for the exit, then kills the group and reaps the child. `Drop` calls `stop()`. A host stopping several programs calls `request_stop()` on each, then `stop()` on each, so shutdown costs one grace period and not one per program.
- **Call.** `ProgramProcess::call(op, args, deadline, done)` writes the request and returns. `done` is called exactly once, with the result, the handler's error object as the handler built it, `program_unavailable`, or `call_timeout`. It may be called before `call` returns. It runs on the supervisor's thread: it must not block and must not call the `ProgramProcess`. `SourceProcess` has no call.
  - `program_unavailable`: there is no running child when `call` is made (not yet started, in backoff, stopping or stopped), or the child ends before it replies, for any reason: exit, violation, silence, a stop, or another call's timeout.
  - `call_timeout`: the deadline runs from `call`. A call that passes it is answered `call_timeout`, and the supervisor kills and restarts the program with reason `call_timeout`, under the usual backoff. A handler is expected to answer from what its program already holds; one that cannot is treated as hung.
  - A reply line whose id is not outstanding is a violation, as any unexpected line is. That includes the `id: null` answer to a malformed request, which only a host bug can cause.
- **Replace.** There is no replace method. A host stops the process and starts a new one. `restarts()` returns the current count for a host that wants to carry it into `initial_restarts`.

Module long operations are a separate call lifecycle (`cardo-wire-v3.md` §28.1, design §3.10). `long=True, timeout=SECONDS` uses `cardo.long_handlers` for one process per call. Cancel or timeout kills and reaps that call's process without restarting its module's handler process or any program. The per-call shell exits on its host's stdin EOF even while the function is blocked. `ctx.progress(value)` publishes the live call's progress. Any handler may take a parameter named `ctx`, outside its published arguments; `ctx.caller` is the opaque caller admitted by the host, or `None`. A graph handler also receives the captured `Graph`. Program contributions receive a fresh context for each call, so caller identity does not live on the shared program. The context has `ctx.app`, a wire client of its own mount. A short handler has no such client and cannot call its own kernel. A program has `program.app` when its config includes the own socket.

## 3. Interpreter pin and install (Rust, cardo-execution)

`cardo_execution::interpreter`. A Rust module, not a new crate: this crate already owns the launch command, and a resolved pin is a `WorkerConfiguration`.

- **One file, one shape.** `<prefix>/lib/<product>/runtime.json`: `{"python_executable", "python_version", "python_implementation"}`. Unknown keys are ignored on read, and install takes extra keys to merge in, so arris keeps its `host_api` key.
- **Install.** `install(lib_dir, interpreter, minimum_version, extra)`. It runs the interpreter and refuses unless it is CPython at or above the minimum (cardo's floor is 3.11 on Unix and 3.12 on Windows; a product may pass a higher one). It writes the embedded `cardo` package to `<lib_dir>/python/cardo/`, replacing the directory by rename. It writes `runtime.json` last, by rename. The product's install recipe names the interpreter path. cardo provisions nothing.
- **Resolve.** `resolve(lib_dir, env_override)`. The executable comes from the named environment variable when it is set, otherwise from `runtime.json`. It refuses, with a code, when the file is malformed, when the file is missing and the variable is not set, or when the executable does not exist. With the variable set, a missing file is not a refusal. There is no bare `python3` fallback. `installed_lib(product)` finds `<prefix>/lib/<product>` from the running executable with symlinks resolved.
- **Use.** `Pin::worker(module, extra_python_path)` returns the `WorkerConfiguration`, with the installed package directory first on the path. `Pin::probe()` runs the interpreter and returns the report a product prints in its own `info`: executable, recorded version, live version, implementation, and where it was resolved from. A difference between recorded and live version is reported, not refused.
- **Module environments.** `cardo deps install DIR` uses cardo's recorded interpreter to create `<root>/state/<module name>/venv/`, then runs its Python's `-m pip install -r requirements.txt`. This is the only environment writer (`cardo_app::environment`). Loads, handlers and programs select that environment when its stored requirements copy matches; otherwise they refuse `dependencies_not_installed` with the install command. A module without requirements uses the host's pin. Every kernel loading a module shares its environment. Install refuses while any live registry record lists that module. A shared load/check lock and an exclusive install lock protect validation, process launch and registry publication; no environment is rebuilt under a process reading it.
- **Offline check.** `cardo check DIR` runs the embedded package's `cardo.check` on that selected interpreter, without a kernel, to import handlers and every other Python file. It uses the live handler declaration loader and the core registry's type validation. Programs keep their run loop behind a main guard so they can be imported for validation.
- **Source-tree runs.** `Pin::from_parts(executable, package_dir)` builds a pin with no file, for a host run from a build tree and for tests.
- **Embedding.** The package source lives in the crate at `crates/cardo-execution/python/cardo/`. A `build.rs` embeds every file under it, so there is no hand-kept file list. The installed Python therefore always matches the cardo rev a product's Cargo.toml pins. There is one pin, no registry, and no need for a cardo checkout on the build machine.

## 4. The `cardo` Python package

Standard library only. No product operation names.

### 4.1 `cardo.program`

The shell for §1. `python -m cardo.program <entry> --grace-ms N` takes the channel, reads the config line, writes the first alive line, starts the stdin thread and the serve thread, imports the entry and calls it with a `Program`.

The stdin thread never writes, the alive line or anything else. Until EOF it reads request lines and queues them for the serve thread. At EOF it sets the stop flag, which the waits below turn into `Stopped`. It then waits the grace period and kills its process group if it is the group leader, falling back to `os._exit` when run in another process's group. Between EOF and that exit the thread does no I/O: it writes nothing to stderr or to any other descriptor, so nothing a reader fails to drain can hold the exit back. The exit does not depend on the program's thread reaching a wait, so a program hung in Python code is gone within the grace period of EOF, with a host or without one. Item 7 already requires a program to survive this.

- `program.config`: the config object.
- `program.alive()`: write the alive line if a second has passed since the last one.
- `program.wait(seconds)`: sleep, writing alive, and raise `Stopped` at EOF.
- `program.stopping`: true after EOF.
- A program declares handlers at the top level of its file with `@operation`, exactly as a module's handler file does (§4.5). After import and before `main(program)`, the shell derives their input schemas and descriptions, sends one `{operations: [...]}` startup line, and starts serving the collected functions. A program with no decorated operations contributes no provider and does not move the registry generation. The host enables contributed operations under provider `<module>.<program>`; the stable module name, rather than its path, owns that identity. During a crash or warm restart, declarations remain in discovery and calls refuse `program_unavailable`. A replacement contributes before its state becomes `running`; its new declarations replace the same provider. `program.serve` and its manual table are removed. Graph handlers receive `Graph` and return a value or proposal as in §4.5; unfenced handlers use `graph=None` and keyword arguments. `Refusal` supplies a code, message and fix. Handlers run serially beside the program's main loop, so shared state is the program's to guard.
- `program.app` connects to this program's own kernel and reads discovery on first access. A module's program may start before the wire binds, so it should wait for the kernel before accessing the property. The serve thread receives its own `ctx.app` when the program config includes the kernel socket.
- A handler runs on the serve thread while the program's own thread runs its loop. State they share is the program's to guard. `program.alive()` writes only when called on the program's own thread and does nothing on any other, so a handler cannot keep a hung program alive, whatever it calls. A handler that calls the kernel uses its own `wire.connect` client.
- `Stopped` subclasses `SystemExit`, so a program's own `except Exception` does not swallow it. At EOF, an uncaught `Stopped` ends the process group immediately.
- While the host is connected, an uncaught exception prints its traceback to stderr and exits 1. A return from the entry exits 0. The host restarts either way.
- The shell exits via SIGKILL or `os._exit`, on the program's thread as well as on the stdin thread. The shell never enters interpreter shutdown, where exit handlers and flushes could block and where the stdin thread could no longer run. So whatever the program's thread is doing or blocked on after EOF, a traceback write included, the stdin thread's exit still fires at the grace period. Exit handlers do not run; item 7 covers that.

### 4.2 `cardo.wire`

`wire.connect(socket_path, program=None, timeout=30.0, transcript=None, table=None, client=None, caller=None)`. The path is an argument. Nothing is read from the environment.

`client` and `caller` are the wire's attribution labels (`cardo-wire-v3.md` §1). When given, every request carries them beside `id`, `op` and `args`. A `caller` the wire would log as invalid (anything but 1 to 128 of letters, digits and `._:@/+-`) is refused when the client is constructed.

`wire.over(read_fd, write_fd, program=None, timeout=30.0, transcript=None, table=None, client=None, caller=None)` returns the same client over two descriptors the caller has already opened, for a product that speaks the wire to a child over its stdin and stdout. One implementation serves both constructors: `call`, `query`, id correlation, the timeout, refusal decoding, the bounded waits and the transcript are shared. A descriptor client never reconnects. `CallTimeout`, `Disconnected` and `ProtocolViolation` close it, and every later call raises `Disconnected`. The caller owns whatever is behind the descriptors and ends it. Opening a watch or a follow on it raises `Disconnected`, because a stream needs a connection of its own.

- `client.call(op, args=None, timeout=None)` sends `{"id","op","args"}` and returns `result`. Ids are serial and the reply's id is checked.
- `client.query(graph, type=None, where=None, fields=None, order=None, limit=None, timeout=None)` runs `graph.query` (`cardo-wire-v3.md` §10) and follows `next` to the last page. It returns `Rows(rows, fence)`. A `stale_page` refusal between two pages raises; the caller queries again.
- `client.open_watch(graph, type=None, where=None, fields=None)` returns a `Watch` on `query.subscribe` (`cardo-wire-v3.md` §10). `client.open_follow(source, filter=None, after=None)` returns a `Follow` on `events.subscribe` for a ledger source (`cardo-wire-v3.md` §13). Both are streams. A stream exists only on a `wire.connect` client and has a connection of its own. Opening sends nothing; the first wait subscribes.
- `client.wait(streams, timeout=None)` waits in one place on every watch and follow in the list and returns `(stream, value)`, a `Change` for a watch and an `Event` for a follow, for the first one that has a value, or `None` when `timeout` seconds pass with none. With no timeout it waits until there is a value. With no open stream in the list, a timeout makes `wait` the loop's sleep and it returns `None`; with no timeout it raises `ValueError`, because it could never return and would write the alive line for ever.
  - Each stream recovers on its own, with its own connection and its own backoff, as described below. One stream reconnecting does not delay a value from another.
  - The wait is one `select` of at most one second over every stream's connection, with the alive tick and `Stopped` of every other wait (**Waits** below), so contract item 4 holds unchanged.
  - When several streams have a value ready, `wait` returns them one per call, in an order that starves none of them: of the streams with a value, the one served longest ago.
  - `stream.close()` ends one stream. A closed stream in the list is skipped.
- `client.watch(graph, type=None, where=None, fields=None)` and `client.follow(source, filter=None, after=None)` are `open_watch` and `open_follow` plus `wait` on that one stream with no timeout. Each yields the stream's values.
- **A watch's values.** A `Change` has `reset`, `rows`, `upsert`, `remove`, `fence`, `cursor`, `receipt_id` and `cause`. The subscribe reply yields a reset carrying the full row set. A diff line yields `upsert` and `remove`. A server reset line yields a reset.
- **A follow's arguments.** `after` is `None` or a mapping with exactly the keys `incarnation` (string) and `seq` (integer), the ledger cursor of `cardo-wire-v3.md` §13. Anything else raises `ValueError` at `open_follow`. So does the source `kernel`: its cursor dies with the incarnation, and a program that wants graph state uses `open_watch`. `filter` is the source-defined JSON, and is omitted from the request when `None`.
- **A follow's subscribe.** The follow sends `events.subscribe {source, filter?, after: seq, incarnation}` from its cursor, or `{source, filter?}` when it has none. The reply sets `follow.cursor` to `{incarnation: reply.incarnation, seq: reply.cursor}` and yields nothing.
- **A follow's values.** An `Event` has `kind`, `source`, `cursor`, `row` and `details`.
  - `"row"` comes from a `ledger.row` line. `row` is the line's `{kind, identity, payload}` and `cursor` is `{incarnation, seq}` at that row.
  - `"caught_up"` comes from a `caught_up` line, with that line's cursor and `row: None`.
  - `"reset"` is described under `lag` below.
  - `follow.cursor` is always the newest cursor the follow has seen, whether from a reply, a row or a `caught_up`. It never moves backwards except at a reset.
- **A lost connection.** EOF, a close, a reconnect that fails, and a subscribe whose reply does not arrive within the client's timeout are a lost connection. The stream subscribes again on a new connection after its backoff, 0.1 s doubling to 5 s. What the caller sees differs by stream, because a ledger has a durable cursor and a graph's state has none.
  - A watch yields the new subscribe's reply as a reset. It does the same after a `lag` event. That reset is the re-list: the caller replaces its set and has missed no final state.
  - A follow re-subscribes from `follow.cursor` and yields nothing for the loss. A kernel restart and a `source_unavailable` refusal are handled the same way. The wire guarantees no row in between is skipped (`cardo-wire-v3.md` §13), and the cursor guarantees none is repeated.
- **`lag` is a follow's only reset.** A `lag` can come as the subscribe's refusal or as a `lag` line mid-stream (`cardo-wire-v3.md` §13 says when). The follow then re-subscribes without `after`. On that reply it yields one `Event(kind="reset", cursor=<the reply's cursor>, details=<the lag>, row=None)` and sets `follow.cursor` to it. `details` is the refusal's `details` when the `lag` was a refusal, and the whole `lag` event object when it was a line. The caller re-reads state from the product. Every row after the reset's cursor follows.
- **What a stream raises.** Any other refusal of a subscribe, `source_unknown` and `invalid_argument` included, raises from `wait` as the named `Refused` subclass, on the first subscribe and on a re-subscribe; the program exits and the host's backoff is the retry. A line that is neither a subscription line nor the reply raises `ProtocolViolation`.
- **One implementation.** `Watch` and `Follow` share the connection, backoff, reply deadline and step loop. They differ only in the subscribe request, the line decoding, and what a loss means.

- **Refusals.** A refused call raises a `Refused`. `Refused(message, details, *, request_id=None, code=None)` has attributes `code`, `message`, `details` and `request_id`, and a subclass names its code as a class attribute `code`. The package commits named subclasses for the base provider's refusal codes in `cardo.operations`.
- **Table.** `table` is any object with an optional `ERRORS` (a mapping from code to a `Refused` subclass) and an optional `OPERATIONS` (a container of operation names). A table without `OPERATIONS` (or with it `None`) only chooses error classes and gates no operation: the kernel answers every call. With a table that has `OPERATIONS`, a call to an operation that neither the table nor cardo's own lists raises before anything is sent: a `Refused` with code `unknown_operation`, no `request_id`, and the name in `details.operation`. It is the code a kernel answers for an operation it does not have. For a refusal the client raises the product's class for the code, built as `Class(message, details, request_id=...)`; otherwise cardo's own subclass for the code, built the same way; otherwise `Refused(message, details, request_id=..., code=code)`. A product's class wins for a code of cardo's own provider too. A class in `ERRORS` that does not subclass `Refused` is refused when the client is constructed.
- **Failures.** On a `wire.connect` client, `CallTimeout`, `Disconnected` and `ProtocolViolation` each close the connection, and the next call opens a new one. Nothing is retried for the caller: a write whose reply was lost has an unknown outcome, and the caller is told so. Before it sends, a `wire.connect` client replaces a connection the kernel closed while it sat idle; nothing was sent on it, so that is not a retry, and it is what lets the first call after a kernel restart succeed. Any exception that leaves a call mid-exchange, `Stopped` included, closes the connection, so the next call is never read against a stale reply.
- **Waits.** Every wait is a `select` of at most one second on a buffered socket reader. When `program` is given, each tick writes the alive line and raises `Stopped` at EOF, and no select runs past the moment the next alive line is due, so the lines stay about a second apart however a wait's ticks fall. This is contract item 4's guarantee.
- **Transcript.** When a directory is given, requests and responses (subscription lines included) are appended to `requests.ndjson` and `responses.ndjson`. Each rotates at 16 MiB and keeps one previous file.
- A client is used from one thread.

### 4.3 `cardo.worker`

`worker.serve(operations, to_error=None)`: the request and response loop that `WorkerRuntime` drives. It takes the channel the same way as §1 item 3, answers a malformed line with `malformed_request` and an unknown operation with `unknown_operation` without ending the loop, and exits on stdin EOF or a broken pipe. cardo's own workers (`nvext_worker.py`, `nvingest_worker.py`, `cardo_test_worker.py`) run it.

A handler that raises is answered with an error object built by `to_error(exc)`. The default, `worker.error_object`, is the shape cardo-execution's `map_backend_error` reads: `code`, `message`, `details`, `python_type` and `traceback` (its last 4096 characters). A `wire.Refused` keeps its code and details, and any other exception is `worker_failed`. A result that is not strict JSON is a `worker.InvalidResult`, which the default answers as `extension_contract_violation`, the code the host maps to its contract violation. A product passes its own `to_error` to keep its own codes; if that function fails, the default answers.

Parsing a line, choosing the handler, and building the result, `malformed_request`, `unknown_operation` and error-object replies are one function, `worker.reply`, which this loop and the program shell's serve thread (§4.1) both call. The channel handling is not shared.

### 4.5 `cardo.handlers`

A module's handlers and its one handler process (design `cardo-lattice-v1.md` §3.3; `docs/cardo-app-guide.md` §11). `from cardo import operation, Graph` declares a handler; the package imports `cardo.handlers` on first use of one of its names, so `python -m cardo.handlers` runs code the package has not already imported. That is the process cardo-app starts for each module with Python under `operations/`, on the pinned interpreter (§3).

- **Declaring.** `@operation(name, effect="write", example=None, examples=None)`. The input schema comes from client parameters (excluding the graph parameter and the optional `ctx`) and their annotations (`str`, `int`, `float`, `bool`, `list[...]`, `dict[str, ...]`, `dict` or `Any` as `json`, `Literal[...]` as `enum`, `X | None` nullable). A parameter with a default is optional. The description is the docstring's first paragraph, and each parameter's is its `:param name:` line. A parameter with no annotation refuses the load `unannotated_parameter`, and one with no `:param` line refuses `undescribed_argument`. The module and interface naming rules are in lattice §3.5.1. Omit `graph` for a graph handler or set `graph=None` for an unfenced handler. A module's `long=True` handler must take `ctx`, declare a positive finite `timeout` in seconds, and be unfenced or a graph read (§2 and Wire v3 §28.1). The `idempotency` option accepts the name of a top-level string input, or the declaration object from Wire v3 §16.
- **The process.** It speaks the stdio protocol of §4.3 with `WorkerRuntime` (`worker.runtime_info`, `worker.activate`, `worker.shutdown`), plus `handlers.load`, which imports `operations/*.py` in name order with `operations/` first on the path and returns declarations and violations. Each operation request carries `{op: <operation>, args: {arguments, caller, snapshot?}}`. Handlers contributed by programs run on the program's serve thread and must be short (§4.1).
- **Direct host calls.** A host composing `ProgramProcess::call` itself may set the admitted opaque caller beside the checked input: `{arguments, caller, snapshot?}`. The program shell reads this `caller` into each handler's `ctx.caller`; it is never a client argument. Without the member `ctx.caller` is `None`.
- **A call.** A handler on a graph is given a `Graph` over the snapshot the kernel sent: `get(id)`, `query(type=None, where=None)` (equality on a dotted payload path, `domain.<attr>`, `id`, `type` or `revision`, or one of `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, `exists`), `nodes(type)`, `new_id(type)` and `propose(edits, value=None)`. Each node it hands out (a `Node` with `id`, `type`, `revision`, `payload`, `domain`, `links`) is recorded, and a get of a missing id is recorded as absent. A write handler answers `{value, edits, reads}`; returning a plain value proposes nothing. A read handler and an unfenced handler answer `{value}`.
- **Refusing.** `raise cardo.Refusal(code, message, fix)` answers that code with one violation carrying the fix line. Any other exception answers `handler_failed`, its traceback on stderr and in the details.
- **Across a reload.** A hot reload (design §3.6) starts a fresh process for the new declarations and retires the old one: the call it is running finishes, then it gets `worker.shutdown` and is not started again. A program's file changing restarts that program under the supervisor (§2), as a stop and a start.
- **Never its own kernel.** The process is given no client for its kernel, and `handlers.load` makes a connect to the kernel's own socket from the process refuse `reentrant_call` at once, with the fix line to declare the operation long.

### 4.4 Live discovery: `cardo.mount`, `cardo.mounts`, `app.tools`

```python
import cardo

with cardo.mount("notes") as app:
    rows = app.ops.graph_query(graph="notes")
    app.call("node.patch", {"graph": "notes", "id": rows["rows"][0]["id"],
                           "set": {"archived": True}, "target": {"fence": rows["fence"]}})
```

`cardo.mount(name=None, *, root=None, socket=None, owner=None, program=None, table=..., **options)` reads the local live registry, checks protocol 3, reads discovery and returns `cardo.live.Client`. The name uses `mount[@owner][/graph]`; a graph suffix supplies the client's default graph. Graph requests to a multi-owner kernel with no default need an explicit owner. `root` defaults to `CARDO_ROOT`, else the platform default (`docs/cardo-lattice-v1.md` §9.1); `socket=path` bypasses registry lookup and connects directly. `cardo.mounts(root=None)` reads the live registry each time and returns full records, checking the process and socket lock. A program may mount a peer, but takes that peer's write fence from a read of that same peer.

An operation is `app.ops.watch_set(recipe="verify")`; dots in names become underscores. `app.ops["watch.set"]` is the unambiguous spelling when names collide after conversion. Attributes carry the declaration's description as their docstring. `app.call(name, args)` returns the result. `app.reply(name, args)` returns the full envelope, including a top-level fence or receipt; `app.last_reply` retains the most recent envelope. Each client belongs to one thread. There is no automatic retry.

Arguments are checked against the discovered schema before sending; a bad value raises `ValueError` with its path. Discovery builds refusal classes: `app.errors.StaleRevision` (also `app.errors.stale_revision`) is a `cardo.wire.Refused` subclass with `code = "stale_revision"` and the error's description as its docstring. Class identity is retained across catalogue refreshes. A reply whose top-level `generation` differs marks discovery stale; before the next call or tools read, the client requests `registry.discover {since: previous_generation}` and applies its delta or whole replacement. An operation that disappeared is still sent once so the kernel can supply its refusal and replacement fix. Declare a successor with `@operation("notes.new", replaces=["notes.old"], ...)` (Rust: `OperationDeclaration::replaces`). A call to the old name refuses `unknown_operation` with a fix naming `notes.new`. A replaced name cannot also be live, and two successors cannot claim the same name; either refuses activation.

Pass a product's refusal classes as `table=` using the `ERRORS` mapping from §4.2. The client validates and captures that mapping at mount time. A supplied class wins for its code, including codes absent from discovery. For a discovered code, both spellings under `app.errors` refer to the class the client raises. Other discovered codes keep their generated classes. Operation lookup continues to use live discovery, and class identity on the same client survives refreshes and reconnects.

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

Call `cardo.use_errors(table)` at import time in a file loaded by the product's handlers or programs to set their process-wide default. Cardo uses it for subsequent `cardo.mount()` calls that omit `table`, including the clients it supplies as `ctx.app` and `program.app`. An explicit `table=` overrides the default for that client. Pass `table=None` to use the generated classes for one client or call `cardo.use_errors(None)` to clear the default for future clients. Each process sets its own default, and replacing it leaves existing clients' classes intact.

`app.tools()` returns every declared operation as `{name, description, input_schema}`. `input_schema` is JSON Schema, including nested objects, nullable fields, arrays, maps, references, literal/reference unions, addresses, and input/output file descriptors. Unknown schema kinds fail explicitly. The product package uses only the standard library. Conformance compares the tools' names, keys, properties and required fields with discovery; the one-time acceptance independently checks all schemas with the JSON Schema metaschema and every declared example.

`cardo.mount` discovers Protocol 3 operations and refusals at runtime. The lower-level `cardo.wire` client uses the packaged Protocol 3 base table and optional caller-supplied tables (§4.2). Code: `cardo.live`, `cardo.schema`, `cardo.program`; Rust contribution bridge: `cardo_app::dir::programs`, `cardo_execution::program::Contributions`.

## 5. cardo's own hosts

- cardo-proof starts its Python children through the pin. `just install-proof` runs the install. A build-tree run takes `CARDO_PROOF_PYTHON` and `CARDO_PROOF_PACKAGE_DIR`.
- cardo-proof has a program host for the gates: `serve --program <entry>` with its config, deadline and grace. Its host operation `proof.programs` returns each program's last `ProgramEvent` fields, and `proof.program_call {op, args, deadline_ms}` makes a call into the program (§2 **Call**) and returns `{ok: true, result}` or `{ok: false, error}`.

## 6. Gates

One suite, `conformance/program_suite.py`, run by `just conformance` against cardo-proof. Each gate names a product claim. Each has a red leg that fails on the gate's own assertion (G2 has three), kept in the suite the way `wire_suite.py` keeps its break modes.

- **G1, lifecycle.** A program receives its config. Stopping the host ends the program by EOF within the grace period. A raw child that ignores EOF is killed by the host when the grace period ends. Killing the host with SIGKILL leaves no program process within the grace period, both for a program in a wait and for a program hung in a Python loop that reaches no wait. A program that exits is restarted, and `proof.programs` shows `restarting`, reason `exited`, a growing backoff, then a new pid. Red: the hung program started without the shell survives the host's SIGKILL, so "no program process" fails.
- **G2, liveness.** A program whose loop hangs is restarted with reason `silent`. A program idle on a quiet watch, and a program waiting on a call the suite's proxy holds for longer than the deadline, are not restarted. Red, three legs: the hung-loop host run with no deadline set, so "restarted with reason `silent`" fails; and, for the quiet watch and for the held call, a program that connects without `program=`, so its waits write no alive line and "not restarted" fails.
- **G3, channel.** A program that calls `print()` and writes raw bytes to fd 1 keeps running, and both appear in the host's stderr. A raw child that writes another line on the stdio protocol channel is restarted with reason `violation`. Red: the same program started without the shell.
- **G4, watch.** A program's watch yields the snapshot, then a diff for each commit the suite makes. After the suite floods past the subscriber queue while the program stalls, and after the proxy cuts the connection, the next change is a reset whose rows equal `graph.query` at that fence. A bad call raises the named `Refused` subclass. A client built with `wire.over` on a pipe pair the suite bridges to the host makes a call, receives a refusal as the class a hand-written table maps, and after the suite closes the pipe raises `Disconnected` on its next call without reconnecting. That hand table has `ERRORS` only, so a call to a product operation outside cardo's own table reaches the kernel; with a table that has `OPERATIONS`, an unlisted operation raises `unknown_operation` with no request id and nothing sent. In the same program host, a program waits on two watches of different types: a commit to each type yields that watch's diff from the one wait; a wait with a short timeout and no commit returns `None` and the program is not restarted; after the proxy cuts every connection, each watch yields its own reset equal to `graph.query` for its type. Red: the proxy swallows the `lag` event and holds the connection.
- **G5, pin and install.** After `install` into an empty prefix, the host started from that prefix runs the program on the recorded interpreter (a wrapper interpreter that leaves a marker proves which one ran) with the installed package and no source directory on the path. With `runtime.json` removed, the host refuses to start and names the missing file. The override variable wins over the file, and with it set the host starts without the file. Red: `runtime.json` names the plain interpreter, so the marker is absent.
- **G6, calls.** The suite calls into a program through `proof.program_call` (§5).
  1. A served call returns its handler's result, and a handler that raises returns its error object with the handler's own code.
  2. Decorators are registered and callable at startup, before the program loop needs to register anything.
  3. A handler that sleeps past the deadline yields `call_timeout`; the program's watch delivers a commit made during the sleep; the program restarts with reason `call_timeout`.
  4. A call made while the program is restarting is `program_unavailable`, and a call after the next `running` event is answered by the new child.
  5. A program whose loop hangs while its handler keeps answering, through a wire client given `program`, is restarted with reason `silent`.

  Red: the host runs with no liveness deadline while the handler keeps answering, so leg 5's "restarted with reason `silent`" fails.

- **G7, follow.** It runs on `cardo-proof serve --program … --ledger L`, which registers L's reference ledger `proof` as a ledger source, through the suite's proxy. The suite appends with `cardo-proof ledger --ledger L append|prune`. The program records every `(stream, value)` its wait returns.

  1. **Replay then live, beside a watch.** The suite appends N rows. A program that opens `open_follow("proof", after=c0)` and an `open_watch` on the graph waits on both. It records the N rows once each, in seq order, then one `caught_up`. A row appended next arrives from the same wait, and a commit to the graph yields the watch's diff from it too.
  2. *Removed 2026-11-20 (Lance ruling).* The lost-connection resume leg failed intermittently on row ordering around its stall, and it is no longer gated.
  3. **A kernel restart resumes from a stored cursor.** The suite stops the host and starts a new one on the same ledger file. It appends K rows, then starts a program with `after` set to the last cursor the first program recorded. That program records exactly the K rows, with no reset. This is the module's real path: the kernel stores the cursor, and the restarted program passes it.
  4. **`lag` is a reset.** With the follow stalled behind its cursor, the suite prunes past it, then appends a row. The program records one `reset` whose `details` carry `floor`, and then that row. `open_follow("nope")` raises the named `source_unknown` subclass from its first wait.

  Red: the proxy's `lag_resume` mode answers every `events.subscribe` that carries `after` with a `lag` refusal (plausible `floor` details) and never forwards it. Leg 3 goes red on "no reset".

  Wake latency is not gated. It belongs to the consumer's own measurement, and a repo gate keeps no timed windows.

## 7. Explicitly unsupported

- Provisioning CPython. Module dependency environments are created explicitly by `cardo deps install` (§3).
- An embedded interpreter, or any language but CPython. arris built both, measured them and adopted the child.
- A guaranteed graceful exit. Item 7 stands in for it.
- On Unix, containing descendants that start their own session. They outlive the program's process group.
- On Unix, a program hung in native code that holds the interpreter lock while its host is killed. No Python thread can run then, so the shell cannot end the process. A live host still kills it, at the liveness deadline or at stop.
- Detecting a program whose loop turns but does the wrong thing, or one that calls `program.alive()` from a loop that makes no progress.
- Retrying a call for the caller, and exactly-once writes.
- Following the `kernel` ring source, or several sources on one follow (`cardo-wire-v3.md` §13 supports neither).
- Committing a consumer cursor (C3) over the wire. `events.subscribe` writes no C3 row. A product that needs a must-see fence for a wire consumer serves its own commit operation, which calls `cardo_store::cursors::advance` in the source's fence database.
- Waiting on anything but watches and follows owned by this client (a call's reply, another client's streams, arbitrary descriptors), and ordering between streams' values. Each stream's own values are in cursor order.
- A watch or a follow on a descriptor client, and a reconnect hook for one.
- Watching files and replacing a program. Caller identity and admission. Both are the host's; cardo-app does the first for the modules a kernel loads (design §3.6).
- Any program-to-host message on the pipe other than startup declarations, the alive line and a reply to a host call. Other program traffic uses the socket.
- For host calls: more than one handler running at a time; streaming or partial replies; a call the host retries; cancelling a call; a deadline that excludes time queued behind another call, so a burst that outruns the one serve thread restarts a healthy program; a program calling the host over the pipe; a call into a `SourceProcess`.
- Resource limits or sandboxing. The process boundary is a failure boundary.
- Verifying installed package files at start. An installed file edited by hand is not detected.
- On Windows, job breakaway and parent jobs that prohibit nesting. Assignment failure refuses with `containment_unavailable`.
- On Windows, descriptor clients (`wire.over` raises `Disconnected` with `unsupported_platform` before touching either descriptor). The G4 pipe check applies on Unix.
- On Windows, native module watch notifications and the developer CLI's `run`, `serve --once` and foreground modes.
