# cardo programs v1: hosting Python programs

Status: contract, approved by Daedalus 2026-11-10 (T-13194, spec r3; record `architecture/contracts/cardo-programs-v1.yaml`). Sections 1 to 7 are normative. Amendment A4 (approved 2026-11-13, T-13462, record e6e8c1a) adds ledger follows and mixed waits to §4.2 and gate G7. Amendment A1 (approved 2026-11-10) added `wire.over` and the refusal class contract to §4.2 and one leg to G4. Amendment A2 (approved 2026-11-10, record 5de1861) added `open_watch` and `wait` over several watches to §4.2 and one leg to G4; implemented under T-13228. Amendment A3 (approved 2026-11-11 on the kernel's task T-13344, record addc47b) added a host call into a running program: item 8 of §1, **Call** in §2, `program.serve` in §4.1, the shared reply step in §4.3 and gate G6; the approved text is §3.1 of praesidium-kernel's `docs/proposals/kernel-modules.md` r2 at c39436c, and it is implemented under T-13358 at 97a55b1. Implemented under T-13194: the process side at c7390d4 and 4d27ad6, the wire side at d1d7ae3. Where the landed client made a choice the approved text left open, §4.2 now states it (the unlisted-operation refusal, the `Change` and `Rows` fields, replacing an idle connection the kernel closed, and what a watch treats as a lost connection).

## Why

Lance ruled on 2026-11-10: "i am looking for praesidium-kernel owning the python lifecycle using rust native python runtime", "arris has a working python implementation", and "where possible, we should move items from arris down to cardo so we can reuse it in praesidium-kernel."

The praesidium kernel will host long-running Python programs (task T-13193, kernel program host). Each is a CPython child that the kernel spawns, restarts and reaps. The program runs its own loop and calls the kernel back over the kernel's socket. The first program is the mail delivery service, read-only.

Three products now start Python children from a cardo host: arris, foundry and the praesidium kernel. Today each one has its own answer, or none, to four questions: which interpreter, how a child is supervised, what the child's side of the pipe looks like, and how Python talks to a cardo socket. This spec gives cardo one answer to each.

What exists, read at cardo 94d58bb and arris 0b7790cf:

- cardo-execution owns how a Python child is launched (`WorkerConfiguration`, `command_for`) and has two supervisors. `WorkerRuntime` drives a request and response worker. `SourceProcess` supervises a wake-only watcher.
- `SourceProcess` is wrong for a program in three ways. Its stdout accepts exactly `{"wake":{}}` and restarts the child on any other line. It has no liveness deadline, so a child that hangs with its pipes open is never restarted. Its `stop()` sends SIGKILL at once.
- cardo has no interpreter pin. cardo-proof and foundry start a bare `python3`. arris records one interpreter at install in `runtime.json`, but falls back to a bare `python3` when the file is missing.
- cardo has no Python package. The request loop is hand-rolled three times in cardo (`nvext_worker.py`, `nvingest_worker.py`, `cardo_test_worker.py`) and once in foundry. Only arris's copy guards stdout and answers a malformed line.
- arris has a wire client transport on the standard library, with typed errors and a generated operation table. It has no subscribe. A timeout poisons its session, and it reads its socket path from the environment.

## 1. The program contract

This is what a program relies on and what a host relies on.

1. **Config.** The first line on stdin is one JSON object, the host's config for this start of the program, passed through unchanged. The host supplies it afresh for every start, automatic restarts included (§2). The socket path and whatever identifies the program as a caller travel in it. The shell and the client read nothing from the environment.
2. **Stop.** Stdin stays open. EOF means exit now. To stop a program, the host closes stdin, waits a grace period the host sets, then kills and reaps. Host death produces the same EOF. The shell enforces the same bound from inside: at EOF it gives the program's thread the grace period to exit, then ends the process itself (§4.1). So a program is gone within the grace period of EOF whether or not a host is alive to kill it.
3. **Channel.** Before any program code is imported, the shell duplicates fd 1 as the protocol channel and points fd 1 at stderr. `print()` and C-level writes to stdout therefore land in the log. The protocol channel carries the alive line, `{"alive":{}}`, and a reply to a host call (item 8, amendment A3). Any other line on it is a violation: the host kills and restarts the program.
4. **Liveness.** If the host sets a deadline and no alive line arrives within it, the host kills and restarts the program. The shell writes the first alive line after it reads the config and before it imports the program. After that the line is written only from the program's own thread, at most once a second: by `cardo.wire` inside every wait it makes (a reply, a subscription line, an idle tick, a reconnect backoff), by `program.wait()`, and by an explicit `program.alive()`. No side thread writes it. Every wait in `cardo.wire` is bounded (§4.2), so waiting on the kernel never counts as silence and no wait hides a hang. A host sets the deadline above the longest stretch its program computes between two waits. While a program is inside a wait its alive lines are about a second apart, so a deadline of several seconds or more is safe and one near a second is not.
5. **Log.** Stderr is inherited by the host and is free-form.
6. **Restart.** Any exit restarts the program with backoff, including exit 0. A program has no "finished".
7. **Kill-safe.** A program must be safe to kill at any instant. The grace period is a courtesy.
8. **Calls (amendment A3).** After the config line, each further line on stdin is one request from the host, `{"id": n, "op": "...", "args": {...}}`. The host assigns `n`, serial per child. The program answers on the protocol channel with `{"id": n, "ok": true, "result": ...}` or `{"id": n, "ok": false, "error": {...}}`, the envelope `worker.serve` answers. A reply is not an alive line and does not count as liveness. A host that never calls, and a program that never serves, behave as they did before A3.

The host's, not cardo's: which programs run, what the config holds, watching a program's files and deciding to replace it, the deadline and grace values, and how a program is admitted as a caller.

## 2. `ProgramProcess` (Rust, cardo-execution)

`cardo_execution::program::ProgramProcess` supervises one program. `SourceProcess` keeps its public API and its behaviour exactly. Both become thin entries over one private supervision loop (spawn, config line, held stdin, backoff, kill and reap, event queue), so there is one loop and not two.

- **Start.** `ProgramProcess::start(ProgramSpec)`. The spec holds the `WorkerConfiguration` (from the pin, §3), the entry (`module` or `module:function`, default function `main`), the config factory, `initial_restarts`, `alive_within: Option<Duration>`, `stop_grace: Duration`, and an `updated` notify callback.
- **Config factory.** The config is a host function, not a value. The supervisor calls it immediately before every spawn, the first start and each automatic restart, and only after the previous child has been reaped. It receives the restart count and returns the config object or an error. An error is a `start_failed` with backoff. A host that admits each incarnation with its own credential mints the new one and revokes the old one here.
- **Launch.** The child is `<executable> -m cardo.program <entry> --grace-ms <stop_grace>`. The shell, not the program, is the process entry. That is what makes contract item 3 hold for import-time code, and the grace argument is what lets the shell enforce item 2 without the host.
- **Backoff.** As `SourceProcess` today: 1 s, doubling to 60 s, reset after 60 s of uptime. A start failure, an exit, a violation and a missed deadline all use it.
- **Events.** `updates()` yields `ProgramEvent {state, pid, restarts, backoff_ms, error, reason}`. `state` is `running` or `restarting`. `reason` is set on `restarting`: `exited`, `violation`, `silent`, `start_failed` or, under A3, `call_timeout`. The `updated` callback fires after each queued event.
- **Stop.** `request_stop()` closes the child's stdin and returns. `stop()` does that, waits up to `stop_grace` for the exit, then kills and reaps; it returns only when the child is reaped. `Drop` calls `stop()`. A host stopping several programs calls `request_stop()` on each, then `stop()` on each, so shutdown costs one grace period and not one per program.
- **Call (amendment A3).** `ProgramProcess::call(op, args, deadline, done)` writes the request and returns. `done` is called exactly once, with the result, the handler's error object as the handler built it, `program_unavailable`, or `call_timeout`. It may be called before `call` returns. It runs on the supervisor's thread: it must not block and must not call the `ProgramProcess`. `SourceProcess` has no call.
  - `program_unavailable`: there is no running child when `call` is made (not yet started, in backoff, stopping or stopped), or the child ends before it replies, for any reason: exit, violation, silence, a stop, or another call's timeout.
  - `call_timeout`: the deadline runs from `call`. A call that passes it is answered `call_timeout`, and the supervisor kills and restarts the program with reason `call_timeout`, under the usual backoff. A handler is expected to answer from what its program already holds; one that cannot is treated as hung.
  - A reply line whose id is not outstanding is a violation, as any unexpected line is. That includes the `id: null` answer to a malformed request, which only a host bug can cause.
- **Replace.** There is no replace verb. A host stops the process and starts a new one. `restarts()` returns the current count for a host that wants to carry it into `initial_restarts`.

## 3. Interpreter pin and install (Rust, cardo-execution)

`cardo_execution::interpreter`. A module, not a new crate: this crate already owns the launch command, and a resolved pin is a `WorkerConfiguration`.

- **One file, one shape.** `<prefix>/lib/<product>/runtime.json`: `{"python_executable", "python_version", "python_implementation"}`. Unknown keys are ignored on read, and install takes extra keys to merge in, so arris keeps its `host_api` key.
- **Install.** `install(lib_dir, interpreter, minimum_version, extra)`. It runs the interpreter and refuses unless it is CPython at or above the minimum (cardo's own floor is 3.11; a product may pass a higher one). It writes the embedded `cardo` package to `<lib_dir>/python/cardo/`, replacing the directory by rename. It writes `runtime.json` last, by rename. The product's install recipe names the interpreter path. cardo provisions nothing.
- **Resolve.** `resolve(lib_dir, env_override)`. The executable comes from the named environment variable when it is set, otherwise from `runtime.json`. It refuses, with a code, when the file is missing or malformed or the executable does not exist. There is no bare `python3` fallback. `installed_lib(product)` finds `<prefix>/lib/<product>` from the running executable with symlinks resolved.
- **Use.** `Pin::worker(module, extra_python_path)` returns the `WorkerConfiguration`, with the installed package directory first on the path. `Pin::probe()` runs the interpreter and returns the report a product prints in its own `info`: executable, recorded version, live version, implementation, and where it was resolved from. A difference between recorded and live version is reported, not refused.
- **Source-tree runs.** `Pin::from_parts(executable, package_dir)` builds a pin with no file, for a host run from a build tree and for tests.
- **Embedding.** The package source lives in the crate at `crates/cardo-execution/python/cardo/`. A `build.rs` embeds every file under it, so there is no hand-kept file list. The installed Python therefore always matches the cardo rev a product's Cargo.toml pins. There is one pin, no registry, and no need for a cardo checkout on the build machine.

## 4. The `cardo` Python package

Standard library only. No product operation names.

### 4.1 `cardo.program`

The shell for §1. `python -m cardo.program <entry> --grace-ms N` takes the channel, reads the config line, writes the first alive line, starts the stdin thread and the serve thread, imports the entry and calls it with a `Program`.

The stdin thread never writes, the alive line or anything else. Until EOF it reads request lines and queues them for the serve thread (amendment A3). At EOF it sets the stop flag, which the waits below turn into `Stopped`. It then waits the grace period, and if the process is still running it ends the process with `os._exit`. Between EOF and that exit the thread does no I/O: it writes nothing to stderr or to any other descriptor, so nothing a reader fails to drain can hold the exit back. The exit does not depend on the program's thread reaching a wait, so a program hung in Python code is gone within the grace period of EOF, with a host or without one. Item 7 already requires a program to survive this.

- `program.config`: the config object.
- `program.alive()`: write the alive line if a second has passed since the last one.
- `program.wait(seconds)`: sleep, writing alive, and raise `Stopped` at EOF.
- `program.stopping`: true after EOF.
- `program.serve({op: handler}, to_error=None)` (amendment A3) registers the handlers for host calls and returns at once; it may be called once. Unlike `worker.serve` it does not block. The shell starts one serve thread before it imports the program. Requests that arrive before `serve` is called wait in the queue and are answered after it. The serve thread runs handlers one at a time in arrival order and writes their replies. An operation with no handler is answered `unknown_operation`. Writes to the channel, alive lines and replies alike, are whole lines under one lock, and a broken channel ends the process with `os._exit`.
- A handler runs on the serve thread while the program's own thread runs its loop. State they share is the program's to guard. `program.alive()` writes only when called on the program's own thread and does nothing on any other, so a handler cannot keep a hung program alive, whatever it calls. A handler that calls the kernel uses its own `wire.connect` client.
- `Stopped` subclasses `SystemExit`, so a program's own `except Exception` does not swallow it and an uncaught one exits 0.
- An uncaught exception prints its traceback to stderr and exits 1. A return from the entry exits 0. The host restarts either way.
- Every exit the shell makes is `os._exit`, on the program's thread as well as on the stdin thread. The shell never enters interpreter shutdown, where exit handlers and flushes could block and where the stdin thread could no longer run. So whatever the program's thread is doing or blocked on after EOF, a traceback write included, the stdin thread's exit still fires at the grace period. Exit handlers do not run; item 7 covers that.

### 4.2 `cardo.wire`

`wire.connect(socket_path, program=None, timeout=30.0, transcript=None, table=None, client=None, caller=None)`. The path is an argument. Nothing is read from the environment.

`client` and `caller` are the wire's attribution labels. When given, every request carries them beside `id`, `op` and `args`, and the kernel's request log names them. They are labels, not identity; admission is the host's. A `caller` the wire would log as invalid (anything but 1 to 128 of letters, digits and `._:@/+-`) is refused when the client is constructed. `wire.over` takes the same two.

`wire.over(read_fd, write_fd, program=None, timeout=30.0, transcript=None, table=None)` returns the same client over two descriptors the caller has already opened, for a product that speaks the wire to a child over its stdin and stdout. One implementation serves both constructors: `call`, `query`, id correlation, the timeout, refusal decoding, the bounded waits and the transcript are shared. A descriptor client never reconnects. `CallTimeout`, `Disconnected` and `ProtocolViolation` close it, and every later call raises `Disconnected`. The caller owns whatever is behind the descriptors and ends it. `watch` raises on it, because a watch needs a connection of its own.

- `client.call(op, args=None, timeout=None)` sends `{"id","op","args"}` and returns `result`. Ids are serial and the reply's id is checked.
- `client.query(document_id, type, where, fields, order, limit)` runs `document.query` and follows `after` to the last page. It returns `Rows(rows, fence)`. A commit between two pages refuses `stale_page`; the caller queries again.
- `client.watch(document_id, type, where, fields)` runs `query.subscribe` on its own connection and yields `Change` values. The first is a reset carrying the full row set. A diff line yields `upsert` and `remove`. A server reset line yields a reset. After a `lag` event, a close or a lost connection, the client subscribes again on a new connection, with backoff from 0.1 s to 5 s, and yields the reply as a reset. That reset is the re-list: the caller replaces its set and has missed no final state.
  A `Change` has `reset`, `rows`, `upsert`, `remove`, `fence`, `cursor`, `receipt_id` and `cause`. A reconnect that fails, and a subscribe reply that does not arrive within the timeout, are a lost connection: the watch backs off and tries again. Only a refusal or a line that is not a subscription line raises.
  `client.watch` is `open_watch` plus `wait` on that one watch with no timeout; there is one implementation.
- `client.open_watch(document_id, type, where, fields)` returns a `Watch` (amendment A2). It takes the arguments of `client.watch` and, like it, is only available on a `wire.connect` client. Opening sends nothing; the first wait subscribes.
- `client.wait(streams, timeout=None)` waits in one place on every watch or follow in the list and returns `(stream, value)` (a `Change` for a watch and an `Event` for a follow) for the first one that has a change, or `None` when `timeout` seconds pass with none. With no timeout it waits until there is a change. With no open watch in the list, a timeout makes `wait` the loop's sleep and it returns `None`; with no timeout it raises `ValueError`, because it could never return and would write the alive line for ever.
  - Each watch keeps the rules above on its own: its own connection, a reset first, and after a `lag` event, a close or a lost connection its own re-subscribe with its own backoff, yielding a reset. One watch reconnecting does not delay a change from another.
  - A refusal on one watch's subscribe, or a line that is not a subscription line, raises from `wait`, as it does from `watch`.
  - The wait is one `select` of at most one second over every watch's connection, with the alive tick and `Stopped` of every other wait (**Waits** below), so contract item 4 holds unchanged.
  - When several watches have a change ready, `wait` returns them one per call, in an order that starves none of them: of the watches with a change, the one served longest ago.
  - `watch.close()` ends one watch. A closed watch in the list is skipped.
  - Not supported: waiting on anything but watches and follows owned by this client (a call's reply, another client's streams, arbitrary descriptors); ordering between streams' values (each stream's values are in cursor order); a stream on a `wire.over` client.
- `client.open_follow(source, filter=None, after=None)` returns a `Follow`. Like `open_watch`, it exists only on a `wire.connect` client, and opening sends nothing; the first wait subscribes. `after` is `None` or a mapping with exactly the keys `incarnation` (string) and `seq` (integer), the ledger cursor of wire v2 §3.7 R3. Anything else raises `ValueError` at `open_follow`. `filter` is the source-defined JSON, and is omitted from the request when `None`.
- **Subscribe.** The follow sends `events.subscribe {source, filter?, after: seq, incarnation}` from its cursor, or `{source, filter?}` when it has none. The reply sets `follow.cursor` to `{incarnation: reply.incarnation, seq: reply.cursor}` and yields nothing.
- **Events.** `client.wait` yields an `Event` for a follow, with fields `kind`, `source`, `cursor`, `row` and `details`.
  - `"row"` comes from a `ledger.row` line. `row` is the line's `{kind, identity, payload}` and `cursor` is `{incarnation, seq}` at that row.
  - `"caught_up"` comes from a `caught_up` line, with that line's cursor and `row: None`.
  - `"reset"` is described below.
  - `follow.cursor` is always the newest cursor the follow has seen, whether from a reply, a row or a `caught_up`. It never moves backwards except at a reset.
- **A lost connection resumes and is not a reset.** EOF, a close, a subscribe whose reply doesn't arrive within the client's timeout, a kernel restart and a `source_unavailable` refusal are all handled the same way. The follow re-subscribes from `follow.cursor` after its backoff (0.1 s doubling to 5 s, as a watch does) and yields nothing for the loss. The wire guarantees no row in between is skipped (§3.7 R5), and the cursor guarantees none is repeated. This is where a follow differs from a watch: a watch's reconnect is a reset, because a document's state has no durable cursor.
- **`lag` is the only reset.** A `lag` can come as the subscribe's refusal or as a `lag` line mid-stream: the cursor is off the ledger (a replaced incarnation, or retention past it, or an `after` ahead of head). The follow then re-subscribes without `after`. On that reply it yields one `Event(kind="reset", cursor=<the reply's cursor>, details=<the lag details>, row=None)` and sets `follow.cursor` to it. The caller re-reads state from the product. Every row after the reset's cursor follows.
- **Refusals that raise.** `source_unknown`, `invalid_argument` and any other refusal of the subscribe raise from `wait` as the named `Refused` subclass, as a watch's refused subscribe does. A line that is neither a subscription line nor the reply raises `ProtocolViolation`.
- **One wait.** `client.wait(streams, timeout=None)` takes watches and follows in one list and returns `(stream, value)`, where the value is a `Change` for a watch and an `Event` for a follow. The rules already stated for watches cover follows unchanged: one select, the alive tick, `Stopped`, `None` on timeout, the fairness rule, and close. `client.follow(source, filter=None, after=None)` is `open_follow` plus `wait` on that one follow with no timeout, as `client.watch` is.
- **One implementation.** `Watch` and `Follow` share the connection, backoff, reply deadline and step loop. They differ only in the subscribe request, the line decoding, and what a loss means: a reset for a watch, a resume for a follow.
- **Not supported:**
  - Committing a consumer cursor (C3) over the wire. `events.subscribe` writes no C3 row. A product that needs a must-see fence for a wire consumer serves its own commit operation, which calls `cardo_store::cursors::advance` in the source's fence database.
  - A follow on a `wire.over` client.
  - Several sources on one follow, which §3.7 also doesn't support.
  - Following the `kernel` source. Its cursor dies with the incarnation, and a program that wants document state uses `open_watch`. `open_follow("kernel")` raises `ValueError`.

- **Refusals.** A refused call raises a `Refused`. `Refused(message, details, *, request_id=None, code=None)` has attributes `code`, `message`, `details` and `request_id`, and a subclass names its code as a class attribute `code`. The codes of cardo's own provider have named subclasses, generated from discovery and committed in the package. A refused subscribe raises too, except for a follow's `lag` and `source_unavailable` as specified above, on the first subscribe and on a re-subscribe; the program exits and the host's backoff is the retry.
- **Table.** `table` is any object with an optional `ERRORS` (a mapping from code to a `Refused` subclass) and an optional `OPERATIONS` (a container of operation names). The module §4.4 emits is one; a product may write its own by hand. A table without `OPERATIONS` (or with it `None`) only chooses error classes and gates no operation: the kernel answers every call. For a refusal the client raises the product's class for the code, built as `Class(message, details, request_id=...)`; otherwise cardo's own subclass for the code, built the same way; otherwise `Refused(message, details, request_id=..., code=code)`. A product's class wins for a code of cardo's own provider too. A class in `ERRORS` that does not subclass `Refused` is refused when the client is constructed.
- **Failures.** On a `wire.connect` client, `CallTimeout`, `Disconnected` and `ProtocolViolation` each close the connection, and the next call opens a new one. Nothing is retried for the caller: a write whose reply was lost has an unknown outcome, and the caller is told so. Before it sends, a `wire.connect` client replaces a connection the kernel closed while it sat idle; nothing was sent on it, so that is not a retry, and it is what lets the first call after a kernel restart succeed. Any exception that leaves a call mid-exchange, `Stopped` included, closes the connection, so the next call is never read against a stale reply.
- **Waits.** Every wait is a `select` of at most one second on a buffered socket reader. When `program` is given, each tick writes the alive line and raises `Stopped` at EOF, and no select runs past the moment the next alive line is due, so the lines stay about a second apart however a wait's ticks fall. This is contract item 4's guarantee.
- **Transcript.** When a directory is given, requests and responses (subscription lines included) are appended to `requests.ndjson` and `responses.ndjson`. Each rotates at 16 MiB and keeps one previous file.
- With a `table` that has `OPERATIONS`, a call to an operation that neither the table nor cardo's own lists raises before anything is sent: a `Refused` with code `unknown_operation`, no `request_id`, and the name in `details.operation`. It is the code a kernel answers for an operation it does not have.
- A client is used from one thread.

### 4.3 `cardo.worker`

`worker.serve(operations, to_error=None)`: the request and response loop that `WorkerRuntime` drives. It takes the channel the same way as §1 item 3, answers a malformed line with `malformed_request` and an unknown operation with `unknown_operation` without ending the loop, and exits on stdin EOF or a broken pipe. It is ported from arris's `arris_worker/__main__.py`. cardo's three hand-rolled loops are replaced by it.

A handler that raises is answered with an error object built by `to_error(exc)`. The default, `worker.error_object`, is the shape cardo-execution's `map_backend_error` reads: `code`, `message`, `details`, `python_type` and `traceback` (its last 4096 characters). A `wire.Refused` keeps its code and details, and any other exception is `worker_failed`. A result that is not strict JSON is a `worker.InvalidResult`, which the default answers as `extension_contract_violation`, the code the host maps to its contract violation. A product passes its own `to_error` to keep its own codes; if that function fails, the default answers.

Parsing a line, choosing the handler, and building the result, `malformed_request`, `unknown_operation` and error-object replies are one function, which this loop and the program shell's serve thread (§4.1, amendment A3) both call. `worker.serve`'s behaviour on the wire did not change with A3. The channel handling is not shared.

### 4.4 `cardo.generate`

`python -m cardo.generate --socket PATH [--provider NAME ...] --out FILE`. It reads a live kernel's `registry.discover` and emits a module: `OPERATIONS` (name to provider, kind, effect, fences_on, description), one `Refused` subclass per error code with its description, and `ERRORS` (code to class). Reading discovery and emitting are two functions, so a product whose catalogue has more than discovery carries (arris's per-argument prose) supplies its own reader and uses cardo's emitter. The product ships the emitted module; cardo's package carries only the table for provider `cardo`.

## 5. cardo's own hosts

- cardo-proof starts every Python child through the pin. `just install-proof` runs the install. A build-tree run takes `CARDO_PROOF_PYTHON` and the source package directory. No `python3` literal remains in `crates/` outside a test's explicit interpreter argument.
- cardo-proof gains a program host for the gates: `serve --program <entry>` with its config, deadline and grace, and a host operation `proof.programs` that returns each program's last `ProgramEvent` fields.

## 6. Gates

One suite, `conformance/program_suite.py`, run by `just conformance` against cardo-proof. Each gate names a product claim. Each has one red leg that fails on the gate's own assertion, kept in the suite the way `wire_suite.py` keeps its break modes; the breaks named here may be swapped for another that fails the same assertion.

- **G1, lifecycle.** A program receives its config. Stopping the host ends the program by EOF within the grace period. A raw child that ignores EOF is killed by the host when the grace period ends. Killing the host with SIGKILL leaves no program process within the grace period, both for a program in a wait and for a program hung in a Python loop that reaches no wait. A program that exits is restarted, and `proof.programs` shows `restarting`, reason `exited`, a growing backoff, then a new pid. Red: the hung program started without the shell survives the host's SIGKILL, so "no program process" fails.
- **G2, liveness.** A program whose loop hangs is restarted with reason `silent`. A program idle on a quiet watch, and a program waiting on a call the suite's proxy holds for longer than the deadline, are not restarted. Red: the same host run with no deadline set.
- **G3, channel.** A program that calls `print()` and writes raw bytes to fd 1 keeps running, and both appear in the host's stderr. A raw child that writes another line on the protocol channel is restarted with reason `violation`. Red: the same program started without the shell.
- **G4, watch.** A program's watch yields the snapshot, then a diff for each commit the suite makes. After the suite floods past the subscriber queue while the program stalls, and after the proxy cuts the connection, the next change is a reset whose rows equal `document.query` at that fence. A bad call raises the named `Refused` subclass. A client built with `wire.over` on a pipe pair the suite bridges to the host makes a call, receives a refusal as the class a hand-written table maps, and after the suite closes the pipe raises `Disconnected` on its next call without reconnecting. That hand table has `ERRORS` only, so a call to a product operation outside cardo's own table reaches the kernel; with a table that has `OPERATIONS`, an unlisted operation raises `unknown_operation` with no request id and nothing sent. In the same program host, a program waits on two watches of different types (amendment A2): a commit to each type yields that watch's diff from the one wait; a wait with a short timeout and no commit returns `None` and the program is not restarted; after the proxy cuts every connection, each watch yields its own reset equal to `document.query` for its type. Red: the proxy swallows the `lag` event and holds the connection.
- **G5, pin and install.** After `install` into an empty prefix, the host started from that prefix runs the program on the recorded interpreter (a wrapper interpreter that leaves a marker proves which one ran) with the installed package and no source directory on the path. With `runtime.json` removed, the host refuses to start and names the missing file. The override variable wins over the file. Red: `runtime.json` names the plain interpreter, so the marker is absent.
- **G6, calls (amendment A3).** cardo-proof gains a host operation that makes a call into a program.
  1. A served call returns its handler's result, and a handler that raises returns its error object with the handler's own code.
  2. A call written before the program calls `serve` is answered after it does.
  3. A handler that sleeps past the deadline yields `call_timeout`; the program's watch delivers a commit made during the sleep; the program restarts with reason `call_timeout`.
  4. A call made while the program is restarting is `program_unavailable`, and a call after the next `running` event is answered by the new child.
  5. A program whose loop hangs while its handler keeps answering, through a wire client given `program`, is restarted with reason `silent`.

  One red leg, chosen with the implementation.

- **G7, follow (amendment A4).** It runs on `cardo-proof serve --program … --ledger L`, which registers L's reference ledger `proof` as a ledger source, through the suite's proxy. The suite appends with `cardo-proof ledger --ledger L append|prune`. The program records every `(stream, value)` its wait returns.

  1. **Replay then live, beside a watch.** The suite appends N rows. A program that opens `open_follow("proof", after=c0)` and an `open_watch` on the document waits on both. It records the N rows once each, in seq order, then one `caught_up`. A row appended next arrives from the same wait, and a commit to the document yields the watch's diff from it too.
  2. **A lost connection resumes.** The proxy cuts every connection, and the suite appends M rows. The follow records exactly those M rows, with no reset and no repeat, while the watch records its reset as G4 says.
  3. **A kernel restart resumes from a stored cursor.** The suite stops the host and starts a new one on the same ledger file. It appends K rows, then starts a program with `after` set to the last cursor the first program recorded. That program records exactly the K rows, with no reset. This is the module's real path: the kernel stores the cursor, and the restarted program passes it.
  4. **`lag` is a reset.** With the follow stalled behind its cursor, the suite prunes past it, then appends a row. The program records one `reset` whose `details` carry `floor`, and then that row. `open_follow("nope")` raises the named `source_unknown` subclass from its first wait.

  Red: the proxy's `lag_resume` mode answers every `events.subscribe` that carries `after` with a `lag` refusal (plausible `floor` details) and never forwards it. Legs 2 and 3 go red on "no reset".

  Wake latency is not gated. It belongs to the consumer's own measurement (praesidium-kernel's spec measures its 100 ms target), and a repo gate keeps no timed windows.

Regression: `just check` and the existing `just conformance` classes stay green with no edit to their expectations. That is the evidence `SourceProcess` did not change.

## 7. Explicitly unsupported

- Provisioning CPython, virtual environments, or third-party packages. A product's own Python dependencies are the product's.
- An embedded interpreter, or any language but CPython. arris built both, measured them and adopted the child.
- A guaranteed graceful exit. Item 7 stands in for it.
- Reading what a reply carries beside `result`. `call` returns `result` only, so a write's receipt is not available through this client. No consumer writes through it yet.
- A program hung in native code that holds the interpreter lock while its host is killed. No Python thread can run then, so the shell cannot end the process. A live host still kills it, at the liveness deadline or at stop.
- Detecting a program whose loop turns but does the wrong thing, or one that calls `program.alive()` from a loop that makes no progress.
- Retrying a call for the caller, and exactly-once writes.
- Following the `kernel` ring source, several sources on one follow, or committing a consumer cursor over the wire (A4).
- `watch` or `follow` on a descriptor client, and a reconnect hook for one.
- Watching files and replacing a program. Caller identity and admission. Both are the host's.
- Any program-to-host message on the pipe other than the alive line and a reply (A3). Programs talk over the socket.
- For host calls (A3): more than one handler running at a time; streaming or partial replies; a call the host retries; cancelling a call; a deadline that excludes time queued behind another call, so a burst that outruns the one serve thread restarts a healthy program; a program calling the host over the pipe; a call into a `SourceProcess`.
- Resource limits or sandboxing. The process boundary is a failure boundary.
- Verifying installed package files at start. An installed file edited by hand is not detected.
- Windows.
