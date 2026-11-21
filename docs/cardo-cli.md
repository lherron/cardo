# The `cardo` CLI

One binary that operates any protocol 3 kernel, built in `crates/cardo-cli` and installed by `just install` (or `just install-cli`) as `~/.cargo/bin/cardo`. The design is `cardo-lattice-v1.md` §5; this guide says what the binary does as built. It links no product code: every kernel-specific word it prints comes from the kernel it addresses, at that moment.

Built here: addressing, `ls`, the base verbs below, fence tokens, `stop` and `restart`, the protocol check, discovery help (`card`, `help`, `help search`), generated operation commands, path files, installed `apps` and `start`. Built by T-13541: `serve`, `load` and `unload` (§8). Built by T-13567: `check DIR` and `deps install DIR` (`cardo-app-guide.md` §11). Not built yet, each with its own task: `calls`, `cancel`; `graphs move`; `map`, `resolve`, `check-addresses`; `run` (T-13547); `new` (T-13545). A reserved word that is not built yet exits 2 and says so. Which words are commands and base verbs is `cardo_app::RESERVED_NAMES`, the one list no kernel or module may be named (`crates/cardo-app/src/lib.rs`), and `crates/cardo-cli/src/main.rs` classifies every first word and verb by it.

## 1. Addressing

`cardo [--root DIR] [--text] <mount>[@<owner>][/<graph>] <verb> …`

- The mount is the name of a registry record, `<root>/run/cardo/kernels/<mount>.json` (design §4): `<kernel>` or `<kernel>:<instance>`. `--root` defaults to `~/praesidium/var`. There is no current kernel, no `use`, and no environment variable that selects one.
- A record is used only when it is live: its pid runs and holds the single-instance lock beside its socket. A mount with no record, or a record that is not live, exits 75.
- Help, guide, describe and discovery reads pass only an explicitly addressed owner; without one, kernels built on `App` answer from the kernel's shared catalog, even with no default. Unqualified multi-owner `card` keeps its owner enumeration. Graph reads, writes, resync and streams still need an owner.
- `@<owner>` names the owner on every request (wire v3 §2). Without it the CLI asks `owner.list` and uses the default owner, or the only one; on a kernel with several and no default it sends no owner and the kernel refuses `owner_required`, whose fix the CLI rewrites to the addresses to use (`address one owner: m@a or m@b`).
- `/<graph>` names the graph. Without it a command uses the one graph its owner has open (read with `resync`); none, or several, refuse `graph_required` with the graphs in `details`. A write whose `--fence` names a graph uses that graph.
- `cardo ls [--all]` prints one row per owner of every live kernel, `address` first (`cardo-proof:routed@a`), with its graphs, protocol, pid and uptime. `--all` adds records that are not live, with their state.

## 2. Output and exit codes

- One JSON object on stdout. `--text` prints the same object as `key: value` lines and its first array of objects as a table, a row's `payload` spread into columns. It prints every value whole; nothing is cut to fit. Streams (`watch`, `follow`, `log`) print one JSON line per event, and end with an `end` line.
- A refusal prints `{"ok": false, "error": {code, message, details}}` on stdout, in the one refusal shape (design §6.2), and one line per violation on stderr: `code: path: message -- fix: …`.
- Exit codes (`crates/cardo-cli/src/out.rs`): 0 ok; 1 refused; 2 usage; 3 a `wait`, `watch`, `follow`, `log --for`, `stop` or `restart` ended on its time bound; 7 a write was sent and its reply was lost (read back before repeating); 75 no such live mount.
- Every request waits for its reply against a deadline (`crates/cardo-cli/src/wire.rs`): 60 s, or for an operation discovery declares `holds: true` its `timeout` plus 10 s, a batch its `batch_seconds_max` plus 10 s, `request --timeout` when given. A write past it exits 7, a read 3; a kernel that keeps the socket open and never answers never stalls the CLI.

## 3. Fences

- Every read of a graph prints `fence`, a token, and `at`, what it names (`{owner, graph, session, revision}`). `query`, `watch`'s snapshot and diffs, `wait` and `diff` print a whole-graph fence; `get ID` prints a node-scoped one on that node (wire v3 §5).
- A write takes `--fence TOKEN`. The token carries the mount, owner, graph, session and either the revision or the node reads (`crates/cardo-cli/src/token.rs`, `Fence`). One read from another mount, owner or graph is refused `fence_mismatch` before the write is sent. A graph write that requires a fence and has no `--fence` is sent with none, and the kernel refuses it: there is no flag that means "whatever is current".
- A committed write prints `{result, receipt, fence}`, where `fence` is the whole-graph fence after the commit, so a second write needs no read in between when nothing else has committed.
- The token is `f1.` and the base64url of compact JSON; a `follow` cursor is `c1.` and the same. Only the CLI reads them; pass them back unchanged.

## 4. Verbs

| Verb | Sends | Prints |
|---|---|---|
| `card` | `registry.discover {card: true}` | the generated owner card, measured tokens and budget, generation and guide names; an unqualified multi-owner mount prints owner rows with addresses |
| `card MODULE` | `registry.discover {card: true, module: MODULE}` | one module's section of the card, with descriptions as declared (wire 3.11); an unknown module is refused with the loaded modules in its fix |
| `describe NAME` | `registry.discover {operation}`, then `{type}` | the entry with descriptions, argument prose and examples, and the generation |
| `query [TYPE] [--where path=value]… [--fields a,b] [--order f[:desc]]… [--limit N] [--after NEXT]` | `graph.query` | rows, `cursor`, `next`, `fence`, `at` |
| `get ID` | `graph.inspect` | the node and a node-scoped fence |
| `op NAME [ARGS-JSON \| -] [--fence T] [--out PATH]` | the operation as written; `graph` added from the address or fence when its discovery entry has `fences_on: graph` | `{result, receipt?, fence?}`; `graph.open`'s answer is a fence |
| `batch FILE\|- --fence T` | one `graph.batch` (wire v3 §7.1) from a file of calls, one `{"op", "args"}` object per line; blank lines and `#` lines are skipped, and a line that is not a call is a usage error naming it, with nothing sent (`crates/cardo-cli/src/batch.rs`) | `{result: {results}, receipt, fence}`; a refusal names the call in `details.call` |
| `set ID TYPE PAYLOAD-JSON [--domain JSON] [--links JSON] --fence T` | `node.set` | `{result, receipt, fence}` |
| `patch ID [--set path=value]… [--unset path]… --fence T` | `node.patch` | 〃 |
| `link ID HIERARCHY PARENT [--order O] --fence T`, `unlink ID HIERARCHY --fence T`, `remove ID --fence T` | `node.link`, `node.unlink`, `node.remove` | 〃 |
| `undo --fence T`, `redo --fence T` | `graph.undo`, `graph.redo` | 〃 |
| `watch TYPE [--where …] [--fields …] --for SECONDS` | `query.subscribe` | a `snapshot` line, a `diff` line per change, and `end` with the last cursor and fence; exit 3. A lagged stream subscribes again and prints a new snapshot marked `resubscribed`. |
| `watch --args JSON\|- [--raw] --for SECONDS` | `query.subscribe` | as `watch TYPE`, with the request's own arguments sent as given (a client relaying another's subscription, T-14122); `graph` comes from the address only when the arguments name none. Not combined with TYPE, `--where` or `--fields`. `--raw` prints the subscribe reply and every stream line as the kernel sent them (fence objects, refusals), resubscribing on lag or close and printing that reply too; the bound still ends with `end`. |
| `request JSON\|- [--timeout S]` | any | one whole wire request `{op, args?, target?, owner?}` sent as given (the CLI adds only `id`, `client`, `caller`); the reply line printed as sent, `ok: false` included. Exit 0 when a reply arrived, 7 a write's reply lost, 3 a read past its wait, 75 no live mount. For a relay that passes wire shapes through (T-14122). |
| `wait TYPE [--where …] --until EXPR --timeout SECONDS` | `query.subscribe` | `{matched: true, row, fence}` exit 0, or `{matched: false, …}` exit 3 |
| `follow SOURCE [--filter JSON] [--after CURSOR \| start] --for SECONDS` | `events.subscribe {source, after, incarnation}` | each row as a line, then `end` with the cursor; exit 3 |
| `diff --since RECEIPT \| REVISION` | `graph.query`, then a ring replay of receipts | the receipts after that point in this session and the ids they changed |
| `status` | `kernel.status`, or the record when not live | see §5 |
| `reload` | `kernel.reload` | `{changed, directories: [{directory, hot, warm}]}`: what changed in each loaded module and was applied, `changed: false` when nothing was (design §3.6); a kernel that declares none refuses `reload_unsupported` |
| `stop [--timeout S]`, `restart [--timeout S]` | `kernel.stop` | see §5 |
| `log [--lines N] [--for SECONDS]` | nothing: it reads `logs/<kernel>/kernel.log`, or `logs/<kernel>/<instance>.log` | the last lines, then new ones until the bound |
| `perf` | `perf.snapshot` | the snapshot |
| `conform` | `conformance/wire_suite.py --protocol 3` | the suite's socket classes against the mount, for `cardo-proof` and `cardo-ui` |

- `--where path=value` is equality on a dotted payload path (or `domain.<attr>`), as `graph.query` takes it; the value is JSON when it parses and a string otherwise. `--where '{"a": 1}'` gives the object whole.
- `wait`'s `EXPR` is `field=value[,value]` (a payload path, `domain.<attr>`, or the row's `id`, `type` or `revision`; a value matches as JSON or as the string), `any` (a matching row exists) or `gone` (none does). It reads the matching rows first, so a condition already true answers at once, then applies each diff. A lagged, reset or dropped stream subscribes again and reads the state again; between attempts it reads the registry again, so it follows a kernel that restarted. It sees the state at each read and every change while it waits, and says nothing about a condition that came and went between two calls.
- `follow`'s cursor is the ledger's own `{incarnation, seq}` (wire v3 §13), or the kernel source's `{host_incarnation, cursor}`, so a ledger cursor survives a kernel restart: a follow resumed from it skips and repeats nothing. `--after start` reads from the source's floor; no `--after` follows new rows only. A cursor from another mount, owner or source refuses `cursor_mismatch`; one the source can no longer resume from ends with the stream's `lag` line and refuses `lag`.
- `diff` reads the owner's event ring, so it reaches back only as far as the ring holds receipts of the graph's current session; further back refuses `history_unavailable`.
- `conform` runs the classes that grade the socket they are given; the classes that serve hosts of their own run under `just conformance`. The suite is installed at `~/.cargo/lib/cardo/conformance/` by `just install-cli`, else read from the checkout the binary was built in. A kernel with no profile here refuses `conform_unsupported`: each product's profile lives in its own repo (design §10).

## 5. Status, stop and restart

- `status` on a live mount prints `kernel.status` with `live: true`. Its `changes` holds the last change at each level of the reload contract (`hot`, `warm`, `cold`: when, the outcome, the violations), and for a refused one each violation is also a `code: path: message -- fix: …` line on stderr. On a mount that is not live it reads the record, prints `{live: false, state, failure, record}` and exits 75 (design §3.6). A `failed` record's stderr line is its failure's code, message and fix; a record still `starting` whose pid is gone says the start died without reporting and names its log.
- `stop` sends `kernel.stop` and waits until the kernel releases its lock (30 s by default, exit 3 past it).
- `restart` reads the record's `start` (design §4). `by: start` stops the kernel, runs the recorded `argv` again in the recorded `cwd`, in its own process group with its output appended to `logs/<kernel>/kernel.start.raw.log` (or `<instance>.start.raw.log`) (the child's own stdout and stderr; the `.raw.` segment exempts it from the JSON-lines log format), and waits until a new record reads `serving` (60 s by default). It prints the new pid and incarnation beside the previous ones. A new record that reads `failed` refuses with that record's code, message and fix; a process that exits first refuses `start_failed` with the last lines of the start log. `by: foreground` refuses `restart_unsupported` before anything is stopped, with the recorded command in the fix line.

## 6. Protocol

The CLI speaks the protocol `cardo_runtime::wire3::PROTOCOL` names (3.0). Before it connects it reads the record's `protocol` (`crates/cardo-cli/src/registry.rs`, `Entry::check_protocol`): another major refuses `protocol_mismatch` with one line that says which side is older and the command that moves it; another minor is used as is. A record and every reply are read leniently, so members a newer minor adds are ignored.

`CARDO_CLI_PROTOCOL=MAJOR.MINOR` makes the CLI report another version. It exists so the version-skew gate (design §12, gate 1) can run a CLI at 3.1 against a real 3.0 kernel; it selects nothing and nothing else reads it.

The CLI sends `client: cardo/<version>` and, when the environment names one, `caller` (`PRAESIDIUM_CALLER`, then `ASP_HANDLE`) for the kernel's `rpc.request` lines (wire v3 §1).

## 7. Discovery help

`cardo help` prints the generated base card from `wire3::card::base` without connecting to a kernel. It retains the 1,500 estimated-token budget and groups every built-in name by operation family; `describe NAME` reads full signatures, descriptions and examples. `cardo <mount>[@<owner>] card` reads that owner's generated card. Without an owner, a multi-owner mount prints one owner row per destination. `--text` prints card text verbatim; JSON includes `card.text`, `tokens`, `budget` and `cut`.

`cardo help TOPIC` prints one of cardo's own topics, generated from the declarations that enforce them (`crates/cardo-cli/src/author.rs`): `modules`, `types`, `operations`, `rules`, `checks` and `errors`. `modules` is what a module author needs from an empty directory to a call: loading, reloading and unloading, the files, every field of `module.json`, of an interface definition and of a command binding (from `cardo_app::authoring`, the tables the loader checks against), the status lists, row fields and states, the `module.*` log lines, and two worked examples, a Python operation and a command-bound one. `crates/cardo-cli/tests/help_modules.rs` runs both examples as printed against a scratch kernel. Any other topic is a usage error (exit 2) that names the topics and how to read a kernel's own guides.

`cardo --version` prints `cardo <lattice tag> · protocol <major>.<minor> · <commit>`. The tag is `git describe --tags --match 'lattice-v*'` at build time, so a build past a tag reads `lattice-v1.14-3-g<hash>`, and one outside a checkout reads `unknown`; `just install-cli` writes it to `crates/cardo-cli/lattice-describe` for a build host that has the commit but not the tags. `cardo check` prints the same value as its JSON member `cardo`, and on a refusal as its first stderr line.

`cardo help search WORDS` searches the base card and every live mount's discovery and full guide bodies using bundled SQLite FTS5 (`crates/cardo-cli/src/help.rs`). All words must match, case insensitive, treated as literal FTS terms; quoted FTS operators are never executed. The result has up to 100 ranked `matches` with `from`, `address`, `kind`, `name` and `snippet`. `from` says where a match is from: `topic` (cardo's own topics and base card, `address` `cardo`), `guide of <kernel>`, or a declaration such as `operation of <kernel>`. cardo's topics rank first, then guides, then live declarations, each by relevance. An entry is listed once: a kernel's default owner, indexed under `<kernel>` and `<kernel>@<owner>`, appears under the shorter address. An empty match list is successful. `errors` reports live mounts or owners that could not be indexed, so partial results are explicit.

The disposable index is `<root>/run/cardo/help.sqlite3`. Each search checks every live owner's incarnation and discovery generation; it replaces only changed owners, including after a kernel restart, and removes stopped, retired or unreachable owners' entries. Refreshes are transactional and concurrent searches serialize with a 30-second SQLite busy bound. Guides are enumerated by `{card: true}` and fetched with `{guide: NAME}`; a kernel missing guide enumeration is reported in `errors` rather than silently indexed without guides. No rebuild command or embedding model is involved.

## 7. The kernel command surface

`crates/cardo-cli/src/generated.rs` projects live discovery into commands: dots separate words and underscores become hyphens. An initial word naming the kernel is removed unless that would expose a reserved base verb. Thus `notes.archive` becomes `cardo notes archive`, while `notes.status` stays `cardo notes notes status`. Adding declarations never renames an existing command. A collision between declarations refuses as ambiguous; the raw `op NAME JSON` remains available.

Input object's top-level fields become flags with underscores changed to hyphens. Booleans are switches, arrays repeat their flag once per item, numbers parse as numbers, strings remain strings, and objects/maps take JSON. Omitted values stay absent; the kernel checks required fields and constraints. `--help` at the mount starts with the card/describe path and prints the kernel's types and operations before a compact list of base commands; command group and operation help print descriptions, typed flags and declared examples as shell commands. Graph-fenced examples include `--fence TOKEN`. CLI control flag collisions use the raw form. `--fence` uses the same dispatch as raw `op`; operations declaring `fences: none` receive no target fence. Graph operations default to the owner's only graph when the address and fence name none.

A `file_in` flag takes an existing local path, resolved to an absolute path before sending `{path}`. A `file_out` result can be copied to `--out PATH`, which works with generated commands and raw `op`. It requires exactly one returned file (including nested objects, arrays and maps), leaves the source in place and prints the destination path in its result. No bytes form is offered.

`cardo <mount> help` lists the owner's guides; `help TOPIC` reads one guide's complete text.

An install writes `<root>/state/cardo/apps/<app>.json`, for example:

```json
{"app":"cardo-proof","binary":"/absolute/path/to/cardo-proof","start":{"args":["serve","--protocol","3"]},"description":"Reference kernel"}
```

`cardo apps` prints installed records beside each kernel's live mounts, including live kernels without an install record. `cardo [--root DIR] <kernel>[:instance] start [ARGS]` runs the binary with recorded arguments followed by ARGS and the standard `--root`, `--started-by start` and instance arguments. Global CLI flags precede `start`; the words after it are passed to `App`'s argument parser unchanged. A record's optional `start.instance_from: "first_arg_stem"` derives an instance from the first argument's filename stem with `cardo_app::args::instance_from_path`: lowercase ASCII, each run of characters outside `[a-z0-9-_.]` one `-`, leading characters that are not a letter or digit dropped and trailing `-` trimmed, so `My Board.arris` serves `<kernel>:my-board`. A stem that leaves nothing refuses as a usage error telling the caller to pass `--instance NAME`. A product launcher that derives its own mount from a file, such as `arris serve FILE`, calls the same function so both name the same instance. An explicit instance in the address or `--instance` overrides it. Other forms refuse before launch. Names use `App`'s standard instance validation. A start whose mount is already live refuses `already_running`; its fix says to use the live mount, stop it, or start another instance with `--instance <name>`. Two starts of the same mount at the same moment on two different explicit sockets are explicitly unsupported.

Start refuses an already live mount and waits up to 60 seconds for a fresh serving record. It shares restart's detached process launcher, failure/fix reporting and start log. The kernel records the full argv, cwd and `start.by: start`, so `restart` needs no private launcher. Acceptance lives outside the verify gate in T-13548's artifact directory; `cardo-proof cli-fixture` is its real `App` kernel with typed echo and reserved-name operations.

## 8. Modules

- `cardo serve DIR [--root DIR] [--instance NAME] [--socket PATH]` runs the generic kernel in the foreground: `App::new(name).dir(DIR).run()`, where `name` is the `name` in `DIR/module.json` (or a legacy `DIR/app.json`) and the mount (`crates/cardo-cli/src/dirs.rs`). It takes the standard arguments itself. Its record says `by: foreground`, so `restart` refuses it.
- `cardo <mount> load DIR` sends `kernel.load {path}` with `DIR` made absolute and prints `{loaded, path, graphs, operations, types}`. A refused load prints the refusal and one line per violation, each with its fix (`docs/cardo-app-guide.md` §11).
- `cardo <mount> unload NAME` sends `kernel.unload {name}` and prints `{unloaded, closed}` once the module's call in flight has answered.
- `cardo install-python LIB PYTHON` is the install step `just install-cli` runs: cardo's Python package and the pin, `LIB/runtime.json`, that `cardo serve` starts handler processes and programs from (programs v1 §3).


`cardo <mount> calls` lists independent long calls (`call.list`); `cardo <mount> cancel CALL` cancels one and waits for its process or cooperative Rust thread to end (`call.cancel`). Wire v3 §28.1 owns their shapes and refusal codes.

## Code mode

`cardo run [SCRIPT | -] [--timeout SECONDS] [--max-output BYTES]` runs the pinned
Python interpreter as the operator. Defaults are 120 seconds and 64 KiB of
stdout. Exit 1 is an uncaught refusal, 3 a timeout, 4 another exception.
Scripts, full output, and wire transcripts are retained for the last 50 runs
under `<root>/run/cardo/runs/`. See [the code-mode guide](cardo-code-mode.md).

## 11. Joints between kernels

`cardo map` reads the registry and every live owner's discovery each time. It
prints `{mounts: [{mount, owner, feeds, addresses}]}`: source declarations and
state for feeds, field and optional target type for addresses. Address
values' destinations appear only in `cardo <m> check-addresses [TYPE]`, whose
`counts` group by type, field and destination mount; `failures` name the graph,
node, field, address and `dangling`, `unreachable` or a routing refusal.
Without `/graph`, it scans every graph of the addressed owner.
`cardo <m> resolve ID FIELD` returns `{address, node}` from the destination,
sending the stored owner on the request. Neither command changes a graph.

Discovery compatibility: an actual configured default, including a single-owner `App` kernel, retains default-owner discovery and card identity. With no configured default, ownerless discovery uses the kernel's shared catalog, including zero or multiple active owners; it never chooses a first or sole frame. Named discovery is unchanged. `Call.registry` always captures the kernel's registry.
