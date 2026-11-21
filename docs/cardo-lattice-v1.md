# cardo lattice v1: kernels extend cardo, one CLI, discovery as the help

Status: canonical design, complete. Every gate of §12 passed and every product in §11 is on protocol 3; protocol 2 was retired at `151f93f` (2026-11-19). The current protocol is 3.10 (§10); products pin `lattice-v1.1` or `lattice-v1.2`. Sections 0–15 describe the contract and its current boundaries; Appendix A preserves revision history and Appendix B records the protocol-3.0 gates. The wire contract is `cardo-wire-v3.md`; the Rust and module authoring paths are in `cardo-app-guide.md`.

Rulings by Lance are marked **RULED** with the date. Everything else is this spec's proposal.

## 0. What this is for

**RULED (2026-11-15, `docs/decisions.md`):** cardo is what every other Praesidium project is built on. A change to cardo is judged against three goals:

1. **Agent-native.** An agent learns and operates any cardo kernel from the kernel's own runtime discovery, without reading product source.
2. **Easily mounted.** Standing up a new kernel does not require a Rust crate.
3. **Shared base.** A second mount adds only that kernel's own types and operations to what an operator must hold.

**RULED (Lance, 2026-11-17, after the 3.0 to 3.4 audit, T-13682):** a spec that adds an opening, an API or a wire member states, before review, two things:

- **What a module author gets.** It names the Python handler, module declaration or CLI path that reaches the same capability. If none is in the change, it says why and names the follow-up. A capability only Rust can reach is the exception, and the spec argues for it.
- **Who else uses it.** It names a second product or use case. If none exists, the spec marks the change product-sized, and the smallest shape that serves the one product wins over a general mechanism built for it alone.

A change that can't state both doesn't go to review. The 3.1 to 3.4 minors were each sized to one product's need, and the module path fell behind the Rust path. This rule exists so the next product's conversion can't repeat that.

Programs grow on cardo organically. A kernel is not designed whole and then mounted: it starts as one type or one handler in a module, is operable at once, and gains operations, rules, programs and, if it needs them, Rust, without being remounted or relearned (§3.2, §3.5, §9). Every section below is judged by whether it keeps that growth cheap.

Two things follow that the earlier revisions did not carry. Growth needs a unit smaller than a kernel, and that unit is the module: a new idea starts as a module loaded into a kernel that already runs, grows there, and can later be served on its own, unchanged (§3.8). And kernels are joined, not only alike: a reference from one kernel to another and a feed from one kernel to another are declared, so cardo can show and follow them (§7.1).

Baseline before this campaign, measured on 2026-11-15 (historical):

- Ten products link cardo on eight different git revs, against the one-collective-rev ruling.
- Mounting costs a Rust crate and between about 110 lines (agent-spaces' `raspd`) and about 18,000 lines (Arris) of glue.
- Four of the ten products write their own `DispatchAdapter` instead of composing `CoreAdapter`.
- Each product ships its own CLI. cardo ships none.
- An operator using Arris never calls a cardo operation. Arris sends its own operations, keeps a hand-written operation table for its help, carries its refusals as JSON inside cardo's message string, and shifts revisions by one. cardo's conformance suite holds an alias table so that Arris passes.

This spec changes core semantics in one place, named in §15: a registry reload may carry rewrites of stored nodes, applied in the same step (§3.9). Fences, stage and commit, the write lane, history, receipts and persistence otherwise stay as `cardo-core-semantics-v1.md` states them, under the new names of §1.

### 0.1 The six product claims

Each is a gate in §12. Nothing else in this spec is gated. They are in the order the campaign can prove them (§14).

1. A `cardo` CLI and a kernel one minor protocol version apart work together; a major version apart refuse with one line that says which side to move.
2. **Growth.** Something starts as one handler in a module loaded into a running kernel, gains a type, changes that type, gains a program, and moves to another kernel, with its graphs intact and its operations' names unchanged throughout.
3. An agent makes a change of several operations to a kernel in one script and one step: one commit, and only what the script prints comes back.
4. **Joining.** One kernel follows another through declarations alone: a feed from the other's ledger and a reference to the other's nodes, both visible from the CLI and neither needing product code.
5. An operator drives Arris end to end (create, edit, undo, deliver) through the `cardo` CLI alone.
6. An agent that has never seen cardo stands up a new kernel from a module, with no Rust and no build, and then operates a second, unfamiliar kernel with only that kernel's card added to its context.

## 1. Vocabulary

**RULED (2026-11-15):** "document" is renamed **graph**. The name cardo stays.

**RULED (Lance, 2026-11-20):** cardo is a kernel and kernel modules. "Directory" was never meant to be a term: it is where a module's files live. Terms below follow that ruling and the vocabulary approved with it (`docs/decisions.md`), and the prose of this spec uses them. Identifiers keep their names until protocol 4 (`app.json`, `.dir()`, `.own_dir()`, `kernel.status` `dirs` and `dirs_failed`, `cardo serve DIR`, refusal codes such as `app_json_invalid`). The new names stand beside them: the manifest `module.json`, which `cardo new` writes; `.module()` and `.own_module()`; and `modules` and `modules_failed` in `kernel.status` (wire 3.10).

| Term | Meaning | Replaces |
|---|---|---|
| **extend** | What a product's kernel does to cardo: cardo runs the lifecycle and the kernel fills openings. | "embed" |
| **cardo** | A kernel and kernel modules (RULED 2026-11-20). "Lattice" survives only as this spec's name and its tags. | "lattice" as a description of cardo |
| **kernel** | What a product builds on cardo and an operator mounts: one named composition of declarations and handlers from modules, Rust or both (the arris kernel, the signal kernel). It runs as one or more instances. The Rust type is still `cardo_app::App`. | "app", "product", "domain" as a noun for the whole |
| **module** | The unit that loads, reloads and unloads live, defined by its lifecycle and not by a role: types, interfaces, handlers, checks, rules, guides and programs under one name of its own (§3.1, §3.8). A module is loaded into a kernel that already runs, or served alone as a kernel of the same name. Its operations and types keep their names either way. Its files live in a directory, which is an implementation detail and not a term of this vocabulary (RULED 2026-11-20). Manifest: `module.json`; `app.json`, its earlier name, is still read. | "directory" |
| **own module** | A module a product's kernel ships with, listed by its Rust `App` with `.own_module(path)` (earlier `.own_dir(path)`). It may use the kernel's namespace and persists provider identity `<kernel>.<module>`. It is not portable; claim 2 does not apply. Check its declarations offline with `cardo check DIR --app NAME` (§3.13). | "own directory" |
| **instance** | One running copy of a kernel: one process, with its own socket, lock and saved state. A kernel that runs once has one unnamed instance; one that runs several names each (`arris:roadmap`, `foundry:cardo`). | "kernel" for the process |
| **graph** | A set of typed nodes joined by declared references, under one fence. | "document", `doms` |
| **node**, **type**, **hierarchy**, **fence**, **receipt**, **revision**, **generation** | Unchanged. | — |
| **interface** | A file of operation definitions in a module: names, schemas, descriptions, examples, errors. Data, no code. The first part of an operation's name (`sp` in `sp.queue_episode`) is its interface. | — |
| **operation** | One callable thing an interface defines. The only word for it. "Verb" names only a position in a command line. | "verb" |
| **provider** | A named implementer of operations. A module carries at most one, named after the module (`<kernel>.<module>` for an own module). One operation may have several providers. | "domain" (as contributor), "extension" |
| **built-in** | A provider compiled into the kernel binary: cardo's base operations, the lifecycle operations, a product's Rust. Changing its code needs a restart. | "a kernel's own Rust" as a provider |
| **stdio protocol** | The JSON-lines exchange between a kernel and a provider's process. "Protocol" means this or the wire protocol (3.x), nothing else. | "line protocol" |
| **rules** | A kernel's whole-graph validation, in Rust (`Rules`) or a module's Python (§3.4). | `Domain` |
| **handler** | The function behind one operation in a provider. | "operation binding" |
| **program** | A module's long-running process that its kernel supervises. It may serve handlers, validate, ingest, or run its own loop. A program that implements operations is that module's provider, running as a process. | "worker", "extension", "source" as separate ideas |
| **feed** | A declared link from a source to a graph through an ingest operation. The source may be another kernel (§7.1). | "ingest binding" |
| **address** | `{mount, owner?, graph, id}` held in a field another graph declares with the `address` schema kind (§7.1). | "binding" in the ecosystem contract |
| **owner** | One thread inside a kernel that owns a set of graphs. A kernel has one or several (wire v2 §15). Graph names are unique within an owner, not within a kernel. | unchanged |
| **mount** | The name an operator addresses: `<kernel>` for a kernel's only instance, `<kernel>:<instance>` otherwise. It is bound to a live kernel socket, in the operator's CLI or in a viewer. | unchanged |
| **viewer** | A process that mounts kernels and draws them for a person. Loggia is one. | "host" |
| **opening**, **service** | An opening is a named place a kernel or module puts its own code or declarations (§9.2). A service is the opening for a product's own threads. | "embedding" |
| **card** | The compact description of one kernel that an operator loads (§6.3). | — |
| **owner frame** | A capability active during one owner turn, tied to that owner's scope and thread; live job reads reject another thread, an expired frame or recursion. | — |
| **read barrier** | The owner step that observes a job's external resource witness before answering a currentness-sensitive read or publishing success. Unverifiable work becomes obsolete before the answer. | — |
| **job authority** | The owner-controlled job table and its reducer: the sole path admitting job state, retained results and public events. Executor completion alone is not public success. | — |
| **neutral binding** | An App/Derived job binding with empty provider identity and provider epoch zero. `Jobs::current` supports this scope; manual non-neutral bindings retain by-ID reads (§9.5). | — |
| **binding**, **question** | A job's whole graph fence (including session), registry generation and opaque context, plus provider identity/epoch where present. Equality of the full binding decides whether work joins. | — |
| **resource witness** | An opaque immutable value captured by preparation and later checked by observation; cardo does not interpret the product's resources. | — |
| **reducer**, **outbox** | The owner's job-state transition path and its pending public events. Reads and completions flush those events before settling. | — |
| **captured job** | An immutable full binding and shared result captured while current; retaining it does not confer authority to read live job state later. | — |
| **activation bundle** | One pinned App registry generation and its module processes, preflighted by every active owner before publication. | — |

"Host" is retired as a noun because it meant both the `cardo-host` crate and Loggia. The crate becomes `cardo-app` (§9).

On the wire, every `document.*` operation becomes `graph.*`, `document_id` becomes `graph`, the fence kind `whole_document` becomes `whole_graph`, and `fences_on: "document"` becomes `"graph"`. This is the protocol's major version 3 (§10). There are no aliases: a kernel speaks 3 or it speaks 2.

## 2. Process model

- **One instance is one kernel process**, with one socket and one single-instance lock. Instances crash, restart, reload and change cardo version independently. A declared module (§3) served alone is one instance unless it is started with `--instance`.
- **One kernel serves many graphs.** A module served alone defines a kernel, not one graph.
- **Python runs in children.** Each program is a child the kernel spawns, supervises and kills on a missed deadline (`cardo-programs-v1.md`). A program can never corrupt kernel state: it proposes, and the kernel commits.
- **The `cardo` CLI is a short-lived client.** It reads the kernel registry (§4), connects to one socket and exits. No process sits between an operator and a kernel.
- **A kernel with Rust runs in its own binary and process.** A product with in-process state (Arris's window, HRC's daemon, a game engine) builds a binary whose `main` is `cardo_app::App…run()` (§9). cardo runs its lifecycle; its own code runs in the openings, in the same process. An operator cannot tell it from a kernel with no Rust.

**RULED (2026-10-29), kept:** cardo is not a platform process. Nothing in this spec routes, brokers or proxies requests.

**Amended (Lance agreed 2026-11-15):** `docs/decisions.md` §6 rejected a cardo application host that loads product domains as plugins. That entry now applies only to products with in-process state. A kernel with none is served by the generic kernel of §3.

### 2.1 Staying up

`cardo serve DIR` and a kernel's own binary run in the foreground. Keeping one running is the job of whatever started it: launchd, a viewer, or a product's own supervisor. cardo ships no supervisor of kernels (§13.1).

## 3. The declared module

### 3.1 The module

```
my-module/
  module.json           name, version, graphs, feeds, limits
  types/*.json          node types, families, hierarchies
  operations/*.py       handlers, one or more per file
  checks/*.py           optional named value predicates (3.1, §3.15)
  rules.py              optional whole-graph rules
  programs/*.py         optional long-running programs
  ledgers/*.json        optional append-only ledgers (§3.11)
  guides/*.md           optional prose, served through discovery (§6.3)
  requirements.txt      optional third-party Python packages (§3.7)
```

`module.json` is a closed object (`app.json`, its earlier name, is still read when no `module.json` exists):

```json
{
  "name": "notes",
  "version": "0.1.0",
  "protocol": 3,
  "graphs": [{"graph": "notes", "durability": "per_commit", "history": {"bounded": 200}}],
  "feeds": [],
  "python": {"minimum": "3.11"}
}
```

A module's directory is source only. Everything a running instance writes (saved graphs, environments, logs) is under the root, in `state/<kernel>/` and its siblings (§9.1), so a module can be checked in, copied and served by several instances.

`name` is the module's name. Every operation and type the module declares is named `<name>.<thing>`; a declaration under another prefix refuses the load, except in a kernel's own module, which may also use the kernel's name (§3.13). Served alone, `name` is also the kernel's name and the mount name of its only instance; loaded into another kernel, it is that kernel's provider `<name>` (§3.8). It may not be one of the CLI's top-level commands or base verbs (§5.2), since it is the first word of a mount when served alone and of a generated subcommand when loaded (§5.5); such a name refuses the start or the load `name_reserved`. Graph names are not prefixed, and two modules in one kernel may not list the same one (§3.8), so `cardo new` names a module's first graph after the module and not `main`. `cardo new DIR` creates a new module directory with `module.json`, one generic item type, a `finish` handler with an example, and a `<name>-start` guide. Existing directories and invalid or reserved names refuse before any source is overwritten. `cardo new --help` explains checking, serving and operating the result. A graph listed here is opened at start and restored from the instance's state directory when its file exists. A kernel may also open graphs at run time with `graph.open`.

### 3.2 What `cardo serve DIR` composes

The generic kernel is an `App` (§9) with no Rust opening filled: core edits only, and one handler process for each module's Python (§3.7). It:

1. reads and checks the module, refusing with one line per violation, in the refusal shape of §6.2;
2. enables one provider, named after the module, from `types/` and from the operations the Python declares (§3.3);
3. opens the listed graphs;
4. writes its registry record and prints the ready line.

Every type a declared module declares admits the generic `node.*` operations unless it sets `edits: "handlers_only"`. So a module with types and no Python is already operable: create, patch, link, remove, query, watch, undo.

### 3.3 Handlers

As built (T-13541): the decorator and the handler process are `cardo.handlers` (programs v1 §4.5), and the kernel side is `CoreAdapter::worker_source` with `core_adapter/sourced.rs`: a handler's call holds no write lane, and only its commit does, under the node-scoped fence of its recorded reads. A write that proposes no edits commits nothing. A call past the worker-call bound kills the handler process, answers `call_timeout`, and the next call starts a fresh one.

A handler is a Python function with a decorator. The decorator's arguments and the function's signature are the declaration:

```python
from cardo import operation, Graph

@operation("notes.archive", effect="write",
           example={"older_than_days": 30})
def archive(graph: Graph, older_than_days: int = 30) -> dict:
    """Archive every note older than the given number of days.

    :param older_than_days: Notes last changed more than this many days ago are archived.
    """
    old = graph.query("note", where={"age_days": {"gt": older_than_days}})
    return graph.propose([{"patch": {"id": n.id, "payload": {"archived": True}}} for n in old],
                         value={"archived": len(old)})
```

- The input schema comes from the parameters and their annotations, the description from the docstring, and each parameter's description from a `:param name:` line. A parameter with no annotation, or with no `:param` line, refuses the load (§6.1 requires a description for every argument).
- A write handler receives a read-only snapshot and returns proposed edits, exactly as a built-in provider's operation does (semantics §6.2). Its reads are recorded and become the node-scoped fence of its proposal. This builds the automatic read recording that semantics §12 lists as not built, for handlers only.
- A read handler (`effect="read"`) returns a value and proposes nothing.
- A write declaration can also return a value without proposing edits, or an
  explicit empty proposal. A batch of such calls still runs its ordinary
  validation and checks before answering without a commit (§5.7).
- An unfenced handler (`graph=None` in the decorator) is addressed to the kernel, not to a graph, and may act outside cardo: call another system, or write the kernel's store when it has one (§9.3).
- **A handler may read who is calling.** Any handler, short or long, in a module's handler process or in a program, may take a parameter named `ctx`. `ctx.caller` is the request's caller as the kernel admitted it: the envelope's `caller` member on a stock kernel, or what the kernel put there (§9.2, Caller) on one that admits callers itself. It is `None` when the request named none. `ctx` is never part of the published input schema, so no client can pass it as an argument. cardo carries the caller and enforces nothing with it (§13.1).
- A handler never holds kernel state between calls. State lives in a graph, in a ledger (§3.11) or in the kernel's own store.
- A handler is short by default: it runs in its module's one handler process, one call at a time, under the program deadline. Each loaded module has a handler process of its own, started from that module's environment (§3.7), so one module's slow or broken handler does not hold up another's. Work that takes longer is a long operation (§3.10).
- **A short handler never calls its own kernel.** It is occupying a handler process, and a call back into the kernel can come round to that process and only time out. The rule is the same whichever module the called operation is in, so that it does not change when a module moves. A short handler is given no client for its own mount, and a call it makes there some other way is refused `reentrant_call` at once, with the fix line to declare the operation long. A long operation and a program each run in a process of their own, and call the kernel as any client does.

As built (T-13653): a module's proposal contains either core edits (`set`, `patch`, `link`, `unlink`, `remove`, `upsert`, `remove_by_key`) or the host kernel’s own edits, never both. Core proposals retain `stage_core`; host proposals pass their entire ordered list once to the decoder supplied to `App::rules`, then use ordinary staging under the same recorded-read fence, origin and checks. Any loaded module may propose host edits; the decoder and rules judge them. Mixed proposals refuse `edit_rejected`; a kernel without an `App::rules` decoder retains its unknown-kind refusal. Queued batches and dry runs use the same distinction and keep the existing prefix-cache rules. Protocol remains 3.1.

Signature nullability is independent of requiredness: `X | None` and `Optional[X]` publish X’s schema and list the field in input `nullable`; only a parameter default makes it optional. Explicit null reaches Python as `None`; omission uses the Python default, including a non-JSON sentinel (which is not published as a schema default). Existing nullable annotations now accept explicit null where they previously refused `input_schema`. Generated commands accept repeatable `--null NAME` for nullable fields and mark them in help; JSON `op`, discovery, check, client preflight and batches use the same declaration.

The decorator also accepts keyword-only `inputs=None` and `output=None`.
`inputs` maps ordinary signature parameter names to complete cardo Schema
dictionaries; `output` describes the returned value (`Proposal.value` for a
write). For example, `inputs={"scores": {"kind": "array", "items": {"kind":
"number", "description": "One score."}}}, output={"kind": "integer",
"minimum": 0}` preserves nested descriptions and constraints. Both module
handlers and program declarations use this opening. Omitted input fields keep
the inferred schema; omitted output remains `{"kind":"json"}`, independent of
the return annotation.

Every parameter still needs a supported annotation and `:param` prose. The
signature alone sets requiredness and top-level nullability, and its `:param`
prose replaces the override's top-level description. Explicit schemas are deep
copied, leaving nested fields, required/nullable sets, items, values and
constraints intact. Overrides may narrow annotations: inferred json permits
any kind; other kinds must match, array items and map values compare recursively,
and enum values must be a subset of the annotation's Literal values. This is
bounded shape compatibility; full schema syntax and value validation remain
with kernel admission and execution. A non-mapping `inputs`, unknown or reserved
parameter name, non-dictionary schema or contradictory shape refuses activation
with a declaration violation and a fix. Overrides cannot supply a missing
annotation or parameter description.

### 3.3.1 Nullable map values (protocol 3.4)

A map schema may declare `nullable_values: true` (default false, omitted when false). An entry whose value is `null` is then admitted and retained verbatim, distinct from an absent key; every non-null entry still satisfies the map's `values` schema with all its constraints. Absent or false keeps the existing refusal of a null entry. The map itself stays non-null, `json` stays non-null, object `nullable` is unchanged, and references in map values stay banned (`map_reference`). There is no array-item, root or union nullability.

Python inference keeps the value bit: `dict[str, Optional[X]]` and `dict[str, X | None]` publish `{"kind": "map", "values": X, "nullable_values": true}`; `dict[str, X]` publishes no flag. An explicit `inputs` schema must agree with a known annotation's value nullability (absence means false), so an explicit `true` on `dict[str, X]` or a missing flag on `dict[str, Optional[X]]` refuses `incompatible_input_schema`; opaque `dict`, `Any` and `dict[str, Any]` values keep their explicit-schema opening. Discovery serializes the admitted schema, and the Python JSON Schema projection gives a nullable map `additionalProperties: {anyOf: [<values>, {type: null}]}` under `type: object`, so client preflight, tools and help agree with core.

### 3.4 Rules

`rules.py` may define `def validate(graph: Graph, changes: Changes) -> list[Violation]`. It runs in the module's handler process for every stage that changes the graph, in the write lane, with the timeout a provider's checks have. A violation refuses the batch with the violation's `path`, `rule`, `message` and `fix`. A module with no `rules.py` has schema and structural checks only.

Rules belong to graphs. A module's `rules.py` runs for the graphs that module lists, in that module's handler process, and for no others. A kernel's Rust rules run for the graphs the kernel opens itself. So a node of a module's type written into another module's graph, or into the kernel's, is checked by that graph's rules and by its own type's schema, and by its type's check when the type declares one (§3.15).

As built (T-13545): `Graph::set_validator` in `crates/cardo-core/src/graph.rs` selects graph-owned validation before load and stage checks. `Dirs::rules` in `crates/cardo-app/src/dir/rules.rs` calls `cardo.rules` in the module's handler process under the provider-call bound, including time queued behind a handler. `Changes` carries `created`, `changed` and `deleted` sets of node ids; `Graph` is the full read-only candidate. Return `[]` to accept, or `Violation(path, rule, message, fix)` objects (equivalent dictionaries also work). All four fields are strings, and rule, message and fix are nonempty. A violation keeps its rule as the refusal code. An exception refuses `rules_failed`, a deadline `rules_timeout`, and a malformed return `rules_contract`, each naming `rules.py` with a fix line. None commits any candidate state. An ordinary exception leaves the process serving; a timed-out running call kills it and the next call starts it again. Undo and redo keep restoring snapshots without running rules. Graphs without Python rules keep their existing validation behaviour.

This is slower than Rust rules: one process round trip per commit. That is the accepted cost of having no build. A kernel that needs faster rules fills the Rust rules opening (§9).

### 3.5 Hot modification

The watcher compares bytes with the last loaded declarations (`dir/reload.rs`, `dir/watch.rs`). A no-change reload is a no-op; a refused change emits `registry.reloaded` with `outcome: refused` and the serving generation.

This is the hot level of the reload contract (§3.6). The kernel watches the manifest (`module.json` or `app.json`, its `implements` among it), `types/`, `interfaces/`, `operations/`, `checks/`, `migrations/`, `ledgers/`, `rules.py`, `guides/` and, recursively, `data/` (§3.5.1) of each loaded module. On a change it loads that module's new declarations in a fresh handler process and issues one `registry.reload`. A graph, feed or ledger added to the module is opened, started or declared by that reload; one removed is closed, stopped or no longer declared, and what it saved is kept. A change under `programs/` is the warm level, and restarts only that program. `requirements.txt` is not watched; it is compared at each reload of its module, and a difference refuses that reload (§3.7).

For a hot change:

- A load that fails, or a reload the registry refuses, leaves the running generation serving. The refusal is written to the kernel's log and returned by `cardo <mount> status`, with a fix line per violation.
- A load that succeeds raises the generation. Stages in flight at the old generation refuse `registry_generation_moved`, as today.
- A type whose schema changed is checked against the nodes that exist (§3.9). A change no stored node fails is hot. A change some nodes fail needs a raised `schema_version` and a migration, and without them the reload is refused.
- `cardo <mount> reload` forces the same path.

### 3.5.1 Interfaces and command bindings (protocol 3.8)

As built (T-14132; `dir/interfaces.rs`, `dir/commands.rs`, `cardo_execution::command`). A module defines operations as data and may implement them by running an executable, with no Rust and no Python, and changes them on a running kernel:

```
workflows/transcription/
  module.json               "implements" binds an operation to a command
  interfaces/sp.json        defines sp.queue_episode
  data/pipeline.json        watched; a change raises the generation
```

**Interface files.** `interfaces/<interface>.json` is `{"operations": {"<rest>": {...}}}`. The file's stem is the interface and each key is the rest of the operation's name, so `interfaces/sp.json` key `queue_episode` defines `sp.queue_episode`. A definition takes the fields of a provider's operation declaration (`OperationDeclaration`) with the same meanings and defaults, minus `name`, plus optional `errors: [{code, description}]`, the refusal codes the operation may return, which discovery lists on the operation. `fences` defaults to `graph`, as everywhere. The file is closed at every level: an unknown key refuses the load `unknown_field`. A definition is its module provider's own declaration; the module stays one provider (`<kernel>.<module>` for an own module, `<module>` otherwise).

Every operation an interface file defines is implemented in the same module, by a command binding or by a Python handler, or the load refuses `operation_unimplemented`. One implemented by both refuses `duplicate_operation`, as does one defined twice across a kernel's modules.

**Naming.** A portable module defines only the interface of its own name. A kernel's own module (§3.13) may define any interface that is not reserved, and several own modules may share one interface. The same rule names an own module's Python handlers, types and checks. Reserved, refused `name_reserved`: `cardo`, the first name part of every operation the base provider or the kernel host serves (`kernel`, `call`, `graph`, `node`, `registry` and the rest, computed from their declarations), and every name in `cardo_app::RESERVED_NAMES`. A generated mount command whose leading word is reserved also refuses with `name_reserved` at load and in `cardo check`. A product's own Rust built-ins do not reserve their interface: `sp.project` stays in signal-pipeline's Rust while its modules define other `sp.*` operations.

**Command bindings.** `module.json`'s optional `implements` maps an operation this module defines to its implementation. The one kind is `command`:

```json
"implements": {
  "sp.queue_episode": {"command": {
    "argv": ["{cli}", "queue", "request", "--episode-id", "{episode_id}", "--json"],
    "flags": {"download": "--download"},
    "options": {},
    "stdin": "none",
    "ok_exit": [0, 1, 4],
    "refuse_exit": [3],
    "timeout_s": 300,
    "cwd": "{module}",
    "env": {"NO_COLOR": "1"}
  }}
}
```

- `argv` is a non-empty list of strings; nothing runs a shell. `argv[0]` is an absolute path or begins with a kernel variable, and after substitution is absolute, or the load refuses `command_executable_relative`. Nothing is looked up on `PATH`.
- `{field}` names an input field. It is a whole element and names a required, non-nullable `string`, `integer`, `number` or `enum` field, which renders as its string or decimal form. `flags` maps a `boolean` field to a flag emitted when it is true; `options` maps a scalar field to a flag and its value, emitted when present and not null. Both may name nullable fields; null omits them. They follow `argv`, flags then options, each in field-name order. Any other field kind goes on stdin: `"stdin": "args"` writes the call's arguments as one JSON object and closes it (`none`, the default, gives no stdin).
- **Kernel variables** are `{module}`, the module's directory, and whatever the kernel supplies: `App::command_var(name, value)` in Rust, `cardo serve DIR --var NAME=VALUE` (repeatable) for the generic kernel. One may sit anywhere in an argv element, `cwd` or an `env` value, as in `"{module}/bin/tool"`. A variable is visible to every module the kernel loads. A name that is neither an input field nor a supplied variable refuses `command_var_unknown`, naming how to supply it. `{{` and `}}` are literal braces.
- `command_template_invalid` refuses a malformed brace, a field inside a larger element, a name that is both a field and a variable, a field of the wrong kind or requiredness, a missing or non-positive `timeout_s`, an exit code in both `ok_exit` and `refuse_exit`, an `implements` key no interface file of the module defines, and a long definition that sets `timeout` (its binding's `timeout_s` is the timeout discovery shows). `cwd` defaults to `{module}` and must be absolute.
- A command implements only an operation with `fences: none`; binding one that takes a graph refuses `command_graph_operation`. A command is given no snapshot and proposes no edits.

**A call.** Every command call is a tracked call, long or not: admitted against `limits.long_calls`, announced by `call.started` and `call.ended`, listed by `call.list`, and stopped by `call.cancel`, by its deadline (`timeout_s`) and by unloading the module. The child runs in a process group of its own, in `cwd`, with the kernel's environment plus `env`; a cancel, a timeout and the end of the call kill the whole group. `long` and `holds` keep their discovery meanings; a short definition's deadline is enforced and not published.

| The command | The caller gets |
|---|---|
| exits in `ok_exit` (default `[0]`) with exactly one JSON object on stdout | that object as the result, checked against the output schema |
| exits in `ok_exit` with anything else on stdout, or writes more than 16 MiB | `command_output_invalid`, `effect: unknown` |
| exits in `refuse_exit` (default `[]`) with `{"error": {code, message, details?, effect?}}`, `code` listed in the definition's `errors` | that refusal, `effect: unknown` unless the command says `"effect": "none"` |
| exits in `refuse_exit` with any other stdout or an unlisted code | `command_output_invalid`, `effect: unknown` |
| exits with any other code, or dies by a signal | `command_failed`, `details: {exit_code` or `signal, stderr_tail, effect: unknown}` (the last 2048 bytes of stderr) |
| passes `timeout_s`, or is cancelled | `call_timeout` or `call_cancelled`, `effect: unknown` |

Key release follows the effect as for every refusal (wire v3 §16). The kernel never repeats a command call.

**A Python handler for a defined operation.** `@operation("sp.foo")` with only the name takes its whole declaration from the interface file. A field the decorator does give must equal the definition's, and the handler's signature must take every input field by keyword (by name or `**kwargs`) and require no other, or the load refuses `definition_mismatch`, naming the field. A handler with no definition is declared as before; it may also declare `errors=[...]`.

**Hot.** `interfaces/*.json` and `implements` are in the hot set (§3.5): a change reloads the module through one `registry.reload`, and a change refused before the publish leaves its previous declarations serving. A command call in flight when its binding changes or goes runs to its end under the binding it started with. `data/`, when a module has it, is watched recursively, ignoring dotfiles and `__pycache__` and not following symlinks; any other change under it reloads the module and raises the generation though no declaration changed. Handlers read it through the module's directory. Since lattice-v1.6, every in-process Rust provider worker, including an `App::feed` worker, receives the new snapshot in `WorkerCall::registry` on each generation. The snapshot carries no change set. To detect a `data/` edit, read the relevant files and compare their bytes with the bytes last loaded. Each new generation wakes all ingest bindings. A module without `data/` sees no change (§3.14's "no resource watcher" holds for it).

**Offline.** `cardo check DIR [--app NAME] [--var NAME=VALUE]...` checks interface files and bindings with the loader's code. A kernel variable other than `{module}` that no `--var` supplies is listed under `unresolved_vars`, not refused, and its executable is not resolved. One that cannot be a variable's name, such as JSON written with single braces, adds a `hints` line naming the `{{` and `}}` escape.

**Explicitly unsupported.** A shell, or an input field inside a larger argv element. An object, array, map, json, reference or file argument in argv (use `"stdin": "args"`). A command implementing an operation that takes a graph. Progress, streaming output or partial results from a command. An executable found on `PATH`. A definition implemented in another module or by a built-in (several providers, T-14135). Listing definitions that nothing implements (T-14135). Retrying a command call. A provider read (§9.5) of a command-bound operation. A managed-store write failing during a hot reload's ledger activation, which runs after the registry publish as for every hot reload.

### 3.6 The reload contract, for every kernel

As built (T-13566): the hot and warm levels are cardo-app's for every module a kernel loads (`dir/reload.rs`). `kernel.reload` is the forced path, `kernel.status`'s `changes` the report, and `registry.reloaded` and `program.restarted` the events, announced through `cardo_runtime::core_adapter::Announcer`. The old handler process is retired (`dir/process.rs`), and the owner refuses `registry_generation_moved` only for a proposal that would commit (`core_adapter/sourced.rs`). A warm restart reports the new pid and state; restarting programs keep their operations declared and answer `program_unavailable`. The hot level's conformance class and break mode are `conformance/reload_suite.py` and `break_proxy.py --mode hot_replace`; a module reload's invalidation of derived jobs is `derived_suite.py`'s `reload` class.

§3.5 is one level of a contract that every kernel follows, with or without Rust. A change reaches a running kernel at one of three levels, and each looks the same to a client whatever the kernel:

| Level | What changed | What happens | What a client sees |
|---|---|---|---|
| **Hot** | Declarations (types, interface files, `implements`), Python handlers, guides and `data/` in a loaded module | Fresh program process, one `registry.reload` | Same pid and incarnation; `generation` rises; stages at the old generation refuse `registry_generation_moved` |
| **Warm** | A long-running program's file | The kernel stops that program and starts it again (programs v1 §2) | Its operations answer `program_unavailable` until it is back; everything else is untouched |
| **Cold** | Rust: rules, Rust handlers, the kernel itself | The process restarts (`cardo <mount> restart`, §5.2) | A new `incarnation`; fences answer `stale_session`; subscriptions end and are taken again (wire v2 §3.5) |

Rules that hold at every level:

- **A failed change leaves the old thing serving.** A load that fails keeps the running generation; a program that fails to start keeps its operations declared and unavailable; a kernel that fails to start is not live, and its registry record says why (below).
- **One trigger and one report.** The kernel watches what it loaded, and `cardo <mount> reload` forces the hot and warm paths. A cold change is `cardo <mount> restart`. `cardo <mount> status` answers, for the last change at each level: when, the outcome, and a fix line per violation. Each change also emits one event (`registry.reloaded`, `program.restarted`, or the new incarnation's `kernel.started`) on the kernel's event stream, with the generation or incarnation it produced.
- **A cold failure is reported from the registry record, because there is no kernel to ask.** Only the holder of the single-instance lock ever writes the record. The builder takes the lock first; a start that does not get it writes nothing, says so on stderr and exits 75, so a duplicate start cannot disturb a serving kernel's record. With the lock held, the builder writes the record before anything else, with `state: "starting"`, and rewrites it as `"serving"` at the ready line or as `"failed"` with `failure: {at, code, message, fix, log}` when start refuses. A record whose pid is gone while still `"starting"` is a start that died without reporting; `log` names where its stderr went. `cardo <mount> status` on a mount that is not live reads the record, prints that state and failure, and exits 75. No event is emitted for a failed cold start, since no stream exists. Liveness is unchanged: a record is live only when its pid holds the lock (§4), so a `"starting"` or `"failed"` record never routes a request.
- **Saved state is touched by a reload only through a declared migration** (§3.9), in one commit per graph that is in the graph's history. No other reload writes a node. At a cold start nothing new is refused: a node at a `schema_version` the kernel does not declare is unavailable content (semantics §8.2), and `status` counts such nodes per type.
- **Every kernel gets this from `run`.** Python loaded through `.module(dir)` (earlier `.dir(dir)`) follows the contract with no product code. Python a product starts some other way (its own worker configuration) does not, and moving it under `.module(dir)` is part of that product's conversion.
- **Calls in flight finish.** A hot reload starts a fresh program process for new calls; the old one finishes the calls it is running, each within its own deadline, and then exits. A warm restart of a program waits the same way for that program's calls. A long operation (§3.10) runs in a process of its own and finishes on the code it started with, whatever is reloaded meanwhile. So a handler that writes a file the kernel watches is not cut off by the reload it causes. Finishing is not committing: a write handler in flight runs to its end, and its proposal is then refused `registry_generation_moved` like any stage from the old generation, so the caller reads again and retries. Only an unfenced or read call in flight returns its result across a reload.
- **Rust is never hot.** There is no dynamic loading of native code into a kernel (§13). A kernel that wants a part to be hot keeps that part in Python.

A viewer's own hot reload (Loggia's plugins, islands and native-hot surfaces) is the viewer's and is outside this contract.

The conformance suite grades the hot and warm levels on the reference kernel and the cold level through the existing restart class, each with a break mode: a failed load that replaces the generation, a restarted program whose operations vanish from discovery, a restart that keeps the old incarnation, and a start refused before serving whose record does not say `failed` with a fix line.

### 3.7 Python dependencies

**RULED (Lance, 2026-11-15):** installing packages is an explicit step. A kernel never builds or deletes an environment; it only reads one. **RULED (Lance, 2026-11-15, r14):** each module has one environment and one handler process of its own. This replaces the same day's ruling of one environment per kernel, which did not survive a kernel being several modules (Appendix A, r14).

cardo's own Python package is standard library only. A module that needs other packages lists them in `requirements.txt`, in pip's format. This holds for any module, loaded into a kernel with or without Rust or served alone.

- **A kernel's own modules are the exception (RULED, Lance, 2026-11-16; §3.7.1):** they run in the one environment the product's installer ships, independent of the root. Everything below is for every other module.
- **The environment belongs to the module, not to the kernel.** It is at `<root>/state/<module name>/venv/`, which for a module served alone is its kernel's own state. A kernel that loads the module reads it there, and a module that moves to another kernel (§3.8) keeps it. Two different modules on one node may not share a name if both have requirements.
- **Install.** `cardo deps install DIR` builds that environment from the pinned interpreter (programs v1 §3): `python -m venv`, then `pip install -r`. It needs no kernel to be named and none to be running. It refuses `directory_loaded` while any live kernel has that module loaded (the registry record lists them, §4), with the fix line `cardo <mount> unload NAME`, because that kernel's processes are reading the environment. It removes the old environment and builds the new one in the same place, since the scripts pip installs name their interpreter by absolute path. On success it stores a copy of `requirements.txt` inside the environment. On failure it removes what it built and exits 1 with pip's last lines; the module then has no environment and does not load until an install succeeds. Two installs for one module run one after the other, on a lock the install command holds. A `load` takes the same lock from its check of the environment until the registry record lists the module, so an install cannot rebuild an environment a load has just checked.
- **Load.** A module with a `requirements.txt` is loaded, at start or by `load`, only when the copy stored in its environment matches the file. Its handler process, its programs and its long calls then start from that environment's interpreter, with cardo's package directory first on the path. If they differ, or there is no environment, the load is refused `dependencies_not_installed` with the fix line `cardo deps install DIR`. At a kernel's start that refuses the start, reported as any failed cold start (§3.6); at a run-time `load` the kernel keeps serving without the module. A module with no `requirements.txt` runs on the pinned interpreter as today.
- **New packages need no restart of the kernel.** Handler and program files reload hot. A changed `requirements.txt` does not: that module's reload is refused `dependencies_not_installed`, and its running generation keeps serving. Picking up new packages is `cardo <mount> unload NAME`, `cardo deps install DIR`, `cardo <mount> load DIR`. The kernel's pid does not change and its other modules are untouched. For a module served alone the same three steps are stop, install, start.
- **Kernels share it.** Several kernels that load one module read the same environment, and none of them writes there. `cardo_app::environment` implements selection and installation; `Dirs::interpreter` selects it for handlers and programs. The shared load/check and exclusive install locks live at `state/<name>/deps.lock`, outside the environment; cold loads retain theirs until the initial registry publication. The environment keeps the installed requirements at `venv/requirements.txt` and its source identity beside it at `state/<name>/directory`.
- **Offline check.** `cardo check DIR` uses the same static module checks and core declaration validation as loading, then the embedded `cardo.check` scratch process imports handlers and the other Python files on the selected interpreter. A program's main loop belongs behind a main guard so importing it is a validation step. No kernel or supervisor starts.
- **Not cardo's.** Pinning and lock files are the module's. cardo resolves nothing, mirrors nothing and shares no environment between modules. Reaching a package index is the node's concern.

### 3.7.1 Shipped environments for product packages

**RULED (Lance, 2026-11-16):** "Own directories run in one environment shipped by the product installer, independent of the data root; third-party directories keep one each." This amends his ruling of 2026-11-15 (r14, Appendix A (r14) item 1) for a kernel's own modules (§3.13) and for nothing else. His other ruling of that day stands: a kernel never builds or deletes an environment; it only reads one.

- An own module's handler process, programs and long calls start from the kernel's interpreter pin: what the binary gives `App::python`, or its `runtime.json` by default (programs v1 §3). That is the environment the product's installer prepared. cardo's package directory is first on the path, as for any module. Nothing under `<root>/state/<module>/` is read or needed for its packages, and `cardo deps install` plays no part.
- **The installer records what it installed.** For each own module with a `requirements.txt`, the product's installer leaves a copy of that file, as `<module name>.txt`, in one directory of records. The kernel names that directory with an opening beside `.own_module()`; by default it is `own-requirements/` beside the binary's `runtime.json`. Writing the copies is the installer's step, after its package install succeeds. A kernel only reads them.
- **Load.** An own module with a `requirements.txt` loads, at start or by `load`, only when its record's bytes equal the file's. Otherwise the load refuses `dependencies_not_installed`, naming the record's path, with a fix line that says to reinstall the kernel (not `cardo deps install`). An own module with no `requirements.txt` needs no record. At a kernel's start a refusal refuses the start; at a run-time `load` the kernel keeps serving without the module, as in §3.7.
- **Reload.** A hot reload of an own module whose `requirements.txt` no longer equals its record is refused `dependencies_not_installed`, and its running generation keeps serving, as in §3.7.
- **One handler process per module is unchanged.** Own modules share packages, not processes: a bad import or a timeout still costs one module. They cannot isolate incompatible package versions; a module needing isolation keeps its own environment instead.
- **Every other module is unchanged**, whoever loads it and into whatever kernel: its environment is its own, under the root, built by `cardo deps install DIR`, exactly as §3.7 says.

The kernel compares requirements bytes only. It does not inspect installed packages or resolve `-r` includes; keeping those files and packages in step is the installer's responsibility. `.own_requirements(path)` overrides the default records directory, including with an explicit interpreter pin. `cardo deps install` builds a root environment that own-module runtime selection does not use. Offline `check --app` changes declaration admission only (§3.13).

### 3.8 The module is the unit of growth

The loader carries each canonical directory root in its own in-process activation/reload request. The owner publishes that origin with the declarations in one registry generation, subject to the same activation checks and rollback; Rust handlers read it through §3.14's immutable snapshot getter.

As built (T-13541): loading, unloading, remembering a loaded module in `state/<kernel>/<instance>/dirs.json` and the record's `modules` (earlier `dirs`) are `crates/cardo-app/src/dir.rs`; `docs/cardo-app-guide.md` §11 lists each check and its refusal code. A remembered module that does not load at a later start is reported by `status` (`modules_failed`, earlier `dirs_failed`) and the kernel serves without it; a `.module()` module that does not load refuses the start. Long calls, module ledgers and the environment check are available; `graphs move` is `crates/cardo-cli/src/graphs.rs` and copies a closed graph whole.


A kernel may compose portable modules and its own product packages. An own module (§3.13) is a product package, not the unit of growth: claim 2 does not apply to it. Its kernel namespace, provider identity and shipped environment bind it to that product. `cardo check DIR --app NAME` checks its declarations offline; it does not make the package portable or recreate the product installer.

For a portable module, the layout of §3.1 is the same whether a module is served alone or loaded into another kernel, and so are the names of everything it declares, because they carry the module's own name and not the kernel's.

- **Starting.** A new idea starts as a module loaded into a kernel that already runs: `cardo <mount> load DIR`. The kernel checks it as `cardo check DIR` does, including that its environment is installed (§3.7), starts its handler process, enables it as the provider named in its manifest, opens the graphs it lists, and records the module in the instance's state, so it is loaded again at the next start. From then on it follows the reload contract (§3.6). `cardo <mount> unload NAME` waits for the module's short calls in flight to finish, cancels its long calls as `kernel.stop` does (§3.10), stops its programs and feeds, disables the provider, closes its graphs and forgets the module. Its graphs stay saved. Its ledgers' rows stay in the instance's store and are no longer declared, so `follow` and a feed from another kernel answer `source_unknown` until the module is loaded there again.
- **What it may touch.** A module's types may be used in its own graphs and in the kernel's. Its handlers run as the kernel's other Python handlers do. A name that collides with one the kernel already has refuses the load; a graph name the kernel already serves refuses the load.
- **In a Rust kernel.** `.module(path)` (earlier `.dir(path)`) loads one module at startup, and the kernel accepts `load` at run time. Routed kernels currently admit only modules without graphs, programs or feeds (§13.1).
- **Moving.** A module that has outgrown its kernel is unloaded there and loaded into another kernel, or served alone with `cardo serve DIR`. Its graphs are moved with `cardo graphs move <from-mount>[@<owner>]/<graph> <to-mount>[@<owner>]`, which copies the saved file while neither kernel has the graph open and refuses otherwise. Neither mount need be live: the paths follow from the names (§9.1), so a graph can be moved to a kernel that has not been started yet. The order is unload, move, load. A graph moves whole, and that includes the checkpoint of any feed that writes into it: a feed's checkpoint is a node in its destination graph, committed with the content it produced (ingest v1 §5), so the feed resumes at the new kernel where it stopped. What stays in the old instance's store is what was never in a graph: a ledger's rows and stored idempotency outcomes (§3.11, §13). A feed in another kernel that read the module's ledger keeps its own checkpoint in its own graph; the ledger declared at the new mount is a new, empty ledger, so that feed is declared again against the new mount and reads it from the start. Its operations keep their wire names, so scripts, handlers and feeds that call them keep working against the new mount. Nodes of its types that were written into the old kernel's own graphs stay there and become unavailable content after the unload.
- **What changes on a move.** The mount. An address that names the old mount no longer resolves and is reported by `check-addresses` (§7.1). The generated subcommand may be one word shorter or longer, by the rule of §5.5; the raw form `op NAME` is the same.
- **Gaining Rust.** A module served alone becomes a kernel with Rust by adding a binary whose `main` names it in `.module()` (earlier `.dir()`). Nothing in the module changes.

### 3.9 Changing a type

As built: `core_adapter/migrations.rs` prepares every rewritten candidate against a proposed registry before any graph commits, `CoreEdit::MigratePayload` moves payload and version together, and `Graph::open_migrating` stages cold catch-up before serving. `conformance/migration_suite.py` grades refused generations, complete rewrites and one-step undo, each behind its own break mode.

A type changes as its kernel grows. The rule is the same for types declared in a module and in Rust, and it rests on what core already does: every node carries the `schema_version` of its type, and a node whose version the kernel does not declare is unavailable content (semantics §8.2).

- **A change no stored node fails keeps its version and is free.** At a reload the kernel checks every stored node of each changed type against the new schema. A new optional field, a wider enum and a relaxed bound pass, and the reload is hot.
- **A change some stored nodes fail must raise the type's `schema_version`.** A reload that keeps the version while stored nodes fail the new schema is refused `type_change_needs_version`, with the type, the count and up to ten ids, and the running generation keeps serving. So a node is never stored under a version whose schema it fails.
- **A raised version needs a migration while nodes of the old version exist.** Without one the reload is refused `type_change_strands_nodes`, with the same details. The fix line names the two ways forward: write a migration, or remove the nodes first.
- **A migration is a declared function**, one per type and version it reads, in the module or in Rust:

```python
from cardo import migration

@migration("notes.note", from_version=1)
def note(payload: dict) -> dict:
    """Version 2 splits `title` into `title` and `summary`."""
    payload.setdefault("summary", "")
    return payload
```

  It receives the payload of each node at `from_version` and returns the payload for the next version. It is pure: it reads nothing else and proposes nothing else.
- **The rewrite and the reload are one step.** The kernel runs the migration in the program process over the nodes at the old version, checks every result against the new schema, and then applies the new generation and, for each node, the new payload and the new `schema_version` together, as one commit per graph with one receipt. If any result fails, or the migration raises, nothing changes and the reload is refused with the node's id and the violation. The graph's rules (§3.4) run on the rewritten candidate before anything is applied, and a violation refuses the reload the same way. Graphs are checked together but saved independently, one commit per graph: a storage failure during these commits ends the owner with its reason in the registry record, and the next start migrates any remaining old-version nodes before serving.
- **Undo.** `graph.undo` across that commit restores each node's old payload and old `schema_version` verbatim, as undo always does. The kernel no longer declares that version, so those nodes are unavailable content by the existing rule, until redone.
- **Whenever a graph is opened** (at a cold start, at `load`, by `graph.open`) nothing new is refused. A node at a version the kernel does not declare is unavailable content, as today; when a migration from that version is declared, it runs before the graph is served and the nodes come back at the new version. So a graph that was closed when its type changed catches up when it is next opened, and a migration is kept for as long as a saved graph may hold nodes at its version.
- **Not offered.** A migration that reads other nodes, creates or removes nodes, or changes a node's type. A kernel that needs one writes an ordinary operation and runs it before the type changes.

### 3.10 Long operations

Some work takes minutes: running a command, calling a slow service, rendering. A handler declares it:

```python
@operation("tools.exec", graph=None, long=True, timeout=600,
           idempotency="call_id", example={"call_id": "c1", "argv": ["ls"]})
def exec_(ctx, call_id: str, argv: list[str]) -> dict:
    """Run a command and return its exit code.

    :param call_id: The caller's key for this call; a repeat answers the stored result.
    :param argv: The command and its arguments.
    """
    ...
```

- **Only an operation that holds no write lane may be long**: an unfenced one, or a read. A long write is refused at load. A long operation that must change a graph calls a short write operation through `ctx.app` when it has its result; it can, because it is not in the handler process (§3.3). `ctx.app` exists only in a long operation and a program.
- **Each call runs in a process of its own**, started from its module's interpreter and environment (§3.7) for that call and gone when it ends. Nothing it does blocks a short handler or another long call. `limits.long_calls` in `module.json` (8 by default) bounds how many run at once; one more refuses `long_calls_full`.
- **Process groups.** Each process the kernel starts for a module leads its own process group, and every kill reaches the group. A child that must outlive its parent starts its own session.
- **`timeout` is the operation's own bound**, in seconds, declared in discovery. A call that passes it has its process killed and answers `call_timeout`. Killing it disturbs nothing else, so no program is restarted.
- **The reply is held.** On the wire a long operation is declared `holds: true` (wire v3 §28): its response arrives when it ends, and later requests on the connection are answered meanwhile.
- **A call has an id.** The kernel emits `call.started {call, op, caller}` and `call.ended {call, outcome}` on its event stream. `cardo <m> calls` lists the long calls running. `cardo <m> cancel CALL` (the built-in `call.cancel`) kills that call's process, and the call answers `call_cancelled`. `kernel.stop` cancels every long call.
- **Progress.** `ctx.progress(value)` emits `call.progress {call, value}` on the event stream. It is for a watcher and is not kept. Output that must be kept goes to a ledger (§3.11).
- A Rust handler may be long in the same way: it is given a thread of its own and a cancel signal it must honour, and the same declaration, events and built-ins apply.
- **A cancel or a timeout says whether the effect may have happened.** `call_cancelled` and `call_timeout` carry `effect`: `none` (the work was never taken and will not run) or `unknown` (it was taken; read back before repeating). It is `none` before the handler starts and `unknown` after, unless a Rust handler sets it. A Python long call that is killed is always `unknown`. Any other operation that refuses for a deadline of its own carries the same field.

### 3.11 Ledgers from a module

A graph is state. A record of what happened (a transcript, an audit trail, output as it is produced) is a ledger: append-only rows with a durable cursor. A module declares one without Rust:

```json
{"name": "notes.activity", "row": {"kind": "object", "fields": {"at": {"kind": "string", "description": "When it happened."},
                                                             "text": {"kind": "string", "description": "What happened."}}}}
```

- **Declaring a ledger gives the kernel a managed store** (§9.3) if it has none. The ledger is a ledger source of `cardo-store`, named `<module>.<ledger>`, so everything that reads a ledger source reads it: `cardo <m> follow`, a client's `open_follow`, and a feed in another kernel (§7.1).
- **Appending.** `ctx.ledger(NAME).append(row)` from an unfenced handler, a long operation or a program. The row is checked against the declared schema. `ctx.ledger(NAME).read(after=CURSOR, limit=N)` reads it back.
- **A write handler does not append.** A graph commit and a store write are two transactions (§9.3), and a write handler's whole result is one commit. An operation that must do both is a long operation (§3.10) or a program: in a process of its own it appends, then calls a write operation as a client. A short handler cannot, because it may not call its own kernel (§3.3).
- **Changing the row.** A new optional field is free. Any other change is a new ledger; rows are never rewritten.
- **Moving.** A ledger's rows live in the instance's database and do not move with `graphs move` (§13).

As built: `cardo-app::dir::ledger::Ledgers` checks declarations and persisted row schemas and registers the managed store's `LedgerSource`. A local, instance-owned ledger endpoint gives Python processes append/read access through `cardo.ledgers.Ledger`; it uses the same pinned SQLite writer, immediate transactions and post-commit hub as Rust handlers. Any handler requests per-call caller context with a parameter named `ctx`; existing handlers without it keep their signatures. Long contexts and programs expose the same `ledger(NAME)` method. A short graph handler with `ctx` loads for caller access. If its code object names `ledger`, loading refuses `ledger_in_write` with a fix line. Ledger access reached indirectly refuses `ledger_unavailable` at the call, naming an unfenced handler, a long operation or a program as the fix; the refused call leaves the graph unchanged. `append` returns `{incarnation, seq}`; `read` returns `{rows: [{cursor, row}], cursor}` and treats `after` as exclusive. Row schemas remain in `cardo_ledger_schemas` after unload and restart, so reloading an incompatible declaration cannot reinterpret retained rows.


### 3.12 An effect is an operation

An effect is anything a kernel does outside its graphs: run a command, write a file, call a service. cardo has one way to do one:

- It is an **unfenced operation**, long when it needs to be (§3.10).
- It declares **`idempotency`** (wire v3 §16) when the caller must be able to ask again safely. The key is claimed before the handler runs and the outcome is stored when it ends, in the managed store. A kernel with an operation that declares `idempotency` gets a managed store (§9.3), where its keys and outcomes survive a restart. A repeat of a finished call answers the stored outcome and runs nothing. A repeat while it runs refuses `idempotency_in_flight`. A call the kernel was running when it died answers `idempotency_uncertain` on the repeat: cardo does not know whether the effect happened and does not run it again, and the caller decides.
- Its record, when one must be kept, is a **ledger** (§3.11).

`cardo-agent` and its effect wire are not an opening and gain nothing in this campaign. Arris and Foundry keep using those crates as they do today. At its conversion each product either moves its tool effects onto idempotent operations or keeps the crates as product code; when no product uses them they are retired.

### 3.13 Product packages: own modules

A Rust kernel lists modules as its own, by path, with `.own_module()` (earlier `.own_dir()`) beside `.module()`. Listing does not load: an own module is loaded at start if the kernel also names it for loading, at run time by `load`, or not at all. For an own module, and for no other:

- its provider identity is `<kernel>.<module>`. That is what is saved on its nodes and what discovery reports as the provider;
- its declarations (types, operations, checks, errors, guides) may be named `<module>.<thing>` or `<kernel>.<thing>`.

`<kernel>` is the name the binary gives `App`. It is not the mount or the instance, so two instances of one kernel save the same identity. The module's `name` is still one plain word under §3.1's rule (`reference-core`, `data_document`), and is still the word `load`, `unload` and `status` use.

What does not change:

- A module that is not listed, however it is loaded (`.module()`, `load`, a product's own flag), has provider `<module>` and names `<module>.<thing>`. One that declares `<kernel>.<thing>` refuses `foreign_prefix`, with a fix line saying that only the kernel's own modules may use the kernel's name.
- Two declarations of one name refuse the load and leave the loaded set as it was, whichever modules or Rust declarations they come from. The kernel's Rust-declared provider keeps its own identity (for example, the bare `arris`); no module can take it, because an own module's identity always has two parts.
- `cardo serve DIR` has no own modules. A module written to be a kernel's own does not load there or into another kernel when it uses the kernel's name; such a module is part of that product.
- Command words (§5.2): a first segment equal to the kernel's name is already dropped, so `arris.group` is `cardo arris:roadmap group` from any module.

Use `cardo check DIR --app NAME` for offline own-module declaration admission. It accepts the kernel and module prefixes through the loader; it does not read the binary's own-path list, select its shipped environment or validate installer records.

### 3.14 Metadata and registry snapshots

- A module's manifest and a type declaration may each carry `metadata`, a JSON object. cardo stores it, never reads it, and never validates it beyond being an object. What goes in it is the product's.
- It is part of the provider's declarations. So it appears, changes and goes in the same registry generation as that module's types on load, hot reload and unload, and a refused load or reload leaves it as it was (§3.6).
- Rust: the registry a handler or the kernel's rules are given exposes each loaded provider's metadata and each type's.
- Rust unfenced: `Call.registry.as_deref()` exposes the same immutable registry API without a graph, fence or target. It is captured once per invocation under §9.4, including declarations, metadata and exact provider directory origins from one generation. Cloned Arcs retain that generation after unload or replacement. Directory origins have no Python/wire projection; the declarations and metadata do (§3.14). No history is added.
- Rust: `RegistrySnapshot::provider_directory(exact_identity) -> Option<&Path>` exposes the canonical absolute root admitted by the module loader in this same immutable generation. Own modules use their qualified provider identity. Listed but unloaded, absent, disabled and static/in-process providers have no directory origin. This is a loader fact, separate from authored metadata; `to_json`, Python and discovery keep their existing shapes.
- Python: every handler may read `ctx.registry`; a graph handler also has `graph.registry`. Checks (§3.15) receive the same read-only registry snapshot: for every loaded provider, its identity, version, metadata and types with their metadata. The handler process is sent the snapshot when it starts and again whenever the generation moves, not per call.
- Full discovery carries provider and type metadata. The card names providers carrying metadata and points to `registry.discover` and `describe TYPE`; it does not inline their objects (§6.3).

No new fence: a write handler's proposal computed at a generation that has since moved already refuses `registry_generation_moved` (§3.6), and the snapshot a handler read is of the generation its call ran at.

Directory origins and declarations publish atomically on successful owner registry activation or reload (§3.8). Unload removes the origin; loading the same identity from a replacement root publishes that root. Ordinary registry reload without a replacement origin retains the admitted root. A refused owner registry activation, reload or disable leaves the serving snapshot intact, and unrelated changes retain other origins. This is the registry publication boundary: subsequent module graph or ledger work retains its existing lifecycle, including a graph-open rollback that publishes disable as a second generation. Every snapshot still pairs its declarations and origins. Captured snapshots keep their old roots after unload or replacement. The module's root travels with the specific internal activation request; core does no filesystem IO. A path is not a file snapshot, handle, resource catalogue or validity lease: the kernel owns resource interpretation and loaded-data caching. No resource watcher or wire field is implied.

Metadata on operations, hierarchies or families is not supported. cardo imposes no metadata schema, size limit or interpretation beyond the declared object.

Metadata is for handlers and is never the only home of a fact an operator needs. Declare operator-facing meaning in descriptions, schemas, guides or operations that discovery exposes.

The Python snapshot is deeply read-only: `{generation, providers: {identity: {identity, version, metadata, types: {name: declaration}}}}`, with `{}` for absent metadata and only currently declared type versions. `registry_json` makes an independent JSON copy.

### 3.15 Value checks

A check is a named Python predicate that a module declares, as it declares an operation. It is given one JSON value and the registry snapshot of §3.14, and returns a list of violations in the shape of §3.4. It is not given a graph and it writes nothing. It may read files of its own directory (Arris asks a package whether a font it ships resolves), so its answer is true at the moment of the commit and is not promised to repeat. Its name follows the module's naming rule (§3.1, §3.13). cardo runs a check in its module's handler process, before the commit and inside a dry run (§5.7's batch dry run included), under the bound a provider's checks have, at the generation the stage was built on. A check is prepared in one of two ways:

- **By type.** A type declared `validate: true` must have a check of the type's own name in its module; a module that declares the flag without the check refuses the load. cardo prepares that check for every node of the type that a stage creates or changes, in whatever graph, with the node as the value.
- **By the kernel.** A kernel's Rust rules may return prepared checks for a stage: `{provider, check, value, path}`. cardo runs each in the named provider's handler process and reports its violations under the `path` the kernel gave. The kernel decides which provider and which check from its own reading of its nodes and of registry metadata; cardo reads neither.

All of a stage's checks must pass. They run in no promised order, and every violation found is reported. A prepared check that names a provider that is not loaded, or a check that provider does not declare, refuses the stage `check_missing` (new in 3.1), naming both. A check that raises or runs past its bound refuses the stage as a provider's check does.

`rules.py` is unchanged: whole-graph rules for the graphs a module lists.

Declare `from cardo import check` and `@check(name) def predicate(value, registry)` in `checks/*.py` only. A check declared in `operations/` refuses with a fix pointing to `checks/`. Return `[]` to accept or `Violation(path, rule, message, fix)` objects (equivalent dictionaries work) to refuse.

The following are explicitly unsupported for checks and metadata:

- A check that reads the graph or other nodes, that writes anything, or that calls the kernel. It has its value, the registry snapshot and its own module's files. Cross-node rules are the graph's rules (§3.4).
- Checks in an ingest run: a `validate: true` type is refused as before.
- Checks for a migration's rewrite.
- Checks on load. A saved node was checked when it was committed; opening a file runs schema and rules as today. A check whose code changes is not rerun over saved nodes.
- An order among a stage's checks, or stopping at the first violation.

## 4. The kernel registry

Every kernel keeps one record. It writes the record as its first act after taking the single-instance lock, with `state: "starting"`, rewrites it as `"serving"` at the ready line or `"failed"` when start refuses (§3.6), and removes it on a clean exit:

`~/praesidium/var/run/cardo/kernels/<name>.json`

```json
{"name": "notes", "socket": "/…/notes/kernel.sock", "pid": 4411,
 "protocol": {"major": 3, "minor": 0}, "cardo": "<git sha>",
 "incarnation": "…", "started_at": "…", "dirs": [{"name": "notes", "path": "/…/my-module"}], "graphs": ["notes"],
 "state": "serving", "failure": null}
```

- `name` is the mount, and is unique on a node. A second kernel with a live record's name refuses to start, exit 75, as the single-instance lock does today. A kernel that runs several instances names each (`arris:<stem>`, `foundry:<project>`); the part before the colon is the kernel.
- `dirs` lists the modules loaded, and the kernel rewrites the record when one is loaded or unloaded. `kernel.status` shows the record with the same list also as `modules` (wire 3.10). `cardo deps install` reads it to refuse an install under a live kernel (§3.7).
- The record also carries `start: {by, argv, cwd}`, where `by` is `start` or `foreground`, so that `cardo <mount> restart` knows how the kernel was started (§5.2).
- A record is live when its pid holds the lock beside its socket. A reader checks that and ignores a stale record; the next start replaces it.
- `cardo-app` writes and keeps the record, so every kernel gets it without code of its own. Arris's private serve registry is retired by its conversion (§11).
- The registry is per node. Reaching another node's kernels is the transport's job (ssh, HRC federation), as the ecosystem contract already says.

## 5. The `cardo` CLI

As built (T-13539): the crate `cardo-cli`, binary `cardo`, with addressing, `ls`, the base verbs, fence tokens, `stop`, `restart` and the protocol check; `docs/cardo-cli.md` says what each prints and which verbs later tasks add.

### 5.1 Rules

- **Every command names its mount.** There is no current kernel, no `cardo use`, and no environment variable that selects one. `cardo <mount> <verb> …`.
- **The full address is `<mount>[@<owner>][/<graph>]`** (§5.4). `@<owner>` is required when the kernel has several owners and no default; `/<graph>` is required when the addressed owner serves more than one graph.
- **Output is one JSON object on stdout**, the wire's result, with `--text` for a table. Exit codes: 0 ok, 1 refused (the refusal on stdout), 2 usage, 3 a wait, watch or run ended on its time bound, 4 a script run by `cardo run` raised (§5.7), 7 outcome unknown (the reply to a write was lost), 75 no such live mount.
- **A fence comes from a read.** Every read prints a `fence` token. A write takes `--fence TOKEN`; the token carries the mount, graph, session and either the revision or the reads. A token from another mount or graph is refused `fence_mismatch` by the CLI before anything is sent. There is no flag that means "whatever is current".
- **The CLI holds no kernel code.** Every kernel-specific word it prints comes from that kernel's discovery at that moment.

### 5.2 Verbs

This table lists the public command surface, including the explicitly deferred rows. `cardo install-python` is the installer command for the interpreter pin (programs v1 §3). A top-level command (one with no mount) is a reserved name: no module or kernel may be named it (§3.1). A verb that follows a mount is a base verb: no generated subcommand may take its name (§5.5).

| Verb | Does |
|---|---|
| `cardo ls` | Live mounts: name, kernel, graphs, protocol, uptime |
| `cardo help [TOPIC | search WORDS]` | The base card (§6.3), offline authoring topics; search built-ins and every live mount |
| `cardo <m> card` | The kernel's card |
| `cardo <m> describe NAME` | One operation or type in full, with its example |
| `cardo <m> query TYPE [--where …] [--fields …]` | `graph.query`; prints rows and a fence |
| `cardo <m> get ID` | One node and a node-scoped fence |
| `cardo <m> op NAME [ARGS-JSON] [--fence T]` | Any declared operation, in the raw form |
| `cardo <m> <operation words> [--flag value …]` | Any declared operation, as a generated subcommand (§5.5) |
| `cardo <m> batch FILE --fence T` | Several operations as one commit (§5.7) |
| `cardo <m> set`, `patch`, `link`, `unlink`, `remove` | The generic node verbs |
| `cardo <m> undo`, `redo` | With a fence |
| `cardo <m> watch TYPE [--where …] --for SECONDS` | Diffs as JSON lines, ending after the bound with a cursor to resume from |
| `cardo <m> wait TYPE [--where …] --until EXPR --timeout SECONDS` | Block until a row of that type matches. `EXPR` is `field=value[,value]`, `gone`, or `any`. It reads current state first, so a condition already true answers at once, then follows `query.subscribe`. Exit 0 with the matching row and a fence; exit 3 on timeout. It sees the state at the moment of each call and every change while it is waiting. It does not see a condition that became true and false again between two calls, and makes no claim to: `wait` is for a state that holds, and a caller that must see every event follows a ledger (next row). No new wire operation. |
| `cardo <m> follow SOURCE [--filter …] [--after CURSOR] --for SECONDS` | The rows of a ledger source (wire v2 §3.7) as JSON lines, ending with the durable cursor to resume from. Resuming from that cursor skips and repeats nothing. For a kernel that declares no ledger source it refuses `source_unknown`. |
| `cardo <m> diff --since RECEIPT\|REVISION` | What changed, from the ring or the kernel's ledger |
| `cardo <m> status` | Generation, last change at each reload level, the modules loaded, programs, feeds, bootstrapping; for a mount that is not live, its record's state and failure |
| `cardo <m> reload` | Force the hot and warm reload paths (§3.6) |
| `cardo <m> calls`, `cardo <m> cancel CALL` | The long calls running, and stop one (§3.10) |
| `cardo <m> load DIR`, `cardo <m> unload NAME` | Load a module into a running kernel, or stop loading it (§3.8) |
| `cardo graphs move <from-mount>[@<owner>]/<graph> <to-mount>[@<owner>]` | Move a saved, closed graph between kernels (§3.8) |
| `cardo map` | Every live mount, and from each one's discovery its feeds from other kernels and the address fields it declares (§7.1) |
| `cardo <m> resolve ID FIELD` | Follow an address field to the node it names, on whatever mount holds it (§7.1) |
| `cardo <m> check-addresses [TYPE]` | Where the kernel's addresses point, by destination mount, and each that does not resolve, as `dangling` or `unreachable` (§7.1) |
| `cardo <m> stop` | Ask the kernel to shut down in order (§9.1) and wait until its lock is released. Sends the built-in `kernel.stop`. |
| `cardo <m> restart` | Stop, then start again from the record's `start` (§4). A kernel started by `cardo <kernel> start` is run again with the same arguments; any other refuses `restart_unsupported`, with the fix line to stop it and let whatever started it start it again. Waits for `serving`, and prints the failure and its fix line if the record reads `failed`. |
| `cardo <m> help [TOPIC]` | The kernel's guides (§6.1) |
| `cardo <m> log [--for SECONDS]`, `perf` | The kernel's log lines and `perf.snapshot` |
| `cardo apps` | Installed kernels beside live ones (§5.5) |
| `cardo <kernel> start [ARGS]` | Run an installed kernel's binary and wait for `serving` (§5.5) |
| `cardo new DIR`, `cardo serve DIR` | Scaffold, serve |
| `cardo check DIR [--app NAME]` | Validate a module with no kernel running: its manifest (`module.json` or `app.json`), types, and every Python file loaded in a scratch process on the module's interpreter and current environment. Prints one refusal line per violation and exits 1, including `dependencies_not_installed` when `requirements.txt` differs from the installed environment. `--app NAME` applies own-module prefix/provider admission (§3.13). |
| `cardo deps install DIR` | Build the module's virtual environment from `requirements.txt` (§3.7) |
| `cardo run [SCRIPT]` | Code mode (§5.7) |
| `cardo <m> conform` | Run the wire suite against the mount |

Deferred, not in this campaign (§13): `cardo <m> tools` and `cardo tools --code` (tool definitions generated from discovery), `cardo python` (an interactive prompt) and `cardo stubs` (the API written out as files). An agent has a shell, and `cardo run` covers scripts.

### 5.3 What a product CLI keeps

Nothing it must keep. Operations are reached as generated subcommands, and starting the product's process is `cardo <kernel> start` (§5.5). A product may keep a binary name as an alias.

### 5.4 Owners are named on every request

Wire v2 §15 selects an owner per connection with `owner.select`, and the selection ends with the connection. A CLI command is one connection, so a selection made by one command is gone before the next, and two owners may each serve a graph of the same name. Protocol 3 therefore replaces the per-connection selection with a per-request one:

- **The request envelope gains an optional top-level `owner`**, beside `id`, `op`, `args`, `cause`, `client` and `caller`. The wire routes that request to that owner. A subscribe carries it once, and the stream stays with that owner.
- **`owner.select` is removed.** No connection holds a selection, so nothing is lost on disconnect and a long-lived client and a one-shot client address an owner the same way. `owner.list` stays and is answered by the wire.
- **With no `owner`:** except for App-addressed discovery below, a kernel with one owner, or with a default owner, routes to it. A kernel with several and no default refuses `owner_required`, with the live owner names in `details` and a fix line that shows the address to use. Arris's multi-frame board is this case.
- **An unknown owner** refuses `owner_unknown`, with the same details.
- **A fence token names its owner.** The CLI refuses a token whose mount, owner or graph differs from the command's (`fence_mismatch`), before anything is sent.
- **Discovery:** an ownerless `registry.discover` preserves the configured default owner's discovery/card identity when there is a default. Without one, a normal App describes its shared App registry, including zero or multiple owners. Whole, narrow, guide, card and since App reads need no owner frame; they contain no invented graph, fence or jobs. Named discovery is per owner: `cardo <mount>@<owner> card` is that owner's card. Owners of one kernel that share a provider set share one card body, and `cardo <mount> card` on a multi-owner kernel answers the owner list with one line each.
- **`cardo ls` lists owners.** For each live kernel it calls `owner.list` and prints one row per owner, `arris:roadmap@frame-2`, so every destination an operator can address is on screen. The registry record does not list owners, because they come and go while the kernel runs.

This supersedes the selection half of contract `cardo.wire-v2-owner-routing` for protocol 3 (§15). Its routing rules, that an owner's graphs and discovery are its own and that owners are isolated, are unchanged.

### 5.5 A kernel extends the CLI through its declarations

The CLI holds no kernel code, and a kernel still gets a CLI surface of its own. Everything below is generated from what the kernel declares; nothing is installed into `cardo`.

- **Every operation is a subcommand.** `cardo <mount> <operation> [--flag value …]`: the operation name with dots as spaces (`scenario.add_node` is `cardo arris:roadmap scenario add-node`). A first segment equal to the kernel's name is dropped (`notes.archive` is `cardo notes archive`), unless what remains would begin with a base verb of §5.2, in which case the full name is kept (`notes.status` is `cardo notes notes status`). The rule depends only on the operation's own name, so adding an operation never renames another's command. Flags are the top-level fields of the input schema, typed from it: a boolean is a switch, an array repeats, an object or map takes JSON. `--help` on any level prints the description, the flags with their descriptions, and the declared examples in this form. `cardo <mount> op NAME JSON` stays as the raw form.
- **Files in and out.** Two schema kinds, `file_in` (in an input schema) and `file_out` (in an output schema). The value is a path on the kernel's filesystem, which on one node is the operator's own: the CLI sends `{"path": <absolute>}` for a `file_in`, and for a `file_out` copies or moves the returned file to `--out`. This is what lets `import-svg IN.svg` and `render --out page.png` be operations. Sending a file's content over the wire is for a kernel on another node, which is a known gap (§13.1).
- **Composites are operations.** A command that does several things (Arris's deliver: save, reopen, render, compare) is one operation the kernel serves, so every client gets it. The CLI never runs a kernel's recipe.
- **Starting a kernel is a cardo command.** A kernel's install writes one record, `<root>/state/cardo/apps/<kernel>.json`: `{app, binary, start: {args, instance_from}, description}`. `cardo <kernel> start [ARGS]` runs that binary with the standard arguments and waits for its registry record to say `serving`; `cardo apps` lists installed kernels beside live ones. A declared module may have a record too, with `cardo` as its binary and `serve DIR` as its arguments; it is then started and restarted like any other. One run by hand with `cardo serve DIR` is in the foreground and refuses `restart` (§5.2). So `cardo arris start diagram.arris.json --gui` replaces `arris serve diagram.arris.json --gui`, and a product needs no CLI of its own. A product may still ship a binary name that is a thin alias for `cardo <kernel> …`.
- **Help is the kernel's.** `cardo <mount> help [TOPIC]` prints the kernel's guides (§6.1), and `cardo help search` already covers them.

Not offered: code a kernel ships that runs inside the `cardo` process, and per-kernel output formatting beyond `--text`'s table. A kernel that wants a richer client writes one; it is a convenience, and §8 still requires that everything be reachable without it.

### 5.6 Python as an operator path

An operator may drive any kernel from Python, as a client:

```python
import cardo
app = cardo.mount("arris:roadmap")
rows = app.query("box")                        # rows and a fence, as the CLI prints
app.ops.scenario_add_node(id="q", name="Queue", fence=rows.fence)
```

- **It is the same door.** A script reaches exactly what `cardo <mount> …` reaches: declared operations, through the wire, under the same fences and refusals. It can do nothing the CLI cannot; it adds loops, conditions and batches. `cardo.mount` is §7's client, so its operations, argument checks and refusal classes come from discovery.
- **It runs outside the kernel.** `cardo run` (§5.7) starts the pinned interpreter in the operator's shell. Nothing an operator writes this way is loaded into a kernel.
- **No code is sent to a kernel.** There is no `eval` operation and no way to run an operator's Python inside a kernel or a program process. An operator who wants logic to run inside the kernel writes a handler file (§3.3): it is declared, discoverable, reloadable, and there for the next operator.
- **A script is never required.** §8 holds: a kernel whose operator must import a kernel-specific library to get work done fails conformance. A kernel's Python helpers, if it ships any, are a convenience over its declared operations.

### 5.7 Code mode

**RULED (Lance, 2026-11-15):** cardo supports code mode, with queued batches. An agent writes one Python script against the kernels it is operating; the script runs in one step; only what it prints returns to the agent. §5.6 is the base: the script is a client, outside every kernel. This section adds what makes one script worth one step.

**One-shot runs.** `cardo run [SCRIPT | -] [--timeout SECONDS] [--max-output BYTES]` runs a script on the pinned interpreter with the `cardo` package.
- Standard output is returned up to the cap (64 KiB by default). Past it the output is cut with a line that says so, and the whole of it is in the run's directory.
- Exit codes: 0; 1 when the script ended on an uncaught refusal, printed as the usual one line with its fix; 3 on the time bound (120 s by default); 4 on any other uncaught exception, with the last lines of the traceback.
- Each run has a directory under `<root>/run/cardo/runs/`, holding the script, its full output and the wire transcript (`cardo.wire`'s existing transcript), so a failed run can be read afterwards. cardo keeps the last 50.

**Discovery from inside the script.** `cardo.mounts()`; `app.card()`; `app.describe(name)`; `cardo.search(words)`, the same index as `cardo help search`; and `help(app.ops.NAME)`, since every operation's description, arguments and examples are its docstring.

**Several kernels.** A script may mount any number of kernels. Nothing is atomic across two kernels or two graphs (§13).

**Queued batches.** Without a batch, each operation is its own commit. A script groups operations on one graph into one commit:

```python
ids = app.ids(2)                                   # ids.provision, so later calls can name new nodes
with app.batch(fence=rows.fence) as b:
    b.ops.scenario_add_node(id=ids[0], name="Queue")
    b.ops.scenario_add_node(id=ids[1], name="Worker")
    done = b.ops.scenario_layout(page="fit")
print(done.value)                                  # results exist after the block
```

- Inside the block a call sends nothing and returns a placeholder. Leaving the block sends one request. An exception inside the block sends nothing.
- On the wire it is one new built-in, `graph.batch {graph, target, calls: [{op, args}]}`. A call may be a generic `node.*` operation or any operation its provider declares with `fences_on: "graph"`, `effect: "write"`, `kind: "command"`, on that one graph. An operation that declares `idempotency` or `holds`, an unfenced one, an ingest one, or a read refuses the batch `batch_call_unsupported` with the call's index.
- The kernel applies the calls in order to one candidate. Each handler, Rust or Python, sees the candidate as the calls before it left it, so "add, then lay out" works. Schema and structural checks run as each call's edits are applied; the kernel's rules run once, on the final candidate. The write lane is held from the first call to the commit, as it is for one provider operation (semantics §4.3).
- It is atomic: one revision, one receipt, one undo step, or nothing. A refusal from any call refuses the batch, with that call's refusal under `details.call: {index, op}`.
- A nonempty batch whose calls propose no host or core edits succeeds with its
  ordered `{results}` and no commit: no revision, receipt/event, undo/redo change
  or per-commit store write. The fence and saved native state remain unchanged.
  This includes Rust read-valued writes and explicit empty proposals, sourced
  handlers and program workers, queued or after cached/uncached previews.
  Finish the candidate and run whole-graph and prepared checks normally,
  including checks after a resumed preview; final fence/generation guards,
  invalidation and elapsed-time accounting still apply. Empty `calls` remains
  invalid. The criterion is the accumulated proposed edits, not node equality:
  set-to-same-value and cancelling real edits still make one normal commit,
  as do mixed no-edit/real-edit batches. This rule is batch-only; direct-call,
  ingest and migration completion paths are unchanged. Explicit id reservations
  retain their existing allocator semantics even when nothing commits.
- One fence covers the batch, whole-graph or node-scoped. The reply carries `results`, one per call in order, and the placeholders take their values from it.
- At most 1,000 calls; more refuses `batch_too_large`.
- One deadline covers the whole batch, from its first call to the commit: 30 seconds by default, declared in discovery as `batch_seconds_max`. A batch that passes it refuses `batch_timeout` with the index of the call that was running, commits nothing and releases the write lane.
- `cardo <m> batch FILE --fence TOKEN` sends the same request from a file of calls, one JSON object per line, so a batch needs no Python (§8).

**A dry run.** `graph.batch` takes `dry_run: true`. The request is otherwise the same: the same fence, the same rules for what a call may be, the same bounds and deadline. The kernel applies the calls in order to one candidate, checks schema and structure as each call's edits are applied, runs the kernel's rules on the final candidate, and then commits nothing: no revision, no receipt, no undo step, no event, no derived work. The write lane is released. The reply is `{results, changed: {created: [node], changed: [node], deleted: [id]}}`, with `results` as a committed batch would answer them and each node in `changed` whole, as the candidate holds it. A refusal is the refusal the same batch would get if it were sent to commit.

- This is how a client offers a transaction its author can read. The client keeps the list of calls made so far. Each step sends the whole list with `dry_run` and reads the answer; the commit is the same list sent once without it, under the same fence. The kernel holds nothing between requests that a client depends on.
- It rests on one rule, which r24 states for every handler: **a handler is a function of the candidate it is given and its arguments.** One that mints ids from anything else (a counter outside the graph, the clock, randomness) takes them as arguments, provisioned by the caller (`ids.provision`). A handler that mints ids from the candidate alone, as Arris's do, replays to the same ids with no provisioning.
- A wire client still never sends raw edits on a type that only operations write. A dry run answers what calls would do; it does not turn a client into the author of edits.
- **A prefix cache, as an optimisation only.** Plain replay runs 1 + 2 + … + n handler calls for a block of n, which is visible when a call is slow (Arris measured its layout at 0.4 s and its declare at 2 s). The kernel may keep the candidate of a connection's last dry run, keyed by the fence and the exact list of calls it was built from. A dry run or a commit on that connection whose list begins with that exact list resumes from the kept candidate and runs only the calls after it; anything else replays from the committed graph. There is one entry per connection. The kernel drops it whenever it likes, and always when anything changes what a fresh candidate of that graph would be: a commit, undo or redo, a close, a registry reload, `ids.provision` on that graph, and any write that is not a dry run, whether or not it commits, since a write that refuses may already have reserved ids (as built: the graph's kept candidates are dropped before such a command can reach the allocator) (provisioning reserves ids without moving the revision, so a kept candidate could hold an id a fresh one would no longer mint; Appendix A, r25).
- A dry run keeps its candidate only after all stage checks pass, including provider checks (§3.15). A refusal keeps nothing. The cache saves handler calls, never check results: a resumed request finishes a new stage over the whole candidate and reruns the type and host-prepared checks for its created and changed nodes.
- **The deadline counts the whole list** (Appendix A, r25–r26). The kept candidate carries the time its calls took to run. A request that resumes from it starts its deadline with that time already spent, so the bound applies to the list and not to the new calls alone: a list whose calls have taken longer than `batch_seconds_max` in total refuses `batch_timeout` on a hit, as it would on a replay or as a queued batch. What the cache saves is the author's waiting, not the bound.
- **`batch_timeout` is not a repeatable outcome, with the cache or without it.** The deadline is wall time. The same list sent twice to a kernel with no cache can finish in 28 seconds once and pass 30 the next time, because the machine was busier; nothing in this design makes a handler's duration deterministic and nothing will. So a list near its deadline may succeed when it resumes from a kept candidate and refuse when it replays, or the reverse, exactly as two plain replays may differ. A client treats `batch_timeout` as it does for any batch: the block is too long for one request.
- With those rules a hit and a replay that both finish give the same answer: the same `results`, `changed` and refusals other than `batch_timeout`. Conformance grades that by running one sequence with the cache and again with it disabled, with calls far inside the deadline.
- **What a dry run does not promise.** Its answer is true of the graph at that moment. An id that cardo itself mints for a natural-key upsert can differ at the commit if ids were provisioned on that graph in between; the fence does not cover provisioning. A client whose later call names a node an earlier call created passes that id in as an argument (provisioned, or derived from the candidate by the handler's own rule, as Arris does) rather than reading one cardo minted in a dry run.
- Every step carries the whole list, so a block of thousands of raw edits is sent again at each step that follows it. That cost is accepted; it is measured in Arris's conversion.
- In Python: `with app.batch(fence=rows.fence, live=True) as b:` makes each call a dry run, so `b.ops.x(...)` returns its value at once and `b.changed` holds the candidate's changed nodes; leaving the block commits. Without `live`, a batch is queued as above.

**One read API.** The object a script reads through (`app.query`, `app.get`) and the `Graph` a handler receives (§3.3) have the same read methods with the same results. A script that proved useful becomes a handler by moving its body under `@operation` and returning `graph.propose(...)` where it called a batch. That is the intended path from a one-off to part of a module.

Not offered: the API written out as stub files, and a tool definition for code mode (both deferred, §13); a sandbox for scripts (they are the operator's own process on the operator's node); a stage held open in the kernel that a script can read from before it commits (removed 2026-09-25; a script that must read before it commits sends a dry run, above, and the kernel holds nothing for it); code sent to a kernel.

### 5.8 Fences and an input named `target` (protocol 3.2)

- **The request envelope accepts an optional top-level `target`**, beside `id`, `op`, `args`, `cause`, `client`, `caller` and `owner` (§5.4 added `owner` the same way). At the top level it means exactly what `args.target` means today: the fence the request is made under.
- **A request gives it in one place.** `target` at the top level and a fence in `args.target` of the same request refuses `invalid_argument`.
- **A kernel's declared input wins inside `args`.** For an operation that a kernel or a module declares (any provider but the base provider) with an input named `target`, `args.target` is that input and is never read as the fence. Its fence is given at the top level. A fenced call to such an operation with no top-level `target` refuses as a call with no fence does today, with a fix line that says where to put it.
- **Built-ins are untouched.** The base provider's operations list `target` (and `graph`) among their inputs because for them that member is the fence (and the graph). They accept it inside `args` as today, and at the top level as well.
- **Every other operation is unchanged.** `target` inside `args` keeps working for every operation that does not declare an input of that name, so a 3.0 or 3.1 client is unaffected.
- **In a batch**, a call carries no fence of its own: the batch carries it (§5.7). A call's `args` may hold `target` when its operation is a kernel's and declares that input, and it is the input. For any other operation the present refusal stands.
- **In process** (a service's or a Long's `KernelClient`, T-13694), the batch rule is the same: whether `args.target` is a call's input depends only on the operation's declaration, never on the caller's route or on the batch cache. A direct in-process call to an operation that declares `target` sends its fence as a guarded request (`CommandRequest::Guarded` with a `TargetFence`, taken from the fence a read answers) and keeps `args.target` as the input. The unguarded `target: "current"` placement is not available for such an operation, and a guarded read is checked against its fence: on `stale_revision` read again and resend with the new fence.
- **cardo's clients.** The CLI and `cardo.mount` put the fence at the top level when the kernel's record says protocol 3.2 or later, and inside `args` for an older kernel. One case is refused by the client against an older kernel, with one line saying the kernel is older than 3.2: a call to a kernel's operation that declares an input named `target`. On the CLI the input is the generated flag (`--target publish`) and the fence is `--fence`, as now.
- **`graph` is not part of this.** It stays inside `args`. A Python handler's `graph` parameter is the graph it is given, so a module cannot declare such an input, and no product has asked for one.

## 6. Discovery as the help

### 6.1 Additions to discovery

- **Per-field prose.** Every schema node may carry `description`. A provider's operation whose input has a field with no description is refused at `registry.enable` (`activation_refused`, rule `undescribed_argument`).
- **Examples.** An operation declaration may carry `examples: [{args, note?}]`. Each is checked against the input schema at enable.
- **An open map kind.** `{"kind": "map", "values": <schema>}`: string keys, values of one schema. It closes the gap that makes Arris declare its arguments as opaque `json`.
- **Narrow reads.** `registry.discover {operation: NAME}` or `{type: NAME}` answers one entry. `{since: GENERATION}` answers the entries added, changed and removed since that generation, or the whole when the kernel no longer knows. `{card: true}` answers the card (§6.3).
- **Guides.** `registry.discover {guide: NAME}` answers one file from `guides/`; the card lists their names and first lines.

### 6.2 One refusal shape

A refusal is `{code, message, details: {violations: [{path, rule, message, fix}]}}`, as wire v2 §8 has it, with two changes:

- `fix` is a required string for every violation a provider raises: one sentence that says what to send instead. cardo's own refusals all gain one. A provider violation with no `fix` is a `provider_contract_violation` in the kernel's log and is answered with `fix: ""`.
- A product code is a code in discovery's `errors`, declared by its provider. A provider may not put structured data in `message`.

The CLI prints a refusal as one line, `code: path: message -- fix: …`, and the JSON beside it.

Protocol 3 completes every refusal at the wire boundary: a refusal has at least
one violation with path, rule, message and a nonempty fix sentence. Existing
product details survive. Schema violations remain structured; the top message
is a sentence. Shared producers retain legacy messages and internal schema
evidence, but protocol 2 emits exactly its prior message and details.
`kernel.health` names a feed binding's graph `graph` on protocol 3.

A reply channel closed by a stopped or dead owner supplies no command outcome.
Both wire protocols close that connection without writing a response. A received
outcome of the wrong kind refuses `internal_error` with a sentence.

### 6.3 The card

The card is what an operator loads to operate a kernel. It is generated, never written by hand:

```
notes 0.1.0 · protocol 3.0 · generation 4 · graphs: notes
types      note(title, body, archived) key: title · tag(name)
operations notes.archive(older_than_days=30) write   Archive every note older than the given number of days.
           notes.export(format) read                  …
guides     getting-started: How to file and find notes
errors     notes.too_long, notes.unknown_tag
```

- One line per type, operation and guide. Built-ins are on the base card; base errors are behind `cardo help errors`.
- The base card (`cardo help`) states, once, everything that is the same in every kernel: addressing, fences from reads, the generic verbs, the refusal shape, undo, watch, exit codes.
- **Budget.** The base card is at most 1,500 tokens. A kernel's card is at most 40 tokens per declared operation and type plus 100. A card over budget is served with each description cut to its first sentence, and says on its first line that it was cut. A card still over budget after that (a catalogue of wide types: Arris's 199 types measured 15,862 tokens against 8,780) is served as names: one line per type and operation with a count of its fields or arguments and no description, and its first line says so and points at `describe NAME`. Every type and operation is named at every cut. Since 3.11 (T-14137) the card is grouped by module and the budget is counted per section, so one large section is cut without cutting the others; wire v3 §4.2 has the rule.

`cardo help search` indexes the base card, built-in authoring/error topics, every live mount's discovery and guides, with SQLite FTS5. It is rebuilt per mount when that mount's generation moves. No embedding model is used.

### 6.4 Offline authoring and generated presentation

`cardo help types`, `operations`, `checks`, `rules` and `errors` work without a mount or kernel; the base card links them and keeps error identifiers behind `errors`. Schema kinds and keys are generated from the enforcing serde declarations, with examples checked by `Schema`; Python API signatures, docstrings and annotation mappings come from the handler/check/rules implementations at build time. No separate prose card is maintained. Built-in topics participate in help search with kind `builtin`; unknown unmounted topics explain how to list mounted guides. Every top-level command accepts `--help` and `-h` before doing work. Scaffold commands use the default root, `~/praesidium/var`, and explain when to override it. Protocol 3 status, like health, names a feed binding `graph`; protocol 2 keeps `document_id`.

Offline authoring help renders schema field declarations in JSON vocabulary and
omits internal documentation citations. Each generated diagnostic remedy is
paired with its check's message; Refusal is presented as its signature and an
example. Mounted help starts its text with the card/describe path, renders the
kernel's own types and operations in full, and puts generated base verbs in a
compact final block. Examples for graph-fenced operations include `--fence TOKEN`.
JSON stdout remains one structured object with `read_first` first, followed by
`commands`, `types` and a compact `base_verbs` block; `commands` remains a list.
`--text` renders the instruction first, followed by those declarations. Scaffold help
and the generated guide name the computed default root path and explain that
commands use it unless `--root DIR` is supplied to keep practice kernels apart. These are presentation
rules only; discovery declarations and operation behaviour stay unchanged.

## 7. Programs and runtime discovery

Discovery is live in both directions. The static `cardo.generate` generator is not an authoring path.

- **Consuming.** `app = cardo.mount("foundry")` finds the kernel in the registry, reads discovery and returns a client whose operations are attributes: `app.ops.watch_set(recipe="verify")`. Arguments are checked against the schema before sending; a refusal raises the class named for its code, built from discovery's `errors`. Every reply carries the generation; when it moves, the client reads `discover {since}` before its next call. An operation that has gone raises `unknown_operation` with the fix line naming its replacement when the provider declared one.
- **Contributing.** A program declares what it serves with the same `@operation` decorator as §3.3. When it starts, the shell sends its declarations to the kernel, which enables them as a provider named `<module>.<program>`, so the name does not change when the module moves (§3.8). When the program exits, its operations stay declared and answer `program_unavailable` until it is back. `program.serve({op: handler})` with a hand-kept table is removed.
- **Tool definitions.** `app.tools()` returns every declared operation as `{name, description, input_schema}`, the input as JSON Schema, for a program that offers a kernel's operations to a model. It is the same conversion the deferred `cardo <m> tools` verb will print (§13.1).
- **Peers.** `cardo.mounts()` lists the registry. A program may mount any other kernel the way an operator does, which is how one kernel's program acts across kernels. It holds no fence across kernels: a write to another kernel takes a fence from a read of that kernel.

### 7.1 Joints between kernels

Kernels are joined in two ways, and both are declared, so that cardo can show them and an operator can follow them. Neither needs product code. Neither makes two kernels one transaction (§13).

**An address is a schema kind.** `{"kind": "address", "type": NAME?}` declares a field whose value is `{mount, owner?, graph, id}`: a node in another kernel, optionally of a named type. It is the full address of §5.1 with a node id: `owner` is required when the destination kernel has several owners and no default, exactly as on a request (§5.4), and `resolve` sends it as the request's `owner`.

- cardo checks the value's shape at commit and nothing else. The other kernel may be down, so a commit never waits on it or fails for it.
- Discovery lists a type's address fields with the type each declares, and the card shows them: `note.source -> address(box)`. A declaration does not say which kernel a value points at; that is data, and it differs from node to node.
- `cardo <m> resolve ID FIELD` reads the address and gets the node from the mount that holds it. `cardo <m> check-addresses [TYPE]` reads every address held in the kernel's nodes and answers, per address field, the count of addresses to each destination mount, and each address that does not resolve: `dangling` when the mount is live and the node is not there, `unreachable` when the mount is not live. This scan of the nodes is the only place destinations are reported.
- Not offered: an index of what points at a node. Finding the references to a node is a query on each kernel that declares an address of that type, and `cardo map` says which kernels those are.

**A feed takes another kernel as its source.** In `module.json`:

```json
{"feeds": [{"name": "builds", "into": "tracker", "operation": "tracker.ingest_build",
            "source": {"app": "foundry:cardo", "owner": null, "ledger": "builds"}}]}
```

- `owner` names the owner whose ledger or graph is read, and is required where a request to that kernel would require it (§5.4); a source that needs one and has none refuses the load `owner_required`.
- The source is either a ledger source of the other kernel (`ledger`), read from a durable cursor so that a restart of either side skips and repeats nothing, or a query (`query: {type, where}`), read as current state and then as its diffs, for an ingest operation that upserts by natural key.
- cardo runs it as a program of its own, shipped in the `cardo` package (`cardo.sources.app`), under the supervisor like any other source (ingest v1 §9). It finds the other kernel in the registry and reads it over the wire as any client does.
- While the other kernel is not live the feed is `source_unavailable`: `health` and `status` say so, the supervisor retries with its backoff, and the consuming kernel serves what it has.
- A feed crosses kernels on one node. A source on another node is a known gap (§13).

**`cardo map` shows the joints on one screen.** For every live mount it reads discovery and prints the mount, its feeds from other kernels with their state, and its address fields with their declared types. A feed names its source kernel in its declaration, so the map shows every feed edge. An address field's destinations are node data, so the map shows that the field exists and `check-addresses` on that mount says where its values point. It is computed by the CLI from the registry and discovery each time; nothing holds it.

As built: `Schema::Address` checks only local shape. `wire3::card::address_fields`
projects the schema into discovery and cards. `cardo-cli::joints` computes the
map, resolves addresses with their owner and scans held values. Module
feeds use `cardo-app::dir::feeds` and the shipped `cardo.sources.app`, under the
program supervisor, returning edits to the existing ingest engine. The mapper
contract and declarations are in the app guide §15 and ingest v1 §9.1.
`conformance/joints_suite.py` exercises joining and its three red faults.

## 8. What a kernel may not do

These are what made Arris's surface its own. A kernel that does any of them fails conformance:

- Serve an operation that discovery does not declare with a typed input.
- Rename, alias or shadow a base operation. A kernel adds operations; it never replaces `graph.undo` with its own.
- Report a revision, session or fence that differs from core's.
- Put structured data in a refusal's `message`.
- Require a client library to be operable. A client library may exist for convenience; `cardo <m> op` must reach everything.

The one existing exception, an owner's own `graph.inspect` (wire v2 §1, "owner dialect"), is removed.

## 9. Kernels extend cardo: `cardo-app`

**RULED (Lance, 2026-11-15):** a kernel extends cardo; it does not embed it. cardo owns the kernel's lifecycle, and a product fills named openings. The product still compiles into its own binary and runs in its own process (the 2026-10-29 ruling stands), so its window, daemon or engine shares memory with its kernel. What changes is who is in charge: a policy that cardo runs is free to every kernel, and a policy a product must wire in is one it can skip.

`cardo-app` replaced `cardo-host` (T-13538). As built: `App` and its openings are `crates/cardo-app/src/lib.rs`; the parts (`Kernel`, `Wire`, `Lock`, `Record`, `Openings`) are `cardo_app::parts`, and `App::run` is written over them. The standard operations are `kernel.status`, `kernel.health` and `kernel.stop`, unfenced, under provider `kernel`. The reserved names are `cardo_app::RESERVED_NAMES`. Unfenced Rust handlers are wire host operations, served on the calling connection's thread. The panic boundary is `cardo_runtime::guard`, applied by `CoreAdapter` around every binding call, every rules staging and the rules re-run when commit rebases a node-scoped stage (`Graph::rebase_for_commit`), so hand-composed hosts get it too. Undo and redo run no product rules. A rules panic during an ingest run's staging stays fatal. A graph handler is a `GraphHandler` over a `GraphView` (`cardo_runtime::operation`). Writes at current are `App::current` (also `parts::Openings::current`), checked at start against discovery and the opened graphs, and served through the wire's existing `current` map. Modules are `crates/cardo-app/src/dir.rs` (T-13541): `.module()` (earlier `.dir()`), the built-ins `kernel.load`, `kernel.unload` and `kernel.reload` (T-13566, with the watcher of §3.5), a handler process per module found by the owner through `CoreAdapter::worker_source`, and the `cardo serve DIR`, `load` and `unload` commands. Migrations are applied through the Rust `.migration` / `.migration_from` openings or the Python `@migration` decorator (T-13559). The managed store (§9.3) and derived work (§9.5) are built. cardo's two reference kernels are `App`s on protocol 3: `cardo-proof serve` and `cardo-ui`. How to write a kernel is `docs/cardo-app-guide.md`.

```rust
fn main() -> cardo_app::Exit {
    cardo_app::App::new("foundry")
        .rules(FoundryRules::new, decode_edits) // Rust rules factory and edit decoder
        .handlers(handlers())           // Rust handlers
        .module("module/")              // types, Python handlers, programs, guides (§3, §3.8)
        .migration("foundry.watch", m)  // a rewrite for a changed type (§3.9)
        .store(migrations())            // a managed store (§9.3)
        .graph(open_spec)               // zero or more
        .service(Watches::new())          // the product's own threads (§9.2)
        .run()
}
```

There is one kind of kernel. A declared module served alone (§3) is a kernel that fills no Rust opening, so the stock `cardo serve DIR` is `App::new(name).dir(DIR).run()` and nothing else.

### 9.1 What `run` does, so that no kernel writes it

In order: parse the standard arguments (`--socket`, `--root`, `--instance`) and hand every other argument to the product's parser (§9.2); take the single-instance lock; write the registry record (§3.6, §4); set up logging at the standard location and format; start the owner; enable providers; run store migrations; open graphs; load the modules; start services in declaration order; bind the wire; print the ready line. On SIGTERM, SIGINT, `kernel.stop` or a service asking to stop: stop the wire, stop services in reverse order, stop programs, stop the owner, remove the record, exit, all under one watchdog. A panic on the owner or in an essential service ends the process with the reason in the record. A panic inside a Rust handler, or inside the product's `Rules` while they check that call's candidate, does not: that call refuses `handler_panicked` with the panic's message and source location in its detail, the committed graph is as it was before the call, the panic is logged, and `health` counts it. This holds because a handler cannot commit (§9.2): it returns its edits, and cardo stages and commits them after it returns, so a panic leaves nothing of the call behind in the graph, its undo history, its receipts or its events. Ids the call took are not handed out again. `handler_panicked` carries `effect` (§3.10), and the call's idempotency claim follows it. A declared-write handler panic or output-schema failure is always `effect: unknown`, including an untracked service effect and a panic before mutation; the key remains uncertain. An ordinary returned refusal with no tracked effect still releases its key. A read-handler graph panic retains managed-store accounting (§9.3): only an effect of `none` releases the claim and permits a repeat. In every other case, which includes every unfenced operation because its effects are outside cardo's sight (§3.12), the effect is `unknown`, the claim is kept as uncertain, and a repeat answers `idempotency_uncertain` as it does after a kernel that died mid-call. A claim is never released while an effect may have landed. A panic in cardo's own commit code is still fatal.

Free to every kernel, with no product code:

| Area | Provided |
|---|---|
| Process | lock, ready line, signals, ordered shutdown, watchdog, panic policy, exit codes |
| Being found | registry record with start state, protocol version, instance naming (`<kernel>:<instance>`), `stop` and `restart` |
| Being operated | the protocol 3 wire, per-request owners, discovery, the card, guides |
| Changing live | the reload contract (§3.6) and its status |
| Being observed | log location and format, `rpc.request` lines, `perf.snapshot`, `status`, a `health` operation that reports each service, program and feed |
| State | graphs with undo, queries, subscriptions and crash-safe saves; the managed store |
| Python | interpreter pin, the `cardo` package, program supervision |
| Testing | `cardo_app::test::start(app)` runs the whole kernel in-process on a scratch root; `cardo <mount> conform` |

Paths come from one root, `~/praesidium/var` by default and `--root` otherwise: `run/cardo/kernels/`, `run/<kernel>/`, `state/<kernel>/`, `logs/<kernel>/`. Saved graphs are `state/<kernel>/<instance>/graphs/` for a kernel with one owner, and `state/<kernel>/<instance>/owners/<owner>/graphs/` for each owner of a kernel with several (supplied by `OwnerControl::graphs_directory`), so that `cardo graphs move` (§3.8) resolves a graph from names alone while a kernel is down; an owner router that sets its own graph directory can be moved only while its kernel is live and says where that is; a module's Python environment is `state/<module name>/venv/`, shared by every kernel that loads it (§3.7). A kernel names no path of its own for these. The one exception is a graph an operator keeps in a file of their own (a document editor's `PATH` argument, §9's Arguments opening): a Rust kernel's graph spec may name that file with `.at(path)`, and it is then the restore source, the file `.existing()` checks and the save destination, with the format check unchanged; `cardo graphs move` does not reach it. A Rust kernel's graph spec may also give a new graph its starting content with `.initial(document)`, the content of a saved file in the graph's format: when the graph's file is absent the graph opens as if that file had been there, with a restore's checks, and an existing file is restored instead (Arris's new drawing holds its structural nodes before the first edit). A Rust kernel may mark a graph spec `.existing()`: startup refuses `graph_missing` when its saved file is absent, naming the expected path and how to restore it. An unmarked graph still starts empty when absent.


### 9.1.1 Inline native initialization (protocol 3.3)

`graph.open` accepts optional `initial`, a complete native document in the owner's declared format, mutually exclusive with `source`. Native decode and saved-graph admission are shared with file restore, including format, identity, revision, migrations, schema and rules. See wire v3 §8 for the request and core semantics §8.1 for durability.

A source-free `none` or pathless `explicit_save` opening creates no backing file or synthetic managed lock. Actual source/configured durability paths and saved GraphSpec paths retain their locks; later `graph.save` behavior is unchanged. `none` still admits only rebuildable observation content. An authored temporary measurement uses pathless explicit-save under its existing owner and derived service.

`GraphSpec.initial` passes content inline when the saved file is absent; it never stages or removes `.GRAPH.initial.json`. Saved-file precedence and ordinary persistence remain.

### 9.2 The openings

| Opening | Public API | Contract | Module author |
|---|---|---|---|
| Types, hierarchies, operations | `.provider`, `.provider_json` | Typed declarations per provider. | `types/*.json` and `@operation` declarations. |
| Rules | `.rules(factory, decode)` | Whole-graph validation and edit decoding; fill before handlers. | `rules.py` for listed graphs; core proposal edits need no decoder. |
| Migrations | `.migration`, `.migration_from` | One payload rewrite per type/version step (§3.9). | `migrations/*.py` with `@migration`. |
| Modules | `.module(path)` (earlier `.dir(path)`) | Startup load; `kernel.load`/`unload`/`reload` at run time. | `cardo serve DIR`, or `cardo <mount> load DIR`. |
| Own modules | `.own_module(path)` (earlier `.own_dir(path)`) | Lists product packages without loading (§3.13). | Listing is Rust-only; `cardo check DIR --app NAME` checks declarations offline. |
| Own requirements | `.own_requirements(path)` | Installer records beside the shipped interpreter (§3.7.1). | Installer-owned for product packages; portable modules use `cardo deps install DIR`. |
| Python | `.python(Pin)` | Interpreter pin used by processes and long calls. | Use the serving binary's installed pin; declare third-party packages in `requirements.txt`. |
| Handlers | `.handlers(iter)` | GraphHandler, Unfenced and Long; one binding per operation. Graph writes return edits, never commit directly. | `operations/*.py`, `@operation`; `ctx.registry` also works without a graph. |
| Prepared checks | `Rules::checks` | Precommit `{provider, check, value, path}` values (§3.15). | `checks/*.py`, `@check`, and type `validate: true`; arbitrary kernel preparation remains Rust-only. |
| Writes at current | `.current(op, requested_graph)` | App maps a fences:none operation to its write graph; no client-chosen current fence. | No portable declaration; a kernel mapping is required for graph writes without a caller fence. |
| Caller | `.caller(admit)` | Admitted caller replaces envelope caller before dispatch. | `ctx.caller` reads it; admission remains the embedding kernel's policy. |
| Arguments | `App::with_arguments`, `with_argv`, `.args` | Standard arguments are removed before product parsing. | `module.json` and `cardo serve` standard flags; custom binary arguments need Rust. |
| Graphs | `.graph(GraphSpec)` | `.at`, `.initial`, `.existing`, `.durability`, `.history`, `.rebuildable`, `.app_written` (§9.1). | `module.json` `graphs` and `graph.open`; `initial` is available through the wire/CLI raw form. |
| Programs | Module supervision | Programs serve declarations and run independent loops. | `programs/*.py` (§7). |
| Feeds | `.feed(Feed)` | Named Rust ingest binding, worker factory and optional Wake (§9.2.1). | `module.json` `feeds`, including cross-kernel sources (§7.1); native worker factory is Rust-only. |
| Ledger sources | `.ledger_sources` | Declared Rust LedgerSource implementations. | `ledgers/*.json` and `ctx.ledger` (§3.11). |
| Store | `.store(migrations)` | Managed SQLite, enabled automatically for keyed operations; `Openings::managed_store(Store)` supplies an existing managed handle. | Keyed operations and module ledgers use the managed store; arbitrary SQL is Rust-only. |
| Resources | `.attacher(type, f)` | Resource attachment descriptor for attachable types. | No Python attacher; declaring a transport requires the kernel's Rust. |
| Owners | `.owners(router)`, `.owner_name(name)` | Named routing and single-owner identity. | `cardo serve` supplies one owner; clients select `@owner` on a routed kernel. |
| Owner construction | `OwnerControl::start_owner(name, fresh_openings)` | OwnerInstance has client and once-only joined shutdown; OwnerControl also exposes graph paths, keys and retirement (§9.2.2). | No module owner factory; portable graphs run on a single-owner App while routed composition remains a gap. |
| Service | `.service`, `.optional_service` | Product threads with start/stop and essential/optional failure policy. | Supervised `programs/*.py`; no native memory or service Context. |
| Main thread | `.main_thread(f)` | At most one; returning requests shutdown. | No Python main-thread opening; module programs run in children. |
| Derived work | `.derived(domain, schedule)` | One execution service per owner (§9.5). | Client `job.*` operations on kernels that fill it; no module scheduling declaration. |
| Maintained derivation | `.derived_with(domain, plan)` | Derivation policy, preparation and bounded resource observation (§9.5.1). | Admitted short module reads can verify resources; plan/observation policy remains Rust-only. |
| Executor | `.executor(Arc<dyn WorkExecutor>)` | Pass-through for existing pending commands, separate from derived work. | No Python executor opening; handlers use existing process supervision. |
| Adapter composition | `.compose(f)` | Rust workers, sources and cursored subscriptions beyond named openings. | Use programs, feeds and Python clients; no raw adapter hook. |
| Format | `.format(Format)`, GraphSpec format | Native saved-file identity; one format per owner. | Generic format supplied by `cardo serve`; custom formats need a Rust kernel. |
| Clock | `.clock(Clock)` | System clock by default. | No override; module execution uses the kernel's clock. |
| Limits | `.limits(Limits)` | Owner/ring sizes, polling, worker and batch bounds. | `module.json` `limits` exposes module-supported bounds, including `batch_seconds`. |
| Stop policy | `.stop_unsupported(fix)` | Enclosing lifecycle may refuse wire stop with its fix. | Default stop is inherited; changing the embedder's policy needs Rust. |
| Shutdown bound | `.watchdog(Duration)` | 10 s default for App teardown. | Inherited from `cardo serve`; no module override. |

A service receives a context: an in-process kernel client, the store handle, the kernel's paths, a logger and the stop signal. A service is `essential` (the default: its failure stops the kernel) or `optional` (its failure is logged, shown by `health`, and the kernel keeps serving). A service that wants tokio starts its own runtime; `cardo-app` offers the `cardo-runtime-tokio` adapters to it and takes no tokio dependency itself.

The kernel is always essential. A product that keeps running while its kernel is down is not supported at this layer; such a product composes the parts (§9.4), as HRC and raspd do (§11).

### 9.2.1 Named Rust feeds

have a named `Feed` opening on App and parts::Openings: graph,
binding, declared ingest operation, config, interval, existing worker factory,
and optional coalescing Wake. Startup registers the provider's in-process worker,
opens the graph and attaches its binding; shutdown joins wake forwarding before
the owner stops. A provider shares one factory across its feeds. Protocol 3 feed
health retains last_failure {at_ms, code, message} and failed_runs after recovery;
each failure is logged once. Limits exposes wall and CPU slow-run bounds (250 ms
and 100 ms defaults). These health additions do not change protocol 2.

Since lattice-v1.6, in-process workers, including `App::feed` workers, receive each new snapshot through `WorkerCall::registry`. The generation carries no change set. Compare the current `data/` bytes with the bytes last loaded to detect edits. Every generation wakes every ingest binding, including bindings owned by a different provider from the edited module.

### 9.2.2 Named-owner composition

`OwnerControl::start_owner(name, fresh_openings)` constructs one existing RuntimeOwner. Its cloneable OwnerInstance supplies clients and once-only joined shutdown. Rules, graphs, format, feeds, derived authority and rings are local. App registry, module processes, environments, store and independent-call slots are shared. Child declarations match App-admitted declarations; no private child registry or module runtime is introduced. App Rust Long handlers are installed on each owner, together with its nonconflicting local handlers. Owners may serve different parts of the shared registry: an operation an owner has no local handler or worker for is unserved there and refuses `worker_unknown`, and is not a startup requirement. A single-owner App still serves its whole registry, so an unhandled operation without a worker refuses its start `worker_configuration_missing`. Host and Python independent calls carry selected-owner metadata; registry-only App calls need no frame.

Activation serializes membership and gates every active owner at its actor boundary. Every owner preflights the pinned candidate, then captured fences are checked before sequential persistence. For unchanged graphs, native owner invariants are checked directly; module candidate rules run on real load, stage and migration candidates, not an empty candidate invented for a rules reload. A preflight refusal names owner/graph and leaves serving graphs, declarations and processes unchanged. Publication installs the same bundle and captures each owner's invalidations before serving resumes. Lazy owners validate saved graphs against the current App registry at next start. Persistence failure after commit begins is fatal; no cross-owner disk rollback or recovery procedure is supported.

Routed kernels currently refuse modules declaring graphs, programs or feeds before publication. This is a known gap (§13.1). Serve a portable module alone or load it into a single-owner App; a product package needs its owning product to compose that work. Types, handlers, operations and guides remain App-shared. Bare custom routers without an App catalog retain their fallback behavior. Ownerless graph reads, resync and subscriptions still require a configured default or named owner; discovery does not fabricate one.


Discovery compatibility: an actual configured default, including a single-owner App, retains default-owner discovery and card identity. With no configured default, ownerless discovery uses the shared App catalog, including zero or multiple active owners; it never chooses a first or sole frame. Named discovery is unchanged. `Call.registry` always captures the App registry.

### 9.3 The managed store

`.store(migrations)` gives the kernel one SQLite database at `state/<kernel>/<instance>.db`. cardo opens it with the workspace's pinned SQLite, applies `cardo-store`'s schema and then the product's migrations in order, and hands handlers and services a handle. Cursors, idempotency keys, durable timers, the reference ledger and cursored subscriptions are then available bound to that database with no further setup.

- A handler's store write and a graph commit are still two transactions (`cardo-app-guide.md` §4). That rule does not change.
- A handler that writes to the store and then panics (§9.1): if the handle a handler is given is one transaction per call, the write is rolled back and counts as no write. If it is not, the handle records that the call wrote, the refusal carries `effect: unknown`, and the idempotency claim is kept as uncertain, not released. The managed-store task says which it built; either way the claim's fate follows the effect.
- A product may leave the opening empty and open its own database as today. It then gets none of the above for free.
- Readers outside the process follow projections v1 §6–§7, unchanged.

This amends the rule that cardo never opens a product's database for writing: cardo opens the one database the product asked it to manage, and no other.

### 9.4 Dropping down

Rust unfenced `Call` includes `registry: Option<Arc<RegistrySnapshot>>`. App-backed calls capture the shared App registry once per actual invocation, including with no configured default owner. `Call.client` remains optional and selects the named/default owner; registry-only App calls need no owner frame. Hand-composed adapters without an App catalog retain their owner-based fallback, and adapters without a registry supply `None`. A selected stopped owner fails rather than returning stale data. The snapshot is immutable after capture; later invocations see newly published generations. Idempotent replay returns the stored answer without invoking the handler or recapturing. A failed capture releases its newly claimed key as a refusal.

The pieces `run` is made of are public in `cardo_app::parts`: the lock, the record, the wire handle, the owner. `run` is written over them, so there is one implementation. A product that cannot give cardo its lifecycle composes them itself. The owner it builds takes the same openings an `App` does (handlers, including unfenced and long ones, rules, a module), so an embedder writes no dispatch adapter. The parts install no signal handlers and never exit the process; every start step returns its error; the wire is a handle the embedder stops and joins from its own runtime, tokio included; teardown runs in the order the embedder calls it; and the parts may be started and stopped more than once in one process (a plugin loaded into a game engine). It inherits nothing, so the conformance suite grades it on every policy an `App` would have given it: the registry record and its states, the reload contract, the standard operations (`status`, `health`, `perf.snapshot`), §8's surface rules, the log line shape. A product either inherits a policy or proves it.

The task that builds `cardo-app` first reads why four products bypassed `CoreAdapter` and records it (done: `bypass-reasons.md` in T-13564's artifact directory; Appendix A (r16) lists what it changed). A reason the openings do not answer is a flaw in the openings; dropping down is for a product that needs it, not for one the framework failed.

### 9.5 Derived work

Some results are computed from a graph and are only true of the revision they were computed from: Arris's layout and render evaluation is the case. `cardo-execution` already holds most of this (a job table, bindings, cancel, eager invalidation, late results); `cardo-app` hosts one of its services per owner, and the product supplies two things:

```rust
.derived(ArrisExecutionDomain::new(),
         |graph: &Graph, registry: &RegistryView, context: &Value| -> Result<Option<JobInput>, Refusal> { … })
```

- **The schedule hook** decides whether a job is needed and builds the job's whole input from the graph at its revision. `Ok(None)` means there is nothing to derive; a refusal means the input could not be built, and carries the product's code. It is given the graph, a view of the registry (the type catalogue and its generation) and the context, which is opaque to cardo below its root. A root `null` is not a context: the core schema rule (null is never a value; absence means unset) applies, so omission, which means `{}`, is the only way to start without one. It runs on the owner thread, reads, and changes nothing in the graph. It may read files; its time is the commit's time, and that is the product's to keep short: the hook and a plan's preparation run before the commit's receipt and events reach subscribers, so a slow hook delays every subscriber of that owner, up to the preparation budget. Work that must not delay events belongs in the domain, off the owner.
- **The domain** (`ExecutionDomain`) does the work, off the owner, from that input alone. It never reads the live graph, which has moved on by the time it runs. It is given the job id, the binding, the input and a cancel signal, and returns a result and a diagnostics value, both opaque to cardo. The domain lives as long as the kernel and may keep state between jobs (Arris keeps what it can reuse). Its worker is activated with the kernel's modules, and again at each registry change with the modules of that generation, so a module loaded at run time (`kernel.load`) is evaluable exactly as one loaded at start, and `kernel.unload` removes it.
- **A `JobInput` has two parts**: what is sent to the worker, and a private part the domain keeps to shape the result. cardo reads neither.

What cardo does, for every kernel that fills the opening:

- **Starts the job, by one path.** After every commit, undo and redo, on the owner thread and before the response is written, cardo calls the hook with an empty context and submits at most one job, bound to the new revision. The response carries `scheduled: {job_id, binding}`, or `scheduled: {error}` with the hook's refusal or the submit's failure. The commit stands either way. An explicit start (`job.start`, with the caller's context) calls the same hook and the same submit, so an automatic job cannot differ from an explicit one; a hook refusal is that call's refusal. A start whose binding equals a queued, running or succeeded job joins it and makes no second one.
- **Binds it.** A binding is the graph's whole fence (its name, its session and its revision, as `cardo-execution` binds today), the registry generation and the context, unchanged. Two jobs are the same question only if all of it is equal. The session is what tells one opening of a graph from another: a graph that is closed and opened again, or loaded from another file, has a new session even at the same name and revision, so a job bound to the old one can neither be joined nor succeed for the new one.
- **Makes it obsolete at the moment it is outdated.** Every commit, undo, redo and reload, and every close, open or load of a graph, moves every queued, running or succeeded job bound to the earlier state to `obsolete`, signals cancel to those still running, records why, and emits those job changes in the same change set as the commit. A product can do the same for a reason of its own (`ctx.jobs.invalidate(reason, which)`; Arris's is an image file that no longer matches the bytes a job captured), and those job changes are emitted the same way. The stored row remains authoritative. The observed derived opening described below may synchronously invalidate it before answering a public consumer.
- **Takes the result.** A completion wakes the owner, and the result is recorded in the job table on that turn. It is not a commit: the revision does not move and undo history does not grow. If the job is still bound to the present state it becomes `succeeded` and holds its payload. A domain that fails or panics fails that job and nothing else.
- **Releases what is outdated.** A job's payload is released at the moment the job becomes obsolete, and a result that arrives after that keeps its facts (that it finished, and when) in `job.status` and not its bytes. So a kernel that outdates a job on every edit, as a drag does, holds no pile of dead results. One exception: a product invalidation may ask to keep the payload for inspection (Arris keeps the render an image change outdated). That payload is the only thing `allow_stale` returns, and it is released when its binding stops matching or a newer success for the same binding lands. A job on another graph never releases a payload.
- **Shows it.** A snapshot's `jobs` rows are `{job_id, graph, revision, state}`, with `state` one of `queued`, `running`, `succeeded`, `failed`, `canceled`, `obsolete`. There is no second field for currentness: a job that reads `succeeded` in a snapshot can be fetched as a current result at that snapshot's revision. A job change is emitted on every change of state. `job.status` is an ordinary read and carries the domain's diagnostics and, for an obsolete job, why and whether it had finished. `job.result` on a job that is not `succeeded` refuses `result_not_current` and says why; with `allow_stale` it returns a payload kept for inspection, if there is one. `job.cancel` cancels one.

What stays the product's: when to schedule, what goes in the input, what the domain does with it, what the context is, and what a result is used for (Arris refuses to export a result that is not current).

Presentation arguments belong in the product's `JobInput`; shared job rows carry no product fields. State names use `cardo-execution`'s spelling.

### 9.5.1 Maintained resources and current results

`derived_with(domain, plan)` adds typed automatic/explicit policy, preparation and resource observation alongside unchanged `derived(domain, Fn + Send)`. Policy skips before join. Preparation returns immutable `JobInput` plus an opaque resource witness before assigning a job ID; refusal after an authored commit leaves that commit intact. Short unfenced, non-idempotent module reads use admitted App processes with pinned declarations and endpoints. Installation of a process registry context and invocation hold the same bounded slot. Observation cannot cold-start a process and has an inclusive 100 ms bound **per job**, without a whole-consumer ceiling. Unavailable verification conservatively reduces that job obsolete. No idle resource sweep is added.

Direct Jobs reads, base status/result, scoped graph inspection, snapshot consumers, joins, and successful-completion publication share the owner's reducer and outbox. Private executor completion is not public success. Observation precedes success admission and retirement of retained inspection data. New immutable captures require a current result; stored captures and first-answer idempotent replay remain independent of later drift. `Jobs::current(fence, generation)` atomically captures the newest eligible submission's full binding and result Arc across opaque questions. Same-question join still compares the full binding. A live owner frame supplies scope and thread identity; wrong-thread, expired-capability and recursive reads use existing invalid_target/invalid_input refusals.

Snapshot preparation captures observation changes **before** reading resume cursors, retained floors or replay lines. Immutable projection and live registration follow once in that owner turn, without a second observation. Filtered replay, eviction and Lagged retain their existing meaning. Refusal and guarded panic also flush the outbox before settlement.

The current selector supports neutral App/Derived provider bindings only (empty provider identity, epoch zero). Any otherwise eligible non-neutral binding in the requested fence/generation scope refuses `invalid_target` with reason `non_neutral_provider_scope`, rather than silently choosing another candidate. Manual parts bindings retain existing by-ID status/result/currentness APIs; no live-epoch callback is added.

### 9.6 The module host

`App` and kernels with their own adapters compose the same loader. For an owned adapter:

1. Construct `parts::Modules` from `ModulesConfig` and attach it to the core adapter. Each module's environment lives under `<root>/state/<module>/`. Pass the state root with `ModulesConfig::state_root` unless `Setup::graphs` follows App's layout, `<root>/state/<kernel>/<instance>/graphs`. Other layouts without a state root refuse with `state_root_required`.
2. Start the owner with the attached adapter. A wrapper forwards registry phases with `Modules::forward_phase` so declarations and endpoints publish together.
3. Call `Modules::start(owner_client)`. It enrolls the running owner, loads configured and remembered modules, and starts the directory watcher.
4. Bind the wire with `wire3::bind_with_credentials` and the host's resolver. Write the registry record with `Record::new(...).serving(incarnation)` at the mount's record path so `cardo ls` lists the kernel.
5. At shutdown, stop the wire and stop the module host from the kernel's main thread while the owner can still answer a program's registry contribution. Then stop the owner and remove the registry record.

Opt in with `ModulesConfig::modules_dir(path)` or `cardo serve DIR --modules-dir PATH`. Immediate non-hidden subdirectories holding a `module.json` (or a legacy `app.json`) load as own modules in name order. A subdirectory with neither is not a module: it has no status row, and is reported apart in `Modules::ignored()` (App's `kernel.status` `ignored: [{name, path, reason, fix}]`), with one `module.ignored` log line when it appears. A symlink in a module's tree refuses the module. The host waits for two matching tree fingerprints at least one second apart before applying a change. Fingerprints cover relative paths, sizes and modification times and skip dotfiles and `__pycache__`. A kernel can supply extra reserved interfaces and a pre-start policy. A policy can start, refuse or wait. Waiting candidates are reconsidered each second. The pre-start gate is where an embedding kernel refuses a module for its own reasons, such as an interpreter pin or a field in its manifest's `metadata`; it is the intended place for that, not a workaround. An embedder that lists its own module directories recognises one with `cardo_app::manifest_path(dir)`: it answers `module.json` when that file exists and `app.json` otherwise, so a directory is a module when the path it answers exists. Testing for `app.json` alone skips a module made by `cardo new`.

`module.json` is a closed manifest. The legacy `app.json` is read when no `module.json` exists. Use one manifest per module, and when it is in a modules directory, match its name to the directory. In discovery, handlers and command bindings from an own module use `<kernel>.<module>`. For a module discovered under `--modules-dir`, an `entry` program uses `<kernel>.<module>.entry.<entry>` with the dotted Python entry name, and a `programs/*.py` program uses `<kernel>.<module>.<stem>`. Programs loaded elsewhere use `<module>` as the provider prefix. The entry runs from the module root and a change to any Python source in the tree restarts it. The host stops a program before starting its replacement.

Program contributions decide which program serves each operation. A declaration from an interface file governs that operation on every contribution. In `implements`, a program operation can set `{"program":{"deadline_ms":5000}}`, up to 30000 ms. The deadline covers time in the queue as well as the call. Refusals before send and refusals of reads report `effect: none` where the effect is given. A write timeout or interruption after a call may have reached the child reports `effect: unknown`. A static refusal waits for a tree change. A program that crashes keeps retrying with backoff. `Modules::status()` reports the current error and retains the last exit across restarts. The kernel log records module load, refusal, exit, restart and kill transitions.

The host writes one JSON configuration line to the program's stdin at launch.

| Field | Meaning |
|---|---|
| `socket` | Kernel socket path, or null when absent. |
| `credential` | Opaque credential for this process start and socket. See [wire v3 §1.2](cardo-wire-v3.md#12-module-credentials). |
| `identity` | Manifest identity with the name at `config["identity"]["module"]` and the metadata object at `config["identity"]["metadata"]`. |
| `mount` | Kernel's mount name. |
| `dir` | Module root path. |
| `directory` | Module name. |
| `program` | Program file stem, or `entry:<entry>` for the manifest entry. |
| `ledgers` | An object with the ledger service's `socket` and the module name in `directory`. |
| `app` | Owning kernel name for an own module, or null for a portable module. |
| `definitions` | Interface declarations keyed by operation name. |
| `reserved` | Reserved interface names. |

There is no request-log hook. The runtime's structured `rpc.request` line has `listener`, `op`, `outcome`, `durationMs`, `client` and `caller`, plus `suppressed` for sampled successes when applicable. For a resolved module credential, `caller` is `module:<name>` and `module` is the manifest name. Logs and status omit the credential.

## 10. Protocol version

**Amended (Lance agreed 2026-11-15):** the one-collective-rev ruling (`docs/decisions.md` §5.4) is replaced. Kernels are separate processes, so the wire is the contract between them, and library revs float.

- Discovery and the registry record carry `protocol: {major, minor}`. The current implementation is 3.10; the original baseline is 3.0.
- 3.0 froze at `protocol-3.0` (`c363992`). Subsequent additive wire changes are minors; existing tags never move.
- **3.1:** optional module/provider and type `metadata`, provider `checks: [{name}]`, module support for type `validate` with named checks, and `check_missing` (§3.13–§3.15). Own-module naming and prepared checks are the corresponding Rust/loader openings; they introduce no separate request member. Full discovery carries metadata; the card points to it.
- **3.2:** optional top-level request `target`; declared non-base `args.target` remains an operation input (§5.8). CLI and Python clients use the top-level fence on 3.2+ and legacy placement for older kernels. Maintained derived resources and owner composition add Rust APIs without another wire minor (§9.2.2, §9.5.1).
- **3.3:** optional `graph.open.initial`, a complete native document admitted by the restore path (§9.1.1).
- **3.4:** optional map-schema `nullable_values`, including Python annotation inference and JSON Schema projection (§3.3.1).
- **3.5:** per-graph explicit-save persistence facts, save destination locks, optional `graph.save copy`, guarded `graph.close` and same-id `graph.open replace` (wire v3 §8.1).
- **3.6:** optional existing whole-graph outer fence binds save/save-as/copy to observed state at owner execution; unfenced behavior and P2 fenced refusal remain unchanged (wire v3 §8.2).
- **3.7:** optional same-state `history: {undo_depth, redo_depth}` on `graph.inspect`, each `resync` graph, native graph readbacks and module graph snapshots (Python `graph.history`, `None` when unavailable); retained counts under the existing history policy, no ownership or reservation, undo/redo admission unchanged (wire v3 §6.1). Module author: `graph.history` in any graph handler. Users: every attached editor before its first receipt; Arris folds, direction/lane choice and measured fix/search first.
- **3.8:** optional operation `errors: [{code, description}]`, and the refusal codes of interfaces and command bindings: `operation_unimplemented`, `command_template_invalid`, `command_var_unknown`, `command_executable_relative`, `command_graph_operation`, `definition_mismatch`, `command_output_invalid`, `command_failed` (§3.5.1). Module author: operations defined as data in `interfaces/*.json` and implemented by an executable through `implements`, changed on a running kernel. Users: signal-pipeline's own modules (its T-14127); any portable module whose implementation is an executable.
- **3.9:** optional request `credential` and the refusal `credential_unknown` ([wire v3 §1.2](cardo-wire-v3.md#12-module-credentials)). Module processes can call their kernel's socket with the manifest identity assigned to that start.
- **3.10:** optional `modules` and `modules_failed` in `kernel.status`, and `modules` in the registry record it returns. The rows have the shape of `dirs` and `dirs_failed`, but the split differs: a module whose last hot edit was refused while its previous version still serves stays under `modules`, with its serving state and `refused_edit: {code, message, violations, at}`, and `modules_failed` lists only refused modules that serve nothing. `dirs` and `dirs_failed` keep their split and stay until protocol 4 (§3.8, §4). No request member changes. Module author: status names the unit a module. Users: every client that reads `kernel.status`.
- A minor version adds: operations, optional fields, error codes. A client ignores what it does not know. A major version changes or removes.
- A minor request states what a module author gets and who else uses it (§0, ruled 2026-11-17). The next schema-nullability request gets one rule for every schema node, not a fourth spelling.
- The CLI and `cardo.mount` refuse a kernel whose major differs, with one line: which side is older and the command that moves it.
- Within one product, every cardo crate still names one rev, because the crates share types.
- Each product owns its conformance profile and fakes and runs cardo's shared suite at its pinned revision. Cardo owns the reference profiles.
- cardo tags a release per protocol minor. A product pins a tag.

## 11. What changes for each product

Each is that product's own spec and task, owned by its Mable seat. This spec fixes only what cardo requires of them. Every product moves to protocol 3, writes the registry record and passes the surface rules of §8. A product either **extends** (its `main` is `App…run()`, §9) or **embeds** (it keeps its lifecycle and composes `cardo_app::parts`, §9.4, and is graded on every policy it did not inherit). The table of dispositions, with confidence and owner seats, is `product-dispositions.md` in T-13535's artifact directory; it is provisional until the bypass study (§9.4) and each product's seat confirm.

- **Arris: extends.** Its own requests become declared operations with typed arguments; `history.undo` and its kin are dropped for the base operations; refusals take §6.2's shape; the revision shift goes. Layout, findings, fix and deliver become operations its kernel serves, so they are reachable without `arris_client`. Its serve registry, attach resolution and help index are replaced by §4 and §6. Boards stay Arris's: a board is an Arris graph of frames.
- **jobhunt: extends, first.** At about 150 lines it is the first conversion, straight after `cardo-app` (§14), because a real product is the test of the openings. Later a candidate to become a declared module.
- **The praesidium kernel and `prae`: extends.** `prae` stays: it is the platform's agent surface and carries identity and authority that the generic CLI does not.
- **Foundry: extends.** Today one process serves one socket per project; whether its projects become owners or instances is Foundry's call.
- **signal-pipeline: extends**, as a Rust binary; its projector is Rust, so it is not a declared module.
- **seraxis: splits.** `seraxis-kernel serve` extends. Its Unity plugin has no `main`, so it embeds through the parts.
- **HRC: embeds.** Its kernel is a side surface on a daemon that must keep serving when the kernel fails to start.
- **raspd (agent-spaces): embeds.** An observation surface inside the aspd daemon, off its request path.
- **Loggia: a viewer, and open.** It finds kernels from the registry of §4 as well as from its config. Its control-socket commands become unfenced operations on a mount of its own, replacing the separate control socket of the ecosystem contract §3.3. Loggia is Swift, so it cannot be an `App`; how it serves that mount is Loggia's spec, and nothing in this campaign depends on it.

## 12. Gates

One per claim of §0.1. Each is a script in the artifact directory of the task that proves it (§14), with its result beside it, run against the installed binaries. Each has a falsification run.

1. **Version skew.** CLI 3.1 against kernel 3.0 and the reverse both work; 3 against 2 refuses with the fix line. The skewed kernels are test fixtures.
2. **Growth.** Against the running reference kernel, in order: a module with one handler is loaded and its operation answers; it gains a type and a node of it is written; the type gains a required field under a raised `schema_version` with a migration, and the node is rewritten in one commit; it gains a `requirements.txt` and, after unload, install and load, a handler that imports the package answers; it gains a program whose operation answers; it is unloaded and loaded into a second reference kernel with its graph moved. Passes when the first kernel's pid never changes, every node written is readable at the end, and each operation's wire name is the same before and after the move. Falsified twice: the same type change with the version kept, and with the version raised and no migration, must each be refused with the node intact, and a file with an unannotated parameter must leave the old generation serving.
3. **One script, one step.** One `cardo run` script against the reference kernel adds two nodes and calls an operation that reads both, in one batch. Passes when the graph moved by exactly one revision with one receipt, one `undo` removes all of it, and what came back is only what the script printed. Falsified by the same script with a second call that refuses: the revision must not move.
4. **Joining.** Two reference kernels, where B declares a feed from A's ledger and an address field into A. A commit in A appears in B; B is killed and restarted in the middle of a run of commits and has skipped and repeated none; `cardo map` shows the feed edge and the address field; `check-addresses` on B counts its addresses to A; `resolve` follows an address from B to A's node, and to a node under a named owner of the routed reference kernel. Falsified by removing that node in A: `check-addresses` must report it `dangling`.
5. **Arris through cardo.** Create, three edits, undo, deliver, using only `cardo arris:<stem> …`; then, on a board with two frames and no default, an edit to each frame by `@<owner>`, each in its own CLI invocation, and a command with no owner refused `owner_required`. Runs after Arris's conversion. The owner half also runs against cardo's routed reference kernel when the CLI lands, where two owners each hold a graph of the same name.
6. **A fresh agent.** An agent with only `cardo help` is asked to build a small tracker kernel from a module and file three records, and is then given a second, unfamiliar kernel and a task there. Passes when it does both, with no `cargo` invocation in its transcript and with the tokens it reads for the second kernel within that kernel's card budget plus one `describe`. Falsified by removing the base card.

Latency is recorded in each result and never gated.

The first conversion (jobhunt) is evidence, not a gate: its report records the lines of glue removed and every policy of §9.1 it got with no code of its own, and any opening it had to work around is a flaw in §9.2 to fix before the next conversion.

### 12.1 Product conformance profiles

A product can import the suite with its own profile and lifecycle, or pass
`wire_suite.py --profile PATH` for a profile file that exports `Profile(workdir)`.

Import `Profile, grade` from `conformance/embed_suite.py` in a pinned cardo checkout to grade `record`, `standard_ops`, `surface`, `log` and `reload`. The product profile supplies exact start/stop hooks, registry root, mount, socket, log destination, module `directory` capability, wire-stop capability, the cardo CLI and an optional failed-start hook. No `directory` reports reload `n/a`; absent failed-start support is an explicit untested subcheck. Run the wire suite separately.

Run the shared wire suite with the product's own profile for its held and keyed operations (`cardo-wire-v3.md` §16, §28). Missing required cases stay red/pending; an incomplete selection does not become aggregate conformance PASS.

## 13. Explicitly unsupported

An unfenced call runs to completion; a caller that gave up reads back. A handler
that must be cancellable is a Long, which has cancel and `call.cancel`.

- A product that keeps serving while its kernel is down (§9.2).
- Rust loaded into the stock `cardo serve` binary. A kernel that needs Rust builds its own binary on `cardo-app`.
- Python in the kernel process, or a language other than Python for programs.
- A migration that reads, creates or removes other nodes (§3.9), and any change to a saved graph's file format.
- Moving a ledger's rows between kernels (§3.11).
- A long operation that holds the write lane, and resuming a long call after the kernel restarts (§3.10, §3.12).
- An index of what points at a node across kernels, and a check of an address at commit (§7.1).
- A transaction that spans two graphs or two kernels, including a batch.
- The same `batch_timeout` outcome on two runs of one list, with the prefix cache or without it. The deadline is wall time (§5.7).
- A stage held open across requests. A queued batch (§5.7) is one request, and so is a dry run; the prefix cache of §5.7 is an optimisation a client cannot observe or rely on.
- A wire client committing raw edits on a type that only operations write, including edits a dry run answered.
- Authentication or authorization on the wire. Trust is the transport's.
- A central daemon, router or shared kernel for several kernels.
- Aliases between protocol 2 and 3, and feature flags.
- A card or help text written by hand.
- Per-operation capability scoping for handlers. Handlers are trusted local code (semantics R4).

### 13.1 Deferred, and known gaps

Deferred from this campaign, with no design change needed to add them later: `cardo stubs`, `cardo python`, `cardo <m> tools` and `cardo tools --code`.

Removed in r10, to be designed again if a case appears: a cardo supervisor of kernels (`supervise`, `up`, `down`); `cli` hints on operations; file content sent over the wire; numbered Python environments and pruning (an environment is now one per module, §3.7); `cardo dev`; `cardo.generate`.

Known gaps this version does not close, named so that nothing is built around them by accident:

- **Routed module composition.** Module-declared graphs, programs and feeds cannot yet load on a routed App. This is a known growth gap, not a permanently unsupported model. Types, handlers, operations and guides are App-shared. Serve the portable module with `cardo serve DIR` or load it into a single-owner App; own product packages require their product's composition.
- **Other nodes.** The registry, `cardo map` and a feed from another kernel see one node. Reaching a kernel on another node is the transport's job today.
- **Identity and authority.** The wire carries a `caller` and enforces nothing, so a kernel that must say who may do what carries that itself, as `prae` does. When a second kernel needs it, it becomes cardo's.

## 14. Campaign dependencies

This is the original campaign dependency plan, not current implementation status (the protocol-3.0 checkpoint is in Appendix B): steps that share no files and do not build on each other run side by side, and the campaign's tasks (P-01117) say which. Each task leaves `just check` and `just conformance` green, with protocol 2 still served until step 17.

1. Rename document to graph in the kept crates. Done.
2. The protocol 3 wire, as a fresh Rust module beside protocol 2.
3. `cardo-app`: lifecycle, openings, the registry record. cardo's two reference kernels move, and the bypass study is recorded (§9.4).
4. The first conversion: jobhunt, by its own seat (§11, §12).
5. The managed store opening.
6. The `cardo` CLI, core: addressing, the base verbs, fences, `stop` and `restart`, the protocol check. Gate 1, and the owner half of gate 5.
7. Discovery as the help: descriptions, examples, the map and file kinds, the refusal shape, the card, help search.
8. The CLI surface a kernel extends: generated subcommands, files, `apps` and `start`, `help`.
9. Python handlers from a module, for any kernel: `.dir(dir)` and the stock `cardo serve DIR`, `load` and `unload`, `@operation`, a handler process and an environment per module, the reload contract with calls in flight finishing, `cardo check`.
10. Long operations: a process per call, timeout, cancel, progress, `calls`. Built (T-13557): `cardo_app::calls`, `dir::long`, `Long`, and wire v3 §28.1; graded by `conformance/long_suite.py`.
11. Ledgers from a module.
12. Changing a type: the reload check, migrations, `graphs move`. Gate 2.
13. Live discovery for programs, in both directions.
14. Joints: the `address` kind, a feed from another kernel, `cardo map`, `resolve`, `check-addresses`. Gate 4.
15. Code mode. Gate 3.
16. Product conversions, Arris first. Gate 5. The tag `protocol-3.0` is cut at the first of them.
17. Retire protocol 2 from cardo and move product profiles out.
18. The declared module, finished: `rules.py`, `cardo new`. Gate 6.

## 15. Rulings this spec amends

| Ruling | Change | Agreed |
|---|---|---|
| `docs/decisions.md` §6: no application host | Applies only to products with in-process state | Lance, 2026-11-15 |
| `docs/decisions.md` §5.4: one collective cardo rev | Replaced by the protocol version and tagged releases (§10) | Lance, 2026-11-15 |
| Ecosystem contract §3.3: host verbs are not graph operations | Loggia's become unfenced operations on its mount | Lance, 2026-11-15 |
| Wire v2 §1: an owner may serve its own `document.inspect` | Removed (§8) | proposed here |
| Contract `cardo.wire-v2-owner-routing`: an owner is selected per connection with `owner.select` | In protocol 3 the owner is named on each request and `owner.select` is removed (§5.4). Protocol 2 kernels are unchanged. | proposed here |
| `docs/decisions.md`: cardo is a library each product embeds | A kernel extends cardo: cardo owns the lifecycle and the product fills openings, in its own binary and process (§9) | Lance, 2026-11-15 |
| Embedding guide §4: cardo never opens a product's database for writing | cardo opens the one database a product asks it to manage (§9.3) | Lance, 2026-11-15 |
| Semantics §12: automatic read recording is not built | Built for Python handlers (§3.3) | proposed here |
| The registry: a reload checks declarations only, never stored nodes, and never writes a node | A reload checks stored nodes of each changed type. It refuses a change they fail unless the type's `schema_version` is raised, and refuses a raised version that would strand nodes unless a declared migration rewrites them; the rewrite sets payload and `schema_version` with the new generation as one commit per graph (§3.9). Semantics §8.2, undo and the cold load are unchanged. | proposed here, r9, corrected r11 |
| Programs v1 §2: a call past its deadline kills and restarts the program, and a program runs one call at a time | Unchanged for short handlers. A long operation runs in a process of its own, and its timeout or cancel kills only that process (§3.10). A reload lets calls in flight finish (§3.6). | built, T-13557 and T-13566 |
| Embedding guide §4 and §9.3: a managed store is asked for with Rust migrations | A module that declares a ledger gets one (§3.11) | proposed here, r12 |
| Wire v3 §16: idempotency keys are held in memory for the life of the kernel | Kept in the managed store, so a stored outcome and an uncertain call are answered as such after a restart (§3.12) | proposed here, r12 |
| cardo-agent v1: the effect authority for agent tool calls | Not an opening. New kernels do effects as idempotent unfenced operations (§3.12); the crates stay for Arris and Foundry until their conversions | proposed here, r12 |
| Ecosystem contract: an address is ordinary payload | It is a declared schema kind that discovery lists; its value is still not checked against the other kernel at commit (§7.1) | built, T-13560 |
| Ingest v1 §5, §9: sources are a product's programs | cardo ships one source of its own, another kernel's ledger or query (§7.1) | built, T-13560 |

## Appendix A. Revision history

Historical rationale and review outcomes, not a second contract. Old section references in this appendix refer to the pre-consolidation document; current behavior is in §§0–15. Both appendices keep the vocabulary of their time (§1, RULED 2026-11-20): read "app" as kernel, "directory" as module, "extension" as provider and "verb" as operation where they name a unit or a callable; "lattice" and "latticework" there are the retired picture of cardo.

### Approval chronology (former status paragraph)

Protocol 3.5 completes explicit-save persistence authority, destination locks and guarded close, plus product-sized same-id replacement (wire v3 §8.1; approved T-13695 revision 1, EN-57162, contract record 0fcc0a0), built and tagged `protocol-3.5`; 3.6 and 3.7 followed (§10). Protocol 3.4 adds approved T-13680 revision1 nullable map values (final section below; contract record 85e6e18). Protocol 3.3 added approved T-13679 revision2 inline native initialization. Prior r30, 2026-11-16, approved by Daedalus (contract `cardo.lattice-v1`, record ce55912): a request's fence may sit at the top level of the envelope, so an app's operation may have an input named `target` (§38). Protocol 3.2. r29 proposed it for `graph` too and was rejected on one flaw, which r30 answers. r28, 2026-11-16, approved by Daedalus (contract `cardo.lattice-v1`, record ede9363): an app's own directories run in the environment the product ships (§37), on Lance's ruling of 2026-11-16. No wire change. r27, 2026-11-16, approved by Daedalus (contract `cardo.lattice-v1`, record f5f29f2): three openings found by Arris's provider-directory design (§36), which are protocol 3.1. r26 and everything before it is protocol 3.0, frozen at the tag `protocol-3.0` (c363992). r26, 2026-11-15, approved by Daedalus (contract `cardo.lattice-v1`, record db2ff59): a dry run of a batch (§32), with the corrections of §33 and §34 to r24 and r25, which he rejected. r23 (§31) records fixes inside the approved openings found by the product conversions and needed no review. r22, 2026-11-15, was approved by Daedalus (contract `cardo.lattice-v1`, record 9153c63): the caller reaches a handler, and where a multi-owner app keeps its graphs (§30). r21 was approved before it (record 187472b): two corrections found by the first builders (§29). r20 was approved before it (record ed2ef2c); r19 was rejected on one flaw, which r20 answers (§28). r19: r19 (§9.5, §27) writes the derived-work contract that r16 left as a known gap. r18 is approved by Daedalus (contract `cardo.lattice-v1`, record c5f13e5). r16 (§24) adds what the bypass study found the openings were missing; it was rejected on one flaw, which r17 answers (§25). r17 was rejected on one flaw of its own, which r18 answers (§26). r15 was approved by Daedalus (contract `cardo.lattice-v1`, record 696f6f9). r14 (§22) was rejected on one flaw, which r15 answers (§23). This is the canonical copy. r2 to r5 were approved by Daedalus (contract `cardo.lattice-v1`). r6 (§3.7, §5.6, the `check`, `dir`, `python`, `wait` and `follow` rows of §5.2) and r7 (§5.7, code mode) stand by Lance's ruling of 2026-11-15, which ended review. r8 is one consistency pass after a cold read, made on Lance's go-ahead of 2026-11-15: it removes contradictions between sections and adds the five changes listed in §16. r9 follows a review of the whole design against its goal (§17): it makes the directory the unit of growth (§3.8), adds a rule for changing a type (§3.9) and the joints between apps (§7.1), re-aims the gates and defers the periphery. r10 removes what version 1 has no case for, on Lance's ruling of 2026-11-15 (§18). r6 to r10 carry no Daedalus approval and the approval record does not cover them; r9 was submitted for review, r10 only removes text from it, and r11 answers the three flaws of that review (§19); Daedalus approved r11. r12 adds what an app needs to run work that takes minutes and to keep durable records without Rust (§20), and r13 answers the one flaw of its review (§21).

### A.r8 — former §16 (changed)

Five changes of substance, each mable's recommendation taken on Lance's go-ahead of 2026-11-15:

1. The product claims and gates are re-cut to six, in campaign order, and now cover code mode (§0.1, §12).
2. One small product, jobhunt, converts straight after `cardo-app`, before the CLI (§11, §14).
3. Top-level commands and base verbs are reserved, and a generated subcommand's name depends only on its own operation name (§3.1, §5.2, §5.5).
4. `cardo <mount> stop` and `restart`, with the built-in `kernel.stop` and a `start` member in the registry record (§4, §5.2).
5. One deadline for a whole queued batch (§5.7).

Consistency fixes: "instance" is a term, and an app has one or more (§1, §2, §4); an app directory is source only and all state is under the root (§3.1, §9.1); the registry record is written first and removed on a clean exit (§4, §9.1); the handler example describes its argument (§3.3); hot reload names what is watched and where `requirements.txt` is compared (§3.5); §11 follows the dispositions and names Loggia as open; §5 is in order and §5.2 lists every command; protocol 3.0 has a freeze point (§10); the build order is the campaign's (§14).

### A.r9 — former §17 (changed)

r9 came from one question: does this design give a lattice that apps grow on and that joins into a latticework? Through r8 it gave a uniform, operable app and cheap growth of behaviour, and it left out how data shape grows, where a new thing starts, and what joins apps. Lance's go-ahead of 2026-11-15 covers these changes:

1. The directory is the unit of growth: it has its own name, is loaded into a running app, and moves to another app or is served alone, unchanged (§1, §3.1, §3.8).
2. A rule for changing a type: free when no stored node fails, otherwise a declared migration applied with the reload as one commit (§3.5, §3.6, §3.9).
3. Joints between apps: the `address` schema kind, a feed from another app, `cardo map`, `resolve` and `check-addresses` (§7.1).
4. The gates are re-aimed: growth and joining are gated, hot add is folded into growth, and the two fresh-agent gates are one (§0.1, §12).
5. Deferred: stubs, `cardo python` and the tool definitions (§5.2, §5.7, §13.1). Identity and other nodes are named as known gaps.

### A.r10 — former §18 (removed)

Ruled by Lance, 2026-11-15, from mable's list of what version 1 has no case for:

1. `cardo supervise`, `up` and `down` (§2.1), and with them the `supervise` branch of `restart` (§4, §5.2).
2. The bytes form of file arguments, `file_bytes_max` and `file_too_large`; files are paths on one node (§5.5).
3. `cli` hints on operations (§5.5). Subcommands are generated from the schema alone.
4. Numbered Python environments and `deps prune`; an app has one environment, installed while it is stopped (§3.7).
5. `cardo dev`, `cardo <m> dir` (now in `status`), `.loads(false)`, the `previous_start` member of the start event, and `cardo.generate`.

Kept by the same ruling: the help search index and `discover {since}` (§6.1, §6.3), and all three of `watch`, `wait` and `follow`.

### A.r11 — former §19 (changed)

The three flaws of Daedalus's review of r10 (ruling of 2026-11-15, thread T-13535), each accepted:

1. **An address could not name an owner.** The address value, a feed's app source and `graphs move` now carry the optional `owner` of §5.4, required where a request to that kernel would require it (§1, §3.8, §5.2, §7.1, gate 4).
2. **The migration contract promised transitions core does not make.** A change stored nodes fail must now raise the type's `schema_version`, and a migration rewrites payload and version together. Unavailable content after an undo and at a cold start then follows from semantics §8.2 as written, and the cold load is not changed (§3.5, §3.6, §3.9, §15, gate 2).
3. **`cardo map` could not know where an address points.** It now shows feed edges, which declarations name, and the address fields an app declares; destinations are node data and are reported by `check-addresses` (§5.2, §7.1, gate 4).

### A.r12 — former §20 (added)

From a pressure test (Lance, 2026-11-15): could an app start as a small core and build the rest of itself as directories it loads while running, when its work is long-running calls to the outside? The growth half held. Four things were missing, and none is specific to one app:

1. **Long operations** (§3.10): a declared timeout, a process per call, cancel, progress, and a held reply.
2. **Calls in flight finish across a reload** (§3.6), so a handler is not cut off by a reload it causes.
3. **Ledgers from a directory** (§3.11): durable append and follow without Rust.
4. **An effect is an operation** (§3.12): unfenced, idempotent when it must be, recorded in a ledger. `cardo-agent` is not an opening.

Also `app.tools()` (§7), the library half of the deferred tool-definition verb. No gate is added: each is graded by a conformance class with a break mode, in the task that builds it (§14 steps 9 to 11). No app is added to the campaign.

### A.r13 — former §21 (changed)

The one flaw of Daedalus's review of r12 (ruling of 2026-11-15, thread T-13535), accepted: r12 told a short unfenced handler to append to a ledger and then call a write operation, and a short handler that calls its own app waits on the one handler process it is occupying. Now a short handler never calls its own app and is refused `reentrant_call` if it tries, and an operation that must both append and write is a long operation or a program, each in a process of its own (§3.3, §3.10, §3.11). From the same review's commentary: §3.12 and §15 now say that keeping idempotency keys in the managed store is new, not as built.

### A.r14 — former §22 (changed)

From a cold read of r13 end to end, the first since r7. Three rulings by Lance (2026-11-15) and a set of places where §3.8 to §3.12 had not been checked against each other.

Ruled:

1. **One environment and one handler process per directory** (§3.2, §3.3, §3.5, §3.6, §3.7, §3.8, §3.10, §4, §5.2, §9.1, gate 2). r10's one environment per app was written when an app was one directory. With several, two directories' installs overwrote each other, and a directory that needed a package could only be loaded by stopping the app, which broke the growth claim. Now the environment is the directory's, installing it needs only that directory unloaded, and a failed install or a bad import costs one directory and not the app.
2. **`cardo serve DIR` is built with directory loading**, at step 9 and not last, so the no-Rust path is under test from then on. `rules.py`, `cardo new` and gate 6 stay last (§14).
3. **Step 9 is three steps**: directory loading, long operations, ledgers (§14).

Made consistent:

4. `unload` says what happens to calls in flight, long calls, programs, feeds and ledgers (§3.8).
5. A write handler in flight across a reload finishes and is then refused `registry_generation_moved`; only unfenced and read calls return their result (§3.6).
6. Graph names are not prefixed, so `cardo new` names the first graph after the directory, and the examples follow (§3.1, §4, §6.3, §7.1).
7. A move carries graphs only (what a graph holds is corrected in §23), in the order unload, move, load, and `graphs move` works on a mount that is not live (§0.1, §3.8).
8. Rules belong to graphs: a directory's `rules.py` runs for the graphs it lists (§3.4).
9. A migration's result is checked by the graph's rules before it is applied, and a migration runs whenever a graph is opened, not only at a cold start (§3.9).
10. A program's provider is `<directory>.<program>` (§7).
11. A directory may not be named after a base verb (§3.1).
12. `app.json` and `ledgers/` are watched, and a reload opens or starts what was added (§3.5).
13. A declared app may have an install record, which is what makes `restart` work for it (§5.5).
14. The registry record lists `dirs`; the vocabulary table's cells are in the right rows (§1, §4).

### A.r15 — former §23 (changed)

The one flaw of Daedalus's review of r14 (ruling of 2026-11-15, thread T-13535), accepted: r14 said the cursors of feeds stay in the old instance's store when a graph moves. A feed's checkpoint is a `cardo.ingest_cursor` node in its destination graph, committed with that graph's content, so it moves with the graph and could not be left behind without breaking ingest's content-and-cursor rule. §3.8 now says a graph moves whole, checkpoint included; only ledger rows and idempotency outcomes stay; and a feed in another app that read the moved directory's ledger is declared again against the new mount. From the same review's commentary: a `load` holds the install lock from its environment check until the record lists the directory (§3.7).

### A.r16 — former §24 (changed)

The bypass study (T-13564, `bypass-reasons.md`) read the adapters HRC, signal-pipeline, seraxis and Arris wrote in place of `CoreAdapter`. §9.4 says a reason the openings do not answer is a flaw in the openings; these are the reasons, and what each changed.

1. An embedder had to write its own dispatch to get Rust handlers. The parts now take the same openings as an `App`, never exit or take signals, return their start errors, and can start and stop more than once in a process (§9.4).
2. A product's own arguments had nowhere to go. An Arguments opening (§9.1, §9.2).
3. seraxis's handlers wait for its simulation loop. A Rust handler with no graph runs on its connection's thread, off the owner, and may block (§9.2). Not a held reply: the study showed blocking is enough.
4. Three products rewrote the cancelled and timed-out answers to say the work may still complete. `effect: none | unknown` on both (§3.10).
5. Tuning, a clock and the saved-format name were set on `CoreAdapter` and had no opening. Limits, Clock and Format (§9.2).
6. Arris keeps its window up when a handler panics. A handler's panic refuses that call and leaves the graph as it was (§9.1). Arris's quarantine of the document is not taken up.
7. The Executor opening has no contract. Named as a known gap, to be closed before Arris converts (§13.1).
8. Dispositions: signal-pipeline extends as a Rust binary; seraxis splits; HRC embedding and Arris extending are confirmed (§11).

### A.r17 — former §25 (changed)

The one flaw of Daedalus's review of r16 (ruling of 2026-11-15, thread T-13535), accepted: r16 promised that a panicked Rust handler leaves the graph as it was, and rested that on discarding the call's stage. But today's binding hands a handler `&mut Graph`, the live graph, so a handler could stage and commit through it and then panic, and nothing discarded afterwards would undo that commit. r17 closes it at the type: a Rust handler in `cardo-app` is given a read view of its graph and a way to take ids, with no `stage` or `commit`, and changes the graph only through the edits it returns (§9.2). cardo stages and commits those after the handler returns, so there is nothing to undo when it panics (§9.1). The old `OperationBinding` over `&mut Graph` stays inside `cardo-runtime` for cardo's own built-ins and is not what a product's handler is given.

From Arris's Mable seat, asked whether refusing without quarantine is enough (it is, on these conditions), all in §9.1 and §9.3:

1. Nothing of cardo's per-call state is ahead of the graph after a panicked call.
2. A panic in the product's `Rules` is treated as a panic in the handler.
3. `handler_panicked` carries the panic's message and source location.
4. A store write by a handler that then panics is rolled back or reported `effect: unknown`.

### A.r18 — former §26 (changed)

The one flaw of Daedalus's review of r17 (ruling of 2026-11-15, thread T-13535), accepted: r17 released a panicked call's idempotency claim without condition, while also allowing a store write by that call to stay committed. A repeat with the same key would then run the effect a second time, against §3.12 and the rule that a key is released only when no effect landed. r18 ties the claim to the effect (§9.1): it is released only when the effect is `none`, which cardo can say only for an operation on a graph whose call wrote nothing to the store or had its writes rolled back. Otherwise the effect is `unknown` and the claim is kept as uncertain, so a repeat answers `idempotency_uncertain` and runs nothing. An unfenced operation that panics is always in the second case. §9.3 says the same from the store's side.

### A.r19 — former §27 (changed)

r16 named the Executor opening's missing contract as a known gap. Arris's Mable seat, asked for the contract Arris needs, corrected the premise: Arris's derived work does not run through `WorkExecutor` at all but through `cardo-execution`'s evaluation service, started inside its session after each commit. r19 therefore adds a Derived work opening and §9.5, which makes that service part of `cardo-app`, and leaves `WorkExecutor` as a pass-through. The one rule that is new to the code as well as the spec: a job becomes `obsolete` at the commit that outdates it, in that commit's change set, and currentness is one field, the state, never computed on read. Arris computed it lazily and its GUI refetched an outdated job forever (Arris T-13552). It is built as a task of its own before Arris converts (gate 5). Arris's seat read the section before submission; the hook's signature, the product's own invalidation, job diagnostics and the single state field are its corrections.

### A.r20 — former §28 (changed)

The one flaw of Daedalus's review of r19 (ruling of 2026-11-15, thread T-13535), accepted: r19 wrote a job's binding as graph, revision, registry generation and context, and left close and open out of what makes a job obsolete. A graph closed and replaced by another of the same name at the same revision would then share a binding with the old one, and an old job could be joined or succeed for the wrong contents. r20 binds to the whole fence, session included, which is what `cardo-execution` already does and what r19 wrongly shortened, and adds close, open and load to the events that make jobs obsolete (§9.5). From the same review's open question: an older payload is released only by a newer success for the same graph and context.

### A.r21 — former §29 (changed)

Two corrections from the first people to build on r20.

1. **Writes at current** (§9.2). jobhunt's conversion found seven operations that write its graph with no fence from the caller: the nightly harvest records what it observed, and nothing it read beforehand matters. Protocol 2 served these through the wire's `current` map, and protocol 3's wire honours the same map, but `cardo-app` offered it only to an app with several owners. r21 makes it an opening for every app. It adds no wire behaviour: the app, never the client, decides which operations commit at current.
2. **Retention of derived results** (§9.5). r20 said a late result is kept and readable with `allow_stale`. That was loose wording carried from Arris's seat, who corrected it: `cardo-execution` releases a payload when its job becomes obsolete, and Arris depends on that, since a drag outdates every job before it finishes. The only payload kept is one a product invalidation asks to keep for inspection. §9.5 now says what the crate does.

### A.r22 — former §30 (changed)

1. **The caller reaches a handler** (§3.3, §9.2). The praesidium kernel's seat, planning its move to this design, found no route for the caller it admits to reach a program's handler: with the input schema taken from the signature, a `caller` parameter would be published as something any client can pass. r22 gives every handler a `ctx.caller` outside the schema, and gives a host a Caller opening to set it. cardo still enforces nothing with it; §13.1's known gap on identity and authority stands.
2. **Where a multi-owner app keeps its graphs** (§9.1). §3.8 requires `graphs move` to work while a kernel is down, and §9.1 named a graph path only for an app with one owner. Found by the task that builds `graphs move`.


### A.r23 — former §31 (changed)

1. Product refusals carry an optional JSON object of details beside `violations`.
   `violations` is reserved; supplying it or a non-object is a programming error
   reported when constructing the refusal. Rust `Failure::with_details` and Python
   `Refusal(..., details=None)` share this contract, including long calls.
2. A graph may be app-written: wire writes, undo and redo refuse `graph_read_only`
   with a fix explaining that the app writes it itself. In-process writes remain
   admitted. This is independent of rebuildable ingest-only graphs, whose existing
   `projection_read_only` rule remains. Status and the card disclose this policy.
3. The current opening takes the operation and the request's optional graph;
   returning a graph commits there and returning None refuses as before.
4. `parts::Record::new` fills the build revision, protocol, process id and start
   time; App uses it too. Embedders supply their own identity, paths, graphs,
   directories and start provenance, and can record starting, serving or failure.
   `cardo_app::REVISION` exports the same revision.
5. An embedder can disable wire stop with its own fix. `kernel.stop` then refuses
   `stop_unsupported`; status reports support and the fix. Default stop is unchanged.

Clarification (T-13699): item 1 holds for a Rust graph handler too. Its
`core::Refusal::InvalidCandidate` carries optional evidence, set with
`Refusal::with_details` and stored as a validated, immutable `RefusalDetails`.
A Rust graph refusal reserves three top-level keys: `violations`, generated
from the refusal's violations; `effect`, cardo's settlement authority; and
`__cardo_output_violations`, cardo's private output-schema channel. A non-object
root, a reserved key, or evidence on another variant panics at construction.
The wire answers the evidence as `details`, with the generated `violations`
added. Nested values are not inspected, and the fix stays a string. Existing
directory, `Failure` and Long conversions, admission and effect ordering are
unchanged. No protocol minor.

### A.r24 — former §32 (changed)

One addition, from Arris's conversion plan.

**A dry run of a batch** (§5.7, §13). Arris's authoring API is a client-side transaction the author reads as they go: each verb answers at once with the id it minted, a layout report or a refusal's fix, and the author's next line depends on it; the whole block commits once, as one revision and one undo step. A queued batch cannot express that, because its results exist only after the block. Splitting the block into several commits would give several revisions, several undo steps and an evaluation at each. Every Arris recipe and agent skill is written the first way, so without this the conversion changes how every agent authors.

Arris asked for the kernel to accept the client's staged edits and to commit them at the end. r24 refuses that shape: it would make a wire client the author of raw edits on types only operations may write. r24 instead adds `dry_run: true` to `graph.batch`: the client carries calls, never edits, and replays them. That needs handlers to be functions of the candidate and their arguments, which they already are in every app built so far, and r24 writes the rule down. A prefix cache keeps replay from re-running a slow call at every step; it is specified so that no client can depend on it.

What this is not: the stage held open that was removed on 2026-09-25. The kernel keeps no transaction, holds no lane between requests, and a kernel that drops its cache at any moment answers the same.

Gates: (1) a dry run of calls A, B, C answers the same `results` as the committed batch does, changes nothing (same fence, same query rows, no receipt, no event), and its `changed` equals the difference the commit then makes; (2) a dry run that would refuse answers the refusal the commit would, with the same `details.call`; (3) with the cache, a sequence of growing dry runs then the commit calls each handler once per new call (counted by the handler), and answers the same `results`, `changed` and refusals as the same sequence with the cache disabled; (4) a commit to the graph from another connection between two dry runs makes the second refuse `stale_revision`, cache or no cache; (5) (r25) a dry run that upserts a new node, then `ids.provision` reserving the id it minted, then the same dry run again: the kernel does not resume from the kept candidate (the handler is called again), and the answer equals a cache-disabled run's; (6) (r26, as built in T-13599) the charge is real: with a small bound, a dry run of [A] where A takes most of the bound succeeds and is kept; a dry run of [A, B] then resumes, B alone fits the bound, and the request refuses `batch_timeout` because the kept time plus B passes it, with A's handler called once across both. A refused dry run keeps nothing. No gate compares a timeout outcome between a cached run and a replay.

### A.r25 — former §33 (changed)

Two corrections to r24's prefix cache, from Daedalus's rejection of it (EN-54843 on T-13535). The dry run itself and the call-list replay are unchanged.

1. **The cache did not track id allocation** (his F1). A candidate copies the graph's issued ids, and an upsert mints from them. `ids.provision` changes that state without moving the revision, so r24's kept candidate could hold `T-1` where a fresh candidate, after someone provisioned `T-1`, would mint `T-2`; committing from the kept one would reach `id_reissued`. r25 drops the cache on `ids.provision` for that graph, and states the general rule: the cache is dropped by anything that changes what a fresh candidate would be. Gate 5. r25 also says plainly what no cache rule can fix: an id cardo mints in a dry run is not promised at the commit across an interleaved provisioning, so a client that needs the id passes it in.
2. **A hit changed deadline admission** (his F2). r24 kept one deadline per request and ran only the new calls on a hit, so sixteen two-second calls could succeed one at a time with the cache and refuse `batch_timeout` on a replay without it. r25 makes the kept candidate carry the time its calls took and charges it against the deadline of a request that resumes from it. The bound on a list is then the same as for the queued batch of the same calls, cache or no cache. Gate 6. r24's "answer identically" is restated as the same results, changed nodes and refusals; timings are not part of the answer.

### A.r26 — former §34 (changed)

One correction to r25, from Daedalus's second rejection (EN-54866 on T-13535). His F1 was resolved by r25 and is unchanged.

**r25 claimed too much about the deadline** (his F2, remaining). r25 said that charging a kept candidate's time against the deadline means dropping the cache never turns a success into a refusal. That is false, and no rule can make it true: the deadline is wall time, a replayed prefix can take 28 seconds where it took 20 before, and the list then refuses where the cached run succeeded. The same is true of two replays with no cache at all. r26 withdraws the claim instead of adding mechanism. It keeps the charging rule for what it does give (the bound applies to the whole list, so a cache cannot let a list run past it), says outright that `batch_timeout` is not a repeatable outcome, excludes it from the equivalence a hit and a replay are promised, replaces gate 6 with one that tests the charge alone, and lists the repeatable timeout under §13 as unsupported.

Not adopted: a deterministic deadline (counting handler work instead of wall time, or replaying recorded durations). It would be a second clock for one feature, and a client near the deadline has the same remedy either way: a shorter block.

### A.r27–r30 — former §§36–38

r27 added product own-directory identity, metadata and named value checks (protocol 3.1; approved record `f5f29f2`, T-13611). The current contracts are §3.13–§3.15. Its installed acceptance's four cases are own identity, cross-provider metadata across reload/unload, type checks, and host-prepared checks (T-13611 artifact directory).

r28 changed own directories to the product installer's shipped environment on Lance's 2026-11-16 ruling (record `ede9363`, T-13651). The contract is §3.7.1; its installed gates cover a fresh root and absent/different requirements records.

r29 proposed moving both graph and target to the envelope and was rejected. r30 kept graph in args and moved only the fence target, preserving built-ins and legacy clients (record `ce55912`, T-13654). The contract is §5.8; acceptance covers a declared target input through raw wire, CLI, Python and both batch forms, plus legacy/built-in placement and duplicate-fence refusal.

T-13595's refusal, channel-close and feed-health corrections are in §6.2 and §9.2.1. T-13602 and T-13605's generated authoring help and presentation are in §6.4. T-13667's maintained derivation and owner composition are in §9.5.1 and §9.2.2 (approved revision4 `5a3b9f8147f88844b218ef5d7aa9ba02ed0dea60`, write-failure amendment `94aea79e4fbfc6387fb2134200e701d10d0a9afe`). They do not change protocol 3.2.

Protocol 3.3 added inline initialization (T-13679 revision2); protocol 3.4 added nullable map values (T-13680 revision1, record `85e6e18`). See §9.1.1 and §3.3.1. Each immutable minor tag is cut after independent installed grading; `protocol-3.3` remains at `f2ecc35`.

## Appendix B. Gates as run at protocol-3.0 (former §35)

Recorded 2026-11-15 by mable. Protocol 3.0 freezes at the tag `protocol-3.0` (§10), cut on the commit that carries this section; `lattice-v1` names the same commit, because that is the name the product seats were given. From here an addition to the wire is a minor.

| Gate | Result | Where the evidence is |
|---|---|---|
| 1. The CLI core | PASS | T-13539 |
| 2. Changing a type | PASS | T-13559 |
| 3. Code mode | PASS | T-13547 |
| 4. Joining | PASS | T-13560 |
| 5. Arris through cardo | passed 2026-11-18, 16/16, run by mable@cardo on the installed Arris (99c8930d, protocol 3 only) at cardo a17f60f (lattice-v1.1): create, three edits, undo, save and deliver through `cardo arris:g5 …` alone, then a board with frames and no default, an edit to each frame by `@a` and `@b` in its own invocation, and an ownerless command refused `owner_required` with every owner in the fix | `/Users/lherron/praesidium/var/wrkq-artifacts/T-13544/gate5/gate5.sh`, `gate5.result.txt` |
| 6. A fresh agent | PASS on its second run, after the first run's findings were fixed (T-13602); falsification red on the reading criterion | T-13601, T-13603, T-13604 |

Converted at the tag, by each product seat's own report: jobhunt, signal-pipeline, seraxis (serve and Unity plugin), raspd on three nodes, HRC on three nodes. Not converted: Arris, Foundry, the praesidium kernel (which moves at this tag). Protocol 2 is still served and is retired by T-13544 when they are across.

Afterwards: the praesidium kernel and Foundry moved at `lattice-v1.2` (`6cf2d01`), Arris at `lattice-v1.1` (`a17f60f`), and Loggia went protocol-3 only; protocol 2 was retired from cardo at `151f93f` (T-13544, 2026-11-19).

Built after r22 and inside this tag: the conversion fixes of §31 (T-13595), the embedder conformance suite (T-13596), the batch dry run of §32 to §34 (T-13599), the author help (T-13602).
