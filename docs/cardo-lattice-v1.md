# cardo lattice v1: kernel composition, runtime discovery and developer tools

This is the reference for kernels, modules, discovery and the developer tools. "Lattice" is only the name of this file and of the release tags (`lattice-v1.*`); [`decisions.md`](decisions.md) says why. [`cardo-core-semantics-v1.md`](cardo-core-semantics-v1.md) governs graphs: fences, stage and commit, history, receipts and persistence. The wire contract is [`cardo-wire-v3.md`](cardo-wire-v3.md). [`cardo-app-guide.md`](cardo-app-guide.md) teaches how to write a module or a Rust kernel.

## 0. What this is for

A change to cardo is judged against three goals:

1. **Agent-native.** An agent learns and operates any cardo kernel from the kernel's own discovery, without reading the product's source.
2. **Easily mounted.** Standing up a new kernel does not require a Rust crate.
3. **Shared base.** Kernels share the same base operations and declarations at the wire. Each mount adds its own types and operations.

Each product owns its command line. The `cardo` binary is a developer tool for live kernels, module authoring and conformance. A product's operators use the product's CLI (§5.3).

A kernel is not designed whole and then mounted. It starts as one type or one handler in a module and is operable at once. It gains operations, rules, programs and, if it needs them, Rust, without being remounted or relearned. The module is the unit of that growth (§3.8), and kernels are joined by declarations (§7.1).

A proposal that adds an opening, an API or a wire member states two things before review:

- **What a module author gets.** It names the Python handler, module declaration or CLI path that reaches the same capability. If the change has none, it says why and names the follow-up. A capability that only Rust can reach is the exception, and the proposal argues for it.
- **Who else uses it.** It names a second product or use case. If there is none, the proposal marks the change product-sized, and the smallest shape that serves the one product wins over a general mechanism.

### 0.1 The product claims

Each claim has a gate in §12, and nothing else in this spec does. Claim 5 was withdrawn, and the other numbers stay because they are cited.

| Claim | What it says |
|---|---|
| 1 | **Version skew.** A `cardo` CLI and a kernel one minor protocol version apart work together. A major version apart, they refuse with one line that says which side to move. |
| 2 | **Growth.** Something starts as one handler in a module loaded into a running kernel, gains a type, changes that type, gains a program, and moves to another kernel. Its graphs stay intact and its operations keep their names throughout. |
| 3 | **One script, one step.** An agent makes a change of several operations to a kernel in one script and one step: one commit, and only what the script prints comes back. |
| 4 | **Joining.** One kernel follows another through declarations alone: a feed from the other's ledger and a reference to the other's nodes. Both are visible from the CLI and neither needs product code. |
| 6 | **A fresh agent.** An agent that has never seen cardo stands up a new kernel from a module, with no Rust and no build. It then operates a second, unfamiliar kernel over the wire from that kernel's card and declarations. |

## 1. Vocabulary

cardo is a kernel and kernel modules. These words mean the same thing in every cardo document.

| Term | Meaning |
|---|---|
| **kernel** | What a product builds on cardo and an operator addresses: one named composition of declarations and handlers from modules, Rust or both. It runs as one or more instances. |
| **instance** | One running copy of a kernel: one process, with its own socket, lock and saved state. A kernel that runs once has one unnamed instance. One that runs several names each, as in `editor:draft`. |
| **mount** | The name an operator addresses: `<kernel>` for a kernel's only instance, `<kernel>:<instance>` otherwise. A CLI or a viewer binds it to a live kernel socket. |
| **module** | The unit that loads, reloads and unloads live: types, interfaces, handlers, checks, rules, guides and programs under one name (§3.1, §3.8). It is loaded into a running kernel, or served alone as a kernel of the same name; its operations and types keep their names either way. Its files live in a directory, and its manifest is `module.json`. |
| **own module** | A module that ships with one product's kernel, listed by that kernel's Rust or found in its modules directory (§9.6). It may declare names under the kernel's name, its provider is `<kernel>.<module>`, and it is not portable (§3.13). |
| **extend** | What a product's kernel does to cardo: cardo runs the lifecycle and the kernel fills openings (§9). |
| **opening** | A named place where a kernel or a module puts its own code or declarations (§9.2). |
| **service** | The opening for a product's own threads. |
| **graph** | A set of typed nodes joined by declared references, under one fence. |
| **node**, **type**, **hierarchy**, **fence**, **receipt**, **revision**, **generation** | Defined in [`cardo-core-semantics-v1.md`](cardo-core-semantics-v1.md). |
| **interface** | A file of operation definitions in a module: names, schemas, descriptions, examples and errors. It is data, with no code. The first part of an operation's name (`notes` in `notes.archive`) is its interface. |
| **operation** | One callable thing that an interface or a provider declares. "Verb" names only a position in a command line. |
| **handler** | The function behind one operation in a provider. |
| **provider** | A named implementer of operations. A module's handlers and command bindings are one provider, named after the module. Each program that declares operations is another, named `<module>.<program>` (§7). Within one kernel an operation has exactly one provider. |
| **built-in** | A provider compiled into the kernel binary: cardo's base operations, the lifecycle operations, a product's Rust. Changing its code needs a restart. |
| **program** | A module's long-running process, supervised by its kernel. It may serve handlers, validate, ingest, or run its own loop. |
| **rules** | A kernel's whole-graph validation, in Rust (`Rules`) or in a module's Python (§3.4). |
| **check** | A module's named predicate over one JSON value (§3.15). |
| **feed** | A declared link from a source to a graph through an ingest operation. The source may be another kernel (§7.1). |
| **ledger** | Append-only rows with a durable cursor (§3.11). |
| **address** | `{mount, owner?, graph, id}`, held in a field declared with the `address` schema kind. It names a node in another kernel (§7.1). |
| **owner** | One thread inside a kernel that owns a set of graphs. A kernel has one or several ([wire v3 §2](cardo-wire-v3.md)). Graph names are unique within an owner, not within a kernel. |
| **viewer** | A process that mounts kernels and draws them for a person. |
| **card** | The compact description of one kernel that an operator loads (§6.3). |
| **stdio protocol** | The JSON Lines exchange between a kernel and a provider's process. "Protocol" means this or the wire protocol (3.x), nothing else. |

"Host" is not a word for a kernel or a viewer. The **module host** is the part of cardo that loads modules (§9.6).

Some identifiers keep older words until protocol 4. Read them as follows:

| Identifier | Means |
|---|---|
| `cardo_app::App`, "app" in a name | kernel |
| `dir`, `dirs`, `directory` in a name | module. `.module()` and `.own_module()` are the current names of `.dir()` and `.own_dir()`. In `kernel.status`, `modules` and `modules_failed` stand beside `dirs` and `dirs_failed` (since wire 3.10). They differ in one case: a module whose last edit was refused while its earlier version serves stays in `modules`, with `refused_edit`, and is in `dirs_failed` but not in `modules_failed`. |
| "document" in a name, such as `document_id` | graph. Requests on the wire say `graph`. Rust and Python internals still use the old word, and so do the saved file (wire v3 §8), the fence in `result.settled` and some violation messages (wire v3 §34). |
| `app.json` | the manifest's earlier name. It is read when a module has no `module.json`. |

These terms belong to derived work (§9.5):

| Term | Meaning |
|---|---|
| **binding** | What one job answers: the graph's whole fence (its session included), the registry generation, the opaque context, and the provider's identity and epoch where there is one. Two starts join only when their whole bindings are equal. Such a binding is also called a job's **question**. |
| **neutral binding** | A binding with an empty provider identity and provider epoch zero, as `App` derived work uses. |
| **job authority** | The job table and its reducer, controlled by the owner. It is the only path that admits job state, retained results and public events. An executor finishing a job is not yet a public success. |
| **reducer**, **outbox** | The owner's path for job-state transitions, and its pending public events. Reads and completions flush those events before they settle. |
| **owner frame** | A capability that is active during one owner turn and tied to that owner's scope and thread. Reading live job state from another thread, from an expired frame or recursively is refused. |
| **resource witness** | An opaque, immutable value that preparation captures and observation later checks. cardo does not interpret the product's resources. |
| **read barrier** | The owner step that observes a job's resource witness before it answers a read that must be current, or publishes a success. A job that can't be verified becomes obsolete before the answer. |
| **captured job** | A job's full binding and shared result, captured while they were current. Holding one gives no right to read live job state later. |
| **activation bundle** | One pinned registry generation and its module processes, checked by every active owner before it is published. |

## 2. Process model

- **One instance is one kernel process**, with one socket and one single-instance lock. Instances crash, restart, reload and change cardo version independently. A module served alone (§3) is one instance, unless it is started with `--instance`.
- **One kernel serves many graphs.** A module served alone defines a kernel, not one graph.
- **Python runs in child processes.** The kernel spawns and supervises each one, and kills it on a missed deadline ([`cardo-programs-v1.md`](cardo-programs-v1.md)). A child can't corrupt kernel state: it proposes edits, and the kernel commits them.
- **The `cardo` CLI is a short-lived developer client.** It reads the kernel registry (§4), connects directly to the kernel's socket and exits.
- **A kernel with Rust runs in its own binary and process.** A product with in-process state, such as a window, a daemon or a game engine, builds a binary whose `main` runs a `cardo_app::App` (§9). cardo runs the lifecycle, and the product's code runs in the openings, in the same process. At the wire it looks like any other kernel.
- **cardo is not a platform process.** Nothing in this spec routes, brokers or proxies requests between kernels. A product with no in-process state needs no binary of its own: the generic kernel, `cardo serve DIR`, serves its module.

### 2.1 Staying up

`cardo serve DIR` and a kernel's own binary run in the foreground. Whatever started one keeps it running: launchd, systemd, a viewer or a product's own supervisor. cardo ships no supervisor of kernels.

`cardo serve DIR --once [--lock-wait SECONDS] -- COMMAND [ARG…]` serves the module for one command. It needs Unix.

- The command inherits the caller's stdin, stdout and stderr. The kernel's ready line goes to stderr, so stdout belongs to the command.
- The mount is live while the command runs, so the command can read a fence and write with it. A client that uses a non-default root needs `--root`.
- The invocation waits for the instance lock, up to 60 seconds by default. On timeout it exits 75 and reports the holder's PID from the registry when it is available. Overlapping callers take turns, each with its own kernel. A resident kernel can hold the lock until the wait expires.
- A refused start keeps the ordinary `serve` refusal and exit status.
- When the command exits, the kernel shuts down in the standard order (§9.1) and returns the command's status, or 128 plus the signal that killed it. SIGINT and SIGTERM sent to `serve --once` are forwarded to the command's process group, which is killed 250 ms later if it is still running.

A one-shot kernel supports work within one run. Clients use the ordinary wire, discovery and protocol version. It has no timers or programs between runs, no subscription, watch or stream that spans runs, no sharing or handoff, no idle exit and no start on demand by a client. A Rust kernel's binary uses its own foreground entry point.

## 3. The declared module

### 3.1 The module

```
my-module/
  module.json           name, version, graphs, feeds, limits
  types/*.json          node types, families, hierarchies
  interfaces/*.json     optional operation definitions as data (§3.5.1)
  operations/*.py       handlers, one or more per file (§3.3)
  checks/*.py           optional named value checks (§3.15)
  rules.py              optional whole-graph rules (§3.4)
  migrations/*.py       optional rewrites for a changed type (§3.9)
  programs/*.py         optional long-running programs (§7)
  ledgers/*.json        optional append-only ledgers (§3.11)
  guides/*.md           optional prose, served through discovery (§6.3)
  data/                 optional files that handlers read (§3.5.1)
  requirements.txt      optional third-party Python packages (§3.7)
```

`module.json` is a closed object: an unknown key is refused. Only `name` is required: lowercase letters, digits, `-` and `_`, starting with a letter. `protocol`, when given, is 3. A graph's `durability` is `per_commit`, the default, or `explicit_save`. An interpreter older than `python.minimum` refuses the load. The other fields are those below, and `limits`, `metadata` (§3.14), `implements` (§3.5.1) and `entry` (§9.6). The older manifest name `app.json` is read when there is no `module.json`; a module with both is refused `app_json_invalid`.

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

- **A file in `types/`** holds one node type, or `{node_types, node_families, hierarchies}`.
- **The directory is source only.** Everything a running instance writes (saved graphs, environments, logs) is under the root (§9.1). So a module can be checked in, copied, and served by several instances.
- **`name` is the module's name**, and every operation and type the module declares is named `<name>.<thing>`. A declaration under another prefix refuses the load. An own module may use other interfaces too (§3.5.1, §3.13).
- **Served alone**, `name` is also the kernel's name and the mount name of its only instance. **Loaded into another kernel**, it names that kernel's provider (§3.8).
- **A reserved name** (§5.2), `version` and `manifest` among them, refuses the start or load with `name_reserved`.
- **Graph names are not prefixed**, and two modules in one kernel may not list the same one (§3.8). So `cardo new` names a module's first graph after the module and not `main`.
- **A listed graph** is opened at start, and restored from the instance's state directory when its file exists. A client may also open a graph at run time with `graph.open`.

`cardo new DIR` creates a module: `module.json`, one generic item type, a `finish` handler with an example, and a `<name>-start` guide. An existing directory and an invalid or reserved name are refused before any file is overwritten. `cardo new --help` explains how to check, serve and operate the result.

### 3.2 What `cardo serve DIR` composes

The generic kernel is an `App` (§9) with no Rust opening filled. It has core edits, and one handler process for each module's Python (§3.7). It:

1. reads and checks the module, and refuses with one line per violation, in the shape of §6.2;
2. enables one provider, named after the module, from its declared types and operations;
3. opens the listed graphs;
4. marks its registry record `serving` (§4) and prints the ready line.

Every type a module declares admits the generic `node.*` operations, unless it sets `edits: "handlers_only"`. So a module with types and no Python is already operable: create, patch, link, remove, query, watch and undo.

### 3.3 Handlers

A handler is a Python function with a decorator. The decorator's arguments and the function's signature are the declaration:

```python
from cardo import operation, Graph

@operation("notes.archive", effect="write",
           example={"older_than_days": 30})
def archive(graph: Graph, older_than_days: int = 30) -> dict:
    """Archive every note older than the given number of days.

    :param older_than_days: Notes last changed more than this many days ago are archived.
    """
    old = graph.query("notes.note", where={"age_days": {"gt": older_than_days}})
    return graph.propose([{"patch": {"id": n.id, "set": {"archived": True}}} for n in old],
                         value={"archived": len(old)})
```

**Kinds of handler**

- **A write handler** receives a read-only snapshot and returns proposed edits, as a built-in provider's operation does (semantics §6.2). It may also return a value with no edits, or an explicit empty proposal. A write that proposes no edits commits nothing. Always pass `value=`: without it the answer is null, which no output schema admits, and the call is refused `output_schema`.
- **A read handler** (`effect="read"`) returns a value and proposes nothing.
- **An unfenced handler** (`graph=None` in the decorator) is addressed to the kernel and not to a graph. It may act outside cardo: call another system, or append to a ledger (§3.11). It proposes no edits.

**The input schema**

- Parameters and their annotations give the schema, the docstring gives the operation's description, and a `:param name:` line gives each parameter's description. A parameter with no annotation or no `:param` line refuses the load.
- A parameter default makes the field optional. Nullability is separate: `X | None` and `Optional[X]` publish X's schema and list the field in the input's `nullable`. An explicit null reaches Python as `None`. An omitted field uses the Python default. A default that is not JSON, such as a sentinel object, works but is not published. Discovery, `cardo check`, the clients and batches all use this one declaration.
- `inputs=` and `output=`, keyword-only, override inferred schemas. `inputs` maps parameter names to complete cardo schemas. `output` describes the returned value (`Proposal.value` for a write). For example, `inputs={"scores": {"kind": "array", "items": {"kind": "number", "description": "One score."}}}, output={"kind": "integer", "minimum": 0}`. A field left out of `inputs` keeps its inferred schema. Without `output`, the output is `{"kind": "json"}`, whatever the return annotation says. Programs' declarations accept both.
- An overridden parameter still needs a supported annotation and a `:param` line. The signature alone sets requiredness and top-level nullability, and the `:param` text replaces the override's top-level description. Everything nested in the override is kept as written.
- An override may narrow its annotation and may not contradict it. An annotation inferred as `json` permits any kind. Otherwise kinds must match, array items and map values are compared recursively, and enum values must be a subset of the annotation's `Literal` values. The kernel still validates the full schema and each value.
- An `inputs` that is not a mapping, an unknown or reserved parameter name, a schema that is not a dictionary, or a contradictory shape refuses the load with a fix.

**What a write's fence covers**

- The handler holds no write lane while it runs; only its commit does. So the graph may move before its proposal is staged, and the caller's fence decides what that means (`cardo-wire-v3.md` §5).
- **A whole-graph fence** holds until the commit. The proposal is staged under it, and any commit since refuses `stale_revision`. The checks on reads below don't apply, because an unmoved graph proves them.
- **A node-scoped fence, or a call that Rust code in the kernel's process makes at current,** commits under a node-scoped fence of what the handler read. Its reads are recorded for that, and joined to the caller's `reads`.
- **A collection read covers the whole type.** `graph.query(type, …)` and `graph.nodes(type)` in a write handler scan `type`, whatever the filter and whether or not rows came back. A query without a type scans every type. The proposal is refused `stale_read`, and nothing is written, if any node of a scanned type was created, removed, replaced, retyped or changed (a different `updated_revision`) between the handler's snapshot and the stage. A change outside the filter refuses too. A change to a type the handler didn't scan rebases.
- Only the two endpoints are compared, the snapshot and the graph at the stage. A node created and removed again in between is no change.
- Scans are internal to the handler's reply. They are not a wire read predicate, not part of a caller's fence, and not in the receipt. The kernel asks for them on each call (`record_scans`), and a handler process from an older cardo keeps point-read semantics. A `scans` that is present must be an object `{all, types}`; anything else, `null` included, refuses `worker_result_invalid`.
- Read handlers, operations with `fences: none` and writes that propose nothing are not checked again after they ran. Their work outside the graph has already happened, so a refusal would misreport it. Batches and dry runs have no scan check. A batch holds the write lane for its whole run.
- A proposal that waited for the lane across a reload is refused `registry_generation_moved` before it is decoded (§3.6).

**What a write may propose**

- Core edits (`set`, `patch`, `link`, `unlink`, `remove`, `upsert`, `remove_by_key`), or the kernel's own edits, never both. A mixed proposal refuses `edit_rejected`.
- The kernel's own edits go, as one ordered list, to the decoder that a Rust kernel gives `App::rules`. They are then staged under the same fence, origin and checks. Any loaded module may propose them; the decoder and the rules judge them. A kernel with no decoder refuses them as an unknown edit kind.

**How a handler runs**

- Each loaded module has one handler process of its own, started from that module's environment (§3.7). It runs one call at a time, under the call deadline, 3 seconds by default. The deadline includes time spent waiting behind another call. One module's slow or broken handler doesn't hold up another module's.
- A call that runs past the deadline answers `call_timeout`, its handler process is killed, and the next call starts a fresh one. A call that only waited too long also answers `call_timeout`, and nothing is killed. Work that takes longer is a long operation (§3.10).
- A handler keeps no kernel state between calls. State lives in a graph or in a ledger (§3.11).
- **A short handler never calls its own kernel**, in whichever module the called operation is. It occupies a handler process, and a call back into the kernel could come round to that process and only time out. It is given no client for its own mount, and a call made some other way is refused `reentrant_call` at once, with a fix that says to declare the operation long. A long operation and a program run in processes of their own, and call the kernel as any client does.
- **A handler may read who is calling.** A handler that takes a parameter named `ctx` finds the request's caller, as the kernel admitted it, in `ctx.caller`: the envelope's `caller` member, or what the kernel's Caller opening put there (§9.2). It is `None` when the request named none. `ctx` is never part of the published schema, so no client can pass it. cardo carries the caller and enforces nothing with it.

### 3.3.1 Nullable map values (protocol 3.4)

- A map schema may declare `nullable_values: true`. It is false by default and omitted when false. An entry whose value is `null` is then admitted and kept, distinct from an absent key. Every other entry still satisfies the map's `values` schema. Without the flag a null entry is refused.
- The map itself stays non-null, and so does `json`. An object's `nullable` is unchanged. A reference in a map value is still refused (`map_reference`). Array items, the root and unions have no nullability.
- `dict[str, Optional[X]]` and `dict[str, X | None]` publish `{"kind": "map", "values": X, "nullable_values": true}`. `dict[str, X]` publishes no flag.
- An explicit `inputs` schema must agree with a known annotation's value nullability, where absence means false. A mismatch refuses `incompatible_input_schema`. The values of `dict`, `Any` and `dict[str, Any]` are opaque and accept either.
- In the JSON Schema that clients and tools see, a nullable map has `additionalProperties: {anyOf: [<values>, {type: null}]}`.

### 3.4 Rules

`rules.py` may define `def validate(graph: Graph, changes: Changes) -> list[Violation]`. It judges the whole graph for every stage that changes it, and when the graph is loaded.

- **Input.** `Graph` is the full read-only candidate. `Changes` has `created`, `changed` and `deleted`, each a set of node ids. Rules also run when a saved graph is loaded, and there all three are empty.
- **Output.** `[]` accepts. Otherwise return `Violation(path, rule, message, fix)` objects or equivalent dictionaries. All four are strings, and `rule`, `message` and `fix` are not empty. A violation refuses the batch, and its rule becomes the refusal code.
- **Failures.** An exception refuses `rules_failed`, a deadline `rules_timeout`, and a malformed return `rules_contract`. Each names `rules.py` and carries a fix. None commits anything. After an exception the process keeps serving. A call that timed out while running is killed, and the next call starts the process again.
- **Where it runs.** In the module's handler process and in the write lane, under the provider-call bound. The bound includes time spent queued behind a handler.
- **Rules belong to graphs.** A module's `rules.py` runs for the graphs that module lists and for no others. A kernel's Rust rules run on every graph that has no `rules.py` of its own, and at a registry reload they run on every graph. A node of a module's type in some other graph is checked by that graph's rules, by its own type's schema, and by its type's check when the type declares one (§3.15).
- **With no rules**, from Python or Rust, a graph has schema and structural checks only.
- **Undo and redo** restore snapshots and run no rules.

Python rules cost one process round trip per commit. A kernel that needs faster rules fills the Rust rules opening (§9.2).

### 3.5 Hot modification

The kernel watches each loaded module: the manifest, `types/`, `interfaces/`, `operations/`, `checks/`, `migrations/`, `ledgers/`, `rules.py`, `requirements.txt`, `guides/` and, recursively, `data/`. On a change it loads the module's new declarations in a fresh handler process and issues one `registry.reload`. This is the hot level of the reload contract (§3.6).

- The watcher notices a change by each file's path, size and modification time (§9.6), and then compares the bytes of the hot files with what was last loaded. A reload that changes nothing is a no-op.
- A load that succeeds raises the generation. Stages in flight at the old generation refuse `registry_generation_moved`.
- A load that fails, or a reload the registry refuses, leaves the running generation serving. The module's programs are not restarted either. The refusal emits `registry.reloaded` with `outcome: refused` and the serving generation, is written to the kernel's log, and is returned by `cardo <mount> status` with a fix per violation.
- A graph, feed or ledger added to the module is opened, started or declared by that reload. A graph whose manifest entry changed is closed and opened again. One that is removed is closed, stopped or no longer declared, and what it saved is kept. Every hot reload restarts the module's feeds.
- A type whose schema changed is checked against the nodes that exist (§3.9). A change that no stored node fails is hot. A change that some nodes fail needs a raised `schema_version` and a migration, or the reload is refused.
- A change to a file in `programs/` is the warm level and restarts that program. A change to the manifest's metadata, to `implements` or to an interface definition restarts all of the module's programs, because each is started with them.
- A changed `requirements.txt` refuses the reload until its packages are in place (§3.7).
- `cardo <mount> reload` forces the same path.

### 3.5.1 Interfaces and command bindings (protocol 3.8)

A module can define operations as data and implement them by running an executable, with no Rust and no Python, and change them on a running kernel. This example is an own module (§3.13), because its interface is not its own name:

```
transcription/
  module.json                 "implements" binds an operation to a command
  interfaces/media.json       defines media.queue_episode
  data/pipeline.json          watched; a change raises the generation
```

**Interface files.** `interfaces/<interface>.json` is `{"operations": {"<rest>": {...}}}`. The file's stem is the interface and each key is the rest of the operation's name, so key `queue_episode` in `interfaces/media.json` defines `media.queue_episode`.

- A definition takes the fields of a provider's operation declaration (`OperationDeclaration`), with the same meanings and defaults, except `name`. It may add `errors: [{code, description}]`, the refusal codes the operation may return, which discovery lists on the operation. `fences` defaults to `graph`. `input` and `output` are required, or the load refuses `interface_invalid`.
- The file is closed at every level. An unknown key refuses the load `unknown_field`.
- A definition is its module provider's own declaration.
- Every operation an interface file defines is implemented in the same module, by a command binding, a Python handler or a program (§9.6). An operation with none of these refuses the load `operation_unimplemented`; in a module that has a program, the operation is left to the program and the load is not refused. One implemented twice refuses `duplicate_operation`, and so does one defined twice across a kernel's modules.

**Naming.** A portable module defines only the interface of its own name; a file for another refuses `foreign_prefix`. An own module (§3.13) may define any interface that is not reserved, and several own modules may share one. The same rule names an own module's Python handlers, types and checks.

These names are reserved, and refuse `name_reserved`:

- `cardo`;
- the first name part of every operation that the base provider or the kernel's lifecycle serves (`kernel`, `call`, `graph`, `node`, `registry` and the rest, computed from their declarations);
- every name in `cardo_app::RESERVED_NAMES`.

Only the interface is reserved, not the rest of a name: `notes.get` is allowed. A product's own Rust built-ins don't reserve their interface: `media.project` can stay in a kernel's Rust while its modules define other `media.*` operations.

**Command bindings.** `implements` in `module.json` maps an operation this module defines to its implementation. The `command` kind is below; the `program` kind only sets a deadline (§9.6).

```json
"implements": {
  "media.queue_episode": {"command": {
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

- `argv` is a non-empty list of strings. Nothing runs a shell and nothing is looked up on `PATH`. `argv[0]` is an absolute path or begins with a kernel variable, and is absolute after substitution, or the load refuses `command_executable_relative`.
- `{field}` names an input field. It is a whole element, and names a required, non-nullable `string`, `integer`, `number` or `enum` field. It renders as the string or the decimal form.
- `flags` maps a `boolean` field to a flag that is emitted when the field is true. `options` maps a scalar field to a flag and its value, emitted when the field is present and not null. Both may name nullable fields, and null omits them. A field may be in one of them, not both. They follow `argv`, flags then options, each in field-name order.
- `"stdin": "args"` writes the call's arguments to stdin as one JSON object and closes it. Use it for every other kind of field. The default, `none`, gives no stdin.
- **Kernel variables** are `{module}`, the module's directory, and whatever the kernel supplies: `App::command_var(name, value)` in Rust, or `cardo serve DIR --var NAME=VALUE` (repeatable) for the generic kernel. One may sit anywhere in an `argv` element, `cwd` or an `env` value, as in `"{module}/bin/tool"`. Every module the kernel loads sees them. A name that is neither an input field nor a supplied variable refuses `command_var_unknown`, and the refusal says how to supply it. `{{` and `}}` are literal braces.
- `ok_exit` and `refuse_exit` hold exit codes from 0 to 255.
- `cwd` defaults to `{module}` and must be absolute. On Windows a running command holds its `cwd`, and the module's directory can't be renamed until the command ends, so give a long-running command a `cwd` outside the module.
- `command_template_invalid` refuses a malformed brace, a field inside a larger element, a name that is both a field and a variable, a field of the wrong kind or requiredness, a missing or non-positive `timeout_s`, an exit code in both `ok_exit` and `refuse_exit`, an `implements` key that no interface file of the module defines, and a long definition that sets `timeout` (the binding's `timeout_s` is the timeout that discovery shows).
- A command implements only an operation with `fences: none`. Binding one that takes a graph refuses `command_graph_operation`. A command is given no snapshot and proposes no edits.

**A call.** Every command call is a tracked call, whether or not its operation is long. It is admitted against its module's `limits.long_calls`, announced by `call.started` and `call.ended`, and listed by `call.list`. `call.cancel`, its deadline (`timeout_s`) and unloading the module stop it. The child runs in `cwd`, in a process group of its own, with the kernel's environment plus `env`. A cancel, a timeout and the end of the call kill the whole group. `long` and `holds` keep their discovery meanings. A short definition's deadline is enforced and not published.

| The command | The caller gets |
|---|---|
| exits in `ok_exit` (default `[0]`) with exactly one JSON object on stdout | that object as the result, checked against the output schema |
| exits in `ok_exit` with anything else on stdout, or writes more than 16 MiB, which kills it | `command_output_invalid`, `effect: unknown` |
| exits in `refuse_exit` (default `[]`) with `{"error": {code, message, details?, effect?}}`, and `code` is listed in the definition's `errors` | that refusal, `effect: unknown` unless the command says `"effect": "none"` |
| exits in `refuse_exit` with any other stdout or an unlisted code | `command_output_invalid`, `effect: unknown` |
| exits with any other code, or dies by a signal | `command_failed`, with `details` of `exit_code` or `signal`, `stderr_tail` (the last 2048 bytes of stderr) and `effect: unknown` |
| passes `timeout_s`, or is cancelled | `call_timeout` or `call_cancelled`, `effect: unknown` |
| cannot be started | `command_failed`, `effect: none` |

An idempotency key is released according to the effect, as for every refusal (wire v3 §16). The kernel never repeats a command call.

**A Python handler for a defined operation.** `@operation("media.foo")` with only the name takes its whole declaration from the interface file. A field that the decorator does give must equal the definition's. The handler's signature must take every input field by keyword, by name or through `**kwargs`, and require no other. Otherwise the load refuses `definition_mismatch` and names the field. A handler with no definition may declare `errors=[...]` in its decorator.

**Hot.** `interfaces/*.json` and `implements` reload the module through one `registry.reload`. A change refused before the publish leaves the previous declarations serving. A command call in flight when its binding changes or goes runs to its end under the binding it started with.

**`data/`** is watched recursively, ignoring dotfiles and `__pycache__` and not following symlinks. Any change under it reloads the module and raises the generation, though no declaration changed. Handlers read it through the module's directory. Every in-process Rust provider worker, `App::feed` workers included, receives the new snapshot in `WorkerCall::registry` on each generation, and each generation wakes every ingest binding. The snapshot carries no change set: to detect an edit, compare the files' bytes with the bytes last loaded.

**Offline.** `cardo check DIR [--app NAME] [--var NAME=VALUE]...` checks interface files and bindings with the loader's code. A kernel variable other than `{module}` that no `--var` supplies is listed under `unresolved_vars` and not refused, and its executable is not resolved. A name that can't be a variable's, such as JSON written with single braces, adds a `hints` line that names the `{{` and `}}` escape.

**Not supported:** an input field inside a larger `argv` element; an object, array, map, json, reference or file argument in `argv`; progress, streaming output or partial results from a command; a definition implemented in another module or by a built-in; listing definitions that nothing implements; a provider read (§9.5) of a command-bound operation; and undoing a hot reload when a ledger's store write fails after the registry publish.

### 3.6 The reload contract, for every kernel

A change reaches a running kernel at one of three levels. Each looks the same to a client whatever the kernel, with or without Rust:

| Level | What changed | What happens | What a client sees |
|---|---|---|---|
| **Hot** | Declarations (types, interface files, `implements`), Python handlers, guides and `data/` in a loaded module | A fresh handler process and one `registry.reload` | The same pid and incarnation. `generation` rises, and stages at the old generation refuse `registry_generation_moved`. |
| **Warm** | A long-running program's file | The kernel stops that program and starts it again (programs v1 §2) | Its operations stay declared and answer `program_unavailable` until it is back. `generation` rises when it declares them again. |
| **Cold** | Rust: rules, Rust handlers, the kernel itself | The process is stopped, and its launcher starts it again | A new `incarnation`. Fences answer `stale_session`. Subscriptions end and are taken again (wire v3 §12). |

These rules hold at every level:

- **A failed change leaves the old thing serving.** A load that fails keeps the running generation. A program that fails to start keeps its operations declared and unavailable. A kernel that fails to start is not live, and its registry record says why.
- **One trigger.** The kernel watches what it loaded, and `cardo <mount> reload` (`kernel.reload`) forces the hot and warm paths. A cold change takes effect when the kernel is stopped, with `cardo <mount> stop` or through its supervisor, and started again by its launcher.
- **One report.** `cardo <mount> status` answers, for the last change at each level, when it happened, its outcome and a fix per violation (`changes` in `kernel.status`). A hot change also emits `registry.reloaded` and a warm one `program.restarted`, with the program's new pid and state, on the kernel's event stream. Each carries the generation. A client learns of a cold change from the new incarnation.
- **A cold failure is read from the registry record**, because there is no kernel to ask.
  - Only the holder of the single-instance lock writes the record. A start that doesn't get the lock writes nothing, says so on stderr and exits 75, so a duplicate start can't disturb a serving kernel's record.
  - With the lock held, the kernel opens its log and writes the record, with `state: "starting"`, before it does anything else. It rewrites it as `"serving"` at the ready line, or as `"failed"` with `failure: {at, code, message, fix, log}` when the start refuses.
  - `failure.log` is the path of the kernel's log. A kernel that stops on a failure while running leaves a `"failed"` record too.
  - A record that is still `"starting"` when its pid is gone is a start that died without reporting. Its `failure` is null.
  - `cardo <mount> status` on a mount that is not live prints the record's state and failure and exits 75. A failed cold start emits no event, since there is no stream.
  - A `"starting"` or `"failed"` record never routes a request.
- **A reload touches saved state only through a declared migration** (§3.9), in one commit per graph that is in the graph's history. No other reload writes a node. A cold start does not refuse for a node at a `schema_version` the kernel doesn't declare: the node is unavailable content (semantics §8.2), and `status` counts such nodes per type.
- **Every kernel gets this from `run`.** Python loaded through `.module(dir)` follows the contract with no product code. Python that a product starts some other way does not.
- **Calls in flight finish on a hot reload.** The old handler process finishes the call it is running, within its deadline, and exits. Calls that were still waiting behind it refuse `registry_generation_moved`. A long operation (§3.10) finishes on the code it started with. So a handler that writes a file the kernel watches is not cut off by the reload it causes.
- **A warm restart does not wait.** The program is given 2 seconds to exit, and its calls in flight answer `program_unavailable`, with `effect: unknown` for a write that had been sent to it.
- **Finishing is not committing.** A proposal from a write handler that was in flight is refused `registry_generation_moved`, and the caller reads again and retries. Unfenced calls, reads and writes that propose nothing return their results across a reload.
- **Rust is never hot.** There is no dynamic loading of native code into a kernel. A kernel that wants a part to be hot keeps that part in Python.

`conformance/reload_suite.py` grades the hot and warm levels on the reference kernel, and the wire suite's `restart` class the cold one. A viewer's own hot reload is outside this contract.

### 3.7 Python dependencies

cardo's own Python package uses only the standard library. A module that needs other packages lists them in `requirements.txt`, in pip's format. Installing them is an explicit step: a kernel never builds or deletes an environment, it only reads one.

This section is about portable modules. A kernel's own modules run in the environment that the product's installer ships (§3.7.1).

- **The environment belongs to the module, not to the kernel.** It is at `<root>/state/<module name>/venv/`. Every kernel that loads the module reads it there and none writes there, and a module that moves to another kernel under the same root (§3.8) keeps it. For a module served alone it is in that kernel's own state. Two different modules under one root may not share a name if both have requirements: the second install refuses `directory_name_conflict`. The environment records the module's path. After the module's directory moves, a load refuses until `cardo deps install` rebuilds the environment at the new path.
- **Install.** `cardo deps install DIR` builds the environment from the pinned interpreter (programs v1 §3): `python -m venv`, then `pip install -r`. It needs no running kernel.
  - It refuses `directory_loaded` while a live kernel has the module loaded, with the fix `cardo <mount> unload NAME`, because that kernel's processes are reading the environment.
  - It removes the old environment and builds the new one in the same place, since the scripts pip installs name their interpreter by absolute path.
  - On success it stores a copy of `requirements.txt` at `venv/requirements.txt`, and the module's source path beside the environment at `state/<name>/directory`. On failure it removes what it built and exits 1 with pip's last lines. The module then has no environment, and does not load until an install succeeds.
  - Installs take `state/<name>/deps.lock` exclusively, so two installs for one module run one after the other. A load holds the same lock, shared, from its check of the environment until the registry record lists the module, so an install can't rebuild an environment that a load has just checked. `cardo check` takes it shared too.
- **Load.** A module with a `requirements.txt` loads only when the copy stored in its environment matches the file. Its handler process, programs and long calls then start from that environment's interpreter, with cardo's package directory first on the path. If the two differ, or there is no environment, the load is refused `dependencies_not_installed` with the fix `cardo deps install DIR`. For a module that the kernel serves or names with `.module()`, that refuses the kernel's start (§3.6). For a remembered module (§3.8), or a run-time `load`, the kernel serves without it. A module with no `requirements.txt` runs on the pinned interpreter.
- **New packages need no restart of the kernel.** After `requirements.txt` changes, the hot reload of the module is refused `dependencies_not_installed`, and its running generation keeps serving. To pick up new packages, run `cardo <mount> unload NAME`, `cardo deps install DIR` and `cardo <mount> load DIR`. The kernel's pid does not change and its other modules are untouched. For a module served alone the steps are stop, install, start.
- **Offline check.** `cardo check DIR` runs the loader's static checks and declaration validation. It then imports the module's handlers and other Python files in a scratch process on the selected interpreter, and checks what the files in `programs/` declare as a start would. It starts no kernel and no supervisor. Put a program's main loop behind a main guard, because the check imports the file. A module with a `requirements.txt` needs its environment installed for the check, with `--app` too.
- **Not cardo's.** Pinning and lock files are the module's. cardo resolves nothing, mirrors nothing and shares no environment between modules. Reaching a package index is the machine's concern.

### 3.7.1 Shipped environments for product packages

A kernel's own modules (§3.13) run in one environment that the product's installer ships, independent of the root.

- **Interpreter.** An own module's handler process, programs and long calls start from the kernel's interpreter pin: what the binary gives `App::python`, or its `runtime.json` by default (programs v1 §3). cardo's package directory is first on the path. Nothing under `<root>/state/<module>/` is read for its packages, and an environment that `cardo deps install` builds there is not used.
- **The installer records what it installed.** For each own module with a `requirements.txt`, the installer leaves a copy of that file, named `<module name>.txt`, in one directory of records, after its package install succeeds. The directory is `own-requirements/` beside the binary's `runtime.json`, unless the kernel names another with `.own_requirements(path)`, which applies with an explicit interpreter pin too. A kernel only reads the records.
- **Load.** An own module with a `requirements.txt` loads only when its record's bytes equal the file's. Otherwise the load refuses `dependencies_not_installed`, names the record's path, and says to reinstall the kernel. An own module with no `requirements.txt` needs no record. A refusal has the same effect on a kernel's start as in §3.7.
- **Reload.** A hot reload of an own module whose `requirements.txt` no longer equals its record is refused `dependencies_not_installed`, and its running generation keeps serving.
- **Own modules share packages, not processes.** Each has its own handler process, so a bad import or a timeout costs one module. They can't hold incompatible versions of a package; a module that needs that keeps its own environment as a portable module.

The kernel compares the bytes of requirements files only. It does not inspect installed packages or resolve `-r` includes. Keeping those in step is the installer's job.

### 3.8 The module is the unit of growth

A portable module has the same layout and declares the same names whether it is served alone or loaded into another kernel, because the names carry the module's name and not the kernel's. An own module (§3.13) is bound to its product by its namespace, provider identity and shipped environment, so what follows about moving does not apply to it.

- **Starting.** `cardo <mount> load DIR` loads a module into a running kernel. The kernel checks it as `cardo check DIR` does, starts its handler process, enables its provider, opens the graphs it lists, starts its programs and feeds, and remembers the module in `state/<kernel>/<instance>/dirs.json`, so it is loaded again at the next start. From then on it follows the reload contract (§3.6).
- **At a later start**, a remembered module that does not load is reported in `modules_failed` of `kernel.status`, and the kernel serves without it. A module that the kernel names with `.module()` and that does not load refuses the start, unless the refusal is `waiting`: then the kernel starts without it and retries (§9.6).
- **Unloading.** `cardo <mount> unload NAME` waits for the module's short calls in flight, cancels its long calls (§3.10), stops its programs and feeds, disables its provider, closes its graphs and forgets the module. Its graphs stay saved. Its ledgers' rows stay in the instance's store and are no longer declared, so `follow`, and a feed from another kernel, answer `source_unknown` until the module is loaded there again.
- **What it may touch.** A module's types may be used in its own graphs and in the kernel's. A name that collides with one the kernel already has refuses the load, and so does a graph name the kernel already serves.
- **In a Rust kernel**, `.module(path)` loads one module at startup, and the kernel accepts `load` at run time. A kernel with several owners admits only modules without graphs, programs or feeds (§13.1).
- **Moving.** Unload the module, move its graphs, and load it into another kernel or serve it alone.
  - `cardo graphs move <from-mount>[@<owner>]/<graph> <to-mount>[@<owner>]` copies the saved file while neither kernel has the graph open, and refuses otherwise. Neither mount need be live, because the paths follow from the names (§9.1). The exception is an owner with a graph directory of its own: `graph_location_unknown` asks you to start that kernel. So a graph can move to a kernel that has never been started.
  - A graph moves whole. A feed's checkpoint is a node in its destination graph, committed with the content it produced, so it moves too and the feed resumes where it stopped (ingest v1 §3.2).
  - A ledger's rows and stored idempotency outcomes stay in the old instance's store. The ledger declared at the new mount is a new, empty one. A feed elsewhere that read the old ledger keeps its checkpoint in its own graph; it is declared again against the new mount and reads it from the start.
  - Nodes of the module's types that were written into the old kernel's own graphs stay there, and are unavailable content after the unload.
  - Operations keep their names. Only the mount changes. An address that names the old mount no longer resolves, and `check-addresses` reports it (§7.1).
- **Gaining Rust.** A module served alone becomes a kernel with Rust when you add a binary whose `main` names it in `.module()`. Nothing in the module changes.

[`cardo-app-guide.md` §11](cardo-app-guide.md) lists the load checks and their refusal codes.

### 3.9 Changing a type

The rule is the same for a type declared in a module and in Rust. Every node carries the `schema_version` of its type, and a node whose version the kernel does not declare is unavailable content (semantics §8.2).

- **A change that no stored node fails keeps its version and is free.** At a reload the kernel checks every stored node of each changed type against the new schema. A new optional field, a wider enum and a relaxed bound pass, and the reload is hot.
- **A change that some stored nodes fail must raise the type's `schema_version`.** A reload that keeps the version is refused `type_change_needs_version`, with the type, the count and up to ten ids, and the running generation keeps serving. So a node is never stored under a version whose schema it fails.
- **A raised version needs a migration while nodes of the old version exist.** Without one the reload is refused `type_change_strands_nodes`, with the same details. The fix names both ways forward: write a migration, or remove the nodes first.
- **A migration is a declared function**, one per type and version it reads, in the module or in Rust:

```python
from cardo import migration

@migration("notes.note", from_version=1)
def note(payload: dict) -> dict:
    """Version 2 adds `summary`."""
    payload.setdefault("summary", "")
    return payload
```

It receives the payload of each node at `from_version` and returns the payload for the next version. It is pure: it reads nothing else and proposes nothing else.

- **The rewrite and the reload are one step.** The kernel runs the migration, a Python one in the module's new handler process, over the nodes at the old version, checks every result against the new schema, and runs each graph's rules (§3.4) on the rewritten candidate. Then it applies the new generation and each node's new payload and `schema_version` together, as one commit per graph with one receipt. If any result fails, a rule refuses, or the migration raises, nothing changes, and the reload is refused. The refusal names the node, or for a rule the graph and the rule's violations.
- **Graphs are checked together and saved one by one.** A storage failure during the commits ends the owner with its reason in the registry record. The next start migrates the remaining old-version nodes before it serves.
- **Undo** across that commit restores each node's old payload and old `schema_version`. The kernel no longer declares that version, so those nodes are unavailable content until the undo is redone.
- **Opening a graph**, at a cold start, at `load` or by `graph.open`, does not refuse for a node at an undeclared version. When a migration is declared from that version, it runs before the graph is served, and the open is refused if it fails. Without one the node is unavailable content. So a graph that was closed when its type changed catches up when it is next opened. Keep a migration for as long as a saved graph may hold nodes at its version.
- **Not offered:** a migration that reads other nodes, creates or removes nodes, or changes a node's type. Write an ordinary operation for that and run it before the type changes.

### 3.10 Long operations

Some work takes minutes: running a command, calling a slow service, rendering. A handler declares it:

```python
from cardo import operation

@operation("shell.exec", graph=None, long=True, timeout=600,
           idempotency="call_id", example={"call_id": "c1", "argv": ["ls"]})
def exec_(ctx, call_id: str, argv: list[str]) -> dict:
    """Run a command and return its exit code.

    :param call_id: The caller's key for this call; a repeat answers the stored result.
    :param argv: The command and its arguments.
    """
    ...
```

- **Only an operation that holds no write lane may be long**: an unfenced one, or a read. A long write is refused at load. A long operation that must change a graph calls a short write operation through `ctx.app` when it has its result. `ctx.app` exists only in a long operation and a program.
- **Each call runs in a process of its own**, started from its module's interpreter and environment (§3.7) and gone when the call ends. Nothing it does blocks a short handler or another long call. `limits.long_calls` in `module.json`, 8 by default, bounds how many run at once. One more refuses `long_calls_full`.
- **Process groups.** Each handler, long-call, program, feed and command process leads its own process group, and every kill reaches the group. A child that must outlive its parent starts its own session.
- **`timeout`** is the operation's own bound in seconds, declared in discovery. A call that passes it has its process killed and answers `call_timeout`. Nothing else is disturbed.
- **The reply is held.** A long operation is declared `holds: true` (wire v3 §28). Its response arrives when it ends, and later requests on the connection are answered meanwhile.
- **A call has an id.** The kernel emits `call.started {call, op, caller}` and `call.ended {call, outcome}` on its event stream. `cardo <mount> calls` lists the long calls running. `cardo <mount> cancel CALL` (`call.cancel`) kills that call's process, and the call answers `call_cancelled`. `kernel.stop` cancels every long call.
- **Progress.** `ctx.progress(value)` emits `call.progress {call, value}` on the event stream. It is for a watcher and is not kept. Output that must be kept goes to a ledger (§3.11).
- **In Rust**, a long handler is given a thread of its own and a cancel signal that it must honour. The same declaration, events and built-ins apply.
- **A cancel or a timeout says whether the effect may have happened.** `call_cancelled` and `call_timeout` carry `effect`: `none` (the work never ran and will not) or `unknown` (read back before you repeat it). It is `none` until the call's process is started and `unknown` after, unless a Rust handler sets it. A killed Python long call declared as a write is always `unknown`; one declared as a read is `none`. A short handler's or a program operation's `call_timeout` carries the field when the running call was stopped. A `batch_timeout` never carries it, because nothing was committed.

### 3.11 Ledgers from a module

A graph is state. A record of what happened, such as a transcript, an audit trail or output as it is produced, is a ledger: append-only rows with a durable cursor. A module declares one in `ledgers/*.json`, without Rust:

```json
{"name": "notes.activity", "row": {"kind": "object", "fields": {
  "at": {"kind": "string", "description": "When it happened."},
  "text": {"kind": "string", "description": "What happened."}}}}
```

- **Declaring a ledger gives the kernel a managed store** (§9.3) if it has none. The ledger is a ledger source named `<module>.<ledger>`, so everything that reads a ledger source reads it: `cardo <mount> follow`, a client's `open_follow`, and a feed in another kernel (§7.1).
- **Appending.** `ctx.ledger(NAME).append(row)` works in an unfenced handler, a long operation and a program. The row is checked against the declared schema, in which every field needs a description. A row that fails refuses `ledger_row_invalid`. It returns `{incarnation, seq}`.
- **Reading.** `ctx.ledger(NAME).read(after=CURSOR, limit=N)` returns `{rows: [{cursor, row}], cursor}`. `after` is exclusive. `limit` is 1 to 10,000 and 256 by default. A cursor from another incarnation, or outside the rows still held, refuses `lag`.
- **A graph handler does not use a ledger.** A graph commit and a store write are two transactions (§9.3). A graph handler whose code names `ledger` refuses the load `ledger_in_write`. One that reaches a ledger indirectly refuses `ledger_unavailable` at the call, and the graph is unchanged. An operation that must do both is a long operation or a program: it appends, then calls a write operation as a client.
- **Changing the row.** A new optional field is free, at any depth of nested objects. Any other change refuses `ledger_schema_changed`: declare a new ledger, because rows are never rewritten. Row schemas are kept in the store after an unload and a restart, so an incompatible declaration can't reinterpret retained rows.
- **Moving.** Rows live in the instance's database and do not move with `graphs move`.

### 3.12 An effect is an operation

An effect is anything a kernel does outside its graphs: run a command, write a file, call a service. A kernel does one through an **unfenced operation**, long when it needs to be (§3.10).

- **Asking again safely.** The operation declares `idempotency` (wire v3 §16). The key is claimed before the handler runs, and the outcome is stored when it ends, in the managed store (§9.3). A kernel with such an operation gets a managed store, so keys and outcomes survive a restart.
- **A repeat of a finished call** answers the stored outcome and runs nothing, within the horizon the operation declares, 3600 seconds by default.
- **A repeat while the call runs** refuses `idempotency_in_flight`.
- **A repeat of a call that was running when the kernel died** answers `idempotency_uncertain`. cardo does not know whether the effect happened and does not run it again. The caller decides.
- **Its record**, when one must be kept, is a ledger (§3.11).

`cardo-agent` and its effect wire are separate crates for journaling the effects of an agent's tool calls ([`cardo-agent-v1.md`](cardo-agent-v1.md)). They are not an opening.

### 3.13 Product packages: own modules

A Rust kernel lists modules as its own, by path, with `.own_module()`. Listing does not load one. It loads at start if the kernel also names it with `.module()`, at run time by `load`, or not at all. A module found in a kernel's modules directory is an own module too (§9.6). For an own module, and for no other:

- its provider identity is `<kernel>.<module>`. That is what is saved on its nodes and what discovery reports;
- its types, hierarchies, families, operations and checks may be named under any interface that is not reserved (§3.5.1): the module's own name, the kernel's name, or another. Its ledgers are still named `<module>.<ledger>`. For any module, a guide's name is its bare file stem, and error codes have no prefix rule.

`<kernel>` is the name the binary gives `App`. It is not the mount or the instance, so two instances of one kernel save the same identity. The module's `name` is one plain word (§3.1), such as `reference-core` or `data_document`, and `load`, `unload` and `status` use it.

- **A module that is not an own module** has provider `<module>` and names `<module>.<thing>`, however it is loaded. If it declares `<kernel>.<thing>` it refuses `foreign_prefix`, and the fix says that only the kernel's own modules may use the kernel's name.
- **Two declarations of one name** refuse the load and leave the loaded set as it was, whichever modules or Rust declarations they come from. The kernel's Rust provider keeps its own identity, for example the bare `editor`. No own module can take it, because an own module's identity always has two parts.
- **`cardo serve DIR` lists no own modules**, so a module that uses its product's kernel name does not load there. `cardo serve DIR --modules-dir PATH` finds own modules in PATH (§9.6).

`cardo check DIR --app NAME` checks an own module's declarations offline by the same naming rule. It does not read the binary's list of own modules, select its shipped environment or check installer records.

### 3.14 Metadata and registry snapshots

**Metadata**

- A module's manifest and a type declaration may each carry `metadata`, a JSON object. cardo stores it, never interprets it, and checks only that it is an object. There is no schema and no size limit. Operations, hierarchies and families have none.
- It is part of the provider's declarations. It appears, changes and goes in the same registry generation as that module's types, and a refused load or reload leaves it as it was.
- `registry.discover` and `describe TYPE` carry it. The card does not show it.
- Metadata is for handlers. It is never the only home of a fact an operator needs: put that in a description, schema, guide or operation.

**Snapshots**

- A registry snapshot is immutable and belongs to one generation. It holds each loaded provider's identity, version, metadata and types with their metadata. One that was captured keeps its generation after an unload or a replacement.
- **In Rust**, a handler and the kernel's rules are given the registry. An unfenced handler reads the same API at `Call.registry.as_deref()`, with no graph, fence or target (§9.4).
- **In Python**, every handler may read `ctx.registry`, and a graph handler and `rules.py` also have `graph.registry`. Checks (§3.15) receive it too. It is deeply read-only: `{generation, providers: {identity: {identity, version, metadata, types: {name: declaration}}}}`, with `{}` for absent metadata and only the declared type versions. `registry_json` makes an independent JSON copy. The handler process is sent the snapshot when it starts and whenever the generation moves, not on each call.
- A snapshot needs no fence of its own. It is of the generation the call ran at, and a proposal computed at a generation that has since moved is refused `registry_generation_moved`.

**Module directories, in Rust only**

- `RegistrySnapshot::provider_directory(identity) -> Option<&Path>` gives the canonical absolute directory that the loader admitted for that provider in that generation. An own module uses its qualified identity.
- A provider that is listed but not loaded, absent, disabled or compiled in has none. The path has no projection in Python, `to_json` or discovery.
- Directories and declarations are published together. Unload removes the directory, and loading the same identity from another path publishes the new one. A reload with no replacement keeps the old one. A refused activation, reload or disable leaves the serving snapshot intact.
- Later steps of a load, such as opening a graph, have their own outcome. If a graph fails to open, the rollback publishes the disable as a second generation.
- A path is not a snapshot of the files, a handle or a lease. The kernel interprets the files and caches what it loads.

### 3.15 Value checks

A check is a named Python predicate over one JSON value. Declare it in `checks/*.py`:

```python
from cardo import check

@check("notes.note")
def note(value, registry):
    """A note's title is not blank."""
    if value["payload"]["title"].strip():
        return []
    return [{"path": "payload.title", "rule": "blank_title",
             "message": "The title is blank.", "fix": "Send a title with a visible character."}]
```

- It is given the value and the registry snapshot (§3.14). It returns `[]` to accept, or violations in the shape of §3.4.
- It is not given a graph, writes nothing and never calls the kernel. It may read its own module's files, so its answer is true at the moment of the commit and is not promised to repeat.
- Its name follows the module's naming rule (§3.1, §3.13). A check declared in `operations/` is refused with a fix that points to `checks/`.
- It runs in its module's handler process, before the commit and inside a dry run (§5.7), under the provider-call bound, at the generation the stage was built on.

cardo prepares a check in one of two ways:

- **By type.** A type declared `validate: true` must have a check of the type's own name in its module, or the load is refused. It runs for every node of the type that a stage creates or changes, in whatever graph, with the node as the value.
- **By the kernel.** A kernel's Rust rules may return prepared checks for a stage: `{provider, check, value, path}`. cardo runs each in the named provider's handler process and reports its violations under the given `path`.

All of a stage's checks must pass. They run in no promised order. Violations refuse the stage `extension_validation_refused`, and all of them are reported. A prepared check whose provider is not loaded, or does not declare that check, refuses the stage `check_missing` and names both. A check that raises refuses `check_failed`, and one that returns anything but violations refuses `check_contract`; these, and a check that passes its bound, end the stage at once.

Not supported: a check that reads the graph or other nodes (use rules, §3.4); checks in an ingest run, where a `validate: true` type is refused; checks on a migration's rewrite; and checks on load. A saved node was checked when it was committed, and is not checked again when the check's code changes.

## 4. The kernel registry

Every kernel keeps one record at `<root>/run/cardo/kernels/<name>.json` (§9.1 gives the root). It writes the record as soon as it holds the single-instance lock and has opened its log, keeps its `state` current (§3.6), and removes it on a clean exit.

```json
{"name": "notes", "app": "notes", "instance": null, "socket": "/…/notes/kernel.sock", "pid": 4411,
 "protocol": {"major": 3, "minor": 13}, "cardo": "<git sha>", "build": "1.2.3+abc",
 "incarnation": 1766369000123, "started_at": "…",
 "start": {"by": "start", "argv": ["…"], "cwd": "/…"},
 "dirs": [{"name": "notes", "path": "/…/my-module", "version": "1.2.3"}],
 "graphs": ["notes"], "log": "/…/logs/notes/kernel.log", "state": "serving", "failure": null}
```

- `name` is the mount, `app` the kernel's name and `instance` the instance's, or null. A mount is unique under a root. A second kernel with a live record's name refuses to start and exits 75.
- `dirs` lists the loaded modules, each with its manifest's `version`. The kernel rewrites the record when one is loaded or unloaded. `kernel.status` shows the record. `modules` repeats the list (since wire 3.10). `graph_locations` holds the saved file of each graph that `cardo graphs move` can reach.
- `build` is what the kernel set with `App::build`. `build` and `version` are null when not given, and appear since wire 3.12.
- `log` is the kernel's log file, wherever `--logs` put it, and appears since wire 3.13. A reader that finds none takes the default place under the root.
- `incarnation` is null while the kernel starts.
- `start` is launch metadata. `by` is `start` or `foreground`.
- A record is live when its pid holds the lock beside its socket. A reader checks that and ignores a stale record, and the next start replaces it.
- `cardo-app` writes and keeps the record, so a kernel gets it with no code of its own.
- On Windows, characters that a file name can't hold, such as the colon, are percent-encoded in the record's file name.
- The registry covers one root on one machine. Reaching another machine's kernels is the job of a transport such as ssh.

## 5. The `cardo` CLI

`cardo` is the developer CLI. `just install-cli` installs it. `cardo help` prints the base card, `cardo <mount> --help` a kernel's operations as commands, and `cardo <mount> help` the kernel's guides.

### 5.1 Rules

- **Every command names its mount**: `cardo <mount> <verb> …`. There is no current kernel, no `cardo use`, and no environment variable that selects one.
- **The full address is `<mount>[@<owner>][/<graph>]`** (§5.4). `@<owner>` is required when the kernel has several owners and no default. `/<graph>` is required when the addressed owner serves more than one graph, or the command refuses `graph_required`.
- **Commands print JSON by default**, and `--text` prints a table where the command supports one. The `--help` forms print text on a terminal or with `--text`, and JSON when piped or with `--json`. `cardo help` and `cardo <mount> help` print JSON unless `--text` is given. With no operands, `cardo --help` in JSON mode returns the same base card as `cardo help`.
- **Failures keep prose on stderr.** With `--json`, or with stdout piped and no `--text`, a CLI failure also writes one line on stdout: `{"ok":false,"v":1,"op":<operation or null>,"error":{"class":…,"code":…,"message":…,"details":{…},"next":[…]}}`. The refusal's code and details, violation fixes included, come through from the wire. `next` gives recovery commands that `cardo manifest` lists: usage errors point to base or group help, transport errors to `cardo ls` (and `cardo ls --all` when a record exists), and base refusals to `cardo help errors`. A failed mount `status` also keeps its registry fields at the top level.
- **Exit codes** are 0 ok, 1 refusal, 2 usage, 3 time bound, 4 a script raised, 7 outcome unknown (read back before repeating), and 75 for no live mount, a socket that refuses the connection, or an instance lock that is held. A connection lost after it opened exits 1, or 7 when the outcome is unknown. Once a script or server has started, §5.7 or §2.1 governs its output. At their time bound, `follow` and `watch` exit 3, with their end record and resume cursor as the last line. `log --for` ends with its log trailer in the same way. The raw `request` verb prints the kernel's reply, and exits 0 for any reply it could read, except a refusal whose effect is unknown, which exits 7.
- **A fence comes from a read.** Every read of a graph prints a `fence` token, and a write takes `--fence TOKEN`. The token carries the mount, owner, graph, session and either the revision or the reads. The CLI refuses a token from another mount, owner or graph with `fence_mismatch` before it sends anything. No flag means "whatever is current".
- **The CLI holds no kernel code.** Every kernel-specific word it prints comes from that kernel's discovery at that moment.

### 5.2 Verbs

A top-level command (one with no mount) and a verb that follows a mount are both reserved names: no module or kernel may use one (§3.1). `<m>` is a mount.

| Command | Does |
|---|---|
| `cardo version [--json]` | The release tag, commit and protocol as JSON |
| `cardo manifest` | The offline `cli-surface@1` manifest, generated from the parser's registered commands |
| `cardo ls [--all]` | Live mounts: name, kernel, graphs, protocol, uptime. `--all` adds records that are not live, with their state. |
| `cardo help [TOPIC \| search WORDS]` | The base card (§6.3) and offline authoring topics; `search` covers the built-in help and every live mount |
| `cardo <m> card [MODULE]` | The kernel's card, or one module's |
| `cardo <m> describe NAME` | One operation or type in full, with its example |
| `cardo <m> query [TYPE] [--where …] [--fields …] [--order FIELD[:desc]] [--limit N] [--after NEXT]` | `graph.query`; prints rows and a fence |
| `cardo <m> get ID` | One node and a node-scoped fence |
| `cardo <m> op NAME [ARGS-JSON] [--fence T]` | Any declared operation, in the raw form |
| `cardo <m> batch FILE\|- --fence T [--dry-run]` | Several operations as one commit (§5.7) |
| `cardo <m> request JSON\|- [--timeout SECONDS]` | One whole wire request, `{op, args?, target?, owner?}`; prints the reply |
| `cardo <m> set`, `patch`, `link`, `unlink`, `remove` | The generic node verbs |
| `cardo <m> undo`, `redo` | With a fence |
| `cardo <m> watch TYPE [--where …] [--fields …] --for SECONDS`, or `watch --args JSON\|- [--raw]` | A snapshot and then diffs, as JSON lines, ending after the bound. The last line has the ring cursor, for a client that resumes over the wire; the CLI has no option that takes it. |
| `cardo <m> wait TYPE [--where …] --until EXPR --timeout SECONDS` | Block until a row of that type matches (below) |
| `cardo <m> follow SOURCE [--filter …] [--after CURSOR\|start] --for SECONDS` | The rows of a ledger source (wire v3 §13) as JSON lines, ending with the durable cursor to resume from. Resuming from it skips and repeats nothing. `start` begins at the oldest row held, and without `--after` it starts at the head. `kernel` as SOURCE follows the kernel's own events. A kernel that declares no such source refuses `source_unknown`. |
| `cardo <m> diff --since RECEIPT\|REVISION` | What changed, from the owner's in-memory ring for this session. An older point refuses `history_unavailable`. |
| `cardo <m> status` | Generation, last change at each reload level, the modules loaded with their programs, and feeds. For a mount that is not live, its record's state and failure. |
| `cardo <m> reload` | Force the hot and warm reload paths (§3.6) |
| `cardo <m> calls`, `cardo <m> cancel CALL` | The long calls running, and stop one (§3.10) |
| `cardo <m> load DIR`, `cardo <m> unload NAME` | Load a module into a running kernel, or stop loading it (§3.8) |
| `cardo graphs move <from>[@<owner>]/<graph> <to>[@<owner>]` | Copy a saved, closed graph to another kernel (§3.8). The source file stays. An open graph refuses `graph_open`, and an existing destination `graph_move_failed`. |
| `cardo map` | Every live mount, with its feeds from other kernels and the address fields it declares (§7.1) |
| `cardo <m> resolve ID FIELD` | Follow an address field to the node it names, on whatever mount holds it (§7.1) |
| `cardo <m> check-addresses [TYPE]` | Where the kernel's addresses point, by destination mount, and each that does not resolve (§7.1) |
| `cardo <m> stop` | Ask the kernel to shut down in order (§9.1), with `kernel.stop`, and wait until its lock is released |
| `cardo <m> help [TOPIC]` | The kernel's guides (§6.1) |
| `cardo <m> log [--for SECONDS] [--logs DIR]`, `perf` | The kernel's log lines and `perf.snapshot` |
| `cardo new DIR`, `cardo serve DIR` | Scaffold (§3.1) and serve (§3.2) |
| `cardo serve DIR --once [--lock-wait SECONDS] -- COMMAND [ARG…]` | Serve for one command (§2.1) |
| `cardo check DIR [--app NAME] [--var NAME=VALUE]` | Validate a module with no kernel running: its manifest, its types, and every Python file loaded in a scratch process on the module's interpreter. Prints one refusal line per violation and exits 1, `dependencies_not_installed` included. `--app NAME` checks it as an own module of kernel NAME (§3.13), and `--var` supplies a kernel variable (§3.5.1). |
| `cardo deps install DIR` | Build the module's virtual environment from `requirements.txt` (§3.7) |
| `cardo run [SCRIPT] [-- ARG…]` | Code mode (§5.7) |
| `cardo <m> conform` | Run the wire suite's socket classes against one of cardo's reference kernels, `cardo-proof` or `cardo-ui`. Any other kernel refuses `conform_unsupported`: it runs the suite from its own repository (§12.1). Unix only. |
| `cardo install-python LIB PYTHON` | Install the interpreter pin (programs v1 §3); the installer's command |

**`wait`.** `EXPR` is `field=value[,value]`, `gone` or `any`. The command reads current state first, so a condition that is already true answers at once, and then follows `query.subscribe`. It exits 0 with the matching row and a fence, or 3 on timeout. It sees the state at the moment of the call and every change while it waits. It does not see a condition that became true and false again between two calls. A caller that must see every event follows a ledger.

**Unknown words.** The manifest lists the offline command tree and one `<mount> <verb>` placeholder; `cardo <mount> --help` uses live discovery. A first word that is one edit from a reserved command or verb gives a usage error with a suggestion, unless it addresses a live mount. An unknown command inside `deps` or `graphs` shows the group's help. In `new`, `check`, `deps install` and `serve`, an unrecognized long option exits 2 with `unknown_flag`. Write `./--name` for a directory whose name starts with `--`.

**Top-level flags.** `--version` reports the CLI build. `--python-path` prints `path`, `package` and `protocol` of the installed Python client as JSON. They reserve no names.

### 5.3 What a product CLI keeps

A product owns its command line. For the common operations on a live kernel (list, card, describe, status, stop and call), a Rust CLI links `cardo-client`. A CLI in another language may run the `cardo` binary and read its JSON and exit status. [`cardo-app-guide.md` §2.1](cardo-app-guide.md) describes both.

### 5.4 Owners are named on every request

- **The request envelope has an optional top-level `owner`**, beside `id`, `op`, `args`, `cause`, `client`, `caller`, `target` and `credential`. The wire routes that request to that owner. A subscribe carries it once, and the stream stays with that owner. No connection holds a selection, so a one-shot client and a long-lived one address an owner the same way. `owner.list` is answered by the wire.
- **With no `owner`**, a kernel with one owner or with a default owner routes to it. A kernel with several and no default refuses `owner_required`, with the live owner names in `details` and a fix that shows the address to use.
- **An unknown owner** refuses `owner_unknown`, with the same details.
- **A fence token names its owner** (§5.1).
- **Discovery without an owner.** With a default owner, `registry.discover` answers as that owner. With none, a kernel answers from its shared registry, whether it has zero or many owners. It never picks a first owner, and the answer holds no invented graph, fence or jobs. A hand-composed router with no such registry refuses `owner_required`.
- **Discovery of an owner.** `cardo <mount>@<owner> card` is that owner's card. Owners of one kernel that share a set of providers share one card body. `cardo <mount> card` on a kernel with several owners answers the owner list, even when there is a default.
- **`cardo ls` lists owners.** It calls `owner.list` on each live kernel and prints one row per owner, as in `editor:draft@frame-2`. The registry record doesn't list owners, because they come and go while the kernel runs.

An owner's graphs and discovery are its own, and owners are isolated from each other (wire v3 §2).

### 5.5 Calling declared operations

- **Every operation is reachable** with `cardo <mount> op NAME 'ARGS-JSON'`. `cardo <mount> describe NAME` shows the declaration and examples. A `file_in` or `file_out` value is a path on the kernel's filesystem.
- **A composite is an operation.** The kernel serves it as one operation, so every client can call it.
- **Help is the kernel's.** `cardo <mount> help [TOPIC]` prints its guides, and `cardo help search` searches them.

### 5.6 Python as an operator path

A developer may drive any kernel from Python, as a client:

```python
import cardo

app = cardo.mount("notes")
rows = app.query("notes.item")                 # rows and a fence, as the CLI prints
app.ops.node_patch(id=rows[0].id, set={"title": "Renamed"}, fence=rows.fence)
```

- **It is the same door.** A script reaches exactly what `cardo <mount> …` reaches: declared operations, through the wire, under the same fences and refusals. `cardo.mount` is §7's client, so its operations, argument checks and refusal classes come from discovery.
- **No code is sent to a kernel.** The script runs in the caller's own process. There is no `eval` operation, and no way to run a client's Python inside a kernel or a program. Logic that should run inside the kernel is a handler (§3.3), which is declared, discoverable and reloadable.
- **A script is never required.** A kernel's own Python helpers, if it ships any, are a convenience over its declared operations (§8).

### 5.7 Code mode

An agent writes one Python script against the kernels it is operating. The script runs in one step, and only what it prints returns to the agent. [`cardo-code-mode.md`](cardo-code-mode.md) is the guide; this section is the contract.

**One-shot runs.** `cardo run [SCRIPT | -] [--timeout SECONDS] [--max-output BYTES] [-- ARG…]` runs a script on the pinned interpreter with the `cardo` package. It needs Unix. Words after `--` are the script's `sys.argv[1:]`, verbatim.

- Standard output is returned up to the cap, 64 KiB by default. Past it the output is cut with a line that says so, and the whole of it is in the run's directory.
- It exits 0; 1 when the script ended on an uncaught refusal, printed as the usual one line with its fix; 3 on the time bound, 120 seconds by default; and 4 on any other uncaught exception, with the last lines of the traceback.
- Each run has a directory under `<root>/run/cardo/runs/` that holds the script, its full output and the wire transcript. cardo keeps the last 50.

**Discovery from inside the script.** Use `cardo.mounts()`, `app.card()`, `app.describe(name)`, `cardo.search(words)` (the index of `cardo help search`) and `help(app.ops.NAME)`, whose docstring holds the operation's description, arguments and examples.

**Several kernels.** A script may mount any number of kernels. Nothing is atomic across two kernels or two graphs (§13).

**Queued batches.** Without a batch, each operation is its own commit. A batch groups operations on one graph into one commit:

```python
ids = app.ids(2)                                   # ids.provision, so later calls can name new nodes
with app.batch(fence=rows.fence) as b:
    b.ops.node_set(id=ids[0], type="notes.item", payload={"title": "Queue", "done": False})
    b.ops.node_set(id=ids[1], type="notes.item", payload={"title": "Worker", "done": False})
    done = b.ops.notes_finish(id=ids[0])
print(done.value)                                  # results exist after the block
```

- Inside the block a call sends nothing and returns a placeholder. Leaving the block sends one request. An exception inside the block sends nothing.
- On the wire it is `graph.batch {graph, target, calls: [{op, args}]}`. A call may be a generic `node.*` operation, or any operation declared with `fences_on: "graph"`, `effect: "write"` and `kind: "command"`, on that one graph. An operation that declares `idempotency` or `holds`, an unfenced one, an ingest one, or a read refuses the batch `batch_call_unsupported` with the call's index.
- The kernel applies the calls in order to one candidate. Each handler, Rust or Python, sees the candidate as the calls before it left it. Schema and structural checks run as each call's edits are applied, and the rules run once, on the final candidate. The write lane is held from the first call to the commit (semantics §4.3).
- It is atomic: one revision, one receipt and one undo step, or nothing. A refusal from any call refuses the batch, with that call under `details.call: {index, op}`.
- **A batch with no edits commits nothing.** When a nonempty batch's calls propose no edits at all, it succeeds with its ordered `{results}`, and there is no revision, receipt, event, change to undo history or store write. The candidate is still finished and checked as usual, and the fence, generation and deadline still apply. What counts is the proposed edits, not whether nodes ended up equal: setting a value to itself, or edits that cancel out, make one normal commit. This rule is for batches only; ingest and migrations commit as usual. Ids that were explicitly provisioned stay reserved.
- An empty `calls` is invalid.
- One fence covers the batch, whole-graph or node-scoped. A batch that calls an operation served by a worker process configured in Rust needs a whole-graph fence, or it refuses `invalid_argument`. The reply carries `results`, one per call in order, and the placeholders take their values from it.
- A batch has at most 1,000 calls; more refuses `batch_too_large`.
- One deadline covers all of a batch's calls, and is last tested before the final rules and checks: 30 seconds by default, declared in discovery as `batch_seconds_max`. A batch that passes it refuses `batch_timeout` with the index of the running call, commits nothing and releases the write lane.
- `cardo <mount> batch FILE --fence TOKEN` sends the same request from a file with one JSON call per line, so a batch needs no Python.

**A dry run.** `graph.batch` takes `dry_run: true`. The request is otherwise the same: the same fence, calls, bounds and deadline. The kernel applies and checks the calls as for a commit, provider checks (§3.15) included, and then commits nothing: no revision, receipt, undo step, event or derived work. It releases the write lane.

- The reply is `{results, changed: {created: [node], changed: [node], deleted: [id]}}`. `results` is what a committed batch would answer, and each node in `created` and `changed` is whole, as the candidate holds it. A refusal is the one the same batch would get if it were sent to commit.
- This is how a client offers a transaction that its author can read. The client keeps the list of calls so far. Each step sends the whole list with `dry_run`, and the commit is the same list sent once without it, under the same fence. The kernel holds nothing between requests that a client depends on.
- **A handler is a function of its candidate and its arguments.** Dry runs rest on this rule. A handler that mints ids from anything else (a counter outside the graph, the clock, randomness) takes them as arguments, provisioned by the caller with `ids.provision`. A handler that mints ids from the candidate alone replays to the same ids.
- A dry run does not make a client the author of edits. On a type that only operations write, a client still can't commit the edits that a dry run answered.
- Its answer is true of the graph at that moment. An id that cardo mints for a natural-key upsert can differ at the commit if ids were provisioned on that graph in between, because the fence does not cover provisioning. A client whose later call names a node that an earlier call created passes that id in as an argument.
- In Python, `with app.batch(fence=rows.fence, live=True) as b:` makes each call a dry run, so `b.ops.x(...)` returns its value at once and `b.changed` holds the candidate's changed nodes. Leaving the block commits.

**The prefix cache** saves handler calls when a client replays a growing list. A client can't observe it or rely on it.

- The kernel may keep the candidate of a connection's last dry run, one per connection, keyed by the fence, generation, caller, cause and the exact list of calls. A dry run or a commit on that connection whose list begins with that list resumes from it and runs only the calls after it. Anything else replays from the committed graph.
- The kernel may drop it at any time, and always drops it when a fresh candidate of that graph would differ: on a commit, undo, redo, open, close, registry reload, `ids.provision` on that graph, or any write that is not a dry run, whether or not it commits, since a refused write may already have reserved ids.
- A candidate is kept only after all of the stage's checks pass. A resumed request stages the whole candidate again, and reruns the type checks and the kernel's prepared checks for the nodes it creates and changes.
- The candidate carries the time its calls took, and a request that resumes from it starts its deadline with that time spent. So the bound applies to the whole list.
- A hit and a replay that both finish give the same answer. `batch_timeout` is the exception, with or without the cache, because the deadline is wall time: a list near its deadline may finish on one run and time out on the next. Treat it as "this list is too long for one request".

**One read API.** The object a script reads through (`app.query`, `app.get`) and the `Graph` a handler receives (§3.3) have the same read methods with the same results. A script that proves useful becomes a handler: move its body under `@operation`, and return `graph.propose(...)` where it called a batch.

Not offered: a sandbox for scripts, which are the caller's own process, and a stage held open in the kernel between requests.

### 5.8 Fences and an input named `target` (protocol 3.2)

- **The request envelope accepts an optional top-level `target`**, the fence that the request is made under. It means what `args.target` means for an operation that declares no such input.
- **A request gives the fence in one place.** `target` at the top level and a fence in `args.target` of the same request refuses `invalid_argument`.
- **A declared input wins inside `args`.** For an operation that a kernel or a module declares with an input named `target`, `args.target` is that input and is never read as the fence. Its fence goes at the top level. A fenced call to such an operation with no top-level `target` refuses `target_required`, as a call with no fence does, and the fix says where to put it.
- **Built-ins** of the base provider list `target` and `graph` among their inputs, because there those members are the fence and the graph. They accept `target` inside `args` or at the top level. So does every other operation that declares no input of that name.
- **In a batch**, a call carries no fence of its own. A call's `args` may hold `target` only when its operation declares that input, and then it is the input.
- **In process** (the `KernelClient` of a service or a long operation) the batch rule is the same: only the operation's declaration decides whether `args.target` is an input. A direct call to an operation that declares `target` sends its fence as a guarded request, `CommandRequest::Guarded` with a `TargetFence` taken from the fence that a read answers. The unguarded `target: "current"` is not available for such an operation. A guarded read is checked against its fence: on `stale_revision`, read again and resend with the new fence.
- **cardo's clients** put the fence at the top level when the kernel's record says protocol 3.2 or later, and inside `args` for an older kernel. Against an older kernel they refuse one case, with a line that says the kernel is older than 3.2: a call to an operation that declares an input named `target`. On the CLI, pass the input in the JSON arguments (`'{"target":"publish"}'`) and the fence with `--fence`.
- **`graph` stays inside `args`.** A Python handler's `graph` parameter is the graph it is given, so it can't be an input. An unfenced operation can't have an input of that name either, because the wire reads `args.graph` as the graph. A module that declares one, in Python or in an interface file, refuses the load and `cardo check` with `graph_parameter`.

## 6. Discovery as the help

### 6.1 Additions to discovery

- **Prose on every field.** Every schema node may carry `description`. A provider's operation whose input has a field with no description is refused at `registry.enable` and `registry.reload` (`activation_refused`, rule `undescribed_argument`).
- **Examples.** An operation declaration may carry `examples: [{args, note?}]`. Each is checked against the input schema at enable.
- **An open map kind.** `{"kind": "map", "values": <schema>}` has string keys and values of one schema.
- **Narrow reads.** `registry.discover {operation: NAME}` or `{type: NAME}` answers one entry. `{since: GENERATION}` answers the entries added, changed and removed since that generation, or the whole when the kernel no longer knows. `{card: true}` answers the card (§6.3).
- **Guides.** `registry.discover {guide: NAME}` answers one file from `guides/`. The card lists their names and first lines.

### 6.2 One refusal shape

A refusal is `{code, message, details: {violations: [{path, rule, message, fix}]}}`, as wire v3 §15 specifies:

- Every refusal on the wire has at least one violation, with a path, rule, message and nonempty fix. The top message is a sentence. A product's own details survive beside `violations`.
- `fix` is one sentence that says what to send instead. A provider must give one for every violation it raises. A violation without one is logged by the kernel as `provider_contract_violation` and answered with a general sentence.
- A product's code is one that its provider declares in discovery's `errors`. A provider does not put structured data in `message`.
- When a stopped or dead owner closes a reply channel, there is no outcome to report, and the wire closes that connection without a response. A received outcome of the wrong kind refuses `internal_error`.

The CLI prints a refusal as one line, `code: path: message -- fix: …`, with the JSON beside it.

### 6.3 The card

The card is what an operator loads to operate a kernel. It is generated, never written by hand:

```
owner notes · protocol 3.13 · generation 1 · graphs: notes
module notes 0.1.0
types      notes.note(title, age_days?, archived?) generic  A note.
operations notes.archive(older_than_days?) write, 1 example  Archive every note older than the given number of days.
           notes.record(text) write, no graph, 1 example  Append.
```

- The first line names the owner. Each module or compiled-in provider then has a section, with one line per type, operation and guide, and one line for its error codes. `?` marks an optional field. A module with nothing to show is named on a closing line.
- The kernel's card does not repeat built-ins, which are on the base card, or base errors, which are behind `cardo help errors`.
- The base card (`cardo help`) states once what is the same in every kernel: addressing, fences from reads, the generic verbs, the refusal shape, undo, watch and exit codes.
- **Budget.** The base card is at most 1,500 tokens. One module's card is at most 40 tokens per operation and type, plus 100. A kernel's card is grouped by module, and may use 30 more per section. The budget is counted per section, so one large section is cut without cutting the others (wire v3 §4.2). Tokens are estimated.
- **Cuts.** A section over budget has each description cut to its first sentence, then its fields replaced by a count, and at last is served as names with no description. The first line says what was cut and how. `describe NAME` shows one entry in full. Every type and operation is named at every cut.

`cardo help search` indexes the base card, the built-in topics, and every live mount's discovery and guides, with SQLite FTS5. A mount's part is rebuilt when its generation moves. No embedding model is used.

### 6.4 Offline authoring and generated presentation

These are presentation rules. They change no declaration and no operation.

- **Offline topics.** `cardo help modules`, `types`, `operations`, `checks`, `rules` and `errors` work without a mount, and the base card lists them. In `cardo help search` they and the base card are results of kind `topic` at address `cardo`. Apart from the prose of `modules`, and the `serve --once` text that `cardo help` adds to the base card, they are generated: schema kinds and keys from the serde declarations that enforce them, with examples checked by `Schema`; Python signatures, docstrings and annotation mappings from the package's implementations at build time. An unknown topic explains how to list a mount's guides.
- Schema fields are shown in JSON vocabulary, without citations of internal documents. Each diagnostic's fix is shown with its check's message, and `Refusal` as its signature and an example.
- **`--help` and `-h`** work on every top-level command before it does anything.
- **Mounted help** (`cardo <mount> --help`) starts with the card and `describe` path. It renders the kernel's own types, lists all its operations, and ends with the base verbs in a compact block. Each operation shows `cardo <mount> op NAME '<args-json>'`, with the arguments of its declared example, and `--fence TOKEN` when it is a write fenced on a graph and not an ingest operation.
- **As JSON** it is one object with the members `read_first`, `commands` (a list), `types` and `base_verbs`. `--text` prints them in that order.
- **Scaffold help** and the generated guide name the computed default root, and explain that commands use it unless `--root DIR` is given.

## 7. Programs and runtime discovery

- **Consuming.** `app = cardo.mount("notes")` finds the kernel in the registry, reads discovery, and returns a client whose operations are attributes: `app.ops.notes_archive(older_than_days=30)`. Arguments are checked against the schema before anything is sent. A refusal raises the class named for its code, built from discovery's `errors`. Every reply carries the generation, and when it moves the client reads `discover {since}` before its next call. An operation that has gone raises `unknown_operation`, and the fix names its replacement when the provider declared one.
- **Contributing.** A program declares what it serves with the same `@operation` decorator as §3.3. When it starts, its declarations go to the kernel, which enables them as a provider named `<module>.<program>`, so the name does not change when the module moves (§3.8). When the program exits, its operations stay declared and answer `program_unavailable` until it is back.
- **Tool definitions.** `app.tools()` returns every declared operation as `{name, description, input_schema}`, with the input as JSON Schema, for a program that offers a kernel's operations to a model.
- **Peers.** `cardo.mounts()` lists the registry. A program may mount any other kernel as a client does, which is how one kernel's program acts across kernels. It holds no fence across kernels: a write to another kernel takes a fence from a read of that kernel.

### 7.1 Joints between kernels

Kernels are joined in two ways, by an address and by a feed. Both are declared, so cardo can show them and an operator can follow them. Neither needs product code, and neither makes two kernels one transaction (§13).

**An address is a schema kind.** `{"kind": "address", "type": NAME?}` declares a field whose value is `{mount, owner?, graph, id}`: a node in another kernel, optionally of a named type. Each member that is present is a nonblank string, and no other member is allowed. `owner` is required when the destination kernel has several owners and no default (§5.4).

- cardo checks the value's shape at commit and nothing else. The other kernel may be down, so a commit never waits on it or fails for it.
- Discovery lists a type's address fields with the type each declares, and the card shows them: `note.source -> address(box)`. A declaration does not say which kernel a value points at. That is data.
- `cardo <mount> resolve ID FIELD` reads the address and gets the node from the mount that holds it.
- `cardo <mount> check-addresses [TYPE]` reads every address held in the kernel's nodes. For each address field it answers the count of addresses to each destination mount, and each address that does not resolve: `dangling` when the mount is live and the node, or its graph, is not there or not open, `unreachable` when the mount is not live, and `refused` when the destination refuses for another reason, such as a missing owner. Nothing else reports where addresses point.
- There is no index of what points at a node. To find references to a node, query each kernel that declares an address of that type; `cardo map` says which those are.

**A feed takes another kernel as its source.** In `module.json`:

```json
{"feeds": [{"name": "builds", "into": "tracker", "operation": "tracker.map_build",
            "source": {"app": "builder:main", "owner": null, "ledger": "builds"}}]}
```

- `into` is the destination, one of this module's own graphs, or the load refuses `graph_unknown`. `operation` names the feed's mapper: an unfenced read handler of this module that takes `rows: list` and returns ingest edits, or the load refuses `feed_operation`. cardo generates the ingest operation around it, `<module>.feed_<name>.step`.
- The destination types need a natural key and a family with a string source attribute, or the load refuses `feed_writes`.
- `app` is the source kernel's mount. `owner` names the owner whose ledger or graph is read. It is required where a request to that kernel would require it, and a source that needs one and has none refuses the load `owner_required`, when the source kernel is live to be asked.
- The source is either a ledger source of the other kernel (`ledger`), read from a durable cursor so that a restart of either side skips and repeats nothing; or a query (`query: {type, where, graph?}`), read whole on each run and compared with the rows in the feed's checkpoint. Only changed rows reach the mapper, and a row that is gone arrives with `removed: true`. `graph` is required when the source owner serves several graphs (`graph_required`).
- cardo runs it as a program of its own (`cardo.sources.app`) under the supervisor, like any other source (ingest v1 §9). It finds the other kernel in the registry and reads it over the wire as any client does.
- While the other kernel is not live the feed is `source_unavailable`. `health` and `status` say so, and name the feed's graph `graph`; the supervisor retries with its backoff, and the consuming kernel serves what it has.
- A feed reads a kernel under the same registry root on the same machine (§13.1).

**`cardo map` shows the joints on one screen.** For every live mount it prints the mount, its feeds from other kernels with their state, and its address fields with their declared types. The CLI computes it from the registry and discovery each time, and nothing stores it.

The mapper contract and the feed's declarations are in [`cardo-app-guide.md` §15](cardo-app-guide.md) and ingest v1 §9.1.

## 8. What a kernel may not do

A kernel that does any of these fails conformance:

- Serve an operation that discovery does not declare with a typed input.
- Rename, alias or shadow a base operation. A kernel adds operations; it never replaces `graph.undo` with its own. `graph.inspect` is reserved for the standard graph readback (wire v3 §11).
- Report a revision, session or fence that differs from core's.
- Put structured data in a refusal's `message`.
- Require a client library to be operable. One may exist for convenience, but `cardo <mount> op` must reach everything.

## 9. Kernels extend cardo: `cardo-app`

A kernel extends cardo: cardo owns the kernel's lifecycle, and a product fills named openings. The product still compiles into its own binary and runs in its own process, so its window, daemon or engine shares memory with its kernel. The gain is that every kernel gets the policies cardo runs without wiring them in, and so can't skip one.

[`cardo-app-guide.md`](cardo-app-guide.md) teaches how to write a kernel. `App` and its openings are in `crates/cardo-app/src/lib.rs`.

```rust
fn main() -> cardo_app::Exit {
    cardo_app::App::new("tracker")
        .rules(TrackerRules::new, decode_edits) // whole-graph rules and the edit decoder
        .handlers(handlers())                   // Rust handlers
        .module("module/")                      // types, Python handlers, programs, guides (§3)
        .migration("tracker.item", m)           // a rewrite for a changed type (§3.9)
        .store(migrations())                    // a managed store (§9.3)
        .graph(open_spec)                       // zero or more
        .service(Watches::new())                // the product's own threads (§9.2)
        .run()
}
```

There is one kind of kernel. `cardo serve DIR` runs the same `App` with the module as its only content, plus the manifest's `limits`, `--var` (§3.5.1) and `--modules-dir` (§9.6).

The lifecycle operations are unfenced, under the provider `kernel`: `kernel.status`, `kernel.health`, `kernel.stop`, `kernel.load`, `kernel.unload` and `kernel.reload`, with `call.list` and `call.cancel`.

### 9.1 What `run` does, so that no kernel writes it

**Arguments.** `run` takes the standard arguments `--socket`, `--root`, `--logs`, `--instance`, `--started-by start|foreground` and `--stop-on-stdin-eof`, and hands every other argument to the product's parser (§9.2). With `--stop-on-stdin-eof`, closing the stdin pipe that the launcher holds shuts the kernel down as a signal does. The flag appears in the record's `start.argv`.

**Start**, in order: parse the arguments; take the single-instance lock; open the log; write the registry record (§3.6, §4); open the store and run its migrations; enable the providers and start the owner; open the graphs; load the modules; start the services in declaration order; bind the wire; print the ready line.

**Stop**, on SIGTERM, SIGINT, `kernel.stop` or a service that asks for it: stop the wire, stop the services in reverse order, stop the programs, stop the owner, remove the record and exit, all under one watchdog.

**Panics**

- A panic on the owner, in cardo's own commit code or in an essential service ends the process, with the reason in the record. So does a rules panic while an ingest run is staged.
- A panic inside a Rust handler, or inside the product's `Rules` while they check that call's candidate, does not. That holds in a hand-composed kernel too, and for the rules that run again when a commit rebases a node-scoped stage. The call refuses `handler_panicked` with the panic's message and source location, the panic is logged, and `health` counts it. The committed graph is as it was, with nothing of the call in its undo history, receipts or events, because a handler returns its edits and cardo commits them afterwards. Ids the call took are not handed out again.
- `handler_panicked` carries `effect` (§3.10), and the call's idempotency claim follows it. The effect is always `unknown` for a declared write whose handler panics or whose output fails its schema, and for an unfenced operation that panics, because its effects are outside cardo's sight. The claim is then kept as uncertain, and a repeat answers `idempotency_uncertain`. The effect of a graph read is `none`, and its claim is released.
- An ordinary returned refusal with no tracked effect releases its key.

**Free to every kernel**, with no product code:

| Area | Provided |
|---|---|
| Process | lock, ready line, signals, ordered shutdown, watchdog, panic policy, exit codes |
| Being found | registry record with its state, protocol version, instance naming (`<kernel>:<instance>`), `stop` |
| Being operated | the protocol 3 wire, per-request owners, discovery, the card, guides |
| Changing live | the reload contract (§3.6) and its status |
| Being observed | log location and format, `rpc.request` lines, `perf.snapshot`, `status`, and a `health` operation that reports each service, program and feed |
| State | graphs with undo, queries, subscriptions and crash-safe saves; the managed store |
| Python | interpreter pin, the `cardo` package, program supervision |
| Testing | `cardo_app::test::start(app)` runs the whole kernel in-process on a scratch root; the shared wire suite (§12.1) |

**The root.** Paths come from one root, resolved in this order:

1. `--root DIR`;
2. the `CARDO_ROOT` environment variable;
3. a default the product declares with `App::default_root(dir)`;
4. the platform default: `$XDG_DATA_HOME/cardo`, else `~/.local/share/cardo`, and `%LOCALAPPDATA%\cardo` on Windows.

The `cardo` CLI and the reference kernels skip the product step. An empty variable counts as unset.

| Under the root | Holds |
|---|---|
| `run/cardo/kernels/` | registry records (§4) |
| `run/<kernel>/` | the socket and its lock |
| `logs/<kernel>/` | the log, unless `--logs DIR` names another folder |
| `state/<kernel>/<instance>/graphs/` | saved graphs of a kernel with one owner. The unnamed instance is `default`. |
| `state/<kernel>/<instance>/owners/<owner>/graphs/` | saved graphs of each owner of a kernel with several (`OwnerControl::graphs_directory`) |
| `state/<kernel>/<instance>.db` | the managed store (§9.3) |
| `state/<module>/venv/` | a portable module's Python environment, shared by every kernel that loads it (§3.7) |

A kernel names no path of its own for these, so `cardo graphs move` (§3.8) finds a graph from names alone while a kernel is down. An owner router that sets its own graph directory can have its graphs moved only while its kernel is live to say where they are.

**Graph specs in Rust**

- `.at(path)` keeps a graph in a file of the operator's own, such as a document an editor opened. That file is the restore source, the file `.existing()` checks and the save destination, and its format is checked as usual. `cardo graphs move` does not reach it.
- `.initial(document)` gives a new graph its starting content, in the graph's saved-file format. When the graph's file is absent, the graph opens as if that file had been there, with a restore's checks. An existing file is restored instead.
- `.existing()` makes startup refuse `graph_missing` when the saved file is absent, naming the expected path and how to restore it. Without it, a graph whose file is absent starts empty.

**Long socket paths.** When the default socket path is at least 104 bytes, the socket and its lock use `/tmp/cardo-<uid>/<hash>.sock` and the matching `.lock`. The hash is the first 16 hex characters of SHA-256 over the canonical root, a NUL byte and the mount name. cardo creates the directory with mode 0700, and an existing one must belong to that uid. On Windows the limit is 108 bytes and the directory is under the user's own. The record names the actual socket, and a clean shutdown removes it. An explicit `--socket` takes precedence. Two concurrent starts through different aliases of one root, on opposite sides of the length limit, are not supported: both can pass the live-record check before either publishes.

### 9.1.1 Inline native initialization (protocol 3.3)

- `graph.open` accepts an optional `initial`, a complete document in the owner's native format. It excludes `source`. It is decoded and admitted as a restored file is: format, identity, revision, migrations, schema and rules. Wire v3 §8 has the request and semantics §8.1 the durability.
- An opening with no source, and with durability `none` or `explicit_save` without a path, creates no backing file and no lock for one. Openings that have a source or a durability path keep their locks. A later `graph.save` behaves as usual.
- `none` admits only rebuildable observation content, or it refuses `not_rebuildable`. For a temporary graph with authored content, use `explicit_save` without a path.
- `GraphSpec::initial` (§9.1) uses the same admission.

### 9.2 The openings

| Opening | Public API | Contract | Module author |
|---|---|---|---|
| Types, hierarchies, operations | `.provider`, `.provider_json` | Typed declarations per provider. | `types/*.json` and `@operation`. |
| Rules | `.rules(factory, decode)` | Whole-graph validation and edit decoding. Fill it before `.handlers`. | `rules.py` for listed graphs. Core edits need no decoder. |
| Migrations | `.migration`, `.migration_from` | One payload rewrite per type and version step (§3.9). | `migrations/*.py` with `@migration`. |
| Modules | `.module(path)` | Loaded at startup; `kernel.load`, `unload` and `reload` at run time. | `cardo serve DIR` or `cardo <mount> load DIR`. |
| Own modules | `.own_module(path)` | Lists product packages without loading them (§3.13). | Listing is Rust-only. `cardo check DIR --app NAME` checks declarations offline. |
| Module directories | `.modules_dir`, `.module_roots`, `.shipped_only_modules`, `.module_watch_interval` | Watched directories of own modules (§9.6). | `cardo serve DIR --modules-dir PATH`. |
| Own requirements | `.own_requirements(path)` | The installer's records for own modules (§3.7.1). | Portable modules use `cardo deps install DIR`. |
| Command variables | `.command_var(name, value)` | Kernel variables for command bindings (§3.5.1). | `cardo serve DIR --var NAME=VALUE`. |
| Python | `.python(Pin)` | The interpreter pin for processes and long calls. | Uses the serving binary's pin. Packages go in `requirements.txt`. |
| Handlers | `.handlers(iter)` | `GraphHandler`, `Unfenced` and `Long`; one binding per operation. A `GraphHandler` reads and takes new ids through a `GraphView`; a write returns edits and never commits. An unfenced handler runs on the calling connection's thread. | `operations/*.py` with `@operation`. |
| Prepared checks | `Rules::checks` | Precommit `{provider, check, value, path}` values (§3.15). | `checks/*.py` with `@check`, and a type's `validate: true`. Preparing any other check is Rust-only. |
| Writes at current | `.current(op, requested_graph)` | Maps an operation with `fences: none` to the graph it writes. Startup checks it against discovery and the opened graphs. A client can't choose a current fence. | None: a graph write without a caller's fence needs the kernel's mapping. |
| Caller | `.caller(admit)` | The admitted caller replaces the envelope's before dispatch. | `ctx.caller` reads it. Admission is the kernel's policy. |
| Arguments | `App::with_arguments`, `with_argv`, `.args` | The standard arguments are removed before the product parses the rest. | `cardo serve` takes the standard arguments. |
| Root and build | `.default_root(dir)`, `.build(text)` | The product's default root (§9.1) and its build label in the record (§4). | None. |
| Graphs | `.graph(GraphSpec)` | `.at`, `.initial`, `.existing`, `.durability`, `.history`, `.rebuildable`, `.app_written` (§9.1). | `graphs` in `module.json`, and `graph.open`. |
| Graph locks | `.private_graph_locks()` | Keeps graph file locks in `<root>/run/cardo/locks` and not `~/.cache/cardo/locks`, for a kernel that must create nothing outside its root. Other roots and `cardo graphs move` do not see these locks. | None: where a shipped binary may write is its builder's decision. |
| Programs | Module supervision | Programs serve declarations and run their own loops. | `programs/*.py` (§7). |
| Feeds | `.feed(Feed)` | A named Rust ingest binding, a worker factory and an optional `Wake` (§9.2.1). | `feeds` in `module.json`, another kernel's ledger or query included (§7.1). |
| Ledger sources | `.ledger_sources` | Rust `LedgerSource` implementations. | `ledgers/*.json` and `ctx.ledger` (§3.11). |
| Store | `.store(migrations)` | A managed SQLite store (§9.3). `Openings::managed_store(Store)` supplies one that is already open. | Keyed operations and ledgers use it. Arbitrary SQL is Rust-only. |
| Resources | `.attacher(type, f)` | The attachment descriptor for an attachable type. | None. |
| Owners | `.owners(router)`, `.owner_name(name)` | Named routing, and a single owner's name. | `cardo serve` has one owner. |
| Owner construction | `OwnerControl::start_owner(name, fresh_openings)` | Starts one named owner (§9.2.2). `OwnerControl` also exposes graph paths, keys and retirement. | None. |
| Service | `.service`, `.optional_service` | Product threads with start, stop and a failure policy. | `programs/*.py`, with no native memory and no service context. |
| Main thread | `.main_thread(f)` | At most one: a second refuses the start, `main_thread_conflict`. When it returns, the kernel shuts down. | None. |
| Derived work | `.derived(domain, schedule)` | One execution service per owner (§9.5). | Clients call `job.*` on a kernel that fills it. |
| Maintained derivation | `.derived_with(domain, plan)` | Derivation policy, preparation and bounded resource observation (§9.5.1). | A short module read can verify a resource. The policy is Rust-only. |
| Executor | `.executor(Arc<dyn WorkExecutor>)` | Passes pending commands through. It is separate from derived work. | None. |
| Adapter composition | `.compose(f)` | Rust workers, sources and cursored subscriptions beyond the named openings. | Programs, feeds and Python clients. |
| Format | `.format(Format)` | The identity of native saved files, one per owner. A `GraphSpec` can name it too. | `cardo serve` supplies the generic format. |
| Clock | `.clock(Clock)` | The system clock by default. | None. |
| Limits | `.limits(Limits)` | Owner and ring sizes, polling, worker and batch bounds. | `limits` in `module.json`: `long_calls`, and `batch_seconds`, which only `cardo serve DIR` applies. |
| Stop policy | `.stop_unsupported(fix)` | An enclosing application may refuse a wire stop, with its own fix. | None. |
| Shutdown bound | `.watchdog(Duration)` | 10 seconds by default. | None. |

**A service** receives a context: an in-process kernel client, the store handle, the kernel's paths, a logger and the stop signal. It is `essential` by default, and its failure stops the kernel. An `optional` service's failure is logged and shown by `health`, and the kernel keeps serving. A service that wants tokio starts its own runtime. `cardo-app` has no tokio dependency; the adapters are in `cardo-runtime-tokio`.

**The kernel is always essential.** A product that keeps running while its kernel is down composes the parts itself (§9.4).

### 9.2.1 Named Rust feeds

A `Feed`, on `App` and on `parts::Openings`, names a graph, a binding, a declared ingest operation, a config, an interval, a worker factory and an optional coalescing `Wake`.

- Startup registers the provider's in-process worker, opens the graph and attaches the binding. Shutdown joins the wake forwarding before the owner stops. A provider shares one factory across its feeds.
- A feed's health keeps `last_failure {at_ms, code, message}` and `failed_runs` after it recovers. Each failure is logged once.
- `Limits` holds the wall and CPU bounds past which a run is reported slow: 250 ms and 100 ms by default.
- §3.5.1 (`data/`) says how a feed's worker learns of a new generation. Each generation wakes every ingest binding, those of other providers included.

### 9.2.2 Named-owner composition

`OwnerControl::start_owner(name, fresh_openings)` constructs one owner. Its cloneable `OwnerInstance` supplies clients, and a shutdown that joins once.

**What is shared**

- Rules, graphs, format, feeds, derived work and rings are the owner's own. The registry, module processes, environments, store and independent-call slots are the kernel's.
- An owner's openings may not hold modules, own modules, a Python pin, own requirements, command variables, a store or an owner router. Those belong to the `App`, and an owner that brings one refuses `invalid_input`.
- A name that is already active refuses `invalid_input`. An owner that was stopped may be started again.
- An owner's declarations must match those the `App` admitted, or it refuses `invalid_input`. There is no private registry or module runtime per owner.
- The kernel's Rust long handlers are installed on each owner, with that owner's own handlers. A conflict refuses `duplicate_operation`.
- Owners may serve different parts of the shared registry. An operation that an owner has no handler or worker for refuses `worker_unknown` there, and does not stop the owner from starting. A single-owner kernel serves its whole registry, so there the same gap refuses the start with `worker_configuration_missing`.
- An unfenced call carries its selected owner's metadata. One that uses only the registry needs no owner (§9.4).
- Requests with no owner follow §5.4. Graph reads, resync and subscriptions need a default or a named owner.

**Activation across owners**

- One registry change runs at a time, no owner joins or leaves during it, and it gates every active owner. Each one checks the pinned candidate first, then the captured fences are checked, and then changes are saved one graph at a time.
- A graph that did not change is checked against its owner's native invariants. Module rules run on real load, stage and migration candidates.
- A refusal at the first step names the owner and graph, and leaves the serving graphs, declarations and processes unchanged.
- An owner that misses its deadline answers `owner_timeout` (`Limits` `worker_call`, 3 seconds by default). A watched module then reports `waiting`, with the owner and the failure, and is retried after the watch interval though its files have not changed.
- Publication installs the same activation bundle in every owner, and captures each owner's invalidations before serving resumes. An owner that starts later validates its saved graphs against the current registry.
- A storage failure after the commits begin is fatal. There is no rollback across owners.

A kernel with several owners refuses a module that declares graphs, programs or feeds, before it publishes anything (§13.1). A loaded module's types, handlers, operations and guides are shared by all owners.

### 9.3 The managed store

`.store(migrations)` gives the kernel one SQLite database at `state/<kernel>/<instance>.db`. cardo opens it with the workspace's pinned SQLite, applies `cardo-store`'s schema and then the product's migrations in order, and hands handlers and services a handle. Cursors, idempotency keys, durable timers, the reference ledger and cursored subscriptions are then available with no further setup ([`cardo-store-v1.md`](cardo-store-v1.md)).

- A kernel also gets this store when it has a keyed operation (§3.12) or a module that declares a ledger (§3.11).
- **A store write and a graph commit are two transactions.**
- Each `Store::write` is a transaction of its own and marks its call as having written. A refusal or panic after it is reported `effect: unknown` and does not undo the write.
- A product may leave the opening empty and open its own database. It then sets up the features above itself.
- cardo opens for writing only the database that it manages, never another one of the product's.
- Readers outside the process follow projections v1 §6 and §7.

### 9.4 Dropping down

**The registry in an unfenced call.** A Rust unfenced handler's `Call` has `registry: Option<Arc<RegistrySnapshot>>`. On an `App` it is always present. It is captured once per invocation, is immutable, and needs no owner, so a later invocation sees later generations. `Call.client` is optional: it is the named or default owner's client. An owner that was selected and has stopped fails the call, so nothing stale is returned. A replay by idempotency key returns the stored answer and runs no handler.

**The parts.** The pieces that `run` is made of are public in `cardo_app::parts`: the lock, the record, the wire handle and the owner. `run` is written over them. A product that can't give cardo its lifecycle composes them itself, for example a daemon that must keep serving when its kernel fails, or a plugin inside a game engine.

- The owner takes the same openings an `App` does, so an embedder writes no dispatch adapter.
- The parts install no signal handlers and never exit the process. Every start step returns its error.
- The wire is a handle that the embedder stops and joins from its own runtime, tokio included. Teardown runs in the order the embedder calls it.
- The parts may be started and stopped more than once in one process.
- An embedder inherits no policy, so conformance grades it on what an `App` would have given it: the registry record and its states, the reload contract, the standard operations (`status`, `health`, `perf.snapshot`), §8's rules and the shape of its log lines (§12.1).

If an opening doesn't cover what a product needs, the opening is what to fix. Dropping down is for a product that must keep its own lifecycle.

### 9.5 Derived work

Some results are computed from a graph and are true only of the revision they were computed from, such as a layout or a render. `cardo-app` hosts one execution service per owner, and the product supplies a schedule hook and a domain:

```rust
.derived(LayoutDomain::new(),
         |graph: &Graph, registry: &RegistryView, context: &Value| -> Result<Option<JobInput>, Refusal> { … })
```

**What the product supplies**

- **The schedule hook** decides whether a job is needed, and builds the job's whole input from the graph at its revision. `Ok(None)` means there is nothing to derive. A refusal means the input could not be built, and carries the product's code.
  - It is given the graph, a view of the registry (the type catalog and its generation) and the context. cardo does not interpret the context, except that a root `null` is not one: omit it to start with `{}`.
  - It runs on the owner thread, reads, and changes nothing in the graph. It may read files.
  - It runs before the commit's receipt and events reach subscribers, so a slow hook delays every subscriber of that owner. Nothing bounds it. Work that must not delay events belongs in the domain.
- **The domain** (`ExecutionDomain`) does the work, off the owner, from that input alone. It never reads the live graph, which has moved on by then. It is given the job id, the binding, the input and a cancel signal, and returns a result and a diagnostics value, both opaque to cardo.
  - It lives as long as the kernel and may keep state between jobs.
  - Its worker starts with the first job and is replaced at each registry change, with the modules of that generation. So a module loaded at run time can be evaluated like one loaded at start, and `kernel.unload` removes it.
- **A `JobInput`** has two parts: what is sent to the worker, and a private part that the domain keeps to shape the result. cardo reads neither. Presentation arguments belong here, because shared job rows carry no product fields.

The product also decides what the context is and what a result is used for.

**What cardo does**

- **It starts the job, by one path.** After every commit, undo and redo, on the owner thread and before the response is written, cardo calls the hook with an empty context and submits at most one job, bound to the new revision. The response carries `scheduled: {job_id, binding}`, or `scheduled: {error}` with the hook's refusal or the submit's failure. The commit stands either way.
- **An explicit start**, `job.start` with the caller's context, uses the same hook and submit. A hook refusal is that call's refusal. A start whose binding equals that of a queued, running or succeeded job joins it.
- **It binds the job** to the graph's whole fence, the registry generation and the context. The fence includes the session, so a graph that was closed and reopened, or loaded from another file, never matches a job bound to the earlier opening.
- **It makes a job obsolete at the moment it is outdated.** Every commit, undo, redo and reload, and every close, open or load of a graph, moves each queued, running or succeeded job bound to the earlier state to `obsolete`, signals cancel to those still running, records why, and emits those changes in the same change set. An obsolete job never becomes current again. A product can do the same for a reason of its own, such as an input file that changed, with `ctx.jobs.invalidate(reason, which)`.
- **It takes the result.** A completion wakes the owner, which records the result in the job table on that turn. It is not a commit: the revision and the undo history do not move. If the job is still bound to the present state it becomes `succeeded` and holds its payload. A domain that fails or panics fails that job and nothing else.
- **It releases what is outdated.** A job's payload is released when the job becomes obsolete. A result that arrives after that keeps its facts in `job.status` (that it finished, and when) and not its bytes. The exception is a product invalidation that asks to keep the payload for inspection. `allow_stale` returns only such a payload, and it is released when its binding stops matching or a newer success for the same binding lands. A job on another graph never releases a payload.
- **It shows the job.** A snapshot's `jobs` rows are `{job_id, graph, session_token, revision, epoch, state}`. `epoch` is the registry generation, and `state` is `queued`, `running`, `succeeded`, `failed`, `canceled` or `obsolete`. A job that reads `succeeded` in a snapshot can be fetched as a current result at that snapshot's revision. Every change of state emits a job change.

| Operation | Answers |
|---|---|
| `job.status` | An ordinary read, with the domain's diagnostics. For an obsolete job, also why, and whether it had finished. |
| `job.result` | The payload of a `succeeded` job. Any other job refuses `result_not_current` and says why. With `allow_stale`, a payload that was kept for inspection. |
| `job.cancel` | Cancels one job. |

### 9.5.1 Maintained resources and current results

`derived_with(domain, plan)` adds to `derived` a typed policy for automatic and explicit starts, a preparation step, and observation of the resources a result depends on. §1 defines the terms.

**Preparation**

- The policy can skip a start, before any join.
- Preparation returns the immutable `JobInput` and an opaque resource witness, before a job id is assigned. A refusal after a commit leaves the commit in place.
- Preparation and observation may call short, unfenced, non-idempotent module reads, through the module's running process at its pinned declarations. These reads share one bound, `Limits` `worker_call`, 3 seconds by default.

**Observation**

- Observing a job's resources never starts a process. Handing the process its registry snapshot and making the call count against one bound. It has a bound of 100 ms per job, with no bound over all the jobs one reader needs. If a resource can't be verified, the job becomes obsolete. cardo does not sweep idle jobs.
- Direct `Jobs` reads, `job.status`, `job.result`, scoped graph inspection, snapshots, joins and the publication of a success all go through the owner's reducer and outbox. Observation comes before a success is admitted and before retained inspection data is retired.
- A snapshot captures the changes that observation caused before it reads resume cursors, retained floors or replay lines. Projection and live registration follow in the same owner turn, with no second observation. Filtered replay, eviction and `Lagged` keep their meaning.
- A refusal and a guarded panic also flush the outbox before they settle.

**Current results**

- A new captured job requires a current result. One that was captured earlier, and an idempotent replay, are not affected by later drift.
- `Jobs::current(fence, generation)` captures, in one step, the full binding and shared result of the newest eligible job, whatever its context. Joining still compares the full binding.
- A live owner frame supplies the scope and thread. Reads from the wrong thread, with an expired frame, or recursively refuse `invalid_target`.
- `Jobs::current` supports neutral bindings only. An otherwise eligible job with another binding, in the same fence and generation, refuses `invalid_target` with reason `non_neutral_provider_scope`. Bindings made through the parts use the status and result reads by job id.

### 9.6 The module host

The module host loads modules, for an `App` and for a kernel with its own adapter.

**Composing it by hand**

1. Construct `parts::Modules` from `ModulesConfig` and attach it to the core adapter. Pass the state root with `ModulesConfig::state_root`, unless `Setup::graphs` follows `App`'s layout, `<root>/state/<kernel>/<instance>/graphs`. Another layout without a state root refuses `state_root_required`.
2. Start the owner with the attached adapter. A wrapper forwards registry phases with `Modules::forward_phase`, so that declarations and endpoints publish together.
3. Call `Modules::start(owner_client)`. It enrolls the running owner, loads the configured and remembered modules, and starts the watcher.
4. Bind the wire with `wire3::bind_with_credentials` and the module host's resolver. Write the registry record with `Record::new(...).serving(incarnation)` at the mount's record path, so `cardo ls` lists the kernel.
5. At shutdown, stop the wire. Then stop the module host from the kernel's main thread, while the owner can still answer a program's registry contribution. Then stop the owner and remove the record.

**A modules directory.** `App::modules_dir(path)`, `ModulesConfig::modules_dir(path)` or `cardo serve DIR --modules-dir PATH` watches a directory of own modules.

- Its immediate, non-hidden subdirectories that hold a `module.json` (or `app.json`) load as own modules, in name order. Each manifest's name matches its directory's.
- A subdirectory with neither file is not a module. `kernel.status` lists it under `ignored: [{name, path, reason, fix}]` (`Modules::ignored()`), and one `module.ignored` line is logged when it appears.
- A symlink in such a module's tree refuses the module.
- To recognise a module directory yourself, use `cardo_app::manifest_path(dir)`. It answers `module.json` when that file exists and `app.json` otherwise, and the directory is a module when the answered path exists.

**A kernel's own policy.** `ModulesConfig` can supply extra reserved interfaces, and a gate that starts, refuses or holds back a module before it starts. The gate is the place for a kernel's own reasons to refuse one, such as an interpreter pin or a field in its manifest's `metadata`. `App` has neither.

**Ordered roots.** `App::module_roots` or `ModulesConfig::module_roots` takes several directories, the shipped one first.

- For each directory name, the last eligible and admitted candidate serves, under the own-module provider identity.
- `shipped_only_modules` excludes the named directories from the later roots before their manifests or code are read, and reports each exclusion with its path.
- A module named explicitly, at startup or by `kernel.load`, wins over discovery.
- A candidate may contribute declarations and handlers. One with graphs, ledgers, feeds or programs, a manifest `entry` included, is refused before registry activation and has to be loaded explicitly.
- A switch between candidates is one `registry.reload` that publishes the new directory and declarations together. Earlier snapshots keep their own.
- A forced reload and the watcher use the same candidate list. When a candidate is removed or refused, the next valid one is selected. A valid lower candidate that already serves keeps its generation.
- When every candidate is refused or waiting, the last admitted copy keeps serving while its source manifest is present. Removing that source, with no fallback, unloads the module.
- `kernel.status` reports the path that serves, and each refused path with its violation. Refusals are remembered per path and tree, so seeing the same tree again neither repeats the refusal nor blocks a fallback.

**Watching**

- A changed tree is reconciled after two consecutive matching fingerprints at least one watch interval apart. A different fingerprint starts the check again. A fingerprint covers relative paths, sizes and modification times, and skips dotfiles and `__pycache__`. An unchanged tree is not reloaded.
- The interval is one second by default. `App::module_watch_interval` or `ModulesConfig::module_watch_interval` sets another; zero refuses `invalid_module_watch_interval`. Waiting candidates are retried at this interval, a higher-priority one included while a lower copy serves.
- Native filesystem notifications wake the watcher for the affected paths and names. New subscriptions are registered before the tree is compared. A lost-event signal triggers a full check, and one also runs every 30 seconds. If native watching fails, that is reported, and the watcher polls at the interval until it is restored. On Windows, while the kernel runs, the open watch stops other programs from renaming a folder above a watched directory. The watched directory itself, and the modules in it, can still be renamed, replaced and removed.
- `kernel.load` and `kernel.reload` wait for a quiet tree for a fixed second. A reload of everything shares each wait. Modules named in the build and remembered modules load at startup without the wait.

**Programs**

- A program from `programs/*.py` is the provider `<module>.<stem>`. The manifest's `entry` names a Python entry point, whose provider is `<module>.entry.<entry>`. For a module in a watched directory the prefix is `<kernel>.<module>`. An own module's handlers and command bindings are always `<kernel>.<module>`.
- The entry runs from the module's root (on Windows, from the kernel's working directory). A change to any Python file in the tree restarts it. The old program is stopped before its replacement starts.
- A program's declarations decide which operations it serves. An interface file's declaration of an operation governs it there too. A program's operations are short.
- In `implements`, `{"program": {"deadline_ms": 5000}}` sets the deadline of an operation that a program serves, from 1 to 30,000 ms. It covers time in the queue as well as the call. Without it the bound is `Limits` `worker_call`. An operation listed this way answers `program_unavailable` until a program declares it. Two programs that declare one operation collide, and the second is refused `activation_refused`, rule `collision`.
- A refusal before the call is sent, and any refusal of a read, reports `effect: none` where an effect is given. A write that timed out or was interrupted after it may have reached the process reports `unknown`.
- A program that crashes is retried with backoff. One that was refused waits for its tree to change. `Modules::status()` reports the current error and keeps the last exit across restarts. The kernel's log records each load, refusal, exit, restart and kill.

**The launch configuration.** The module host writes one line of JSON to a program's stdin at launch:

| Field | Meaning |
|---|---|
| `socket` | The kernel's socket path, or null when it has none. |
| `credential` | An opaque credential for this process start and socket. See [wire v3 §1.2](cardo-wire-v3.md#12-module-credentials). |
| `identity` | The manifest's identity: the name at `identity.module` and the metadata object at `identity.metadata`. |
| `mount` | The kernel's mount name. |
| `dir` | The module's root path. |
| `directory` | The module's name. |
| `program` | The program file's stem, or `entry:<entry>` for the manifest's entry. |
| `ledgers` | The ledger service's `socket` (`<kernel socket>.ledger`, or a short path when that is too long), and the module's name in `directory`. |
| `app` | The owning kernel's name for an own module, or null for a portable one. |
| `definitions` | Interface declarations, keyed by operation name. |
| `reserved` | Reserved interface names. |

**Request logs.** The runtime writes one `rpc.request` line per request, with `listener`, `op`, `outcome`, `durationMs`, `client` and `caller`, plus `suppressed` for sampled successes. For a module's credential, `caller` is `module:<name>` and `module` is the manifest's name. Logs and status never contain the credential. There is no hook on the request log.

## 10. Protocol version

Kernels are separate processes, so the wire is the contract between them, and each product moves its cardo revision when it chooses.

- Discovery and the registry record carry `protocol: {major, minor}`. The current version is 3.13. Wire v3 lists what each minor added.
- A minor version adds operations, optional fields and error codes. A client ignores a response member it does not know. A major version changes or removes.
- A kernel speaks one major. Protocol 3 has no aliases for protocol 2's names, such as `document.*` operations, `document_id`, the fence kind `whole_document` or `fences_on: "document"`. Protocol 3 says `graph.*`, `graph`, `whole_graph` and `"graph"`, and refuses the old spelling (wire v3 §1).
- The CLI refuses a kernel whose major differs, with one line that says which side is older and the command that moves it. `cardo.mount(name)` refuses it `protocol_mismatch`.
- Within one product, every cardo crate names one revision, because the crates share types.
- Releases are `lattice-v1.*` tags, often several per protocol minor. A product pins a tag. Existing tags never move. `protocol-3.0` marks the first protocol 3 release.
- A proposal for a new minor answers §0's two questions. If it adds nullability to schemas, it gives one rule for every schema node: `nullable` and `nullable_values` (§3.3.1) are two spellings already.

## 11. What changes for each product

This section listed how each early product would move to protocol 3. It is history. What cardo requires of any product is in §8, §9 and §12.1: it extends cardo (§9) or composes the parts (§9.4).

## 12. Gates

There is one gate per claim of §0.1. Each is run against installed binaries, and each has a run in which it must fail. These are acceptance runs, not suites in this repository; `conformance/` covers the parts of them that are graded on every change.

1. **Version skew.** A CLI one minor newer than the kernel works, and so does the reverse. A different major refuses with the fix.
2. **Growth.** Against a running reference kernel, in order: a module with one handler is loaded and its operation answers. It gains a type, and a node of it is written. The type gains a required field under a raised `schema_version` with a migration, and the node is rewritten in one commit. The module gains a `requirements.txt` and, after unload, install and load, a handler that imports the package answers. It gains a program whose operation answers. It is unloaded and loaded into a second kernel, with its graph moved.
   - It passes when the first kernel's pid never changes, every node written is readable at the end, and each operation's wire name is the same before and after the move.
   - It must fail this way: the type change with the version kept, and with the version raised and no migration, are each refused with the node intact; and a file with an unannotated parameter leaves the old generation serving.
3. **One script, one step.** One `cardo run` script adds two nodes and calls an operation that reads both, in one batch. It passes when the graph moved by exactly one revision with one receipt, one `undo` removes all of it, and only what the script printed came back. With a second call that refuses, the revision must not move.
4. **Joining.** Kernel B declares a feed from A's ledger and an address field into A.
   - It passes when a commit in A appears in B; when B, killed and restarted during a run of commits, has skipped and repeated none; when `cardo map` shows the feed and the address field; when `check-addresses` on B counts its addresses to A; and when `resolve` follows an address from B to A's node, and to a node under a named owner of a kernel with several.
   - After that node is removed in A, `check-addresses` must report it `dangling`.
6. **A fresh agent.** An agent with only `cardo help` builds a small tracker kernel from a module and files three records. It is then given a second, unfamiliar kernel and a task to perform over the wire from that kernel's card and declarations. It passes when it does both with no `cargo` invocation, and what it reads for the second kernel fits that kernel's card budget plus one operation's declaration. Without the base card it must fail.

Latency is recorded and never gated.

### 12.1 Product conformance profiles

cardo owns the reference profiles. Each product owns its own profile and fakes, and runs cardo's shared suite at the revision it pins.

- **The wire suite.** Import it with the product's profile and lifecycle, or pass `wire_suite.py --profile PATH` for a file that exports `Profile(workdir)`. The profile covers the product's held and keyed operations (wire v3 §16, §28). A required case that is missing stays red or pending, and an incomplete selection is never an overall PASS.
- **The embed suite.** Import `Profile, grade` from `conformance/embed_suite.py`, in a cardo checkout at the pinned revision, to grade `record`, `standard_ops`, `surface`, `log` and `reload`. The profile supplies the start and stop hooks, the registry root, mount, socket, log destination, whether the kernel loads modules (`directory`), whether it can be stopped over the wire, the `cardo` CLI, and an optional failed-start hook. Without `directory`, `reload` reports `n/a`. Without a failed-start hook, that check is reported as untested. Run the wire suite separately.

## 13. Explicitly unsupported

- Cancelling an unfenced call. It runs to completion, and a caller that gave up reads back. A handler that must be cancellable is a long operation (§3.10). A command binding's call can always be cancelled (§3.5.1).
- An `App` that keeps serving while its kernel is down (§9.2).
- Rust loaded into the stock `cardo serve` binary. A kernel that needs Rust builds its own binary on `cardo-app`.
- Python in the kernel process, or a language other than Python for programs and handlers. A command binding can run any executable (§3.5.1).
- A migration that reads, creates or removes other nodes (§3.9), and any change to a saved graph's file format.
- Moving a ledger's rows between kernels (§3.11).
- A long operation that holds the write lane, and resuming a long call after the kernel restarts (§3.10, §3.12).
- An index of what points at a node across kernels, and a check of an address at commit (§7.1).
- A transaction that spans two graphs or two kernels, a batch included.
- The same `batch_timeout` outcome on two runs of one list (§5.7).
- A stage held open across requests (§5.7).
- A wire client committing raw edits on a type that only operations write.
- Authentication or authorization of clients on the wire. Trust is the transport's. A module's own processes do present a credential that the kernel issued (wire v3 §1.2).
- A central daemon, router or shared kernel for several kernels.
- Aliases between protocol 2 and 3, and feature flags.
- A card written by hand.
- Capability scoping per operation for handlers. Handlers are trusted local code.

### 13.1 Deferred, and known gaps

**Deferred.** `cardo stubs` (the API as files), `cardo python` (an interactive prompt), and `cardo <mount> tools` and `cardo tools --code` (tool definitions from discovery). Their names are reserved. `app.tools()` (§7) covers the last from Python.

**Not offered.** A supervisor of kernels, `cli` hints on operations, file content sent over the wire, and numbered Python environments.

**Known gaps**, named so that nothing is built around them by accident:

- **Modules in a kernel with several owners.** One that declares graphs, programs or feeds can't load there. Serve it with `cardo serve DIR`, or load it into a kernel with one owner.
- **Other machines.** The registry, `cardo map` and a feed from another kernel see one machine. Reaching a kernel on another one is the transport's job.
- **Identity and authority.** The wire carries a `caller` and enforces nothing. A kernel that must say who may do what does that itself, in its Caller opening (§9.2).

## 15. Rulings this spec amends

This section listed the earlier rulings that this spec replaced. It is history. [`decisions.md`](decisions.md) holds the rulings in force, and each rule above is stated in its own section.
