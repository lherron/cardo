# Writing a cardo kernel

A kernel is a program you build on cardo. cardo runs its lifecycle, keeps its state as typed graphs and serves it on a local socket. You fill named **openings** with your own types, operations, rules and threads. The kernel compiles into your own binary and runs in your own process.

Start with [Quick start](#quick-start). The rest of the guide is for looking things up: §3.2 lists every opening. The terms are defined in [`cardo-lattice-v1.md`](cardo-lattice-v1.md) §1. The specs own the rules, and this guide owns the how-to.

You may not need Rust. A kernel can also be a directory of JSON and Python that `cardo serve DIR` runs: see §11.

## Quick start

This makes a kernel with one type, one operation and one rule, in a crate of its own. You need Rust 1.95 or newer, a C compiler (SQLite is built from source) and `jq`.

```sh
cargo new notes && cd notes
```

`Cargo.toml`:

```toml
[package]
name = "notes"
version = "0.1.0"
edition = "2024"
rust-version = "1.95"

[dependencies]
cardo-app = { git = "https://github.com/lherron/cardo", tag = "lattice-v1.41" }
cardo-core = { git = "https://github.com/lherron/cardo", tag = "lattice-v1.41" }
im = "15"            # `Rules::validate` receives the nodes as an `im::OrdMap`
serde_json = "1"
```

`src/main.rs`:

```rust
use cardo_app::{App, Exit, GraphHandler, GraphSpec, OperationResult, decode_core_edits};
use cardo_core::{
    Context, CoreEdit, CoreRules, Format, Refusal, Rules,
    graph_data::{Candidate, Node},
};
use serde_json::{Value, json};
use std::{collections::BTreeSet, sync::Arc};

/// The rule: no two notes share a title.
struct NotesRules;

impl Rules for NotesRules {
    type Edit = CoreEdit;

    fn apply(
        &self,
        candidate: &mut Candidate,
        edits: &[CoreEdit],
        context: &Context,
    ) -> Result<(), Refusal> {
        CoreRules.apply(candidate, edits, context)
    }

    fn validate(&self, nodes: &im::OrdMap<String, Arc<Node>>, _: &Context) -> Result<(), Refusal> {
        let mut seen = BTreeSet::new();
        for node in nodes.values().filter(|n| n.type_name == "notes.note") {
            let title = node.payload["title"].as_str().unwrap_or_default();
            if !seen.insert(title) {
                return Err(Refusal::invalid_fix(
                    "title_taken",
                    "title",
                    format!("another note is titled {title:?}"),
                    "choose a title no other note has",
                ));
            }
        }
        Ok(())
    }
}

/// The type and the operation, as data. Clients read these through discovery.
fn declarations() -> Value {
    let title = json!({"kind": "string", "nonblank": true, "description": "The note's title."});
    json!({
        "provider": "notes",
        "version": "1",
        "node_types": [{
            "name": "notes.note",
            "schema_version": 1,
            "root": true,
            "description": "One note.",
            "payload": {"kind": "object", "fields": {"title": title}, "required": ["title"]}
        }],
        "operations": [{
            "name": "notes.add",
            "description": "Add a note.",
            "input": {"kind": "object", "fields": {"title": title}, "required": ["title"]},
            "output": {"kind": "object", "required": ["id"], "fields": {
                "id": {"kind": "string", "description": "The new note's id."}
            }}
        }]
    })
}

fn main() -> Exit {
    let add = GraphHandler::new("notes.add", "notes", |view, context, args| {
        let id = view.provision(1, Some("note")).remove(0);
        let payload = json!({"title": args["title"]});
        let note = Node::new(&id, "notes.note", 1, "notes", payload).rooted(context);
        Ok(OperationResult::write(
            json!({"id": id}),
            vec![CoreEdit::Create(note)],
        ))
    });

    App::new("notes")
        .rules(|| NotesRules, decode_core_edits)
        .provider_json(declarations())
        .handlers([add])
        .graph(GraphSpec::new("notes", Format::new("notes", 1)))
        .run()
}
```

Install the `cardo` command from the same tag, choose a directory for the kernel's files, and start the kernel. It stays in the foreground and prints one line once it accepts calls.

```sh
cargo install --git https://github.com/lherron/cardo --tag lattice-v1.41 --locked cardo-cli
export CARDO_ROOT=/tmp/notes-root
cargo run
```

In a second terminal, call it:

```sh
export CARDO_ROOT=/tmp/notes-root
cardo notes card                                  # what the kernel offers
FENCE=$(cardo notes query | jq -r .fence)         # every read returns a fence
cardo notes op notes.add '{"title":"Milk"}' --fence "$FENCE"
```

The write answers with its result, a receipt and the next fence. Two calls that refuse, and change nothing:

```sh
cardo notes op notes.add '{"title":"Eggs"}' --fence "$FENCE"   # stale_revision: the graph has moved
FENCE=$(cardo notes query | jq -r .fence)
cardo notes op notes.add '{"title":"Milk"}' --fence "$FENCE"   # title_taken: the rule
cardo notes undo --fence "$FENCE"
cardo notes stop
```

The graph is saved under `$CARDO_ROOT/state/notes/`, so the next `cargo run` starts from the last commit. From here:

- §3.2 lists the openings, §5 covers handlers, and §3.4 covers your own threads.
- §3.10 runs a kernel inside a test.
- `crates/cardo-ui/src/main.rs` is the shortest kernel in this repo. `crates/cardo-proof/src/app.rs` shows workers, ingest, ledger sources, a service and several owners. `crates/cardo-proof/src/fixture.rs` shows unfenced handlers, failing services and a panicking handler.

## 1. Pin cardo by git rev

A product depends on cardo through git, at one revision, never through a path:

```toml
[workspace.dependencies]
# For local work against a cardo checkout, patch it on the command line:
#   cargo build --config 'patch."https://github.com/lherron/cardo".cardo-app.path="../cardo/crates/cardo-app"' ...
cardo-app = { git = "https://github.com/lherron/cardo", rev = "<sha>" }
cardo-core = { git = "https://github.com/lherron/cardo", rev = "<sha>" }
cardo-runtime = { git = "https://github.com/lherron/cardo", rev = "<sha>" }
```

- **Every cardo crate names the same `rev`.** The crates share types (`cardo-runtime` re-uses `cardo-core`'s `Graph`, `Refusal` and declarations). Two revs give two copies of `cardo-core`, and the types don't unify.
- **The rev is reachable from a branch pushed to `github.com/lherron/cardo`.** `Cargo.lock` records the full sha.
- **Pin a lattice tag by its commit, or by `tag =`.** Either `rev = "<sha>"` with the tag's commit, `git rev-parse 'lattice-vX^{commit}'`, or `tag = "lattice-vX"` in place of `rev`. Both lock the same commit. A bare `git rev-parse lattice-vX` returns the annotated tag's object, not its commit: Cargo accepts it and locks the commit, so anything that compares the `rev` string to a checkout's HEAD fails.
- **Bump deliberately.** Change every `rev` in one commit, rebuild, and run the product's own acceptance, which includes cardo's wire suite against the kernel.
- **Local work patches on the command line.** A committed `path =` dependency is never the pin.
- **Declare the dependencies in the workspace, and inherit them in the crates** (`dep.workspace = true`).

### 1.1 What a pin move can break

The wire only adds within protocol 3, but the Rust API has changed in a few places a product meets at compile time. Each is listed with the tag that first carries it:

- **Protocol 2 is gone** (7f18ad8, before lattice-v1.3). The protocol 2 server (`cardo_runtime::wire::bind`) and its reference profiles were retired, so a kernel serves protocol 3 only. A product that kept its own protocol 2 serve mode deletes it. A protocol 2 client meets a removal, not an addition.
- **`Refusal::InvalidCandidate` has a `details` field** (e54d8a1, before lattice-v1). An exhaustive pattern on the variant needs `..`. `Refusal::with_details` sets it.
- **`OperationDeclaration` has `errors`** (lattice-v1.5, wire 3.8). A struct literal needs the field or `..Default::default()`.
- **`wire_suite.FoundryProfile` is gone** (7f18ad8). A product conformance profile that subclassed it fails at import. Subclass `wire_suite.GenerationFixture` ahead of `CardoProfile` (`class MyProfile(GenerationFixture, CardoProfile)`): it carries the `wiresuite-gen` generation fixture, the generic edit kinds and no idempotent operation, which is what FoundryProfile supplied (lattice-v1.19).
- **`wire_suite.V2_CLASSES` is now `SOCKET_CLASSES`** (7f18ad8), with the same members. `V2_CLASSES` is kept as an alias from lattice-v1.20; before that, a profile that lists classes by it fails with AttributeError.
- **A start no longer touches the graph's directory for a non-durable graph** (5ae9f7b, lattice-v1.3). Graph file locks live in `~/.cache/cardo/locks`, and a `Durability::None` graph writes nothing and takes no lock at start. A negative control that planted a file at `state/<kernel>/<instance>/graphs` to fail a start now starts cleanly; fail the bind instead, with a directory at the socket path (`bind_failed`, after the record is written).
- **`socket2` 0.6.7 or newer** (1ce99fa, lattice-v1.31). A lock file that holds an older `socket2` does not resolve; run `cargo update -p socket2`.
- **`cardo-agent` depends on `cardo-local`** (1ce99fa, lattice-v1.31). A product check that allows `cardo-agent`'s dependencies by name goes red until it allows the crate. It holds the local socket streams and has no dependencies of its own on Unix.
- **`_serving_record` moved from `wire_suite` to `wire_product_profiles`** (f460d5c, lattice-v1.26). A product profile that imported it from `wire_suite` fails at import. Import it from `wire_product_profiles`; after lattice-v1.40 it is public there as `serving_record`, and the old name still works.
- **`persist::lock_graph_file` and `lock_destination` take the lock directory** (a0edb52, lattice-v1.38). Pass `None` for the user's shared directory.
- **A fenced Python write handler that queries a type refuses `stale_read` when that type changes before its commit** (de6ff4b, lattice-v1.40). Creating, removing or changing any node of the type counts, even one the query's filter left out; an untyped query covers every type. A handler that reads every node now refuses on a concurrent create it used to commit past.
- **Descriptions are not stable across minors.** Operation, type, error and guide descriptions may be reworded at any tag (lattice-v1.12 swept "extension" to "provider" and "module"). Names, codes and schemas only add. A product that generates code from live discovery either leaves descriptions out of what it compares, or regenerates on each pin move.
- **Run cardo's suites at your pin, not from the shared checkout.** A cardo checkout on `main` moves past every tag. Import the suites from Cargo's own git checkout of the pinned commit (`~/.cargo/git/checkouts/cardo-*/<short rev>/conformance/`, §3.11), which a build of the product creates. `~/.cargo/lib/cardo/conformance/` is the installed CLI's copy, at the CLI's version, not your pin. A product with no write operation of its own can still grade query, replay and perf: its profile sets `write_op = "graph.batch"`, answers `node.set` and `node.remove` calls from `put_edit` and `remove_edit`, sends them as the batch's `calls` in `write`, and enables scratch `edits: generic` types in `setup` to write to.

Not a break, but asked on every move: module hosting is opt-in. `cardo-app` has no file watcher of its own, and `parts::Kernel::start` without a `ModulesConfig` (or an App without `.modules_dir()`) hosts no modules, so a kernel that loads none needs no change for them.

A pin move that meets a break not listed here reports it to cardo's forward-fix ledger, and the list grows by one line.

## 2. Which crates to compose

| Crate | What a product takes from it |
|---|---|
| `cardo-app` | `App` and its openings, `Service` and `Context`, `GraphSpec`, `Unfenced` and `Call`, `Limits`, `Exit`, the record (`record`), `test::start`, and the parts for dropping down (`parts`, §3.11). |
| `cardo-core` | The `Rules` trait, `Graph`, `CoreEdit` and `decode_core_edit` (`crates/cardo-core/src/graph.rs`), `Refusal`, `Context` and `Format` (`lib.rs`), and the declarations in `registry.rs`: `ProviderDeclarations`, `OperationDeclaration`, `OperationFences`, `OperationEffect`, node types, families and `Schema`. |
| `cardo-runtime` | `GraphHandler`, `GraphView` and `OperationResult` (re-exported by `cardo-app`), `CoreAdapter` for the `compose` opening (§3.2), `KernelClient` and the request types (`service`), ledger sources (`ledger`). |
| `cardo-store` | Primitives over the product's own SQLite connection: `migrate` and `schema()`, `cursors`, `idempotency`, `retention`, `timers`, the `ledger` trait, reference ledger and conformance kit (§9), cursored subscriptions (`subscribe`), and the read-only open for a store the process does not own (`foreign`, §9.8). Rules: `docs/cardo-subscriptions-v1.md`. The managed store opening (`docs/cardo-store-v1.md`) supplies this setup. |
| `cardo-execution` | `WorkerConfiguration`, only if the product runs programs (Python providers, ingest sources) composed by hand. |
| `cardo-runtime-tokio` | `AsyncKernelClient`, `SubscriptionStream`, `ResumeStream`, `spawn_wire` and `WireTask`, for a product on tokio (§7). `cardo-app` itself takes no tokio dependency. |
| `cardo-agent`, `cardo-agent-contracts` | The durable effect wire for agent tools (`docs/cardo-agent-v1.md`). Kept for Arris and Foundry until they convert; a new kernel does effects as idempotent unfenced operations instead (design §3.12). |

Copy `nonvisual-domain`'s shape for a new kernel crate: declarations, rules and handlers in a library crate the binary composes. The split keeps the kernel testable without a socket.

### 2.1 Live-kernel operations in a product CLI

Each product owns its CLI. For shared live-kernel operations, pin `cardo-client`
at the same revision as the product’s other cardo crates.
It depends on `cardo-app` and is intended for products that already embed a
kernel. A product CLI can give these functions its own command names and
choose how to present the returned values and failures.

- `mounts` lists the addressable owners, with an option to include non-live
  registry records. `status` reports a kernel's state and carries any recorded
  start failure when a mount is down.
- `card` returns the whole or module-scoped discovery card, including its
  rendered text. `describe` returns a single operation or type declaration.
- `call` invokes a declared operation with JSON arguments and an optional
  fence. Pass the fence from `query` or `get` directly to `call`.
- `stop` asks the kernel to shut down and waits for its lock to be released.

Pass a registry root and parse addresses with `Address::parse` using
`<mount>[@<owner>][/<graph>]`. Match on `Failure` to distinguish a refusal,
a non-live mount, a transport failure, and a write whose outcome is unknown.
`exit_code` is available for a caller that wants the developer CLI's codes.

A CLI written in another language can run the `cardo` binary for the same
verbs and read its JSON and exit code. The binary spells `mounts` as `ls`
and `call` as `op`.

## 3. The kernel

### 3.1 What `run` does, so that no kernel writes it

`App::run` (`crates/cardo-app/src/lib.rs`), in order:

1. Parses the standard arguments (§3.6). Anything else is a usage error, exit 2, unless the kernel parses its own (§3.7).
2. Refuses a name that is one of the CLI's commands or base verbs (`cardo_app::RESERVED_NAMES`) with `name_reserved`, and a name that is not lowercase letters, digits, `-` and `_` with `name_invalid`. The refusal is one JSON line on stderr; exit 1; no lock is taken and nothing is written.
3. Takes the single-instance lock beside the socket. Another instance holding it: one line on stderr, exit 75, nothing written. A live record of the same mount on another socket: the same.
4. Writes the registry record with `state: "starting"` (§3.8), then opens the log (`logs/<kernel>/kernel.log`) and routes the runtime's own lines (`rpc.request`, slow runs, panics) into it.
5. Starts the owner with the rules and handlers, enables every provider, and opens every graph. An operation input field with no description refuses here, `activation_refused` with rule `undescribed_argument`, as the wire refuses it at `registry.enable`. The refusal names each operation and input field path on its own line.
6. Starts the services in declaration order (§3.4).
7. Binds the protocol 3 wire, rewrites the record as `"serving"` and prints the ready line, `{"status": "serving", "socket", "pid", "mount", "protocol", "graphs"}`, on stdout. Loggia's supervisor reads the first stdout line and requires `status == "serving"`. The ready line means accepting: a projection still bootstrapping says so through its graph's `bootstrapping` flag (§10), not by delaying the line.
8. Runs the main-thread service, if there is one (§3.5), and waits.

Any step from 5 on that refuses rewrites the record as `"failed"` with `failure: {at, code, message, fix, log}`, prints `start refused: <code>: <message>; fix: <fix>` on stderr, and exits 1. The record stays, so `cardo <mount> status` can say why after the process is gone.

It stops on SIGTERM, SIGINT, `kernel.stop` over the wire, a service asking (`Context::request_stop`), the main-thread service returning, or an essential service failing. The order is always the same, under one watchdog (10 s, `App::watchdog`): stop the wire (every connection closes and the socket file is removed), then the main-thread service, then the services in reverse order (each one's stop signal is set, its `stop` runs, the threads it spawned are joined), then the owner and its programs. A clean stop removes the record and exits 0. A stop on a failure rewrites the record as `"failed"` with the reason and exits 1. Past the watchdog the process exits 1 naming the reason. The lock is released last, so a new start never races the record.

A panic on the owner thread outside a handler (in commit code) ends the process with exit 101; `run` writes `owner_panicked` into the record first. A panic inside a Rust handler or inside `impl Rules` while it stages does not (§5.1).

### 3.2 The openings

`App` builder openings are optional. `Rules::checks` and `OwnerControl::start_owner` are the related rules/control openings. The lattice spec §9.2 maps every opening to its module author path or Rust-only boundary.

| Opening | Method | Notes |
|---|---|---|
| Rules | `.rules(factory, decode_edits)` | `impl Rules` (`cardo-core`), with the decoder for edits a worker proposes. Call it first: it changes the type the graph handlers are written against. With none, the kernel has core edits only (`CoreRules`, `decode_core_edits`). |
| Types, operations | `.provider(&ProviderDeclarations)`, `.provider_json(Value)` | One per provider, enabled in order. Every operation input field needs a `description`. |
| Handlers | `.handlers(iter)` | `GraphHandler`s for operations on a graph, `Unfenced` for operations with none (§5). One handler per operation. |
| Store | `.store(cardo_store::Migrations)` | Opens `state/<kernel>/<instance>.db` and migrates it; idempotent declarations enable it automatically. Services use `Context::store`, graph handlers `GraphView::store`, unfenced handlers `Call::store`. |
| Graphs | `.graph(GraphSpec)` | Opened at start from `state/<kernel>/<instance>/graphs/<graph>.doms.json`, restored when the file exists. The spec carries the file's format; a file without it, or with another, refuses `format_required`. Every graph of one owner has one format, or the start refuses `format_conflict`. |
| Caller | `.caller(\|request\| Option<Value>)` | Receives `CallerRequest { envelope, connection }`; replaces the envelope caller before protocol 3 dispatch. Without it caller JSON passes through. Rust graph contexts, `Call` and `LongCall` expose `caller`; Python handlers may take `ctx` anywhere in the signature and read `ctx.caller`, outside the input schema. `parts::Openings::caller` fills the same opening. |
| Writes at current | `.current(\|op, requested_graph\| Option<graph>)` | Receives the operation and optional graph named in this request, and maps a graph operation declared `fences: none` to the graph it commits on when the caller sends no fence, last writer wins: for a write that does not depend on what the caller last read (recording an observation, touching a timestamp). Its handler is an ordinary `GraphHandler`: it reads a view and returns edits, and its rules still run in the commit. A client never asks for this: a `"current"` sent over the wire refuses `fence_required`. A mapped operation that is fenced (`current_fenced`) or names a graph the kernel does not open (`current_graph_unknown`) refuses the start. Single owner only; a router supplies its own `current_graph`. |
| Format | `.format(Format)` | The saved-file format for graphs clients open at run time with `graph.open`. |
| Own modules | `.own_module(path)` (earlier `.own_dir`) | Lists a module as the kernel's own without loading it; `.module(path)` or run-time `load` loads it. Provider `<kernel>.<module>` and declarations under either name. §11. |
| Own requirements records | `.own_requirements(path)` | Names the installer's directory of `<module name>.txt` records. Defaults to `own-requirements/` beside the binary's `runtime.json`. §11. |
| Modules | `.module(path)` (earlier `.dir`) | Types, Python handlers, programs and guides (design §3.8), loaded at every start; one that does not load refuses the start. Kernels load modules at run time (`kernel.load`); routed kernels currently refuse a module's graph/program/feed declarations (§11). |
| Python | `.python(Pin)` | The interpreter a module's handler process and programs start from. By default `<prefix>/lib/<binary>/runtime.json` beside the running binary, or `CARDO_PYTHON` with `CARDO_PYTHON_PACKAGE` for a build tree. Resolved at the first module with Python. |
| Migrations | `.migration(type, f)`, `.migration_from(type, version, f)` | Payload rewrites: the preceding version, or an explicit retained step, into the next version (design §3.9). |
| Resources | `.attacher(type, f)` | The `resource.attach` answer for an attachable type (`docs/cardo-wire-v3.md` §29). |
| Owners | `.owners(\|control\| router)` | Several owners behind the product's `OwnerRouter` (design §5.4). Use `control.start_owner(name, fresh_openings)` and retain its `OwnerInstance`. Graphs, rules, format, feeds and derived work belong in those owner openings; providers, modules and their processes stay shared across the kernel. `OwnerControl::retire` ends a retired owner's streams once the wire is bound. |
| Maintained derivation | `.derived_with(domain, plan)` | `Derivation` policy, immutable preparation and bounded resource observation; see derived work below and lattice §9.5.1. |
| Named Rust feeds | `.feed(Feed)` | `Feed::new` takes graph, binding, ingest operation, config, interval and worker factory, with optional `.wake`. §11.6. |
| Prepared checks | `Rules::checks(nodes, changes, context)` | Return `Vec<PreparedCheck>` for ordinary stages; module authors declare `@check` and type `validate: true` (§11). |
| Owner construction | `OwnerControl::start_owner(name, fresh_openings)` | Creates one RuntimeOwner with owner-local graphs/rules/format/feeds/derived work, sharing the kernel's catalog and module processes; retain its `OwnerInstance`. |
| Derived work | `.derived(domain, schedule)` | One evaluation service per owner. The hook takes the committed graph, registry view and opaque context; see below. |
| Executor | `.executor(Arc<dyn WorkExecutor>)` | Passed to the owner unchanged for pending commands. Derived work uses `.derived`. |
| Ledger sources | `.ledger_sources(LedgerSources)` | Rust ledger sources (`docs/cardo-wire-v3.md` §13), declared in discovery and served. |
| Owner composition | `.compose(\|adapter\| …)` | What the named openings do not cover yet: Rust workers and ingest sources (`CoreAdapter::worker`, `source_worker`, `in_process_worker`), cursored subscriptions (`CoreAdapter::subscriptions`). Runs on the adapter before the owner starts. |
| Clock | `.clock(Clock)` | Everything in the kernel that reads time reads this; the system clock by default. |
| Limits | `.limits(Limits { … , ..Limits::default() })` | Owner queue, subscriber queues, tombstones, the idle poll, the event ring, the worker-call bound, `ingest_slow_run` / `ingest_slow_cpu` (wall / CPU warning bounds), and `batch_seconds`, the deadline of one `graph.batch` (30 s; discovery's `batch_seconds_max`, wire v3 §7.1). The defaults are what every host used before. |
| Owner name | `.owner_name(name)` | The single owner's name on the wire; the kernel's name by default. |
| Services | `.service(s)`, `.optional_service(s)` | §3.4. |
| Main thread | `.main_thread(f)` | §3.5. |
| Stop policy | `.stop_unsupported(fix)` | Refuses wire `kernel.stop` with the enclosing lifecycle's remedy. |
| Shutdown bound | `.watchdog(Duration)` | Kernel teardown watchdog, 10 s by default. |
| Arguments | `App::with_arguments`, `with_argv`, `.args` | Standard and product arguments (§3.6–§3.7). |

### 3.3 Graphs

`GraphSpec::new(graph, format)` is a per-commit graph: every commit is written before it is acknowledged. `.durability(Durability::ExplicitSave)` saves on `graph.save`; `Durability::None` with `.rebuildable(ingest_only)` is a projection (§10). What a start touches on disk: a graph with a file restores it, and any lock on that file lives in `~/.cache/cardo/locks`, never beside it (`.private_graph_locks()` moves it under the root, §3.6); a `Durability::None` graph reads and writes nothing under `state/` and takes no lock. `.history(json!({"bounded": 200}))` sets the undo history. Use `.existing()` when the graph is an existing store: startup refuses `graph_missing` if the saved file is absent, naming its expected path and a fix to restore it. Without it, a missing file opens empty. `.at(path)` keeps the graph in a file the operator names, such as an editor's `PATH` argument from `App::with_arguments`: it is restored from that file, `.existing()` checks that file, and every save writes it, with the format check unchanged. Without `.existing()`, a missing file opens empty and the first save creates it. `cardo graphs move` does not reach a graph kept this way. `.initial(document)` gives a new graph its starting content: `document` is what a saved file in the graph's format holds, and when the graph's file is absent the graph opens as if that file had been there, checked as a restore is, before the kernel serves and with no commit of its own. An existing file is restored and the document ignored. Initial content passes inline through the native decoder and saved-graph admission; no `.GRAPH.initial.json` staging file is written or removed. Saved GraphSpec paths retain their normal locks; document content is not persisted until the first save or commit. Dynamic `graph.open {initial: document, durability: {mode: "explicit_save"}, graph: name}` supplies the same content with no source or path, creating no backing file or lock. `source` and `initial` are mutually exclusive; see wire v3 §8.

Since protocol 3.6, save/save-as/copy can carry the existing whole-graph fence from a read: `ctx.app.call("graph.save", {"graph": name, "path": path, "fence": observed_fence})`. The owner checks session/revision before destination effects; unfenced saves keep their current-at-execution meaning. Native clients use the existing `CommandRequest::Guarded`; CLI uses `op graph.save … --fence TOKEN`. See wire v3 §8.2 for admission and version checks.

The saved file keeps the `cardo_doms` key and layout, so it reads in any cardo version.

`GraphSpec::new(...).app_written()` admits in-process writes (including a
service's client and graph handlers) and refuses wire writes, undo and redo with
`graph_read_only`. The kernel writes this graph itself. This is separate from
`rebuildable(true)`, which still restricts writes to ingest and refuses
`projection_read_only` on other writes. `kernel.status` graph metadata and the
card's graph line disclose these kernel-written graphs (`app_written`).

### 3.4 Services

A service is a product thread, or set of threads, with a lifecycle: a watcher, an HTTP listener, a simulation.

```rust
struct Watcher { handle: Option<Handle> }

impl cardo_app::Service for Watcher {
    fn name(&self) -> String { "watcher".into() }
    fn start(&mut self, ctx: &cardo_app::Context) -> Result<(), cardo_app::Failure> {
        let client = ctx.client().cloned().expect("one owner");
        let stop = ctx.stopping().clone();
        ctx.spawn("loop", move || {
            while !stop.wait(Duration::from_secs(1)) {
                // read or write through `client`
            }
            Ok(())
        }).map_err(|e| Failure::new("thread_failed", e.to_string(), "raise the thread limit"))
    }
    fn stop(&mut self) {}
}
```

- **`start` returns once the service is running.** It runs after the graphs open and before the wire binds. An `Err(Failure)` from an essential service refuses the start with that failure in the record; from an optional one it is logged and `kernel.health` shows it.
- **The context** (`cardo_app::Context`) gives the in-process `KernelClient` of the kernel's owner (`client()`), the paths (`paths()`, §3.6), a logger on the kernel log (`log()`), the service's stop signal (`stopping()`), `request_stop(reason)` to ask the kernel to shut down in order, and `fail(failure)` to report a failure. The managed store's handle joins it with T-13546.
- **`ctx.spawn(name, body)`** runs `body` on a thread cardo watches: an `Err` or a panic is the service's failure, and the thread is joined when the service stops. Return once the stop signal is set.
- **Essential or optional.** `.service(s)` is essential: its failure stops the kernel with the reason in the record. `.optional_service(s)` is optional: its failure is logged, shown by `kernel.health`, and the kernel keeps serving.
- **The kernel is always essential.** A product that must keep running while its kernel is down composes the parts instead (§3.11).
- **A service that wants tokio starts its own runtime**, and uses `cardo-runtime-tokio`'s adapters (§7) over `ctx.client()`.

### 3.5 The main-thread service

`.main_thread(|ctx| { … Ok(()) })` takes the process's main thread, for a window toolkit that must own it. At most one; it runs once the kernel serves, and cardo's own work runs on other threads. Its return is a request to stop. It must return once `ctx.stopping()` is set, which happens at shutdown after the wire stops. It is essential: an `Err` or a panic stops the kernel with the reason in the record.

### 3.6 Standard arguments and paths

`--socket PATH`, `--root DIR`, `--instance NAME`, `--started-by start|foreground` and `--stop-on-stdin-eof` are the standard arguments. The product launcher starts its kernel process. For a standalone module, use `cardo serve DIR`. The root resolves `--root`, then `CARDO_ROOT`, then the product's `App::default_root(dir)`, then the platform default (`$XDG_DATA_HOME/cardo`, else `~/.local/share/cardo`; `%LOCALAPPDATA%\cardo` on Windows), as `docs/cardo-lattice-v1.md` §9.1 states (`cardo_app::Paths`).

| Path | What |
|---|---|
| `run/<kernel>/kernel.sock` (`<instance>.sock` for a named instance) | the socket, unless `--socket` |
| `/tmp/cardo-<uid>/<hash>.sock` | the fallback when the default socket path is at least 104 bytes, named from the canonical root and mount |
| `<socket>.lock` | the single-instance lock |
| `<socket>.ledger` | the module ledger service, present once a module declares a ledger; `/tmp/cardo-<uid>/<hash>.sock` when that path is at least 104 bytes |
| `run/cardo/kernels/<mount>.json` | the registry record |
| `state/<kernel>/<instance>/graphs/` | saved graphs (`default` for the unnamed instance) |
| `logs/<kernel>/kernel.log` (`<instance>.log`) | the kernel log, JSON lines `{ts, level, component, event, data}` |

An app that must create nothing outside its root, such as one shipped to machines without Praesidium, calls `.private_graph_locks()`. Its graph file locks then live in `<root>/run/cardo/locks` instead of `~/.cache/cardo/locks`. Kernels of that root still exclude each other. A kernel of another root, and `cardo graphs move`, do not see those locks, so use it only when nothing else opens the app's graph files. The short-socket fallback still uses `/tmp/cardo-<uid>/`, so keep the root short enough for `<socket>.ledger`.

The mount is `<kernel>` for the unnamed instance and `<kernel>:<instance>` otherwise. `App::paths()` reports the paths without creating directories. The short socket's final name is available once the root exists.

Pass `--stop-on-stdin-eof` and keep the write end of the kernel's stdin pipe open to own a foreground launch. Closing the pipe triggers ordered shutdown.

For one command, use `cardo serve DIR --once [--lock-wait SECONDS] -- COMMAND [ARG…]`. The stock kernel starts, runs the command while the mount serves, and shuts down in the standard order. The command inherits stdin, stdout and stderr. The ready line goes to stderr. The command's exit status is returned as-is, or as 128 plus the signal that killed it. A client of a non-default root passes its own `--root`.

The instance lock wait defaults to 60 seconds. A timeout exits 75 and reports the holder's PID from the registry when available. Each caller gets its own kernel once it holds the lock. The flag is specific to stock `cardo serve`. Work between runs, subscriptions, watches and streams across runs, kernel sharing or handoff, idle exit, and client-triggered startup are unsupported. The mount uses ordinary discovery and the same wire protocol.

### 3.7 Product arguments

`App::with_arguments(name, usage, parse)` takes the standard arguments out of the process's arguments and gives the rest, in order and positionals included, to `parse`. A parse error prints the usage and exits 2. The parsed value is the product's, to build its graph specs, services and handlers from:

```rust
let (app, options) = App::with_arguments("arris", "[FILE] [--gui] [--empty]", parse);
let app = app.graph(GraphSpec::new(&options.stem, Format::new("arris", 1)));
```

If the binary has already consumed arguments (for example `serve --protocol 3`), call `App::with_argv(name, usage, &remaining, parse)` instead. `remaining` excludes the executable and the consumed arguments. It removes the standard arguments once and passes only the rest to the product parser. `with_arguments` always reads the original process arguments; both entry points retain the original invocation in the registry record for restart.

### 3.8 The registry record

`run` keeps one record per instance (design §4), written only by the lock holder (`cardo_app::record::Record`): `name` (the mount), `app`, `instance`, `socket`, `pid`, `protocol: {major, minor}`, `cardo` (the cardo commit `cardo-app` was built at), `incarnation` (the owner's `host_incarnation`, null while starting), `started_at`, `dirs` (the modules it loaded), `graphs`, `state` (`starting`, `serving`, `failed`), `failure: {at, code, message, fix, log}` or null, and `start: {by, argv, cwd}` (`by` is `foreground` or `start`). The record `kernel.status` returns also carries `modules`, the same rows as its `dirs` (wire 3.10).

A record is live when its pid runs and the lock beside its socket is held (`Record::is_live`). `cardo_app::record::list(root)` reads every record under a root and marks each live or not; a SIGKILLed kernel leaves a record that reads as not live, and the next start replaces it.

Call `App::build("1.2.3+abc")` to expose the host's build identity in `record.build`. Loaded directory and module rows carry the manifest's `version`. Either field is null when unspecified.

For an embed, `parts::Record::new(app, instance, socket, graphs, dirs, start)`
creates a starting record with the same revision, protocol, pid and start time
as `App::run`. `cardo_app::REVISION` (also exported from `parts`) is that revision.
Use `.serving(incarnation)` when the kernel binds, or `.failed(&failure, log_path)`
when startup fails while the enclosing daemon continues. Hold the instance lock
while writing the record; the constructor does not acquire it or write a file.

### 3.9 Operations every kernel answers

Beside the base operations of the wire (`docs/cardo-wire-v3.md`), every kernel answers five unfenced operations under provider `kernel`:

- **`kernel.status`**: mount, pid, protocol, owners, incarnation, registry generation, `modules` (each module that serves: name, path, origin `build` or `load`, graphs, operations, types, handler pid, programs and when it loaded; a module whose last hot edit was refused while its previous version still serves keeps its serving state here and carries `refused_edit: {code, message, violations, at}`, its message `module <name> kept its previous version: the edit was refused: …`), `modules_failed` (only refused modules that serve nothing, such as a remembered module that did not load at this start, with their violations), the earlier lists `dirs` and `dirs_failed` with their own split unchanged (a refused hot edit shows there as `refused`, in both) (wire 3.10; `dirs` and `dirs_failed` stay until protocol 4), `ignored`, services and the record.
- **`kernel.health`**: `ok`, each service's `{name, essential, main_thread, state, since, failure}`, the programs (each module program's last state, as `<module>.<program>`), the feeds (`ingest.status`'s bindings) and `handler_panics`.
- **`kernel.load {path}`**, **`kernel.unload {name}`** and **`kernel.reload {name?}`**: §11. A routed kernel loads shared types, operations, handlers and guides, but refuses modules declaring graphs, programs or feeds; use an existing named-owner composition or a single-owner kernel.
- **`kernel.stop`**: answers `{"stopping": true}`, then starts the ordered shutdown of §3.1 once the answer is written. `App::stop_unsupported(fix)` or `parts::Openings::stop_unsupported(fix)` instead refuses `stop_unsupported` with that fix; `kernel.status.stop` reports `{supported: false, fix}` (default `{supported: true}`).

### 3.10 Testing a kernel

`cardo_app::test::start(app)` runs the whole kernel in the test's process on a scratch root under `/tmp`, and returns once it serves (`Running`: `socket()`, `record()`, `paths`, `stop()`, `wait()`). It installs no signal handlers and prints no ready line. A start that refuses answers `Refused { exit, paths }`, whose `record()` is the failed record. `crates/cardo-app/tests/app.rs` is the example. `cardo <mount> conform` runs the wire suite's socket classes against a served kernel (`docs/cardo-lattice-v1.md` §5.2).

### Derived work

`App::derived` and `parts::Openings::derived` host `cardo-execution::EvaluationService` on the owner (`crates/cardo-app/src/derived.rs`, `Derived`). The hook takes `(&Graph<R>, &RegistryView, &Value)` and returns `Result<Option<JobInput<D::Submission>>, Refusal>`. `JobInput` has a `worker: Value` and a `private: D::Submission`; the domain passes only the worker part across its process boundary. Presentation, resource snapshots and identity projection belong in those product values. No product fields enter the shared job table. A derived domain's worker code lives in a module the kernel loads, so the path given to `.module()` (earlier `.dir()`) is always a valid module (design §3.8, §11 below): it has a manifest (`module.json`, or `app.json`), and the derived service is handed the paths of the modules `.module()` names.

An `ExecutionDomain` implements `execute` for a minimal worker adapter, or overrides `execute_job` to receive `JobContext { job_id, binding, cancel }` and return `JobOutput { result, diagnostics }`. The domain is long-lived. A native domain needs no backend; a worker domain overrides `backend_start` with the factory that `EvaluationService` starts, owns and replaces. The service receives the kernel's final module paths at activation; registry changes queue a worker reload before later jobs. A reload failure fails jobs until a successful reload rather than running stale provider code. A domain panic fails that job and the next job can run.

After each commit, undo and redo, the hook runs with `{}` context; `job.start {graph, target, context?}` uses the same hook. The context may be any JSON value except a root `null`, which the input schema refuses like every other non-nullable field; omit it for `{}`. Nulls nested inside the context are opaque and kept. Equal whole-fence, registry-generation and context bindings join a queued, running or succeeded job before the expensive hook runs. The response's `scheduled` member carries `{job_id, binding}` or `{error}`; a hook refusal leaves the commit intact and explicit start returns that refusal. Receipt event details also carry `scheduled`, including for a product handler whose answer is a scalar.

A graph handler's `GraphView` carries `jobs`. `ctx.jobs.result(job_id, allow_stale)` returns a shared `Arc<Value>` through the same authority as the wire; `ctx.jobs.status(job_id)` reads metadata without serializing the result. Payload byte counts are measured once on the executor, cached when recorded and zeroed on release. `ctx.jobs.invalidate(reason, Which::Job(id))` (or `Which::Graph(name)`, `Which::All`) requests product invalidation in that operation's change set. `ctx.jobs.keep_for_inspection(reason, which)` explicitly retains a completed result. Ordinary invalidation releases payloads; late results keep facts, never bytes. Inspection payloads remain fetchable with `job.result {job_id, allow_stale: true}` until their binding moves or a newer success for that same binding releases them. `job.status {job_id}` reports stored state, diagnostics, invalidation, late facts, finished status and retained payload bytes. `job.cancel {job_id}` signals cancellation and prevents pending publication.

The worker wakes the owner immediately on start and completion; only the owner records events and results, without committing or extending undo history. Protocol 3 `resync` includes `jobs` rows with one state field and no `current` flag. Commit, undo, redo, graph close/open, registry reload and graph replacements invalidate in the originating change set. A module's hot reload is one `registry.reload` (reason `registry_changed`) and opens or closes its graphs through `graph.open` and `graph.close` (reasons `graph_opened`, `graph_closed`), so it invalidates through the same reducer with no seam of its own; a future path that replaces a graph's contents in place reports `GraphReplaced`. See lattice design §9.5 (r21) for the contract, `crates/cardo-proof/src/derived.rs` for a complete fixture, and `conformance/derived_suite.py` for the commit, session and module-reload regression classes and their break proxies.

`derived_with(domain, plan)` adds `Derivation<R,D>: Send + Sync`: `policy` chooses Skip/Evaluate for Automatic/Explicit, `prepare` freezes a `Prepared { input, resources }`, and `observe` verifies that witness with a bounded `ProviderReads` capability. Each job observation has 100 ms including process-slot and transport time; unavailable verification makes that job obsolete. `Jobs::current(&graph.fence(), context.registry().generation())` captures the newest eligible result and full binding across questions atomically. These methods require the active owner frame; stored immutable captures do not.

A routed factory returns fresh `Openings` each time; nonclone domains and FnOnce composition are consumed once. Declare matching shared providers on the `App` first, then call `control.start_owner`. `OwnerInstance::client(role)` addresses that owner; `shutdown` joins once. Kernel-addressed `Call.registry` uses the shared snapshot even with no owner; `Call.client` remains optional and uses the selected/default owner. Ownerless base discovery preserves a configured default owner; with no default it uses the kernel's shared catalog. Shared activation is specified in lattice §9.2.2; observation and replay ordering are in §9.5.1.

### 3.11 Dropping down: the parts

A product that cannot give cardo its lifecycle, because its kernel is a side surface on a daemon whose uptime must not depend on it (HRC, raspd), composes the pieces `run` is made of (`cardo_app::parts`). They are the same code, not a second copy. They install no signal handlers, never exit the process, return every failure, and start and stop more than once in one process.

```rust
use cardo_app::parts::*;
let paths = Paths::new("hrc", &args);
let lock = Lock::acquire(&paths.socket)?;              // LockError::Held: another instance
let mut record = /* Record { state: State::Starting, … } */;
record.write(&paths.record)?;
let health = Health::default();
let mut openings = Openings::new();                    // the same openings as App
openings.handler(Unfenced::new(declaration, handler).into());
let setup = Setup { mount: "hrc".into(), owner: "hrc".into(), graphs: paths.graphs.clone() };
let kernel = Kernel::start(openings, setup, health.clone())?;
let wire = kernel.bind(&paths.socket)?;                // Wire: stop() and join() from any thread
record.state = State::Serving; record.write(&paths.record)?;
// kernel.stop_requests() yields each kernel.stop; the embedder decides.
wire.stop(); wire.join()?; kernel.shutdown()?;         // the embedder drives the order
std::fs::remove_file(&paths.record)?; drop(lock);
```

A tokio embedder calls `wire.join()` and `kernel.shutdown()` from `spawn_blocking`. A product that drops down inherits nothing, so the conformance suite grades it on every policy an `App` would have given it: the record and its states, the reload contract, `kernel.status` and `kernel.health`, the surface rules of design §8, the log line shape. A product either inherits a policy or proves it. The suites grade with the **installed** `cardo` CLI (`shutil.which('cardo')`), not one built at the pin: a CLI and a kernel one minor apart work together (`cardo-lattice-v1.md` §1), and the fleet converges on one tag. Record `cardo --version` in the result, so a skew shows. A product that does build cardo's CLI itself builds it in a target directory of its own per pinned cardo revision: a target directory shared across a pin move leaves stale artifacts, and the build fails on symbols the new revision added.

Import `Profile, grade` from `conformance/embed_suite.py` in a checkout of cardo at the pin to grade `record`, `standard_ops`, `surface`, `log` and `reload`. The product profile supplies exact start/stop hooks, registry root, mount, socket, log destination, module capability (`directory`), wire-stop capability, the cardo CLI and an optional failed-start hook. With no module (`directory=None`), reload reports `n/a`; absent failed-start support is an explicit untested subcheck. Run the wire suite separately. The sanctioned checkout at the pin is Cargo's own: `~/.cargo/git/checkouts/cardo-*/<short rev>/`, which a build of the product creates; match its HEAD to the commit in `Cargo.lock`. Never move a shared cardo checkout to the pin.


### 3.12 Calling the owner in process

A service, an unfenced handler or an embedder talks to the owner through its `KernelClient` (`crates/cardo-runtime/src/service/mod.rs`), in the runtime owner's internal names (`document.open`, `document_id`). For unguarded calls, `cardo_app::parts::send(client, operation, arguments)` handles construction of the `KernelCommand`, whose fields can change between Cardo pins. `send` dispatches every name `KernelClient::inspect_discovery` lists, so a tool host that builds its tools from that catalogue can call each one: the built-ins a connection's wire answers itself (`document.inspect`, `document.query`, `resync`, `perf.snapshot`) answer through the same code as the socket, and a read answers its value as a write does. `KernelClient::request` reaches the owner alone and refuses those built-ins `unknown_declaration`. A connection request (`events.subscribe`, `query.subscribe`, `session.shutdown`) refuses with its in-process route, `KernelClient::subscribe`, as the fix.

- **Commands.** Each is a `KernelCommand { operation, arguments, persistence, cause }` (`service/contracts.rs`) sent through `KernelClient::request`. `persistence` is ignored; pass `None`. `cause` is the caller-supplied context described in `docs/cardo-wire-v3.md` §18. `cardo_app::parts::send` sends one unguarded command and returns `Result<Value, Failed>`; `Failed::into_failure(context, fix)` turns a refusal into a `Failure`.
- **Reads.** `KernelClient::snapshot()` answers every graph's readback (session, revision, authored nodes) from one owner message; the wire's `graph.inspect` and `graph.query` are built on it. Since protocol 3.7 a readback of an open graph, in a snapshot or a graph-specific change, carries `history: Option<HistoryReadback>` with `undo_depth` and `redo_depth`, the owner's retained undo/redo counts at that same session and revision (wire v3 §6.1). `None` means unavailable, never zero. A depth confers no ownership: undo and redo still need a current whole-graph fence, and a stale one refuses whatever the depth.
- **Targets.** A guarded `CommandRequest` uses a `TargetFence` with `graph_id`, `session_token`, `expected_revision` and `host_incarnation` for a whole-graph fence. Import `Request`, `CommandRequest`, `KernelCommand`, `TargetFence`, `RequestOutcome` and `CommandOutcome` from `cardo_app::parts`. A node-scoped `TargetFence` carries `reads` and no `expected_revision`; both together refuse `invalid_target`. An unguarded request can pass `{"document_id": "...", "target": "current", ...operation fields}` in the arguments. The other refusals are `document_id_required`, `session_required`, `revision_required`, `target_required` and `cross_document_batch`. For an operation that declares an input named `target` (design §5.8), send the guarded request: `args.target` is then that input, the fence comes from a read's `CommandOutcome::Read { fence }`, and a guarded read refuses `stale_revision` once the graph moves, so read again and resend. In a `document.batch` such a call's `args.target` is always its input; the batch's guarded fence is the only fence.
- **Receipts.** A committed command's receipt travels in `CorrelatedReply.receipt`, captured by the owner before it publishes the terminal reply, so receipt delivery does not depend on a lossy live subscription (§6).
- **Cancel.** `KernelClient::cancel` interrupts an active program call after admission by killing the child. The batch is discarded without a receipt.
- **Subscribe before serving**, from a service's `start`, if a product thread follows the kernel's changes, so no commit after start is missed (§6).

**Every operation, as a wire client sees it.** `KernelClient` reaches the owner, not the host. Kernel operations (`kernel.*`, `call.*`), `App::handlers` unfenced operations and their schema check answer only on the wire. A service that needs all of them with the wire's schemas, refusals and receipts, such as an in-game console or a tool host, opens a wire connection to its own socket: `cardo_client::cli::Conn::open(&ctx.paths().socket)`, then `call` or `call_target`, and `cardo_client::cli::split` for the reply. `registry.discover` lists every operation with its input schema. Three rules apply:
- The socket binds after every service's `start` returns, so connect lazily or retry.
- Call from a worker thread (`Context::spawn`), never from the main-thread service or the owner thread an operation may need. A blocked caller waiting on its own executor deadlocks.
- A `Conn` carries one request at a time, so give each concurrent caller its own.

## 4. The product's SQLite beside the kernel

The product's database belongs to the product. cardo never opens it for writing, migrates it or takes a lock on it, unless the product asks for the managed store or declares idempotency (`docs/cardo-store-v1.md`). The kernel's graphs sit beside it.

- **The product owns the connection, the schema and the pragmas.** Foundry's `Store::open` (`crates/foundry-domain/src/store.rs`) opens `foundry.db`, sets WAL and creates its tables. The `cardo-store` primitives (§2) are helpers over the product's own connection. They don't change who owns it.
- **The graph is a projection, and the store is the record.** Foundry opens each graph with `{"durability": {"mode": "none"}, "rebuildable": true}` (`Fleet::open`). It starts empty and is rebuilt by ingest on every start. Facts that must survive a restart live in the product's SQLite.
- **No transaction spans the store and a graph.** A handler that writes the store commits its own transaction and returns `OperationResult::read` (foundry `watch.set`, `crates/foundry-domain/src/bindings.rs`). The graph commit, if there is one, is separate. For a projection, only ingest writes the graph (`docs/cardo-projections-v1.md` §5).
- **Idempotency lives in the store's transaction.** Foundry records an `operation_key` receipt in the same transaction as the write, and a replay answers the stored result (`Store::keyed` in `store.rs`; the key is read by `operation_key` in `bindings.rs`). `cardo_store::idempotency` is the general form (`docs/cardo-subscriptions-v1.md` §4).
- **Sharing.** Graph handlers run on the owner thread, unfenced handlers on connection threads, and services on their own; all of them use the same `Arc<Mutex<Store>>`. A handler that panics while it holds the lock poisons it (§5.1), so recover a poisoned lock, as foundry's `bindings.rs` does, or keep the lock out of code that can panic. A previously committed managed-store write stays committed if the handler later panics. Its write-attempt signal makes the refusal carry `effect: unknown` and retains the key as uncertain. `Store` recovers its own poisoned writer mutex; a callback panic rolls back its current transaction.
- **A graph handler blocks the owner.** Every command, on every graph, waits behind a running graph handler. Keep store transactions short there; a store write with no graph edit belongs in an unfenced handler (§5.2), which runs off the owner.
- **Readers outside the daemon** open the store with `cardo_store::foreign::open_readonly` or follow its rules (§9.8; `docs/cardo-projections-v1.md` §6–§7).


## 5. Rust handlers

`Failure::new(code, message, fix).with_details(json!({...}))` and Python
`Refusal(code, message, fix, path="", details=None)` carry product evidence in
wire `details` beside `violations`. Details must be an object without the reserved
`violations` key; invalid input is a programming error at construction. Long
handlers use the same refusal conversion. A graph handler's `Refusal` carries
the same evidence through `.with_details` (§5.1).

### 5.1 Graph handlers

A product that commits base edits from its own code uses a thin `GraphHandler`
with `CoreRules` and `decode_core_edits`, called by its in-process client.
The handler returns the edits; it does not send `document.batch` itself.

A `GraphHandler<R>` (`crates/cardo-runtime/src/operation.rs`, re-exported by `cardo-app`) answers one operation on a graph:

```rust
GraphHandler::new("notes.rename", "notes", |view, context, args| {
    let note = view.graph().graph_data().get(args["id"].as_str().unwrap_or_default());
    // … decide …
    Ok(OperationResult::write(json!({"renamed": true}), edits))
})
```

- **The handler sees a `GraphView`, never the graph.** `view.graph()` reads the committed graph; `view.provision(count, prefix)` takes new ids. There is no `stage` and no `commit`: a handler changes the graph only through the edits it returns, which the runtime stages on a candidate and commits as one receipt. `OperationResult::read(value)` commits nothing.
- **A read can return `view.fence_value()`**: `{kind: "whole_graph", graph, session, revision}`, ready for a protocol 3 caller to echo as `target.fence`. `view.graph().fence()` keeps its core serialization.
- **Declare every handled op** in a provider the kernel enables, under the same provider as the handler; a mismatch refuses the call `provider_mismatch`. A declared op with no Rust handler routes to that provider's worker (`.compose`, §3.2).
- **Arguments** arrive checked against the declared input schema, with the routing fields removed. Since protocol 3.2, an operation of any provider other than the base provider `cardo` may declare an input named `target`: `args.target` then remains operation input, and the request’s top-level `target` carries its fence. Otherwise `args.target` remains a fence, with the top-level placement also accepted; giving a fence in both places refuses `invalid_argument`. `graph` stays in `args`. A graph op needs a fence (`target`) from a read, unless the kernel maps it to commit at current (`.current`, §3.2); without either it refuses `target_required`. The value it answers is checked against the declared output.
- **Refuse with `Refusal::invalid(code, message)`**, or `Refusal::invalid_fix` to give the refusal its fix sentence; its rule accepts `impl Into<String>`, including a code built at run time (`crates/cardo-core/src/lib.rs`).
- **Evidence travels beside the fix, never inside it.** `.with_details(object)` gives an invalid-candidate refusal the product's facts; the wire answers them as `details`, with the generated `violations` beside them, and the fix stays its one sentence:

  ```rust
  return Err(Refusal::invalid_fix("raster_too_large", "size", "the raster exceeds the axis limit",
      "send a size of at most 32768 pixels on each axis")
      .with_details(json!({"reason": "axis_limit", "limits": {"max_axis_pixels": 32768},
          "requested": [40000, 512], "source": {"effect": "none", "note": null}})));
  ```

  It applies to the invalid-candidate refusal, the one `Refusal::invalid`, `invalid_fix`, `invalid_at` and `invalid_candidate` build; on any other variant it panics rather than turn a guard, schema or persistence refusal into one. The evidence is a `RefusalDetails`, checked when it is built and immutable after: the root must be a JSON object, and its top-level `violations`, `effect` and `__cardo_output_violations` are reserved (lattice A.r23); anything else panics at construction, a programming error. Nested JSON, arrays, scalars and `null` included, arrives intact, and nested members with those names are ordinary data. Put a root scalar, array or `null`, or a product fact with a reserved name, under a named member. The wire still owns its top-level names (`graph`, the fence's), so nest a source field that collides with one. A handler that refuses before returning edits commits nothing.
- **Pin move past the evidence change.** `Refusal::InvalidCandidate` gained `details: Option<Box<RefusalDetails>>`. A literal `Refusal::InvalidCandidate { rule, message, violations }` becomes `Refusal::invalid_candidate(rule, message, violations)` (or adds `details: None`); an exact field pattern `Refusal::InvalidCandidate { rule, message, violations }` adds `..`.
- **A panic does not end the process.** A panic in a handler, or in `impl Rules` while it applies or validates the candidate (including the re-run when commit rebases a node-scoped stage onto a graph that moved), is caught at the boundary (`crates/cardo-runtime/src/guard.rs`): the call refuses `handler_panicked` with `details: {panic: {payload, location}, effect}`, no candidate is committed, the panic is logged as `handler.panicked`, and `kernel.health` counts it. A declared-write handler panic or output-schema failure reports `effect: "unknown"` and keeps its idempotency key uncertain, including when no managed write was recorded; the same key cannot invoke again. An ordinary returned refusal without tracked effects still releases the key. Other candidate-rule panics retain existing managed-effect accounting. An id taken through `provision` before the panic is a gap and is never handed out again. Undo and redo restore history and run no product rules, so pressing undo cannot reach a rules panic. A panic in commit code after the rules passed, and a rules panic during an ingest run's staging, still end the process (§3.1).
- **A graph handler runs on the owner thread.** Every command, on every graph, waits behind it. Keep it short, and never call its own kernel's owner from it: a `KernelClient` request from inside one waits on itself.

The CLI and `cardo.mount` select fence placement from the kernel record: top-level `target` for protocol 3.2 or later, `args.target` for older kernels. Against a kernel older than 3.2 they refuse a kernel's own operation declaring a `target` input with one line explaining the version requirement; built-ins remain callable. Use `cardo <mount> op NAME '{"target":"VALUE"}' --fence TOKEN`. In Python, `client.call(NAME, {"target": "VALUE", "fence": read.fence})` keeps the input and fence separate, including in queued and live batches. Each batch call carries only its operation inputs.

### 5.2 Unfenced handlers

An unfenced call cannot be cancelled and gets no disconnect signal. A handler
that must be cancellable is a `Long`.

Most product operations do not edit a graph: they read a projection, write the product's store, or do something outside. Such an operation is **unfenced** (`fences_on: "none"`) and addressed to the mount, not to a graph:

```rust
Unfenced::new(declaration, |call: &cardo_app::Call| {
    let thing = call.args["thing"].as_str().unwrap_or_default();
    Ok(json!({"seen": thing}))
})
```

- **The declaration** is an `OperationDeclaration` named `<provider>.<operation>`; its fences are forced to `none`. Discovery lists it under that provider. Declare it on the handler only. A provider passed to `.provider` that lists the same operation has no Rust binding for it, so the operation routes to that provider's worker and the start refuses `worker_configuration_missing: <provider>`. The provider declaration for a kernel whose operations are all unfenced carries its name and version and no operations.
- **It runs on the calling connection's thread, never on the owner.** It may block. Each connection runs its calls one at a time, and connections run side by side, so many blocked handlers wait at once while the owner keeps committing. `call.client` is the in-process client of the kernel's owner, for a handler that reads (`KernelClient::snapshot`) or writes through it.
- **Arguments** are checked against the declared input before the handler runs; a mismatch refuses `invalid_input` with one violation and fix per field.
- **Refuse with `Err(Failure::new(code, message, fix))`.**
- **An idempotency key** (`idempotency: {field, horizon_s}` in the declaration) is claimed before the handler runs: a done key answers its stored result without running the handler again, a refusal releases the key, a call in flight refuses `idempotency_in_flight`. A panic refuses `handler_panicked` with `effect: "unknown"`, and the key is kept uncertain, so a repeat answers `idempotency_uncertain` and runs nothing: read back before deciding to call again with a new key.

## 6. Subscriptions: the live class

`KernelClient::subscribe` (`crates/cardo-runtime/src/service/mod.rs`) is lossy. A subscriber that falls behind gets its queued changes, then exactly one `Observation::Lagged`, and then the subscription ends. Recover by calling `subscribe` again, which returns a snapshot and cursor from one owner message; `Subscription::resync` is a plain snapshot and does not re-arm a lagged subscription. Foundry's watch matcher and recovery supervisor both do this (`crates/foundry-kernel/src/watches.rs`, `recovery.rs`). Use it for steers and panes, where a skip is acceptable. This is the `live` class (`docs/cardo-subscriptions-v1.md` §7).

- **Two bounds per queue.** `RuntimeConfig.subscription_capacity` bounds each subscriber's queue in events and `subscription_bytes` in serialized payload bytes (32 MiB in `Limits::default()`, `DEFAULT_SUBSCRIPTION_BYTES`). Event and native queues charge only the complete event line, serialized once per captured change. Query queues also charge the full serialized size of the old nodes attached to the change, even though the nodes are shared across subscribers. A failed admission, including one oversized change, lags the subscriber exactly as count overflow does. Receiving or dropping queued entries releases their bytes. The byte bound counts queued payloads only: not allocator overhead, snapshots, socket buffers or values a consumer keeps after receive.
- **One shared payload.** `Observation::Change` carries an `Arc<ServiceChange>`: every subscriber shares one immutable captured payload, including its graph readback. Receiving or cloning an observation copies nothing.

Anything that must see every event uses a cursored subscription over a durable ledger (§9).

## 7. Async products: `cardo-runtime-tokio`

The core is synchronous. `KernelClient::request` returns a receipt whose `reply` is a blocking channel, `WireServer::run` blocks its thread, and a subscription's receive blocks. An async product must never call these from an async task, because they would park a tokio worker on the owner channel. `cardo-runtime-tokio` wraps them (`crates/cardo-runtime-tokio/src/lib.rs`). The core gains no dependency. Add the crate at the same `rev` as the other cardo crates (§1). It needs `tokio` with `rt` and `sync`, and `futures-core`. Every call needs a tokio runtime context.

**`AsyncKernelClient`** wraps a `KernelClient` (`new`) and is `Clone`, as the client is.
- `request(Request)` resolves on admission or refusal. It returns a `Receipt` with the `command_id`, for a cancel, and a `Reply` future.
- `call(Request)` awaits both, and fails with `CallFailure::Refused` or `ReplyLost`.
- `cancel`, `snapshot`, `subscribe` and `resume` run their owner round trips on tokio's blocking pool.
- A `Reply` starts waiting on the blocking pool at its first poll, so dropping one that was never polled holds no thread.
- `blocking()` returns the wrapped synchronous client, for code that is already off the executor.
- A panic in the core reaches the awaiting caller as the same panic. An owner panic outside a handler has already ended the process (§3.1).

**`SubscriptionStream`** is a live subscription (§6) as a `Stream<Item = Observation>`.
- It yields changes in seq order. On overflow it yields exactly one `Lagged`, or `Closed` when the owner shuts down, and then the stream ends. Recover from a lag by subscribing again; `resync()` is a plain snapshot and does not re-arm an ended stream.
- `initial()` and `cursor()` give the starting snapshot and the seq of the last change yielded.
- The buffer between the pump and the stream holds one item. The runtime's own queue (`RuntimeConfig.subscription_capacity` and `subscription_bytes`) still decides when a slow consumer lags, exactly as for a synchronous reader.
- Dropping the stream unsubscribes and stops its pump thread.

**`ResumeStream`** is what `resume(after, documents)` returns as `Resumed::Replay`; `documents` limits the ring lanes consulted (`docs/cardo-wire-v3.md` §11). It yields every ring line retained after `after` as `Resumption::Retained`, then live observations as `Resumption::Live`, from a subscription taken atomically with the ring read, so no line is missed or repeated. `Resumed::Lagged` means the ring no longer holds every line after `after`, and nothing was subscribed. `into_live()` drops the retained half.

**`spawn_wire(server)`** runs a `WireServer` on its own thread and returns a **`WireTask`**.
- `WireTask::stop().await` asks the server to stop, which closes every connection and joins its thread, then waits for `run` to return.
- `stop_handle()` is a `WireStop` usable from sync or async code.
- Awaiting the task itself waits for `run` to return on its own, with `Err` if the server thread panicked.
- `wire::bind` is synchronous. Call it during startup, before the server enters async code, or inside `spawn_blocking`, then hand the server to `spawn_wire`, as `crates/cardo-runtime-tokio/tests/e2e.rs` does. A product that drops down to the parts (§3.11) gets the same shape from `Kernel::bind`'s `Wire`.

**`AsyncCursoredHandle`** wraps a cursored subscription's `CursoredHandle` (§9.9). The subscription already runs on its own driver thread; the wrapper makes `status()` and `stop()` awaitable, and `blocking()` returns the synchronous handle.

**`join(owner)`** awaits `RuntimeOwner::join` without parking a worker.

**What it costs:**
- **One OS thread per stream.** Each `SubscriptionStream`, including the live half of each `ResumeStream`, owns a pump thread with a 256 KiB stack (`PUMP_STACK`) for as long as it lives. Hundreds of streams are hundreds of threads. A shared pump is not built.
- **Each awaited reply holds a blocking-pool thread while it waits.** tokio's default bound is 512 threads. Past that, waits queue behind each other; nothing is refused.

## 8. One SQLite build

cardo links exactly one SQLite: the copy that `rusqlite` builds from source with the `bundled` feature. Every kernel built on cardo (Foundry, the praesidium kernel) links that same copy. This section is the rule that keeps it that way.

### What the workspace pins

- `rusqlite = { version = "0.41", features = ["bundled"] }` in the workspace `Cargo.toml`. This resolves to `libsqlite3-sys` 0.39, which compiles **SQLite 3.54.1**.
- The `bundled` build always compiles in **FTS5**, **JSON1**, FTS3, R*Tree, STAT4 and the dbstat vtab (`libsqlite3-sys` `build.rs`, `bundled` arm). No extra feature or `cfg` is needed for FTS5 or JSON1; JSON1 is also built into every SQLite since 3.38.
- `crates/cardo-agent/tests/sqlite_features.rs` creates and queries an FTS5 table (`MATCH`, `bm25`, `snippet`) and uses JSON1 (`json_extract`, `->>`, `json_each`, `json_valid`). A bump that loses either one fails `just check`.

### The rule for a kernel

1. **Declare `rusqlite` at cardo's version with `features = ["bundled"]`**, and nothing that links another SQLite: no `sqlite3-sys` or system-library build, no `libsqlite3-sys` at a different version, no `bundled-sqlcipher`. "cardo's version" is the version at the cardo rev the product pins.
2. **Change SQLite compile-time options only in cardo.** Cargo unifies features, so a product that turns on a `libsqlite3-sys` feature which changes the C build (`session`, `preupdate_hook`, `unlock_notify`, `sqlcipher`) changes the SQLite cardo runs on. Propose the feature in cardo's workspace and add it to the test above. `rusqlite` features that only add Rust API (`functions`, `vtab`, `serde_json`) are fine for a product to add.
3. **Bump in one window.** A `rusqlite` bump lands in cardo first; each product moves its cardo rev and its `rusqlite` line in the same change. `libsqlite3-sys` declares `links = "sqlite3"`, so a product whose `rusqlite` line has drifted to another major fails to resolve. Drift shows up at build time, never at runtime.
4. **A product's other readers need the same features.** Processes outside the daemon that open the product's file (`cardo-projections-v1.md` §7) bring their own SQLite. Before a store uses FTS5 tables, JSON1 in views, indexes or `CHECK` constraints, or a newer file-format feature, check that every reader's SQLite supports it.

### Checking a product

`cargo tree -i libsqlite3-sys` in the product shows one `libsqlite3-sys v0.39.x`, reached through both the product's `rusqlite` and cardo's crates.

## 9. Implementing `LedgerSource` over a product table (S1, S2)

A cursored subscription reads a durable ledger through `cardo_store::ledger::LedgerSource`. The product implements the trait over its own event table, and cardo never owns that table. The trait, its nine invariants, `Wake`, the conformance kit and the retention fence are specified in `docs/cardo-subscriptions-v1.md` §2, §3 and §6; this section is how to meet them. The template to copy is cardo's reference ledger, S2: the `LedgerSource` implementation for `LedgerReader` in `crates/cardo-store/src/ledger/reference.rs`. Paths in this section are relative to `crates/cardo-store/src/`.

### 9.1 The trait

`LedgerSource`, `ReadBatch`, `LedgerRow` and `SourceError` are in `ledger/mod.rs`; the invariants are listed on the trait and in subscriptions §2.1. Two things to get right when implementing it:

- `source()` is the stable name that consumer cursors key on. Never rename it.
- Map errors by what the subscription should do. `SourceError::Unavailable` is retried with backoff; `Filter` is a filter the source doesn't define; `Store` is a `cardo_store::Error` such as `schema_behind`. `From` converts `rusqlite::Error` and `cardo_store::Error`.

### 9.2 The table, and one snapshot per call

A product table needs the facts of S2's schema (subscriptions §2.4), not its names: a seq, a kind, an identity, a payload, and per ledger an incarnation and a floor. Use `AUTOINCREMENT` for the seq, not a plain rowid: a plain rowid can reuse the seq of a deleted newest row, which breaks invariants 1 and 5.

Every call reads in one deferred read transaction on the source's own read connection. That gives invariant 2: `incarnation`, `floor`, `head`, `rows` and `scanned_through` all describe one snapshot. S2 does this in `LedgerReader::read`; after a SQLite error it drops the connection and reconnects on the next call. Its `read_after` reads the incarnation, floor, head and rows inside that one transaction.

### 9.3 `head` from `sqlite_sequence`

`head` is the table's `sqlite_sequence` value, not `max(seq)` (S2 reads `name = 'cardo_ledger_rows'`). `max(seq)` drops when the newest rows are deleted, which invariant 5 forbids. `sqlite_sequence` keeps the highest seq ever allocated. An empty table has no `sqlite_sequence` row, and its head is 0.

### 9.4 `scanned_through`: the coverage the cursor may move to

`scanned_through` is how a sparse filter makes progress over holes and filtered-out rows without re-reading them (invariant 3). S2's `read_after` asks for `limit + 1` rows:
- if the batch is truncated, `scanned_through` is the last returned row's seq;
- if not, it is the snapshot's `head`.

A source that can't promise no backfill sets `scanned_through` to the last returned row's seq.

The kit's two red modes are the two classic wrong answers (both in S2's `read_after`):
- `dense_scan`: `after + rows.len()`, which assumes dense seqs;
- `overscan`: `head` on a truncated batch, which skips the rows the limit cut off.

### 9.5 An exclusive floor, moved in the deleting transaction

The rule is subscriptions §3 and §6: the fence is read, and the floor moved, inside the transaction that deletes. The calls:

- **The fence.** `retention::fenced_bound(tx, source, incarnation, wanted)` returns `min(wanted, fence)`, where the fence is the lowest must-see consumer cursor (`cursors::min_consumer_cursor`). Call it in the deleting transaction; a bound computed in one transaction and used in another is a fence violation.
- **Pruning.** `retention::delete_chunked` runs the product's closure in successive `BEGIN IMMEDIATE` transactions. S2's `Ledger::prune_through` reads the incarnation and `fenced_bound` inside each chunk, deletes at most `chunk` rows at or below the bound, and sets `floor = MAX(floor, highest deleted)` in that same transaction.
- **An interior delete** above the floor checks the fence in its own transaction too, and refuses `fenced` (`Error::Fenced`) above it (`Ledger::delete`).
- **A payload compaction** changes `payload` only (`Ledger::compact`).
- **A replace** mints a new incarnation, deletes every row and resets the floor to 0 (`Ledger::replace`). It is the only way the floor goes down.

### 9.6 `fence_database`, and `None` for read-only readers

- **A source with delete authority returns its own file** (S2 returns its connection's path). That file must hold cardo-store's tables: the product runs `cardo_store::schema()` (`schema.rs`) with its own migrations runner, in its own file, as S2's tests do in `open` (`crates/cardo-store/tests/ledger.rs`). A must-see consumer's cursor row lives there, so the delete transaction can read it.
- **`None` means the source has no delete authority that honours a fence.** A read-only reader of another process's store returns `None` (§9.8). It admits no must-see consumers (`must_see_cross_database`, subscriptions §3); its consumers are cursored but not must-see, and they accept a `below_floor` reset when the owner prunes past them.

### 9.7 `Wake`, and hooking it to a post-commit hub

`Wake` (`ledger/mod.rs`) is a coalescing hint; a missed wake costs latency and never an event (subscriptions §2.2).

- **A source with no push returns `Wake::never()`.** The subscription's poll interval carries it.
- **A source with push** creates `Wake::pair()` for each `wake()` call. It keeps the `Waker` and calls `Waker::notify(seq)` after each commit. `notify` returns `false` once the `Wake` is dropped; prune those wakers.
- **Announce only after `COMMIT` returns, and never a decreasing seq.** S2's `LedgerHub` (`reference.rs`) is the pattern: `LedgerHub::transact` runs a `BEGIN IMMEDIATE` transaction, each `Ledger::append` inside it records its seq, and after the commit the hub confirms which of those seqs exist and notifies each ledger's highest, never one at or below a seq it already announced. `LedgerReader::announced_by(&hub)` wires a reader's wakes to the hub. An append outside `transact` is never announced, and the poll covers it.
- **A product that has its own post-commit hub** keeps the wakers in its source and calls `notify` from that hub's post-commit callback. It doesn't need `LedgerHub`.

### 9.8 A read-only source over another process's store (B7)

The rules for opening a store the process does not own are `docs/cardo-projections-v1.md` §6–§7. In short: name the file under the declared state root and never search for it, never create it, never take a write lock, and keep reads short. In code:

- **Open with `cardo_store::foreign::open_readonly(state_root, relative, opts)`** (`foreign.rs`). It refuses an absolute or `..` path (`foreign_path_invalid`), a missing file (`store_missing`) and a zero-length one (`store_empty`) before the open.
- **Answer every trait call inside one `ReadOnlyStore::read(|tx| ...)`.** It is one deferred read transaction, which gives invariant 2. It takes `&mut self`, so the source holds the store in a `Mutex`.
- **Copy rows out inside the closure**, and decode JSON after it returns. SQLite execution is bounded by `opts.max_read` (250 ms by default): a statement past the deadline is interrupted, and a read that returns past it answers `read_overrun`. Rust code between statements can't be preempted, so set `limit` to fit the bound.
- **Map errors with retries in mind.** `read_overrun` and SQLite busy errors are transient, so map them to `SourceError::Unavailable`. Any other `ForeignError` converts to `cardo_store::Error` (`Error::Foreign`, keeping its code), and from there to `SourceError::Store`.
- **`head`** is read from `sqlite_sequence` (§9.3). A read-only connection can read it. **`floor`** is the owner's own floor.
- **`fence_database()` returns `None`** (§9.6).
- **`wake()`** is `Wake::never()`, or a `Wake::pair()` that the product feeds from the owner's change feed. A feed line is only a hint, so a dropped connection costs latency and never an event.
- **Tests use `OpenOptions::test()`** (`Isolation::Test`), which refuses (`live_root_refused`) a state root outside the temp directory and `opts.fixture_dirs`.

### 9.9 Prove it with the conformance kit

A product runs `cardo_store::ledger::conformance::run(make)` (`ledger/conformance.rs`) against its own source, in its own tests. `make` returns a fresh, empty source and a `Mutator` that writes to it. Each `Mutator` call commits before it returns:
- `append`, `delete`, `compact`, `prune_through` (which moves the floor) and `replace`;
- `hole()`: allocate at least one seq that never becomes a row of this source;
- `filter(kinds)`: build the source's filter for those kinds, or for every row.

S2's mutator and kit run are in `crates/cardo-store/tests/ledger.rs`. Its `hole()` appends to a sibling ledger that shares the sequence.

The kit asserts invariants 1–7 after every step, and panics with `S1 invariant <n> (<name>)` on a violation. A failed mutation or read panics with `S1 kit setup`, which is never an invariant's verdict. The kit doesn't check 8 (filter) or 9 (fence database). The product tests those itself:
- an unknown filter key answers `SourceError::Filter`, as S2's `kinds` filter does;
- `fence_database` is the file whose delete paths call `fenced_bound`.

For a read-only source (§9.8), the `Mutator` writes through its own writable connection to a fixture file under the temp directory. The source opens that file with `open_readonly` and `OpenOptions::test()`.

**Subscribing.** With a conforming source, start a cursored subscription with `cardo_store::subscribe::subscribe_db` or `subscribe_external` (`subscribe/mod.rs`); each returns a `CursoredHandle`. The modes, batches and resets are subscriptions §5.

## 10. Projections: `ingest_only`, live sets, resync and `bootstrapping`

A projection of another store is a rebuildable graph that only ingest writes. The rules are `docs/cardo-projections-v1.md` §2.1, §4 and §5, and the wire grading contract is `docs/cardo-wire-v3.md` §19–§22. The praesidium kernel's `praesidium` graph is one. A product turns it on with:

- **`document.open` with `"rebuildable": true, "ingest_only": true`** and `"durability": {"mode": "none"}`. Every write but an ingest run is then refused `projection_read_only`. A mirrored fact changes through the owner's own API, and comes back through ingest.
- **`reports_catch_up: true` on the ingest operation's declaration.** The graph then carries `bootstrapping` until every feed has caught up. `LedgerIngest` answers `caught_up` for the product.
- **`live_until` on observation types whose membership ends with time**, naming a nullable string domain attribute; the projector sets it on every upsert to an RFC 3339 time, or `null` while live. Bootstrap only the live set. Inject a fixed clock with `CoreAdapter::with_clock` to test it.
- **`resync_every_ms` on `ingest.attach` when the source deletes above the floor** (the praesidium kernel's feeds use 600 000). Every page of a resync pass must be a fresh read at call time; never hold a snapshot across pages.
- **The ready line after the bind** (§3.1), not after the bootstrap. `App::run` prints it there.

**Node ids are scoped to one host incarnation** (projections §5). A consumer that persists a reference across incarnations keys it on the type's declared `natural_key` and re-resolves after an incarnation change.


### Structured log destinations

`App::run` routes the runtime's slow-run and wire-request JSON objects into the kernel log (§3.6). A product that composes the parts routes them itself with `cardo_runtime::perf::configure_slow_runs(wall, cpu, Some(sink))`. `cardo_agent::configure_effect_log_sink(Some(sink))` independently routes cardo-agent's effect-wire request and stream JSON objects. Both sink types are `Arc<dyn Fn(serde_json::Value) + Send + Sync>`. Configure them before serving; the callback runs outside the configuration lock. The effect sink's default writes the same JSON line to stderr; passing `None` restores that default.

## 11. Modules

`cardo new DIR` creates a complete module with no build: `module.json`, `types/item.json`, `operations/items.py` and `guides/<name>-start.md`. The directory must not exist; its final component becomes the module name and first graph name. Reserved and invalid names refuse. Run `cardo check DIR`, then `cardo serve DIR --root ROOT`, and in another terminal `cardo --root ROOT <name> help <name>-start`. The served guide walks through create, query, patch, undo and the example `finish` handler, and shows an optional rules.py. Each scaffold's guide name includes its module name so several scaffolds load beside each other. `cardo new --help` is available without a running kernel.

A portable module is types, Python handlers, programs and guides under one name of its own (design §3.1, §3.8). A kernel's own module is instead a product package: it ships with that kernel, and claim 2 does not apply. Check it offline with `cardo check DIR --app NAME`. Routed kernels share module declarations and processes but currently refuse modules declaring graphs, programs or feeds; serve a portable module alone or load it into a single-owner kernel. This remains a known growth gap (design §13.1). `crates/cardo-app/src/dir.rs` loads it; the stock `cardo serve DIR` is `App::new(name).dir(DIR).run()` (`crates/cardo-cli/src/dirs.rs`).

```
notes/
  module.json           {"name": "notes", "version": "0.1.0", "protocol": 3, "graphs": [{"graph": "notes"}]}
  types/note.json       a node type, or {node_types, node_families, hierarchies}
  operations/notes.py   handlers: from cardo import operation, Graph
  checks/note.py        optional predicates: from cardo import check, Violation
  programs/feed.py      optional long-running programs
  guides/start.md       optional prose, served through discovery
```

**Loading** (`.module(path)` at startup, `kernel.load {path}` / `cardo <mount> load DIR` at run time), in order:

1. The manifest, `module.json`, is checked as a closed object (a module with only the earlier `app.json` is read the same way; both files present refuses `app_json_invalid`): `name`, `version`, `protocol` (3), `graphs` (`[{graph, durability?, history?}]`, `durability` `per_commit` by default or `explicit_save`), `feeds` (§15), `python` (`{minimum}`) and `limits` (`{batch_seconds}`, a positive whole number), and optional opaque `metadata` (a JSON object). Each problem is one violation `{path, rule, message, fix}`, and the load refuses with the first violation's rule as its code. `limits` are the kernel's when the module is served alone: `cardo serve DIR` sets `Limits::batch_seconds` from them (discovery's `batch_seconds_max`); loaded into another kernel, the host's limits apply. `limits.long_calls`, `long=True`, `idempotency=` and `timeout=` are described in §11.3; module ledgers are in §11.4.
2. The name: one of `cardo_app::RESERVED_NAMES` refuses `name_reserved`; one that is not lowercase letters, digits, `-` and `_` refuses `name_invalid`; one already loaded refuses `directory_loaded`.
3. Every type, family, hierarchy, operation and check is named `<name>.<thing>`; another prefix refuses `foreign_prefix`. A Rust kernel may list paths with `.own_module(path)` (earlier `.own_dir`): those modules may also declare `<kernel>.<thing>`, and their provider identity is `<kernel>.<module>`, with `<kernel>` from `App::new`, independent of mount or instance. Listing does not load; also use `.module(path)` or run-time `load`. The module name remains one plain word for `load`, `unload` and the `status` module list. Other modules cannot use the kernel prefix. `cardo serve DIR` lists no own modules. A type is `schema_version: 1` unless it says otherwise, and admits the generic `node.*` operations (`edits: generic`) unless it says `"edits": "handlers_only"`.
4. A type or operation name the kernel already has refuses `duplicate_type` or `duplicate_operation`, and a graph the kernel already has open refuses `duplicate_graph`.
5. With Python under `operations/`, its one handler process starts (`python -m cardo.handlers`, programs v1 §4.5) and imports every file there. A file that does not import is one `import_failed` violation at its line; a handler whose declaration is wrong is one violation per problem (`unannotated_parameter`, `undescribed_argument`, …).
6. The provider `<name>` is enabled from the types, the handlers' declarations and `guides/` (each guide's name is its file stem). The handler process becomes the owner's worker for that provider through `CoreAdapter::worker_source`.
7. Its graphs open from `state/<kernel>/<instance>/graphs/<graph>.doms.json`, restored when the file exists, in the kernel's saved-graph format. A kernel made only of modules, which names no format, saves in format `cardo`; a kernel with no format loading a module with graphs refuses `format_required`.
8. Its `programs/*.py` start under the supervisor (programs v1 §2), each with the config `{socket, mount, dir, directory, program}`.
9. A module loaded at run time is remembered in `state/<kernel>/<instance>/dirs.json` and loaded again at the next start; the record's `dirs` and `kernel.status`'s `modules` list it. A remembered module that does not load at a start is reported in `modules_failed` (also `dirs_failed`), stays remembered, and the kernel serves without it. A `.module()` module that does not load refuses the start (a cold failure, design §3.6).

A step that refuses undoes the steps before it: the graphs it opened close, the provider is disabled, the handler process stops.

**Ordered watched roots.** Use `App::module_roots([shipped, editable])` or the same builder on `ModulesConfig`. Roots run from lowest to highest priority. Each call to `module_roots` or `modules_dir` replaces the root configuration. To discover particular names only from the first root, pass them to `shipped_only_modules(["authoring"])`. For a module that must load synchronously or contributes graphs, module ledgers, feeds or supervised programs, use the explicit startup path. Automatic discovery and `kernel.reload` select the same serving copy, and `kernel.status` reports its directory. See [lattice §9.6](cardo-lattice-v1.md#96-the-module-host) for fallback and refusal behavior.

**Handlers.** A handler's call holds no write lane. A write handler is given a read-only snapshot of its graph; the nodes it reads (`graph.get`, `graph.query`, `graph.nodes`) are recorded, and with the caller's own node-scoped reads they are the node-scoped fence its proposed edits are staged under when it returns (`crates/cardo-runtime/src/core_adapter/sourced.rs`). A node it read that another client changed meanwhile refuses the call `stale_read`; a change to any other node does not. The caller's own fence is checked when the call is dispatched. Since protocol 3.7, `graph.history` is a deeply read-only mapping `{"undo_depth", "redo_depth"}`: the owner's retained undo/redo counts at the snapshot's session and revision (wire v3 §6.1), so a handler can tell at entry whether undo or redo is available without a receipt of its own. In a batch it describes the committed graph the batch's fence names, not the calls before it. It is `None` when the snapshot carries no observation (an older kernel, or `rules.py`'s candidate graph). Reading it is not a reservation: an undo still presents a fence, and a stale fence refuses. Its proposal holds either core edits (`set`, `patch`, `link`, `unlink`, `remove`, `upsert`, `remove_by_key`) staged with `stage_core`, or the kernel's own edits: the whole ordered list passes once to the decoder supplied to `App::rules` and uses ordinary staging. Both paths run the kernel's rules and checks. Mixed core/kernel proposals refuse `edit_rejected`. Any loaded module may propose host kinds; a kernel without its own decoder retains its unknown-kind refusal. A write that proposes nothing commits nothing. A read handler and an unfenced handler answer a value. Calls to one module run one at a time in its handler process, under the worker-call bound (`Limits::worker_call`); a call past it kills the process and answers `call_timeout`, and the next call starts a fresh process. Calls to two modules run side by side.

**Unloading** (`kernel.unload {name}` / `cardo <mount> unload NAME`), in design §3.8's order: new calls to the module refuse `directory_unloading`, and the one in flight finishes within its own deadline and its completion reaches the owner before anything else happens (`HandlerProcess::drain`, woken by `WorkerCall::finished`), so a write in flight commits; its programs stop; the provider is disabled, so its operations leave discovery; its handler process stops; its graphs close, saved; it is forgotten, and the record and `dirs.json` are rewritten.

**Reloading** ([lattice §9.6](cardo-lattice-v1.md#96-the-module-host)). Native filesystem notifications wake the module watcher. The host falls back to polling when notifications are unavailable. For interactive editing, call `App::module_watch_interval(Duration::from_millis(250))` or set the same option on `ModulesConfig` when composing your own adapter. The default is one second. A shorter interval lets a changed tree settle sooner and retries waiting candidates sooner. Idle native watches use a separate recovery cadence. The setting applies to automatic reconciliation. `kernel.reload {name?}` uses the explicit quiet-tree check in §9.6 and reports `{changed: false}` with each module's hot outcome `unchanged` when the files are unchanged.

- **Hot**: the manifest (`module.json` or `app.json`), `types/*.json`, `operations/*.py`, `checks/*.py`, `rules.py` and `guides/*.md`. A difference checks the module again (every loading check above, against what the kernel and the other modules declare), loads its handlers in a fresh handler process beside the one serving and issues one `registry.reload`, so the generation rises by one and the kernel's pid and incarnation do not change. A graph added to the manifest opens, one removed closes (what it saved stays), one whose entry changed closes and opens again. A refusal at any step before the registry takes the reload changes nothing: the running generation and its process keep serving. A changed manifest `name` refuses `name_changed`.
- **Calls in flight finish.** The old handler process is retired: the call it is running finishes within its own deadline and the process exits, never to start again; a call that reaches it after that refuses `registry_generation_moved`. An unfenced or read call returns its result across the reload; a write handler's proposal is refused `registry_generation_moved` (`sourced.rs` checks the generation only for a proposal that would commit), so its caller reads again and retries.
- **Warm**: `programs/*.py`. A changed file stops that program as `unload` does and starts it again; one added starts and one removed stops. The module's handler process and the other programs are untouched.
- **One report.** Each change is one event on the owner's stream, announced through `cardo_runtime::core_adapter::Announcer`: `registry.reloaded {directory, outcome: reloaded | refused, generation, cause: watch | command, graphs_opened, graphs_closed, violations}` (a refused one carries the generation still serving) and `program.restarted {directory, program, outcome: restarted | started | stopped | failed, pid, previous_pid, state, generation}`. Each is one kernel log line (`dir.reloaded`, `dir.reload_refused`, `dir.program_restarted`). `kernel.status`'s `changes` holds the last change at each level (`hot`, `warm`, and `cold`, this incarnation's start), and `cardo <mount> status` prints one `code: path: message -- fix: …` line on stderr per violation of a refused one.
- An in-place write that pauses long enough to produce two matching observations can expose an intermediate file. Save to a temporary name and rename it over the destination to make the full file visible at once.

**Interpreter and packages.** `just install-cli` pins cardo's interpreter with `cardo install-python`. A module without `requirements.txt` uses the kernel's pin (`.python`, §3.2). An own module listed by `.own_module(path)` uses that same pin even with requirements: the product installer prepares its packages once, independently of the data root. Every other module with requirements uses `<root>/state/<module name>/venv/bin/python`, shared by every kernel that loads that module, with cardo's package directory first on the path (`Dirs::interpreter`, `cardo_app::environment::select`). Handlers and programs use that same selection, and a hot reload of a module with Python or a `requirements.txt` asks it again before anything changes, so a changed `requirements.txt` refuses that reload `dependencies_not_installed` and the running generation keeps serving.

For each own module with a `requirements.txt`, the product installer must copy that file to `<module name>.txt` in the records directory after installing its packages. `.own_requirements(path)` names that directory; the default is `own-requirements/` beside the binary's `runtime.json`, including when `.python(pin)` names the interpreter. At startup, run-time load and hot reload, the kernel compares the file's bytes with that record. An absent or different record refuses `dependencies_not_installed`, names its path and says to reinstall the kernel. A refused reload leaves the serving generation in place. No requirements file means no record is needed. The kernel only reads these records; it does not inspect installed packages or resolve `-r` includes. Keeping included files and packages in step is the installer's responsibility. Own modules still have separate handler processes. `cardo deps install` does not select the shipped environment. Offline `cardo check --app NAME` applies own-module declaration admission, but does not reconstruct the binary's own-path list, interpreter pin or requirements records.

For every other module, `cardo [--root ROOT] deps install DIR` explicitly rebuilds the environment with the recorded interpreter, then pip installs `requirements.txt`. It requires no running kernel. Every live registry record is checked under the module's install lock; a loaded module refuses `directory_loaded`, naming `cardo <mount> unload NAME`. Unload it from every kernel before installing. A failed install prints pip's last lines and removes the incomplete environment. A successful install stores the exact requirements bytes in `venv/requirements.txt`. Loading a module whose requirements differ, or whose environment is absent, refuses `dependencies_not_installed` with `cardo deps install DIR`. The kernel never installs packages. The install lock is outside the environment at `state/<name>/deps.lock`; a load holds a shared lock from validation through registry publication, while installs serialize on an exclusive lock. A cold start retains its locks until its initial module record is published. Two modules with requirements need different names.

`cardo [--root ROOT] check DIR [--app NAME]` checks the manifest (`module.json`, or `app.json`), type schemas and Python declarations without a kernel. It imports every Python file in a scratch process on the module's current interpreter and environment (`cardo.check`), prints one refusal line per violation and exits 1 on any problem. Programs should guard their run loop with `if __name__ == "__main__"`. Checking never installs packages. `--app NAME` applies the kernel's own-module admission, accepting both module and kernel prefixes through the same loader.

Metadata is for handlers and is never the only home of a fact an operator needs. Put operator-facing facts in descriptions, schemas, guides or discoverable operations.

**Metadata and the registry (protocol 3.1).** The manifest (`module.json`) and each type declaration may carry an opaque JSON object `metadata`; cardo retains it without interpretation. Rust uses `context.registry().provider_metadata()` and each type's `declaration.metadata`. Full discovery carries declared metadata; the card names each provider carrying metadata and points to `cardo <mount> op registry.discover` for provider metadata and `cardo <mount> describe <type>` for type metadata. It belongs to the same immutable generation as the declarations: a successful load or hot reload publishes it atomically, a refused change preserves it, and unload removes it.

Every Python handler receiving `ctx` reads `ctx.registry`; graph handlers also read `graph.registry`. Both expose the same deeply read-only snapshot current at the call:

```python
# No metadata is represented by {}, including on types.
# types contains each provider's currently declared versions.
other = graph.registry["providers"]["notes"]
role = other["types"]["notes.note"]["metadata"]
```

The snapshot shape is `{generation, providers: {identity: {identity, version, metadata, types: {name: declaration}}}}`. It spans every loaded provider. The handler process receives it at start and as the registry generation moves, rather than per call. `from cardo.handlers import registry_json` makes an independent JSON copy when returning a snapshot value.

**Value checks (protocol 3.1).** Put named predicates in `checks/*.py` only; an `@check` in `operations/` refuses the load with a fix pointing at `checks/`:

```python
from cardo import check, Violation

@check("notes.note")
def note(value, registry):
    # For a type check, value is the node, including payload.
    return [] if value["payload"]["title"].strip() else [
        Violation("payload.title", "title_required", "Title is blank", "Set a nonempty title.")]
```

Set `"validate": true` on `notes.note` to run that same-named check for every created or changed node, in any graph, including a graph the kernel opens itself. A flag without its check refuses the module's load. Return `[]` or a list of `Violation(path, rule, message, fix)` objects or equivalent dictionaries. A check receives just its value and the deeply read-only registry snapshot, no graph or client. It may read its own module's files; it cannot read other nodes, write or call the kernel. Checks do not run when opening a saved file or for a migration rewrite, and changing their code does not recheck saved nodes. Ingest retains its refusal of `validate: true` types.

The host's Rust `Rules::checks(nodes, changes, context)` for ordinary stages (excluding ingest and migration) may also return `Vec<PreparedCheck>`, each `{provider, check, value, path}`. Product rules choose those values and destinations; cardo interprets no metadata. Check violations are prefixed by the host's path. A missing provider or undeclared check refuses `check_missing`, naming both. All returned violations are collected before any commit. Checks run before both ordinary and batch dry-run results under the existing worker-call bound (`Limits::worker_call`), at the stage's generation. An exception or deadline refuses without committing. Changed `checks/*.py` reload hot with the module's declarations and operations. `rules.py` remains whole-graph validation for the module's listed graphs.

**Graph rules.** Optional `rules.py` defines `validate(graph, changes)` in the module's handler process (`cardo.rules`). Import `Graph`, `Changes` and `Violation` from `cardo`. `graph` is the full read-only candidate; `changes.created`, `changes.changed` and `changes.deleted` are sets of node ids. Return `[]` to accept, or a list of `Violation(path, rule, message, fix)` objects or dictionaries with those four string fields. Rule, message and fix must be nonempty. Rules run on loads and stages of the module's listed graphs, including a batch's final candidate, ingest and migration candidates; they do not check the host's graphs or another module's graphs. Undo and redo restore snapshots without running rules. A violation refuses with its rule and fix. An exception refuses `rules_failed`, a malformed result `rules_contract`, and a deadline `rules_timeout`, each naming rules.py with a fix; the graph stays unchanged. Exceptions leave the process serving; a timed-out running check kills it, and the next call starts it again. The bound includes a wait behind a handler sharing the process. A hot reload replaces rules and handlers together only when the registry accepts the new generation.

### 11.3 Long operations

For independent Python work, declare an unfenced operation with `long=True, timeout=SECONDS` and take `ctx` first. A graph read may also be long, taking `ctx, graph: Graph`; a graph write cannot. Each call gets its own process using the module's interpreter and loaded code. A reload changes new calls while old calls finish on their original code.

```python
@operation("notes.fetch", graph=None, long=True, timeout=600, idempotency="request")
def fetch(ctx, request: str) -> dict:
    """Fetch material for the notes.

    :param request: The durable identity of this fetch.
    """
    ctx.progress({"phase": "fetching"})
    result = fetch_remote_material()
    fence = ctx.app.call("graph.query", {"graph": "notes"})["fence"]
    return ctx.app.call("notes.add", {"target": {"fence": fence}, "text": result})
```

The manifest accepts `"limits": {"long_calls": 8}`. `cardo <mount> calls` lists running calls; `cardo <mount> cancel CALL` waits for one to stop. Timeout and cancel reclaim the per-call process group; unload and stop cancel their outstanding calls. Progress goes to the kernel event stream; durable output belongs in a ledger. The wire shapes, refusals and effect field are owned by wire v3 §28.1.

Each process the kernel starts for a module leads its own process group, and every kill reaches the group. A child that must outlive its parent starts its own session, for example with `subprocess.Popen(..., start_new_session=True)`.

Rust uses `Long::new(declaration, timeout, handler)` in `.handlers`, or `Openings::handler` when composing `cardo_app::parts`. The declaration may be unfenced or a graph read. `LongCall` provides `args`, an optional captured `snapshot`, `app` (the own `KernelClient`), `progress(value)` and `cancel`. Rust must honour `cancel.is_cancelled()` or `cancel.wait()` and return; it may call `cancel.effect(Effect::None)` when it knows no effect was taken. The kernel cannot kill a Rust thread and waits for it before announcing the call ended. `Limits::long_calls` bounds these calls.

### 11.4 Module ledgers

Add `ledgers/activity.json` to a module named `notes`:

```json
{"name":"notes.activity","row":{"kind":"object","fields":{"text":{"kind":"string","description":"What happened."}},"required":["text"]}}
```

The module gets a managed store automatically. An unfenced short handler
can request context as its first parameter:

```python
from cardo import operation

@operation("notes.record", graph=None)
def record(ctx, text: str) -> dict:
    """Record one activity.

    :param text: What happened.
    """
    return ctx.ledger("notes.activity").append({"text": text})
```

`append` checks the row before writing and returns `{incarnation, seq}`.
`read(after=cursor, limit=256)` returns `{rows: [{cursor, row}], cursor}`;
omit `after` to read from the start. Resume with its returned cursor to skip
and repeat nothing. Limits range from 1 to 10000. Every row field needs a
description. Rows failing the schema refuse `ledger_row_invalid` with a fix.

Long operations and programs expose the same `ctx.ledger(NAME)` method.
To append output then change a graph, use a long operation: append each row,
then call a short write through `ctx.app`. A short graph handler requesting
`ctx` refuses at load with `ledger_in_write`; its result is one graph commit.

`cardo notes follow notes.activity --after start --for 5` prints durable rows.
Pass the final cursor to `--after` to resume, including after a kernel restart.
`ledgers/` is watched: adding a declaration or optional row field hot reloads.
Any other schema change refuses `ledger_schema_changed`, with a fix to declare
a new ledger; the running declaration keeps serving. Accepted schemas survive
unload and restart. Unload retains rows but new follows refuse `source_unknown`;
load again to read the same rows. Ledger rows do not move with `graphs move`.

Code: `cardo-app::dir::ledger`, `cardo.ledgers.Ledger`, `cardo.handlers.Context`.

### 11.5 Type changes and graph moves

A compatible schema change keeps its version and reloads hot, without rewriting
nodes. Checks include inherited domain-attribute schemas as well as the type's payload schema. If any stored node fails a changed schema at the same version, reload
refuses `type_change_needs_version`. Raising the version while old nodes exist
requires a complete migration chain; otherwise it refuses
`type_change_strands_nodes`. Both refusals name the type, count, up to ten node
ids, and a fix. The serving generation remains unchanged.

Declare Python steps in `operations/` or `migrations/*.py`:

```python
from cardo import migration

@migration("notes.note", from_version=1)
def note(payload: dict) -> dict:
    payload.setdefault("summary", "")
    return payload
```

Each pure function takes only a payload and returns the next version's payload.
Keep steps while a closed saved graph may still need them. Rust
`.migration("notes.note", f)` handles the immediately preceding version;
`.migration_from("notes.note", 1, f)` retains an explicit step in a chain.

`core_adapter::migrations` checks all open graphs against the proposed schema
and staged graph rules before committing any. A raised exception, invalid
payload or rules violation refuses with the node id and changes nothing.
Successful rewrites make one ordinary history commit and receipt per graph.
One undo restores old payloads and versions verbatim; those nodes become
unavailable until redo. `kernel.status.unavailable` counts them per type.
A closed graph runs declared migrations before it is served at its next open,
including a cold start and module load. A storage failure during a
multi-graph migration ends the owner; saved graphs are independent and the
next start catches up the rest.

Move a module in this order: unload it, copy each saved graph, then load it
into the destination kernel:

```sh
cardo first unload notes
cardo graphs move first/notes second
cardo second load ./notes
```

Neither mount needs to be live. The command refuses if either owner has the
graph open, and refuses to overwrite a destination. It copies the saved file
whole, including feed checkpoint nodes; operation names stay the module's.
The source copy is retained. Ledger rows and idempotency outcomes do not move.
Single-owner graphs use `state/<kernel>/<instance>/graphs/`; routed owners use
`state/<kernel>/<instance>/owners/<owner>/graphs/` by default, obtained through
`OwnerControl::graphs_directory`. Explicit `@owner` accepts a single owner's
recorded name. Custom owner directories are advertised live and refuse an
offline move with a fix to start the kernel or use the default layout.
The retained `graph-locations.json` records this instance metadata across clean
shutdown; it does not change the saved graph format.


### 11.6 Named Rust feeds

`App::feed` and `parts::Openings::feed` take `Feed::new(graph, binding,
operation, config, interval, worker_factory)`. The factory is the existing
`cardo_runtime::core_adapter::WorkerFactory`; the ingest operation belongs to an
enabled provider declaration. The graph is a declared `GraphSpec`. Cardo registers
one in-process worker per provider and attaches each binding after opening its
graph. Feeds in one provider share the same factory (`Arc::clone`); different
factories for that provider refuse startup. `.wake(source.wake())` optionally
forwards the source's coalescing `cardo_store::ledger::Wake`. The kernel stops and
joins those forwarding threads before stopping its owner. Routed owners compose
feeds inside their own kernels.

Protocol 3 health feeds retain `last_failure: {at_ms, code, message}` (null before
failure) and `failed_runs`, alongside the current `last_error`. Success clears
only the current error. Each failed run writes one `ingest.failed` log line with
its graph, binding, operation, code and message. Protocol 2 health is unchanged.
`Limits::ingest_slow_run` (wall, 250 ms) and `Limits::ingest_slow_cpu` (CPU, 100 ms)
configure the existing slow-run warnings; the defaults are unchanged.

Discovery compatibility: an actual configured default, including a single-owner `App` kernel, retains default-owner discovery and card identity. With no configured default, ownerless discovery uses the kernel's shared catalog, including zero or multiple active owners; it never chooses a first or sole frame. Named discovery is unchanged. `Call.registry` always captures the kernel's registry.

## 15. Joining kernels through declarations

A field may declare `{"kind":"address","type":"origin.item"}`. Its value is
`{"mount":"origin","owner":"a","graph":"items","id":"item-1"}` (`owner`
is optional). Core checks only these nonblank string fields and rejects extra
keys. The type is discovery metadata; committing never connects to the target.
Discovery includes each type's `address_fields`, and the generated card prints
`type.field -> address(target-type)`. `cardo map` lists those declarations and
kernel-source feeds (`source: {app, …}`), without guessing destinations from schema. Use
`cardo dest check-addresses [TYPE]` for counts and `dangling`/`unreachable`
addresses, and `cardo dest resolve ID FIELD` to read the addressed node.
Nested objects, arrays and maps are supported; resolve uses concrete paths such
as `sources[0]` or `by_name.home`.

A module can declare another local kernel as a feed source:

```json
{"name":"dest","graphs":[{"graph":"items"}],"feeds":[
  {"name":"activity","into":"items","operation":"dest.ingest",
   "source":{"app":"origin","owner":"a","ledger":"origin.activity"}}
]}
```

Instead of `ledger`, a source can name `query: {type, where?, graph?}`. The graph
may be omitted when that owner has one graph. `owner` follows request routing:
a live multi-owner source without a default refuses a load with `owner_required`
unless it names one. An unavailable source does not prevent load or reads from
the consumer. `health` and `status` show `source_unavailable`; the program
supervisor retries with backoff.

`operation` names an unfenced read handler receiving `rows: list`, returning a
list of standard ingest edits (`kind: upsert` or `remove_by_key`). For example:

```python
from cardo import operation

@operation("dest.ingest", graph=None, effect="read")
def ingest(rows: list) -> list:
    """Map source rows to destination nodes.

    :param rows: Ledger payloads to ingest.
    """
    return [{"kind":"upsert", "type":"dest.item", "key":{"key":r["key"]},
             "payload":r, "domain":{}} for r in rows]
```

A ledger supplies its row payloads. A query supplies query rows; a removed row
has `removed: true`. The mapper must return removals for deleted natural keys
when that is the desired projection. It does no writes itself: cardo commits
its edits with the source checkpoint through the existing ingest engine.
Destination types have natural keys and a family declaring the string `source`
domain attribute, which ingest stamps. Optional `writes: [TYPE, ...]` restricts
the destination types; the default is the module's keyed types. Optional
`interval_ms` sets the safety-net interval (minimum and default 1000 ms).

`cardo.sources.app` is shipped in the Python package and runs under the program
supervisor. Ledger reads resume exclusively from the destination graph's
checkpoint. Query reads compare current state with the committed snapshot and
page their changes. A source ledger replaced or pruned past the checkpoint
refuses `source_lag`, requiring reconciliation and a new binding; it never
silently starts over. Unload detaches the feed and stops its process. Reload
replaces its captured mapper code and declaration. The checkpoint's stream
identity contains the source declaration and mapper operation, not consumer
paths, so moving the complete graph preserves its position. Source ledger rows
remain in the source's store and do not move with that graph.
