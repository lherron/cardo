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
cardo-app = { git = "https://github.com/lherron/cardo", tag = "lattice-v1.45" }
cardo-core = { git = "https://github.com/lherron/cardo", tag = "lattice-v1.45" }
serde_json = "1"
```

`src/main.rs`:

```rust
use cardo_app::{App, Exit, GraphHandler, GraphSpec, OperationResult, decode_core_edits};
use cardo_core::{
    Context, CoreEdit, CoreRules, Format, Nodes, Refusal, Rules,
    graph_data::{Candidate, Node},
};
use serde_json::{Value, json};
use std::collections::BTreeSet;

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

    fn validate(&self, nodes: &Nodes, _: &Context) -> Result<(), Refusal> {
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
cargo install --git https://github.com/lherron/cardo --tag lattice-v1.45 --locked cardo-cli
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

Depend on cardo through git, at one revision:

```toml
[workspace.dependencies]
cardo-app     = { git = "https://github.com/lherron/cardo", tag = "lattice-v1.45" }
cardo-core    = { git = "https://github.com/lherron/cardo", tag = "lattice-v1.45" }
cardo-runtime = { git = "https://github.com/lherron/cardo", tag = "lattice-v1.45" }
```

- **Every cardo crate names the same revision.** The crates share types. Two revisions give two copies of `cardo-core`, and their types don't unify.
- **Pin a lattice tag, by `tag =` or by its commit.** Both lock the same commit, and `Cargo.lock` records the full sha. For `rev = "<sha>"`, get the commit with `git rev-parse 'lattice-v1.45^{commit}'`. A bare `git rev-parse lattice-v1.45` answers the annotated tag's object. Cargo accepts it, but the `rev` string then never equals a checkout's HEAD.
- **Any other revision must be reachable from a branch pushed to the repository.**
- **Declare the dependencies in the workspace** and inherit them in the crates (`cardo-app.workspace = true`).
- **Bump deliberately.** Change every pin in one commit, rebuild, and run your own acceptance, which includes cardo's wire suite against your kernel.
- **Never commit a `path =` dependency as the pin.** To work against a local checkout, patch it on the command line:

  ```sh
  cargo build --config 'patch."https://github.com/lherron/cardo".cardo-app.path="../cardo/crates/cardo-app"'
  ```

### 1.1 What a pin move can break

Within protocol 3, names, codes and schemas are only added. The Rust API, the suites and some behaviour have changed. Each break is listed with the first tag that carries it. Report a break that isn't here as an issue, and it gets a line.

| First tag | What changed | What to do |
|---|---|---|
| lattice-v1.1 (e54d8a1) | `Refusal::InvalidCandidate` has a `details` field, `Option<Box<RefusalDetails>>`. | Add `..` to an exact pattern. Build with `Refusal::invalid_candidate(rule, message, violations)`, or add `details: None`. `Refusal::with_details` sets it. |
| lattice-v1.3 (7f18ad8) | Protocol 2 is gone: the server (`cardo_runtime::wire::bind`) and its reference profiles. A kernel serves protocol 3 only. | Delete a protocol 2 serve mode. A protocol 2 client no longer works. |
| lattice-v1.3 (7f18ad8) | `wire_suite.FoundryProfile` is gone, so a profile that subclassed it fails at import. | From lattice-v1.19, use `class MyProfile(GenerationFixture, CardoProfile)`. `wire_suite.GenerationFixture` carries the `wiresuite-gen` generation fixture, the generic edit kinds and no idempotent operation. It doesn't carry the old profile's own `format`, `write_op`, `query_types` or ingest pipeline. |
| lattice-v1.3 (7f18ad8) | `wire_suite.V2_CLASSES` is now `SOCKET_CLASSES`, with the same members. | Use the new name. The old one is an alias from lattice-v1.20. Between the two it fails with AttributeError. |
| lattice-v1.3 (5ae9f7b) | Graph file locks moved from beside the graph to the user's shared directory (§3.6). A `Durability::None` graph takes no lock and writes no graph file. | A test that needs a start to fail puts a directory at the socket path: `bind_failed`, after the record is written. |
| lattice-v1.5 | `OperationDeclaration` has `errors` (wire 3.8). | Add `errors: vec![]` to a struct literal. The type has no `Default`. |
| lattice-v1.26 (f460d5c) | `_serving_record` moved from `wire_suite` to `wire_product_profiles`. | Import it from there. From lattice-v1.41 it is public as `serving_record`, and the old name still works. |
| lattice-v1.31 (1ce99fa) | `socket2` must be 0.6.7 or newer, on Windows. A `--locked` build with an older one in the lock file fails on every platform. | Run `cargo update -p socket2`. |
| lattice-v1.31 (1ce99fa) | `cardo-agent` depends on `cardo-local`, which holds the local socket streams and has no dependencies on Unix. | Allow the crate in a check that lists `cardo-agent`'s dependencies by name. |
| lattice-v1.38 (a0edb52) | `persist::lock_graph_file` and `lock_destination` take the lock directory. | Pass `None` for the user's shared directory. |
| lattice-v1.40 (de6ff4b) | A fenced Python write handler that queries a type refuses `stale_read` when a node of that type was created, removed or changed before its commit. Nodes the filter left out count. An untyped query covers every type. | Expect a handler that reads every node to refuse on a concurrent create. Read again and retry. |
| lattice-v1.41 (d2bca58) | The default root is no longer a fixed path under the home directory. It resolves as §3.6 says, and `cardo_app::args::default_root()`, the CLI and the Python client follow it. | Before you install, set `CARDO_ROOT` or call `App::default_root` to keep a kernel's state where it was. |
| lattice-v1.41 | `wire_suite.py --target` lost its host-specific target, and `just conformance-live` requires a socket. | Use `--target live --socket PATH`. |
| lattice-v1.42 | `ClientRole::Codex` is now `ClientRole::Agent`. `ClientRole::Codex` stays as a constant with the same value. | `ClientRole::Codex` still compiles as a value and in a pattern. `use ClientRole::Codex` doesn't: import `Agent`. |
| lattice-v1.42 | `.app_written()` holds on a graph of a named owner. A write, undo or redo from a socket refuses `graph_read_only`, where it used to commit. `kernel.status` and discovery mark the graph. | Write the graph from the kernel's own code, with any in-process client. Drop the flag if clients should write it. |
| lattice-v1.42 | A second `.main_thread(f)` refuses the start with `main_thread_conflict`. It used to replace the first. The threads that service spawns from its context are joined at a stop. | Call it once. Make each spawned thread return when `ctx.stopping()` is set, or the stop runs to the watchdog and exits 1. |
| lattice-v1.42 | In an operation that a program serves, reading `ctx.registry` or `graph.registry` refuses `handler_contract`. It used to answer an empty registry. | Call `ctx.app.call("registry.discover", {})`. |
| lattice-v1.42 (b49d57f) | `graph.open` refuses `file_exists` when a file is already at `durability.path` and `source` isn't that same file, with `initial` too. It holds for `per_commit` and `explicit_save`. Before, the graph opened without the file's content, and its first commit or plain save replaced the file. | Send `source` with the same path to load the file, or choose another path. `App` graphs and module graphs already do this. |
| lattice-v1.42 (bbaa3d0) | `graph.save` of a graph that isn't open refuses `graph_unknown`, with or without a fence. Without one it used to answer `save_mode`. | Match `graph_unknown` for a graph that isn't open. `save_mode` still means that the open graph isn't `explicit_save`. |
| lattice-v1.42 (d3f863b) | `registry.enable` and `registry.reload` refuse `activation_refused` when a provider declares an operation under a built-in's name, such as `graph.inspect`. Before, the built-in still answered, and discovery listed the name twice. | Give the operation a name of the provider's own. Sharing only the first word, as `node.health` does, is fine. |
| lattice-v1.43 (80e1195) | A whole-graph fence sent to a Python write handler holds until the commit. If any other commit lands while the handler runs, the call refuses `stale_revision`. It used to commit unless that commit touched something the handler had read. The receipt says `fence: "whole_graph"`. | Read again and decide again, as for any stale fence. To allow unrelated commits, send a node-scoped fence with the nodes your decision rests on. |
| lattice-v1.43 (3be049a) | `cardo-agent`: a payload over 64 KiB is read back whole when an action is consumed, resumed or delivered again. The journal's marker used to be handed on in its place. An input that the journal couldn't keep, such as one over 1 MiB, now refuses `payload_unavailable` when a delegated action is admitted or a deferred one is resumed. An action that `HostExecutor` runs at once isn't affected. | Match `payload_unavailable`. Keep `max_input_bytes` at 1 MiB or less for a capability that is delegated or may be deferred. |
| lattice-v1.43 (c2b2a81, df7aa32) | `cardo-agent`: a projector that fails after the effect no longer fails the call or leaves the action open. The projection is `{"status": "delivery_failed", "code", "message"}`. A provider's error on the host route is `{"status": "failed", "code", "message"}` with the provider's own code, where the output schema's complaint could replace it. | Read `status` and `code` in the projection. |
| lattice-v1.43 (96f7b87) | `instance_from_path` refuses `default.json`. It used to answer `default`, which `--instance` refuses. | Handle the error, or pass `--instance NAME`. |
| lattice-v1.44 (3529f8e) | `cardo_app::Args` has the public field `logs`, and `Record` has `log`. | Add them to a struct literal that lists every field, or end an `Args` literal with `..Default::default()`. |
| lattice-v1.44 (75c1f76) | On Windows, a running kernel's module watch stops other programs from renaming a folder above a watched modules directory. | Have an installer replace the modules directory itself, or stop the kernel first. |
| lattice-v1.45 (2ac0e1d) | `default-features = false` on `cardo-app`, `cardo-client`, `cardo-runtime` or `cardo-store` leaves out SQLite. It used to do nothing. Such a build refuses idempotent app operations and managed ledgers, and has no `StoreMigrations`. | Remove `default-features = false`, or enable `store` (`sqlite` on `cardo-store`), if the product uses a managed store, ledgers or idempotency keys. |
| lattice-v1.45 (d2f7028) | On Windows, a Rust client in a Git Bash terminal window that is given no caller is named `unknown`. It used to be `tty`. | Set `CARDO_CALLER` if something reads the name. |

- **Descriptions are not stable.** Operation, type, error and guide descriptions may be reworded at any tag. If you generate code from live discovery, leave descriptions out of the comparison, or regenerate on each pin move.
- **Run cardo's suites at your pin.** Import them from Cargo's own checkout of the pinned commit, `~/.cargo/git/checkouts/cardo-*/<short rev>/conformance/`, which a build of your product creates (§3.11). A cardo checkout on `main` moves past every tag. `~/.cargo/lib/cardo/conformance/` is the installed CLI's copy, at the CLI's version.
- **A product with no write operation can still grade query, replay and perf.** Its profile sets `write_op = "graph.batch"`, answers `node.set` and `node.remove` calls from `put_edit` and `remove_edit`, and enables scratch `edits: generic` types in `setup`. Both `write` and `pipeline` must send those edits as the batch's `calls`.
- **Modules need no change.** Every `App` and every `parts::Kernel::start` can load modules and watches the ones it loaded. A kernel that loads none has nothing to do. Watched module directories are opt-in: `.modules_dir` or `.module_roots`. Only a kernel that owns its `CoreAdapter` adds module hosting itself, with `ModulesConfig` ([lattice §9.6](cardo-lattice-v1.md#96-the-module-host)).

## 2. Which crates to compose

| Crate | What you take from it |
|---|---|
| `cardo-app` | `App` and its openings, `Service` and `Context`, `GraphSpec`, `Unfenced` and `Call`, `Limits`, `Exit`, the record (`record`), `test::start`, and the parts for dropping down (`parts`, §3.11). |
| `cardo-core` | The `Rules` trait, `Graph`, `CoreEdit`, `decode_core_edit`, `Refusal`, `Context`, `Format`, `Schema`, and the declarations: `ProviderDeclarations`, `OperationDeclaration`, `OperationFences`, `OperationEffect`, node types and families. |
| `cardo-runtime` | `GraphHandler`, `GraphView` and `OperationResult` (`cardo-app` re-exports them), `CoreAdapter` for the `compose` opening (§3.2), `KernelClient` and the request types (`service`), ledger sources (`ledger`). |
| `cardo-store` | Primitives over your own SQLite connection: `migrate` and `schema()`, `cursors`, `idempotency`, `retention`, `timers`, the `ledger` trait with its reference ledger and conformance kit (§9), cursored subscriptions (`subscribe`), and the read-only open for a store you don't own (`foreign`, §9.8). The rules are `docs/cardo-subscriptions-v1.md`. The managed store (`docs/cardo-store-v1.md`) sets this up for the kernel's own database. |
| `cardo-execution` | `interpreter::Pin` for the `.python` opening, and `WorkerConfiguration` when you compose Python programs by hand. |
| `cardo-runtime-tokio` | `AsyncKernelClient`, `SubscriptionStream`, `ResumeStream`, `spawn_wire` and `WireTask`, for a product on tokio (§7). `cardo-app` itself doesn't depend on tokio. |
| `cardo-agent`, `cardo-agent-contracts` | The durable effect wire for agent tools (`docs/cardo-agent-v1.md`). For a new kernel, declare effects as idempotent unfenced operations instead (lattice §3.12). |

For a kernel of any size, put the declarations, rules and handlers in a library crate and compose them in a small binary, as `crates/nonvisual-domain` does. The library is then testable without a socket.

**Building without SQLite.** For protocol 3 IPC, graph files and live events without a managed database, disable defaults on every app and client dependency at the same revision.

```toml
cardo-app = { git = "https://github.com/lherron/cardo", rev = "<revision>", default-features = false }
cardo-client = { git = "https://github.com/lherron/cardo", rev = "<revision>", default-features = false }
```

Cargo combines features across packages built together. A default dependency on either crate or `cardo-runtime` enables `store`, which enables `cardo-store/sqlite`. Disable defaults on direct runtime and store dependencies too. Check the selected packages together with `cargo tree -e normal`. The shared cursor, ledger source and call tracking types still come from `cardo-store`.

This build refuses app declarations that require idempotency (including unfenced operations), and modules with managed ledgers. It cannot provide managed migrations or cursored SQLite subscriptions. Keep defaults for those capabilities. A client can still call a separate kernel that provides them.

### 2.1 Live-kernel operations in a product CLI

Your product owns its command line. For the common live-kernel operations, pin `cardo-client` at the same revision as the other cardo crates. It depends on `cardo-app`, so it suits a product that already embeds a kernel. Its functions print nothing. You choose the command names and how to show results.

| Function | What it does |
|---|---|
| `mounts` | Lists the addressable owners, with an option to include records that aren't live. |
| `status` | Reports a kernel's state, with the recorded start failure when the mount is down. |
| `card` | The whole discovery card, or one module's, with its rendered text. A kernel with several owners and no `@owner` in the address answers `Card::Owners`, a list with no text. |
| `describe` | One operation or type declaration. |
| `query`, `get` | Read nodes, with the fence. |
| `call` | Calls a declared operation with JSON arguments and an optional fence. Pass the fence from `query` or `get` straight in. |
| `stop` | Asks the kernel to shut down and waits, up to your timeout, for its lock to be released. |

Pass a registry root, and parse addresses with `Address::parse`: `<mount>[@<owner>][/<graph>]`. Match on `Failure` to tell apart a usage error, a refusal, a mount that isn't live, a transport failure, a timeout and a write whose outcome is unknown. `exit_code` gives the `cardo` CLI's codes.

A CLI in another language can run the `cardo` binary and read its JSON and exit code. The binary spells `mounts` as `ls` and `call` as `op`.

## 3. The kernel

### 3.1 What `run` does, so that no kernel writes it

`App::run` (`crates/cardo-app/src/lifecycle.rs`), in order:

1. **Arguments.** It parses the standard arguments (§3.6). Anything else is a usage error, exit 2, unless the kernel parses its own (§3.7).
2. **Name.** It refuses one of the CLI's commands or base verbs (`cardo_app::RESERVED_NAMES`) with `name_reserved`. It refuses a name that isn't lowercase letters, digits, `-` and `_`, starting with a letter, with `name_invalid`. The refusal is one JSON line on stderr, exit 1. Nothing is written and no lock is taken.
3. **Lock.** It takes the single-instance lock beside the socket. If another instance holds it, or a live record has the same mount on another socket, it prints one line on stderr and exits 75. No record or log is written.
4. **Log and record.** It opens the log (§3.6), writes the registry record with `state: "starting"` (§3.8), and routes the runtime's own lines (`rpc.request`, slow runs, panics) into the log.
5. **Kernel.** It enables every provider, starts the owner with the rules and handlers, opens every graph and loads the modules. An operation input field with no description refuses here with `activation_refused`, rule `undescribed_argument`, as `registry.enable` does on the wire. The refusal names each operation and field path on its own line.
6. **Services.** It starts them in declaration order (§3.4).
7. **Wire.** It binds the protocol 3 wire, rewrites the record as `"serving"` and prints the ready line on stdout: `{"status": "serving", "socket", "pid", "mount", "protocol", "graphs"}`. A supervisor reads the first stdout line and requires `status == "serving"`. The line means the kernel accepts calls. A projection that is still filling says so through its graph's `bootstrapping` flag (§10), and never delays the line.
8. **Wait.** It runs the main-thread service, if there is one (§3.5), and waits.

A refusal from step 5 on rewrites the record as `"failed"` with `failure: {at, code, message, fix, log}`, prints `<mount>: start refused: <code>: <message>; fix: <fix>` on stderr, and exits 1. The record stays, so `cardo <mount> status` can say why after the process is gone.

**Stopping.** The kernel stops on SIGTERM, SIGINT, `kernel.stop`, the end of stdin with `--stop-on-stdin-eof`, a service asking (`Context::request_stop`), the main-thread service returning, an essential service failing, the wire's listener ending, or a registry change that can't be saved. SIGTERM and SIGINT stop it in order once step 5 is done. A stop drops unsaved changes in a graph opened with `Durability::ExplicitSave`; save it first with `graph.save`. The order is always the same:

1. The wire. Every connection closes and the socket file is removed.
2. The main-thread service.
3. The services, in reverse order. Each one's stop signal is set, its `stop` runs, and the threads it spawned are joined.
4. The modules' programs and handler processes, then the owner.
5. The record, then the lock. The lock is released last, so a new start never races the record.

A clean stop removes the record and exits 0. A stop on a failure rewrites the record as `"failed"` with the reason and exits 1. One watchdog bounds steps 1 to 4 (10 s, `App::watchdog`). Past it the process exits 1, naming the reason.

**Panics.** A panic on the owner thread outside a handler, in commit code, ends the process with exit 101, and `run` first writes `owner_panicked` into the record. A panic inside a Rust handler, or inside `impl Rules` while it stages, doesn't (§5.1).

### 3.2 The openings

Every opening is optional. [Lattice §9.2](cardo-lattice-v1.md#92-the-openings) says, for most of them, how a module author reaches the same capability, or that only Rust can.

**State and operations**

| Opening | Method | Notes |
|---|---|---|
| Rules | `.rules(factory, decode_edits)` | An `impl Rules` (`cardo-core`), and the decoder for edits a worker proposes. Call it first: it changes the type the graph handlers are written against, and after `.handlers`, `.attacher` or `.compose` the start refuses `composition_order`. Without it the kernel has core edits only (`CoreRules`, `decode_core_edits`). |
| Prepared checks | `Rules::checks(nodes, changes, context)` | Returns `Vec<PreparedCheck>` for ordinary stages. Module authors use `@check` and `validate: true` (§11). |
| Types, operations | `.provider(&ProviderDeclarations)`, `.provider_json(Value)` | One call per provider, enabled in order. Every operation input field needs a `description`. |
| Handlers | `.handlers(iter)` | `GraphHandler` for an operation on a graph, `Unfenced` for one with none (§5), `Long` for an independent call (§11.3). One handler per operation. |
| Graphs | `.graph(GraphSpec)` | Opened at start and restored when its file exists (§3.3). The spec carries the file's format. A file with another format refuses `format_unsupported`, and one with no format field refuses `codec_invalid`. Every graph of one owner has one format, or the start refuses `format_conflict`. |
| Format | `.format(Format)` | The saved-file format for graphs that clients open at run time with `graph.open`. A save or durable open with no declared format refuses `format_required`. |
| Migrations | `.migration(type, f)`, `.migration_from(type, version, f)` | Payload rewrites: from the preceding version, or one explicit retained step, into the next version (§11.5). |
| Store | `.store(cardo_store::Migrations)` | Opens `state/<kernel>/<instance>.db` and migrates it. An idempotent declaration enables it without this call. Services use `Context::store()`, graph handlers `GraphView::store()`, unfenced handlers the field `Call::store`. Each is an `Option`. |
| Writes at current | `.current(\|op, requested_graph\| Option<graph>)` | See below. |
| Resources | `.attacher(type, f)` | The `resource.attach` answer for an attachable type (`docs/cardo-wire-v3.md` §29). |
| Caller | `.caller(\|request\| Option<Value>)` | Gets `CallerRequest { envelope, connection, module }` and replaces the envelope's caller before dispatch. Without it the caller JSON passes through, except that a request with a module credential has the module's identity as its caller. Rust graph contexts, `Call` and `LongCall` expose `caller`. A Python handler takes `ctx` anywhere in its signature and reads `ctx.caller`, which is outside the input schema. `parts::Openings::caller` is the same opening. |

*Writes at current.* `.current` gets the operation and the graph named in the request, if any. It maps a graph operation declared `fences: none` to the graph it commits on when the caller sends no fence. The last writer wins. Use it for a write that doesn't depend on what the caller last read, such as recording an observation or touching a timestamp. The handler is an ordinary `GraphHandler`, and its rules still run in the commit. A client never asks for this: `"current"` sent over the wire refuses `fence_required`. The start refuses a mapped operation that is fenced (`current_fenced`) or that names a graph the kernel doesn't open (`current_graph_unknown`). It is for a single owner. A router supplies its own `current_graph`.

**Modules**

| Opening | Method | Notes |
|---|---|---|
| Modules | `.module(path)` (earlier `.dir`) | A module loaded at every start (§11). One that is refused stops the start. A kernel also loads modules at run time with `kernel.load`. |
| Own modules | `.own_module(path)` (earlier `.own_dir`) | Lists a module as the kernel's own without loading it. `.module(path)` or a run-time `load` loads it. (`ModulesConfig::own_module` also loads it.) Its provider is `<kernel>.<module>`, and it may declare names outside its own (§11). |
| Watched modules | `.modules_dir(path)`, `.module_roots(paths)`, `.shipped_only_modules(names)`, `.module_watch_interval(d)` | Directories of own modules that load as they appear (§11). |
| Own requirements | `.own_requirements(path)` | The directory of `<module name>.txt` records your installer keeps. The default is `own-requirements/` beside the binary's `runtime.json` (§11). |
| Python | `.python(Pin)` | The interpreter for modules' handler processes and programs. The default is `<prefix>/lib/<binary>/runtime.json` beside the running binary. `CARDO_PYTHON` overrides its executable. With `CARDO_PYTHON_PACKAGE` it replaces the record, for a build tree. It is resolved when the first module needs Python. |
| Command variables | `.command_var(name, value)` | A value that modules' command bindings name as `{name}` (lattice §3.5.1). `module` is reserved. |

**Work, feeds and owners**

| Opening | Method | Notes |
|---|---|---|
| Derived work | `.derived(domain, schedule)` | One evaluation service per owner. The hook takes the committed graph, the registry view and an opaque context. See [Derived work](#derived-work). |
| Maintained derivation | `.derived_with(domain, plan)` | A `Derivation`: policy, immutable preparation and bounded resource observation. See [Derived work](#derived-work) and lattice §9.5.1. |
| Executor | `.executor(Arc<dyn WorkExecutor>)` | Runs the pending commands of an adapter you write yourself. The kernel's own adapter never uses it: derived work goes in `.derived`. |
| Named Rust feeds | `.feed(Feed)` | `Feed::new` takes the graph, binding, ingest operation, config, interval and worker factory, with an optional `.wake` (§11.6). |
| Ledger sources | `.ledger_sources(LedgerSources)` | Rust ledger sources (`docs/cardo-wire-v3.md` §13), declared in discovery and served. |
| Owners | `.owners(\|control\| router)` | Several owners behind your `OwnerRouter` (lattice §5.4). See below. |
| Owner construction | `OwnerControl::start_owner(name, openings)` | Creates one owner, with its own graphs, rules, format, feeds and derived work. |
| Owner name | `.owner_name(name)` | The single owner's name on the wire. The default is the kernel's name. |
| Owner composition | `.compose(\|adapter\| …)` | What the named openings don't cover: Rust workers and ingest sources (`CoreAdapter::worker`, `source_worker`, `in_process_worker`) and cursored subscriptions (`CoreAdapter::subscriptions`). Runs on the adapter before the owner starts. |

*Several owners.* Call `control.start_owner(name, fresh_openings)` and keep its `OwnerInstance`. Put graphs, graph handlers, rules, format, feeds and derived work in those openings. On the `App`, the start refuses them with `owners_exclusive`, and `.attacher`, `.compose`, `.current` and `.executor` too. `.rules` is ignored there. Providers, modules and their processes are shared across the kernel. `OwnerControl::retire` ends a retired owner's streams once the wire is bound. A kernel with a router refuses modules that declare graphs, programs or feeds.

**Lifecycle**

| Opening | Method | Notes |
|---|---|---|
| Services | `.service(s)`, `.optional_service(s)` | §3.4. |
| Main thread | `.main_thread(f)` | §3.5. |
| Arguments | `App::with_arguments`, `App::with_argv`, `.args` | §3.6 and §3.7. |
| Default root | `.default_root(dir)` | §3.6. |
| Private locks | `.private_graph_locks()` | §3.6. |
| Build identity | `.build("1.2.3+abc")` | §3.8. |
| Stop policy | `.stop_unsupported(fix)` | Refuses `kernel.stop` with your fix, for a kernel whose lifecycle something else owns. |
| Shutdown bound | `.watchdog(Duration)` | 10 s by default. |
| Clock | `.clock(Clock)` | The clock that ingest and `live_until` read, for tests. The default is the system clock. Log and record times always use the system clock. |
| Limits | `.limits(Limits { … , ..Limits::default() })` | Sizes of the owner queue, subscriber queues, tombstones and event ring, and the idle poll. Also the worker-call bound (3 s), `long_calls` (8), `ingest_slow_run` and `ingest_slow_cpu` (wall and CPU warning bounds, 250 ms and 100 ms) and `batch_seconds`, the deadline of one `graph.batch` (30 s, `batch_seconds_max` in discovery, wire v3 §7.1). |

### 3.3 Graphs

`GraphSpec::new(graph, format)` is a per-commit graph: every commit is written before it is acknowledged. Its file is `state/<kernel>/<instance>/graphs/<graph>.doms.json`. The file keeps the `cardo_doms` key and layout across versions.

| Method | Effect |
|---|---|
| `.durability(Durability::ExplicitSave)` | Saves on `graph.save`. |
| `.durability(Durability::None)` with `.rebuildable(ingest_only)` | A projection (§10). It reads and writes no graph file and takes no graph lock. |
| `.history(json!({"bounded": 200}))` | Sets the undo history. |
| `.existing()` | The file must exist. A start without it refuses `graph_missing`, naming the path and a fix. Without this call a missing file opens empty. |
| `.at(path)` | Keeps the graph in a file the operator names, such as an editor's `PATH` argument. |
| `.initial(document)` | What a new graph holds. |
| `.app_written()` | Only the kernel's own code writes the graph. |

**`.at(path)`.** The graph is restored from that file, `.existing()` checks it, and saves write it, with the same format check. A `graph.save` to another path moves the graph there, unless it is a copy. Without `.existing()`, a missing file opens empty (or with the initial content), and the first save or commit creates it. `cardo graphs move` doesn't reach a graph kept this way.

**`.initial(document)`.** `document` is what a saved file in the graph's format holds. When the graph's file is absent, the graph opens as if that file had been there. It is checked as a restore is, before the kernel serves, with no commit of its own. Nothing is written until the first save or commit, though the graph takes its usual lock. An old document that needs a migration is the exception: the migration commits. When the file exists, it is restored and the document is ignored. A client gets the same with `graph.open {initial: document, durability: {mode: "explicit_save"}, graph: name}`, which creates no file or lock. `source` and `initial` exclude each other (wire v3 §8).

**`.app_written()`.** In-process writes are admitted, including a service's client. Writes over the wire, undo and redo refuse `graph_read_only`. `kernel.status` and the card mark the graph as `app_written`. This is separate from `.rebuildable(true)`, which allows only ingest to write and refuses `projection_read_only`. In a named owner's openings it holds the same way, whatever your router admits. Only a call from a socket is refused: any in-process client writes, whatever its role.

**Saving with a fence.** `graph.save`, save-as and copy accept the whole-graph fence from a read (protocol 3.6). The owner checks the session and revision before it touches the destination. An unfenced save saves whatever is current when it runs. From Python: `ctx.app.call("graph.save", {"graph": name, "path": path, "fence": observed_fence})`. From the CLI: `op graph.save … --fence TOKEN`. Native clients use `CommandRequest::Guarded`. See wire v3 §8.2.

### 3.4 Services

A service is a thread of yours, or several, with a lifecycle: a watcher, an HTTP listener, a simulation.

```rust
struct Watcher;

impl cardo_app::Service for Watcher {
    fn name(&self) -> String {
        "watcher".into()
    }
    fn start(&mut self, ctx: &cardo_app::Context) -> Result<(), Failure> {
        let client = ctx.client().cloned().expect("one owner");
        let stop = ctx.stopping().clone();
        ctx.spawn("loop", move || {
            while !stop.wait(Duration::from_secs(1)) {
                let _graphs = client.snapshot(); // read or write through `client`
            }
            Ok(())
        })
        .map_err(|e| Failure::new("thread_failed", e.to_string(), "raise the thread limit"))
    }
}
```

- **`start` returns once the service is running.** It runs after the graphs open and before the wire binds.
- **`stop(&mut self)`** is optional. It runs at shutdown, once the stop signal is set.
- **`ctx.spawn(name, body)`** runs `body` on a thread cardo watches. An `Err` or a panic is the service's failure. The thread is joined when the service stops, so return once the stop signal is set.
- **Essential or optional.** `.service(s)` is essential. If it doesn't start, the kernel doesn't, and the record has the failure's code and fix. If it fails later, the kernel stops with the reason in the record. `.optional_service(s)` is optional. Its failure is logged, `kernel.health` shows it and answers `ok: false`, and the kernel keeps serving.
- **The kernel is always essential.** If your product must keep running while its kernel is down, compose the parts instead (§3.11).
- **A service that wants tokio starts its own runtime**, and uses `cardo-runtime-tokio`'s adapters (§7) over `ctx.client()`.

The context (`cardo_app::Context`) gives:

| Method | What |
|---|---|
| `client()` | The in-process `KernelClient` of the kernel's owner (§3.12). `None` only for a router with no default owner. |
| `store()` | The managed store, when there is one. |
| `paths()` | The paths of §3.6. |
| `log()` | A logger on the kernel log. |
| `stopping()` | The service's stop signal. |
| `request_stop(reason)` | Asks the kernel to shut down in order. |
| `fail(failure)` | Reports a failure. Once the service is stopping, it is only logged. |

### 3.5 The main-thread service

`.main_thread(|ctx| { … Ok(()) })` takes the process's main thread, for a window toolkit that must own it. There is one: with a second, the start refuses `main_thread_conflict`. It runs once the kernel serves, and cardo's own work runs on other threads. When it returns, the kernel stops. It must return once `ctx.stopping()` is set, which happens at shutdown after the wire stops. It is essential: an `Err` or a panic stops the kernel with the reason in the record. Threads you spawn from its context are joined after it returns, within the watchdog's bound.

### 3.6 Standard arguments and paths

| Argument | Meaning |
|---|---|
| `--root DIR` | The directory every path hangs from. |
| `--logs DIR` | The folder for the log, in place of `logs/<kernel>/` under the root. |
| `--instance NAME` | Names this instance. |
| `--socket PATH` | Where the wire listens. |
| `--started-by start\|foreground` | Recorded in the registry record. |
| `--stop-on-stdin-eof` | Stops the kernel in order when stdin closes. |

The root is `--root`, then `CARDO_ROOT`, then the product's `App::default_root(dir)`, then the platform default: `$XDG_DATA_HOME/cardo`, else `~/.local/share/cardo`, or `%LOCALAPPDATA%\cardo` on Windows (`docs/cardo-lattice-v1.md` §9.1, `cardo_app::Paths`).

The mount is `<kernel>` for the unnamed instance and `<kernel>:<instance>` otherwise. Paths under the root:

| Path | What |
|---|---|
| `run/<kernel>/kernel.sock` (`<instance>.sock` for a named instance) | the socket, unless `--socket` |
| `<socket>.lock` | the single-instance lock |
| `<socket>.ledger` | the module ledger service, once a module declares a ledger |
| `run/cardo/kernels/<mount>.json` | the registry record (on Windows, characters such as `:` are percent-encoded) |
| `state/<kernel>/<instance>/graphs/` | saved graphs (`default` for the unnamed instance) |
| `state/<kernel>/<instance>.db` | the managed store |
| `logs/<kernel>/kernel.log` (`<instance>.log`) | the kernel log, JSON lines `{ts, level, component, event, data}`, unless `--logs` |

- **Long paths.** A default socket path of 104 bytes or more falls back to `/tmp/cardo-<uid>/<hash>.sock`, named from the canonical root and the mount. A ledger socket that long also falls back to a hashed name there. On Windows the limit is 108 bytes and the directory is the user's own. `App::paths()` reports the paths without creating directories. The short socket's final name is known once the root exists.
- **Logs elsewhere.** `--logs DIR` (`Args.logs`) names the folder itself, and the file in it is still `kernel.log` or `<instance>.log`, so give each app its own folder. `Context::paths().logs` is that folder. The record names the file, and `cardo <mount> log` reads it there. A clean stop removes the record, so for a stopped kernel pass the folder again: `cardo <mount> log --logs DIR`.
- **Graph locks** live in `~/.cache/cardo/locks` (`%LOCALAPPDATA%\cardo\locks` on Windows, and beside the graph's file on Unix with no `HOME`), where every kernel of the user and `cardo graphs move` find them. `.private_graph_locks()` puts them in `<root>/run/cardo/locks`, for an app that must create nothing outside its root. Kernels of that root still exclude each other. Kernels of another root and `cardo graphs move` don't see those locks, so use it only when nothing else opens the app's graph files. Keep such a root short enough that `<socket>.ledger` also fits, because the fallback still uses `/tmp/cardo-<uid>/`.
- **Launching a kernel you own.** Pass `--stop-on-stdin-eof` and keep the write end of the kernel's stdin pipe open. Closing the pipe starts the ordered shutdown.

Your product's own launcher starts its kernel. For a module with no binary, use `cardo serve DIR`.

**One command.** `cardo serve DIR --once [--lock-wait SECONDS] -- COMMAND [ARG…]` starts the kernel, runs the command while it serves, and shuts down in order. It needs Unix, and only `cardo serve` has it.

- The command inherits stdin, stdout and stderr. The ready line goes to stderr.
- The exit status is the command's, or 128 plus the signal that killed it. A command that can't start gives 126 or 127. A kernel that can't start gives its own.
- The lock wait is 60 seconds by default. Past it the exit is 75, with the holder's pid when the registry has it. Each caller gets its own kernel once it holds the lock.
- The mount has ordinary discovery and the same wire. A command that uses a non-default root passes its own `--root`.
- Not supported: work between runs, subscriptions, watches or streams across runs, sharing or handing off a kernel, exit when idle, and startup triggered by a client.

### 3.7 Product arguments

`App::with_arguments(name, usage, parse)` takes the standard arguments out of the process's arguments. It gives the rest to `parse`, in order, positionals included. A parse error prints the usage and exits 2. The parsed value is yours, to build graph specs, services and handlers from:

```rust
let (app, file) = App::with_arguments("board", "FILE", |rest| match rest {
    [file] => Ok(file.clone()),
    _ => Err("name one FILE".into()),
});
let app = app.graph(GraphSpec::new("board", Format::new("board", 1)).at(&file));
```

If the binary has already consumed arguments, such as a `serve` subcommand, call `App::with_argv(name, usage, &remaining, parse)`. `remaining` excludes the executable and what was consumed. It takes out the standard arguments and gives the rest to `parse`, as `with_arguments` does. Both keep the process's original arguments in the registry record.

### 3.8 The registry record

`run` keeps one record per instance (lattice §4). Only the lock holder writes it (`cardo_app::record::Record`).

| Field | Meaning |
|---|---|
| `name`, `app`, `instance` | The mount, the kernel's name, and the instance's name. |
| `socket`, `pid`, `started_at` | Where and when it runs. |
| `protocol` | `{major, minor}`. |
| `cardo` | The cardo commit `cardo-app` was built at, or `unknown (<version>)` when git couldn't tell. |
| `build` | Your build identity, from `App::build("1.2.3+abc")`, or null. |
| `incarnation` | The owner's `host_incarnation`. Null while starting, and for a router with no default owner. |
| `dirs` | The modules it loaded, with each manifest's `version` or null. `kernel.status` also gives them as `modules` in the record it returns. |
| `graphs`, `graph_locations` | The open graphs, and each owner's graph directory. |
| `log` | The kernel's log file. Null in a kernel composed from parts that doesn't set it: the log is then taken to be at its default place. |
| `state` | `starting`, `serving` or `failed`. |
| `failure` | `{at, code, message, fix, log}`, or null. |
| `start` | `{by, argv, cwd}`. `by` is `foreground` or `start`. |

A record is live when its pid runs and the lock beside its socket is held (`Record::is_live`). `cardo_app::record::list(root)` reads every record under a root and marks each live or not. A file that doesn't parse is skipped. A kernel killed with SIGKILL leaves a record that reads as not live, and the next start replaces it.

If you compose the parts, `parts::Record::new(app, instance, socket, graphs, dirs, start)` makes a starting record with the same revision, protocol, pid and start time as `App::run`. `cardo_app::REVISION`, also in `parts`, is that revision. Use `.serving(incarnation)` once the kernel binds. Use `.failed(&failure, log_path)` when the start fails and your process goes on. The constructor takes no lock and writes no file: hold the instance lock while you write the record.

### 3.9 Operations every kernel answers

Beside the base operations of the wire (`docs/cardo-wire-v3.md`), every kernel answers these unfenced operations, under provider `kernel`:

- **`kernel.status`**: the mount, pid, protocol, owners, incarnation, registry generation, graphs, services, feeds, unavailable nodes and the `record`, with the lists below. With no default owner there is no incarnation or generation. If you compose the parts, call `Kernel::set_status` to supply the record.
  - `modules`: each module that serves, with its name, path, version, `origin` (`build`, `load` or `modules_dir`), state, graphs, operations, types, `handler_pid`, processes, programs and load time. A module whose last hot edit was refused keeps serving its previous version. It stays here and carries `refused_edit: {code, message, violations, at}`. Its message is `module <name> kept its previous version: the edit was refused: …`.
  - `modules_failed`: refused modules that serve nothing, with their violations.
  - `dirs` and `dirs_failed`: the earlier names of these lists, kept until protocol 4. A refused hot edit shows in both as `refused`.
  - `ignored`: subdirectories of a watched directory that are not modules.
  - `changes`: the last change at each level (§11).
  - `stop`: `{supported: true}`, or `{supported: false, fix}`.
- **`kernel.health`**: `ok`, each service's `{name, essential, main_thread, state, since, failure}`, `programs` (each module program's last state, as `<module>.<program>`), `feeds` (the default owner's `ingest.status` bindings) and `handler_panics`.
- **`kernel.load {path}`**, **`kernel.unload {name}`** and **`kernel.reload {name?}`**: §11. A kernel with a router loads shared types, operations, handlers and guides, but refuses modules that declare graphs, programs or feeds.
- **`kernel.stop`**: answers `{"stopping": true}`, then starts the ordered shutdown of §3.1 once the answer is written. `App::stop_unsupported(fix)` or `parts::Openings::stop_unsupported(fix)` refuses it instead with `stop_unsupported` and that fix.
- **`call.list`** and **`call.cancel {call}`**: the long calls that are running (§11.3).

### 3.10 Testing a kernel

`cardo_app::test::start(app)` runs the whole kernel in the test's process, on a scratch root under `/tmp` unless the app's arguments name one. It returns once the kernel serves:

```rust
#[test]
fn it_serves() {
    let running = cardo_app::test::start(App::new("probe")).ok().expect("a start");
    assert!(running.socket().exists());
    assert_eq!(running.stop().0, 0);
}
```

- `Running` has `socket()`, `record()`, `paths`, `stop()` and `wait()`. No signal handlers are installed and no ready line is printed.
- A start that refuses answers `Err(Box<Refused>)`, with `exit` and `paths`. Its `record()` is the failed record, or `None` when the start failed before it wrote one.
- `crates/cardo-app/tests/app.rs` shows both.

**Describing operations without a running kernel.** The same start works outside a test. A program can answer a flag of its own, such as `--describe NAME`, by starting an app that has its declarations but no services, and asking `cardo_client::describe(&running.paths.root, &address, name)`. The answer is what a live kernel gives. Branch off before the program opens real state, and give the app no `--root`. Modules added to that app load as usual, with their Python and programs.

`cardo <mount> conform` runs the wire suite's socket classes against cardo's own reference kernels, `cardo-proof` and `cardo-ui`. For your kernel, run the suites from your pin (§1.1, §3.11).

### Derived work

Derived work is a slow computation over a committed graph, such as a layout or a build, that runs off the owner and is recorded as a job. `App::derived` and `parts::Openings::derived` host `cardo-execution`'s `EvaluationService` on the owner (`crates/cardo-app/src/derived.rs`). Lattice §9.5 is the contract. `crates/cardo-proof/src/derived.rs` is a complete `.derived` example, and `conformance/derived_suite.py` grades commits, sessions, module reloads and loads, with a break proxy for each of the first three.

**The hook.** It takes `(&Graph<R>, &RegistryView, &Value)` and returns `Result<Option<JobInput<D::Submission>>, Refusal>`. `JobInput` has `worker: Value` and `private: D::Submission`. Send only the worker part across your process boundary. Presentation and identity projection belong in those values, and so do resource snapshots, unless you use `derived_with`. No product fields enter the shared job table.

**The domain.** An `ExecutionDomain` lives as long as the owner.

- It implements `execute`, for a minimal worker adapter. Or it overrides `execute_job`, which receives `JobContext { job_id, binding, cancel }` and returns `Result<JobOutput, ExecutionError>`, with `result` and `diagnostics`. `execute` has no default body, so a domain that overrides `execute_job` still defines it.
- A native domain needs no backend. A worker domain overrides `backend_start` with the factory that the service starts, owns and replaces.
- Its worker code lives in a module the kernel loads, so a path given to `.module()` is always a valid module with a manifest. The service is given the paths of the loaded modules when it is activated. A registry change queues a worker reload before later jobs. If the reload fails, jobs fail until one succeeds, rather than run stale code.
- A panic in the domain fails that job, and the next job can run.

**When it runs.** The hook runs after each commit, undo and redo, with `{}` as context. `job.start {graph, target, context?}` uses the same hook. The context is any JSON value but a root `null`, which the schema refuses, so omit it for `{}`. Nested nulls are kept. When the fence, registry generation and context all equal those of a queued, running or succeeded job, the request joins that job before the hook runs.

**What the caller sees.** The response to a commit, undo or redo carries `scheduled`: `{job_id, binding}` or `{error}`, or nothing when the hook returned `None`. A hook refusal leaves the commit intact. `job.start` answers `{job_id, binding}`, `{scheduled: false}`, or that refusal. Receipt event details also carry `scheduled`, so a handler whose answer is a scalar still reports it.

**Jobs in a handler.** A graph handler's `GraphView` carries `jobs`:

| Call | Effect |
|---|---|
| `jobs.result(job_id, allow_stale)` | A shared `Arc<Value>`, through the same authority as the wire. |
| `jobs.status(job_id)` | The metadata, without serializing the result. |
| `jobs.invalidate(reason, which)` | Asks for invalidation in this operation's change set. `which` is `Which::Job(id)`, `Which::Graph(name)` or `Which::All`. |
| `jobs.keep_for_inspection(reason, which)` | Marks a succeeded job obsolete but keeps its result. Calling it again changes nothing. |

**Jobs on the wire.** `job.status {job_id}` reports the stored state, diagnostics, invalidation, late facts, finished status and retained payload bytes. `job.result {job_id, allow_stale: true}` still fetches a result kept for inspection, until its binding moves, a newer job succeeds for the same binding, or it is invalidated again. `job.cancel {job_id}` signals cancellation and prevents a pending publication. `resync` includes `jobs` rows with one state field and no `current` flag.

**Invalidation.** Ordinary invalidation releases the result. A result that arrives late keeps its facts, never its bytes. Byte counts are measured once on the executor, cached when recorded and zeroed on release. Commit, undo, redo, opening or closing a graph, a registry reload and replacing a graph all invalidate in the change set that caused them. A module's hot reload is one `registry.reload` (reason `registry_changed`), and it opens or closes its graphs through `graph.open` and `graph.close` (reasons `graph_opened`, `graph_closed`), so it needs nothing extra. Replacing a graph's contents in place reports `GraphReplaced`.

**Threads.** The worker wakes the owner on start and completion. Only the owner records events and results, and it does so without a commit or an undo step.

**Maintained resources.** `derived_with(domain, plan)` adds `Derivation<R, D>: Send + Sync`:

- `policy` chooses `Skip` or `Evaluate` for `Automatic` and `Explicit` starts.
- `prepare` freezes a `Prepared { input, resources }`, or returns `None` to schedule nothing.
- `observe` checks that resource witness with a bounded `ProviderReads`. Each observation has 100 ms, including the wait for a process slot and the transport. A job whose resources can't be verified becomes obsolete. A job with null resources isn't observed.
- `Jobs::current(&graph.fence(), context.registry().generation())` captures the newest eligible result and its full binding together, across questions. With `derived_with`, `current`, `result` and `status` need the active owner frame. A capture you stored doesn't.

**Several owners.** `start_owner` takes its `Openings` by value, so build fresh ones for each owner. Declare the matching shared providers on the `App` first. An owner with derived work also needs `cardo_app::derived::declarations()` declared there, or it refuses `invalid_input`. `OwnerInstance::client(role)` addresses that owner, and `shutdown` joins it once. `Call.registry` is the shared snapshot, even with no owner. `Call.client` is optional, and is the selected or default owner's. Shared activation is lattice §9.2.2, and the order of observation and replay is lattice §9.5.1.

### 3.11 Dropping down: the parts

`App::run` owns the process. If your kernel is a side surface on a daemon that must keep running without it, compose the pieces `run` is made of (`cardo_app::parts`). They are the same code. They install no signal handlers, return their failures, never exit the process on a normal path, and start and stop more than once in one process. Some panics aren't isolated and still exit the process: on the owner thread outside a handler (§3.1), in a Rust worker or feed, and in an ingest run.

```rust
use cardo_app::parts::*;
use serde_json::json;

fn side_kernel(args: &Args, operation: Unfenced) -> Result<(), Box<dyn std::error::Error>> {
    let paths = Paths::new("side", args);
    // LockError::Held: another instance runs.
    let lock = Lock::acquire(&paths.socket).map_err(|error| error.to_string())?;
    let start = Start {
        by: StartedBy::Foreground,
        argv: std::env::args().collect(),
        cwd: std::env::current_dir()?,
    };
    let record = Record::new("side", None, paths.socket.clone(), vec![], vec![], start);
    record.write(&paths.record)?;

    let mut openings = Openings::new(); // the same openings as App
    openings.handler(operation.into());
    let setup = Setup {
        mount: "side".into(),
        owner: "side".into(),
        graphs: paths.graphs.clone(),
        socket: Some(paths.socket.clone()),
    };
    let kernel = Kernel::start(openings, setup, Health::default())?;
    let wire = kernel.bind(&paths.socket)?;
    let incarnation = kernel.client().expect("one owner").host_incarnation();
    let record = record.serving(incarnation);
    record.write(&paths.record)?;
    kernel.set_status(json!({"record": record.to_json()})); // kernel.status carries it

    kernel.stop_requests().recv()?; // one per kernel.stop; you decide what it does

    wire.stop();
    wire.join()?;
    kernel.shutdown()?;
    std::fs::remove_file(&paths.record)?;
    drop(lock);
    Ok(())
}
```

`Wire::stop` and `Wire::join` work from any thread. A tokio embedder calls `wire.join()` and `kernel.shutdown()` from `spawn_blocking`.

**Prove what you don't inherit.** An `App` inherits its policies. An embedder proves them: the record and its states, the reload contract, `kernel.status` and `kernel.health`, the surface rules of lattice §8 and the log line shape. Import `Profile, grade` from `conformance/embed_suite.py` to grade the classes `record`, `standard_ops`, `surface`, `log` and `reload`.

- Your profile supplies exact start and stop hooks, the registry root, mount, socket, log destination, a module to load (`directory`), whether you can stop the wire, the `cardo` CLI to use, and optionally a failed-start hook.
- With no module (`directory=None`), reload reports `n/a`. With no failed-start hook, that part is reported as untested.
- Run the wire suite separately.
- **Use the suites at your pin**, from Cargo's own checkout: `~/.cargo/git/checkouts/cardo-*/<short rev>/`, which a build of your product creates. Match its HEAD to the commit in `Cargo.lock`. Never move a shared cardo checkout to the pin.
- **Grade with the installed `cardo` CLI** (`shutil.which('cardo')`), not one built at the pin. A CLI and a kernel with the same major version work together. Record `cardo --version` in the result, so a difference shows.
- A product that does build cardo's CLI itself builds it in a target directory of its own per pinned cardo revision. A target directory shared across a pin move keeps stale artifacts, and the build fails on symbols the new revision added.

### 3.12 Calling the owner in process

A service, an unfenced handler or an embedder talks to the owner through its `KernelClient` (`crates/cardo-runtime/src/service/client.rs`). It uses the runtime's internal names, such as `document.open` and `document_id` for a graph.

**`parts::send(client, operation, arguments)`** sends one unguarded command and returns `Result<Value, Failed>`. Prefer it: it builds the `KernelCommand` for you, and that struct's fields can change between pins. `Failed::into_failure(context, fix)` turns the outcome into a `Failure` with its code and message, and your fix.

`send` answers every name that `KernelClient::inspect_discovery` lists, so a tool host can build its tools from that list. That includes the built-ins a connection answers itself (`document.inspect`, `document.query`, `resync`, `perf.snapshot`), through the same code as the socket, unless your own provider declares `document.inspect`. A read answers its value as a write does. A connection request (`events.subscribe`, `query.subscribe`, `session.shutdown`) refuses, with `KernelClient::subscribe` as the fix. `KernelClient::request` reaches the owner alone and refuses those built-ins with `unknown_declaration`.

**Commands.** A `KernelCommand` (`service/request.rs`) carries the `operation`, `arguments`, `persistence`, `cause` and the caller's context. `persistence` is ignored, so pass `None`. `cause` is the caller's context of `docs/cardo-wire-v3.md` §18.

**Reads.** `KernelClient::snapshot()` answers every graph's readback (session, revision, authored nodes) from one owner message. An open graph's readback carries `history: Option<HistoryReadback>`, with `undo_depth` and `redo_depth` at that session and revision (protocol 3.7, wire v3 §6.1). `None` means unavailable, never zero. A depth reserves nothing: undo and redo still need a current whole-graph fence, or in process the target `"current"`.

**Targets.** A guarded `CommandRequest` uses a `TargetFence`:

- A whole-graph fence has `graph_id`, `session_token`, `expected_revision` and `host_incarnation`. The first three come from a read's `CommandOutcome::Read { fence }`, and the last from `KernelClient::host_incarnation()`.
- A node-scoped fence carries `reads` and no `expected_revision`. Both together refuse `invalid_target`.
- An unguarded request can pass `{"document_id": "...", "target": "current", ...operation fields}` in its arguments.
- For an operation that declares an input named `target` (lattice §5.8), send the guarded request. `args.target` is then that input. In a `document.batch`, such a call's `args.target` is always its input, and the batch's fence is the only one.
- A guarded read refuses `stale_revision` once the graph moves, so read again and resend.
- Other refusals include `document_id_required`, `session_required`, `revision_required`, `target_required`, `cross_document_batch`, `host_incarnation_conflict`, `stale_session` and `document_unknown`.

Import `Request`, `CommandRequest`, `KernelCommand`, `TargetFence`, `RequestOutcome` and `CommandOutcome` from `cardo_app::parts`.

**Receipts.** A committed command's receipt is in `CorrelatedReply.receipt`. The owner captures it before it publishes the reply, so it doesn't depend on a live subscription, which can drop events (§6).

**Cancel.** `KernelClient::cancel` interrupts an active program call by killing the child. The batch is discarded without a receipt. A Rust `Long` is signalled, not killed. Only the client that sent the command, or an owner-role client, may cancel it.

**Subscribe before serving**, from a service's `start`, if a thread of yours follows the kernel's changes. Then no commit is missed at startup (§6).

**Every operation, as a wire client sees it.** `KernelClient` reaches the owner, not the host. Kernel operations (`kernel.*`, `call.*`), your `App::handlers` unfenced operations and their schema checks answer only on the wire. A service that needs them all, with the wire's schemas, refusals and receipts, opens a connection to its own socket: `cardo_client::cli::Conn::open(&ctx.paths().socket)`, then `call` or `call_target`, and `cardo_client::cli::split` for the reply. `registry.discover` lists every operation with its input schema.

- The socket binds after every service's `start` returns, so connect lazily or retry.
- Call from a worker thread (`Context::spawn`), never from the main-thread service or the owner thread. A caller that waits on its own executor deadlocks.
- A `Conn` carries one request at a time, so give each concurrent caller its own.

## 4. The product's SQLite beside the kernel

Your database belongs to your product. cardo never opens it for writing, migrates it or takes a lock on it. The managed store (`docs/cardo-store-v1.md`) is a separate file, `state/<kernel>/<instance>.db`. It exists when you ask for it, declare idempotency or load a module with a ledger. The kernel's graphs sit beside both.

- **You own the connection, the schema and the pragmas** of your own database. The `cardo-store` primitives (§2) are helpers over your connection.
- **Decide which is the record.** When the store is, the graph is a projection: open it with no durability and rebuild it by ingest on every start (§10). Facts that must survive a restart then live in SQLite.
- **No transaction spans the store and a graph.** A handler that writes the store commits its own transaction. The graph commit, if there is one, is separate. A graph handler that only writes the store returns `OperationResult::read`. In a projection opened `ingest_only`, only ingest writes the graph (`docs/cardo-projections-v1.md` §5).
- **Idempotency lives in the store's transaction.** Record the caller's key and the result in the same transaction as the write, and answer a repeat from the stored result. `cardo_store::idempotency` does this (`docs/cardo-subscriptions-v1.md` §4).
- **Sharing.** Graph handlers run on the owner thread, unfenced handlers on connection threads, and services on their own. All of them can share one `Arc<Mutex<Store>>`. A handler that panics while it holds the lock poisons it (§5.1), so recover a poisoned lock, or keep the lock out of code that can panic. The managed `Store` recovers its own, and a panic in its callback rolls back the current transaction. A managed-store write that had already committed stays committed. The refusal then carries `effect: unknown`, and the key stays uncertain.
- **A graph handler blocks its owner.** Every command on that owner's graphs waits behind it. Keep store transactions short there. A store write with no graph edit belongs in an unfenced handler (§5.2).
- **Readers in other processes** open the store with `cardo_store::foreign::open_readonly`, or follow its rules (§9.8, `docs/cardo-projections-v1.md` §6–§7).

## 5. Rust handlers

Every refusal has a code, a message and a fix, and may carry evidence in `details`, beside the generated `violations`:

| Where | How |
|---|---|
| Unfenced and long handlers | `Failure::new(code, message, fix).with_details(json!({...}))` |
| Graph handlers | `Refusal::invalid_fix(code, path, message, fix).with_details(json!({...}))` (§5.1) |
| Python handlers | `Refusal(code, message, fix, path="", details=None)` |

**Never answer "no" as an ordinary result.** A caller, its script and its exit code take a result for success. When the refusal must also show a receipt or a list, put the whole reply in the evidence, for example `.with_details(json!({"result": reply}))`: the CLI then prints it under `details.result` and exits 1, and Python raises `Refused` with it. A question that was answered, or a read of a stored refusal, is an ordinary result.

Details must be an object without the reserved `violations` key. Anything else is a programming error and fails when it is built.

### 5.1 Graph handlers

A `GraphHandler<R>` (`crates/cardo-runtime/src/operation.rs`, re-exported by `cardo-app`) answers one operation on a graph. It returns edits, and the runtime commits them:

```rust
GraphHandler::new("notes.rename", "notes", |view, _context, args| {
    let id = args["id"].as_str().unwrap_or_default();
    if view.graph().graph_data().get(id).is_none() {
        return Err(Refusal::invalid_fix("note_missing", "id", format!("no note {id}"), "send the id of a note in this graph"));
    }
    let edit = CoreEdit::SetField {
        id: id.into(),
        layer: NodeLayer::Payload,
        field: "title".into(),
        value: args["title"].clone(),
    };
    Ok(OperationResult::write(json!({"renamed": true}), vec![edit]))
})
```

To commit base edits, this handler with `CoreRules` and `decode_core_edits` is enough. In-process code calls the operation through its client, and the handler doesn't send `document.batch` itself.

- **The handler sees a `GraphView`.** `view.graph()` reads the committed graph, or in a batch the candidate as earlier calls left it. `view.provision(count, prefix)` takes new ids. The view can't commit: the returned edits are the only way to change the graph. They are staged on a candidate and committed as one receipt. `OperationResult::read(value)` commits nothing.
- **A read can return `view.fence_value()`**: `{kind: "whole_graph", graph, session, revision}`, ready to send back as `target.fence`. `view.graph().fence()` keeps its core serialization.
- **Declare every operation you handle**, under the handler's provider. A mismatch refuses the call with `provider_mismatch`. A declared operation with no Rust handler goes to that provider's worker (`.compose`, §3.2).
- **Arguments** arrive checked against the input schema, without the routing fields. The graph's name is `view.graph().graph_id()`. The returned value is checked against the declared output.
- **Fences.** A write needs a fence from a read, unless the kernel maps the operation to commit at current (`.current`, §3.2). Without one it refuses `target_required`. A read that names its graph needs none.
- **An input named `target`.** From protocol 3.2, an operation of any provider but `cardo` may declare one. `args.target` is then operation input, and the request's top-level `target` carries the fence. For other operations the fence may be in either place. In both it refuses `invalid_argument`.
- **Refuse with `Refusal::invalid(code, message)`**, or `Refusal::invalid_fix` to give the fix sentence. The code can be built at run time (`impl Into<String>`). A handler that refuses before it returns edits commits nothing.
- **Evidence travels beside the fix, never inside it.** `.with_details(object)` adds your facts, and the fix stays one sentence:

  ```rust
  return Err(Refusal::invalid_fix("raster_too_large", "size", "the raster exceeds the axis limit",
      "send a size of at most 32768 pixels on each axis")
      .with_details(json!({"reason": "axis_limit", "limits": {"max_axis_pixels": 32768},
          "requested": [40000, 512]})));
  ```

  It works on the refusals that `invalid`, `invalid_fix`, `invalid_at` and `invalid_candidate` build. On any other variant it panics, so a guard, schema or persistence refusal can't turn into one. The root must be a JSON object, checked when built and immutable after (`RefusalDetails`). Its top-level `violations`, `effect` and `__cardo_output_violations` are reserved, and using one panics. Nested values arrive intact, whatever their names. The wire also owns `graph`, `document_id` and `fence` at the top of a refusal, so nest a field that collides.
- **A panic does not end the process.** A panic in a handler, or in `impl Rules` while it applies or validates the candidate, is caught (`crates/cardo-runtime/src/guard.rs`). That includes the re-run when a node-scoped stage is rebased onto a graph that moved.
  - The call refuses `handler_panicked` with `details: {panic: {payload, location}, effect}`. No candidate is committed. The panic is logged as `handler.panicked`, and `kernel.health` counts it.
  - A handler's panic or output-schema failure in a declared write reports `effect: "unknown"` and keeps its idempotency key uncertain, even when nothing was written. The same key can't run again. A panic in the rules reports `effect: "none"` and releases the key, unless the call tried to write the managed store. So does an ordinary refusal.
  - An id taken through `provision` before the panic is a gap, and is never issued again. In a batch dry run nothing is reserved, so the id can be issued again.
  - Undo and redo restore history and run no rules, so they can't reach a panic in one.
  - Not caught: a panic in commit code after the rules passed, and a rules panic while an ingest run commits. Both end the process (§3.1).
- **A graph handler runs on the owner thread.** Every command on that owner's graphs waits behind it. Keep it short. Never call its own owner from it: a `KernelClient` request from inside one waits on itself.

The CLI and `cardo.mount` place the fence for you, from the protocol version in the kernel's record: top-level for 3.2 or later, `args.target` for older kernels. Against an older kernel they refuse an operation that declares a `target` input, with one line about the version. Built-ins still work. Use `cardo <mount> op NAME '{"target":"VALUE"}' --fence TOKEN`, or in Python `client.call(NAME, {"target": "VALUE", "fence": read.fence})`. Batches keep the two apart as well: each call carries only its own inputs.

### 5.2 Unfenced handlers

Most product operations don't edit a graph. They read a projection, write the product's store, or do something outside. Declare such an operation **unfenced**. It is addressed to the mount, not to a graph:

```rust
Unfenced::new(declaration, |call: &cardo_app::Call| {
    let thing = call.args["thing"].as_str().unwrap_or_default();
    Ok(json!({"seen": thing}))
})
```

- **The declaration** is an `OperationDeclaration` named `<provider>.<operation>`. Its fences are forced to `none`, and discovery lists it under that provider. Declare it on the handler only. If a provider passed to `.provider` lists it too, the start refuses `worker_configuration_missing: <provider>`, or the wire refuses `duplicate_operation`. A provider whose operations are all unfenced needs only its name and version there.
- **It runs on the calling connection's thread, never on the owner.** It may block. Each connection runs its calls one at a time, and connections run side by side, so the owner keeps committing while handlers wait.
- **`call.client`** is the in-process client of the owner the request names, or the default one. Use it to read (`KernelClient::snapshot`) or write.
- **It can't be cancelled** and isn't told when the client disconnects. A handler that must stop, or release something it holds, when its caller goes away is a `Long` (§11.3).
- **Arguments** are checked before the handler runs. A mismatch refuses `invalid_input`, with one violation and fix per field.
- **Refuse with `Err(Failure::new(code, message, fix))`.**
- **An idempotency key** (`idempotency: {field, horizon_s}` in the declaration) is claimed before the handler runs.
  - A key that is done answers its stored result without running the handler, until `horizon_s` after it settled.
  - A call still in flight refuses `idempotency_in_flight`.
  - A refusal releases the key, unless its details carry `effect: "unknown"`. cardo sets that after a write to the managed store. If your handler acted outside before it refused, set it yourself with `.with_details`.
  - A panic refuses `handler_panicked` with `effect: "unknown"` and keeps the key uncertain. A repeat then answers `idempotency_uncertain` and runs nothing. Read back before you decide to call again with a new key.

## 6. Subscriptions: the live class

`KernelClient::subscribe` (`crates/cardo-runtime/src/service/client.rs`) can lose events. Use it for steers and panes, where a skip is acceptable. This is the `live` class (`docs/cardo-subscriptions-v1.md` §7). Anything that must see every event uses a cursored subscription over a durable ledger (§9).

- **Falling behind.** A subscriber that falls behind gets its queued changes, then exactly one `Observation::Lagged`, and then the subscription ends. Recover by calling `subscribe` again, which returns a snapshot and a cursor from one owner message. `Subscription::resync` is a plain snapshot and doesn't restart a lagged subscription.
- **Two bounds per queue.** `Limits::subscription_capacity` bounds each subscriber's queue in events, and `Limits::subscription_bytes` in serialized payload bytes (32 MiB by default). They are fields of `RuntimeConfig` if you start the owner yourself. A change that doesn't fit, even a single oversized one, lags the subscriber.
- **What is charged.** Event and native queues charge the complete event line, serialized once per change. Query queues also charge the full size of the old nodes attached to the change, though subscribers share them. Receiving or dropping an entry releases its bytes. One taken through `Subscription::receiver()` keeps them until `complete_recv()` or until you drop it. The bound doesn't count allocator overhead, snapshots, socket buffers or values you keep after receiving them.
- **One shared payload.** `Observation::Change` carries an `Arc<ServiceChange>`, graph readback included. Receiving or cloning an observation copies nothing.

## 7. Async products: `cardo-runtime-tokio`

The core is synchronous. `KernelClient::request` returns a receipt whose `reply` is a blocking channel, `WireServer::run` blocks its thread, and a subscription's receive blocks. Never call these from an async task: they would park a tokio worker. `cardo-runtime-tokio` wraps them (`crates/cardo-runtime-tokio/src/lib.rs`), and the core gains no dependency. Add it at the same revision as the other cardo crates (§1). It needs `tokio` with `rt` and `sync`, and `futures-core`. Call it from inside a tokio runtime.

**`AsyncKernelClient`** wraps a `KernelClient` (`new`) and is `Clone`.

- `request(Request)` resolves on admission or refusal. It returns a `Receipt` with the `command_id`, for a cancel, and a `Reply` future.
- `call(Request)` awaits both, and fails with `CallFailure::Refused` or `ReplyLost`.
- `cancel`, `snapshot`, `subscribe` and `resume` run on tokio's blocking pool.
- A `Reply` starts waiting at its first poll, so dropping one that was never polled holds no thread.
- `blocking()` returns the synchronous client, for code that is already off the executor.
- A panic in the core reaches the awaiting caller as the same panic. An owner panic outside a handler has already ended the process (§3.1).

**`SubscriptionStream`** is a live subscription (§6) as a `Stream<Item = Observation>`.

- It yields changes in seq order. On overflow it yields one `Lagged` and ends. When the owner shuts down it yields `Closed` and ends, but a stream whose queue is full then just ends. Recover from a lag by subscribing again: `resync()` is a plain snapshot.
- `initial()` is the starting snapshot. `cursor()` is the seq of the last change yielded, or the starting one. `resync()` moves it to the new snapshot's.
- The buffer between the pump and the stream holds one item. The runtime's own queue still decides when a slow consumer lags (§6).
- Dropping the stream unsubscribes and stops its pump thread.

**`ResumeStream`** is what `resume(after, graphs)` returns as `Resumed::Replay`. `graphs` limits which ring lanes are replayed, besides the kernel's own (`docs/cardo-wire-v3.md` §11). It yields every line those lanes kept after `after`, as `Resumption::Retained`, then live observations as `Resumption::Live`. The live half comes from a subscription taken atomically with the ring read, so no line is missed or repeated. The live half isn't filtered: it carries every graph's changes. `Resumed::Lagged` means the ring no longer holds every line after `after`, or never had `after`, and nothing was subscribed. `into_live()` drops the retained half.

**`spawn_wire(server)`** runs a `WireServer` on its own thread and returns a **`WireTask`**.

- `WireTask::stop().await` asks the server to stop, which closes every connection and joins its thread, then waits for `run` to return.
- `stop_handle()` is a `WireStop`. Its `stop` can block briefly, so prefer `WireTask::stop` in async code.
- Awaiting the task waits for `run` to return on its own, with `Err` if the server thread panicked.
- `wire3::bind` is synchronous. Call it during startup or inside `spawn_blocking`, then hand the server to `spawn_wire`, as `crates/cardo-runtime-tokio/tests/e2e.rs` does. With the parts (§3.11), `Kernel::bind`'s `Wire` is the synchronous equivalent.

**`AsyncCursoredHandle`** wraps a cursored subscription's `CursoredHandle` (§9.9). The subscription already runs on its own thread. The wrapper makes `status()` and `stop()` awaitable, and `blocking()` returns the synchronous handle.

**`join(owner)`** awaits `RuntimeOwner::join` without parking a worker.

**What it costs:**

- **One OS thread per stream.** Each `SubscriptionStream`, and the live half of each `ResumeStream`, owns a pump thread with a 256 KiB stack (`PUMP_STACK`) for as long as it lives. There is no shared pump.
- **One blocking-pool thread per awaited reply.** tokio's default bound is 512. Past it, waits queue behind each other, and nothing is refused.

## 8. One SQLite build

cardo links one SQLite: the copy that `rusqlite` builds from source with the `bundled` feature. Your kernel must link that same copy.

### What the workspace pins

- `rusqlite = { version = "0.41", features = ["bundled"] }` in the workspace `Cargo.toml`. It resolves to `libsqlite3-sys` 0.39, which compiles **SQLite 3.54.1**.
- The bundled build always has **FTS5**, **JSON1**, FTS3, R*Tree, STAT4 and the dbstat vtab, with no extra feature or `cfg`.
- `crates/cardo-agent/tests/sqlite_features.rs` uses FTS5 (`MATCH`, `bm25`, `snippet`) and JSON1 (`json_extract`, `->>`, `json_each`, `json_valid`). A bump that loses either fails `just verify`.

### The rule for a kernel

1. **Declare `rusqlite` at cardo's version with `features = ["bundled"]`**, where cardo's version is the one at your pin. Link no other SQLite: no `sqlite3-sys`, no system library, no `libsqlite3-sys` at another version, no `sqlcipher` or `bundled-sqlcipher`. Don't set `LIBSQLITE3_SYS_USE_PKG_CONFIG`, which links a system library despite `bundled`.
2. **Change SQLite's compile-time options only in cardo.** Cargo unifies features, so turning on a `libsqlite3-sys` feature that changes the C build (`session`, `preupdate_hook`, `unlock_notify`) changes the SQLite cardo runs on. Propose the feature in cardo's workspace, and add it to the test above. `rusqlite` features that only add Rust API (`functions`, `vtab`, `serde_json`) are yours to add.
3. **Bump in one window.** A `rusqlite` bump lands in cardo first. Then move your cardo pin and your `rusqlite` line in the same change. `libsqlite3-sys` declares `links = "sqlite3"`, so two incompatible versions fail to resolve at build time.
4. **Your other readers need the same features.** Other processes that open your file (`cardo-projections-v1.md` §7) bring their own SQLite. Before a store uses FTS5 tables, JSON1 in views, indexes or `CHECK` constraints, or a newer file-format feature, check that every reader supports it. JSON1 is built in by default only from SQLite 3.38.

### Checking a product

`cargo tree -i libsqlite3-sys` in your product shows one `libsqlite3-sys v0.39.x`, reached through both your `rusqlite` and cardo's crates.

## 9. Implementing `LedgerSource` over a product table (S1, S2)

A cursored subscription reads a durable ledger through `cardo_store::ledger::LedgerSource`. You implement the trait over your own event table, and cardo never owns that table.

`docs/cardo-subscriptions-v1.md` §2, §3 and §6 specify the trait, its nine invariants, `Wake`, the conformance kit and the retention fence. It calls the trait S1 and cardo's reference ledger S2. This section is how to meet them. Copy S2: the `LedgerSource` implementation for `LedgerReader` in `crates/cardo-store/src/ledger/reference.rs`. Paths in this section are relative to `crates/cardo-store/src/`.

### 9.1 The trait

`LedgerSource`, `ReadBatch`, `LedgerRow` and `SourceError` are in `ledger/mod.rs`. The invariants are listed on the trait and in subscriptions §2.1.

- `source()` is the stable name that consumer cursors key on. Never rename it.
- Map each error to what it means. `SourceError::Unavailable` is a store that can't answer right now. `Filter` is a filter the source doesn't define. `Store` is a `cardo_store::Error` such as `schema_behind`. `From` converts `rusqlite::Error` and `cardo_store::Error` to `Store`. The subscription retries all three with backoff, and reports the code.

### 9.2 The table, and one snapshot per call

Your table needs the facts of S2's schema (subscriptions §2.4), not its names: a seq, a kind, an identity and a payload, and per ledger an incarnation and a floor. Use `AUTOINCREMENT` for the seq. A plain rowid can reuse the seq of a deleted newest row, which breaks invariants 1 and 5.

Make every call in one deferred read transaction, on the source's own read connection. That gives invariant 2: `incarnation`, `floor`, `head`, `rows` and `scanned_through` all describe one snapshot. S2 does this in `LedgerReader::read`. After a SQLite error it drops the connection and reconnects on the next call.

### 9.3 `head` from `sqlite_sequence`

`head` is the table's `sqlite_sequence` value, not `max(seq)`. `max(seq)` drops when the newest rows are deleted, which invariant 5 forbids. `sqlite_sequence` keeps the highest seq ever allocated. A table that never had a row has no `sqlite_sequence` row, and its head is 0.

### 9.4 `scanned_through`: the coverage the cursor may move to

`scanned_through` lets a sparse filter move past holes and filtered-out rows without reading them again (invariant 3). S2's `read_after` asks for `limit + 1` rows:

- If the batch is truncated, `scanned_through` is the last returned row's seq.
- If not, it is the snapshot's `head`.

A source that can't promise that no row appears later at or below `head` sets `scanned_through` to the last returned row's seq. The conformance kit (§9.9) fails such a source on a filter that matches nothing, because its cursor can't move.

The kit's red modes show the two classic wrong answers:

- `dense_scan`: `after + rows.len()`, which assumes seqs have no holes.
- `overscan`: `head` on a truncated batch, which skips the rows the limit cut off.

### 9.5 An exclusive floor, moved in the deleting transaction

The rule is subscriptions §3 and §6: read the fence, and move the floor, inside the transaction that deletes.

- **The fence.** `retention::fenced_bound(tx, source, incarnation, wanted)` returns `min(wanted, fence)`. The fence is the lowest must-see consumer cursor (`cursors::min_consumer_cursor`). Call it in the deleting transaction. A bound computed in one transaction and used in another is a fence violation.
- **Pruning.** `retention::delete_chunked` runs your closure in successive `BEGIN IMMEDIATE` transactions. In each chunk, S2's `Ledger::prune_through` reads the incarnation and `fenced_bound`, deletes at most `chunk` rows at or below the bound, and sets `floor = MAX(floor, highest deleted)`.
- **An interior delete**, above the floor, checks the fence in its own transaction too. Above the fence it refuses `fenced` (`Error::Fenced`, `Ledger::delete`).
- **A payload compaction** changes `payload` only (`Ledger::compact`).
- **A replace** mints a new incarnation, deletes every row and resets the floor to 0 (`Ledger::replace`). It is the only way the floor goes down.

### 9.6 `fence_database`, and `None` for read-only readers

- **A source that can delete returns its own file**, as S2 returns its connection's path. (S2 returns `None` for a database in memory.) That file must hold cardo-store's tables. Run `cardo_store::schema()` with your own migrations in that file, as `open` in `crates/cardo-store/tests/ledger.rs` does. A must-see consumer's cursor row lives there, so the delete transaction can read it.
- **`None` means the source has no delete authority that honours a fence.** A read-only reader of another process's store returns `None` (§9.8). It admits no must-see consumers (`must_see_cross_database`, subscriptions §3). Its consumers are cursored, and they accept a `below_floor` reset when the owner prunes past them.

### 9.7 `Wake`, and hooking it to a post-commit hub

`Wake` (`ledger/mod.rs`) is a hint, and several can merge into one. A missed wake costs latency and never an event (subscriptions §2.2).

- **A source with no push returns `Wake::never()`.** The subscription's poll interval carries it.
- **A source with push** creates a `Wake::pair()` for each `wake()` call. It keeps the `Waker` and calls `Waker::notify(seq)` after each commit. `notify` returns `false` once the `Wake` is dropped, so remove those wakers.
- **Announce only after `COMMIT` returns, and never a decreasing seq.** S2's `LedgerHub` (`ledger/reference.rs`) is the pattern. `LedgerHub::transact` runs a `BEGIN IMMEDIATE` transaction, and each `Ledger::append` inside it records its seq. After the commit the hub confirms which seqs exist and notifies each ledger's highest, never one at or below a seq it already announced. `LedgerReader::announced_by(&hub)` connects a reader's wakes to the hub. An append outside `transact` is never announced, and the poll covers it.
- **If you have your own post-commit hub**, keep the wakers in your source and call `notify` from the hub's callback. You don't need `LedgerHub`.

### 9.8 A read-only source over another process's store (B7)

`docs/cardo-projections-v1.md` §6–§7 has the rules for opening a store your process doesn't own, and calls that open B7. In short: name the file under the declared state root and never search for it, never create it, never take a write lock, and keep reads short. In code:

- **Open with `cardo_store::foreign::open_readonly(state_root, relative, opts)`** (`foreign.rs`). Before the open it refuses an absolute or `..` path (`foreign_path_invalid`), a missing file (`store_missing`) and an empty one (`store_empty`).
- **Answer every trait call inside one `ReadOnlyStore::read(|tx| ...)`.** It is one deferred read transaction, which gives invariant 2. It takes `&mut self`, so hold the store in a `Mutex`.
- **Copy rows out inside the closure**, and decode JSON after it returns. `opts.max_read` (250 ms by default) bounds the SQLite work: a statement past the deadline is interrupted, and a read that returns past it answers `read_overrun`. Rust code between statements can't be interrupted, so set `limit` to fit the bound.
- **Map errors yourself.** `read_overrun` and SQLite busy errors are transient, so return `SourceError::Unavailable` for them. Convert any other `ForeignError` with `.map_err(cardo_store::Error::from)?`, which gives `SourceError::Store` and keeps its code.
- **`head`** comes from `sqlite_sequence` (§9.3), which a read-only connection can read. **`floor`** is the owner's own floor.
- **`fence_database()` returns `None`** (§9.6).
- **`wake()`** is `Wake::never()`, or a `Wake::pair()` that you feed from the owner's change feed. A feed line is only a hint, so a dropped connection costs latency and never an event.
- **Tests use `OpenOptions::test()`** (`Isolation::Test`). It refuses, with `live_root_refused`, a state root outside the temp directory and `opts.fixture_dirs`.

### 9.9 Prove it with the conformance kit

Run `cardo_store::ledger::conformance::run(make)` (`ledger/conformance.rs`) against your source, in your own tests. `make` returns a fresh, empty source and a `Mutator` that writes to it. Each `Mutator` call commits before it returns:

- `append`, `delete`, `compact`, `prune_through` (which moves the floor) and `replace`.
- `hole()`: allocate at least one seq that never becomes a row of this source.
- `filter(kinds)`: build the source's filter for those kinds, or for every row.

S2's mutator and kit run are in `crates/cardo-store/tests/ledger.rs`. Its `hole()` appends to a sibling ledger that shares the sequence.

The kit asserts invariants 1–7, and that returned rows match the filter. It panics with `S1 invariant <n> (<name>)` on a violation. A failed mutation or read panics with `S1 kit setup`, which is never an invariant's verdict. Test the rest yourself:

- An unknown filter key answers `SourceError::Filter`, as S2's `kinds` filter does (invariant 8).
- `fence_database` is the file whose delete paths call `fenced_bound` (invariant 9).

For a read-only source (§9.8), the `Mutator` writes through its own writable connection to a fixture file under the temp directory. The source opens that file with `open_readonly` and `OpenOptions::test()`.

**Subscribing.** With a conforming source, start a cursored subscription with `cardo_store::subscribe::subscribe_db` or `subscribe_external` (`subscribe/mod.rs`). Each returns a `CursoredHandle`. The modes, batches and resets are subscriptions §5.

## 10. Projections: `ingest_only`, live sets, resync and `bootstrapping`

A projection of another store is a rebuildable graph that only ingest writes. The rules are `docs/cardo-projections-v1.md` §2.1, §4 and §5, and the wire contract is `docs/cardo-wire-v3.md` §19–§22. To make one:

- **Open the graph `rebuildable` and `ingest_only`**, with durability `none`: `GraphSpec::new(…).durability(Durability::None).rebuildable(true)`, or `"rebuildable": true, "ingest_only": true` and `"durability": {"mode": "none"}` on the open. A client's or handler's write is then refused `projection_read_only`. A mirrored fact changes through its owner's own API, and comes back through ingest.
- **Declare `reports_catch_up: true` on every ingest operation that feeds it.** The graph then carries `bootstrapping`, true until every feed has caught up, and true again after a new attach or a reset. `LedgerIngest` answers `caught_up` for you.
- **Declare `live_until` on observation types whose membership ends with time.** It names a nullable string domain attribute. Set it on every upsert to an RFC 3339 time, or `null` while live. An absent value also means live. Any other value refuses the batch with `ingest_edit_refused`. Bootstrap only the live set. To test it, inject a fixed clock with `App::clock` or `CoreAdapter::with_clock`.
- **Set `resync_every_ms` on `ingest.attach` when the source deletes above the floor.** Ten minutes (600 000) is a workable value. Every page of a resync pass must be a fresh read at call time. Never hold a snapshot across pages.
- **Print the ready line after the bind** (§3.1), not after the bootstrap. `App::run` does.

**Node ids are scoped to one host incarnation** (projections §5). A consumer that keeps a reference across incarnations keys it on the type's declared `natural_key`, and resolves it again after an incarnation change.

### Structured log destinations

`App::run` routes the runtime's slow-run and wire-request JSON objects into the kernel log (§3.6). If you compose the parts, route them yourself:

- `cardo_runtime::perf::configure_slow_runs(wall, cpu, Some(sink))`, for the runtime. `Kernel::start` then sets `wall` and `cpu` from its `Limits`, and keeps your sink.
- `cardo_agent::configure_effect_log_sink(Some(sink))`, for cardo-agent's effect-wire request and stream lines. By default they go to stderr, and `None` restores that.

Both sinks are `Arc<dyn Fn(serde_json::Value) + Send + Sync>`. Configure them before serving. The callback runs outside the configuration lock.

## 11. Modules

A module is a directory of types, Python handlers and other files under one name. A kernel loads, reloads and unloads it while it runs. `cardo serve DIR` runs one as a kernel of its own, with no Rust (`App::new(name).module(DIR)`, `crates/cardo-cli/src/dirs.rs`).

### Start one

```sh
cardo new notes          # the directory must not exist
cardo check notes
cardo serve notes        # stays in the foreground
```

`cardo new DIR` writes `module.json`, `types/item.json`, `operations/items.py` and `guides/<name>-start.md`. The directory's last name becomes the module name and the first graph's name. A reserved or invalid name refuses. In another terminal, `cardo notes help notes-start` prints the guide. It walks through create, query, patch, undo and the example `finish` handler, and shows an optional `rules.py`. The guide's name includes the module's, so several new modules load side by side. `cardo new --help` and `cardo help modules` need no running kernel.

```
notes/
  module.json           {"name": "notes", "version": "0.1.0", "protocol": 3, "graphs": [{"graph": "notes"}]}
  types/note.json       a node type, or {node_types, node_families, hierarchies}
  operations/notes.py   handlers: from cardo import operation, Graph
  checks/note.py        optional value checks: from cardo import check, Violation
  rules.py              optional whole-graph rules
  migrations/*.py       optional payload migrations (§11.5)
  ledgers/*.json        optional ledgers (§11.4)
  interfaces/*.json     optional operations defined as data (lattice §3.5.1)
  programs/feed.py      optional long-running programs
  guides/start.md       optional prose, served through discovery
  data/                 optional files your handlers read
  requirements.txt      optional Python packages
```

### Portable and own modules

- **A portable module** uses only its own name. It runs unchanged alone or inside another kernel.
- **An own module** ships with one kernel, which lists it with `.own_module(path)` or watches its directory. Its provider is `<kernel>.<module>`, with `<kernel>` from `App::new`, whatever the mount or instance. It may declare names in any interface that isn't reserved, such as `<kernel>.<thing>`. Its module name stays one plain word for `load`, `unload` and `status`. Check it with `cardo check DIR --app NAME`.
- **`cardo serve DIR` treats DIR as portable.** Modules under its `--modules-dir` are own modules.
- **A kernel with a router** shares modules' declarations and processes, but refuses a module that declares graphs, programs or feeds. Serve such a module alone, or load it into a kernel with one owner. This is a known gap (lattice §13.1).

### Loading

`.module(path)` loads a module at startup. `kernel.load {path}`, or `cardo <mount> load DIR`, loads one at run time. The code is `crates/cardo-app/src/dir/`. What is checked, and the refusal codes, grouped by subject (not in the exact order):

1. **The manifest.** `module.json` is a closed object. `app.json`, its earlier name, is read when there is no `module.json`. Both together refuse `app_json_invalid`. Each problem is one violation `{path, rule, message, fix}`, and the load refuses with the first one's rule as its code.

   | Field | Meaning |
   |---|---|
   | `name`, `version` | The module's name and version. |
   | `protocol` | `3`. |
   | `graphs` | `[{graph, durability?, history?}]`. `durability` is `per_commit` (the default) or `explicit_save`. |
   | `feeds` | §15. |
   | `python` | `{minimum}`. |
   | `limits` | `{batch_seconds, long_calls}`. `batch_seconds` is a positive whole number. `cardo serve DIR` applies it to the kernel. In another kernel the host's own applies. `long_calls` (default 8) applies everywhere (§11.3). |
   | `implements` | Bindings from operations to commands or programs (lattice §3.5.1, §9.6). |
   | `entry` | A Python import path to run as a program (lattice §9.6). |
   | `metadata` | An opaque JSON object, for handlers. |

2. **The module's name.** `name_reserved` for one of `cardo_app::RESERVED_NAMES`. `name_invalid` unless it is lowercase letters, digits, `-` and `_`, starting with a letter. `directory_loaded` when it is already loaded.
3. **Declared names.** Every type, family, hierarchy, operation and check is named `<name>.<thing>`. Another prefix refuses `foreign_prefix`, except in an own module. A reserved interface refuses `name_reserved`. A type is `schema_version: 1` unless it says otherwise. It admits the generic `node.*` operations (`edits: generic`) unless it says `"edits": "handlers_only"`.
4. **Clashes.** A type, operation or graph the kernel already has refuses `duplicate_type`, `duplicate_operation` or `duplicate_graph`.
5. **Python.** With Python in `operations/`, `checks/`, `migrations/` or `rules.py`, one handler process starts (`python -m cardo.handlers`, programs v1 §4.5) and imports the files. A file in `operations/` that doesn't import is one `import_failed` violation at its line. The others refuse `check_invalid`, `rules_invalid` or `migration_declaration`. A handler with a wrong declaration is one violation per problem, such as `unannotated_parameter` or `undescribed_argument`.
6. **The provider** is enabled from the types, the declarations and the guides. A guide's name is its file stem. The handler process then serves the module's operations.
7. **The graphs** open from `state/<kernel>/<instance>/graphs/<graph>.doms.json`, restored when the file exists, in the kernel's saved-graph format. A kernel started with only modules saves in the format `cardo`. A kernel with no format refuses a module with graphs, `format_required`.
8. **The programs**, `programs/*.py`, start under the supervisor (programs v1 §2). Each gets one JSON configuration line with `socket`, `mount`, `dir`, `directory`, `program` and the rest of lattice §9.6's table.

A step that refuses undoes the ones before it: the graphs it opened close, the provider is disabled and the handler process stops. Three refusals come from outside the module: `directory_unreadable` when the path doesn't resolve, `enable_failed` when the kernel couldn't take the provider (the kernel log has the cause), and `ledger_unavailable` when the managed store can't serve the module's ledgers.

**Remembering.** A module loaded at run time is written to `state/<kernel>/<instance>/dirs.json` and loaded again at the next start. If it is refused then, the kernel serves without it, still remembers it, and reports it in `modules_failed`. A `.module()` module that is refused stops the start instead.

### Watched directories

`App::modules_dir(path)` or `cardo serve DIR --modules-dir PATH` watches one directory of own modules. `App::module_roots([shipped, editable])` watches several, from lowest to highest priority. `ModulesConfig` has the same builders. Each call to either replaces the earlier configuration.

- `shipped_only_modules(["authoring"])` finds those names only in the first root.
- Ordered roots can't supply a module that contributes graphs, ledgers, feeds or programs. Load those with `.module`. Use it too for a module that must be there when the kernel serves.
- Discovery and `kernel.reload` choose the same copy, and `kernel.status` reports its directory. Lattice [§9.6](cardo-lattice-v1.md#96-the-module-host) has the fallback and refusal rules.

### Handlers

A write handler gets a read-only snapshot of its graph and returns a proposal. A read handler and an unfenced handler return a value.

- **No lane is held.** A direct call holds no write lane while the handler runs. In a `graph.batch` the lane is held for the whole batch.
- **A caller's whole-graph fence holds until the commit.** Any other commit made while the handler ran refuses the call with `stale_revision`.
- **Otherwise, what the handler read is its fence.** That is for a caller with a node-scoped fence, and for your own code calling at current. cardo records the reads, and stages the proposal under them and the caller's own reads (`crates/cardo-runtime/src/core_adapter/sourced.rs`). The call refuses `stale_read` if any of this changed meanwhile:
  - a node the handler got by id, including one that wasn't there and now is;
  - any node of a type it queried, created, removed or changed, even one the filter left out. An untyped `graph.query()` or `graph.nodes` covers every type. The snapshot is compared with the graph at the commit, so a node created and removed in between doesn't count.

  Other nodes may change freely.
- **A handler that proposes nothing** answers its value, whatever happened to the graph meanwhile.
- **The proposal** holds core edits (`set`, `patch`, `link`, `unlink`, `remove`, `upsert`, `remove_by_key`), or the kernel's own edit kinds. The kernel's own go, as one ordered list, to the decoder given to `App::rules`. Any loaded module may propose them. A mix refuses `edit_rejected`, and a kernel without a decoder refuses kinds it doesn't know. Both paths run the rules and checks. A proposal of nothing commits nothing.
- **`graph.history`** is a read-only mapping `{"undo_depth", "redo_depth"}` for the snapshot's session and revision (protocol 3.7, wire v3 §6.1), so a handler can tell whether undo or redo is available. In a batch it describes the committed graph, not the calls before it. It is `None` with an older kernel and in `rules.py`. Reading it reserves nothing: an undo still needs a current fence.
- **One at a time.** Short calls to one module run one after another in its handler process. Calls to two modules run side by side.
- **Bounds.** Each short call has the worker-call bound (`Limits::worker_call`), or what is left of a batch's deadline if that is less. It includes waiting for the process. A call that runs past it answers `call_timeout` and its process is killed. The next call starts a fresh one. A call that times out while it still waits leaves the process alone.

### Graph rules

`rules.py` may define `validate(graph, changes)`, with `Graph`, `Changes` and `Violation` from `cardo`. `graph` is the whole read-only candidate. `changes.created`, `changes.changed` and `changes.deleted` are sets of node ids. Return `[]` to accept, or a list of `Violation(path, rule, message, fix)` or dictionaries with those four strings. Rule, message and fix must not be empty.

- Rules run on every load and stage of the module's own listed graphs, including a batch's final candidate, ingest and migrations. They don't check the host's graphs or another module's. Undo and redo restore snapshots without running them.
- On a graph that a module's `rules.py` governs, the kernel's Rust whole-graph rules don't run. `Rules::checks` still does.
- A violation refuses with its rule and fix. An exception refuses `rules_failed`, a malformed result `rules_contract`, and a deadline `rules_timeout`, each naming `rules.py` with a fix. The graph stays unchanged.
- The process keeps serving after an exception. A check that times out while it runs kills the process, and the next call starts it again. The bound includes waiting behind a handler.
- A hot reload replaces rules and handlers together, and only when the registry accepts the new generation.

### Value checks

A check judges one value. Put checks in `checks/*.py`. An `@check` in `operations/` refuses the load, with a fix pointing at `checks/`.

```python
from cardo import check, Violation

@check("notes.note")
def note(value, registry):
    # For a type check, value is the node, including payload.
    return [] if value["payload"]["title"].strip() else [
        Violation("payload.title", "title_required", "Title is blank", "Set a nonempty title.")]
```

- **`"validate": true` on a type** runs the check of the same name for every created or changed node of that type, in any graph, including one the kernel opens itself. The flag without the check refuses the load.
- Return `[]`, or a list of `Violation(path, rule, message, fix)` or equivalent dictionaries.
- **A check gets its value and the read-only registry snapshot**, and no graph or client. It may read its own module's files. It must not read other nodes, write or call the kernel.
- **When they run:** before the result of an ordinary commit or a batch, dry runs included, at the stage's generation and under `Limits::worker_call`. The call refuses `extension_validation_refused`, with every violation's own rule, message and fix, at a path that starts with the node's id. An exception or deadline also refuses without committing.
- **When they don't:** on opening a saved file, and for a migration's rewrite. Changing a check doesn't recheck saved nodes. Ingest refuses types with `validate: true`.
- **From Rust,** `Rules::checks(nodes, changes, context)` may return `Vec<PreparedCheck>`, each `{provider, check, value, path}`, for ordinary stages (not ingest or migration). Your rules choose the values, and violations are prefixed with your path. A missing provider or undeclared check refuses `check_missing`, naming both.

### Metadata and the registry

The manifest and each type may carry an opaque JSON object, `metadata`. cardo keeps it without interpreting it. It belongs to the same registry generation as the declarations: a load or hot reload publishes it with them, a refused change keeps the old one, and an unload removes it.

- **Rust** reads `context.registry().provider_metadata()` and each type's `declaration.metadata`.
- **Discovery** carries it: `cardo <mount> op registry.discover` for providers, `cardo <mount> describe <type>` for a type. The card doesn't show it.
- **Never make it the only home of a fact an operator needs.** Put those in descriptions, schemas, guides or operations.

A handler that takes `ctx` reads `ctx.registry`. A graph handler also reads `graph.registry`. Both are the same read-only snapshot, current at the call:

```python
# metadata is {} when there is none, on providers and on types.
# types holds each provider's currently declared versions.
other = graph.registry["providers"]["notes"]
role = other["types"]["notes.note"]["metadata"]
```

The shape is `{generation, providers: {identity: {identity, version, metadata, types: {name: declaration}}}}`, over every loaded provider. The kernel sends it to the handler process with the first call after a start or a new generation, not with every call. `cardo.handlers.registry_json` makes an independent JSON copy, for returning part of it. `graph.registry` in `rules.py` is the same snapshot. A program's process holds no snapshot: in an operation that a program serves, reading either refuses `handler_contract`. Call `ctx.app.call("registry.discover", {})` there.

### Unloading

`kernel.unload {name}`, or `cardo <mount> unload NAME`, in order:

1. New calls to the module's handlers refuse `directory_unloading`.
2. The short call in flight finishes within its own deadline, and its result reaches the owner, so a write in flight commits, unless another command holds its graph's lane: then it refuses `registry_generation_moved`. Running long and command calls are cancelled.
3. Its feeds, then its programs, stop.
4. The provider is disabled, so its operations leave discovery, and the handler process stops.
5. Its graphs close, saved.
6. The module is forgotten: the record and `dirs.json` are rewritten.

### Reloading

A kernel watches its modules and reloads a changed one. Filesystem notifications wake the watcher. It polls when they are unavailable. A reload waits for the tree to stop changing. For interactive editing, shorten the wait with `App::module_watch_interval(Duration::from_millis(250))` or the same option on `ModulesConfig`. The default is one second. It also sets how often a waiting module is retried. An idle watch checks for lost notifications at a slower pace of its own.

`kernel.reload {name?}` reloads now, after §9.6's fixed quiet check. It reports `{changed: false}`, with the outcome `unchanged` for each module whose files didn't change.

| Level | Files | What happens |
|---|---|---|
| Hot | the manifest, `types/*.json`, `operations/*.py`, `checks/*.py`, `migrations/*.py`, `rules.py`, `requirements.txt`, `guides/*.md`, `ledgers/*.json`, `interfaces/*.json`, every file in `data/` but dotfiles and `__pycache__` (symlinks aren't followed) | The module is checked again and its handlers load in a new process beside the old one. Then one `registry.reload` publishes both. The generation rises by one, and the kernel's pid and incarnation don't change. |
| Warm | `programs/*.py`, and the manifest's `entry` program | That program stops and starts again. A new file starts one, and a removed file stops one. The handler process and other programs aren't touched. Any `.py` change in the module restarts `entry`. A change to `metadata`, an interface or `implements` restarts every program. |
| Cold | — | A start. |

- **Graphs follow the manifest.** An added graph opens. A removed one closes, and what it saved stays. A changed entry closes and opens again.
- **A reload refused before the registry takes it changes nothing.** The running generation and its process keep serving. After `ledger_unavailable`, correct the store and save any file of the module again to retry. A changed manifest `name` refuses `name_changed`.
- **Calls in flight finish.** The old process finishes the call it is running, within its deadline, then exits. An unfenced or read call returns its result across the reload. A write that proposes edits refuses `registry_generation_moved`, so read again and retry. So does a call still waiting for the old process.
- **A changed `requirements.txt` refuses the reload** with `dependencies_not_installed`, until its packages are in place (see below).
- **Save whole files.** An in-place write that pauses can expose a half-written file. Write to a temporary name and rename it over the original.

Each reload is one event on the owner's stream, and is logged:

| Event | Members | Log line |
|---|---|---|
| `registry.reloaded` | `directory`, `outcome` (`reloaded` or `refused`), `generation`, `cause` (`watch` or `command`), `graphs_opened`, `graphs_closed`, `violations`. A refused one has a `code`, the generation still serving, and no graph lists. | `dir.reloaded` or `dir.reload_refused`, and `module.refused` too when the watcher found it |
| `program.restarted` | `directory`, `program` (`<module>.<stem>`), `outcome` (`restarted`, `started`, `stopped` or `failed`), `pid`, `previous_pid`, `state`, `generation`, `at`, `cause`, `violations` | `module.stopped` when a process stops, `module.restarted` after a restart |

`kernel.status`'s `changes` holds the last change at each level: `hot`, `warm` and `cold` (this incarnation's start). `cardo <mount> status` also prints one line on stderr per violation of the last hot or warm change: `code: path: message -- fix: …`.

### Interpreter and packages

`just install-cli` pins the CLI's Python with `cardo install-python`. A module with no `requirements.txt` uses the kernel's pin (`.python`, §3.2). Handlers and programs always use the same interpreter. A kernel never installs packages. When a module's packages aren't in place, a load or hot reload refuses `dependencies_not_installed`, and a running generation keeps serving.

**A portable module with a `requirements.txt`** has its own environment, `<root>/state/<module name>/venv` (`cardo_app::environment::select`). Every kernel that loads the module shares it, with cardo's package first on the path.

- `cardo [--root ROOT] deps install DIR` rebuilds it with the recorded interpreter and installs the packages with pip. It needs no running kernel.
- It refuses `directory_loaded` while any live kernel has the module loaded, naming `cardo <mount> unload NAME`. Unload it from every kernel first.
- A failed install prints pip's last lines and removes the environment. A good one keeps the exact requirements in `venv/requirements.txt`. A load compares the two. It refuses when they differ, when there is no environment, or when the module moved since the install.
- The lock is `state/<name>/deps.lock`, outside the environment. Installs take it exclusively. A load shares it until its declarations and record are published (at a cold start, not for watched modules).
- Two modules with requirements need different names.

**An own module** uses the kernel's pin even with a `requirements.txt`. Your product's installer prepares its packages, once, whatever the data root.

- After it installs them, the installer copies each own module's `requirements.txt` to `<module name>.txt` in the records directory. `.own_requirements(path)` names that directory (`App` and `Openings` only: `ModulesConfig` uses the default). The default is `own-requirements/` beside the binary's `runtime.json`, even when `.python(pin)` names the interpreter.
- On a load or hot reload the kernel compares the file with that record, byte for byte. A missing or different record refuses, naming its path. The fix is to reinstall the kernel. Without a `requirements.txt` no record is needed.
- The kernel only reads the records. It doesn't inspect installed packages or follow `-r` includes. Keeping those in step is the installer's job.
- `cardo deps install` doesn't touch this shared environment. Own modules still have separate handler processes.

### Checking without a kernel

`cardo [--root ROOT] check DIR [--app NAME] [--var NAME=VALUE]` runs the loader's checks: the manifest, schemas, Python declarations, interfaces, ledgers and feeds. It prints one refusal line per violation and exits 1 on any problem.

- It imports every Python file, except under `interfaces/` and `data/`, in a scratch process, on the module's own interpreter and environment. Guard a program's run loop with `if __name__ == "__main__"`.
- It never installs packages.
- `--app NAME` checks an own module of that kernel. It doesn't know the binary's module list, interpreter pin or requirements records. An own module with a `requirements.txt` is therefore checked against the environment `cardo deps install` makes.

### 11.3 Long operations

A long operation runs on its own, with its own time limit, and can be cancelled. Declare an unfenced operation with `long=True, timeout=SECONDS` and take `ctx`. A graph read may also be long, taking `ctx, graph: Graph`. A graph write can't.

```python
import time
from cardo import operation

@operation("notes.fetch", graph=None, long=True, timeout=600, idempotency="request")
def fetch(ctx, request: str) -> dict:
    """Fetch a note from a slow place.

    :param request: The durable identity of this fetch.
    """
    ctx.progress({"phase": "fetching"})
    time.sleep(1)  # the slow work
    fence = ctx.app.call("graph.query", {"graph": "notes"})["fence"]
    return ctx.app.call("notes.add", {"target": {"fence": fence}, "title": request})
```

- Each call gets its own process, with the module's interpreter and loaded code. A reload changes new calls, and old ones finish on their original code.
- The manifest's `"limits": {"long_calls": 8}` bounds how many run at once.
- `cardo <mount> calls` lists them. `cardo <mount> cancel CALL` waits for one to stop. A timeout, a cancel, or the disconnect of the connection that made the call kills the call's process group. Unloading the module or stopping the kernel cancels its calls.
- Progress goes to the kernel's event stream. Put durable output in a ledger (§11.4). Wire v3 §28.1 has the wire shapes, refusals and the `effect` field.
- **Process groups.** Handler, long-call, program, feed and command processes each lead their own group, and a kill reaches the whole group. A child that must outlive its parent starts its own session, such as `subprocess.Popen(..., start_new_session=True)`. On Windows a kill reaches it anyway.

**In Rust,** pass `Long::new(declaration, timeout, handler)` to `.handlers`, or to `Openings::handler` with the parts. The declaration is unfenced or a graph read. `LongCall` has `args`, an optional `snapshot`, `app` (the kernel's own `KernelClient`), `progress(value)` and `cancel`. The handler must watch `cancel.is_cancelled()` or `cancel.wait()` and return, because the kernel can't kill a Rust thread and waits for it before it announces the end. The signal is set by a cancel, the deadline, or the disconnect of the connection that made the call, a killed caller included. Other connections don't affect it. Call `cancel.effect(Effect::None)` when you know nothing was done. `Limits::long_calls` bounds these calls.

### 11.4 Module ledgers

A ledger is a durable, append-only list of rows. Add `ledgers/activity.json` to a module named `notes`:

```json
{"name":"notes.activity","row":{"kind":"object","fields":{"text":{"kind":"string","description":"What happened."}},"required":["text"]}}
```

The kernel opens a managed store for it. An unfenced handler that takes `ctx` can append:

```python
from cardo import operation

@operation("notes.record", graph=None)
def record(ctx, text: str) -> dict:
    """Record one activity.

    :param text: What happened.
    """
    return ctx.ledger("notes.activity").append({"text": text})
```

- `append` checks the row and returns `{incarnation, seq}`. Every row field needs a description. A row that fails the schema refuses `ledger_row_invalid`, with a fix.
- `read(after=cursor, limit=256)` returns `{rows: [{cursor, row}], cursor}`. Omit `after` to read from the start. Resume from the returned cursor to skip and repeat nothing. `limit` is 1 to 10000.
- Long operations and programs have the same `ctx.ledger(NAME)`.
- **A short graph handler can't use a ledger.** One that names `ctx.ledger` in its own body refuses the load with `ledger_in_write`, because its result is one graph commit. One that reaches it another way, or whose operation an interface file defines, refuses `ledger_unavailable` at the call. To append and then change a graph, use a long operation: append each row, then call a short write through `ctx.app`.
- `cardo notes follow notes.activity --after start --for 5` prints rows for five seconds. Pass the last cursor to `--after` to resume, also after a restart.
- **Changing one.** Adding a ledger, or an optional field to a row, reloads hot. Any other schema change refuses `ledger_schema_changed`, with a fix to declare a new ledger, and the running declaration keeps serving. The accepted schema survives an unload and a restart.
- **Unloading** keeps the rows. New follows refuse `source_unknown` until the module is loaded again. Rows don't move with `graphs move`.

The code is `cardo_app`'s `dir/ledger.rs`, `cardo.ledgers.Ledger` and `cardo.handlers.Context`.

### 11.5 Type changes and graph moves

**Same version.** A compatible schema change keeps its version and reloads hot, without rewriting nodes. The check covers the payload schema and the domain-attribute schemas a type inherits. If a stored node fails the new schema, the reload refuses `type_change_needs_version`.

**New version.** Raising the version while old nodes exist needs a complete chain of migrations, or the reload refuses `type_change_strands_nodes`. Both refusals name the type, the count, up to ten node ids and a fix. The serving generation is unchanged.

Declare the steps in `migrations/*.py` or `operations/`:

```python
from cardo import migration

@migration("notes.note", from_version=1)
def note(payload: dict) -> dict:
    payload.setdefault("summary", "")
    return payload
```

Each step is a pure function from a payload to the next version's payload. Keep a step while a closed saved graph may still need it. In Rust, `.migration("notes.note", f)` handles the version just before, and `.migration_from("notes.note", 1, f)` keeps an explicit step.

- All open graphs are checked against the new schema and rules before any commits (`core_adapter::migrations`). An exception or an invalid payload refuses, naming the node id. A rules violation refuses, naming the graph. Nothing changes.
- A migration makes one ordinary commit and receipt per graph. One undo brings back the old payloads and versions. Those nodes are then unavailable until redo, and `kernel.status`'s `unavailable` counts them per type.
- A closed graph is migrated before it is next served, also at a cold start or module load.
- A storage failure partway through several graphs ends the process. Saved graphs are independent, and the next start migrates the rest.

**Moving a module to another kernel.** Unload it, copy each saved graph, then load it there:

```sh
cardo first unload notes
cardo graphs move first/notes second
cardo second load ./notes
```

- Neither kernel needs to be running. The command refuses if either owner has the graph open, or if the destination exists.
- It copies the whole file, with its feeds' checkpoint nodes, and keeps the source copy. Operations keep the module's names.
- Ledger rows and idempotency outcomes don't move.
- A single owner's graphs are in `state/<kernel>/<instance>/graphs/`. A named owner's are in `state/<kernel>/<instance>/owners/<owner>/graphs/` by default (`OwnerControl::graphs_directory`). `@owner` also accepts a single owner's recorded name. A custom directory can be used only while its kernel runs, so an offline move refuses, with a fix to start the kernel or use the default layout.
- `graph-locations.json` keeps these directories across a clean shutdown. It doesn't change the saved graph's format.

### 11.6 Named Rust feeds

A feed keeps a graph in step with a source through an ingest operation. `App::feed` and `parts::Openings::feed` take `Feed::new(graph, binding, operation, config, interval, worker_factory)`.

- The graph is a declared `GraphSpec`. The operation belongs to an enabled provider. The factory is `cardo_runtime::core_adapter::WorkerFactory`.
- cardo registers one in-process worker per provider, and attaches each binding after its graph opens. Feeds of one provider share one factory (`Arc::clone`). Different factories for one provider refuse the start.
- `.wake(source.wake())` forwards a `cardo_store::ledger::Wake`. The kernel stops and joins the forwarding threads before it stops the owner.
- With several owners, put feeds in each owner's own openings.

**Health.** A feed in `kernel.health` keeps `last_failure: {at_ms, code, message}` (null before any failure) and `failed_runs`, beside the current `last_error`. A success clears only `last_error`. Each failed run writes one `ingest.failed` log line with its graph, binding, operation, code and message. A kernel with a router doesn't report `last_failure` or `failed_runs`. `Limits::ingest_slow_run` (wall, 250 ms) and `Limits::ingest_slow_cpu` (CPU, 100 ms) set the slow-run warnings.

**Discovery with several owners.** A request that names no owner uses the default owner, which a single-owner kernel always has. With no default it answers from the kernel's shared catalog, whether there are no owners or several, and never picks one. A request that names an owner answers for that owner. `Call.registry` is always the kernel's registry.

## 15. Joining kernels through declarations

One kernel can refer to another's nodes, and follow another's data, by declaration alone.

**A reference.** A field may declare `{"kind":"address","type":"origin.item"}`. Its value is `{"mount":"origin","owner":"a","graph":"items","id":"item-1"}`, where `owner` is optional.

- Core checks only that these are nonblank strings, and rejects other keys. The type is metadata for discovery. A commit never connects to the target.
- Discovery has each type's `address_fields`, and the card prints `type.field -> address(target-type)`, unless the card is so large that its fields are cut.
- `cardo map` lists these declarations and the feeds whose source is another kernel (`source: {app, …}`). It doesn't guess from schemas.
- `cardo dest resolve ID FIELD` reads the addressed node. It takes concrete paths into objects, arrays and maps, such as `sources[0]` or `by_name.home`.
- `cardo dest check-addresses [TYPE]` counts the addresses, and lists those that are `dangling`, `unreachable` or `refused`.

**A feed.** A module can declare another local kernel as a source:

```json
{"name":"dest","version":"0.1.0","protocol":3,"graphs":[{"graph":"items"}],"feeds":[
  {"name":"activity","into":"items","operation":"dest.ingest",
   "source":{"app":"origin","ledger":"origin.activity"}}
]}
```

- The source names a `ledger`, or `query: {type, where?, graph?}`. `graph` may be omitted when that owner has one.
- `owner` works as in a request. A live source with several owners and no default refuses the load with `owner_required` unless you name one.
- A source that isn't running doesn't stop the load or reads of this kernel. `kernel.health` and `kernel.status` show `source_unavailable`, and the supervisor retries with backoff.
- `writes: [TYPE, …]` limits the destination types. The default is every keyed type of the module.
- `interval_ms` is how often the source is read (default and minimum 1000).

Destination types have a natural key, and a family that declares the string domain attribute `source`, which ingest fills in:

```json
{"node_types":[{"name":"dest.item","natural_key":["key"],"family":"dest.items",
   "payload":{"kind":"object","required":["key"],"fields":{
     "key":{"kind":"string","description":"The item's own identity."}}}}],
 "node_families":[{"name":"dest.items","domain_attributes":{"kind":"object","required":["source"],
   "fields":{"source":{"kind":"string","description":"The feed that wrote it."}}}}]}
```

`operation` names an unfenced read handler. It takes `rows: list` and returns standard ingest edits (`kind: upsert` or `remove_by_key`):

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

- A ledger supplies its row payloads. A query supplies query rows, and a removed row has `removed: true`. Return a `remove_by_key` for it if the node should go.
- The handler writes nothing. cardo commits its edits together with the source checkpoint.
- **Resuming.** A program shipped in the Python package, `cardo.sources.app`, reads the source under the supervisor. For a ledger it resumes after the destination graph's checkpoint. For a query it compares the current state with the committed snapshot, and pages the changes.
- **`source_lag`.** If the source ledger was replaced, or pruned past the checkpoint, the feed refuses `source_lag`. Reconcile the graph and make a new binding. It never silently starts over.
- **Reload and unload.** A reload replaces the handler's code and the declaration. An unload detaches the feed and stops its process.
- **Moving.** The checkpoint's identity is the source declaration and the operation, not this kernel's paths, so moving the whole graph keeps its position. The source's ledger rows stay in the source's store.
