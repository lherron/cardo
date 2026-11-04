# Embedding cardo in a product

> Amendment 2026-11-02 (P-00919, T-12361; kernel record r1.9): HRC’s projection moved to the praesidium kernel, document `praesidium`, with `seat`, `runtime` and `generation` types at `~/praesidium/var/run/praesidium/kernel.sock`. Earlier HRC document and process descriptions below are historical. A5 is closed (T-11426, 9cc10d1); `bench/hrc_a5.py` is retired. Live conformance: `python3 conformance/wire_suite.py --target praesidium --workdir DIR`.

Status: r1, 2026-10-19, clod@cardo (T-11409, item A3 of `docs/explorations/pre-hrc-cardo-gaps.md` §3). How a product links cardo as a library and runs a kernel inside its own process. Foundry's kernel (`~/praesidium/foundry`, `crates/foundry-kernel` and `crates/foundry-domain`) is the worked example; HRC is the next product to follow it. There is one embedding style, and this is it.

The cursored subscription driver (S3) is build 1c and not yet at HEAD; §9.9 points at it.

References are `file:line`. Foundry paths are relative to `~/praesidium/foundry`, cardo paths to this repo.

## 1. Pin cardo by git rev

A product depends on cardo through git, at one revision, never through a path (foundry-on-cardo-v1 §3.1, `architecture/contracts/foundry-on-cardo-v1.md:82`). Foundry's workspace manifest (`Cargo.toml:12-22`):

```toml
[workspace.dependencies]
# For local work against a cardo checkout, patch it on the command line:
#   cargo build --config 'patch."https://github.com/lherron/cardo".cardo-runtime.path="../cardo/crates/cardo-runtime"' ...
cardo-agent = { git = "https://github.com/lherron/cardo", rev = "fb54685" }
cardo-agent-contracts = { git = "https://github.com/lherron/cardo", rev = "fb54685" }
cardo-core = { git = "https://github.com/lherron/cardo", rev = "fb54685" }
cardo-execution = { git = "https://github.com/lherron/cardo", rev = "fb54685" }
cardo-runtime = { git = "https://github.com/lherron/cardo", rev = "fb54685" }
```

Rules:
- **Every cardo crate names the same `rev`.** The crates share types (`cardo-runtime` re-uses `cardo-core`'s `Document`, `Refusal` and declarations). Two revs give two copies of `cardo-core`, and the types don't unify.
- **The rev is reachable from a branch pushed to `github.com/lherron/cardo`.** `Cargo.lock` records the full sha (foundry `Cargo.lock:87-89`), so a build is reproducible from the lock.
- **Bump deliberately.** Change every `rev` in one commit, rebuild, and run the product's own acceptance. For foundry that includes `just wire-conformance`, which runs cardo's wire suite against the installed kernel (`justfile:96-101`).
- **Local work patches on the command line**, as the comment above shows. A committed `path =` dependency is never the pin.
- **Declare the dependencies in the workspace, and inherit them in the crates** (`dep.workspace = true`; foundry `crates/foundry-kernel/Cargo.toml`).

## 2. Which crates to compose

| Crate | What a product takes from it | Foundry |
|---|---|---|
| `cardo-core` | The `Domain` trait (`crates/cardo-core/src/document.rs:23`), `Document`, `CoreEdit` and `decode_core_edit` (`document.rs:64`, `:170`), `Refusal` (`lib.rs:124`), `Context`, `Format`. The declarations: `ProviderDeclarations` (`registry.rs:21`), `OperationDeclaration` (`registry.rs:243`), `OperationFences` (`registry.rs:316`), node type and family declarations, `Schema`. | Both crates |
| `cardo-runtime` | `CoreAdapter`, `OperationBinding` and `OperationResult` (`core_adapter`, `operation`); `RuntimeOwner`, `KernelClient`, `RuntimeConfig` and the request types (`service`, `lib.rs:14`); the wire server (`wire`). | Both crates |
| `cardo-host` | The standard owner composition: `NoWork`, `Idle`, `RuntimeConfig::host_default()`, `send`/`expect_ok`, `SingleInstance`, `ready_line`, and `Shutdown` with `run` for ordered teardown (§3). No supervisor, no process workers, no tokio. | Not yet; the bump campaign moves it |
| `cardo-execution` | `WorkerConfiguration`, but only if the product runs process workers (Python providers, ingest sources). | `foundry-kernel` |
| `cardo-runtime-tokio` | `AsyncKernelClient`, `SubscriptionStream`, `ResumeStream`, `spawn_wire` and `WireTask`, for a product built on tokio (§7). | Not used; HRC will be the first user |
| `cardo-agent`, `cardo-agent-contracts` | The durable effect wire for agent tools: `HostExecutor` (`crates/cardo-agent/src/lib.rs:205`), `start_host_service` (`lib.rs:1539`), `cardo_agent::wire::bind` (`wire.rs:44`). Only if the product serves agent tools with durable outcomes. | `foundry-kernel` (`src/agent.rs:23-24`) |

The rest of the workspace is not for linking. `cardo-proof` is the reference host and the conformance target, `cardo-ui` is loggia's UI kernel, and `nonvisual-domain` and `ui-domain` are reference domains. Copy `nonvisual-domain`'s shape for a new domain crate, and compose the kernel from `cardo-host` the way `cardo-ui` does (`crates/cardo-ui/src/main.rs`); `cardo-proof`'s `start_runtime_with` and `serve` (`crates/cardo-proof/src/serve.rs`) show the same with workers, ingest and ledger sources. Foundry did both (foundry-on-cardo-v1 §3.1).

Foundry splits its code into a domain crate (domain, declarations, bindings and store) and a binary crate (composition, process shape and threads). The split keeps the domain testable without a socket. HRC can use the same split.

## 3. Composing the kernel

The order matters. Foundry's `main` (`crates/foundry-kernel/src/main.rs:329-414`), step by step:

1. **Open the product store first** (`main.rs:336-338`), and share it as `Arc<Mutex<Store>>`. The bindings and the product's own threads both hold it (§4).
2. **Build the adapter** (`main.rs:252-254`): `CoreAdapter::<D>::new(domain_factory, decode_edits, call_timeout)` (`crates/cardo-runtime/src/core_adapter.rs:208`), then `.with_format(Format::new(name, version))` (`core_adapter.rs:245`).
3. **Bind the Rust operations** (`main.rs:258-267`) with `CoreAdapter::bind` (`core_adapter.rs:250`). A duplicate name is refused `duplicate_operation`. Treat that as a build defect and exit.
4. **Optional hooks**: `attacher` for `resource.attach` (`core_adapter.rs:260`; `main.rs:269-271`); `worker` and `source_worker` for process providers (`core_adapter.rs:273`, `:299`; `main.rs:272-274`).
5. **Start the owner** (`main.rs:275-287`): `RuntimeOwner::start(adapter, executor, lifecycle, config)` (`crates/cardo-runtime/src/lib.rs:811`). A product that runs no async work passes `cardo_host::NoWork`, a `WorkExecutor` that refuses, and `cardo_host::Idle`, a trivial `LifecycleParticipant` (foundry's own copies: `main.rs:162-173`, `:175-203`). `RuntimeConfig` (`lib.rs:61`) sets the queue capacities and the wire ring; `RuntimeConfig::host_default()` (`cardo_host::HostDefault`) is the set cardo-ui and cardo-proof use, so a product writes only the fields it changes. Keep the `RuntimeOwner` alive for the life of the process (`main.rs:348`).
6. **Take a client and set up** (`main.rs:288-309`): `owner.client(ClientRole::…)` (`lib.rs:854`), then `registry.enable` for each `ProviderDeclarations`, `document.open`, and `ingest.attach`. Each is a `KernelCommand` sent through `KernelClient::request` (`lib.rs:628`). `cardo_host::send` sends one unguarded command and returns `Result<Value, Failed>`; `cardo_host::expect_ok` is the setup form, which names the op on stderr and exits 1 (foundry's own: `main.rs:205-225`).
7. **Subscribe before serving** (`main.rs:355-364`), so no commit after start is missed (§6).
8. **Bind and serve the wire** (`main.rs:369-387`): `wire::bind(client, socket)` (`crates/cardo-runtime/src/wire.rs:87`), then `.with_current(...)` (§5), then `cardo_host::run(server, owner, triggers, watchdog)`. `run` serves on its own thread until a trigger fires, then stops the wire (`WireStop`), which removes the socket, then shuts down and joins the owner. Past `watchdog` (arris uses 10 s) it exits 1 with the reason on stderr. A product that drives the wire itself still has `run()` (`wire.rs:138`) and `stop_handle()` (`wire.rs:127`, `:74`).

The process shape around those steps is `cardo-host` too (`crates/cardo-host/src/lib.rs`). `crates/cardo-ui/src/main.rs` is the shortest whole example:

- **One instance per socket.** `SingleInstance::acquire(socket)` takes an exclusive flock on `<socket>.lock` before the bind and holds it for the life of the process. When another instance holds it, the error's `exit_code()` is `EXIT_LOCKED` (75, foundry's code). `wire::bind` still replaces whatever file sits at the socket path; the lock is what makes that file stale rather than a live instance's (foundry: `main.rs:130-158`).
- **Install the triggers before the ready line.** `Shutdown::on_signal()` installs the SIGTERM and SIGINT handlers when it is called, so a supervisor that signals as soon as it reads the ready line is still caught. `Shutdown::on_stdin_eof()` is opt-in: it is foundry's "never outlive the host" (`main.rs:406-413`). A host whose stdin is `/dev/null`, as loggia's supervisor starts cardo-ui, must not use it.
- **The ready line.** `ready_line(socket, extra)` prints `{"pid", "socket", "status": "serving", …extra}` as one flushed JSON line, with sorted keys. Loggia's `KernelSupervisor` reads the first stdout line and requires `status == "serving"`. Foundry still prints its own `{"ready": …}` shape (`main.rs:393-401`).

Foundry stays the worked example for steps 1–8 until the cardo bump campaign moves it onto `cardo-host`.

**The ready line means accepting** (restart contract R1, `docs/cardo-projections-v1.md` §5). Print it after the bind, and never wait for a projection's bootstrap first: a host supervisor's start timeout (loggia's is 30 s) must not kill a kernel that is still rebuilding. A mount learns readiness from the document's `bootstrapping` flag (§10), not from the process. cardo-ui and cardo-proof print theirs with `ready_line` right after `wire::bind`.

## 4. The product's SQLite beside the kernel

The product's database belongs to the product. cardo never opens it for writing, migrates it or takes a lock on it; the one open cardo provides is B7's read-only open for readers outside the daemon (below). The kernel's documents sit beside it.

- **The product owns the connection, the schema and the pragmas.** Foundry's `Store::open` (`crates/foundry-domain/src/store.rs:39-51`) opens `foundry.db`, sets WAL and creates its tables. Shared migration and store primitives (`cardo-store`, gaps §5: C1 is T-11422, C3, C4 and C7 are T-11412) are helpers over the product's own connection. They don't change who owns it.
- **The document is a projection, and the store is the record.** Foundry opens its one document with `{"durability": {"mode": "none"}, "rebuildable": true}` (`main.rs:295-298`). It starts empty and is rebuilt by ingest on every start. Facts that must survive a restart live in the product's SQLite.
- **No transaction spans the store and a document.** A binding that writes the store commits its own transaction and returns `OperationResult::read` (foundry `watch.set`, `crates/foundry-domain/src/bindings.rs:122-137`). The document commit, if there is one, is separate. Gaps §4 B6 makes this a written rule for projections: only ingest writes a projection.
- **Idempotency lives in the store's transaction.** Foundry records an `operation_key` receipt in the same transaction as the write, and a replay answers the stored result (`store.rs:53-74`; the key is read at `bindings.rs:43-45`). C4 (T-11412) generalises this.
- **Sharing.** The bindings run on the owner thread; the product's other threads (foundry's watch matcher, `main.rs:404`, and agent host, `main.rs:390`) use the same `Arc<Mutex<Store>>`. A panic in a binding ends the process: the owner runs under `fatal_on_panic` and exits `OWNER_PANIC_EXIT` (101) with the reason on stderr (`crates/cardo-runtime/src/lib.rs:774`, `:782`, A2). Foundry's recovery of a poisoned lock (`bindings.rs:47-51`) is therefore only for a panic on one of its own threads.
- **A binding blocks the owner.** Every command, on every document, waits behind a running binding. Keep store transactions short in bindings, and move long work to a worker or a product thread.
- **Readers outside the daemon** (E4, `docs/cardo-projections-v1.md` §7). Other processes may open the product's store read-only: HRC's CLI, its prune job, its capture verifier and the shadow projector. Each one uses B7's `cardo_store::foreign::open_readonly(state_root, relative, opts)` (`crates/cardo-store/src/foreign.rs`) or follows the same rules:
  - **Name the file under the state root.** `relative` is under the product's declared `state_root`, and an absolute path or a `..` is refused (`foreign_path_invalid`). Never search for or guess a filename: HRC's root holds a 0-byte `hrc.sqlite` decoy beside the real `state.sqlite`.
  - **Never create.** A missing file is refused (`store_missing`), and so is a zero-length one (`store_empty`), before the open. The open is `SQLITE_OPEN_READ_ONLY | SQLITE_OPEN_URI | SQLITE_OPEN_NO_MUTEX` on `file:<percent-encoded absolute path>?mode=ro`. A bare `<path>?mode=ro` without the URI flag makes SQLite create a file literally named that.
  - **Never take a write lock** on a store cardo doesn't own.
  - **Keep reads short.** `ReadOnlyStore::read(|tx| ...)` runs one deferred read transaction. SQLite execution is bounded by `opts.max_read` (default 250 ms): a progress handler interrupts a statement past the deadline, and a read that returns past it answers `read_overrun`, even with a value, and counts in `status().overruns`. Rust code between statements can't be preempted, so **copy rows out inside the closure and process them after it returns**. `busy_timeout` is short (50 ms), because a WAL reader doesn't wait on writers.
  - **Tests use `Isolation::Test`** (`OpenOptions::test()`), which refuses (`live_root_refused`) a state root outside the temp directory and `opts.fixture_dirs`, so a test pointed at `~/praesidium/var/state` fails before it opens anything.
  - A product that runs `PRAGMA wal_checkpoint(TRUNCATE)` must expect readers. Bounded reads keep the checkpoint from waiting long, and cardo makes no other promise.

  A product whose errors are `cardo_store::Error` takes a `ForeignError` with `?`: it wraps as `Error::Foreign` and keeps its code. Foundry already opens a database it doesn't own with `SQLITE_OPEN_READ_ONLY` (`crates/foundry-domain/src/fitkit_skill_lifecycle.rs:20`).

## 5. Rust operation bindings, unfenced ops and `with_current`

### 5.1 Bindings

An `OperationBinding` (`crates/cardo-runtime/src/operation.rs:7-15`) carries a `name`, a `provider`, a `declaration` (`()` for `CoreAdapter`) and a boxed `handler`. With `CoreAdapter<D>`, the handler is:

```rust
Fn(&mut Document<D>, &Context, serde_json::Value) -> Result<OperationResult<D::Edit>, Refusal> + Send
```

Foundry's helper and type aliases are at `crates/foundry-domain/src/bindings.rs:18-36`.

- **Declare every bound op.** It must appear in a `ProviderDeclarations` the product enables, under the same provider as the binding. A declared op with no Rust binding routes to that provider's process worker (`docs/cardo-runtime-v1.md`, first section). Foundry's declarations are `crates/foundry-domain/src/declarations.rs:268`.
- **The result.** `OperationResult::read(value)` commits nothing. `OperationResult::write(value, edits)` stages `edits` on the receiver document and commits them as one receipt (`crates/cardo-runtime/src/core_adapter.rs:67-81`). Foundry's `read_or_write` chooses between them by whether there are edits (`bindings.rs:53-60`).
- **Arguments** arrive checked against the declared input schema, with the routing fields (`document_id`, `target`) removed.
- **Refuse with `Refusal::invalid(code, message)`** (`crates/cardo-core/src/lib.rs:124`; foundry `bindings.rs:62-64`).
- **A binding can't call its own kernel.** It runs on the owner, so a `KernelClient` request from inside one would wait on itself. Foundry's `providers.reload` sends on a channel instead (`bindings.rs:66-73`), and a product thread issues `registry.reload` (`main.rs:251-257`, `:310-325`).

### 5.2 Unfenced product ops (`fences_on: none`)

Most product ops don't edit a document: they read a projection, or write the product's store. Such an op is declared unfenced and addressed to the mount, not to a document (wire v2 §1, `docs/cardo-wire-v2.md:63`). Two settings make that work, and they must agree:

1. **The declaration**: `operation.fences = OperationFences::None` (`crates/cardo-core/src/registry.rs:264`, `:316`; foundry `declarations.rs:261-263`). Discovery then reports `fences_on: "none"`, and tool generation and routers know to send no fence and no `document_id`.
2. **The wire map**: `WireServer::with_current(f)` (`crates/cardo-runtime/src/wire.rs:107-124`; foundry `main.rs:378-382`). A Rust binding still needs a receiver document. When a request carries no `args.target` and `f(op)` returns `Some(document_id)`, the server fills in `document_id` and `target: "current"` and submits the request in-process (`wire.rs:713-719`). A client-sent `"current"` is still refused `fence_required` (`wire.rs:767`), and a client-sent fence passes through untouched.

**Derive both from one list.** cardo checks neither setting against the other: the declaration is discovery metadata, and the map decides what the wire does (`docs/cardo-runtime-v1.md:39`). Foundry keeps one constant, `UNFENCED_OPERATIONS` (`crates/foundry-domain/src/lib.rs:93-117`), and reads it in both places.

Choosing what to map:
- **Map an op only if it is safe without a client fence**: a read, or a write outside the document. Mapping is the product's declaration of that; cardo doesn't police it.
- **A document write at `"current"` is last-writer-wins.** Foundry does this only for rows that have one writer. One is the host's `seat.publish` upsert of a seat's own `work.seat` row (`bindings.rs:213-238`). Under B6 a projection is written only by ingest, so an HRC product op mapped here should read the projection or write the store, and never edit the projection.
- **Map to a document that is always open.** The runtime refuses an unknown document. Foundry has one document, `observations`, open from setup to exit.
- **`effect: read | write` is a separate declaration** (`OperationEffect`; foundry `declarations.rs:239-260`). A store write is `fences_on: none, effect: write`.

## 6. Subscriptions today: the live class

`KernelClient::subscribe` (`crates/cardo-runtime/src/lib.rs:677`) is lossy. A subscriber that falls behind gets its queued changes, then exactly one `Observation::Lagged` (`lib.rs:516`), and must resubscribe; the changes in between are skipped. Foundry's watch matcher and recovery supervisor both do this (`crates/foundry-kernel/src/watches.rs:402-435`, `recovery.rs:214-220`). Use it for steers and panes, where a skip is acceptable. Gaps §1 S4 names this the `live` class.

Anything that must see every event uses a cursored subscription over a durable ledger. The ledger interface is at HEAD (§9). The subscription driver is build 1c (T-11414).

## 7. Async products: `cardo-runtime-tokio` (A1, T-11407)

The core is synchronous. `KernelClient::request` returns a receipt whose `reply` is a blocking channel (foundry `main.rs:215-220`), `WireServer::run` blocks its thread, and a subscription's receive blocks. An async product (HRC is a tokio HTTP server) must never call these from an async task, because they would park a tokio worker on the owner channel. `cardo-runtime-tokio` wraps them. The core gains no dependency. Add the crate at the same `rev` as the other cardo crates (§1). It needs `tokio` with `rt` and `sync`, and `futures-core` (`crates/cardo-runtime-tokio/Cargo.toml`). Every call needs a tokio runtime context. Citations below are `crates/cardo-runtime-tokio/src/lib.rs`.

**`AsyncKernelClient`** (`lib.rs:54`; `new` `:59`) wraps a `KernelClient` and is `Clone`, as the client is.
- `request(Request)` (`:70`) resolves on admission or refusal. It returns a `Receipt` (`:147`) with the `command_id`, for a cancel, and a `Reply` future (`:158`).
- `call(Request)` (`:80`) awaits both, and fails with `CallFailure::Refused` or `ReplyLost` (`:140`).
- `cancel`, `snapshot`, `subscribe` and `resume` (`:85`, `:92`, `:99`, `:109`) run their owner round trips on tokio's blocking pool (`blocking`, `:375`).
- A `Reply` starts waiting on the blocking pool at its first poll, so dropping one that was never polled holds no thread (`:172-177`).
- `blocking()` (`:64`) returns the wrapped synchronous client, for code that is already off the executor.
- A panic in the core reaches the awaiting caller as the same panic (`rethrow`, `:383`). Under A2, an owner panic has already ended the process (§4).

**`SubscriptionStream`** (`:196`) is a live subscription (§6) as a `Stream<Item = Observation>` (`:243`).
- It yields changes in seq order. On overflow it yields exactly one `Lagged`, or `Closed` when the owner shuts down, and then the stream ends. Recover from a lag by subscribing again; `resync()` (`:236`) is a plain snapshot and does not re-arm an ended stream.
- `initial()` and `cursor()` (`:223`, `:229`) give the starting snapshot and the seq of the last change yielded.
- The buffer between the pump and the stream holds one item (`:207-209`). The runtime's own queue (`RuntimeConfig.subscription_capacity`) still decides when a slow consumer lags, exactly as for a synchronous reader.
- Dropping the stream unsubscribes.

**`ResumeStream`** (`:299`) is what `resume(after)` returns as `Resumed::Replay` (`:277`). It yields every ring line retained after `after` as `Resumption::Retained`, then live observations as `Resumption::Live` (`:290`), from a subscription taken atomically with the ring read, so no line is missed or repeated (`:311-322`). `Resumed::Lagged` means the ring no longer holds every line after `after`, and nothing was subscribed. `into_live()` (`:306`) drops the retained half.

**`spawn_wire(server)`** (`:326`) runs a `WireServer` on its own thread and returns a **`WireTask`** (`:339`).
- `WireTask::stop().await` (`:353`) asks the server to stop, which closes every connection and joins its thread, then waits for `run` to return. The wake-up connect of the stop runs on the blocking pool.
- `stop_handle()` (`:346`) is a `WireStop` usable from sync or async code.
- Awaiting the task itself (`:360`) waits for `run` to return on its own, with `Err` if the server thread panicked.
- `wire::bind` subscribes through the synchronous client (`crates/cardo-runtime/src/wire.rs:194-197`). Call it during startup, before the server enters async code, or inside `spawn_blocking`, then hand the server to `spawn_wire`. The adapter's E2E does exactly that (`crates/cardo-runtime-tokio/tests/e2e.rs:467-469`).

**`join(owner)`** (`:371`) awaits `RuntimeOwner::join` without parking a worker.

**What it costs** (module doc, `:20-26`):
- **One OS thread per stream.** Each `SubscriptionStream`, including the live half of each `ResumeStream`, owns a pump thread (`pump`, `:258-274`) for as long as it lives. The thread has a 256 KiB stack (`PUMP_STACK`, `:49`). Hundreds of streams are hundreds of threads. If that matters at HRC's live-set size (A5, T-11426), a shared pump is the follow-up.
- **A dropped stream's thread lingers briefly.** The pump can't select on the runtime's queue, so on a quiet runtime it notices the drop within `PUMP_IDLE_CHECK` (250 ms, `:47`), or at its next send.
- **Each awaited reply holds a blocking-pool thread while it waits.** tokio's default bound is 512 threads. Past that, waits queue behind each other; nothing is refused.

Cursored subscriptions (S3) are not in the crate yet. They join it once they exist in the core (§9).

## 8. One SQLite build (A4, T-11410)

The full rule is `docs/cardo-sqlite.md`. In short:

- **cardo links one SQLite**: `rusqlite = { version = "0.39", features = ["bundled"] }` in the workspace `Cargo.toml`, which builds SQLite 3.51.3 with FTS5 and JSON1 compiled in. `cardo-agent` links it for its action journal (`SqliteActionStore`, `crates/cardo-agent/src/journal.rs:25`). `crates/cardo-agent/tests/sqlite_features.rs` fails `just check` if a bump loses FTS5 or JSON1.
- **The product declares the same line** and nothing that links another SQLite. Foundry does (`Cargo.toml:21-22`). `libsqlite3-sys` declares `links = "sqlite3"`, so a drifted version fails to resolve at build time.
- **SQLite compile-time options change only in cardo.** A product may add `rusqlite` features that only add Rust API. Foundry adds `hooks` (`crates/foundry-domain/Cargo.toml`).
- **Bump in one window**: cardo first, then each product moves its cardo `rev` (§1) and its `rusqlite` line in the same change.
- **Check** with `cargo tree -i libsqlite3-sys` in the product: exactly one `libsqlite3-sys v0.37.x`.
- **Readers outside the daemon** bring their own SQLite (§4). Check that they support a feature before the store depends on it.

## 9. Implementing `LedgerSource` over a product table (S1, S2)

A cursored subscription (§9.9) reads a durable ledger through `cardo_store::ledger::LedgerSource`. The product implements the trait over its own event table, and cardo never owns that table. The contract is spec 1 §2 (`docs/cardo-subscriptions-v1.md`, r3.1, invariants 1–9). The worked example is cardo's reference ledger, S2, in `crates/cardo-store/src/ledger/reference.rs`. Its `LedgerReader` implementation of the trait (`reference.rs:282-393`) is the template to copy. Paths in this section are relative to `crates/cardo-store/src/`.

### 9.1 The trait

`LedgerSource` (`ledger/mod.rs:65-81`) is `Send + Sync`:
- `source()`: the stable name that consumer cursors (C3) key on. Never rename it.
- `incarnation()`, `head()` and `floor()`.
- `read_after(after, filter, limit) -> ReadBatch`.
- `wake() -> Wake`.
- `fence_database() -> Option<PathBuf>`.

A batch is a `ReadBatch` (`ledger/mod.rs:36-46`): `incarnation`, `floor`, seq-ascending `rows` of `LedgerRow` (`:25-32`), and `scanned_through`. Errors are `SourceError` (`:85-92`):
- `Unavailable`: the subscription retries with backoff.
- `Filter`: a filter the source doesn't define.
- `Store`: a `cardo_store::Error` such as `schema_behind`.

`From` converts `rusqlite::Error` and `cardo_store::Error` into it (`:123-133`).

The invariants, as `ledger/mod.rs:50-64` restates them:
1. seq strictly increases in commit order, is never reused, and is not dense;
2. one read answers from one snapshot;
3. the batch covers its scanned range, with no backfill;
4. the floor is exclusive and never moves backwards;
5. head is the highest seq ever allocated and never moves backwards;
6. only a payload changes;
7. the incarnation changes only on replace;
8. the filter is opaque JSON compared for equality;
9. `fence_database` names the file whose cursors the deletes honour.

### 9.2 The table, and one snapshot per call

S2's schema is spec 1 §2.4:
- a rows table with `seq INTEGER PRIMARY KEY AUTOINCREMENT`, `kind`, `identity` (JSON object) and `payload` (JSON), indexed by `(ledger, seq)`;
- a ledgers table that holds each ledger's `incarnation` and `floor`.

A product table needs the same facts, not the same names. HRC's `hrc_events` has `hrcSeq` and `ledger_incarnation_id`, and its floor is `retentionFloorSeq`. Use `AUTOINCREMENT`, not a plain rowid: a plain rowid can reuse the seq of a deleted newest row, which breaks invariants 1 and 5.

Every call reads in one deferred read transaction on the source's own read connection. That gives invariant 2: `incarnation`, `floor`, `head`, `rows` and `scanned_through` all describe one snapshot. S2 does this in `LedgerReader::read` (`reference.rs:211-235`). After a SQLite error it drops the connection and reconnects on the next call (`:231-233`). `read_after` reads the incarnation, floor, head and rows inside that one transaction (`:309-381`).

### 9.3 `head` from `sqlite_sequence`

`head` is the table's `sqlite_sequence` value, not `max(seq)` (`reference.rs:248-257`; S2 reads `name = 'cardo_ledger_rows'`). `max(seq)` drops when the newest rows are deleted, which invariant 5 forbids. `sqlite_sequence` keeps the highest seq ever allocated. HRC already reads `currentSeq` this way. An empty table has no `sqlite_sequence` row, and its head is 0.

### 9.4 `scanned_through`: the coverage the cursor may move to

`scanned_through` is how a sparse filter makes progress over holes and filtered-out rows without re-reading them. A subscription may advance its cursor there even when the batch has no rows. That is only safe if invariant 3 holds: every matching row with `after < seq <= scanned_through` is in `rows`, and no row at or below it can appear later.

S2 asks for `limit + 1` rows (`reference.rs:319-320`):
- if the batch is truncated, `scanned_through` is the last returned row's seq;
- if not, it is the snapshot's `head` (`:361-367`).

A SQLite `AUTOINCREMENT` table read in one read transaction meets invariant 3, because one writer allocates and commits seqs (spec 1 §2.1). A source that can't promise no backfill sets `scanned_through` to the last returned row's seq.

The kit's two red modes are the two classic wrong answers (`reference.rs:368-373`):
- `dense_scan`: `after + rows.len()`, which assumes dense seqs;
- `overscan`: `head` on a truncated batch, which skips the rows the limit cut off.

### 9.5 An exclusive floor, moved in the deleting transaction

Rows at or below `floor` may be gone (invariant 4). A cursor at or above the floor, with a matching incarnation, can resume.

- **The fence is read inside the delete's own write transaction, and the floor moves there too.** The fence is the lowest must-see consumer cursor (`cursors::min_consumer_cursor`, `cursors.rs:279`). `retention::fenced_bound(tx, source, incarnation, wanted)` (`retention.rs:32`) returns `min(wanted, fence)`, read in the transaction that deletes. A bound computed in one transaction and used in another is a fence violation (spec 1 §6).
- **Pruning.** `retention::delete_chunked` (`retention.rs:55`) runs the product's closure in successive `BEGIN IMMEDIATE` transactions. S2's prune (`reference.rs:113-145`) reads the incarnation and `fenced_bound` inside each chunk, deletes at most `chunk` rows at or below the bound, and sets `floor = MAX(floor, highest deleted)` in that same transaction (`:139-142`). `floor()` is then accurate after every chunk, and `MAX` keeps it from moving backwards.
- **An interior delete** above the floor checks the fence in its own transaction too, and refuses `fenced` (`Error::Fenced`) above it (`reference.rs:79-96`).
- **A payload compaction** changes `payload` only (`reference.rs:98-106`).
- **A replace** mints a new incarnation, deletes every row and resets the floor to 0 (`reference.rs:147-160`). It is the only way the floor goes down.

HRC's delete paths call `fenced_bound` the same way (spec 1 §6).

### 9.6 `fence_database`, and `None` for read-only readers

Invariant 9: `fence_database()` names the database file whose C3 rows the source's deletes honour.
- **A source with delete authority returns its own file.** S2 returns its connection's path (`reference.rs:170-174`, `:390-392`).
- **That file must hold cardo-store's tables.** The product runs `cardo_store::schema()` (`schema.rs:114`) with its own migrations runner, in its own file (spec 1 §1). S2's tests do it in `open` (`crates/cardo-store/tests/ledger.rs:28-34`).
- **A must-see consumer's cursor row lives there**, so the delete transaction can read it (spec 1 §3).
- **`None` means the source has no delete authority that honours a fence.** A read-only reader of another product's store, such as HRC's stage-1 shadow projector, returns `None` (§9.8). It admits no must-see consumers: a must-see subscription refuses `must_see_cross_database` (spec 1 §3, §9). Its consumers are cursored but not must-see, and they accept a `below_floor` reset when the owner prunes past them.

### 9.7 `Wake`, and hooking it to a post-commit hub

`Wake` (`ledger/mod.rs:135-183`) carries the hint "rows through this seq are committed". It is a capacity-1 channel that holds only the latest value. A missed, coalesced or duplicated wake costs latency and never an event, because every row is still read through `read_after`.

- **A source with no push returns `Wake::never()`** (`:161-167`). The subscription's poll interval carries it (spec 1 §5.4).
- **A source with push** creates `Wake::pair()` (`:144-159`) for each `wake()` call. It keeps the `Waker` and calls `Waker::notify(seq)` (`:192-212`) after each commit. `notify` keeps the higher of a waiting and a new value, so a coalesced wake never goes backwards. It returns `false` once the `Wake` is dropped; prune those wakers.
- **Announce only after `COMMIT` returns, and never a decreasing seq** (F4). S2's `LedgerHub` is the pattern:
  - `hub.transact(&mut conn, |tx| ...)` runs a `BEGIN IMMEDIATE` transaction (`reference.rs:431-456`);
  - each `Ledger::append` inside it records its seq (`:52-77`, `:560-566`);
  - after the commit, the hub confirms which of those seqs exist (a rolled-back append left none) and notifies each ledger's highest (`:465-487`);
  - the hub never announces a seq at or below one it already announced (`:489-501`).
  - `LedgerReader::announced_by(&hub)` (`:204-209`) wires a reader's wakes to the hub.
  - An append outside `transact` is never announced, and the poll covers it.
- **A product that has its own post-commit hub** (HRC's `lifecycle-append-hub.ts`) keeps the wakers in its source and calls `notify` from that hub's post-commit callback. It doesn't need `LedgerHub`.

### 9.8 A read-only source over another process's store (B7)

The shadow projector's source reads `hrc_events` from HRC's `state.sqlite`. It never writes there.

- **Open with `cardo_store::foreign::open_readonly(state_root, relative, opts)`** (`foreign.rs:161-194`), under §4's rules for readers outside the daemon. The rules are:
  - name the file under the state root;
  - never create a file;
  - keep reads short;
  - use `Isolation::Test` in tests.
- **Answer every trait call inside one `ReadOnlyStore::read(|tx| ...)`** (`foreign.rs:196-226`). It is one deferred read transaction, which gives invariant 2. It takes `&mut self`, so the source holds the store in a `Mutex`.
- **Copy rows out inside the closure**, and decode JSON after it returns. `max_read` (250 ms by default) bounds the read, so set `limit` to fit it.
- **Map errors with retries in mind.** `read_overrun` and SQLite busy errors are transient, so map them to `SourceError::Unavailable`, which the subscription retries with backoff. Any other `ForeignError` converts to `cardo_store::Error` (`Error::Foreign`, keeping its code), and from there to `SourceError::Store`.
- **`head`** is read from `sqlite_sequence` (§9.3). A read-only connection can read it.
- **`floor`** is the owner's own floor. For HRC that is `retentionFloorSeq`.
- **`fence_database()` returns `None`** (§9.6).
- **`wake()`** is `Wake::never()`, or a `Wake::pair()` that the product feeds from the owner's change feed. For HRC that is `GET /v1/events/bounded-stream?follow=true&ledgerIncarnationId=…&afterSeq=…`, the stream HRC's projector follows (mable, EN-32380). A follow line is only a hint, so a dropped connection costs latency and never an event.

### 9.9 Prove it with the conformance kit

A product runs `cardo_store::ledger::conformance::run(make)` (`ledger/conformance.rs:44-54`) against its own source, in its own tests. `make` returns a fresh, empty source and a `Mutator` (`:19-42`) that writes to it. Each call commits before it returns:
- `append`, `delete`, `compact`, `prune_through` (which moves the floor) and `replace`;
- `hole()`: allocate at least one seq that never becomes a row of this source;
- `filter(kinds)`: build the source's filter for those kinds, or for every row.

S2's mutator is `crates/cardo-store/tests/ledger.rs:59-122`. Its `hole()` appends to a sibling ledger that shares the sequence. Its kit run is `:124-143`.

The kit drives a scripted history with interior holes, deletes at the head, compaction, pruning and a replaced incarnation, plus a leg that reads while another thread appends. It asserts **invariants 1–7** after every step, and panics with `S1 invariant <n> (<name>)` on a violation. A failed mutation or read panics with `S1 kit setup`, which is never an invariant's verdict (`conformance.rs:1-11`).

The kit doesn't check **8 (filter) or 9 (fence database)**. The product tests those itself:
- an unknown filter key answers `SourceError::Filter`, as S2's `kinds` does (`reference.rs:259-280`);
- `fence_database` is the file whose delete paths call `fenced_bound`.

For a read-only source (§9.8), the `Mutator` writes through its own writable connection to a fixture file under the temp directory. The source opens that file with `open_readonly` and `OpenOptions::test()`.

**Subscribing.** The S3 driver itself, `subscribe_*` with batches, DB-only and external effect modes and resets, is build 1c (T-11414, spec 1 §5). It is in flight and not yet at HEAD.

## 10. Projections: `ingest_only`, live sets, resync and `bootstrapping` (projections v1 §2.1, §4, §5)

A projection of another store, such as HRC's `hrc` document, is a rebuildable document that only ingest writes. Five declarations make it one (wire v2 §13 has the wire shapes):

- **Open it `ingest_only`.** `{"durability": {"mode": "none"}, "rebuildable": true, "ingest_only": true}`. Every write but its ingest runs is refused `projection_read_only`. A mirrored fact changes through the owner's own op (an HRC op calls HRC's API), and comes back through ingest.
- **Declare `reports_catch_up: true` on the ingest operation.** `LedgerIngest` answers `caught_up` for you. Then the document carries `bootstrapping`, true until every binding has caught up since its attach or reset, on `document.query` and `resync`, and each change is a `document.bootstrapping` event.
- **Declare `live_until` on observation types whose membership ends with time** (HRC's 24 h activity window), naming a nullable string domain attribute, and have the projector set it on every upsert: an RFC 3339 time, or `null` while live. Bootstrap only the live set. The runtime removes what has expired in the same commit as the upserts, turns an expired upsert into a remove, and commits a sweep on its own when the earliest time passes. Inject a fixed clock with `CoreAdapter::with_clock` to test it.
- **Attach with `resync_every_ms` when the source deletes above the floor** (HRC's interior prunes; HRC uses 10 min). A pass re-reads the projection with the same paged `bootstrap` and removes what it no longer finds, so a key whose only event was deleted unread is fixed within one interval. Every page must be a fresh read at call time; never hold a snapshot across pages.
- **Print the ready line after the bind** (§3), not after the bootstrap.

**Node ids are scoped to one host incarnation** (projections v1 §5). A rebuild mints them again, so after a restart the same id can name a different node. A consumer that persists a reference across incarnations keys it on the type's declared `natural_key` and re-resolves after an incarnation change: a changed `host_incarnation`, or any reconnect where it did not record the incarnation the id was read in.


### Structured log destinations

`cardo_host::configure_slow_runs(wall, cpu, Some(sink))` routes runtime slow-run
and wire-request JSON objects into the host's log destination.
`cardo_host::configure_effect_log_sink(Some(sink))` independently routes
cardo-agent's effect-wire request and stream JSON objects. Both sink types are
`Arc<dyn Fn(serde_json::Value) + Send + Sync>`. Configure them before serving;
the callback runs outside the configuration lock. The effect setter is also
available directly from `cardo_agent`, which does not depend on the runtime.
Its default writes the same JSON line to stderr; passing `None` restores that
default. Hosts that expose both listeners configure both sinks.
