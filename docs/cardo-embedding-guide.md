# Embedding cardo in a product

cardo is the lattice Praesidium programs grow on (`docs/decisions.md`, first entry). Embedding is the opening for an app that has grown into Rust: this guide is how a product links cardo as a library and runs a kernel inside its own process. There is one embedding style, and this is it. The products to read are Foundry's kernel (`~/praesidium/foundry`, `crates/foundry-kernel` and `crates/foundry-domain`) and the praesidium kernel (`~/praesidium/praesidium-kernel`); inside this repo, `crates/cardo-ui/src/main.rs` is the shortest whole kernel.

Code references name a file and a symbol. Foundry paths are relative to `~/praesidium/foundry`, cardo paths to this repo. This guide owns the how-to; the specs it points at own the rules.

## 1. Pin cardo by git rev

A product depends on cardo through git, at one revision, never through a path. Foundry's workspace manifest (`Cargo.toml`, `[workspace.dependencies]`) has this form:

```toml
[workspace.dependencies]
# For local work against a cardo checkout, patch it on the command line:
#   cargo build --config 'patch."https://github.com/lherron/cardo".cardo-runtime.path="../cardo/crates/cardo-runtime"' ...
cardo-agent = { git = "https://github.com/lherron/cardo", rev = "<sha>" }
cardo-agent-contracts = { git = "https://github.com/lherron/cardo", rev = "<sha>" }
cardo-core = { git = "https://github.com/lherron/cardo", rev = "<sha>" }
cardo-execution = { git = "https://github.com/lherron/cardo", rev = "<sha>" }
cardo-host = { git = "https://github.com/lherron/cardo", rev = "<sha>" }
cardo-runtime = { git = "https://github.com/lherron/cardo", rev = "<sha>" }
```

Rules:
- **Every cardo crate names the same `rev`.** The crates share types (`cardo-runtime` re-uses `cardo-core`'s `Graph`, `Refusal` and declarations). Two revs give two copies of `cardo-core`, and the types don't unify.
- **The rev is reachable from a branch pushed to `github.com/lherron/cardo`.** `Cargo.lock` records the full sha, so a build is reproducible from the lock.
- **Bump deliberately.** Change every `rev` in one commit, rebuild, and run the product's own acceptance. For foundry that includes `just wire-conformance`, which runs cardo's wire suite against the kernel.
- **Local work patches on the command line**, as the comment above shows. A committed `path =` dependency is never the pin.
- **Declare the dependencies in the workspace, and inherit them in the crates** (`dep.workspace = true`; foundry `crates/foundry-kernel/Cargo.toml`).

## 2. Which crates to compose

| Crate | What a product takes from it | Linked by |
|---|---|---|
| `cardo-core` | The `Rules` trait, `Graph`, `CoreEdit` and `decode_core_edit` (`crates/cardo-core/src/graph.rs`), `Refusal` (`lib.rs`), `Context`, `Format`. The declarations in `registry.rs`: `ProviderDeclarations`, `OperationDeclaration`, `OperationFences`, `OperationEffect`, node type and family declarations, `Schema`. | Foundry, praesidium-kernel |
| `cardo-runtime` | `CoreAdapter`, `OperationBinding` and `OperationResult` (`core_adapter`, `operation`); `RuntimeOwner`, `KernelClient`, `RuntimeConfig` and the request types (`service`); the wire server (`wire`). | Foundry, praesidium-kernel |
| `cardo-host` | The standard owner composition: `NoWork`, `Idle`, `RuntimeConfig::host_default()`, `send`/`expect_ok`, `SingleInstance`, `ready_line`, and `Shutdown` with `run` for ordered teardown (§3). No supervisor, no programs, no tokio. | Foundry, praesidium-kernel |
| `cardo-store` | Primitives over the product's own SQLite connection: `migrate` and `schema()`, `cursors`, `idempotency`, `retention`, `timers`, the `ledger` trait, reference ledger and conformance kit (§9), cursored subscriptions (`subscribe`), and the read-only open for a store the process does not own (`foreign`, §9.8). Rules: `docs/cardo-subscriptions-v1.md`. | praesidium-kernel |
| `cardo-execution` | `WorkerConfiguration`, but only if the product runs programs (Python providers, ingest sources). | Foundry, praesidium-kernel |
| `cardo-runtime-tokio` | `AsyncKernelClient`, `SubscriptionStream`, `ResumeStream`, `spawn_wire` and `WireTask`, and `AsyncCursoredHandle`, for a product built on tokio (§7). | neither |
| `cardo-agent`, `cardo-agent-contracts` | The durable effect wire for agent tools: `HostExecutor` and `start_host_service` (`crates/cardo-agent/src/lib.rs`), `cardo_agent::wire::bind` (`wire.rs`). Only if the product serves agent tools with durable outcomes (`docs/cardo-agent-v1.md`). | Foundry (`crates/foundry-kernel/src/agent.rs`), praesidium-kernel |

The rest of the workspace is not for linking. `cardo-proof` is the reference host and the conformance target, `cardo-ui` is Loggia's UI kernel, and `nonvisual-domain` and `ui-domain` are reference apps. Copy `nonvisual-domain`'s shape for a new app crate, and compose the kernel from `cardo-host` the way `cardo-ui` does (`crates/cardo-ui/src/main.rs`); `cardo-proof`'s `start_runtime_with` (`crates/cardo-proof/src/main.rs`) and `serve` (`serve.rs`) show the same with workers, ingest and ledger sources.

Foundry splits its code into an app crate (rules, declarations, handlers and store) and a binary crate (composition, process shape and threads). The split keeps the app testable without a socket. The praesidium kernel uses the same split.

## 3. Composing the kernel

The order matters. Steps 1–8 are the kernel; the process shape around them is `cardo-host` (`crates/cardo-host/src/lib.rs`), below. `crates/cardo-ui/src/main.rs` is the shortest whole example.

1. **Open the product store first**, and share it as `Arc<Mutex<Store>>`. The handlers and the product's own threads both hold it (§4).
2. **Build the adapter**: `CoreAdapter::<D>::new(domain_factory, decode_edits, call_timeout)`, then `.with_format(Format::new(name, version))` (`crates/cardo-runtime/src/core_adapter.rs`).
3. **Bind the Rust operations** with `CoreAdapter::bind`. A duplicate name is refused `duplicate_operation`. Treat that as a build defect and exit.
4. **Optional hooks**: `CoreAdapter::attacher` for `resource.attach`; `worker` and `source_worker` for program providers.
   - **Which providers need a worker.** A provider needs one iff it declares at least one operation with no Rust handler under that provider. The worker is either a process configuration (`CoreAdapter::worker`) or an in-process factory (`CoreAdapter::in_process_worker`); registering one for a provider replaces the other. With neither, `registry.enable` and `registry.reload` refuse `worker_configuration_missing`.
   - **Lifecycle.** `registry.enable` starts the provider's worker. `registry.reload` starts a new one and retires the old; `registry.disable` retires it. Retiring a program kills the child at once, even mid-call, and reaps it on a separate thread, so the owner never waits. An in-process worker can't be killed: its thread waits the call out (`CoreAdapter::retire_worker`).
   - **One worker per provider** serializes that provider's program and ingest calls across graphs. A commit on another graph that needs no program work still proceeds.
5. **Start the owner**: `RuntimeOwner::start(adapter, executor, lifecycle, config)` (`crates/cardo-runtime/src/service/mod.rs`).
   - **The executor and lifecycle.** `CoreAdapter` starts its own worker calls through `DispatchAdapter::start_work` and never uses the executor, so a product passes `cardo_host::NoWork`, a `WorkExecutor` that refuses, and `cardo_host::Idle`, a trivial `LifecycleParticipant`. The external `WorkExecutor` path is for other adapters; arris uses it (`ArrisSessionAdapter`, `ArrisWorkExecutor` in `~/praesidium/arris/codex-prototype/crates/arris-agent-arris`).
   - **The config.** `RuntimeConfig` (`service/contracts.rs`) sets the queue capacities and the wire ring; `RuntimeConfig::host_default()` (`cardo_host::HostDefault`) is the set cardo-ui and cardo-proof use, so a product writes only the fields it changes. `control_poll_millis` (1000 ms in `host_default()`) is the longest the owner goes without polling the adapter, even under continuous traffic; the owner otherwise sleeps until the adapter's `DispatchAdapter::next_deadline` or an `OwnerWaker` signal.
   - Keep the `RuntimeOwner` alive for the life of the process.
6. **Take a client and set up**: `owner.client(ClientRole::…)`, then `registry.enable` for each `ProviderDeclarations`, `document.open`, and `ingest.attach`.
   - **Commands.** Each is a `KernelCommand { operation, arguments, persistence, cause }` (`service/contracts.rs`) sent through `KernelClient::request`. `CoreAdapter` ignores `persistence`; pass `None`. `cause` is the product reason of wire v2 §12. `cardo_host::send` sends one unguarded command and returns `Result<Value, Failed>`; `cardo_host::expect_ok` is the setup form, which names the op on stderr and exits 1.
   - **Targets.** An in-process caller either sends a guarded request (`CommandRequest` with a `TargetFence`: `document_id`, `session_token`, `expected_revision`, `host_incarnation`) or passes `{"document_id": "...", "target": "current", ...operation fields}` in the arguments. A node-scoped `TargetFence` carries `reads` and no `expected_revision`; both together refuse `invalid_target`. The other refusals are `document_id_required`, `session_required`, `revision_required`, `target_required` and `cross_document_batch`, when the argument's `document_id` differs from the fence's (`CoreAdapter::target`).
   - **Receipts.** A committed command's receipt travels in `CorrelatedReply.receipt`, captured by the owner before it publishes the terminal reply. Wire replies use that value, so receipt delivery does not depend on a lossy live subscription (§6).
   - **Cancel.** `KernelClient::cancel` interrupts an active program call after admission by killing the child. The batch is discarded without a receipt.
7. **Subscribe before serving**, if a product thread follows the kernel's changes, so no commit after start is missed (§6).
8. **Bind and serve the wire**: `wire::bind(client, socket)` (`crates/cardo-runtime/src/wire.rs`), then `.with_current(...)` (§5.2), then `cardo_host::run(server, owner, triggers, watchdog)`. `run` serves on its own thread until a trigger fires, then stops the wire (`WireStop`), which removes the socket, then shuts down and joins the owner. Past `watchdog` (10 s in cardo-ui and cardo-proof) it exits 1 with the reason on stderr. A product that drives the wire itself still has `WireServer::run` and `WireServer::stop_handle`.

The process shape around those steps:

- **One instance per socket.** `SingleInstance::acquire(socket)` takes an exclusive lock beside the socket before the bind and holds it for the life of the process. When another instance holds it, `LockError::exit_code()` is `EXIT_LOCKED` (75). `wire::bind` replaces whatever file sits at the socket path; the lock is what makes that file stale rather than a live instance's.
- **Install the triggers before the ready line.** `Shutdown::on_signal()` installs the SIGTERM and SIGINT handlers when it is called, so a supervisor that signals as soon as it reads the ready line is still caught. `Shutdown::on_stdin_eof()` is opt-in, for a kernel that must never outlive the host holding its stdin. A host whose stdin is `/dev/null`, as Loggia's supervisor starts cardo-ui, must not use it.
- **The ready line.** `ready_line(socket, extra)` prints `{"pid", "socket", "status": "serving", …extra}` as one flushed JSON line. Loggia's `KernelSupervisor` reads the first stdout line and requires `status == "serving"`. It means accepting (`docs/cardo-projections-v1.md` §5, R1): print it after the bind, and never wait for a projection's bootstrap first, because a host supervisor's start timeout (Loggia's is 30 s) must not kill a kernel that is still rebuilding. A mount learns readiness from the graph's `bootstrapping` flag (§10), not from the process.

**Foundry serves a fleet from one owner** (`crates/foundry-kernel/src/main.rs`). `main` builds one adapter, starts one owner with `NoWork`, `Idle` and `host_default()`, enables the `foundry` provider and subscribes its watch and recovery threads. Each project is then opened by `Fleet::open`, on a command line read from stdin: it takes that project's `SingleInstance` lock, opens that project's `foundry.db`, opens the graph `observations:<project>`, and binds a wire server on that project's `kernel.sock` with its own `with_current` map, served on its own thread. Stdin EOF ends the process. Foundry prints its own `{"ready": …}` line rather than `ready_line`.

## 4. The product's SQLite beside the kernel

The product's database belongs to the product. cardo never opens it for writing, migrates it or takes a lock on it. The kernel's graphs sit beside it.

- **The product owns the connection, the schema and the pragmas.** Foundry's `Store::open` (`crates/foundry-domain/src/store.rs`) opens `foundry.db`, sets WAL and creates its tables. The `cardo-store` primitives (§2) are helpers over the product's own connection. They don't change who owns it.
- **The graph is a projection, and the store is the record.** Foundry opens each graph with `{"durability": {"mode": "none"}, "rebuildable": true}` (`Fleet::open`). It starts empty and is rebuilt by ingest on every start. Facts that must survive a restart live in the product's SQLite.
- **No transaction spans the store and a graph.** A handler that writes the store commits its own transaction and returns `OperationResult::read` (foundry `watch.set`, `crates/foundry-domain/src/bindings.rs`). The graph commit, if there is one, is separate. For a projection, only ingest writes the graph (`docs/cardo-projections-v1.md` §5).
- **Idempotency lives in the store's transaction.** Foundry records an `operation_key` receipt in the same transaction as the write, and a replay answers the stored result (`Store::keyed` in `store.rs`; the key is read by `operation_key` in `bindings.rs`). `cardo_store::idempotency` is the general form (`docs/cardo-subscriptions-v1.md` §4).
- **Sharing.** The handlers run on the owner thread; the product's other threads (foundry's watch matcher and agent host) use the same `Arc<Mutex<Store>>`. A panic in a handler ends the process: the owner runs under `fatal_on_panic` and exits `OWNER_PANIC_EXIT` (101) with the reason on stderr (`crates/cardo-runtime/src/service/`). Recovering a poisoned lock, as foundry's `bindings.rs` does, is therefore only for a panic on one of the product's own threads.
- **A handler blocks the owner.** Every command, on every graph, waits behind a running handler. Keep store transactions short in handlers, and move long work to a worker or a product thread.
- **Readers outside the daemon** open the store with `cardo_store::foreign::open_readonly` or follow its rules (§9.8; `docs/cardo-projections-v1.md` §6–§7).

## 5. Rust handlers, unfenced ops and `with_current`

### 5.1 Handlers

An `OperationBinding` (`crates/cardo-runtime/src/operation.rs`) carries a `name`, a `provider`, a `declaration` (`()` for `CoreAdapter`) and a boxed `handler`. With `CoreAdapter<D>`, the handler is:

```rust
Fn(&mut Graph<D>, &Context, serde_json::Value) -> Result<OperationResult<D::Edit>, Refusal> + Send
```

Foundry's helper and type aliases are at the top of `crates/foundry-domain/src/bindings.rs`.

- **Declare every handled op.** It must appear in a `ProviderDeclarations` the product enables, under the same provider as the handler; a handler whose provider differs from the declaration's owning provider refuses the call `provider_mismatch`. A declared op with no Rust handler routes to that provider's worker (§3 step 4). Foundry's declarations are `contribution()` in `crates/foundry-domain/src/declarations.rs`.
- **The result.** `OperationResult::read(value)` commits nothing. `OperationResult::write(value, edits)` stages `edits` on the receiver graph and commits them as one receipt (`crates/cardo-runtime/src/core_adapter.rs`). Foundry's `read_or_write` chooses between them by whether there are edits. The value is checked against the operation's declared output schema.
- **Arguments** arrive checked against the declared input schema, with the routing fields (`document_id`, `target`; §3 step 6) removed first.
- **Refuse with `Refusal::invalid(code, message)`** (`crates/cardo-core/src/lib.rs`).
- **A handler can't call its own kernel.** It runs on the owner, so a `KernelClient` request from inside one would wait on itself. Foundry's `providers.reload` handler sends on a channel instead, and a product thread issues `registry.reload`.

### 5.2 Unfenced product ops (`fences_on: none`)

Most product ops don't edit a graph: they read a projection, or write the product's store. Such an op is declared unfenced and addressed to the mount, not to a graph (the `fences_on` shape is wire v2 §1.1). Two settings make that work, and they must agree:

1. **The declaration**: `operation.fences = OperationFences::None` (`crates/cardo-core/src/registry.rs`). Discovery then reports `fences_on: "none"`, and tool generation and routers know to send no fence and no `document_id`.
2. **The wire map**: `WireServer::with_current(f)`, set between `bind` and `run` (`crates/cardo-runtime/src/wire.rs`). A Rust handler still needs a receiver graph. When a request carries no `args.target` and `f(op)` returns `Some(document_id)`, the server fills in `document_id` and `target: "current"` and submits the request in-process. A client-sent `"current"` is still refused `fence_required`, and a client-sent fence passes through untouched. Without the hook, the wire is exactly as `docs/cardo-wire-v1.md` states. The hook is a library option, not wire contract, so the conformance suite does not grade it; `crates/cardo-runtime/tests/wire.rs` does.

**Derive both from one list.** cardo checks neither setting against the other: the declaration is discovery metadata, and the map decides what the wire does. Foundry keeps one constant, `UNFENCED_OPERATIONS` (`crates/foundry-domain/src/lib.rs`), and reads it in both places (`declarations.rs`, and `Fleet::open` in `crates/foundry-kernel/src/main.rs`).

Choosing what to map:
- **Map an op only if it is safe without a client fence**: a read, or a write outside the graph. Mapping is the product's declaration of that; cardo doesn't police it.
- **A graph write at `"current"` is last-writer-wins.** Foundry does this only for rows that have one writer. One is the host's `seat.publish` upsert of a seat's own `work.seat` row (`seat_publish` in `bindings.rs`). A projection is written only by ingest, so a product op on a projection kernel reads the projection or writes the store, and never edits the projection.
- **Map to a graph that is open for as long as the wire serves.** The runtime refuses an unknown graph. Foundry maps each project's wire to that project's `observations:<project>`, opened before the bind.
- **`effect: read | write` is a separate declaration** (`OperationEffect`). A store write is `fences_on: none, effect: write`.

## 6. Subscriptions: the live class

`KernelClient::subscribe` (`crates/cardo-runtime/src/service/mod.rs`) is lossy. A subscriber that falls behind gets its queued changes, then exactly one `Observation::Lagged`, and then the subscription ends. Recover by calling `subscribe` again, which returns a snapshot and cursor from one owner message; `Subscription::resync` is a plain snapshot and does not re-arm a lagged subscription. Foundry's watch matcher and recovery supervisor both do this (`crates/foundry-kernel/src/watches.rs`, `recovery.rs`). Use it for steers and panes, where a skip is acceptable. This is the `live` class (`docs/cardo-subscriptions-v1.md` §7).

- **Two bounds per queue.** `RuntimeConfig.subscription_capacity` bounds each subscriber's queue in events and `subscription_bytes` in serialized event bytes (32 MiB in `host_default()`, `DEFAULT_SUBSCRIPTION_BYTES`). Admission uses the complete event line, serialized once per captured change. A failed admission, including one oversized change, lags the subscriber exactly as count overflow does. Receiving or dropping queued entries releases their bytes. The byte bound counts queued payloads only: not allocator overhead, snapshots, socket buffers or values a consumer keeps after receive.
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
- A panic in the core reaches the awaiting caller as the same panic. An owner panic has already ended the process (§4).

**`SubscriptionStream`** is a live subscription (§6) as a `Stream<Item = Observation>`.
- It yields changes in seq order. On overflow it yields exactly one `Lagged`, or `Closed` when the owner shuts down, and then the stream ends. Recover from a lag by subscribing again; `resync()` is a plain snapshot and does not re-arm an ended stream.
- `initial()` and `cursor()` give the starting snapshot and the seq of the last change yielded.
- The buffer between the pump and the stream holds one item. The runtime's own queue (`RuntimeConfig.subscription_capacity` and `subscription_bytes`) still decides when a slow consumer lags, exactly as for a synchronous reader.
- Dropping the stream unsubscribes and stops its pump thread.

**`ResumeStream`** is what `resume(after, documents)` returns as `Resumed::Replay`; `documents` limits the ring lanes consulted (wire v2 §3.6). It yields every ring line retained after `after` as `Resumption::Retained`, then live observations as `Resumption::Live`, from a subscription taken atomically with the ring read, so no line is missed or repeated. `Resumed::Lagged` means the ring no longer holds every line after `after`, and nothing was subscribed. `into_live()` drops the retained half.

**`spawn_wire(server)`** runs a `WireServer` on its own thread and returns a **`WireTask`**.
- `WireTask::stop().await` asks the server to stop, which closes every connection and joins its thread, then waits for `run` to return.
- `stop_handle()` is a `WireStop` usable from sync or async code.
- Awaiting the task itself waits for `run` to return on its own, with `Err` if the server thread panicked.
- `wire::bind` is synchronous. Call it during startup, before the server enters async code, or inside `spawn_blocking`, then hand the server to `spawn_wire`, as `crates/cardo-runtime-tokio/tests/e2e.rs` does.

**`AsyncCursoredHandle`** wraps a cursored subscription's `CursoredHandle` (§9.9). The subscription already runs on its own driver thread; the wrapper makes `status()` and `stop()` awaitable, and `blocking()` returns the synchronous handle.

**`join(owner)`** awaits `RuntimeOwner::join` without parking a worker.

**What it costs:**
- **One OS thread per stream.** Each `SubscriptionStream`, including the live half of each `ResumeStream`, owns a pump thread with a 256 KiB stack (`PUMP_STACK`) for as long as it lives. Hundreds of streams are hundreds of threads. A shared pump is not built.
- **Each awaited reply holds a blocking-pool thread while it waits.** tokio's default bound is 512 threads. Past that, waits queue behind each other; nothing is refused.

## 8. One SQLite build

cardo links exactly one SQLite: the copy that `rusqlite` builds from source with the `bundled` feature. Products that embed cardo (Foundry, the praesidium kernel) link that same copy. This section is the rule that keeps it that way.

### What the workspace pins

- `rusqlite = { version = "0.41", features = ["bundled"] }` in the workspace `Cargo.toml`. This resolves to `libsqlite3-sys` 0.39, which compiles **SQLite 3.54.1**.
- The `bundled` build always compiles in **FTS5**, **JSON1**, FTS3, R*Tree, STAT4 and the dbstat vtab (`libsqlite3-sys` `build.rs`, `bundled` arm). No extra feature or `cfg` is needed for FTS5 or JSON1; JSON1 is also built into every SQLite since 3.38.
- `crates/cardo-agent/tests/sqlite_features.rs` creates and queries an FTS5 table (`MATCH`, `bm25`, `snippet`) and uses JSON1 (`json_extract`, `->>`, `json_each`, `json_valid`). A bump that loses either one fails `just check`.

### The rule for an embedding product

1. **Declare `rusqlite` at cardo's version with `features = ["bundled"]`**, and nothing that links another SQLite: no `sqlite3-sys` or system-library build, no `libsqlite3-sys` at a different version, no `bundled-sqlcipher`. "cardo's version" is the version at the cardo rev the product pins.
2. **Change SQLite compile-time options only in cardo.** Cargo unifies features, so a product that turns on a `libsqlite3-sys` feature which changes the C build (`session`, `preupdate_hook`, `unlock_notify`, `sqlcipher`) changes the SQLite cardo runs on. Propose the feature in cardo's workspace and add it to the test above. `rusqlite` features that only add Rust API (`functions`, `vtab`, `serde_json`) are fine for a product to add.
3. **Bump in one window.** A `rusqlite` bump lands in cardo first; each embedding product moves its cardo rev and its `rusqlite` line in the same change. `libsqlite3-sys` declares `links = "sqlite3"`, so a product whose `rusqlite` line has drifted to another major fails to resolve. Drift shows up at build time, never at runtime.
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

A projection of another store is a rebuildable graph that only ingest writes. The rules are `docs/cardo-projections-v1.md` §2.1, §4 and §5, and the wire shapes are wire v2 §13. The praesidium kernel's `praesidium` graph is one (`~/praesidium/praesidium-kernel`). A product turns it on with:

- **`document.open` with `"rebuildable": true, "ingest_only": true`** and `"durability": {"mode": "none"}`. Every write but an ingest run is then refused `projection_read_only`. A mirrored fact changes through the owner's own API, and comes back through ingest.
- **`reports_catch_up: true` on the ingest operation's declaration.** The graph then carries `bootstrapping` until every feed has caught up. `LedgerIngest` answers `caught_up` for the product.
- **`live_until` on observation types whose membership ends with time**, naming a nullable string domain attribute; the projector sets it on every upsert to an RFC 3339 time, or `null` while live. Bootstrap only the live set. Inject a fixed clock with `CoreAdapter::with_clock` to test it.
- **`resync_every_ms` on `ingest.attach` when the source deletes above the floor** (the praesidium kernel's feeds use 600 000). Every page of a resync pass must be a fresh read at call time; never hold a snapshot across pages.
- **The ready line after the bind** (§3), not after the bootstrap.

**Node ids are scoped to one host incarnation** (projections §5). A consumer that persists a reference across incarnations keys it on the type's declared `natural_key` and re-resolves after an incarnation change.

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
