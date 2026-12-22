# Cardo store v1

The managed store is one SQLite database that cardo opens for a kernel. It holds the product's own tables beside cardo's durable call keys, timers, ledgers and subscription cursors. A kernel that never asks for it gets no database file.

| Code | Holds |
|---|---|
| `cardo_store::managed::Store` | the managed database (§1) |
| `cardo_store::migrate::Migrations` | numbered migrations (§2) |
| `cardo_runtime::keys::Keys` | durable call keys (§3) |
| `cardo_store::timers::{Scheduler, Driver}` | timers and periodic tasks (§4) |
| `cardo_app::dir::ledger::Ledgers`, `cardo.ledgers.Ledger` in Python | module ledgers (§5) |

The primitives also work on a connection the product opened itself, without a kernel. Consumer cursors, idempotency keys, retention and the reference ledger are described in [`cardo-subscriptions-v1.md`](cardo-subscriptions-v1.md).

## 1. Managed database

**Where and when it opens.** The database is `<root>/state/<kernel>/<instance>.db`, and `<instance>` is `default` for the unnamed instance. SQLite is the version bundled with the workspace. The kernel holds its instance lock before it opens the file. It opens the file at startup when the kernel calls `App::store(Migrations)`, or when an operation it declares at startup is keyed (§3). Otherwise the file opens on first need: when a module that declares a ledger is loaded, or when an operation that was enabled later claims a key. All users in one process share one opener and one `Store`.

**Settings.** The connection uses WAL, `synchronous=FULL`, foreign keys on, and a 5-second busy timeout.

**Schema.** `Store::open` applies cardo-store's own migrations first, then the product's. At startup, a failed migration or a file that is ahead of this binary refuses the start with `store_start_failed`. The refusal carries a fix line, and under `App::run` it names the database path.

**Who gets a handle.** A service gets it from `Context::store`, an unfenced handler from `Call::store`, and a graph handler from `GraphView::store`. Each returns an `Option`. It is `None` in a kernel that didn't open the database at startup, even if the file opens later. A product that composes the parts itself may supply an open store with `Openings::managed_store`.

| Call | What it does |
|---|---|
| `Store::read` | runs the callback on a separate read-only connection |
| `Store::write` | runs the callback in one `BEGIN IMMEDIATE` transaction, and announces appended ledger rows after the commit |
| `Store::ledger(name)` | opens a reference ledger and returns a reader that the store's hub wakes |
| `Store::subscribe_db`, `Store::subscribe_external` | start a cursored subscription on a connection of its own, listed in the shared registry |
| `Store::subscriptions` | the shared registry, which discovery and `subscriptions.status` report |
| `Store::tick` | runs a timer scheduler once, with the caller's clock (§4) |
| `Store::timers` | starts the timer driver thread on a connection of its own (§4) |

Inside `Store::write`, the transaction can use the cursor, idempotency, timer and ledger primitives on the same database. A callback must not call the same store's writer again or call its own kernel.

**A store commit and a graph commit are separate.** Nothing makes them atomic together. If a callback panics before its store transaction commits, that transaction rolls back. If a handler panics later, store transactions it already committed stay committed.

**A failure after a write attempt has an unknown effect.** `Store::write` marks the current call before it runs the callback. Every clone of the handler's handle shares the mark, on any thread. The mark stays with the call while the call is parked, and other calls can't clear it. The mark is set even if nothing is committed in the end. So:

- A call that refuses or panics after the mark, or whose rules do, answers `effect: unknown`, and its key stays uncertain (§3). A graph operation declared `effect: read` is the exception: it answers `effect: none`, and its key is released.
- A handler declared as a write has an unknown effect when it panics or its output fails its schema, with or without a mark ([lattice §9.1](cardo-lattice-v1.md#91-what-run-does-so-that-no-kernel-writes-it)).
- An unfenced handler's panic always has an unknown effect.

A database that the product opens itself is outside this accounting.

## 2. Numbered migrations

A product declares one `Migrations` set per component, numbered from 1 with no gaps. The table `cardo_migrations` records each applied migration's component, version, name and time, so several components share one file.

- `migrate(conn, Mode::Apply)` first checks that the recorded migrations are a prefix of the declared set, with the same names. It refuses a file with a version this binary doesn't know, a gap, or a different name.
- Consecutive SQL migrations run as one batch in a `BEGIN IMMEDIATE` transaction. If one fails, the batch's schema changes and its records roll back together. Batches that already committed stay.
- A `Step::Rebuild` runs alone, with foreign keys off for its transaction. It must pass `PRAGMA foreign_key_check` before it commits, and the pragma is restored afterwards.
- `Mode::HoldBack` applies nothing and reports what is pending. `check_reader` reports the applied and known versions. Neither writes anything, even when `cardo_migrations` doesn't exist yet.
- Two processes may migrate at once. Each checks the applied version again under the write lock and plans again if it moved.
- `migrate` needs a connection in autocommit.

## 3. Durable call keys

An operation that declares idempotency takes a key from its caller. Fenced and unfenced operations share one table, `cardo_idempotency`. A row is identified by `(scope, key)`, where the scope is the operation. cardo doesn't compare request contents: a reused key gets the first call's answer.

**Life of a key:**

1. The claim and the attempt commit before the handler runs.
2. A successful outcome is stored before the caller is answered. A repeat gets the stored outcome and the handler doesn't run again, even after a restart.
3. While the first call is running, a repeat refuses `idempotency_in_flight`.
4. A refusal that landed nothing releases the key. An unknown effect keeps it, and a repeat refuses `idempotency_uncertain` for good. No operation clears it: read back what the call changed, then use a new key if you call again.
5. At startup, a call that was still in flight becomes uncertain.
6. A stored outcome expires after the operation's declared horizon (default 3600 seconds), counted from settlement in the database's time. In-flight and uncertain rows never expire.

A refusal keeps its key only when the kernel knows of a possible effect: a write to this store (§1), a panic, a timeout, or `effect: unknown` in the refusal's details. A handler that changed something elsewhere, for example over HTTP, and then refuses must put `effect: unknown` in its details. Otherwise the key is released and a repeat runs the effect again.

If the store can't record a claim, the call refuses as uncertain and the handler doesn't run. If it can't record a settlement, the owner panics, because a silently lost key could run the effect twice.

**The reserved row signature.** The same table holds subscription intents ([subscriptions §5.5](cardo-subscriptions-v1.md#55-external-mode)) and any keys a product claims directly. A row belongs to a wire call when both of these hold:

- `source`, `incarnation` and `seq` are all `NULL`;
- `correlation` holds the JSON boolean `cardo_call: true` and a JSON string `command`.

A numeric `1` doesn't count as `true`, and one of the two fields alone is not enough. A row with a ledger origin is never a wire call, even with both fields. Startup recovery, expiry, replay and settlement touch only rows with the whole signature. Settlement also requires the same `command`.

The signature is reserved in every scope, including scopes that name no operation. A product that calls `cardo_store::idempotency` directly must never write that pair without a ledger origin, whether in `claim` or in `correlate`. cardo can't tell such a row from its own and will treat it as a wire call. A product must not change wire-call rows.

If a row that isn't a wire call already holds a call's `(scope, key)`, the call refuses as uncertain. The handler doesn't run, and the row isn't changed or replayed.

**Custom owner routers.** A router that builds its own owners passes `OwnerControl::idempotency_keys()` to `RuntimeOwner::start_with_keys` for each, so that all owners share this table.

## 4. Durable timers

A timer is a row in `cardo_timers`: `(kind, key)`, a due time, a payload and a revision. A periodic task is a row in `cardo_periodic`: a name, an interval and its record.

- `timers::schedule` arms `(kind, key)`, and replaces a timer already armed under it. Called inside a transaction, it commits with the state it belongs to. `timers::cancel` removes the timer.
- A `Scheduler` holds the handlers: `on_timer(kind, …)` and `periodic(name, interval, …)`. Rows are durable and handlers are not, so register them at every startup. A timer whose kind has no handler stays armed.
- `Store::tick` or a `timers::Driver` thread runs what is due. An overdue timer fires once, on the first tick after a restart, however late it is.
- Each fire is its own `BEGIN IMMEDIATE` transaction. The handler's database writes commit together with the row's removal or re-arm. A crash before the commit loses both, so the timer fires again.
- A handler error rolls back its writes, records the attempt and the error, and retries after `Scheduler::retry_after` (default 1 second).
- A handler that reschedules its own key wins: the fire removes or re-arms only the revision it fired. Use `schedule` alone for that. After `cancel` and then `schedule`, the revision starts again at 1, and the fire may remove the new timer.
- A new periodic task runs on the first tick, then one interval after each run. After a restart it keeps its record, and a changed interval takes effect. It records the next due time, run and failure counts, the last run, the last success and the last error. A failed run is retried at the next interval. `timers::status` reads these records.

An effect outside the database is not part of the transaction. Give it its own idempotency key.

## 5. Module ledgers

A module declares a ledger in `ledgers/*.json` as `{"name": …, "row": …}`. The name starts with the module's name, as in `notes.log`. `row` is a schema in the form that types use, and every field in it needs a description.

**Schema changes.** The table `cardo_ledger_schemas` keeps each ledger's accepted row schema. Adding an optional field is compatible. Any other change, even to a description, refuses the load with `ledger_schema_changed`, also when the declaration was removed and loaded again in between. A new name starts a new ledger, and the old rows stay.

**Access.** A Python handler calls `ctx.ledger(NAME)`, and a program's main loop calls `program.ledger(NAME)`. An unfenced handler, a long operation and a program can use a ledger. A short graph handler can't: a module that tries refuses at load with `ledger_in_write`. An append is never part of a graph commit.

| Call | Result |
|---|---|
| `append(row)` | `{incarnation, seq}`, the row's cursor. A row that fails the schema refuses `ledger_row_invalid`. |
| `read(after=CURSOR, limit=N)` | `{rows: [{cursor, row}], cursor}`. `after` is exclusive. `limit` is 1 to 10000, default 256. |

A cursor from another incarnation, below the ledger's floor, or above the highest seq in the database refuses `lag`. Python processes never open the database: each call goes to the kernel over a private local socket, and the kernel checks the row and writes it. Any number of processes may append at once.

**Followers.** Each active ledger is a ledger source on the wire, so a client can follow it and resume from its cursor ([wire v3 §13](cardo-wire-v3.md)). Unloading the module withdraws the source, and new follows answer `source_unknown`. The rows and the incarnation stay, and loading the module again brings the source back.

**Tests.** `conformance/store_suite.py` grades §3 and `conformance/ledger_suite.py` grades this section, against a real kernel. `just conformance` runs both, and then each of their breaks (`forget_call_rows`, `ledger_invalid_row`, `ledger_repeat_cursor`), which must fail the assertion they target.
