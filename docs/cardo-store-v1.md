# Cardo store v1

## 1. Managed database

`App::store(Migrations)` opens `<root>/state/<kernel>/<instance>.db`, using
`default` for the unnamed instance and the workspace's pinned bundled SQLite.
The instance lock precedes this open. WAL, full synchronous writes, foreign
keys and a bounded busy timeout apply. `Store::open` applies cardo-store's schema
before the product component. A migration failure or a file ahead of this
binary refuses startup with the database path and a fix line. Startup opens
the store for explicitly configured migrations or a statically declared
keyed operation. Module ledger validation and keys claimed by operations
enabled later use the shared lazy opener described below.

Services receive `Context::store`; unfenced handlers receive `Call::store`;
graph handlers receive `GraphView::store`. `Store::read` opens a read-only
connection. `Store::write` runs one immediate transaction through `LedgerHub`,
announcing ledger rows after commit. Store and graph commits are separate.
A managed write attempt marks the current call before entering product code.
Handler-handle clones share that marker even when moved to another thread.
The owner retains it with the live command across parked work and restores it
when the command resumes; interleaved calls cannot erase it.
A graph-handler or rules panic after that mark has `effect: unknown` and keeps
its key uncertain. A declared-write handler panic or output-schema failure
also has unknown effect, even before a managed write attempt
([lattice §9.1](cardo-lattice-v1.md#91-what-run-does-so-that-no-kernel-writes-it)).
This implementation tracks writes; it does not roll back
previously committed store transactions when a handler later panics. A callback
that itself panics before its store transaction commits rolls back that
transaction; the write mark is deliberately conservative. Unfenced panics
always have unknown effect. Product-owned databases are outside this mechanism.

The transaction exposes cursors, intents, timers and reference ledger primitives
on the same database. `Store::ledger` creates a reference ledger reader with the
shared post-commit hub. `Store::subscriptions` supplies the shared registry;
`Store::subscribe_db` and `Store::subscribe_external` open and bind their
driver connections and registry; subscriptions retain their existing cursor
contract. The owner exposes that registry in subscription discovery/status. `Store::tick`
runs a timer scheduler against the managed writer using the caller's clock.
`Store::timers` starts the optional driver with a bound connection.
Callbacks must not recursively acquire this writer or call their own kernel.

## 2. Numbered migrations

`Migrations` declares a static component and migrations numbered consecutively
from 1. `cardo_migrations` records component, version, name and application time.
`Migrations::migrate(Apply)` checks the ledger is a prefix with matching names.
An unknown higher version, a gap or divergent name refuses. SQL migrations run
in consecutive batches under `BEGIN IMMEDIATE`; a failed batch rolls back its
schema and ledger changes together. Previously committed batches remain.
A rebuild runs alone with foreign keys disabled outside the transaction and
checks `foreign_key_check` before commit, restoring the pragma afterwards.
`HoldBack` and `check_reader` write nothing, even when the ledger is absent.
Concurrent migrators recheck the prefix under the write lock.

## 3. Durable call keys

Owner and unfenced operations use one `cardo_idempotency` table, keyed by
operation scope and caller key. One shared `(scope, key)` remains one identity;
request contents are not compared. A claim and attempt commit before dispatch.
A successful outcome is stored before answering. Repeats return it without
dispatch, even across restart. A live claim refuses `idempotency_in_flight`.
Wire calls reserve one persisted row signature database-wide across every scope,
including scopes without a registered wire operation: all three origin columns
(`source`, `incarnation`, `seq`) are `NULL`, and `correlation` carries both JSON
boolean `cardo_call: true` and a JSON string `command` (matched consistently
with SQLite `json_type` for `true` and `text`, never numeric `1`). A marker
alone is insufficient, and a ledger-origin row never matches, even with both
fields. Startup recovery, wire-specific horizon pruning, call replay, settlement
(with matching `command`), and the `forget_call_rows` redproof break each
require that complete wire signature. At startup, unfinished wire-call rows
become uncertain; repeats refuse `idempotency_uncertain` and never dispatch.
Subscription intents carry a ledger origin and keep their own recovery policy
([subscriptions §5.5](cardo-subscriptions-v1.md#55-external-mode)). When a
foreign row in any state occupies `(scope, key)`, `claim_call` checks ownership
inside its immediate transaction before consuming a key-only claim and returns
`Uncertain` without dispatch, mutation or result replay, even if the foreign
result decodes as a wire outcome; `settle_call` on a foreign row is a no-op.
Raw non-ledger C4 callers must leave the `(cardo_call: true, command: <string>)`
pair reserved in every scope, including when patching `correlation`; pre-existing
raw non-ledger rows carrying the complete pair are indistinguishable from wire
rows and retain wire recovery behavior without backfill or historical rewrite.
Refusals that landed nothing release the key; unknown effects retain it. Done
wire rows expire after the declared horizon, measured from settlement using
database time and pruned only for wire-signature rows; open and uncertain rows
never expire.
Operations enabled later use the same shared lazy opener. With no eager
store configuration, the database opens on the first module ledger
validation or durable key claim. Parts composers
may supply `Openings::managed_store`. A custom owner router passes
`OwnerControl::idempotency_keys()` into each owner's `RuntimeOwner::start_with_keys`;
this retains the router's ownership of owner construction. Storage
failure on claim fails closed as uncertain, and failure persisting settlement
panics rather than silently dropping a key. Products must not alter call rows.

## 4. Durable timers

`timers::schedule` upserts `(kind,key)`, due time, payload and a new revision.
Scheduling inside a transaction commits with the state it describes. Cancel
removes that key. A `Scheduler` registers timer kinds and periodic task names;
registrations are code and are repeated at every startup. Rows and periodic
status persist. `Store::tick` or `timers::Driver` drives the registered scheduler.
Overdue rows fire once on the first tick after restart. Each fire has its own
immediate transaction: handler database effects and removal or rearm commit
together. A crash before commit leaves both uncommitted and the row retries.
A handler error rolls effects back, records the attempt/error and retries after
the scheduler's retry delay. A handler that reschedules its own key wins through
the revision check. Periodic tasks keep interval, next due, run/failure counts
and last error durably; errors retry at the next interval. External side effects
are outside the transaction and need their own idempotency.

Code: `cardo-store::managed::Store`, `migrate::Migrations`, `timers::Scheduler`,
`cardo-runtime::keys::Keys`, `cardo-app::App::store`.

## 5. Module ledgers

`ledgers/*.json` declares `{name, row}`. Names carry the module prefix;
row fields have descriptions and use the core schema checker. Declaring one
lazily opens the same managed store as idempotency, with one shared opener.
`cardo_ledger_schemas` retains each accepted row schema; only adding optional
fields is compatible. Removing and loading a declaration again checks that
persisted schema. Renaming a ledger starts a new ledger; old rows stay saved.

Python module handlers use `ctx.ledger(NAME)` and a program's main loop uses
`program.ledger(NAME)`. Both return a ledger with `append(row)` and
`read(after=CURSOR, limit=N)`. The private instance endpoint checks each appended row
with `cardo_core::schema::Schema` before `Store::write` appends through the
reference `Ledger`. Concurrent Python processes use this same pinned SQLite
writer and its immediate transactions; no Python SQLite writer is added.
Appends return `{incarnation, seq}`. Reads return `{rows: [{cursor, row}], cursor}`;
the cursor is exclusive and includes the ledger incarnation. Limits are 1–10000.
An out-of-range cursor or a different incarnation refuses `lag`.
The kernel registers each active ledger as a source for follow and clients.
Unload removes that declaration, answering `source_unknown` to new follows,
without deleting rows or changing the incarnation. Load registers it again.
A short module graph handler receives no ledger access. An unfenced handler,
long operation or program can append separately from a graph commit.

Code: `cardo-app::dir::ledger::Ledgers`, `cardo.ledgers.Ledger`,
`cardo-runtime::ledger::LedgerSources`, `cardo-store::schema::schema`.

The `directory-ledgers` conformance leg (`conformance/ledger_suite.py`) uses
real module handlers, long-call processes, programs and ledger follow.
Its redproof modes are `CARDO_RUNTIME_BREAK=ledger_invalid_row` (append a row
that fails its schema) and `ledger_repeat_cursor` (repeat a resumed row).
Both must fail their named schema/resume assertion. `conformance/gate.py`
runs the green and red legs with the rest of `just conformance`.
