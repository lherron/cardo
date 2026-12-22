# cardo-agent v1: shared effect authority for agent tool calls

When an agent calls a tool, the effect may land and the answer may still get lost. `cardo-agent` stands between the caller and the effect. It decides whether the call may run, records each step in a durable journal, and after a crash says what is known about the effect. It never runs an effect a second time on its own.

Use it for tools that aren't operations of a cardo kernel. A kernel gets the same protection for its own operations from idempotency keys ([`cardo-lattice-v1.md`](cardo-lattice-v1.md) §3.12), and a new kernel should use those.

## 1. Scope and non-goals

There are two crates, and a product can use them without a kernel:

- `cardo-agent-contracts` holds the types and traits.
- `cardo-agent` holds the host executor, the journal, delegated execution, the event bus and the effect wire. Its `foundation_status()` reports `service_boundary: "arris-agent-host"`, a name kept from before the crate was part of cardo.

The words this document uses:

| Word | Meaning |
|---|---|
| **capability** | One tool, declared by a `CapabilityDescriptor`: its schemas, its effect kind, its size limits and how it can be reconciled. |
| **host** | The process that runs the executor and owns the journal. |
| **action** | One proposed call of a capability, with a durable record. |
| **admission** | The product's own rule, which answers proceed, refuse or defer (`Admission::decide`). |
| **route** | Who runs the effect. On the `host` route the host does. On the `delegated` route the caller does, with an authorization from the host. |
| **projection** | The form of the result that goes back to the caller. |

**The dependency rule.** `scripts/check_agent_boundary.py` enforces it, and `just check` runs the script:

- `cardo-core`, `cardo-execution` and `cardo-runtime` never depend on these crates, directly or transitively.
- Each agent crate has a closed list of direct dependencies. `cardo-agent-contracts` has `serde` and `serde_json`. `cardo-agent` has `cardo-agent-contracts`, `cardo-local`, `crossbeam-channel`, `rusqlite`, `serde`, `serde_json`, `sha2` and `uuid`.
- Neither crate reaches the kernel crates, a GUI crate, a model provider's crate or a product's crate, through its resolved graph or by naming one in source.

**Out of scope.** These crates don't run agents. An agent's lifecycle, turns, steering, permissions and model provider belong to the product, and so does the admission policy. The host does keep the turn and steering state of in-process callers, because it fences their calls on it. The crates have no feature flags.

## 3. The effect wire

A caller outside the host's process uses the effect wire. A caller inside it uses the Rust API and gets the same rules.

**One whole exchange.** The caller runs the effect itself, on the `delegated` route. `>` is a request and `<` is part of its answer. The host is `cardo-proof serve --agent-socket agent.sock` (§3.6).

```json
> {"id": 1, "op": "action.propose", "args": {"caller": {"workspace_id": "workspace:proof", "caller_id": "caller:example", "steering_generation": 0}, "capability": {"name": "proof.scratch_write", "version": 1}, "target": {"kind": "workspace", "workspace_id": "workspace:proof"}, "input": {"content": "hello"}, "correlation": {"conversation": "c1", "call": "1"}, "route": "delegated"}}
< {"id": 1, "ok": true, "result": {"disposition": "proceed", "action_id": "<action_id>", "authorization": "<authorization>", "final_input": {"content": "hello"}}}
> {"id": 2, "op": "action.consume", "args": {"authorization": "<authorization>"}}
< {"id": 2, "ok": true, "result": {"final_input": {"content": "hello"}}}
> {"id": 3, "op": "action.complete", "args": {"authorization": "<authorization>", "outcome": {"kind": "known", "result": {"written": "note.txt"}}}}
< {"id": 3, "ok": true, "result": {"record": {"status": "delivery_pending"}, "outcome_sequence": "<outcome_sequence>", "projection": {"value": {"written": "note.txt"}}}}
> {"id": 4, "op": "action.delivered", "args": {"action_id": "<action_id>", "outcome_sequence": "<outcome_sequence>"}}
< {"id": 4, "ok": true, "result": {"record": {"status": "delivered"}}}
```

The effect belongs between requests 2 and 3. `authorization` is an object; send it back unchanged.

### 3.1 Transport

- **Socket.** A Unix socket carries JSON Lines. It is separate from a kernel's socket.
- **Request.** `{"id", "op", "args"?, "client"?, "caller"?}`. A line that isn't an object, an unknown key, or an `op` that is missing or not a string refuses `malformed_request`. `args` that isn't an object refuses `invalid_input`.
- **Reply.** `{"id", "ok": true, "result"}` or `{"id", "ok": false, "error": {"code", "message", "details"}}`. `details` is always `{}`, because a host refusal is only a code and a message. A product that needs structured refusals makes the write an operation of a kernel instead ([`cardo-wire-v3.md`](cardo-wire-v3.md) §15).
- **Server.** `cardo_agent::wire::bind(client, delegated, socket)` returns an `AgentWireServer`, and `run()` serves it. `bind` deletes a file that is already at the socket's path. `client` is the `HostClient` from `start_host_service`. `delegated` is the `DelegatedExecutionHost` from `HostExecutor::configured_mcp_host`. Take both from the same executor, so that the two routes share one journal, one set of fences and one event sequence.
- **Direct callers only.** A proposal that carries an actor, instance, assignment, turn or call id refuses `resident_caller_in_process_only`. Callers with those identities also need the host's stop, steering and turn fences, which only the Rust API has. So the wire has no operation to stop or steer the host.
- **Concurrency.** Host-route actions run on a pool of 8 workers (`HOST_SERVICE_WORKERS`), in threads named `cardo-agent-worker-N` under `cardo-agent-supervisor`. At most 64 may be queued or running (`HOST_COMMAND_CAPACITY`); the next refuses `command_capacity`. A host-route `action.propose` is answered when the effect ends, and holds its connection until then. Delegated actions follow §3.3a.
- **Out of file descriptors.** The server stays up, and new connections wait until one closes. A connection needs two descriptors, so one accepted on the last descriptor is closed.

### 3.2 Durable correlation

A **correlation** is the caller's own name for one call: `{conversation, turn?, call}`. It lets a caller that lost the reply ask again without running the effect again.

- `turn` is optional. A caller with no call id of its own makes one.
- Each part is at most 1 KiB (`CORRELATION_PART_LIMIT`). A longer one refuses `invalid_input`, and nothing is written.
- It is stored in the action's row, in the same transaction as the first record. A record without a correlation has no `correlation` field.
- One live action holds a correlation. In Rust (`HostExecutor::invoke_correlated`, `HostClient::try_invoke_correlated`, `DelegatedExecutionHost::admit_correlated`), a second one refuses `correlation_conflict`. The wire answers from the first action's record instead (§3.3).
- The host records the values it is given. To learn whether an effect landed, it asks the capability's provider (`CapabilityProvider::reconcile`), never the agent.

**Retention.** A correlation lives exactly as long as its record. A record leaves the journal in two ways:

- **Age.** A `Refused`, `Delivered` or `DeliveryPending` record is retired once it has not changed for 7 days (`ACTION_RETENTION_MS`), confirmed or not. This happens when a new action is recorded, at most 256 records at a time, so an idle host retires nothing. `Deferred` and `OutcomeUncertain` records don't age.
- **Pressure.** Eviction starts when the journal uses 90% of 1 GiB (`ACTION_JOURNAL_LIMIT`). Used bytes are the file's pages in use, without the WAL. One pass frees up to 16 MiB in one transaction, and none runs during recovery. It takes from the caller that holds the most bytes: its finished records first, then its `DeliveryPending`, `Deferred` and `OutcomeUncertain` records, oldest first. Those last three are taken only after an hour without a change (`PARKED_IDLE_MS`). A smaller caller loses nothing while a larger one has something to give.

Records in flight (`Proposed`, `DispatchPrepared`, `Running`, `OutcomeKnown`) are never removed. Nothing is ever refused for space: if nothing can be evicted, the file grows past the limit and `journal.stats` shows it. Freed pages are used again, and the file is never vacuumed. Each record carries its own log of steps, with the version, status, sequence and time of each (`HostExecutor::ledger_history`). After a record is removed, its id answers `unknown_action`; no trace of it is kept.

**What is guaranteed.** While the record lives, proposing again with its correlation is answered from the record, even if the caller, the capability or the input differs. After it is gone, the same correlation is a new call and runs the effect, so never use a correlation for two different calls. A record can go by age, by pressure, or when a broken store is replaced (§3.5).

### 3.3 Operations

An unknown or missing field in `args` refuses `invalid_input`. An unknown operation refuses `unknown_operation`.

An action moves through these statuses. The wire spells them in snake case, as in `delivery_pending`.

| Status | Meaning |
|---|---|
| `Proposed` | recorded, not decided |
| `Refused` | ended without an effect |
| `Deferred` | waiting for a later decision |
| `DispatchPrepared` | allowed, not started |
| `Running` | the effect may have started |
| `OutcomeKnown` | the effect's result is recorded |
| `OutcomeUncertain` | the effect may or may not have happened |
| `DeliveryPending` | the result waits for the caller to confirm it |
| `Delivered` | the caller confirmed it |

| Operation | Args | Result |
|---|---|---|
| `action.propose` | `{caller, capability, target, input, correlation?, route: "host" \| "delegated"}` | See below. |
| `action.consume` | `{authorization}` | `{final_input}`. Call it once, right before the effect. Refuses `dispatch_token_spent`, `unknown_dispatch_token`, `no_dispatch_slot`, `stale_action_record`, or the code of an admission check that no longer holds, such as `stale_provider_binding`. A failed check also ends the action as `Refused` and frees its slot. |
| `action.complete` | `{authorization, outcome: {kind: "known", result} \| {kind: "uncertain", reason}}` | `{record, outcome_sequence?, projection?}`. Works only while the host still holds the authorization in memory. |
| `action.delivered` | `{action_id, outcome_sequence}` | `{record}`. Refuses `not_delivery_pending`, `stale_outcome_sequence`. |
| `action.abandon` | `{action_id, reason: "not_dispatched" \| "dispatch_uncertain"}` | `{record}`. Needs no authorization (§3.5). |
| `action.reconcile` | `{action_id}` | `{record, outcome_sequence?}`. Asks the provider whether an uncertain effect landed (§3.5). Refuses `not_uncertain`, or `reconciliation_unavailable` when the capability declares none. |
| `action.lookup` | `{action_id}` or `{correlation}` | `{record, outcome_sequence?}`, or refuses `unknown_action`. |
| `action.unresolved` | `{}` | `{records}`: every record that isn't `Refused` or `Delivered`. |
| `journal.stats` | `{}` | `JournalStats` (§3.5). |
| `events.subscribe` | `{}`, as the first request on its connection | `{}`, then one `{"event": …}` line per event. |

`outcome_sequence` is the journal sequence of the recorded outcome. The answers of propose, complete, reconcile and lookup carry it once the outcome is recorded, and it is a field of the record. `action.delivered` needs it.

The projection is not always the output. If the provider returned an error on the host route, it is `{"status": "failed", "code", "message"}` with the provider's error. If the capability's provider or the caller's fence was retired while the effect ran, it is `{"status": "suppressed", "code": "retired_binding_after_effect"}`. If the output fails the capability's output schema, its status is `effect_known_output_invalid`. If the product's projector fails, it is `{"status": "delivery_failed", "code", "message"}` with the projector's error.

**`action.propose` answers one of:**

- host route, after the host ran the effect: `{action_id, record, outcome_sequence?, projection?}`;
- delegated route: `{action_id, disposition: "proceed", authorization, final_input}`. The caller calls `action.consume`, runs the effect, then calls `action.complete`;
- either route: `{action_id, disposition: "refuse" | "defer", refusal?}`.

**Proposing again with a live correlation** never decides again and never runs the effect again. The answer depends on the record:

| Status | Answer |
|---|---|
| `Delivered`, `DeliveryPending` | the same shape as the host route, with the recorded projection and `outcome_sequence` |
| `Running`, `OutcomeKnown` | `{action_id, in_flight: true}`. Look it up again later. |
| `OutcomeUncertain` | `{action_id, uncertain: true}` |
| `Refused` | `{action_id, disposition: "refuse", refusal}` |
| `Proposed`, `Deferred`, `DispatchPrepared` | `{action_id, record}`, with no authorization |

A delegated caller that lost its authorization abandons the action and proposes again under a new call id. No operation on the wire resumes a `Deferred` action; the host does that in Rust. When two proposals race on one correlation, one action is admitted and the other caller is answered from its record.

**Events.** Each subscriber has a queue of 1,024 events (`SUBSCRIBER_EVENT_CAPACITY`). An action event is written to the event journal before it is sent, and it is still sent if that write fails. When a queue is full, further action events are dropped for that subscriber without a marker. `sequence` goes up by one for each event, so a jump that no `Gap` event explains means events were lost. A loss with no event after it doesn't show, so a subscriber that must not miss an action also reads `action.unresolved`. Progress events are never written. They are merged when a queue is full, and a `Gap` event then names the missing range; both appear only if the host publishes progress and flushes it through `HostExecutor::events()`. `events.subscribe` after another request on the connection refuses `invalid_input`, and any request after it refuses `connection_subscribed`. The stream starts at the subscription and doesn't replay earlier events.

### 3.3a Delegated dispatch mode

A capability's `delegated_dispatch` says how many delegated calls may hold an authorization at once:

- `serial`, the default: one for the whole host. A proposal waits up to 30 seconds for the slot, then refuses `serial_dispatch_busy`.
- `concurrent`: each action has its own authorization, and nothing waits. `cardo-agent` sets no limit, so the product's own limit applies.

Admission, one-use authorizations, fences and recovery are the same in both. A descriptor that uses the default has no `delegated_dispatch` field when serialized.

### 3.4 Delivery

`action.delivered` means that **the recipient has confirmed it received the result**, not that the host sent it. Each product decides at which point that is true. Until then the record stays `DeliveryPending` and `action.unresolved` lists it. The wire never makes a delivery attempt of its own.

### 3.5 Recovery

**The journal fails open.** A broken journal file never stops later calls. The files are under `run_root/host/`, and the executor and the delegated host share one connection to each.

- On a store error while running, including a lock wait of more than 5 seconds, the host sets the file aside as `action-journal.broken-<ms>.sqlite3`, with its WAL and its `captures` directory, and opens a fresh one. It keeps the newest three broken files. If it can't create a fresh file, it continues in memory with a limit of 64 MiB (`MEMORY_JOURNAL_LIMIT`).
- The call that hit the error returns it. An action in flight at that moment has no record any more. Its next step refuses `invalid_transition` on the host route or `unknown_action` on the delegated route, and its slot is freed. Later actions work normally. Refusals such as `invalid_transition`, `correlation_conflict` and `invalid_input` are not store errors.
- At start, a file that can't be opened is set aside in the same way. A file with another format version is set aside as `action-journal.v<N>-<ms>.sqlite3`. Nothing is migrated, and the host never reads a file it set aside. You can read one with `sqlite3`.
- A large output that can't be captured is left out, with `omission_reason: "capture_write_failed"`. The action doesn't fail.
- The event journal keeps the newest 50,000 events (`HOST_EVENT_RING`) and is replaced by the same rules, as `host-event-journal.*`. Its sequence continues after a restart. A failed event write never fails an action; `event_writes_dropped` counts it.

`journal.stats` (`HostExecutor::journal_stats`) reports every replacement with its reason, time and path, whether the store is in memory, bytes against the limit, record counts, evictions, recovery failures, and one row per caller. cardo reports; the product decides what to warn about. Worth a warning are a replacement, a store in memory, use over the limit, and an eviction under pressure of a parked record or of a caller in the last hour. The `delivery_pending` eviction count includes records that aged out.

**After a restart.** Call `HostExecutor::recover` once, after opening the executor and before serving proposals. It includes `HostExecutor::reopen`, which includes `SqliteActionStore::reopen`. Each record moves as follows:

| Status found | Becomes | Why |
|---|---|---|
| `Proposed` | `Refused`, `abandoned_before_decision` | An effect starts only after `Running` is saved. |
| `DispatchPrepared` | `Refused`, `abandoned_before_dispatch` | The same. |
| `Deferred` | unchanged | It waits for `resume_deferred`. |
| `Running` | `OutcomeUncertain`, `required_after_unacknowledged_execution` | The effect may have happened. |
| `OutcomeKnown` | `DeliveryPending` | The effect is known. Its projection is built again. |
| `OutcomeUncertain`, `DeliveryPending` | unchanged | |

Each record is recovered on its own. One that fails is kept and counted in `recovery_failures`, and `recover` doesn't return its error. The record holds the reason when the catalog or a reconciliation failed.

**Reading a payload back.** A record holds a payload of over 64 KiB as a marker: `{"status": "captured", "capture_id", "original_bytes"}`, or `{"status": <omission_reason>, "original_bytes"}` for one that was not kept. Inspecting or listing records shows the marker. A provider, a delegated caller or a recipient gets the payload itself, read back from its capture. If an action's input was not kept, the action is refused `payload_unavailable`. If its projection was not kept, the projection handed on has the status `effect_known_capture_omitted`.

**Building an `OutcomeKnown` projection again.** An output of up to 64 KiB is stored in the record. One of up to 1 MiB is stored as a capture file and read back. For a larger one, or a missing or corrupt capture, the projection has the status `effect_known_capture_omitted`. If the capability is no longer in the catalog, the projection is `{"status": "delivery_failed", "code": "capability_missing"}`. If the catalog itself fails, it has the same status with the catalog's code, and counts as a recovery failure. A storage marker is never shown as if it were output.

**Reconciling uncertain effects.** `recover` calls `reconcile_uncertain` for each `OutcomeUncertain` record whose capability declares a `reconciliation` other than `None`. `action.reconcile` does it for one record. If the provider confirms the effect (`effect_confirmed`), the record moves through `OutcomeKnown` to `DeliveryPending`, and its facts are set from the capability's `effect_kind`: `NativeMutation` sets `committed`, `NativeSave` sets `saved`, `ExternalEffect` sets `externally_effected`. Otherwise it stays `OutcomeUncertain`. If the lookup fails during `recover`, the record's reconciliation is `recovery_failed`, with the error as evidence.

An uncertain record is never run again. It stays listed until pressure evicts it, and there is no operation to dismiss it.

**When only the caller restarted.** A delegated caller that reconnects to a live host settles its old actions from `action.unresolved`, by id:

| Status | Call | Result |
|---|---|---|
| `DispatchPrepared` | `abandon(not_dispatched)` | `Refused`, and the slot is free |
| `Running` | `abandon(dispatch_uncertain)` | `OutcomeUncertain`, and the slot is free |
| anything else | nothing | |

`not_dispatched` on a `Running` record refuses `dispatch_already_consumed`. `dispatch_uncertain` on any other status refuses `not_running`. Don't use `action.complete` for recovery. If the host restarted too, the first table has already been applied and there is nothing to abandon.

### 3.6 Reference host and conformance

`cardo-proof serve --agent-socket PATH` serves this wire over a small example host, with its state beside the socket: `agent.sock` uses `agent.state/`. It calls `recover` at startup. It has three capabilities:

- `proof.kernel_write`: host route, reconciled by receipt lookup;
- `proof.scratch_write`: delegated, serial, with no reconciliation;
- `proof.scratch_write_concurrent`: the same, concurrent.

`conformance/agent_effect_suite.py` grades the wire over the socket and kills the host where a class needs it. `conformance/agent_break_proxy.py` breaks one class at a time, to prove that each class can fail. `just conformance` runs both, and leaves one `<class>.red.log` for each break in `var/agent-effect-red`.

| Class | What it checks |
|---|---|
| `envelope` | malformed requests refuse as in §3.1 |
| `direct_only` | a proposal with a resident identity refuses `resident_caller_in_process_only` |
| `admission_refusal` | a refused proposal has no effect and is recorded as `Refused` |
| `one_use` | a second consume refuses `dispatch_token_spent` |
| `correlation_idempotency` | proposing again returns the same `action_id` and never adds an effect, with and without a kill. Killed after `Proposed`, the effect count is 0. Killed while `Running`, or after `OutcomeKnown`, it is 1. |
| `reopen_transitions` | after each kill, the status matches the restart table in §3.5 |
| `uncertain_no_replay` | a kill while `Running` leaves `OutcomeUncertain` and one effect |
| `reconcile` | an uncertain write with a receipt reconciles to `DeliveryPending`; a capability with no reconciliation refuses |
| `delegated_recovery` | a new connection settles the old one's actions with `abandon`, and the next proposal gets the slot, in both modes |
| `concurrent_delegated` | two concurrent authorizations are held at once; both complete, and each is one-use |
| `delivery_ack` | `delivered` accepts the `outcome_sequence` from propose, complete or lookup; an unconfirmed record stays unresolved |
| `unresolved_exact` | `action.unresolved` lists exactly the records that aren't `Refused` or `Delivered` |

## 4. Removed

This section described one product's use of these crates.

## 5. Language boundary

The crates are Rust. Every other language uses the effect wire (§3).

## 6. Removed

The one rule here about cardo is in §3.1: host-route actions run concurrently on the worker pool, and delegated actions follow §3.3a.

## 7. Removed

This section described one product's use of these crates.
