# cardo-agent v1: shared effect authority for agent tool calls

Status: accepted by Lance's ruling of 2026-09-30 and built. There is no record under `architecture/contracts/`.

## 1. Scope and non-goals

cardo is a kernel and kernel modules (`decisions.md`, first entry). This spec describes one part of it: the authority every agent tool call's effect passes through.

**In scope:**
- Two companion crates in the cardo workspace: `cardo-agent-contracts` (the neutral types and traits) and `cardo-agent` (the host executor, the journal, delegated execution, the event bus and the effect wire). Both were extracted from arris with their history (arris `b5763bd`), and the runtime-visible strings from that origin are unchanged: `service_boundary: "arris-agent-host"` and the `arris-host-*` thread names.
- A JSON-Lines effect wire for direct callers, with a conformance suite (§3).
- Two consumers. Arris links the crates and calls them in-process. Foundry's kernel serves the effect wire and Foundry's host is its client.

cardo runs no agent. These crates govern the *effects* of agent tool calls.

**The dependency rule.** `cardo-agent*` sits outside the kernel, and `scripts/check_agent_boundary.py` enforces it in `just check`:
- `cardo-core`, `cardo-execution` and `cardo-runtime` never depend on `cardo-agent*`, directly or transitively.
- Each agent crate has a closed dependency list. `cardo-agent-contracts`: `serde`, `serde_json`. `cardo-agent`: `cardo-agent-contracts`, `crossbeam-channel`, `rusqlite`, `serde`, `serde_json`, `sha2`, `uuid`.
- No agent crate reaches, through its resolved graph or by naming a crate root in source, any Arris, Codex, HRC, Foundry, `gpui` or `egui` crate, `cardo-core`, `cardo-execution`, `cardo-runtime` or `nonvisual-domain`.

**Out of scope:**
- **Running agents.** Lifecycle, turns, steer and queue, interrupt, continuation, event normalization, permission transport and attach stay with the agent-spaces harness-broker and HRC. Nothing here re-implements them, in either language.
- **Provider-specific concerns.** Codex and Pi types, auth, models, reasoning and instructions stay in product adapters.
- **Product admission policy** (`Admission::decide` implementations) stays in products.
- **Federation machinery.** `HostDescriptor`, `ControlChannel` and `ControlLedger` stay in `arris-codex-adapter`.
- **`arris-agent-host-mail`** stays in Arris.
- **No feature flags.**

## 3. The effect wire

### 3.1 Transport
- **Socket.** A Unix socket carrying JSON Lines. The envelope, its request fields and its malformed-request handling are those of `cardo-wire-v1.md` §1 (retired with protocol 2; kept at the `protocol-2` tag).
- **Separate from the cardo wire socket**, because `cardo-agent` must not depend on `cardo-runtime`. The server is `cardo_agent::wire::bind(client, delegated, socket)` → `AgentWireServer::run()`.
  - `client` is the `HostClient` from `start_host_service`. It runs route-host actions on the worker pool.
  - `delegated` is the `DelegatedExecutionHost` from `HostExecutor::configured_mcp_host` on the same workspace, so both routes share one journal, one set of fences and one event sequence.
- **Envelope parsing** is re-implemented in `cardo-agent` (`wire.rs`, `envelope`). The conformance `envelope` class grades it.
- **Callers.** Wire v1 serves **direct callers only** (`CallerContext::is_direct()`). A proposal carrying any resident identity (actor, instance, assignment, turn or call id) refuses `resident_caller_in_process_only`.
  - Resident callers, with their stop, steering, instance and turn fences, stay in-process Rust.
  - So the wire has no `host.instance` or `host.stop`.
- **Concurrency.** Route-host actions run concurrently on the worker pool (`HOST_SERVICE_WORKERS`, 8). Delegated actions follow §3.3a.

### 3.2 Durable correlation
**The model:**
- **`ActionRecord.correlation: Option<Correlation>`**, where `Correlation = {conversation: String, turn: Option<String>, call: String}`.
  - `turn` is optional: a caller with no turn id is keyed by (conversation, call).
  - A product mints the call id itself for callers with no provider call id.
  - The primary key uses `turn` = `""` when it is absent. Serde `default` + `skip_serializing_if = "Option::is_none"`, so a record without a correlation serializes exactly as it did before the field existed.
- **A table `action_correlations`** with `conversation, turn, call` as the primary key and an `action_id` column. The row is written in the **same transaction** as the action's `Proposed` event (`SqliteActionStore::append`).
- **One live action per correlation.** A second new action under a held correlation fails that insert and is refused `correlation_conflict` (§3.3 says how the wire answers it).
- **The correlation is recorded by the host at admission** from values the product adapter supplies (`HostExecutor::invoke_correlated`, `HostClient::try_invoke_correlated`, `DelegatedExecutionHost::admit_correlated`). **It is never read back from the agent provider for reconciliation**: a provider's own record of an interrupted turn need not hold the host-facing call id. The product's receipt lookup (`CapabilityProvider::reconcile`) is the reconciliation authority.

**Retention:**
- The correlation row lives exactly as long as its action record. When `SqliteActionStore::retire` removes a terminal record, the same transaction deletes its correlation row.
- Pending and uncertain records are never retired, so their correlations never retire either.
- Correlation metadata is therefore bounded by the same limits as the records: 10,000 terminals / 7 days, inside the 256 MiB action-journal budget. The budget counts the SQLite database, WAL and shared-memory file. Compaction vacuums first and then checkpoints with truncation before measuring storage again. There are no correlation tombstones.

**Replay guarantee, bounded explicitly:**
- A re-propose whose correlation resolves to a live record is answered from the record (§3.3).
- A correlation whose record has been retired is unknown, and a re-propose is a new proposal.

That last case is outside the guarantee by design. It is reachable: `SqliteActionStore::reclaim_actions` also retires terminals under byte pressure.

### 3.3 Operations
All ops take closed schemas (unknown or missing fields → `invalid_input`). An unknown op refuses `unknown_operation`. A host refusal is `HostError {code, message}` (`cardo-agent-contracts`), with no `details` member: a product with structured refusal fields has nowhere but `message` to carry them across agent.sock, and the protocol 3 structured-data check (wire v3 §15) doesn't see this path. A product that needs structured refusals sends that write as an operation on the kernel's protocol 3 socket instead.

A `record` is an `ActionRecord`. Its `status` serializes in snake_case: `proposed`, `refused`, `deferred`, `dispatch_prepared`, `running`, `outcome_known`, `outcome_uncertain`, `delivery_pending`, `delivered`. This doc names statuses by their Rust variants.

Every result that carries a record also carries `outcome_sequence` when the record has passed `OutcomeKnown`: the journal sequence of that append (`JournalAck.outcome_sequence`). It is persisted on the record as a serde-optional field, so it survives restart and lookup.

| Op | Args | Result |
|---|---|---|
| `action.propose` | `{caller, capability, target, input, correlation?, route: "host" \| "delegated"}` | See the three result shapes below. |
| `action.consume` | `{authorization}` | `{final_input}`. Refusals: `dispatch_token_spent`, `unknown_dispatch_token`, fence codes. |
| `action.complete` | `{authorization, outcome: {kind: "known", result} \| {kind: "uncertain", reason}}` | `{record, outcome_sequence?, projection?}`. Valid only while the host holds that authorization in memory: the serial slot, or the per-action entry in concurrent mode. |
| `action.delivered` | `{action_id, outcome_sequence}` | `{record}`. Refusals: `not_delivery_pending`, `stale_outcome_sequence`. |
| `action.abandon` | `{action_id, reason: "not_dispatched" \| "dispatch_uncertain"}` | `{record}`. Needs no authorization. See §3.5 for which states accept it. |
| `action.reconcile` | `{action_id}` | `{record, outcome_sequence?}`. Runs `HostExecutor::reconcile_uncertain` on an `OutcomeUncertain` record; only `effect_confirmed` advances it, through `OutcomeKnown` to `DeliveryPending`. Refusals: `not_uncertain`; `reconciliation_unavailable` when the descriptor declares `ReconciliationKind::None`. |
| `action.lookup` | `{action_id}` or `{correlation}` | `{record, outcome_sequence?}`, or `unknown_action` |
| `action.unresolved` | `{}` | `{records}`: **every non-terminal record** (status not `Refused`/`Delivered`), exactly `ActionStore::list_pending` |
| `events.subscribe` | `{}`, and only as the first request on a connection (otherwise `invalid_input`) | `{}`, then one `{"event": HostEvent}` line per event with `EventBus` semantics: bounded, durable before fan-out, and `Gap` markers for coalesced progress. Any later request on that connection refuses `connection_subscribed`. |

`action.propose` has three result shapes:
- `route: host`, the host runs the provider → `{action_id, record, outcome_sequence?, projection?}`.
- `route: delegated`, the caller runs the effect → `{action_id, disposition: "proceed", authorization, final_input}`.
- Either route → `{action_id, disposition: "refuse" | "defer", refusal?}`.

**Correlation re-propose** never re-admits or re-executes. It answers from the live record:
- `Delivered` or `DeliveryPending` → the recorded projection and `outcome_sequence`;
- `Running` or `OutcomeKnown` → `{action_id, in_flight: true}`. In ordinary execution `OutcomeKnown` is appended before binding checks, validation and projection, so its owner is still working. The re-proposer does not wait on or compete with it; it looks up again later.
- `OutcomeUncertain` → `{action_id, uncertain: true}`;
- `Refused` → `{action_id, disposition: "refuse", refusal}`, the recorded refusal;
- `Proposed`, `Deferred`, `DispatchPrepared` → `{action_id, record}`, with no authorization. A delegated caller that lost its authorization abandons and proposes under a **new** call id, and so gets a new correlation. The correlation is never reused.

Two proposals racing on one new correlation admit one action. The loser's `correlation_conflict` (§3.2) never reaches the caller: it is answered from the winner's record by the rules above.

A dispatch token is one-use (`DelegatedExecutionHost::consume`).

### 3.3a Delegated dispatch mode
**The descriptor field.** `CapabilityDescriptor.delegated_dispatch: "serial" | "concurrent"`, with serde `default = "serial"` and skipped when serial, so a descriptor that does not use it serializes exactly as it did before the field existed.

**The modes:**
- **`serial`**: one host-wide slot with a ≤30 s acquire (`SLOT_WAIT`), refused `serial_dispatch_busy` after that. Every Arris descriptor declares it.
- **`concurrent`** keeps the authorization and one-use state per `action_id`, with no host-wide slot and no acquire wait. Foundry's seat bash (`proc.exec`) declares it: a seat issues bash calls in parallel, and a serial slot would fail a routine second one after 30 s.

**Identical in both modes:** the admission rule order, one-use consume, the fences and §3.5 recovery. `abandon` settles each action individually.

**No new bound.** `cardo-agent` adds no concurrency limit of its own. The product's existing limit governs.

### 3.4 Delivery
`action.delivered` means **the declared recipient acknowledged receipt**, not "the host sent it".
- Each product names its acknowledgment point (Foundry's is in its adoption contract, §4).
- Until that point the record stays `DeliveryPending` and is listed by `unresolved`. On the wire, a route-host action is left `DeliveryPending` with no delivery attempt (`DeliveryDirective::Await`).

### 3.5 Recovery
**On store reopen.** Three functions, each containing the one before it. Every step uses a transition `valid_transition` (`journal.rs`) allows.
- `SqliteActionStore::reopen` applies the dispositions that need no projector: `Proposed`, `DispatchPrepared` and `Running`.
- `HostExecutor::reopen` calls it, then moves each `OutcomeKnown` record to `DeliveryPending` with its projection rebuilt (below).
- `HostExecutor::recover` calls that, then runs the reconciliation trigger (below). A host calls `recover` once after opening the executor, before serving new proposals.

| Status at reopen | Transition | Why it is safe |
|---|---|---|
| `Proposed` | → `Refused`, refusal `abandoned_before_decision` | Effects start only after the durable `Running` append. |
| `DispatchPrepared` | → `Refused`, refusal `abandoned_before_dispatch` | The same reason as above. It is the transition that `abandon(NotDispatched)` makes. |
| `Deferred` | unchanged | It is a durable decision awaiting `resume_deferred`. |
| `Running` | → `OutcomeUncertain`, reconciliation `required_after_unacknowledged_execution` | The effect may or may not have happened. |
| `OutcomeKnown` | → `DeliveryPending` | The known effect is kept, and the projection is rebuilt (below). |
| `OutcomeUncertain` | unchanged | — |
| `DeliveryPending` | unchanged | — |

**Rebuilding an `OutcomeKnown` projection at reopen** (`HostExecutor::rebuild_known`). `provider_outcome.value` is persisted sanitized, so reopen first recovers the original bytes (`SqliteActionStore::rehydrate_provider_output`):
- **Inline value** (≤ 64 KiB): project it through the ordinary path (`HostExecutor::project_known`).
- **Captured value:** rehydrate the original bytes from the content-addressed capture, then project through the ordinary path.
- **Omitted value** (above the 1 MiB capture limit): the `effect_known_capture_omitted` projection.
- **Capability no longer in the catalog:** the projection is `{"status": "delivery_failed", "code": "capability_missing"}`.

A storage marker is never validated or projected as if it were provider output.

**Reconciliation trigger.**
- **The effect fact comes from the descriptor.** `reconcile_uncertain` sets the fact from the descriptor's `effect_kind`, exactly as normal execution does (`record_effect_fact`): `NativeMutation` → `committed`, `NativeSave` → `saved`, `ExternalEffect` → `externally_effected`.
- `HostExecutor::recover` calls `reconcile_uncertain` for every `OutcomeUncertain` record whose descriptor declares a `reconciliation` other than `None`.
  - The reference host and Foundry's kernel call `recover` at startup, and `action.reconcile` re-triggers one record.
  - Arris calls `reconcile_uncertain` itself, in its reset ladder (`arris-codex-adapter`, `lifecycle.rs`).
- Records whose kind is `None`, or whose lookup does not confirm, stay `OutcomeUncertain` as durable evidence. They are listed and surfaced, and never replayed.
- They are not retired. The count is bounded by the number of crashes that land mid-effect; there is no manual-acknowledge transition.

**When the executor restarted but the journal owner did not** (a wire client reconnecting to a live host). The caller settles from `unresolved` using only `action_id`:

| Delegated record status | Action | Result |
|---|---|---|
| `DispatchPrepared` | `abandon(not_dispatched)` | Refused, slot released |
| `Running` | `abandon(dispatch_uncertain)` | `OutcomeUncertain`, slot released |
| Anything else | left as is | — |

`abandon(not_dispatched)` on a `Running` record refuses `dispatch_already_consumed`, and `abandon(dispatch_uncertain)` on any other status refuses `not_running`. `complete` is never used for recovery.

**Both restarted.** Reopen has already applied the first table, so there is nothing delegated to abandon.

### 3.6 Reference host and conformance
- **Reference host.** `cardo-proof serve --agent-socket PATH` (`crates/cardo-proof/src/agent_serve.rs`) composes a `cardo_agent::HostExecutor` over nonvisual-domain operations, with its state in `PATH.state/`:
  - `proof.kernel_write`, route host: a kernel write with `ReceiptLookup` reconciliation;
  - `proof.scratch_write`, route delegated, serial: a scratch file write keyed by `action_id`, `ReconciliationKind::None`;
  - `proof.scratch_write_concurrent`: the same, with `delegated_dispatch: "concurrent"`.

  This host and Foundry's `proc.exec` exercise the delegated route.
- **Suite.** `conformance/agent_effect_suite.py` (Python stdlib, black-box over the socket, SIGKILLing the served process where a class says so) plus `conformance/agent_break_proxy.py`, which has one break mode per class.

Classes, each proved **red** under the break proxy:

| Class | What it checks |
|---|---|
| `envelope` | as in cardo-wire §1 |
| `direct_only` | a proposal with resident identity refuses `resident_caller_in_process_only` |
| `admission_refusal` | a refused proposal has no effect and journals `Refused` |
| `one_use` | a second consume → `dispatch_token_spent` |
| `correlation_idempotency` | a re-propose with the same correlation returns the same `action_id` and **never adds an effect**. Checked with no crash, and across SIGKILL at each point, with this expected effect count: after `Proposed`, **0** (it reopens as `Refused`, and the re-propose answers that refusal); after `Running` mid-provider, **1**; after `OutcomeKnown` and before `DeliveryPending`, **1**. A re-propose that arrives while the original is in `Running` or `OutcomeKnown` gets `{in_flight: true}`. |
| `reopen_transitions` | after each SIGKILL point above, the reopened status matches the §3.5 table |
| `uncertain_no_replay` | SIGKILL while `Running` → `OutcomeUncertain`, effect count 1 |
| `reconcile` | an uncertain route-host write whose receipt exists → `action.reconcile` → `OutcomeKnown` → `DeliveryPending`; a record whose capability declares no reconciliation refuses `reconciliation_unavailable` |
| `delegated_recovery` | the executor "restarts" while the server lives: a new connection, the old authorization discarded. `abandon` settles a `DispatchPrepared` record to `Refused` and a `Running` record to `OutcomeUncertain`, and a following delegated proposal gets the slot. Runs in both modes. |
| `concurrent_delegated` | two concurrent-mode authorizations held at once; both consume and complete; a second consume of either refuses `dispatch_token_spent`. |
| `delivery_ack` | `outcome_sequence` from propose/complete/lookup is accepted by `delivered`; a record whose caller never calls `delivered` stays in `unresolved` |
| `unresolved_exact` | the listed set equals every non-terminal record, including crash-produced `OutcomeUncertain` and `DeliveryPending` |

Two properties are not wire properties and are covered by Rust tests in `cardo-agent`:
- the retired-steering suppression for resident callers (`tests.rs`, `retired_steering_suppresses_a_resident_callers_late_result`);
- `retire` deletes the correlation row in the same transaction as its record (`journal.rs`, `retire_deletes_the_correlation_row_in_the_same_transaction`).

**How it runs.** `just conformance` runs the effect suite against `cardo-proof serve --agent-socket`, then again with `--prove-red`, where every class must go red behind its break; that leaves one `<class>.red.log` each in `var/agent-effect-red`. The same recipe runs the cardo wire and program suites, which their own docs describe.

## 4. Foundry adoption

Foundry's side is `~/praesidium/foundry/architecture/contracts/foundry-cardo-agent-adoption-v1.md`. `foundry-kernel` composes a `cardo_agent::HostExecutor`, calls `recover`, and serves the effect wire of §3 at `agent.sock`; Foundry is a direct caller (§3.1).

### 4.4 Delivery and surfacing

Foundry's acknowledgment point (§3.4) and how it surfaces unresolved actions are in that contract, §2.3 and §2.4.

## 5. Language boundary

| Artefact | Kind | Where |
|---|---|---|
| `cardo-agent-contracts`, `cardo-agent` | Rust library | cardo workspace |
| Effect wire v1 | Wire contract for direct callers, graded by a stdlib-Python suite | `cardo/docs/cardo-agent-v1.md` §3 + `conformance/` |
| Foundry wire client | One TypeScript module, `foundry/host/src/agent.ts` | Foundry. Not a shared package until a second Bun consumer exists. |
| harness-broker protocol | Existing wire; unchanged | agent-spaces |

## 6. Rulings on contract drift (Lance, 2026-09-30)

- **X2.** Route-host actions run concurrently on the worker pool; delegated actions follow §3.3a (§3.1).
- **X1, X3.** Arris rulings: attached-client requests are allow-and-log, and detach settles outstanding approvals in the Codex proxy. They are recorded in arris `architecture/contracts/codex-prototype-v1.md` §6.0 and `architecture/proposals/codex-app-server-child.md`.

## 7. Arris Codex placement

The design is arris `architecture/proposals/codex-app-server-child.md`. The Codex adapter is a resident, in-process caller of `cardo-agent`, and its recovery states are §3.5. Arris records no cardo `Correlation` (§3.2): no Arris code calls `invoke_correlated` or `admit_correlated`.
