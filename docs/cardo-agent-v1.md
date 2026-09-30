# cardo-agent v1: shared effect authority for agent tool calls

Status: **r3, FINAL for this review cycle. NOT Daedalus-approved.**

Review history (daedalus@cardo:T-09920):
- **r1** (`714bda3`): REJECTED (EN-21280), flaws F1-F5.
- **r2** (`dbd0ba7`) plus addenda EN-21296 and EN-21301: REJECTED (EN-21316), flaws F6-F10. Daedalus found F1-F5 addressed and the addenda free of architectural blockers.
- **r3** applies minimal corrections for F6-F10 (§9). By Lance's ruling of 2026-09-30, r2 was Daedalus's final turn, so **r3 has not been re-reviewed**. Its acceptance rests with Lance.

This spec authorizes no implementation, install or restart. Each phase below needs its own dispatch once the spec is approved.

Background and evidence: `/Users/lherron/praesidium/var/wrkq-artifacts/T-09920/REPORT.md` (the exploration) and `/Users/lherron/praesidium/var/wrkq-artifacts/T-09918/` (the Codex feasibility proofs).

Evidence labels:
- **[obs]** read in source.
- **[proved:T-09918]** proved in T-09918's headless runs. That seat's evidence; not rerun here.
- **[unproved]** a claim nobody has exercised yet.

Revisions read: cardo `d003a59`, arris `046644de`, foundry `daf203e`, Codex pin `2f8603f`.

## 0. Decisions already ruled (Lance, via stella, 2026-09-30, T-09920)

- **D1.** `cardo-agent` is a companion crate in the cardo workspace, outside `cardo-runtime`.
  - `cardo-runtime`, `cardo-core` and `cardo-execution` never depend on it.
  - This narrows the 2026-09-24 ruling ("cardo is not an agent runtime") without reversing it. cardo still runs no agent. It gains a library that governs the *effects* of agent tool calls.
- **D2.** Foundry adopts it and gains durable tool outcomes.
- **X1-X3 (Lance, direct, 2026-09-30).** Ruled per the §6 recommendations; see the §6 Ruling column.
- **Sequencing.** Phase A (extraction, Arris parity) comes first. Phase B (effect wire, Foundry) follows. Arris's Codex placement change (§7) is gated separately: it depends on Phase A as a preference, and not on Phase B at all.

## 1. Scope and non-goals

**In scope:**
- Moving Arris's two already-neutral crates into cardo.
- A JSON-Lines effect wire, with a conformance suite.
- Foundry's kernel and host adopting both.

**Out of scope:**
- **Running agents.** Lifecycle, turns, steer and queue, interrupt, continuation, event normalization, permission transport and attach stay with the agent-spaces harness-broker and HRC. Nothing here re-implements them, in either language.
- **Provider-specific concerns.** Codex and Pi types, auth, models, reasoning and instructions stay in product adapters.
- **Product admission policy** (`Admission::decide` implementations) stays in products.
- **Federation machinery.** `HostDescriptor`, `ControlChannel` and `ControlLedger` stay in `arris-codex-adapter`.
- **`arris-agent-host-mail`** stays in Arris.
- **No feature flags.**

## 2. Phase A: extraction with Arris in-process parity

### 2.1 What moves [obs]
Both crates depend only on neutral crates, so they move whole:
- `arris-agent-contracts` (611 lines; deps: serde, serde_json).
- `arris-agent-host` (4,902 lines excluding its 2,489-line `tests.rs`; deps: contracts, serde, serde_json, rusqlite, uuid, sha2).

| From (arris `codex-prototype/crates/`) | To (cardo `crates/`) | Rust name |
|---|---|---|
| `arris-agent-contracts` | `cardo-agent-contracts` | `cardo_agent_contracts` |
| `arris-agent-host` (lib, rules, journal, events, schema, configured_mcp, tests) | `cardo-agent` | `cardo_agent` |

The move is **history-preserving**: `git filter-repo` path import, following the P-00545 step-1 precedent. The cardo workspace adds `rusqlite` and `sha2` to `[workspace.dependencies]` at the versions in `arris/Cargo.lock`.

### 2.2 Permitted changes in Phase A
Only these changes are allowed:
1. **Crate and package renames** (the table above).
2. **Type renames whose serde output is unchanged:**
   - `ConfiguredMcpDelegate` → `DelegatedExecution`
   - `ConfiguredMcpHost` → `DelegatedExecutionHost`
   - `ConfiguredCallOutcome` → `DelegatedCallOutcome`

   Any renamed type that is persisted or crosses a wire keeps its serialized form via `#[serde(rename…)]` where needed. The comment at `contracts/src/lib.rs:505` is updated to match.
3. **Delete `RuntimeAdapter`** (`contracts/src/lib.rs:495-501`). It has zero implementations [obs], and its job belongs to the harness-broker `Driver`.
4. **A boundary check in cardo**, the equivalent of Arris's `tests/boundaries/check.py:66-100`:
   - `cardo-agent*` imports no Codex, Arris, GUI, HRC, cardo-runtime or Foundry type;
   - `cardo-runtime` does not depend on `cardo-agent*`.

   It runs in `just check`.
5. **Arris updates:**
   - `Cargo.toml` pins `cardo-agent` and `cardo-agent-contracts` at the harvest revision. The cardo kernel crates keep their existing pin (split pin; ruled in T-09925 EN-21377, because a uniform bump would pull 47 unrelated cardo commits into the parity run). Unifying the pin is a later, ordinary Arris cardo bump;
   - the 7 dependent crates switch imports (`arris-agent-arris`, `-host-mail`, `-scratch`, `-task-plan`, `arris-codex-adapter`, `arris-codex-prototype`, and the host's own tests);
   - the originals are deleted in the same Arris commit.

**Forbidden in Phase A:**
- any behaviour change, including the §6 drift items;
- any journal schema change;
- any new wire;
- any change to `HOST_SERVICE_WORKERS`.

### 2.3 Journal compatibility (hard requirement)
`SqliteActionStore` opens `action_events`, `action_records`, `action_tombstones` and the `host_events` DB (`journal.rs:40-46`) unchanged.
- A journal written by the pre-harvest installed `arris` must reopen under the post-harvest build.
- Its `Running` rows must become `OutcomeUncertain` exactly as before (`journal.rs:539-545`).

### 2.4 Phase A acceptance (installed surface; graded from durable readback)
Prior Arris evidence was **not rerun** during the T-09920 study, so parity needs a fresh baseline first.

- **A0, baseline.** Before any Phase A code, on the currently installed `arris` (record its revision and prefix), capture:
  1. `just wire-conformance` output;
  2. the S13-S19 crash-window scenarios' journals and transcripts (`resident_turn.rs:618-650`, `DeliveryDirective`);
  3. a scripted `arris serve` session with at least one dynamic-tool kernel write, one configured-MCP scratch write and one refused proposal, saving the resulting action journal.

  Store all of it under the Phase A task's artifact dir.
- **A1, suites.** cardo `just check` is green, including the new boundary check. Arris `just check` and prototype conformance are green at the harvest pin.
- **A2, parity.** After `just install` from Arris's canonical checkout, re-run A0's three captures. Pass when:
  - wire-conformance is identical;
  - the S13-S19 dispositions are identical;
  - the scripted-session journals are equal **after normalizing** ids, timestamps and sequence origins. The normalizer script is committed next to the evidence, and the diff is empty.
- **A3, journal compatibility.** Copy A0's journal, including one row forced to `Running`. Open it with the new binary. Pass: that row reads `OutcomeUncertain`, and every other record is unchanged.

## 3. Phase B1: the effect wire (cardo)

### 3.1 Transport
- **Socket.** A Unix socket carrying JSON Lines, with the envelope of `cardo-wire-v1` §1: `{id, op, args}` → `{id, ok, result}` or `{id, ok: false, error: {code, message, details}}`, plus malformed-request handling.
- **Separate from the cardo wire socket.** `cardo_runtime::wire` has no extension hook [obs, `wire.rs:445-460`], and `cardo-agent` must not depend on `cardo-runtime`. The server is `cardo_agent::wire::bind(host_client, path)` → `run()`, mirroring `cardo_runtime::wire`.
- **Envelope parsing.** It is ~40 lines, re-implemented in `cardo-agent`. The conformance `envelope` class grades both implementations identically.
- **Callers.** Wire v1 serves **direct callers only** (`CallerContext::is_direct()`). A proposal carrying any resident identity (actor, instance, assignment, turn or call id) refuses `resident_caller_in_process_only`.
  - Resident callers, with their stop, steering, instance and turn fences, stay in-process Rust. That is Arris today, and Arris after §7.
  - So the wire has no `host.instance` or `host.stop`.

### 3.2 Durable correlation
Arris's call idempotency today is an in-memory cache keyed on (thread, turn, call) (`arris-codex-adapter/src/dynamic_tools.rs:183-217`) [obs]. It does not survive a restart. B1 adds:

**The model:**
- **`ActionRecord.correlation: Option<Correlation>`**, where `Correlation = {conversation: String, turn: Option<String>, call: String}`.
  - `turn` is optional because Foundry's only re-propose is the host's in-process resend within one call, so (conversation, call) is stable for the call's life.
  - A product mints the call id itself for callers with no provider call id: Foundry's `fv`, doctor's `foundry direct`, and Pi `user_bash`.
  - The primary key uses `turn` = `""` when it is absent. Serde `default` + `skip_serializing_if = "Option::is_none"`, so Arris journals without it serialize byte-identically.
- **A table `action_correlations`** with `conversation, turn, call` as the primary key and an `action_id` column. It is written in the **same transaction** as the action's `Proposed` event.
- **The correlation is recorded by the host at admission** from values the product adapter supplies. **It is never read back from the agent provider for reconciliation.**
  - [proved:T-09918]: after a Codex child is killed mid-dynamic-tool, `thread/read` shows the turn `interrupted` with no `dynamicToolCall` item.
  - The rollout holds only the model-level `custom_tool_call` (`call_…`) with no output. The host-facing callId (`exec-…`) never reaches the rollout.
  - Domain receipt lookup (`CapabilityProvider::reconcile`) remains the reconciliation authority.

**Retention** (answers F5):
- The correlation row lives exactly as long as its action record. When `retire` (`journal.rs:224-248`) removes a terminal record, the same transaction deletes its correlation row.
- Pending and uncertain records are never retired (readiness contract §5), so their correlations never retire either.
- Correlation metadata is therefore bounded by the same limits as the records: 10,000 terminals / 7 days, inside the 128 MiB budget. There are no correlation tombstones.

**Replay guarantee, bounded explicitly:**
- A re-propose whose correlation resolves to a live record is answered from the record (§3.3).
- A correlation whose record has been retired is unknown, and a re-propose is a new proposal.

That last case is outside the guarantee by design. It is reachable: `journal.rs:166-178` also retires terminals under byte pressure. A wire client that re-presents a correlation after its record retired is making a new proposal, and the spec states it as such.

### 3.3 Operations
All ops take closed schemas (unknown fields → `invalid_input`). Every result that carries a record also carries `outcome_sequence` when the record has passed `OutcomeKnown`: the `JournalAck.outcome_sequence` of that append (`configured_mcp.rs:778-792`). It is persisted on the record as a serde-optional field, so it survives restart and lookup.

| Op | Args | Result |
|---|---|---|
| `action.propose` | `{caller, capability, target, input, correlation?, route: "host" \| "delegated"}` | See the three result shapes below. |
| `action.consume` | `{authorization}` | `{final_input}`. Refusals: `dispatch_token_spent`, `unknown_dispatch_token`, fence codes. |
| `action.complete` | `{authorization, outcome: {kind: "known", result} \| {kind: "uncertain", reason}}` | `{record, outcome_sequence?, projection?}`. Valid only while the host holds that authorization in memory: the serial slot, or the per-action entry in concurrent mode (`configured_mcp.rs:510-542,683-695`). |
| `action.delivered` | `{action_id, outcome_sequence}` | `{record}` |
| `action.abandon` | `{action_id, reason: "not_dispatched" \| "dispatch_uncertain"}` | `{record}`. Needs no authorization (unchanged, `configured_mcp.rs:820-872`). See §3.5 for which states accept it. |
| `action.reconcile` | `{action_id}` | `{record}`. Runs `HostExecutor::reconcile_uncertain` (`lib.rs:455-512`) on an `OutcomeUncertain` record; only `effect_confirmed` advances it. |
| `action.lookup` | `{action_id}` or `{correlation}` | `{record, outcome_sequence?}`, or `unknown_action` |
| `action.unresolved` | `{}` | `{records}`: **every non-terminal record** (status not `Refused`/`Delivered`), exactly `list_pending` (`journal.rs:530-537`) |
| `events.subscribe` | first request on a connection | `HostEvent` stream with `EventBus` semantics: bounded, durable before fan-out, and `Gap` markers for coalesced progress (`agent-host/src/events.rs:37-126`). |

`action.propose` has three result shapes:
- `route: host`, the host runs the provider → `{action_id, record, outcome_sequence?, projection?}`.
- `route: delegated`, the caller runs the effect → `{action_id, disposition: "proceed", authorization, final_input}`.
- Either route → `{action_id, disposition: "refuse" | "defer", refusal?}`.

**Correlation re-propose** never re-admits or re-executes. It answers from the live record:
- `Delivered` or `DeliveryPending` → the recorded projection and `outcome_sequence`;
- `Running` or `OutcomeKnown` → `{in_flight: true}`. In ordinary execution `OutcomeKnown` is appended before binding checks, validation and projection (`lib.rs:649-704`), so its owner is still working. The re-proposer does not wait on or compete with it; it looks up again later.
- `OutcomeUncertain` → `{uncertain: true}`;
- `Proposed`, `Deferred`, `DispatchPrepared` → the record, with no authorization. A delegated caller that lost its authorization abandons and proposes under a **new** call id, and so gets a new correlation. The correlation is never reused.

The one-use token semantics are unchanged (`agent-host/src/configured_mcp.rs:606-676`).

### 3.3a Delegated dispatch mode (resolves Q3)
**The descriptor field.** `CapabilityDescriptor` gains `delegated_dispatch: "serial" | "concurrent"`, with serde `default = "serial"` and skipped when serial. Arris descriptors and journals therefore serialize unchanged.

**The modes:**
- **`serial`** is today's behaviour: one host-wide slot with a ≤30 s acquire (`configured_mcp.rs:27-60,477-501`). It stays for Arris's configured-MCP route, which T-09918 reports is inert in production and proposes to retire. Before that retirement it is Arris's parity path.
- **`concurrent`** keeps the authorization and one-use state per `action_id`, with no host-wide slot and no acquire wait.

**Identical in both modes:** the admission rule order, one-use consume, the fences and §3.5 recovery. `abandon` settles each action individually.

**No new bound.** `cardo-agent` adds no concurrency limit of its own. The product's existing limit governs; for Foundry that is at most 64 unresolved child receipts (`children.ts`).

**Why Foundry needs it** (mable@foundry:T-09921):
- [obs] Pi agent-core 0.87.1 defaults to `toolExecution: "parallel"` (`agent.js:143`; `agent-loop.js:366-367`), and bash declares no `executionMode`.
- [measured] 30 of 1,967 tool-calling assistant messages across 154 real Foundry seat sessions issue two or more concurrent bash calls.
- [obs] `user_bash` shares the same `BashOperations` (`seat.ts:168`).

A serial slot would fail a routine second bash after 30 s.

### 3.4 Delivery
`action.delivered` means **the declared recipient acknowledged receipt**, not "the host sent it".
- Each product names its acknowledgment point.
  - Arris: Codex accepted the tool response (`turn.rs:525,4123`), unchanged.
  - Foundry: the seat's acknowledgment (§4.4).
- Until that point the record stays `DeliveryPending` and is listed by `unresolved`.

### 3.5 Recovery (answers F2 and F3)
**On store reopen.** `SqliteActionStore::reopen` (`journal.rs:539-554`) is extended. Each step uses a transition the existing table allows (`journal.rs:761-772`).

| Status at reopen | Transition | Why it is safe |
|---|---|---|
| `Proposed` | → `Refused`, refusal `abandoned_before_decision` | Effects start only after the durable `Running` append (`lib.rs:609-618`; `consume` marks `Running`, `configured_mcp.rs:606-676`). |
| `DispatchPrepared` | → `Refused`, refusal `abandoned_before_dispatch` | The same reason as above. It is the transition that `abandon(NotDispatched)` already makes (`configured_mcp.rs:823-848`). |
| `Deferred` | unchanged | It is a durable decision awaiting `resume_deferred`. |
| `Running` | → `OutcomeUncertain` | Existing behaviour. |
| `OutcomeKnown` | → `DeliveryPending` | The known effect is kept, and the projection is rebuilt (below). |
| `OutcomeUncertain` | unchanged | — |
| `DeliveryPending` | unchanged | — |

**Rebuilding an `OutcomeKnown` projection at reopen** (answers F7). `provider_outcome.value` is persisted sanitized (`journal.rs:351-395,555-617`), so reopen must first recover the original bytes:
- **Inline value** (≤ 64 KiB): project it through the ordinary path (`lib.rs:650-700`).
- **Captured value:** rehydrate the original bytes from the content-addressed capture, then project through the ordinary path.
- **Omitted value** (above the 1 MiB capture limit): use the existing `effect_known_capture_omitted` projection (`lib.rs:670-680`).

A storage marker is never validated or projected as if it were provider output.

**Reconciliation trigger.**
- **The effect fact comes from the descriptor** (answers F8). `reconcile_uncertain` sets the fact from the descriptor's `effect_kind`, exactly as normal execution does (`lib.rs:640-647`): `NativeMutation` → `committed`, `NativeSave` → `saved`, `ExternalEffect` → `externally_effected`. It no longer hard-codes `externally_effected` (`lib.rs:489`). This corrects an existing defect, which Arris inherits in B1.
- The library consumer calls `reconcile_uncertain` for every `OutcomeUncertain` record whose descriptor declares a `reconciliation` other than `None`. It does this once after reopen, before serving new proposals.
  - Arris already does this in its reset ladder (`lifecycle.rs:142-240`).
  - The wire host does it at startup, and `action.reconcile` re-triggers it.
- Records whose kind is `None`, or whose lookup does not confirm, stay `OutcomeUncertain` as durable evidence. They are listed and surfaced, and never replayed, per readiness contract §5.
- They are not retired. The count is bounded by the number of crashes that land mid-effect, and **this spec accepts that**; it adds no manual-acknowledge transition.

**When the executor restarted but the journal owner did not** (a wire client reconnecting to a live host). This is a library and wire property. It is **not** a Foundry topology: Foundry's kernel exits at host-stdin EOF (`foundry-kernel/src/main.rs:360-366`), so a host death also restarts the kernel, and reopen applies first. The caller settles from `unresolved` using only `action_id`:

| Delegated record status | Action | Result |
|---|---|---|
| `DispatchPrepared` | `abandon(not_dispatched)` | Refused, slot released |
| `Running` | `abandon(dispatch_uncertain)` | `OutcomeUncertain`, slot released |
| Anything else | left as is | — |

`complete` is never used for recovery.

**Both restarted.** Reopen has already applied the table above, so there is nothing delegated to abandon.

### 3.6 Reference host and conformance
- **Reference host.** `cardo-proof serve --agent-socket PATH` composes a `cardo_agent::HostExecutor` over nonvisual-domain operations:
  - one route-host capability: a kernel write with `ReceiptLookup` reconciliation;
  - one route-delegated capability: a scratch file write keyed by `action_id`, `ReconciliationKind::None`.

  After Arris retires S13/S14 (T-09918 proposal D1), this host and Foundry's `proc.exec` are the delegated route's exercisers.
- **Suite.** `conformance/agent_effect_suite.py` (Python stdlib, black-box over the socket, SIGKILLing the served process where a class says so) plus `conformance/agent_break_proxy.py`.

Classes, each proved **red** under the break proxy:

| Class | What it checks |
|---|---|
| `envelope` | as in cardo-wire §1 |
| `direct_only` | a proposal with resident identity refuses `resident_caller_in_process_only` |
| `admission_refusal` | a refused proposal has no effect and journals `Refused` |
| `one_use` | a second consume → `dispatch_token_spent` |
| `correlation_idempotency` | a re-propose with the same correlation returns the same `action_id` and **never adds an effect**. Checked with no crash, and across SIGKILL at each point, with this expected effect count: after `Proposed`, **0** (it reopens as `Refused`); after `Running` mid-provider, **1**; after `OutcomeKnown` and before `DeliveryPending`, **1**. A re-propose that arrives while the original is in `Running` or `OutcomeKnown` gets `{in_flight: true}`. |
| `reopen_transitions` | after each SIGKILL point above, the reopened status matches the §3.5 table |
| `uncertain_no_replay` | SIGKILL while `Running` → `OutcomeUncertain`, effect count 1 |
| `reconcile` | an uncertain route-host write whose receipt exists → `action.reconcile` → `OutcomeKnown` → `DeliveryPending` |
| `delegated_recovery` | the executor "restarts" while the server lives: a new connection, the old authorization discarded. `abandon` settles a `DispatchPrepared` record to `Refused` and a `Running` record to `OutcomeUncertain`, and a following delegated proposal gets the slot. |
| `concurrent_delegated` | two concurrent-mode authorizations held at once; both consume and complete; a second consume of either refuses `dispatch_token_spent`. `delegated_recovery` runs in both modes. |
| `delivery_ack` | `outcome_sequence` from propose/complete/lookup is accepted by `delivered`; a record whose caller never calls `delivered` stays in `unresolved` |
| `unresolved_exact` | the listed set equals every non-terminal record, including crash-produced `OutcomeUncertain` and `DeliveryPending` |

Two properties are not wire properties and are covered by Rust tests in `cardo-agent`:
- the retired-steering suppression for resident callers (`lib.rs:652-662`), in the harvested `tests.rs`;
- **a new test** that `retire` deletes the correlation row in the same transaction as its record.

**B1 acceptance:**
- `just conformance` runs both suites. Every class is green on `cardo-proof serve` and red under its break.
- Arris `just check` and prototype conformance stay green at the B1 cardo pin, since Arris inherits the §3.5 reopen changes.

## 4. Phase B2: Foundry adoption

### 4.1 Retry risk: REPRODUCED
**The mechanism:**
- `foundry/host/src/kernel.ts:187-189` re-sends a kernel call once if the kernel exited mid-call.
- `watch.set` inserts a fresh `w-<uuid>` on every call (`foundry-domain/src/store.rs:57-69`).

**B2-R result** (mable@foundry:T-09921, artifacts at `/Users/lherron/praesidium/var/wrkq-artifacts/T-09921/b2r/`):
- Setup: installed Foundry on a scratch root. An interposer on `kernel.sock` forwarded `watch.set`, read the kernel's `ok` reply (so the commit was proven), then SIGKILLed the kernel and dropped the host connection. The host's resend landed after recovery.
- Runs `run2` and `run3`: **two watch rows each** (2 of 2). The caller received the second id; the first is an orphan that the matcher still steers on.
- Negative control `ctl1`: the kill landed before the request, and there was **one row**. The resend is therefore needed, and the fix is deduplication (§4.2), not removing the resend.

`b2r.sh` and `interpose.py` are repeatable; T1 reuses them unchanged.

### 4.2 Placement
- **`foundry-kernel`** (Rust, already a cardo product) composes a `cardo_agent::HostExecutor` with:
  - **`FoundryCatalog`**, derived from the `foundry.tools` table (`foundry-domain/src/lib.rs:542-667`), with descriptors carrying the real `effect_kind`: `Read` for `situation.read`/`watch.list`, `NativeMutation` for writes;
  - **`Admission`** = always `Proceed`. Foundry contract §0 says "no approvals, gates or security theater", and this preserves it;
  - **a `CapabilityProvider`** that runs the operation through the kernel's own `KernelClient`;
  - **`SqliteActionStore`** at `<state-root>/foundry/agent-journal/`.

  It serves the effect wire at `agent.sock`, next to `kernel.sock`, and runs the §3.5 startup reconciliation before serving it.
- **Idempotent mutations.** Every `NativeMutation` operation takes `operation_key = action_id`.
  - Each domain database (`foundry.db`, `fitkit.db`) gains one table, `operation_receipts(operation_key PRIMARY KEY, operation, result_json, at)`.
  - It is written **in the effect's own transaction**. A repeat with the same key returns `result_json` without re-applying, and `reconcile` (`ReconciliationKind::ReceiptLookup`) reads it.

  A receipt carrying the result is needed, not per-operation unique constraints, for three reasons:
  - several operations fail on a repeat by returning the **wrong result** rather than a duplicate row;
  - a delete leaves no row to key on;
  - the action journal is a separate SQLite file, so the receipt must be atomic with the effect.

  The set (mable@foundry:T-09921):

  | Kind | Operations |
  |---|---|
  | `NativeMutation` | `watch.set`, `watch.remove`, `fitkit.configure`, `fitkit.dispose`, `fitkit.start`, `fitkit.skip` |
  | `ExternalEffect` (harmless on repeat) | `providers.reload` |
  | `Read` | `situation.read`, `watch.list`, `fitkit.catalog`, `fitkit.status`, `fitkit.ledger`, `fitkit.queue` |

  Every fitkit write is one `FitkitStore` transaction, so every write can take a key.
- **`proc.exec`** from the seat is a delegated capability with `delegated_dispatch: "concurrent"` and `ReconciliationKind::None`. Whether a shell command ran cannot be reconciled after the fact.
  - Host-originated children (the host's own tmux) are not agent effects and stay outside the journal.
  - Terminal delegated records retire under the existing 10,000 / 7-day FIFO. Uncertain ones persist per §3.5.

### 4.3 Seat, host and fencing
- **Seat** (`seat.ts:152-161`). `execute(toolCallId, …)` stops discarding `toolCallId`, and the effect-channel call carries `{operation, arguments, call: toolCallId}`.
- **Host** (`kernel.ts`):
  - `kernel.op` for tool calls becomes `action.propose` with `route: host`;
  - `correlation = {conversation: <current Pi continuation key>, turn: <omitted unless already known>, call}`, **fixed once per call** (§3.2). A resend reuses the same correlation, so a turn id that arrives late can never change the key.
  - the blind resend becomes a re-propose with the same correlation, which §3.3 makes safe.
- **Fencing** (answers F1). Foundry is a direct caller (§3.1).
  - **New work** from a retired seat is refused *before* `propose` by the existing effect-channel generation fence. It checks the connection's generation on every call and destroys stale connections (`effects.ts:87-106,138-144`).
  - **In-flight work** crossing a retirement is not suppressed. It settles as an ordinary effect of that seat: Foundry scopes durable effects by seat id, not generation (`store.rs:57-69` keys watches by `seat`).
  - Its projection is **never presented as a current tool result**. No ack can arrive, because the seat that would acknowledge it is gone, so the record stays `DeliveryPending`. The successor sees it only through `unresolved`, as history (§4.4).
  - r1's claim that `host.instance` suppresses late completion is withdrawn; `host.instance` is removed.
  - *Rationale for not using resident fences:* making Foundry a complete-resident caller would require mirroring broker turn brackets into `HostControl::submit_turn`, which mints its own turn ids and keeps its own FIFO (`lib.rs:813-837`). That duplicates the broker's turn ownership.
- **`proc.exec`** (`children.ts:80-105`):
  - `effect_gate_admitted` → `action.propose` with `route: delegated` + `action.consume`, before `open`;
  - child exit → `action.complete` while the host still holds the authorization;
  - **host start** → the kernel has already reopened (Running → `OutcomeUncertain`, DispatchPrepared → `Refused`), so the host reads `action.unresolved`. The `abandon` table applies only to records still live on a surviving kernel, which Foundry does not produce, and `complete` is never used. Each `OutcomeUncertain` shows in `foundry doctor` and is never re-run.
  - **The same pass also settles the matching receipt file** as terminal-uncertain. Today no one reconciles receipt files, and more than 64 unresolved ones refuse **all** child admission, including host tmux (`children.ts:163-173`) [source-based latent wedge, not reproduced].

  The lease, guard and gate mechanics are unchanged.
- **Unchanged:** Pi, harness-broker, HRC join, tmux attach, `host.json`.

### 4.4 Delivery and surfacing (answers F4)
- **Acknowledgment point.** The effect channel gains one seat-to-host message, `effect.ack {call}`. The seat sends it inside the Pi tool's `execute`, after the result arrives and immediately before `execute` returns it to Pi.
  - The host calls `action.delivered` with the `outcome_sequence` it received with the result only on that acknowledgment.
  - A seat death between the host's send and the acknowledgment leaves the record `DeliveryPending`.
  - This means "returned to the Pi tool", not "read by the model".
- **Surfacing.** Undelivered and uncertain actions are not told to the model on their own. This is the same shape as the Codex finding, [proved:T-09918].
  - The respawn orientation turn (`host.ts:223-228`) receives the `unresolved` list, explicitly including settled-but-undelivered (`DeliveryPending`) records.
  - A model-level retry after a host-death tool error has a new call id, and so a new correlation. This list is the whole defence against the model redoing an effect it never saw.
  - The list is labelled with each action's correlation (conversation, turn, call) as history.
  - **Delivered through history** (answers F9) requires the same kind of recipient evidence as `effect.ack`:
    - the orientation input that carried the list must reach `turn.completed` in the seat's broker ledger;
    - only then does the host mark the listed `DeliveryPending` records `delivered`.
  - If Foundry leaves the list out of the prompt, or the orientation turn fails, the records stay `DeliveryPending` and appear in the next list. **Availability alone never marks `Delivered`.**
  - Such records are non-terminal, so they are not retired. That accumulation is bounded by crash count, and this spec accepts it (§3.5).

### 4.5 B2 acceptance (installed scratch root; readback from journal, sqlite and host evidence)
- **T1.** Rerun B2-R after the change: exactly one `watches` row; the journal shows one action. After the seat acknowledges, the action is `Delivered`.
- **T1b.** Kill the seat between the host's send and the acknowledgment: the action stays `DeliveryPending` and appears in the next orientation's list. It becomes `Delivered` only after that orientation turn's `turn.completed`. If the orientation turn fails, it stays `DeliveryPending`.
- **T2.** Host SIGKILL during a gated seat `proc.exec`. This also ends the kernel (stdin EOF). Pass when, after both restart:
  - the reopened journal shows the action `OutcomeUncertain`;
  - the host's startup pass lists it, settles its receipt file terminal-uncertain, and shows it in doctor;
  - it is not re-run;
  - a following `proc.exec` is admitted.

  The pre-change baseline is owed at B2 dispatch, because it needs a real seat turn: the host accepts one `seat.hello` per generation. The live-server executor-restart path is covered by the `delegated_recovery` library class, not by T2.
- **T3.** Kernel SIGKILL mid-`Running` on a kernel-op tool: reopen gives `OutcomeUncertain`, startup `ReceiptLookup` reconcile gives `OutcomeKnown` → `DeliveryPending`, with no second effect.
- **T4.** Pi `toolCallId` is unique across a `seat.respawn` that continues the same session: no correlation collision [unproved until run].
- **T5.** `just acceptance` K1-K10, including K10 attach over ghostmux, with no regression.

## 5. Language boundary

| Artefact | Kind | Where |
|---|---|---|
| `cardo-agent-contracts`, `cardo-agent` | Rust library | cardo workspace |
| Effect wire v1 | Wire contract for direct callers, graded by a stdlib-Python suite | `cardo/docs/cardo-agent-v1.md` §3 + `conformance/` |
| Foundry wire client | ~one TypeScript module in `foundry/host/src` | Foundry. Not a shared package until a second Bun consumer exists. |
| harness-broker protocol | Existing wire; unchanged | agent-spaces |

## 6. Contract/code drift: explicit decisions required
These were found in Arris [obs]. Phase A carries each one unchanged. Lance ruled all four on 2026-09-30 (last column).

| # | Drift | Evidence | Ruling needed before | Recommendation | Ruling (2026-09-30) |
|---|---|---|---|---|---|
| X1 | Attached-client requests are allow-and-log; `codex-prototype-v1.md` §6.0 requires gate, normalize or refuse. | `turn.rs:3940-3985`, commit `6e43a1fd` "fix(codex): allow and log attached client requests", test `every_attached_method_is_allow_and_log` | §7 (the Codex proxy re-implements this admission) | Amend §6.0 to match the deliberate code, or restore the gate. | **Amend.** Allow-and-log is the contract. |
| X2 | The contract says serial capability dispatch per workspace (§7); the code runs `HOST_SERVICE_WORKERS=8`, with only configured MCP serial. | `codex-prototype-v1.md:509-513`; `agent-host/src/lib.rs:982` | B1 (the wire exposes the concurrency) | Amend the contract to the pool: route-host actions may run concurrently; delegated actions are serial (see §4.3 slot fit). | **Pool.** Route-host actions run concurrently on the worker pool. Delegated actions follow §3.3a: `serial` by default (Arris's configured MCP, unchanged), with `concurrent` opt-in per descriptor (Foundry bash). B1 exposes this. |
| X3 | Detach does not resolve or transfer outstanding approvals (contract §8.1). | `codex-prototype-v1.md:593-595`; no implementing code found | §7 | Carry into the §7 TUI-proxy design. | **In the proxy.** A required element of the §7 design (T-09918), not Phase A or B. |
| X4 | `foundry-foundation-readiness-v1.md` names `crates/nonvisual-resident-product`, which does not exist. | `…readiness-v1.md:52` | A (the contract names the crates being harvested) | Mark that row superseded by this spec. | Done (arris 4a0326d0). |

## 7. Arris Codex placement (separately gated, not specified here)
The design is `arris/architecture/proposals/codex-app-server-child.md` (arris `16c118fc`, r1, under review at daedalus@arris:T-09918).

**This spec fixes only its interface to `cardo-agent`:**
- The Codex adapter is a **resident, in-process** caller of `HostExecutor::invoke`, `DelegatedExecution` and `unresolved`.
- It records `correlation = {conversation: thread_id, turn: turn_id, call: host callId}` at admission.
- Its recovery states are this spec's §3.5, by reference.

**Proved** [proved:T-09918, final report `/Users/lherron/praesidium/var/wrkq-artifacts/T-09918/REPORT.md`]:
- host-executed `item/tool/call` with durable-before-response;
- host-answered approvals under `approvalPolicy=untrusted`;
- `turn/interrupt`;
- kill mid-tool → `thread/resume` → exactly once;
- the TUI proxy with id remapping and sole-responder filtering (`runs/pinned-tui`).

**Unproved:** the configured-MCP stdio proxy; ChatGPT sign-in end to end.

**Dependency:**
- It depends on Phase A as a **preference**, so that parity baselines are not confounded.
- It does **not** depend on Phase B.

**Items that design must settle** (from the crash and TUI proofs):
- **R1.** Reconciliation keys on the journal's correlation, never on Codex readback (§3.2).
- **R2.** An effect that settled before the crash is not visible to the model on resume. The adapter decides whether and how to surface it on the next turn.
- **R3.** The resumed turn reads `interrupted`. The adapter must not treat that as "no effect happened". It consults `unresolved` or the journal for that (thread, turn).
- **R4.** Token refresh at any time. The Arris design marks it not applicable in v1 (credentials unchanged).
- **R5.** Connection-scoped client requests (e.g. `thread/unsubscribe` on detach) are answered by the proxy, never forwarded to the host's only child connection.
- **R6.** A thread with no turns has no rollout, and `thread/resume` fails. The resident persists a first turn before any attach or resume.

**Display note.** The TUI renders a host-declined command as "Ran". This is display fidelity only; the effect was refused.

**Gates:**
- X1 and X3 ruled.
- The configured-MCP proxy proved, or that route retired (Arris proposal D1).
- A **one-build packaging gate**: the child's sibling `codex-code-mode-host` comes from the same build as the pinned core. Today's install copies it from npm 0.159.1. Without it, dynamic tools are never called (`runs/pinned-tools-no-code-mode-host`).
- The A0 baseline exists.

**Acceptance:** Arris's own composition passes its crash and delegated scenarios with Codex as a child (V6), plus A2 parity against A0.

## 8. Open questions for review
- **Q1.** Separate `agent.sock` vs a generic extension hook in `cardo_runtime::wire`. This draft chooses the separate socket so that `cardo-runtime` stays ignorant of agents; the cost is ~40 duplicated envelope lines.
- **Q2.** Answered in r2 (§4.3): direct callers get no retirement suppression; in-flight effects settle as history and are surfaced, not delivered.
- **Q3.** Answered (§3.3a): Foundry needs concurrent delegated dispatch. It is declared per capability, and serial stays the default.

## 9. Review responses

### r1 → r2 (EN-21280)
- **F1, accepted. The claim is withdrawn, not patched with new machinery.**
  - r1 asserted that `host.instance` suppresses a direct caller's late completion; `rules.rs:70-97` and `lib.rs:651-656` show it does not.
  - r2 makes the wire direct-only and removes `host.instance`/`host.stop` (§3.1).
  - It states the actual Foundry predicate (§4.3): new work from a retired generation is refused before `propose` by `effects.ts`; in-flight work settles as an ordinary effect and is never presented as a current result.
  - The "not presented as current" half is testable (T1b), not asserted.
- **F2, accepted.**
  - §3.5 gives every non-terminal status an explicit reopen disposition using only transitions `journal.rs:761-772` already allows.
  - It names the reconciliation trigger (the consumer at startup, plus `action.reconcile`).
  - `unresolved` is now every non-terminal record.
  - `reopen_transitions` and `unresolved_exact` cross the `Proposed` and `OutcomeKnown` crash points.
- **F3, accepted.**
  - Recovery never uses `complete`. The executor-restart table uses `abandon`, which needs only `action_id` (`configured_mcp.rs:820-872`).
  - A journal-owner restart is handled by reopen.
  - `delegated_recovery` and T2 exercise that path.
- **F4, accepted.**
  - The window is reachable in Foundry's routine path, not only in a crash. `seat.respawn`'s retire step SIGKILLs the seat after quiesce (`seats.ts:772-790`), and the 10-minute quiesce timeout interrupts a turn that may have a tool result in flight (`seats.ts:743-762`).
  - `delivered` now means recipient-acknowledged (§3.4). The fix is the smallest one available: one seat-to-host `effect.ack` message on the existing effect channel (§4.4). T1b covers the send-before-ack window.
  - `outcome_sequence` is persisted and returned (§3.3).
- **F5, accepted.** Correlations co-retire with their record in one transaction, and the replay guarantee covers live records only (§3.2). Daedalus withdrew the unconditional-replay demand in EN-21316 and requires no tombstones.
  - He also rejected my non-reachability argument, correctly: byte-pressure retirement (`journal.rs:166-178`) can retire a terminal without the 7-day or 10,000-terminal conditions.
  - r3 withdraws that argument and states the post-retirement case as a new proposal (§3.2).
  - The only effect-duplication paths the products actually use are Foundry's in-process resend and Arris's in-turn re-entry. Both operate on live records.

### r2 → r3 (EN-21316; not re-reviewed)
Each correction is the minimal one; none adds machinery.

- **F6, accepted.** Re-propose now answers `{in_flight: true}` for both `Running` and `OutcomeKnown`, because ordinary execution passes through `OutcomeKnown` before projecting (`lib.rs:649-704`). The `correlation_idempotency` expectations are corrected per kill point: `Proposed` → 0 effects; `Running` and `OutcomeKnown` → 1.
- **F7, accepted.** At reopen, the projection is rebuilt from inline bytes or from a rehydrated capture, and an omitted value uses the existing `effect_known_capture_omitted` projection (§3.5). A storage marker is never projected as provider output.
- **F8, accepted.** This is a real existing defect: `reconcile_uncertain` hard-codes `externally_effected` (`lib.rs:489`). The fact now comes from the descriptor's `effect_kind`, as in normal execution. Arris inherits the fix in B1.
- **F9, accepted.** Delivered-through-history requires the orientation turn's `turn.completed` in the seat's ledger, not mere availability. Otherwise the records stay `DeliveryPending` (§4.4, T1b).
- **F10, accepted.** Foundry's kernel dies with its host (`main.rs:360-366`). T2 is rewritten as both processes restarting, with reopen first. The executor-only `abandon` path is a library and wire property, covered by `delegated_recovery`.

**No disagreement remains with the r2 ruling.** The open item is procedural: r3's corrections are unreviewed, and Lance rules on accepting r3 (§10).

## 10. Status for Lance
- **Not approved by Daedalus.** Both review rounds rejected. Every named flaw (F1-F10) has a correction in r3, and no flaw is disputed.
- **Unreviewed in r3:** the F6-F10 corrections and the folded addenda text. Daedalus had already reviewed the addenda content in EN-21316 and found no blocker.
- **Recommendation:** accept r3 as the spec for Phase A dispatch now. Phase A is untouched by F6-F10: every r3 correction lands in B1/B2.
  - **Phase A needs no further review.** Daedalus found no flaw in Phase A in either round.
  - **The B1/B2 corrections can be checked by their own conformance classes** before the Foundry work is dispatched, in place of another paper round.
- Implementation still needs its own dispatch. Nothing here authorizes it.
