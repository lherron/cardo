# cardo-agent v1: shared effect authority for agent tool calls

Status: **DRAFT r2, for Daedalus review** (r1 at 714bda3 rejected in EN-21280, flaws F1-F5; the per-flaw response is in §9). T-09920. Author: mable@cardo:T-09920.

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
   - `Cargo.toml` pins cardo at the harvest revision;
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

### 3.2 Durable correlation (the only Phase B model addition)
Arris's call idempotency today is an in-memory cache keyed on (thread, turn, call) (`arris-codex-adapter/src/dynamic_tools.rs:183-217`) [obs]. It does not survive a restart. B1 adds:

**The model:**
- **`ActionRecord.correlation: Option<Correlation>`**, where `Correlation = {conversation: String, turn: String, call: String}`. Serde `default` + `skip_serializing_if = "Option::is_none"`, so Arris journals without it serialize byte-identically.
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

That last case is outside the guarantee by design. The action is terminal by then, and its caller finished with it long before retirement. Reachability is argued in §9 F5.

### 3.3 Operations
All ops take closed schemas (unknown fields → `invalid_input`). Every result that carries a record also carries `outcome_sequence` when the record has passed `OutcomeKnown`: the `JournalAck.outcome_sequence` of that append (`configured_mcp.rs:778-792`). It is persisted on the record as a serde-optional field, so it survives restart and lookup.

| Op | Args | Result |
|---|---|---|
| `action.propose` | `{caller, capability, target, input, correlation?, route: "host" \| "delegated"}` | See the three result shapes below. |
| `action.consume` | `{authorization}` | `{final_input}`. Refusals: `dispatch_token_spent`, `unknown_dispatch_token`, fence codes. |
| `action.complete` | `{authorization, outcome: {kind: "known", result} \| {kind: "uncertain", reason}}` | `{record, outcome_sequence?, projection?}`. Valid only while the in-memory slot holds that authorization (unchanged, `configured_mcp.rs:510-542,683-695`). |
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
- `OutcomeKnown` → the §3.5 reopen step has not yet run, which can only happen mid-reopen; the call answers after it runs;
- `OutcomeUncertain` → `{uncertain: true}`;
- `Running` → `{in_flight: true}`;
- `Proposed`, `Deferred`, `DispatchPrepared` → the record, with no authorization. A delegated caller that lost its authorization abandons and proposes under a **new** call id, and so gets a new correlation. The correlation is never reused.

The one-use token semantics are unchanged (`agent-host/src/configured_mcp.rs:606-676`).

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
| `OutcomeKnown` | → `DeliveryPending` | The projection is rebuilt from the persisted `provider_outcome` through the same path as `lib.rs:650-700`: binding check, output-schema validation, projector. The known effect is kept. |
| `OutcomeUncertain` | unchanged | — |
| `DeliveryPending` | unchanged | — |

**Reconciliation trigger.**
- The library consumer calls `reconcile_uncertain` for every `OutcomeUncertain` record whose descriptor declares a `reconciliation` other than `None`. It does this once after reopen, before serving new proposals.
  - Arris already does this in its reset ladder (`lifecycle.rs:142-240`).
  - The wire host does it at startup, and `action.reconcile` re-triggers it.
- Records whose kind is `None`, or whose lookup does not confirm, stay `OutcomeUncertain` as durable evidence. They are listed and surfaced, and never replayed, per readiness contract §5.
- They are not retired. The count is bounded by the number of crashes that land mid-effect, and **this spec accepts that**; it adds no manual-acknowledge transition.

**When the executor restarted but the journal owner did not** (Foundry: host restarts, kernel survives). The caller settles from `unresolved` using only `action_id`:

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
| `correlation_idempotency` | a re-propose with the same correlation → same `action_id`, effect count 1. Checked with no crash and across SIGKILL at each of: after `Proposed`; after `Running` (route host, mid-provider); after `OutcomeKnown` and before `DeliveryPending`. |
| `reopen_transitions` | after each SIGKILL point above, the reopened status matches the §3.5 table |
| `uncertain_no_replay` | SIGKILL while `Running` → `OutcomeUncertain`, effect count 1 |
| `reconcile` | an uncertain route-host write whose receipt exists → `action.reconcile` → `OutcomeKnown` → `DeliveryPending` |
| `delegated_recovery` | the executor "restarts" while the server lives: a new connection, the old authorization discarded. `abandon` settles a `DispatchPrepared` record to `Refused` and a `Running` record to `OutcomeUncertain`, and a following delegated proposal gets the slot. |
| `delivery_ack` | `outcome_sequence` from propose/complete/lookup is accepted by `delivered`; a record whose caller never calls `delivered` stays in `unresolved` |
| `unresolved_exact` | the listed set equals every non-terminal record, including crash-produced `OutcomeUncertain` and `DeliveryPending` |

Two properties are not wire properties and are covered by Rust tests in `cardo-agent`:
- the retired-steering suppression for resident callers (`lib.rs:652-662`), in the harvested `tests.rs`;
- **a new test** that `retire` deletes the correlation row in the same transaction as its record.

**B1 acceptance:**
- `just conformance` runs both suites. Every class is green on `cardo-proof serve` and red under its break.
- Arris `just check` and prototype conformance stay green at the B1 cardo pin, since Arris inherits the §3.5 reopen changes.

## 4. Phase B2: Foundry adoption

### 4.1 Retry risk: reproduce first [unproved]
**The risk:**
- `foundry/host/src/kernel.ts:187-189` re-sends a kernel call once if the kernel exited mid-call.
- `watch.set` inserts a fresh `w-<uuid>` on every call (`foundry-domain/src/store.rs:57-69`).
- So a kernel death after the SQLite insert and before the wire response should produce two watches.

This is inferred from source and not reproduced. The Foundry adoption seat, mable@foundry:T-09921, is running the reproduction now.

**B2-R, the reproduction.** It runs before any Foundry code change, on an isolated headless scratch root:
1. Start `fv` scratch.
2. Hold the kernel at the effect. Use a debugger breakpoint, or `SIGSTOP` after observing the `watches` row via `sqlite3`.
3. `SIGKILL` the kernel; the host restarts it and re-sends the call.
4. Count the `watches` rows for that label.

Record the result either way:
- Two rows means the risk is confirmed.
- One row means the risk is refuted *for that window*. B2 still proceeds under D2 for durable outcomes, and the spec's text is corrected.

The procedure and its output go into the B2 task's artifacts.

### 4.2 Placement
- **`foundry-kernel`** (Rust, already a cardo product) composes a `cardo_agent::HostExecutor` with:
  - **`FoundryCatalog`**, derived from the `foundry.tools` table (`foundry-domain/src/lib.rs:542-667`), with descriptors carrying the real `effect_kind`: `Read` for `situation.read`/`watch.list`, `NativeMutation` for writes;
  - **`Admission`** = always `Proceed`. Foundry contract §0 says "no approvals, gates or security theater", and this preserves it;
  - **a `CapabilityProvider`** that runs the operation through the kernel's own `KernelClient`;
  - **`SqliteActionStore`** at `<state-root>/foundry/agent-journal/`.

  It serves the effect wire at `agent.sock`, next to `kernel.sock`, and runs the §3.5 startup reconciliation before serving it.
- **Idempotent mutations.** Every `NativeMutation` Foundry operation takes `operation_key = action_id` (the pattern of `arris-agent-scratch` `mcp/mod.rs:1-11`) and is idempotent under it.
  - `watch.set` stores the key under a unique constraint and returns the existing id on a repeat.
  - `reconcile` looks the key up (`ReconciliationKind::ReceiptLookup`).
  - This is the Foundry domain change B2 requires.
  - The exact list of mutating operations, and any that cannot take a key, is a B2 prerequisite from T-09921.
- **`proc.exec`** is a delegated capability with `ReconciliationKind::None`. Whether a shell command ran cannot be reconciled after the fact.

### 4.3 Seat, host and fencing
- **Seat** (`seat.ts:152-161`). `execute(toolCallId, …)` stops discarding `toolCallId`, and the effect-channel call carries `{operation, arguments, call: toolCallId}`.
- **Host** (`kernel.ts`):
  - `kernel.op` for tool calls becomes `action.propose` with `route: host`;
  - `correlation = {conversation: <current Pi continuation key>, turn: <host's current broker turn id, or the last known one if the ledger pump lags>, call}`;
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
  - **host start** → `action.unresolved`, then the §3.5 executor-restart table (`abandon` only, never `complete`). Each resulting `OutcomeUncertain` shows in `foundry doctor` and is never re-run.

  The lease, guard and gate mechanics are unchanged.
- **Serial slot fit [unproved, B2 prerequisite].** The delegated route holds one serial slot per host and waits at most 30 s for it (`configured_mcp.rs:27-60,477-501`). A long-running `proc.exec` would therefore delay a concurrent one, and fail it after 30 s. T-09921 must establish whether Pi issues concurrent bash calls in Foundry's seat. If it does, B2 needs a spec amendment (per-capability slot) before implementation.
- **Unchanged:** Pi, harness-broker, HRC join, tmux attach, `host.json`.

### 4.4 Delivery and surfacing (answers F4)
- **Acknowledgment point.** The effect channel gains one seat-to-host message, `effect.ack {call}`. The seat sends it inside the Pi tool's `execute`, after the result arrives and immediately before `execute` returns it to Pi.
  - The host calls `action.delivered` with the `outcome_sequence` it received with the result only on that acknowledgment.
  - A seat death between the host's send and the acknowledgment leaves the record `DeliveryPending`.
  - This means "returned to the Pi tool", not "read by the model".
- **Surfacing.** Undelivered and uncertain actions are not told to the model on their own. This is the same shape as the Codex finding, [proved:T-09918].
  - The respawn orientation turn (`host.ts:223-228`) receives the `unresolved` list, labelled with each action's correlation (conversation, turn, call) as history.
  - The host then marks the orientation-delivered `DeliveryPending` records `delivered`.
  - Whether the list belongs in Foundry's prompt text is a Foundry product decision; this spec requires only that it is available.

### 4.5 B2 acceptance (installed scratch root; readback from journal, sqlite and host evidence)
- **T1.** Rerun B2-R after the change: exactly one `watches` row; the journal shows one action. After the seat acknowledges, the action is `Delivered`.
- **T1b.** Kill the seat between the host's send and the acknowledgment: the action stays `DeliveryPending` and appears in the next orientation's list.
- **T2.** Host SIGKILL during a gated `proc.exec`, kernel alive: the restarted host abandons it to `OutcomeUncertain` via §3.5; it is shown in doctor and not re-run. A following `proc.exec` gets the slot.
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
These were found in Arris [obs]. Phase A carries each one unchanged. **Each needs a ruling from Lance before the phase named.**

| # | Drift | Evidence | Ruling needed before | Recommendation |
|---|---|---|---|---|
| X1 | Attached-client requests are allow-and-log; `codex-prototype-v1.md` §6.0 requires gate, normalize or refuse. | `turn.rs:3940-3985`, commit `6e43a1fd` "fix(codex): allow and log attached client requests", test `every_attached_method_is_allow_and_log` | §7 (the Codex proxy re-implements this admission) | Amend §6.0 to match the deliberate code, or restore the gate. |
| X2 | The contract says serial capability dispatch per workspace (§7); the code runs `HOST_SERVICE_WORKERS=8`, with only configured MCP serial. | `codex-prototype-v1.md:509-513`; `agent-host/src/lib.rs:982` | B1 (the wire exposes the concurrency) | Amend the contract to the pool: route-host actions may run concurrently; delegated actions are serial (see §4.3 slot fit). |
| X3 | Detach does not resolve or transfer outstanding approvals (contract §8.1). | `codex-prototype-v1.md:593-595`; no implementing code found | §7 | Carry into the §7 TUI-proxy design. |
| X4 | `foundry-foundation-readiness-v1.md` names `crates/nonvisual-resident-product`, which does not exist. | `…readiness-v1.md:52` | A (the contract names the crates being harvested) | Mark that row superseded by this spec. |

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
- **Q3.** The serial-slot fit for `proc.exec` (§4.3). This is a B2 prerequisite, not a B1 question.

## 9. Response to EN-21280 (r1 rejection)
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
- **F5, accepted in part; the "permits another effect" branch is challenged.**
  - **Accepted: bounded metadata, and no dangling mapping.** A correlation now co-retires with its record in one transaction. It can never point at a retired record, and its storage is bounded by the existing record limits (§3.2). A Rust test covers the co-deletion (§3.6).
  - **Accepted: the replay promise is stated only for live records.** The unconditional wording in r1 is gone.
  - **Challenged: that removing the mapping at retirement "permits another effect" in any reachable run.** A re-propose has exactly two sources, and both are bounded to the lifetime of the call:
    1. **Foundry's bridge resend of an in-flight call.** It happens once, after a ≤30 s gate hold (`kernel.ts:187-189`, `CALL_TIMEOUT` 30 s).
    2. **Arris's adapter re-entry for a Codex callback within one live turn** (`dynamic_tools.rs:183-217`).

    Retirement needs the record to be terminal **and** either 7 days old or behind 10,000 newer terminal actions. Reaching that within a call's 30 s lifetime would take roughly 330 terminal actions per second. Each product runs one agent seat, whose tool calls come from model turns at a far lower rate.
  - Correlations embed a per-session call id that the provider never reissues (Codex `exec-…`, Pi `toolCallId`; T4 checks Pi across respawn). So a post-retirement proposal cannot be a retry of the retired one.
  - r2 therefore adds no retention machinery for correlations (no tombstones, no new refusal code, no retirement-crossing wire class). If you hold that this branch is reachable, please name the caller and path that re-presents a correlation after its record retires.
