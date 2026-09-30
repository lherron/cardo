# cardo-agent v1: shared effect authority for agent tool calls

Status: **DRAFT r1, for Daedalus review**. T-09920. Author: mable@cardo:T-09920.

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

### 3.2 New durable correlation (the only Phase B model addition)
Arris's call idempotency today is an in-memory cache keyed on (thread, turn, call) (`arris-codex-adapter/src/dynamic_tools.rs:183-217`) [obs]. It does not survive a restart. B1 adds:
- **`ActionRecord.correlation: Option<Correlation>`**, where `Correlation = {conversation: String, turn: String, call: String}`. Serde `default` + `skip_serializing_if = "Option::is_none"`, so Arris journals without it serialize byte-identically.
- **A table `action_correlations`** with `conversation, turn, call` as the primary key and an `action_id` column. It is written in the **same transaction** as the action's `Proposed` event.
- **The correlation is recorded by the host at admission** from values the product adapter supplies. **It is never read back from the provider for reconciliation.**
  - [proved:T-09918]: after a Codex child is killed mid-dynamic-tool, `thread/read` shows the turn `interrupted` with no `dynamicToolCall` item.
  - The rollout holds only the model-level `custom_tool_call` (`call_…`) with no output. The host-facing callId (`exec-…`) never reaches the rollout.

### 3.3 Operations
All ops take closed schemas (unknown fields → `invalid_input`).

| Op | Args | Result |
|---|---|---|
| `action.propose` | `{caller: CallerContext, capability, target: CommandTarget, input, correlation?, route: "host" \| "delegated"}` | See the three result shapes below. |
| `action.consume` | `{authorization}` | `{final_input}`. Refusals: `dispatch_token_spent`, `unknown_dispatch_token`, fence codes. |
| `action.complete` | `{authorization, outcome: {kind: "known", result} \| {kind: "uncertain", reason}}` | `{record, projection?}` |
| `action.delivered` | `{action_id, outcome_sequence}` | `{record}` |
| `action.abandon` | `{action_id, reason: AbandonReason}` | `{record}` |
| `action.lookup` | `{action_id}` or `{correlation}` | `{record}`, or `unknown_action` |
| `action.unresolved` | `{}` | `{records}`: every record in `DispatchPrepared`, `Running`, `OutcomeUncertain` or `DeliveryPending` |
| `host.instance` | `{actor_instance_id}` | Calls `retire_instance(Some(id))` + `resume_admission` (`lib.rs:135-146`). |
| `host.stop` | `{}` | Calls `HostHandle::stop`. |
| `events.subscribe` | first request on a connection | `HostEvent` stream with `EventBus` semantics: bounded, durable before fan-out, and `Gap` markers for coalesced progress (`agent-host/src/events.rs:37-126`). |

`action.propose` has three result shapes:
- `route: host`, the host runs the provider → `{action_id, record, projection?}`.
- `route: delegated`, the caller runs the effect → `{action_id, disposition: "proceed", authorization, final_input}`.
- Either route → `{action_id, disposition: "refuse" | "defer", refusal?}`.

**Correlation re-propose.** A `propose` whose correlation already exists returns that action's current record and **never re-admits or re-executes**:
- `Delivered` or `DeliveryPending` → the recorded projection;
- `OutcomeUncertain` → `{uncertain: true}`;
- `DispatchPrepared` → the existing authorization, only if its token is unspent and its fences are still current; otherwise abandon it as `NotDispatched` and return `{refused: "stale_dispatch"}`.

The one-use token semantics are unchanged (`agent-host/src/configured_mcp.rs:606-676`).

### 3.4 Reference host and conformance
- **Reference host.** `cardo-proof serve --agent-socket PATH` composes a `cardo_agent::HostExecutor` over nonvisual-domain operations. It exposes one route-host capability (a kernel write with receipt-lookup reconciliation) and one route-delegated capability (a scratch file write keyed by `action_id`).
- **Suite.** `conformance/agent_effect_suite.py` (Python stdlib) plus a break proxy, `conformance/agent_break_proxy.py`.

Classes, each proved **red** under the break proxy:

| Class | What it checks |
|---|---|
| `envelope` | as in cardo-wire §1 |
| `admission_refusal` | a refused proposal has no effect and journals `Refused` |
| `one_use` | a second consume → `dispatch_token_spent` |
| `correlation_idempotency` | a re-propose with the same correlation → same `action_id`, effect count 1, including across a host SIGKILL between effect and response |
| `uncertain_no_replay` | SIGKILL while `Running` → on restart, `unresolved` lists it `OutcomeUncertain` and the effect count stays 1 |
| `reconcile` | `ReceiptLookup` confirms → `OutcomeKnown` → `DeliveryPending` |
| `retired_generation` | `host.instance` bump, then a late `complete` → recorded, suppressed as `retired_binding_after_effect` (`lib.rs:652-662`) |
| `unresolved_exact` | the listed set equals the ground truth |

**B1 acceptance:** `just conformance` runs both suites. Every class is green on `cardo-proof serve` and red under its break.

## 4. Phase B2: Foundry adoption

### 4.1 Retry risk: reproduce first [unproved]
**The risk:**
- `foundry/host/src/kernel.ts:187-189` re-sends a kernel call once if the kernel exited mid-call.
- `watch.set` inserts a fresh `w-<uuid>` on every call (`foundry-domain/src/store.rs:57-69`).
- So a kernel death after the SQLite insert and before the wire response should produce two watches.

This is inferred from source and not reproduced.

**B2-R, the reproduction.** It runs before any Foundry code change, on a scratch root with the installed Foundry:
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

  It serves the effect wire at `<root>/.../agent.sock`, next to `kernel.sock`.
- **Idempotent mutations.** Every `NativeMutation` Foundry operation takes `operation_key = action_id` (the pattern of `arris-agent-scratch` `mcp/mod.rs:1-11`) and is idempotent under it.
  - `watch.set` stores the key under a unique constraint and returns the existing id on a repeat.
  - `reconcile` looks the key up (`ReconciliationKind::ReceiptLookup`).
  - This is the Foundry domain change B2 requires.

### 4.3 Seat and host
- **Seat** (`seat.ts:152-161`). `execute(toolCallId, …)` stops discarding `toolCallId`, and the effect-channel call carries `{operation, arguments, call: toolCallId}`.
- **Host** (`kernel.ts`):
  - `kernel.op` for tool calls becomes `action.propose` with `route: host`;
  - `correlation = {conversation: <current Pi continuation key>, turn: <host's current broker turn id>, call}`;
  - the blind resend becomes a re-propose with the same correlation, which §3.3 makes safe.
- **Caller context.** Foundry proposes as a **direct caller**: `CallerContext` with no actor, turn or call ids, so the resident fences in `rules.rs:70-97` do not apply.
  - Stale-generation protection stays where it already is: the host's effect-channel generation fence (`effects.ts:87-106`).
  - The host calls `host.instance` with the seat generation on each spawn and respawn, so a late `complete` from a retired seat is suppressed.
  - *Rationale:* making Foundry a complete-resident caller would require mirroring broker turn brackets into `HostControl::submit_turn`, which mints its own turn ids and keeps its own FIFO (`lib.rs:813-837`). That duplicates the broker's turn ownership, and the tool call can arrive before the host's asynchronous ledger pump sees `turn.started`.
- **Correlation turn when the pump lags.** The correlation still needs a turn. If the pump has not yet seen the broker's `turn.started`, the host uses the last known turn plus the call id. The call id is unique per Pi session [unproved; B2 test T4 checks it].
- **`proc.exec`** (`children.ts:80-105`):
  - `effect_gate_admitted` → `action.propose` with `route: delegated` + `action.consume`, before `open`;
  - child exit → `action.complete`;
  - host start → `action.unresolved`. Each unresolved `proc.exec` action is completed `uncertain` and surfaced in `foundry doctor`. It is never re-run.

  The lease, guard and gate mechanics are unchanged.
- **Unchanged:** Pi, harness-broker, HRC join, tmux attach, `host.json`.

### 4.4 Delivery and surfacing
- The host calls `action.delivered` after the effect channel returns the result to the seat. This is a "returned to the Pi tool" signal, not "seen by the model".
- **An outcome that settled while the seat was dead is not told to the model** (same shape as the Codex finding, [proved:T-09918]). B2 surfaces it in the respawn orientation turn, as a list of unresolved or undelivered actions (`host.ts:223-228`). Whether that belongs in Foundry's prompt is a Foundry product decision; this spec requires only that the list is available.

### 4.5 B2 acceptance (installed scratch root; readback from journal, sqlite and host evidence)
- **T1.** B2-R rerun post-change: exactly one `watches` row; the seat receives the recorded result; the journal shows one action with a single `Delivered`.
- **T2.** Host SIGKILL during a gated `proc.exec` → the restarted host lists it through `action.unresolved`, doctor shows it, and it is not re-run.
- **T3.** Kernel SIGKILL mid-`Running` on a kernel-op tool → `OutcomeUncertain` → `ReceiptLookup` reconcile → `OutcomeKnown`, with no second effect.
- **T4.** Pi `toolCallId` uniqueness across a `seat.respawn` that continues the same session: no correlation collision.
- **T5.** `just acceptance` K1-K10, including K10 attach over ghostmux, with no regression.

## 5. Language boundary

| Artefact | Kind | Where |
|---|---|---|
| `cardo-agent-contracts`, `cardo-agent` | Rust library | cardo workspace |
| Effect wire v1 | Wire contract, graded by a stdlib-Python suite | `cardo/docs/cardo-agent-v1.md` §3 + `conformance/` |
| Foundry wire client | ~one TypeScript module in `foundry/host/src` | Foundry. Not a shared package until a second Bun consumer exists. |
| harness-broker protocol | Existing wire; unchanged | agent-spaces |

## 6. Contract/code drift: explicit decisions required
These were found in Arris [obs]. Phase A carries each one unchanged. **Each needs a ruling before the phase named.**

| # | Drift | Evidence | Ruling needed before | Recommendation |
|---|---|---|---|---|
| X1 | Attached-client requests are allow-and-log; `codex-prototype-v1.md` §6.0 requires gate, normalize or refuse. | `turn.rs:3940-3985`, commit `6e43a1fd` "fix(codex): allow and log attached client requests", test `every_attached_method_is_allow_and_log` | §7 (the Codex proxy re-implements this admission) | Amend §6.0 to match the deliberate code, or restore the gate. Lance rules. |
| X2 | The contract says serial capability dispatch per workspace (§7); the code runs `HOST_SERVICE_WORKERS=8`, with only configured MCP serial. | `codex-prototype-v1.md:509-513`; `agent-host/src/lib.rs:982` | B1 (the wire exposes the concurrency) | Amend the contract to the pool. The wire states that route-host actions may run concurrently and delegated ones are serial. |
| X3 | Detach does not resolve or transfer outstanding approvals (contract §8.1). | `codex-prototype-v1.md:593-595`; no implementing code found | §7 | Carry into the §7 TUI-proxy design. |
| X4 | `foundry-foundation-readiness-v1.md` names `crates/nonvisual-resident-product`, which does not exist. | `…readiness-v1.md:52` | A (the contract names the crates being harvested) | Mark that row superseded by this spec. |

## 7. Arris Codex placement (separately gated, not specified here)
Moving Arris's Codex to a stock stdio app-server child is T-09918's recommendation to make and a later spec's job.

**This spec fixes only its interface to `cardo-agent`:**
- The Codex adapter keeps calling `HostExecutor::invoke`, `DelegatedExecution` and `unresolved` in-process.
- It records `correlation = {conversation: thread_id, turn: turn_id, call: host callId}` at admission.

**What is proved and what is not:**
- [proved:T-09918] host-executed `item/tool/call` with durable-before-response.
- [proved:T-09918] host-answered approvals under `approvalPolicy=untrusted`.
- [proved:T-09918] `turn/interrupt`.
- [proved:T-09918] host-held ChatGPT tokens with refresh at any time.
- [proved:T-09918] kill mid-tool → `thread/resume` → exactly once.
- [unproved] the configured-MCP stdio proxy.
- [unproved] the TUI proxy with id remapping.

**Dependency:**
- It depends on Phase A as a **preference**, so that parity baselines are not confounded.
- It does **not** depend on Phase B.

**Unresolved reconciliation details from the crash proof.** That spec must settle all four:
- **R1.** Reconciliation keys on the journal's correlation, never on Codex readback (§3.2).
- **R2.** An effect that settled before the crash is not visible to the model on resume. The adapter must decide whether to surface it on the next turn, and how.
- **R3.** The resumed turn reads `interrupted`. The adapter must not treat that as "no effect happened". It consults `action.unresolved` or the journal for that (thread, turn).
- **R4.** The host must answer `account/chatgptAuthTokens/refresh` at any point. Stock asks at login and the pin asks at the first turn.

**Gates:** X1 and X3 ruled; the two [unproved] items proved by T-09918; the A0 baseline exists.

**Acceptance:** the §3.4 classes pass through Arris's own composition with Codex as a child (V6), plus A2 parity against A0.

## 8. Open questions for review
- **Q1.** Separate `agent.sock` vs a generic extension hook in `cardo_runtime::wire`. This draft chooses the separate socket so that `cardo-runtime` stays ignorant of agents; the cost is ~40 duplicated envelope lines.
- **Q2.** Is direct-caller-plus-host-generation (§4.3) sufficient fencing for Foundry, given contract §0? This draft says yes.
