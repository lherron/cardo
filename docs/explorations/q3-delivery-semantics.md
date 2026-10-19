# Q3: delivery promises per effect

Status: r2, 2026-10-19, clod@cardo:T-11383. r2 corrects §2.1 and §4.5: under the T-07407 ruling, the key alone is the dispatch identity, so a reused key replaying is intended, not a defect (mable, EN-32387). Finding P2 in `pre-hrc-cardo-gaps.md` §2, with no code. S0 (T-11390) and S3's external-effect mode (§1) rest on it. Sources, all read-only:
- hrc-runtime at `3663ffa4`;
- agent-control-plane at `4571dcb`, which now holds the mail injector (`packages/hrc-mail-injector`, formerly hrc-runtime's `hrc-mail-kicker`);
- agent-spaces at `35ec1a92` (the harness broker);
- wrkq at `f6b4d58`;
- the incidents T-09875, T-08394, T-08401 and T-10233.

HRC facts I could not settle from source were answered by mable@hrc-runtime:primary (EN-32373, answer EN-32378), from source and from read-only queries of the live `state.sqlite` over the last 7 days.

## 0. The answer

| Effect | Promise | What makes it hold | Consumer sees on a duplicate | Consumer sees on a loss |
|---|---|---|---|---|
| **Pane input** (tmux `send-keys -l`) | **At most once per write.** Uncertainty is surfaced, and nothing retries automatically once the body may have been written. A submission made of two writes (text, then Enter) can stop between them. | For mail, an intent row is opened before the write, and typed write evidence (`not_written` / `possibly_written`) is the only thing that releases a retry. Raw literal input is generation-fenced but has no key and no intent, and holds only because no caller retries it (§1.4). | The injector never produces one. A higher layer that re-dispatches (an ACP run re-launch) would type the body again, and nothing would dedupe it. A partial write leaves the prompt typed but not submitted. | The envelope stays `pending` with no receipt. At 24 h, wrkq fails it `undeliverable` (`envelope_ttl_expired`) and the sender is told. An *uncertain* write looks the same to the sender, and the body may in fact be in the pane. |
| **Dispatch and steer** (HRC turn admission) | **At least once from the caller, deduplicated by key.** Inside HRC, the actuation is at most once. | Live (format 1): `runs` is unique on `(host_session_id, dispatch_idempotency_key)`. The key is the sole dispatch identity (T-07407). Built but unused: `steer_contributions` (write-ahead, sealed `ambiguous` after a crash) and format-2 `inputs`. | The same key returns the stored run, and no second turn is created. Nothing compares request contents, so a reused key with a different body also replays the stored run, by ruling (§2.1). | A lost response is safe to retry with the same key. A caller that mints a new key per retry gets no dedupe (T-10233). Today no live caller sends a key to steer. |
| **Receipts** (wrkq presentation) | **Idempotent at wrkq**, once the envelope has been presented. | `envelope_presentations` is unique on `(envelope_uuid, drive_attempt_id)`. The injector passes its intent's `presentationId` as `drive_attempt_id`. | The envelope is returned unchanged, and exactly one receipt exists. | The envelope stays `pending`. The reconciler re-derives the landing from the mirrored broker stream and replays the same id. If no evidence is ever found, the 24 h expiry fails it falsely (T-09875). |

The rule under all three: **an effect that may have happened is never redone on time, on runtime death, on a lost response or on missing identity. Only positive `not_written` evidence releases it.** Each of the four incidents is a breach of this rule, or a gap in owning the uncertainty it leaves behind.

## 1. Pane input: at most once, with uncertainty surfaced

### 1.1 Mechanism

Every pane write is literal keystrokes, followed by Enter after a delay:
- broker: `harness/harness-broker/src/runtime/tmux.ts:216`;
- HRC: `hrc-server/src/tmux.ts:667-683` (`sendLiteral`, then `sendEnter` after `SEND_KEYS_ENTER_DELAY_MS`).

tmux returns no read-back of what the TUI consumed. A write cannot be recalled. A failure can land between the body and its Enter, or after the submit. A retry therefore always risks a second copy of the body in the agent's input.

### 1.2 Evidence is typed, and its absence means "possibly written"

The broker contract makes write evidence a typed claim about the *body*, not about model consumption (`contracts/harness-broker-protocol/src/events.ts:600-618`):
- `not_written` is a positive claim that nothing crossed the PTY;
- `possibly_written` means a write had begun;
- an omitted field "conveys NO no-write guarantee; a consumer that cannot see this field must treat the attempt as possibly written".

The broker defaults to the unsafe reading: `deliveryEvidence ?? deliveryEvidenceOf(error) ?? 'possibly_written'` (`harness-broker/src/invocation-admission.ts:222`). A `possibly_written` rejection emits no terminal `submission.rejected`, so a late native user row can still report the body consumed (:224-235).

### 1.3 How the injector holds the promise

- **Intent before effect.** `drive/delivery.ts:276-299` mints `presentationId` and opens the intent row in `hrcmail_delivery_intents` (envelope id is the primary key, `kicker-state-store.ts:71-82`) *before* `submitInjected`. A second drive for the same envelope finds the open intent and returns `skipped` (:299).
- **A lost response is uncertain, not refused.** A dispatch error that is not a definite rejection calls `markUncertain('dispatch_error')`. Only a definite rejection clears the intent (:322-335). An admission `rejected` clears it, because nothing was written (:340-343).
- **The reconciler keeps the fence** (`drive/reconcile.ts:1-27`, branches :180-250):
  - a correlated `not_written` refuses, clears and re-wakes;
  - `possibly_written`, a refusal without no-write proof, a runtime read timeout, a terminal runtime, and TTL without landing all `markUncertain` and stay `open`;
  - the open intent is subtracted from the actionable set, so the body is not written again.

### 1.4 Paths without an intent

HRC's bridge delivery (`hrc-server/src/bridge-surface-handlers.ts:383-395`) and selector literal input (`selector-message-handlers/selector-input.ts:233-238`, the non-broker branch) call `sendKeys` or `sendLiteral` directly:
- they carry no idempotency key;
- they open no write-ahead row;
- `bridge.delivered` is appended only *after* the send.

The selector route is generation-fenced (`{expectedHostSessionId, expectedGeneration}`). ACP passes its `dispatchFence`, and mobile passes `body.fences` when present. So a write can be stopped from reaching the wrong generation, but it cannot be deduplicated.

Callers (mable, EN-32378):
- `/v1/literal-input/by-selector`: ACP `real-launcher.ts:186/199`, gateway-ios `input.ts:224`, ACP `mobile.ts:2704`, and the `hrc` CLI (`live-commands.ts:65`);
- `/v1/bridges/deliver(-text)`: only the `hrc` CLI (`handlers-control.ts:220, 307`).

None of them retries. hrc-sdk's transport has no retry loop. HRCMac and HRCMobile mint a fresh `clientInputId` per send, and HRC does not dedupe on it anyway.

So these paths are **at most once only because nothing retries. HRC holds no intent for them, and a later re-dispatch by a higher layer (an ACP run re-launch) would type the body again.**

ACP's `real-launcher` sends the text and then, 200 ms later, a separate Enter. If the first write lands and the second fails, the prompt sits typed and unsubmitted. That is a partial effect, not a duplicate: the promise is at most once *per write*, and a submission made of two writes can stop between them. The broker driver has the same window, which is why its evidence contract names "a failure between the body and its Enter" (§1.2).

### 1.5 Incidents

- **T-08401: breaking the fence duplicates.** Commit `70e683c7` (T-08394's fix) made reconcile expire an intent once it was older than the 30-minute submission TTL. The expiry ran even when the intent held `possibly_written` evidence. Astra's deterministic reproduction gave `{before: open, after: expired, actionable: true, dispatchCount: 2, strikes: 1}`: a second body was written into the same seat (C-21978). The restoration in `fe30b409` gave `dispatchCount: 1, wakes: []` (C-21985). Its rule became the reconcile header: "Submission expiry is not proof of pre-write removal; only correlated `not_written` evidence may release an intent for a retry (T-08205 rev2)." The same task records the limit: "a body already injected into native input cannot be recalled by broker-held withdrawal; retain and report that limitation."
- **T-08394: uncertainty with no owner is a silent permanent loss.** 35 open intents stranded, the oldest four days old (21 `runtime_terminated_before_landing`, 5 `ttl_without_landing`, 4 `teardown`, 4 `submission.expired`, 1 `missing_submission_identity`). 33 of their envelopes were never presented to anyone, and no sender was told. Two defects carry the lesson:
  - defect 3: the documented "clear at TTL" was never implemented, and `readActionableEnvelopes` hid every open intent forever;
  - defect 2: an intent was written with empty `runtime_id` and `submission_id`, so it "can never be joined to the broker evidence that does exist".

  T-08401 then ruled that the fix is not "clear and redeliver" (that is the duplicate above). The fix is a bounded terminal that does not redo the effect: wrkq's implicit undelivered expiry at `createdAt + 24h`, committed in the ledger transaction against the receipt (T-08401 rev3 Phase B, landed as wrkq T-09261, `internal/store/envelope_lifecycle.go:56-110`).
- **T-09875: a written body without a receipt reads as a loss.** The landing observer accepted only `submission.absorbed` or `submission.executed`. A steer into a busy Claude seat emits `input.accepted{attempted_steer}` once the body is in the live turn. `absorbed` follows only if the driver correlates the echoed user row, and for plain Claude rows it often could not (`capture.warning blocked_unknown`). Of 6,944 `attempted_steer` submissions on max3, 1,241 never got any disposition. Their envelopes TTL-failed as `undeliverable` although the seat had read them and answered. The fix (`9a7423d`) made the earliest positive *write* evidence the landing fact. The lesson: an effect is done when there is evidence of the write, not evidence of consumption.

### 1.6 What a consumer sees

- **The sender** sees one receipt (`steered`, `executed`, `launch_carried`, ...) or, after 24 h, `failed: undeliverable`. Nothing on the envelope separates "never written" from "written, not proven". The intent's `uncertain_cause` and `last_evidence_kind` hold that difference, and today only the injector's store and its logs expose them (S6's `subscriptions.status` is where this belongs for cardo).
- **The reader** sees the body once, or, in the uncertain case, possibly once with no receipt. The reader never sees it twice from the injector.

## 2. Dispatch and steer: at least once, deduplicated by key

### 2.1 Keys in HRC

- **Runs.** `idx_runs_dispatch_idempotency` is a UNIQUE index on `runs(host_session_id, dispatch_idempotency_key) WHERE dispatch_idempotency_key IS NOT NULL` (`hrc-store-sqlite/src/migrations/broker-migrations-events.ts:62-69`). The admission `fence` step looks the key up and replays the recorded run, and no later step runs (`hrc-server/src/turn-admission/steps.ts:107-120`).
- **Steer contributions.** `idx_steer_contributions_idempotency` is a UNIQUE index on `steer_contributions(host_session_id, idempotency_key)` (`broker-migrations-events.ts:126-147`). It is the write-ahead pattern exactly (`steer-contribution-repository.ts:40-60`):
  - the row is inserted `attempting` before the broker RPC and sealed after it;
  - a retry with the same key returns the recorded outcome;
  - "a record still `attempting` after a crash is sealed `ambiguous` by recovery, never retried, because whether the harness applied it is genuinely unknown". Startup runs `sealOrphanedAsAmbiguous` (`hrc-server/src/startup-reconcile.ts:92`).
- **Format-2 inputs.** `inputs` has `UNIQUE (admission_host_session_id, idempotency_key)`, plus `request_hash` and an `uncertainty` column (`broker-migrations-format2.ts:132-165`). A replay compares hashes. A mismatch throws `IDEMPOTENCY_KEY_CONFLICT` ("format2 idempotency key was replayed with a different request"). A match returns the recorded receipt (`turn-admission/routes/broker-headless-format2.ts:190-226`).
- **Format-1 runs** are identified by the key alone. `fence` returns the recorded run for a matching key, whatever the new request carries.

What is live (mable, EN-32378):
- **Format 1 is the only live path.** It is the default whenever `executionFormat` is omitted (`turn-dispatch-submission-handlers.ts:57`, `turn-dispatch-runtime-handlers.ts:202`), and it is hard-set for DMs, attached runs and participant establishment. All 4,168 runs in the last 7 days were format 1. The format-2 `inputs` table has never held a row.
- **The key is the identity, by ruling.** T-07407 (`524438d6`, "make idempotency key sole dispatch identity", Lance 2026-08-21) removed `dispatchRequestHash` on purpose. A reused key replays the stored result, and nothing compares request contents. `runs.dispatch_request_hash` is the column that removal left behind; nothing reads or writes it. Format-2's hash check and the request hashes on claims (`docs/cli-reference.md:193`) are separate surfaces and do not govern dispatch.
- **`steer_contributions` is dormant.** It has 1,765 rows in all, none with a key, and the last write was 2026-08-28. Its write-ahead/seal/`ambiguous` design is still the best in-tree statement of the pattern S3 needs.

### 2.2 The promise and its precondition

A caller may retry until it gets an answer. HRC turns every retry under the same key into a replay. Under the key, the actuation stays at most once, because a steer is itself a pane write and its crash case is `ambiguous`, not a retry.

**The promise holds only if the caller derives the key once and reuses it on every retry.** A per-attempt key turns dedupe off.

The mail injector does not use HRC's key at all:
- the steer passes none (`hrc-mail-injector/src/policy/socket-injection-port.ts:62`);
- `enqueue`, `invoke` and `preempt` accept one (:68, :79, :92), but nothing under `policy/drive/` sets it.

Its dedupe is its own envelope-keyed intent row plus the wrkq receipt id (§1.3, §3).

Live producers of dispatch keys (247 keyed runs in 7 days, mable):

| Producer | Key | Stable across retries? |
|---|---|---|
| HRC mail failure notices (140) | `hrc-mail-failure-notice-<id>` | yes, deterministic per notice |
| ACP reconciler | `recon:<requestId>:<rev>:<seat>` (`acp-reconciler model.ts:118`) | yes, reused across retries of one rev |
| ACP jobs | `acp-health:dispatch-timeout:<jobRunId>:pulpit` (`native-step-executor.ts:200`) | yes, deterministic per job run |
| `hrc start` / scope start | `hrc-start-<uuid>`, `-suffix-`, `-exact-` (`handlers-scope-managed.ts:251`, `handlers-scope-start.ts:304/328`) | only within one call; running the command again is a new key |

No keyed dispatch from wrkc or ACP `ledger-agent-dispatch` appears in the store. The deterministic producers derive the key from the source record, which is constraint 5 below.

### 2.3 Incident

**T-10233: per-attempt identity is unbounded cost.** A seat parked on an AskUserQuestion refused every steer with `pane_not_quiescent`, `refusalClass: not_written`. The refusal was correct, and nothing was written twice. But each 30-second retry minted a new HRC submission and run:
- about 11,300 submissions on one invocation;
- 9,888 `broker.submission.stalled` lines in the log;
- about 164k injector log lines for one scope.

The fix (`058dbe4`, `537db6b`) holds steer delivery while the pane is not quiescent. It releases on real seat movement, and the release ignores the broker's own `admission.*`, `input.rejected` and `submission.rejected` (the first cut released on its own refusal pair). Over five minutes held, the run count stayed flat at 21, and the mail landed 3.5 s after the answer.

The lesson for consumers: a `not_written` refusal permits a retry. It does not make looping on retries cheap. A target that refuses for an unbounded time needs a hold that wakes on target movement, not a timer.

### 2.4 What a consumer sees

- **Duplicate (same key):** the original `runId`, with no new turn. A different body under the same key also returns the stored run, because the key is the identity (§2.1). The caller owns the key's meaning.
- **Loss:**
  - a timed-out or lost response, retried under the same key, returns the recorded outcome;
  - a crash before the key's row committed means no turn exists, and the retry admits one;
  - a keyed steer that crashed mid-actuation would be sealed `ambiguous` and stay that way, but no live caller keys a steer.

## 3. Receipts: idempotent at wrkq

`RoomStore.RecordPresentationWithAttribution` (`wrkq/internal/store/envelope_lifecycle.go:418-452`) checks inside its transaction whether `(envelope_uuid, drive_attempt_id)` already exists. If it does, it returns the envelope unchanged ("One driveAttemptId presents an envelope exactly once"). The UNIQUE index `envelope_presentations_attempt_idx` backs the check (`wrkq/schema_dump.sql:1209`).

The injector mints `presentationId` once per intent (`delivery.ts:276`) and passes it as `driveAttemptId` (`landing.ts:232`). The live observer and the reconciler therefore converge on the same receipt. T-09875's acceptance saw this live on Codex: `attempted_steer` and `absorbed` arrived milliseconds apart, both observers logged `presented`, and each envelope carried exactly one receipt (C-26077, graded in C-26079).

The 24 h expiry and a receipt race in the same transaction. A receipt that committed first exempts the envelope. An expiry that committed first refuses the new receipt as terminal, and a replay of an existing `drive_attempt_id` stays idempotent (T-08401 rev3; `envelope_lifecycle.go:445-447`).

- **Duplicate:** none is visible. The call returns the current envelope.
- **Loss:** a receipt that failed to commit leaves the envelope `pending`. Because the intent stays open, reconcile finds the broker evidence again and writes the receipt with the same id. The residual risk is evidence that never arrives, which is T-09875's false `undeliverable`.

## 4. The constraint on S3's external-effect mode

S3's external mode is: the transaction commits a C4 key or an intent row, then the effect runs, then the cursor commits. HRC has the first half of that shape in two places: the injector's intent rows, which are live and opened before the door call, and `steer_contributions`, which is designed (write ahead, seal, a crash seals it `ambiguous`) but dormant. The four incidents add these constraints:

1. **The order is fixed.** The intent or key commits in the product transaction, then the effect runs, then the cursor commits together with whatever evidence the effect returned. The effect never comes before its intent.
2. **A replay that finds an intent consults evidence before it answers:**
   - positive landing or write evidence answers **advance**, and the receipt is written under the intent's own id, which is idempotent at the target;
   - positive `not_written` evidence clears the intent and allows the effect again;
   - anything else answers **uncertain** and never redoes the effect. That covers a timeout, runtime death, a lost response, a missing identity and silence. T-08401 is the cost of getting this wrong.
3. **Uncertainty is owned after the cursor passes it.** `uncertain` commits the cursor, so the subscription never sees that event again. Settling it belongs to a reconciler over open intents (C6-shaped): late landing evidence turns it into a receipt (T-09875's backfill landed 23 of 186 intents), and a bounded terminal ends it with an outcome the sender can see, without redoing the effect (wrkq's 24 h expiry). S3 must not present `uncertain` as final, and it must not leave the intent unowned (T-08394).
4. **The intent row carries the correlation ids the evidence will be joined on** (submission or input id, invocation, broker `afterSeq`), written as soon as they are known. An intent that cannot be joined can only end as uncertain (T-08394 defect 2).
5. **A key at the target is derived from the source event** (`hrcSeq`, envelope id) and is stable across replays and restarts, as HRC's failure notices and ACP's reconciler keys already are. A per-attempt key defeats dedupe (T-10233). The key is the identity at the target: a reused key replays the stored result, and nothing compares request contents (T-07407). So the key must name the effect exactly. Two different effects must never share a key.
6. **"Done" means the earliest positive evidence of the write, not of consumption** (T-09875).
7. **A target that can refuse for an unbounded time is not an S3 external effect.** An ordered cursored handler that must finish the effect before its cursor commits would stall every later event behind one parked seat (T-10233 parked for hours). For pane presentation, the S3 handler records the intent in DB-only mode, and a per-intent worker owns the write, the hold and the release. That worker is the shape the injector already has. S3's external mode is for effects whose target answers promptly and dedupes on a key, such as a post to wrkq keyed by `hrcSeq`.

Constraint 7 changes one example in `pre-hrc-cardo-gaps.md` §1 S3: "envelope presentation into a pane" belongs under DB-only plus a C6 worker, not under the external mode. The rest of the external-effect shape stands.
