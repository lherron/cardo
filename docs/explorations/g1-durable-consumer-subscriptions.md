# S0 (G1): the cardo subscription model

Status: finding, 2026-10-19, clod@cardo:primary. Task T-11390 (campaign P-00862). Item S0 of `pre-hrc-cardo-gaps.md` r6 §1. No code. r2 takes P2's two refinements (EN-32376 from T-11383): stalling effects use a work queue, and uncertainty is settled by a reconciler after an evidence check. Spec 1 (T-11411, `docs/cardo-subscriptions-v1.md`) builds on it, and so does P4 (T-11406). Design target: `diagrams/kernel-event-subscriptions.png`. The LedgerSource and S3 semantics were agreed with mable@hrc-runtime (EN-32346, EN-32353, EN-32356). The external-effect mode rests on P2 (T-11383, `q3-delivery-semantics.md`).

## 1. What exists today

cardo has one subscription class, the lossy one, in three forms:

| Form | Behaviour | Evidence |
|---|---|---|
| `KernelClient::subscribe` | A bounded queue. On overflow, the queued changes still arrive, then exactly one `Lagged`, then the subscription ends. Recovery is to subscribe again, which returns a fresh snapshot. | `crates/cardo-runtime/src/lib.rs:507-518`, `650-659`, `569-577` |
| `KernelClient::resume(after)` and wire `events.subscribe {after}` | Replay from the in-memory ring (4096 events / 32 MB), then live. A cursor off the ring answers `Lagged`, and on the wire the refusal `lag`. | `lib.rs:53-54`, `660-686`; `docs/cardo-wire-v2.md` §3.1–3.2 (`:182`) |
| Seqs | `ServiceSeq` restarts with each `host_incarnation`; the ring is not persisted. | `lib.rs:120`, `278`; `wire.rs:746-762` |

The only durable resume point is the ingest cursor. It is a node in the document, written by the runtime in the same commit as the facts (`docs/cardo-ingest-v1.md:35`; `core_adapter/ingest.rs:597-666`). It is opaque to the kernel and belongs to one binding.

So a consumer that must see every event (HRC's projector, presentation, ledger followers, ACP's injector) has nothing to stand on in cardo. Every one of them today keeps its own cursor and its own pull loop in product code, and the injector incidents (T-09875, T-08394, T-08401, T-10233) are what that costs.

## 2. Two classes

Every subscription states its class. A lossy subscription is never mistaken for a durable one.

**`live`** (S4). It starts from now, and it is lossy. Overflow produces exactly one `Lagged`, and the consumer resubscribes and skips what it missed. It never resumes across a kernel restart. This is today's `KernelClient::subscribe` and the wire ring, unchanged, now given a name. It serves foundry seat watches and steers, which start from now by design (the diagram's *Live subscription*), and loggia panes, which redraw from a snapshot.

**`cursored`** (S3). It starts from a committed cursor and never skips. Each event that exists in the source after the cursor reaches the handler at least once, in seq order. It survives a lag, a provider reload and a kernel restart. It serves anything whose effect must not miss an event: projections, presentation, ledger followers, and ingest (S5).

The two classes differ in what they point into. A live subscription points into cardo's in-memory change bus, whose seq means nothing after a restart. A cursored subscription points into a durable ledger that the product owns.

## 3. What a cursor points into

A cursor is `{source, incarnation, seq}`:
- `source` names a ledger;
- `incarnation` names one lifetime of that ledger;
- `seq` is a position in it.

It never points into cardo's `ServiceSeq` or the ring.

The ledger is the product's, behind an interface cardo defines (S1, `LedgerSource`). cardo does not own the table. HRC implements it over `hrc_events` without moving it (mable, EN-32339 #6). cardo ships a reference implementation (S2) for its own tests, for cardo-proof, and later for ACP.

### 3.1 `LedgerSource` semantics: hole-tolerant

These come from the live `hrc_events` (EN-32353), where 1.58 M rows span `hrc_seq` 1,501–3,040,223 with interior prunes, and `hrc_seq` is `INTEGER PRIMARY KEY AUTOINCREMENT` (`hrc-store-sqlite/src/migrations/schema-migrations-core.ts:354-355`).

- `seq` is strictly increasing in commit order and never reused. **It is not dense.**
- `read_after(cursor, filter, limit)` returns the next existing rows with a seq above `cursor.seq`, in order, up to `limit`. **A hole is never a loss signal.** A consumer never infers loss from a gap between consecutive seqs.
- `floor()` is a cursor floor. Every row with a seq above it that the owner has not deleted is readable, and a cursor below it can no longer be served. It is a floor only. It does not promise that every row above it still exists. The owner may delete rows above it, under the retention fence in §6.
- Payloads may be compacted in place. A row's `seq`, `kind` and identity never change.
- `head()` is the highest seq ever allocated, and it never moves backwards. HRC takes it from `sqlite_sequence`, not from `max(seq)`, so deleting the newest rows can't lower it.
- `incarnation()` changes only when the ledger is replaced, for example by a restore or a rebuilt database. HRC keeps it in `hrc_event_ledger_metadata.ledger_incarnation_id` (`schema-migrations-session-index.ts:513-516`).
- `wake` is a post-commit hint: a row is announced only after its transaction commits, and in seq order. HRC's `lifecycle-append-hub.ts` already has this discipline (its header comment, `:1-17`). A wake is a hint and never a payload. The subscription always reads rows through `read_after`, so a lost or coalesced wake costs latency and never an event.

**Name check against HRC (asked for by r6).** HRC's production replay contract is `invocation.eventsSince {afterSeq}`, which answers `{events, currentSeq, retentionFloorSeq}` (`hrc-server/src/external-registration-attach.ts:80-96`). The reader refuses when `lastAckedSeq < retentionFloorSeq`, and a cursor equal to the floor is valid (`:256-260`). So `retentionFloorSeq` is an exclusive bound: rows at or below it may be gone, and a cursor at it reads everything after it. r6's `retained_from()` suggested an inclusive bound, the first retained row, which is the off-by-one this check exists to catch. **The interface uses `floor()` with HRC's meaning, and `head()` corresponds to `currentSeq`.** A cursor is resumable when `floor() <= cursor.seq <= head()` and its incarnation matches.

### 3.2 HRC's mapping

| `LedgerSource` | HRC today |
|---|---|
| source | `hrc_events` |
| incarnation | `hrc_event_ledger_metadata.ledger_incarnation_id` |
| seq | `hrc_seq` |
| head | `sqlite_sequence` row for `hrc_events` |
| floor | the prune watermark of HRC's delete paths; mable's stage 1 names where it is kept |
| wake | an observer on the lifecycle append hub |
| filter | the columns the projector and followers select on (`category`, `event_kind`, `scope_ref`, `host_session_id`) |

The shadow projector implements the same interface read-only over `state.sqlite` (B7's rules), with HRC's `GET /v1/events/bounded-stream?follow=true&ledgerIncarnationId=…&afterSeq=…` as its wake (mable, EN-32380; the name `/v1/events/follow` in migration r2.1 was wrong).

## 4. The handler contract

`subscribe_cursored(source, consumer, filter, handler)` (S3):
1. On start, it reads the consumer's committed cursor (C3).
2. It checks the cursor against `incarnation()` and `floor()` (§5).
3. It replays `read_after` in batches until it reaches `head()`, then waits on `wake`.

On lag it never drops. Because every read goes through `read_after`, "lag" just means the handler is behind, and the subscription keeps pulling. Backpressure is pull-based, so a slow handler slows only itself.

**Batches.** The handler receives a batch of events, bounded by count (HRC's tail commits 200 per transaction), and **the product transaction** in which the batch's cursor will commit. Each event arrives at least once, and in order.

**Results.** For each event, the handler answers one of three:
- **advance**: the handler did its effect.
- **skip**: there was nothing to do.
- **uncertain**: an effect that may already have happened is recorded as uncertain and is not redone. The record is the consumer's, it is surfaced through S6, and it is the only honest answer for an at-most-once effect (P2: pane input).

All three advance the cursor, in the same transaction as whatever the handler wrote. A handler **error** is not a result. The transaction rolls back, and the batch is retried with backoff (1 s doubling to 60 s, as ingest does, `cardo-ingest-v1.md:108`). The error is reported in S6 status, and a wake resets the backoff. A handler may return early (it handled a prefix of the batch), and the cursor advances only over that prefix.

**Two effect modes.**
- **DB-only.** The effect is rows in the product's database, written in the handed transaction, so the effect and the cursor commit together. A crash before commit loses both, and the batch is redelivered whole. These handlers need no dedupe: the projector, HRC's transcript indexer, ingest (S5).
- **External.** The effect leaves the database, and its target **answers promptly**: a post to wrkq keyed by `hrcSeq`, or a dispatch keyed by `dispatch_idempotency_key`. The transaction never contains the effect. The order is:
  1. In the handed transaction, write a C4 key or an intent row for the event, carrying its correlation ids, and commit it.
  2. Run the effect, outside any transaction, under a bound. A timeout is an outcome, not a wait.
  3. Commit the intent's completion and the cursor.

  A replay that finds an intent without a completion knows the effect may already have happened. It **looks for evidence first** (P2, T-11383):
  - positive landing evidence (the target holds the key, or a receipt exists) completes the intent under its own id, and the event advances;
  - positive evidence that nothing was written clears the intent, and the effect is redone;
  - anything else (a timeout, a dead runtime, a lost response, missing identity) answers **uncertain**, and the effect is never redone.

  A target that dedupes by key makes the first two cheap: resending under the same key is the evidence check. This is the shape D-journal will take later. Until it lands, HRC keeps its own intent rows, and cardo supplies only C4.

**Effects that can stall go through a work queue, not through the external mode.** Pane presentation is the case in point. A pane can refuse a write for an unbounded time: a seat parked on a question refused `not_written` every 30 s for hours (T-10233). An ordered handler that waited for it would stall every later event behind one seat. For such an effect, the subscription is DB-only. It commits an intent row (HRC's `hrcmail_delivery_intents`, keyed by envelope), and a C6-shaped per-intent worker performs and settles the effect on its own clock, with hold and release. A per-row status work queue (that worker, and HRC's broker-event projection with `pending`/`done` per row) is not a cursored subscription. It is C6-shaped and stays out of S3 (EN-32353).

**Uncertainty outlives the cursor.** An uncertain result commits the cursor, so the subscription is no longer the one settling it. Each consumer that can answer uncertain owns a **reconciler** over its open uncertain intents. The reconciler:
- applies the same evidence rule later;
- never redoes the effect on a timer (T-08401: reinjecting `possibly_written` after a 30-minute TTL had to be reverted, 70e683c7);
- ends every intent at a bounded terminal that the sender can see (T-08394: 35 uncertain intents were stranded with no owner; wrkq's 24 h implicit expiry is that terminal).

Intent rows carry their correlation ids, so an intent can always be joined to its evidence (T-08394 defect 2: empty submission ids could never be joined). S6 reports each consumer's count of open uncertain intents.

**Where the cursor lives.** It lives with the effect. For a product handler that is a C3 row in the product's own database, written in the same transaction as the effect. For ingest it is the cursor node in the document (ingest v1's cursor boundary), so S5 is S3 with a document sink, and the two use one mechanism. A cursor that lives anywhere else can get ahead of its effect, or fall behind it, after a crash.

## 5. Cold start and reset (Q8)

Each consumer declares two policies when it registers:
- **`start`**, used when no cursor exists: `earliest` (from `floor()`) or `head` (from now, while still cursored afterwards).
- **`on_reset`**, used when a cursor can no longer be served: `from_floor`, `from_head` or `fail`.

A reset happens when:
- the cursor's incarnation differs from `incarnation()`;
- `cursor.seq < floor()`;
- `cursor.seq > head()`, which only a replaced ledger can produce.

A reset is never silent:
- the handler receives a `reset {reason, from}` call in a transaction before the first batch of the new position, and it commits the new cursor;
- a projector rebuilds in that call;
- a must-see effect consumer usually declares `fail`, which stops it and reports it in S6 until an operator acts.

This is ingest's `{"reset": true}` (`cardo-ingest-v1.md:86`, `:98`) generalized: the source, not the provider, is the one that says the cursor is no good.

## 6. Retention fence

A consumer registers as **must-see** or not. `min_consumer_cursor(source)` (C3) returns the lowest cursor among the must-see consumers registered for that source at its current incarnation. A product's delete paths honour it, and never delete a row above it. HRC's §5.3 now says exactly this (hrc-rust-migration.md r2.1).

A consumer that is not must-see accepts that pruned rows are never seen. That is right for a projector that re-reads state. A must-see consumer that stalls holds back pruning. S6 reports it as the oldest blocker, and the product chooses to wait or to unregister it. cardo never moves the fence on its own.

## 7. Why the deferred journal is not forced

Semantics §12 defers a durable journal of what cardo accepted, committed and replied (`cardo-core-semantics-v1.md:466-468`). Cursored subscriptions don't need it, because **the product's ledger is the journal**. cardo stores only small facts beside the product's own rows: cursors (C3), idempotency keys (C4), and its registry (S6). Putting HRC's 20 GB event record into cardo would duplicate it and split its ownership. The journal stays deferred. When it does land (D-journal), it takes S3's external-effect shape and no new model.

## 8. Q2: whose record is it

Each product's ledger is its own record. `hrc_events` is HRC's, and ACP's (on S2, after HRC) is ACP's. cardo has no global event record.

The wire ring is a **mount change stream**: the recent document changes a mounted client replays across a short disconnect. It is not a ledger. Its job doesn't change. S7 lets a source that declares itself durable serve a wire cursor that is off the ring from `read_after`, instead of refusing `lag`. Ring-only sources keep the refusal.

## 9. Restart

P1 (T-11400, `restart-contract.md`) owns the full contract. The part this model fixes:
- a kernel restart mints a new `host_incarnation`, and every `live` subscription ends;
- every `cursored` subscription resumes from its committed cursor, which never referred to `host_incarnation`;
- an event committed while the kernel was down is read by `read_after` on the way back up.

## 10. Providers (S9)

The handler contract in §4 is the one G3 will expose to JS and process providers when consolidation resumes:
- ordered;
- at-least-once;
- results advance, skip or uncertain;
- the effect and the cursor in one transaction;
- a reload resumes from the cursor.

Nothing is built for providers now. The constraint is that spec 1 must not choose anything a provider couldn't implement. For example, a handler must not need a Rust borrow of the transaction across an await. An owned transaction handle, used synchronously inside the call, is fine.

## 11. What spec 1 must carry

Requirements:
1. The two classes, named, and every subscription declares one (§2).
2. `LedgerSource` with `incarnation`, `head`, `floor`, `read_after` and `wake`, and the hole-tolerant semantics in §3.1, using `floor` with `retentionFloorSeq`'s meaning.
3. S2 reference ledger: dense seq, but interior deletes and payload compaction are supported, so tests run with holes; a post-commit hub announces in order, only after commit.
4. `subscribe_cursored` with batches, the product transaction, advance, skip or uncertain, early return, retry on error, and the pull fallback. The two effect modes, with the external mode limited to bounded effects and its replay starting with an evidence check. Stalling effects go to a DB-only intent plus a C6 worker. A reconciler contract applies to uncertain intents (§4).
5. C3 cursors with `start` and `on_reset`, the reset call, and `min_consumer_cursor` over must-see consumers (§5, §6).
6. C4 keys for the external mode, and C7 retention helpers that keep `floor()` accurate.
7. S6 registry: consumer, class, source, filter, must-see, cursor, head, lag, last error, retries, uncertain count, and the oldest fence blocker.
8. Guards F0, F1, F3 and F4, each red-proven on its own class assertion.

Questions spec 1 decides:
- **Poison events.** An event whose handler always errors blocks a must-see consumer forever, which is correct ordering but needs a way out. One candidate is an operator op, `subscriptions.skip {consumer, through}`, that records the skip as uncertain. The other is to leave it to the product.
- **Filter evaluation.** Should `read_after` filter at the source (HRC can, by indexed column), or should the subscription filter after reading? The cursor must still advance past filtered-out rows, or a sparse filter re-reads the same rows forever.
- **One cursor per consumer.** Is it one cursor per `(consumer, source)`, or per filter? r6 assumes per `(consumer, source)`.
- **The C3 table name and location.** It goes in the product's database, and the product chooses the connection.
