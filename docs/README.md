# cardo docs catalog

Every document in this repo, what it owns, and what grades it. Checked against the code on 2026-11-15.

Each fact has one owner. A doc that needs another doc's fact points at it by section and does not restate it. Section numbers are cited from code comments, the approval records and other repos, so a surviving section is never renumbered; a removed section leaves a gap. Code is cited by file and symbol, never by line number.

## Start here

| Doc | What it is |
|---|---|
| [`../README.md`](../README.md) | What cardo is, the installed reference hosts, and the commands that run the proof and the conformance suites |
| [`../AGENTS.md`](../AGENTS.md) | Working rules for agents in this repo |
| [`cardo-embedding-guide.md`](cardo-embedding-guide.md) | How a product links cardo and runs a kernel in its own process: crates to compose, the owner, bindings, the live and cursored subscription classes, the tokio adapter, implementing a ledger source, turning on projections. How-to with code; the specs below own the rules |

## Specs

Each spec describes built behaviour and lists what it specifies but does not build.

| Doc | Owns | Code | Approval | Graded by |
|---|---|---|---|---|
| [`cardo-core-semantics-v1.md`](cardo-core-semantics-v1.md) | Documents and `doms`, the Registry and schemas, fences, stage and commit, the write lane, history, receipts, validation layers, operation binding, durability modes, unavailable content | `cardo-core`; the owner in `cardo-runtime` | Lance, 2026-09-24 | `cargo test`; `scripts/check_layering.py`, `scripts/check_doms_adoption.py` |
| [`cardo-wire-v1.md`](cardo-wire-v1.md) | The base socket contract: envelope, fence on writes, revisions, atomic batches, persistence, registry generation, the per-product projections, and how the suite grades | `cardo-runtime` (`wire`) | mable | `conformance/wire_suite.py`, `just conformance` |
| [`cardo-wire-v2.md`](cardo-wire-v2.md) | Everything the wire gained since: discovery, query, event replay and ledger sources, the `ui` domain, node verbs, refusal detail, idempotency, subscriptions in discovery, cause, projection fields, `perf.snapshot`, owner routing, thin receipts, held answers, resources (§18). §0 indexes every class and its break modes | `cardo-runtime`, `ui-domain`, `cardo-ui` | Daedalus, per amendment (records below) | `conformance/wire_suite.py` with `conformance/break_proxy.py` |
| [`cardo-ingest-v1.md`](cardo-ingest-v1.md) | Ingest operations and bindings, a run, wakes and coalescing, sources, the scheduler, ingest status and events, unit isolation and quarantine | `cardo-runtime` (`ingest`), `cardo-execution` | Lance, 2026-09-25; unit isolation Daedalus, 2026-11-09 | the suite's `ingest` class; `cardo-proof` |
| [`cardo-subscriptions-v1.md`](cardo-subscriptions-v1.md) | `cardo-store`: the `LedgerSource` interface and its conformance kit, the reference ledger, consumer cursors and the retention fence, idempotency keys and intents, cursored subscriptions in DB-only and external mode, retention helpers, the subscription registry | `cardo-store`; `cardo-runtime-tokio` | Daedalus, 2026-10-19 | `cardo-store` tests; `just redproof-store` |
| [`cardo-projections-v1.md`](cardo-projections-v1.md) | Rebuildable documents fed from a product store: in-process ingest workers, ledger-backed ingest, resync passes, reset, live-set sweeps, the `bootstrapping` flag, the safe read-only open of a foreign SQLite | `cardo-runtime` (`ingest/ledger`), `cardo-store` (`foreign`) | Daedalus, 2026-10-19 | the suite's `ingest_ledger`, `rebuild_live` and `bootstrapping` classes |
| [`cardo-programs-v1.md`](cardo-programs-v1.md) | Hosting Python programs: the program contract, `ProgramProcess`, the interpreter pin, and the `cardo` Python package (`cardo.program`, `cardo.wire`, `cardo.worker`, `cardo.generate`) | `cardo-execution` and its `python/cardo` package | Daedalus, 2026-11-10, amendments to 2026-11-13 | `conformance/program_suite.py` (G1–G7) |
| [`cardo-agent-v1.md`](cardo-agent-v1.md) | The effect authority for agent tool calls: the effect wire, durable correlation, delegated dispatch, delivery, recovery, the reference host | `cardo-agent`, `cardo-agent-contracts` | Lance, 2026-09-30 | `conformance/agent_effect_suite.py`; `scripts/check_agent_boundary.py` |
| [`cardo-ecosystem-contract-v1.md`](cardo-ecosystem-contract-v1.md) | The vocabulary shared by kernels and hosts, the process model, the three kinds of verb and how the fence routes them, what the wire grades against what a host owns, who the kernels and the host are | cardo's wire on the kernel side; Loggia on the host side | Daedalus, r5.1, 2026-10-19; amended 2026-11-02 | the wire suite for kernels; Loggia's gate scripts for the host |

## Rules and decisions

| Doc | What it holds |
|---|---|
| [`cardo-sqlite.md`](cardo-sqlite.md) | The one-SQLite pin: what the workspace links, and the rule for a product that embeds cardo |
| [`explorations/platform-vs-library.md`](explorations/platform-vs-library.md) | Lance's rulings of 2026-10-29: cardo is a library a product embeds, not a platform process; the embedding kit and what of it is built; one collective cardo rev |
| [`../PROVENANCE.md`](../PROVENANCE.md) | Which crates were extracted from arris, from which commit and path |

## Diagrams

[`../diagrams/README.md`](../diagrams/README.md) lists the eight Arris diagrams, what each shows and what each does not yet draw.

## Approval records

`../architecture/contracts/*.yaml` are Daedalus's approval records. Each pins the commit it approved and keeps its earlier approvals under `previous_approval`, so that history may cite a file that has since been removed. The doc is the current text; the record is the evidence of approval. All were refreshed as built on 2026-11-15.

| Record | Approves |
|---|---|
| [`cardo-ecosystem-v1.yaml`](../architecture/contracts/cardo-ecosystem-v1.yaml) | `cardo-ecosystem-contract-v1.md` |
| [`cardo-subscriptions-v1.yaml`](../architecture/contracts/cardo-subscriptions-v1.yaml) | `cardo-subscriptions-v1.md` |
| [`cardo-projections-v1.yaml`](../architecture/contracts/cardo-projections-v1.yaml) | `cardo-projections-v1.md` |
| [`cardo-ingest-unit-isolation-v1.yaml`](../architecture/contracts/cardo-ingest-unit-isolation-v1.yaml) | ingest v1 §3.3 and its effect on projections |
| [`cardo-upsert-keyed-targets-v1.yaml`](../architecture/contracts/cardo-upsert-keyed-targets-v1.yaml) | key-addressed parents and reference targets in `upsert` (ingest v1 §2.1.1) |
| [`cardo-programs-v1.yaml`](../architecture/contracts/cardo-programs-v1.yaml) | `cardo-programs-v1.md` and amendments A1–A4 |
| [`cardo-wire-v2-ring-lanes.yaml`](../architecture/contracts/cardo-wire-v2-ring-lanes.yaml) | wire v2 §3.6 |
| [`cardo-wire-v2-ledger-replay.yaml`](../architecture/contracts/cardo-wire-v2-ledger-replay.yaml) | wire v2 §3.7 |
| [`cardo-wire-v2-idempotency.yaml`](../architecture/contracts/cardo-wire-v2-idempotency.yaml) | wire v2 §10 |
| [`cardo-wire-v2-cause.yaml`](../architecture/contracts/cardo-wire-v2-cause.yaml) | wire v2 §12 |
| [`cardo-wire-v2-perf-snapshot.yaml`](../architecture/contracts/cardo-wire-v2-perf-snapshot.yaml) | wire v2 §14 |
| [`cardo-wire-v2-owner-routing.yaml`](../architecture/contracts/cardo-wire-v2-owner-routing.yaml) | wire v2 §15 |
| [`cardo-wire-v2-thin-receipts.yaml`](../architecture/contracts/cardo-wire-v2-thin-receipts.yaml) | wire v2 §16 |
| [`cardo-wire-v2-held-answers.yaml`](../architecture/contracts/cardo-wire-v2-held-answers.yaml) | wire v2 §17 |
| [`cardo-wire-v2-as-built-amendments.yaml`](../architecture/contracts/cardo-wire-v2-as-built-amendments.yaml) | the as-built clarifications to wire v2 §1, §7, §8 and §18 |
