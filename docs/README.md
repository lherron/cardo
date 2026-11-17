# cardo docs catalog

cardo is the lattice every other Praesidium project grows on (`decisions.md`, first entry); these documents describe the lattice and the openings programs grow into.

Every document cardo keeps, with its kind, the code it describes and what grades it. The tables with the header `Document | Kind | Code | Grader` are read by Foundry's fitkit (`doc-set`, `doc-currency`): a tracked document with no row, a spec with no grader, or a spec left behind by its code is a finding.

Each fact has one owner. A doc that needs another doc's fact points at it by section and does not restate it. Section numbers are cited from code and from other repos, so a surviving section is never renumbered. Code is cited by file and symbol, never by line number. Plans, findings and review history live in a task's artifact directory, not here.

`../README.md` says what cardo is and how to run its proof and conformance suites; `../AGENTS.md` holds the working rules for agents.

## Specs

| Document | Kind | Code | Grader |
|---|---|---|---|
| [cardo-core-semantics-v1.md](cardo-core-semantics-v1.md) | spec | `crates/cardo-core/**` | `crates/cardo-core/tests/**` |
| [cardo-wire-v1.md](cardo-wire-v1.md) | spec | `crates/cardo-runtime/src/wire.rs` | `conformance/wire_suite.py` |
| [cardo-wire-v2.md](cardo-wire-v2.md) | spec | `crates/cardo-runtime/src/wire.rs`, `crates/cardo-runtime/src/query.rs`, `crates/cardo-runtime/src/ledger.rs`, `crates/cardo-runtime/src/perf.rs`, `crates/cardo-runtime/src/keys.rs`, `crates/cardo-runtime/src/core_adapter/discovery.rs`, `crates/cardo-runtime/src/core_adapter/node_verbs.rs`, `crates/cardo-runtime/src/core_adapter/resources.rs`, `crates/cardo-runtime/src/core_adapter/subscriptions.rs`, `crates/ui-domain/**` | `conformance/wire_suite.py`, `conformance/break_proxy.py` |
| [cardo-wire-v3.md](cardo-wire-v3.md) | spec | `crates/cardo-runtime/src/wire3/**`, `crates/cardo-runtime/src/wire.rs`, `crates/cardo-runtime/src/query.rs`, `crates/cardo-runtime/src/ledger.rs`, `crates/cardo-runtime/src/core_adapter/discovery.rs`, `crates/cardo-proof/src/serve.rs`, `crates/cardo-ui/**` | `conformance/wire_suite.py`, `conformance/break_proxy.py`, `conformance/long_suite.py` |
| [cardo-ingest-v1.md](cardo-ingest-v1.md) | spec | `crates/cardo-runtime/src/ingest.rs`, `crates/cardo-runtime/src/core_adapter/ingest.rs`, `crates/cardo-execution/src/source.rs` | `conformance/wire_suite.py` |
| [cardo-store-v1.md](cardo-store-v1.md) | spec | `cardo-store`, `cardo-app` | managed-store acceptance |
| [cardo-subscriptions-v1.md](cardo-subscriptions-v1.md) | spec | `crates/cardo-store/src/**` | `crates/cardo-store/tests/**` |
| [cardo-projections-v1.md](cardo-projections-v1.md) | spec | `crates/cardo-runtime/src/ingest/**`, `crates/cardo-store/src/foreign.rs` | `conformance/wire_suite.py`, `crates/cardo-store/tests/foreign.rs` |
| [cardo-programs-v1.md](cardo-programs-v1.md) | spec | `crates/cardo-execution/src/program.rs`, `crates/cardo-execution/src/supervisor.rs`, `crates/cardo-execution/src/interpreter.rs`, `crates/cardo-execution/python/cardo/**` | `conformance/program_suite.py` |
| [cardo-agent-v1.md](cardo-agent-v1.md) | spec | `crates/cardo-agent/**`, `crates/cardo-agent-contracts/**` | `conformance/agent_effect_suite.py` |
| [cardo-ecosystem-contract-v1.md](cardo-ecosystem-contract-v1.md) | spec | `crates/cardo-runtime/src/wire.rs`, `crates/ui-domain/**` | `conformance/wire_suite.py`, `conformance/praesidium_live.py` |
| [cardo-lattice-v1.md](cardo-lattice-v1.md) | spec | `crates/cardo-runtime/src/wire3/**`, `crates/cardo-app/**` | `conformance/wire_suite.py`, `conformance/long_suite.py` |

- `cardo-core-semantics-v1.md`: Graphs, the Registry, fences, stage and commit, the write lane, history, receipts, durability.
- `cardo-wire-v1.md`: The base socket contract and the per-product projections.
- `cardo-wire-v2.md`: Everything the wire gained since v1; §0 indexes every class.
- `cardo-wire-v3.md`: Protocol 3, the whole wire in the graph vocabulary with owners named per request; §0 indexes every class.
- `cardo-ingest-v1.md`: Ingest operations, bindings, runs, wakes, sources, the scheduler, quarantine.
- `cardo-subscriptions-v1.md`: `cardo-store`: ledger sources, cursors, idempotency, cursored subscriptions, retention.
- `cardo-projections-v1.md`: Rebuildable graphs fed from a product store.
- `cardo-programs-v1.md`: Hosting Python programs and the `cardo` Python package.
- `cardo-agent-v1.md`: The effect authority for agent tool calls.
- `cardo-ecosystem-contract-v1.md`: Vocabulary shared by kernels and hosts, the three kinds of verb, who the kernels and the host are.
- `cardo-lattice-v1.md`: The lattice design: apps extend cardo, the one `cardo` CLI, discovery as the help, the reload contract, code mode, the protocol version. Most of it is not built yet; §14 is the build order and says what is.

## Guide and decisions

| Document | Kind | Code | Grader |
|---|---|---|---|
| [cardo-app-guide.md](cardo-app-guide.md) | guide | `crates/cardo-app/**`, `crates/cardo-runtime-tokio/**` | T-13538 `accept.py` |
| [cardo-cli.md](cardo-cli.md) | guide | `crates/cardo-cli/**` | T-13539 `accept.py` |
| [cardo-code-mode.md](cardo-code-mode.md) | guide | `crates/cardo-cli/src/run.rs`, `cardo.live`, `cardo.batch`, `cardo.run` | T-13547 `accept.py`; `conformance/code_mode_suite.py` |
| [decisions.md](decisions.md) | decisions | | |

- `cardo-app-guide.md`: how to write a cardo app: its `main`, each opening, a service, the record and standard operations, testing, and dropping down to the parts; the product's SQLite, handlers, subscriptions, async, the one-SQLite rule (§8), ledger sources (§9) and projections (§10). How-to with code; the specs own the rules. It replaces the embedding guide.
- `cardo-cli.md`: the `cardo` binary as built: addressing, output and exit codes, fence tokens, each base verb, status, stop and restart, the protocol check.
- `decisions.md`: Lance's rulings that the code cannot express.

## Diagrams

[`../diagrams/README.md`](../diagrams/README.md) says what each shows and what it does not draw.

| Document | Kind | Code | Grader |
|---|---|---|---|
| [cardo-agent-recovery](../diagrams/cardo-agent-recovery.arris.json) | diagram | | |
| [cardo-agent](../diagrams/cardo-agent.arris.json) | diagram | | |
| [cardo-components](../diagrams/cardo-components.arris.json) | diagram | | |
| [cardo-core-fence](../diagrams/cardo-core-fence.arris.json) | diagram | | |
| [cardo-arris-extend](../diagrams/cardo-arris-extend.arris.json) | diagram | | |
| [cardo-operator-arris](../diagrams/cardo-operator-arris.arris.json) | diagram | | |
| [ecosystem-contract](../diagrams/ecosystem-contract.arris.json) | diagram | | |

## Approval records

Daedalus's approval records. Each names the contract it approves, pins the commit it approved, and keeps earlier approvals under `previous_approval`, so that history may cite a file that has since been removed.

| Document | Kind | Code | Grader |
|---|---|---|---|
| [cardo-ecosystem-v1.yaml](../architecture/contracts/cardo-ecosystem-v1.yaml) | record | | |
| [cardo-ingest-unit-isolation-v1.yaml](../architecture/contracts/cardo-ingest-unit-isolation-v1.yaml) | record | | |
| [cardo-lattice-v1.yaml](../architecture/contracts/cardo-lattice-v1.yaml) | record | | |
| [cardo-programs-v1.yaml](../architecture/contracts/cardo-programs-v1.yaml) | record | | |
| [cardo-projections-v1.yaml](../architecture/contracts/cardo-projections-v1.yaml) | record | | |
| [cardo-subscriptions-v1.yaml](../architecture/contracts/cardo-subscriptions-v1.yaml) | record | | |
| [cardo-upsert-keyed-targets-v1.yaml](../architecture/contracts/cardo-upsert-keyed-targets-v1.yaml) | record | | |
| [cardo-ui-binding-owner-v1.yaml](../architecture/contracts/cardo-ui-binding-owner-v1.yaml) | record | | |
| [cardo-wire-v2-as-built-amendments.yaml](../architecture/contracts/cardo-wire-v2-as-built-amendments.yaml) | record | | |
| [cardo-wire-v2-cause.yaml](../architecture/contracts/cardo-wire-v2-cause.yaml) | record | | |
| [cardo-wire-v2-held-answers.yaml](../architecture/contracts/cardo-wire-v2-held-answers.yaml) | record | | |
| [cardo-wire-v2-idempotency.yaml](../architecture/contracts/cardo-wire-v2-idempotency.yaml) | record | | |
| [cardo-wire-v2-ledger-replay.yaml](../architecture/contracts/cardo-wire-v2-ledger-replay.yaml) | record | | |
| [cardo-wire-v2-owner-routing.yaml](../architecture/contracts/cardo-wire-v2-owner-routing.yaml) | record | | |
| [cardo-wire-v2-perf-snapshot.yaml](../architecture/contracts/cardo-wire-v2-perf-snapshot.yaml) | record | | |
| [cardo-wire-v2-ring-lanes.yaml](../architecture/contracts/cardo-wire-v2-ring-lanes.yaml) | record | | |
| [cardo-wire-v2-thin-receipts.yaml](../architecture/contracts/cardo-wire-v2-thin-receipts.yaml) | record | | |
