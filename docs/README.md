# cardo docs catalog

cardo is a general-purpose, agent-native kernel and kernel modules (`decisions.md`, first entry); these documents describe it and the openings programs grow into.

Every document cardo keeps, with its kind, the code it describes and what grades it. The tables with the header `Document | Kind | Code | Grader` are read by Foundry's fitkit (`doc-set`, `doc-currency`): a tracked document with no row, a spec with no grader, or a spec left behind by its code is a finding.

Each fact has one owner. A doc that needs another doc's fact points at it by section and does not restate it. Section numbers are cited from code and from other repos, so a surviving section is never renumbered. Code is cited by file and symbol, never by line number. Plans, findings and review history live in a task's artifact directory, not here.

`../README.md` says what cardo is and how to run its proof and conformance suites; `../CONTRIBUTING.md` says how to build, test and contribute.

## Specs

| Document | Kind | Code | Grader |
|---|---|---|---|
| [cardo-core-semantics-v1.md](cardo-core-semantics-v1.md) | spec | `crates/cardo-core/**` | `crates/cardo-core/tests/**` |
| [cardo-wire-v3.md](cardo-wire-v3.md) | spec | `crates/cardo-runtime/src/wire3/**`, `crates/cardo-runtime/src/query.rs`, `crates/cardo-runtime/src/ledger.rs`, `crates/cardo-runtime/src/core_adapter/discovery.rs`, `crates/cardo-proof/src/serve.rs`, `crates/cardo-ui/**` | `conformance/wire_suite.py`, `conformance/break_proxy.py`, `conformance/long_suite.py` |
| [cardo-ingest-v1.md](cardo-ingest-v1.md) | spec | `crates/cardo-runtime/src/ingest.rs`, `crates/cardo-runtime/src/core_adapter/ingest.rs`, `crates/cardo-runtime/src/core_adapter/ingest/**`, `crates/cardo-execution/src/source.rs` | `conformance/wire_suite.py` |
| [cardo-store-v1.md](cardo-store-v1.md) | spec | `crates/cardo-store/src/**`, `crates/cardo-app/src/lib.rs`, `crates/cardo-app/src/dir/ledger.rs` | `conformance/store_suite.py`, `conformance/ledger_suite.py`, `crates/cardo-store/tests/migrate.rs`, `crates/cardo-store/tests/timers.rs` |
| [cardo-subscriptions-v1.md](cardo-subscriptions-v1.md) | spec | `crates/cardo-store/src/**` | `crates/cardo-store/tests/**` |
| [cardo-projections-v1.md](cardo-projections-v1.md) | spec | `crates/cardo-runtime/src/ingest/**`, `crates/cardo-runtime/src/core_adapter.rs`, `crates/cardo-runtime/src/core_adapter/ingest.rs`, `crates/cardo-runtime/src/core_adapter/ingest/**`, `crates/cardo-store/src/foreign.rs` | `conformance/wire_suite.py`, `crates/cardo-proof/tests/ledger_ingest.rs`, `crates/cardo-store/tests/foreign.rs` |
| [cardo-programs-v1.md](cardo-programs-v1.md) | spec | `crates/cardo-execution/src/program.rs`, `crates/cardo-execution/src/supervisor.rs`, `crates/cardo-execution/src/interpreter.rs`, `crates/cardo-execution/python/cardo/**` | `conformance/program_suite.py` |
| [cardo-agent-v1.md](cardo-agent-v1.md) | spec | `crates/cardo-agent/**`, `crates/cardo-agent-contracts/**` | `conformance/agent_effect_suite.py` |
| [cardo-ecosystem-contract-v1.md](cardo-ecosystem-contract-v1.md) | spec | `crates/cardo-runtime/src/wire3/**`, `crates/ui-domain/**` | `conformance/wire_suite.py`, `conformance/live.py` |
| [cardo-lattice-v1.md](cardo-lattice-v1.md) | spec | `crates/cardo-runtime/src/wire3/**`, `crates/cardo-app/**`, `crates/cardo-cli/src/**` | `conformance/wire_suite.py`, `conformance/long_suite.py`, `conformance/code_mode_suite.py` |

## Guide and decisions

| Document | Kind | Code | Grader |
|---|---|---|---|
| [cardo-app-guide.md](cardo-app-guide.md) | guide | `crates/cardo-app/**`, `crates/cardo-client/**`, `crates/cardo-runtime-tokio/**` | `conformance/embed_suite.py`, `crates/cardo-app/tests/app.rs` |
| [CONTRIBUTING.md](../CONTRIBUTING.md) | guide | | |
| [cardo-code-mode.md](cardo-code-mode.md) | guide | `crates/cardo-cli/src/run.rs`, `crates/cardo-execution/python/cardo/**` | `conformance/code_mode_suite.py` |
| [decisions.md](decisions.md) | decisions | | |

## Diagrams

| Document | Kind | Code | Grader |
|---|---|---|---|
| [Diagram maintenance](../diagrams/README.md) | guide | | |
| [cardo-architecture](../diagrams/cardo-architecture.arris.json) | diagram | | |
| [cardo-components](../diagrams/cardo-components.arris.json) | diagram | | |
| [cardo-core-fence](../diagrams/cardo-core-fence.arris.json) | diagram | | |
| [cardo-arris-extend](../diagrams/cardo-arris-extend.arris.json) | diagram | | |
| [ecosystem-contract](../diagrams/ecosystem-contract.arris.json) | diagram | | |
| [Architecture diagram board](../diagrams/cardo.arris-board.json) | diagram | | |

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
| [cardo-wire-shared-profiles-v1.yaml](../architecture/contracts/cardo-wire-shared-profiles-v1.yaml) | record | | |
| [cardo-wire-v2-as-built-amendments.yaml](../architecture/contracts/cardo-wire-v2-as-built-amendments.yaml) | record | | |
| [cardo-wire-v2-cause.yaml](../architecture/contracts/cardo-wire-v2-cause.yaml) | record | | |
| [cardo-wire-v2-held-answers.yaml](../architecture/contracts/cardo-wire-v2-held-answers.yaml) | record | | |
| [cardo-wire-v2-idempotency.yaml](../architecture/contracts/cardo-wire-v2-idempotency.yaml) | record | | |
| [cardo-wire-v2-ledger-replay.yaml](../architecture/contracts/cardo-wire-v2-ledger-replay.yaml) | record | | |
| [cardo-wire-v2-owner-routing.yaml](../architecture/contracts/cardo-wire-v2-owner-routing.yaml) | record | | |
| [cardo-wire-v2-perf-snapshot.yaml](../architecture/contracts/cardo-wire-v2-perf-snapshot.yaml) | record | | |
| [cardo-wire-v2-ring-lanes.yaml](../architecture/contracts/cardo-wire-v2-ring-lanes.yaml) | record | | |
| [cardo-wire-v2-thin-receipts.yaml](../architecture/contracts/cardo-wire-v2-thin-receipts.yaml) | record | | |
| [cardo-wire-v3-settlements.yaml](../architecture/contracts/cardo-wire-v3-settlements.yaml) | record | | |
