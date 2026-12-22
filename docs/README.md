# cardo docs catalog

cardo is a general-purpose agent kernel and kernel modules. [`../README.md`](../README.md) says what it does and how to start, and [`../CONTRIBUTING.md`](../CONTRIBUTING.md) says how to build, test and contribute.

Where to begin:

- To write a kernel or a module, read [the app guide](cardo-app-guide.md).
- For the words these documents use, read [the lattice spec §1](cardo-lattice-v1.md#1-vocabulary).
- To write a client, read [the wire contract](cardo-wire-v3.md).

Rules for these documents:

- Each fact has one owner. A document that needs another's fact points to its section and does not repeat it.
- Code and other repositories cite section numbers, so a section is never renumbered. A gap in the numbers is a section that was removed.
- Documents cite code by file and symbol, never by line number.
- Plans, findings and review history are not kept here.

The tables list every document with its kind, the code it describes and the tests that grade it. A tool reads the tables with the header `Document | Kind | Code | Grader`: every tracked document needs a row, and every spec needs a grader.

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
