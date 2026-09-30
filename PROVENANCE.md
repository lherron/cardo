# Provenance

Extracted from `lherron/arris` at source commit `d6144224b69ed9e7c6236c401407c6869cad8064` on `origin/main` with `git filter-repo` path filtering and renaming. The filtered commits remain in this repository's history.

| cardo path | arris source path |
| --- | --- |
| `crates/cardo-core` | `kernel-prototype/crates/arris-kernel-core` |
| `crates/cardo-execution` | `kernel-prototype/crates/arris-kernel-execution` |
| `crates/cardo-runtime` | `codex-prototype/crates/arris-application-runtime` |
| `crates/nonvisual-domain` | `kernel-prototype/crates/nonvisual-domain` |

## cardo-agent harvest (T-09923)

Imported from `lherron/arris` at source commit `b5763bdb082d20ec829f4334267bd30f7d0ec30b` with `git filter-repo` path filtering and renaming, merged with its filtered history (spec `docs/cardo-agent-v1.md` §2.1-2.2).

| cardo path | arris source path |
| --- | --- |
| `crates/cardo-agent-contracts` | `codex-prototype/crates/arris-agent-contracts` |
| `crates/cardo-agent` | `codex-prototype/crates/arris-agent-host` |

Serde-neutral renames: `ConfiguredMcpDelegate` → `DelegatedExecution`, `ConfiguredMcpHost` → `DelegatedExecutionHost`, `ConfiguredCallOutcome` → `DelegatedCallOutcome`. `RuntimeAdapter` was deleted (no implementations). Runtime-visible strings (`service_boundary: "arris-agent-host"`, `arris-host-*` thread names) are unchanged in Phase A.
