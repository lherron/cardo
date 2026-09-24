# Remaining Arris vocabulary in moved sources

These occurrences are retained verbatim from the source extraction; semantic cleanup belongs to later campaign work.

- `crates/cardo-runtime/src/lib.rs`: four test uses of `workspace.arris.json` as a saved-document filename.
- `crates/cardo-execution/src/{service,worker}.rs`: five `[arris-kernel-execution]` diagnostic prefixes and two test worker path/module names (`arris-test-python`, `arris_worker`).
- `crates/cardo-execution/src/{identity,lib,error}.rs` and `crates/nonvisual-domain/src/lib.rs`: four documentation comments naming Arris or its former facade.

The `arris_kernel_*` and `arris_application_runtime` code paths, package names, and lib names were renamed to `cardo_*`. No source identifiers containing Arris remain outside the retained test fixture names above.
