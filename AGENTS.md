# cardo

Build with `cargo build --workspace --locked`; check with `just check`.
Keep this kernel neutral: no product vocabulary and no branches on domain type names.
Semantic changes start in the spec that owns the behaviour ([`docs/README.md`](docs/README.md) is the catalog), not in a passing edit.
`just check` may run parts on build1; a fallback is normal; hands-on is always the installed local binary.
