# cardo

Build with `cargo build --workspace --locked`; check with `just check`.
Keep this kernel neutral: no product vocabulary and no branches on domain type names.
Semantic changes start in the spec that owns the behaviour ([`docs/README.md`](docs/README.md) is the catalog), not in a passing edit.
`just check` may run parts on build1; a fallback is normal; hands-on is always the installed local binary.
cardo is the lattice every other Praesidium project grows on: programs start small in its openings (types, operations, handlers, feeds) and grow there. Judge a change by the three goals in `docs/decisions.md`: agent-native, easily mounted, shared base.
