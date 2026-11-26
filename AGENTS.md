# cardo

Build with `cargo build --workspace --locked` and run the gate with `just verify`.
Keep this kernel neutral: no product vocabulary and no branches on app type names.
Semantic changes start in the spec that owns the behaviour ([`docs/README.md`](docs/README.md) is the catalog), not in a passing edit.
`just verify` may run parts on build1; a fallback is normal; hands-on is always the installed local binary.
`just verify` runs tests with cargo-nextest, so the node that runs them (build1, or this one on a fallback) needs it: `curl -LsSf https://get.nexte.st/latest/<linux|mac> | tar zxf - -C ~/.cargo/bin`.
cardo is the lattice every other Praesidium project grows on: programs start small in its openings (types, operations, handlers, feeds) and grow there. Judge a change by the three goals in `docs/decisions.md`: agent-native, easily mounted, shared base.
