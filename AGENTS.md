# cardo

Build with `cargo build --workspace --locked` and run the gate with `just verify`.
Keep this kernel neutral: no product vocabulary and no branches on app type names.
Semantic changes start in the spec that owns the behaviour ([`docs/README.md`](docs/README.md) is the catalog), not in a passing edit.
`just verify` may run parts on build1; a fallback is normal; hands-on is always the installed local binary.
`just verify` runs tests with cargo-nextest, so the node that runs them (build1, or this one on a fallback) needs it: `curl -LsSf https://get.nexte.st/latest/<linux|mac> | tar zxf - -C ~/.cargo/bin`.
On a Windows node (alphawin) `just verify` and `just install` build natively for x86_64-pc-windows-msvc, with no rbuild or cargo-xwin. The node needs rustup's MSVC toolchain, Visual Studio 2022 Build Tools with the C++ workload and a Windows SDK, nextest from `https://get.nexte.st/latest/windows` (a zip) and `cargo install --locked cargo-machete`. rustc finds MSVC through `ProgramFiles(x86)`; a shell without it links with Git Bash's coreutils `link` and fails.
cardo is the lattice every other Praesidium project grows on: programs start small in its openings (types, operations, handlers, feeds) and grow there. Judge a change by the three goals in `docs/decisions.md`: agent-native, easily mounted, shared base.
