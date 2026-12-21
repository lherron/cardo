# Contributing to cardo

cardo is a general-purpose, agent-native kernel and kernel modules. [`docs/README.md`](docs/README.md) is the catalog of its specs, guides and decisions.

## Toolchain

- Rust through rustup, at the workspace's pinned version (`rust-version` in `Cargo.toml`, edition 2024).
- [just](https://github.com/casey/just) for the recipes.
- Python 3.11 or newer: the conformance suites and the `cardo` Python package run on it.
- [cargo-nextest](https://nexte.st) (`cargo install --locked cargo-nextest`, or a prebuilt binary from `https://get.nexte.st/latest/<linux|mac|windows>`).
- [cargo-machete](https://github.com/bnjbvr/cargo-machete) (`cargo install --locked cargo-machete`).

## The gate

Build with `cargo build --workspace --locked`. Before sending a change, run:

- `just verify`: clippy with warnings denied, the tests under nextest, doc tests, cargo-machete, `cargo fmt --check` and the layering checks in `scripts/`.
- `just conformance`: the wire, store, program and agent conformance suites against the reference hosts built from this tree.

`rbuild`, when it is on `PATH`, is an optional remote-build accelerator: the recipes hand compile and test steps to it. Without it they run locally through `scripts/rbuild-local.sh`, with the same result.

## Windows

On Windows, `just verify` and `just install` build natively for `x86_64-pc-windows-msvc`. You need rustup's MSVC toolchain, Visual Studio 2022 Build Tools with the C++ workload and a Windows SDK, cargo-nextest and cargo-machete. rustc finds MSVC through the `ProgramFiles(x86)` environment variable; a shell without it (some Git Bash setups) links with coreutils' `link` instead and fails.

## Rules for changes

- Keep the kernel neutral: no product vocabulary, and no branches on a product's type names.
- A semantic change starts in the spec that owns the behaviour (see the catalog), not in a passing code edit. Specs cite sections that code and other repos depend on, so a section is never renumbered.
- Judge a change against the goals in [`docs/decisions.md`](docs/decisions.md): agent-native, easily mounted, a shared base.
- cardo is dual-licensed under MIT or Apache-2.0; contributions are accepted under the same terms.
