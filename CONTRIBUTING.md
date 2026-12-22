# Contributing to cardo

cardo is a general-purpose, agent-native kernel and kernel modules. [`README.md`](README.md) says what it is and how to start. [`docs/README.md`](docs/README.md) is the catalog of its specs, guides and decisions.

## Toolchain

- Rust through rustup, at the workspace's `rust-version` (`Cargo.toml`) or newer. The workspace is edition 2024.
- A C compiler. SQLite is built from source.
- [just](https://github.com/casey/just) for the recipes.
- Python 3.11 or newer (3.12 on Windows), for the conformance suites and the `cardo` Python package.
- [cargo-nextest](https://nexte.st): `cargo install --locked cargo-nextest`, or a prebuilt binary from `https://get.nexte.st/latest/<linux|mac|windows>`.
- [cargo-machete](https://github.com/bnjbvr/cargo-machete): `cargo install --locked cargo-machete`.

## The gate

Build with `cargo build --workspace --locked`. Before you send a change, run both:

- `just verify`: clippy with warnings denied (except the four lints the `justfile` names), the tests under nextest, the doc tests, cargo-machete, `cargo fmt --check` and the source checks in `scripts/`.
- `just conformance`: every conformance suite (wire, store, programs, agent effects, code mode and the rest) against the reference hosts built from this tree.

The recipes run their compile and test steps through a command named `rbuild` when one is on `PATH`. It is an optional remote-build accelerator. Without it they run here, through `scripts/rbuild-local.sh`, with the same result.

## Windows

On Windows, `just verify` and `just install` build natively for `x86_64-pc-windows-msvc`. You need rustup's MSVC toolchain, Visual Studio 2022 Build Tools with the C++ workload and a Windows SDK, cargo-nextest and cargo-machete.

rustc finds MSVC through the `ProgramFiles(x86)` environment variable. A shell without it, such as some Git Bash setups, links with coreutils' `link` instead and fails.

## Rules for changes

- Keep the kernel neutral: no product vocabulary, and no branches on a product's type names.
- Start a semantic change in the spec that owns the behaviour (see the catalog), not in a passing code edit.
- Never renumber a spec section. Code and other repos cite sections.
- Judge a change against the goals in [`docs/decisions.md`](docs/decisions.md): agent-native, easily mounted, a shared base.
- cardo is dual-licensed under MIT or Apache-2.0. Contributions are accepted under the same terms.
