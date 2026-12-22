# cardo

cardo is a general-purpose, reusable kernel for agent-operated software. A product links cardo as a Rust library and runs a kernel in its own process. The kernel holds the product's state as typed graphs, commits every change as a fenced transaction, loads modules live, and describes itself over a local wire so an agent can learn and operate it from its own discovery, without reading the product's source.

cardo runs no models and no agent loops. It is what agents act on: the state they read, the operations they call, and the authority every tool-call effect passes through.

[![An agent, or a CLI or viewer, calls a kernel over the protocol 3 wire. The owner thread orders every request, commits fenced writes to typed graphs saved as files, keeps ledgers and keys in SQLite, and calls supervised Python programs that bring in facts from outside systems. Modules loaded live and product code compiled in extend the kernel. An optional effect authority journals and fences agent tool calls.](diagrams/cardo-architecture.png)](diagrams/cardo-architecture.png)

## What a kernel gives you

- **Typed graphs with fenced writes.** Every read returns a fence, and a write presents it. A fence that is stale when the call arrives is refused and nothing changes; a Python handler's write is checked again, when it commits, against what the handler read. Each commit moves the revision by one and returns a receipt, with undo and redo.
- **Live modules.** A module is a directory with interfaces (operation definitions as data), a provider (Rust built-ins or a Python program), rules, checks and guides. It loads, reloads and unloads while the kernel runs. A new kernel needs no Rust crate: `cardo new DIR`, then `cardo serve DIR`.
- **A self-describing wire.** Protocol 3 is JSON Lines over a Unix socket. Discovery lists every module, operation, schema, example and refusal, so an agent learns a kernel from the kernel.
- **Durable state.** A SQLite store (bundled 3.54 with FTS5 and JSON1), a ledger, subscriptions, and ingest that projects external sources into graphs with resumable cursors.
- **Agent effect authority.** `cardo-agent` journals and fences the effects of agent tool calls, in-process or over its own effect wire.
- **Conformance.** A black-box wire suite grades any kernel, and a break proxy proves each assertion class can fail.

## Quick start

Requires Rust 1.95+, a C compiler (SQLite is built from source), `just` and Python 3.11+.

```sh
git clone https://github.com/lherron/cardo && cd cardo
just install          # the cardo CLI and the reference hosts, into ~/.cargo/bin

cardo new hello       # an empty module, as a directory
cardo serve hello     # a kernel over it; stays in the foreground
```

Then, from another terminal:

```sh
cardo hello card      # what the kernel offers, from its own discovery
cardo hello stop
```

`cardo help` is the developer manual: `cardo help modules` goes from an empty directory to a working operation.

## Embedding cardo

Products depend on cardo by git, pinned to a release tag. Every cardo crate must name the same revision:

```toml
[workspace.dependencies]
cardo-app     = { git = "https://github.com/lherron/cardo", tag = "lattice-vX.Y" }
cardo-runtime = { git = "https://github.com/lherron/cardo", tag = "lattice-vX.Y" }
```

[`docs/cardo-app-guide.md`](docs/cardo-app-guide.md) walks through building a kernel on `cardo-app`. A kernel keeps its socket, lock and registry record under a root directory, which it resolves in this order: `--root DIR`, the `CARDO_ROOT` environment variable, the product's own default, then the platform default (`~/.local/share/cardo` on Linux and macOS, `%LOCALAPPDATA%\cardo` on Windows).

## Crates

| Crate | Role |
|---|---|
| `cardo-core` | Graphs, fences, transactions, persistence |
| `cardo-execution` | Derived-work scheduling, Python programs and their supervisor |
| `cardo-runtime`, `cardo-runtime-tokio` | The single-owner runtime, the protocol 3 wire, and a Tokio adapter |
| `cardo-store` | SQLite primitives over the product's own connection |
| `cardo-app` | Kernel lifecycle, modules and the registry record: the usual entry point |
| `cardo-client` | Calls against a live kernel |
| `cardo-agent`, `cardo-agent-contracts` | Effect authority for agent tool calls |
| `cardo-cli` | The `cardo` developer CLI |
| `cardo-local`, `cardo-local-tokio` | Local sockets and platform plumbing |
| `cardo-ui`, `ui-domain`, `nonvisual-domain`, `cardo-proof` | Reference kernels and the end-to-end proof |

## Documentation

[`docs/README.md`](docs/README.md) catalogs the specs: the wire ([`cardo-wire-v3.md`](docs/cardo-wire-v3.md)), core semantics, programs, ingest, store, agent effects and the design decisions. [`CONTRIBUTING.md`](CONTRIBUTING.md) covers the toolchain and the gate, `just verify`, which also needs cargo-nextest and cargo-machete.

## Status

cardo is pre-1.0 and changes quickly. Releases are `lattice-v1.*` tags, and each tag's notes list its public breaks. Wire protocol 3 is stable within a major version. cardo runs in production behind several kernels: an agent runtime, an agent-spaces daemon, a diagram editor, a build-quality service and a UI host.

## License

Licensed under either of [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
