# Decisions

The rulings that still hold and that the code can't show by itself. Each names who ruled and when. Lance Herron is cardo's maintainer.

## 0. What cardo is

**cardo is a general-purpose agent kernel, made of a kernel and kernel modules.** Ruled by Lance, 2026-11-20 and 2026-12-21. It is reusable and not tied to any one product or platform. A product builds a kernel on cardo, and modules load into that kernel to give it types, operations, handlers, checks, rules, guides and programs. The module is the unit of growth. A directory is only where a module's files live.

The words for these parts are defined in [`cardo-lattice-v1.md`](cardo-lattice-v1.md) §1, and every document uses them that way. "Lattice", "app", "directory" and "extension" are retired as words for cardo or its parts. Renaming an identifier that already uses one is a wire or API change, so those identifiers stay until protocol 4: `app.json`, `.dir()`, `.own_dir()`, the `kernel.status` fields `dirs` and `dirs_failed`, `cardo serve DIR`, `cardo check DIR`, the `cardo-app` crate, `cardo_app::App`, refusal codes, the `lattice-v1.*` tags and the spec file names.

**Three goals judge every change.** Ruled by Lance, 2026-11-15.

1. **Agent-native.** An agent learns and operates any cardo kernel from the kernel's own discovery, without reading the product's source.
2. **Easily mounted.** Standing up a new kernel does not require a Rust crate.
3. **Shared base.** Kernels share the same base operations and declarations at the wire. A second mount adds only that kernel's own types and operations.

**Each product owns its command line, and `cardo` is a developer tool.** Ruled by Lance, 2026-11-26. A product presents itself to its operators and agents through its own CLI, designed as it likes. The `cardo` binary is for people who build on cardo: someone inspecting a live kernel, a module author checking and installing a module, and the conformance suites. A product's operator manual, prompt or help text does not send its reader to `cardo`; a developer manual may. See `cardo-lattice-v1.md` §5.3 and §5.5.

## 4. The embedding kit

Built, as the `cardo-app` crate: see [`cardo-app-guide.md`](cardo-app-guide.md) §3. cardo has no contract for the process that supervises a kernel; each product's supervisor is its own.

## 5. How a product uses cardo

**A product extends cardo.** Ruled by Lance, 2026-11-15. cardo runs the kernel's lifecycle, and the product fills named openings: types, rules, handlers, programs, a store, services. The reason is that a policy cardo runs is free to every kernel, while a policy each product must wire in is one it can skip. A product that can't hand over its lifecycle composes the same parts itself, and is then graded on every policy it did not inherit (`cardo-lattice-v1.md` §9).

**There is no shared cardo process.** Ruled by Lance, 2026-10-29. A product with state in its own process compiles cardo into its own binary and runs its kernel there. A shared host could not reach that state without a transport, and it would force one cardo version on every product in it. A kernel with no Rust runs from its module under `cardo serve`, still as a process of its own. To add more, mount more kernels ([`cardo-ecosystem-contract-v1.md`](cardo-ecosystem-contract-v1.md) §1).

### 5.4 Product pins

Ruled by Lance, 2026-11-15. Kernels meet at the wire, so each product that serves protocol 3 pins its cardo release independently of the others. Within one product, every cardo crate names the same revision, because the crates share types. Versioning is `cardo-lattice-v1.md` §10.

## 6. Explicitly not recommended

- **A cardo host that loads products as plugins or dylibs.** Ruled by Lance, 2026-10-29. An in-process library or a GUI's window can't run in it, and a daemon would have to ship its state to it. This applies to a product with in-process state. A kernel with none is a module that `cardo serve` runs.
- **A type-erased `RuntimeOwner` that holds several domains.** One process can already run several owners, and each request names the owner it is for ([`cardo-wire-v3.md`](cardo-wire-v3.md) §2).
