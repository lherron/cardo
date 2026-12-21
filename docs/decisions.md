# Decisions

Rulings that the code cannot express. Each entry says who ruled and when.

**cardo is general-purpose.** Ruled by Lance, 2026-12-21. cardo is a reusable kernel, not specific to Praesidium; Praesidium is one ecosystem built on it.

**Cardo is a kernel and kernel modules.** Ruled by Lance, 2026-11-20. A product builds a kernel on cardo (the arris kernel, the signal kernel, the praesidium kernel), and kernel modules load into a kernel to give it types, operations, handlers, checks, rules, guides and programs. A directory is an implementation detail: it is where a module's files live, never a term of the taxonomy. "Directory as the unit of growth" (lattice r9, 2026-11-15) diverged from the original design and is withdrawn. The module is the unit of growth.

The words, as approved with proposal r3 on 2026-11-20 (T-14130's proposal, under “Vocabulary,” chosen with a blind test of three fresh seats):

- **kernel**: what a product builds on cardo and an operator addresses (the arris kernel, the signal kernel, the praesidium kernel). It replaces "app". A running copy is an **instance**.
- **module**: the unit that loads, reloads and unloads live, defined by its lifecycle and not by a role. It replaces "directory". Its manifest is `module.json`. An **own module** ships with one product's kernel (`.own_dir`). A module may also be served alone as a kernel of its own name.
- **interface**: a file of operation definitions in a module (names, schemas, descriptions, examples, errors), data with no code. The first part of an operation's name (`sp` in `sp.queue_episode`) is its interface.
- **provider**: a named implementer of operations. A module carries at most one, named after the module. One operation may have several providers.
- **built-in**: a provider compiled into the kernel binary: cardo's base operations, the lifecycle operations, a product's Rust. Changing its code needs a restart.
- **operation**: one callable thing an interface defines. It is the only word for it.
- **handler**: the function behind one operation in a provider.
- **stdio protocol**: the JSON-lines exchange between a kernel and a provider's process.

Rules for the words: "protocol" means the wire protocol (3.x) or the stdio protocol and nothing else. "Verb" names only a position in a command line, never a second word for operation. A `.py` file is a file, never a module. Retired: "directory" and "app" as terms, "extension", and the lattice picture as the description of cardo. Program, graph, node, type, fence, receipt, revision, generation, feed, ledger, mount, owner, card and guide keep their meanings. A program is a module's long-running process; a program that implements operations is that module's provider, running as a process.

The lattice picture's three goals still stand, read with these words: an agent operates any kernel from its own discovery; standing up a kernel needs no Rust crate; a second mount adds only that kernel's own types and operations.

Renaming an existing identifier is a wire or API change. The old identifiers stay until protocol 4, including `app.json`, `.dir()`, `.own_dir()`, `kernel.status` fields `dirs` and `dirs_failed`, `cardo serve DIR`, `cardo check DIR`, the `cardo-app` crate, `cardo_app::App`, refusal codes, and the `lattice-v1.*` tags and spec file names. For the new identifiers alongside the old ones, see `cardo-lattice-v1.md` §1.

**Each product owns its command line; `cardo` is a developer tool.** Ruled by Lance, 2026-11-26. A product presents itself to its operators and agents through its own CLI, and that CLI is the product's to design. The `cardo` binary is for the people who build on cardo: a kernel developer inspecting a live kernel, a module author checking and installing a module, and the conformance suites. An operator manual (a product's agent prompt, skill, runbook or help text) does not send its reader to `cardo`; a developer manual may.

This withdraws the earlier claim that a product needs no CLI of its own and the intent that operators reach a product's operations as `cardo <mount> <operation>`. A survey on the day of the ruling found that all eight products built on cardo had their own CLI, none reused `cardo`'s, and no agent prompt or skill used a generated subcommand. Of the three goals below, the first stands at the wire: a kernel still describes itself through discovery, and a product CLI may present that however it likes. The third, that an operator who knows one kernel knows the base of the next, is no longer carried by one shared CLI; whether anything replaces it there is undecided. Commit `1235aee` removed generated commands from the developer CLI. See `cardo-lattice-v1.md` §5.3 for the product CLI and §5.5 for calling declared operations as a developer.

**The kernel-and-modules ruling of 2026-11-20 supersedes this wording.** **What cardo is for: the lattice every Praesidium project is built on.** Ruled by Lance, 2026-11-15. cardo is the scaffold for every other Praesidium project, and Praesidium is the latticework those projects form on it. The picture is a bone scaffold: a porous structure with openings that living tissue grows into until the two are one load-bearing thing. cardo is the structure, and programs are what grows. A program is not installed onto cardo as a finished product; it starts small in an opening the lattice already has (a type, an operation, a handler file, a feed) and grows from there, and the lattice stays in place and carries it. So cardo's job is to offer the right openings and hold their shape, not to be an application. Three goals follow, and a change to cardo is judged against them:

1. **Agent-native.** An agent learns and operates any cardo app from the app's own runtime discovery, without reading product source.
2. **Easily mounted.** Standing up a new app does not require a Rust crate.
3. **Shared base.** An operator who knows one cardo app knows the base of every other: a second mount adds only that app's own types and operations to what the operator must hold.

**An app extends cardo.** Ruled by Lance, 2026-11-15; contract `cardo.lattice-v1` §9. cardo owns an app's lifecycle and the product fills named openings (types, rules, handlers, programs, a store, services). The product still compiles into its own binary and runs in its own process, so the rulings below about process placement stand; what is replaced is the product owning `main` and assembling a kernel from a library, because a policy cardo runs is free to every app and a policy a product must wire in is one it can skip. The library layer stays underneath: a product that cannot give cardo its lifecycle composes the parts itself, and is then graded on every policy it did not inherit. This takes effect as products move to protocol 3; until then the text below describes them.

**Platform or library: cardo is a library each product embeds.** Ruled by Lance, 2026-10-29 and 2026-10-30. The survey of each consumer that led to these rulings is in git history (`c268848` and earlier pins).

## 0. Result in brief

1. **cardo is not a platform process.** A product links cardo and runs its kernel inside its own process. Every consumer's domain is fed from state that lives in the product's own process, so a shared cardo host could reach none of it without a transport, and a shared process would force one cardo rev on every domain in it. The ecosystem contract scales by mounting more kernels (`cardo-ecosystem-contract-v1.md` §1).
2. **A product embeds its kernel.** HRC's projection kernel was folded into its daemon on this ruling (hrc-runtime owns that record); it has since moved to the praesidium kernel.
3. **Where "platform" is real is the library, not the process.** Products were each writing the same composition code, supervisor and socket router. Those are cardo library items (§4).

## 4. The embedding kit

| Item | State |
|---|---|
| Standard owner composition: a refusing work executor, an idle lifecycle participant, the `send` helper, the single-instance lock, the ready line, signal shutdown, ordered teardown with a watchdog | Built: the `cardo-app` crate, which runs it for every kernel (`App::run`) and exposes it in `cardo_app::parts` and `cardo_app::process` for a product that drops down. How to use it: `cardo-app-guide.md` §3 |
| One socket, several owners | Protocol 3 names the owner on each request (`docs/cardo-wire-v3.md` §2). |
| A supervisor contract (lease, ready line, backoff, restart cap) with a Rust reference | Not built. Each product's supervisor is its own |
| Product conformance profiles | Each product owns its profiles and fixtures. Cardo keeps the reference profiles (`docs/cardo-wire-v3.md` §0). |
| Fetching cardo on release nodes without ssh access to a private repo | Not built |

## 5. Decisions

**RULED (Lance, 2026-10-29):**

1. **Platform-as-process: no.** §0.1 stands.
2. **A product's kernel lives in the product's process.**
3. **The embedding kit is the platform work worth funding** (§4).

### 5.4 Product pins

**RULED (Lance, 2026-11-15):** kernels meet at the wire, so products pin Cardo releases independently when they serve protocol 3. Within each product, all Cardo crates share a revision because their types are shared. This supersedes the fleet-wide pin that let products migrate together before protocol 3. The versioning contract is `cardo-lattice-v1.md` §10.

## 6. Explicitly not recommended

- *Amended (Lance, 2026-11-15; contract `cardo.lattice-v1` §2): this entry applies only to a product with in-process state. An app with none is served from a directory by the generic kernel.* A cardo "application host" binary that loads product domains as plugins or dylibs. A game engine's in-process library and a GUI's window cannot run in it, and a daemon would have to ship its state to it.
- A type-erased multi-domain `RuntimeOwner`. Several owners per process is already expressible (`docs/cardo-wire-v3.md` §2).
