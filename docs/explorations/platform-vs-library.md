# Platform or library: cardo is a library each product embeds

Status: ruled by Lance, 2026-10-29 and 2026-10-30. This page keeps the rulings and their reasons. The survey of each consumer that led to them is in git history (`c268848` and earlier pins); it described those products on that date and is not maintained here.

## 0. Result in brief

1. **cardo is not a platform process.** A product links cardo and runs its kernel inside its own process. Every consumer's domain is fed from state that lives in the product's own process, so a shared cardo host could reach none of it without a transport, and a shared process would force one cardo rev on every domain in it. The ecosystem contract scales by mounting more kernels (`cardo-ecosystem-contract-v1.md` §2).
2. **A product embeds its kernel.** HRC's projection kernel was folded into its daemon on this ruling (hrc-runtime owns that record); it has since moved to the praesidium kernel.
3. **Where "platform" is real is the library, not the process.** Products were each writing the same composition code, supervisor and socket router. Those are cardo library items (§4).

## 4. The embedding kit

| Item | State |
|---|---|
| Standard owner composition: a refusing work executor, an idle lifecycle participant, the `send` helper, the single-instance lock, the ready line, signal shutdown, ordered teardown with a watchdog | Built: the `cardo-host` crate. How to use it: `cardo-embedding-guide.md` §3 |
| One socket, several owners, routed per connection | Built: `wire::bind_routed`, wire v2 §15 |
| A supervisor contract (lease, ready line, backoff, restart cap) with a Rust reference | Not built. Each product's supervisor is its own |
| Product conformance profiles out of cardo: the suite loads a profile from a path, and each product owns its profile and fake in its own repo. cardo keeps `CardoProfile` and `UiProfile` | Not built. `conformance/wire_suite.py` still carries the Foundry, aspd and Arris profiles, and `conformance/aspd_fake.py` |
| Fetching cardo on release nodes without ssh access to a private repo | Not built |

## 5. Decisions

**RULED (Lance, 2026-10-29):**

1. **Platform-as-process: no.** §0.1 stands.
2. **A product's kernel lives in the product's process.**
3. **The embedding kit is the platform work worth funding** (§4).
4. **One collective cardo rev.** Every product pins the same cardo rev, and within a product every cardo crate names that one rev. The rev moves as a campaign across the products, per wire phase or when a cardo fix bites a consumer, not by calendar (ruled 2026-10-30). Each product's `Cargo.toml` is the record of what it pins. The campaign that next moves the rev also moves the product profiles out of cardo (§4, row 4), each product adopting its profile in the same change as its bump.

## 6. Explicitly not recommended

- A cardo "application host" binary that loads product domains as plugins or dylibs. A game engine's in-process library and a GUI's window cannot run in it, and a daemon would have to ship its state to it.
- A type-erased multi-domain `RuntimeOwner`. Several owners per process is already expressible (wire v2 §15).
