# Platform or library: should cardo host applications, and should hrc-kernel fold into rusthrc?

Status: r1, 2026-10-29, mable@cardo:primary. Finding, no code. Lance asked whether cardo should move from "a library each product embeds in its own process" to "a platform that hosts applications", and whether `rusthrc` and `hrc-kernel` should become one process. Evidence pins: cardo `c268848`, hrc-runtime `66c1b22e`, agent-spaces `2c2c8acb`, arris `a67d930d`, foundry `fb54685`-pinned HEAD, seraxis `d4925ae`-pinned HEAD, loggia HEAD. Paths are relative to each repo.

## 0. Result in brief

1. **Two different questions are bundled, and they pull opposite ways.** "cardo hosts applications" (one cardo process, many domains) is the *platform* model. "hrc-kernel folds into rusthrc" is the *library* model finished: the product embeds its kernel, which is what Q1 ruled (T-11381, "as foundry does"). Doing the second does not move toward the first.
2. **Recommend against the platform model as a process.** Every consumer's domain is fed from state that lives in the product's own process (§2). Pulling that domain into a shared host means pushing the product's state across a process boundary, which is exactly the shape hrc-kernel has today and exactly where its pain is (§3). The ecosystem contract already scales by mounting more kernels (RULED, §2 there); loggia has three mounts configured and needs no kernel host.
3. **Recommend folding hrc-kernel into rusthrc**, as a stage of the HRC port, not as "consolidation". The reasons the kernel was a sidecar are gone: it was built as a facade when Bun owned the store, and rusthrc is now the owner on all three nodes. The deferred consolidation track (migration §9, trigger G0) is about brokers, aspc and plugins moving into the daemon. It does not block this and this does not touch it (§3.3).
4. **Where "platform" is real is the SDK, not the process.** Five products wrote the same composition boilerplate, three repos wrote the same supervisor, two wrote their own multi-owner socket router, four pin four different cardo revs, and cardo's own repo carries a per-product conformance fake for each consumer. Those are library-ergonomics gaps, each fixable as a cardo crate or a rule (§4). That is the platform work worth funding.

## 1. The two models, in cardo's own terms

`RuntimeOwner::start<A: DispatchAdapter>` (`crates/cardo-runtime/src/service/mod.rs:310`) takes one adapter; `CoreAdapter<D: Domain>` (`core_adapter.rs:87`) is one domain type; `wire::bind(client, socket)` (`wire.rs:92`) serves one owner's client on one socket. One owner, one domain, one socket, one thread. A process that "hosts several domains" is therefore N owners side by side, each with its own owner thread and either its own socket or a router in front (arris wrote one, §2). Nothing in the runtime is shared across owners except the process. So the platform model buys process co-location and nothing else from cardo's side; everything it would share has to be built.

## 2. What the consumers actually look like

| consumer | process shape | where the domain's state comes from | cardo rev | cardo-touching code |
|---|---|---|---|---|
| **hrc-kernel** (hrc-runtime) | separate process, started and restarted by **Loggia**, not by rusthrc; dies with Loggia; absent on svc/hrcdev | rusthrc's `state.sqlite`, opened read-only and polled every 1 s (`Wake::never()`), plus HTTP POSTs to `hrc.sock` for `seat.summon/restart/send` | `1796e1c` (10-19) | 498 (kernel) + 2,355 (hrc-domain) |
| **raspd** (agent-spaces) | own launchd job, strangler front door in front of Bun aspd | its own request traffic, in process memory; no store; invariant forbids cardo on the request path | `1796e1c`, shared with hrc-runtime by comment | 663 of 18.2k (3.6%) |
| **foundry-kernel** | child of the Bun host (`host/src/kernel.ts`), one per project, two sockets (`kernel.sock`, `agent.sock`), Python ingest worker | its own `foundry.db` / `fitkit.db` beside the document | `fb54685` (10-15) | all of 1,683 (kernel) over 13.7k of domain |
| **seraxis-kernel** | standalone, spawned ad hoc by Python scripts, no supervisor; **or a cdylib inside Unity's process** | a 60 Hz sim loop that never enters `doms` (5 ms a commit); its own event ring beside cardo's | `d4925ae` (10-19) | 1,537 + 698 |
| **arris** | one product binary; CLI, GPUI window, `arris serve`, Codex child, HRC bridge in one process; **several owners per process** (one per board frame) behind one socket via its own `BoardRouter` | its own `Session`; arris is a whole `DispatchAdapter`, not a `CoreAdapter` provider | `6381686` runtime + `407c3be` agent, the latter on a side branch | ~86k product + ~86k kernel |

Two facts carry the argument:

- **The domain is downstream of product-local state in every case.** raspd's observations are its own in-memory request log. seraxis's world is a tick loop that deliberately stays out of `doms`. foundry's situation is its own SQLite plus a Python worker. arris's documents are arris's `Session`. HRC's `hrc` document is a projection of `state.sqlite`. A shared cardo host can reach none of these without a transport, and the one consumer that uses a transport today (hrc-kernel over SQLite-read-only plus HTTP) is the one with the pain list in §3.1.
- **Consumers move at their own pace.** Four distinct revs, 19 to 101 commits behind main; arris keeps two pins, one on a branch, by stated choice (`Cargo.toml:44-47`). A shared process forces one rev on every domain in it, so every bump becomes a fleet-wide campaign. Nothing in the surveys says anyone wants that.

What a platform process *would* remove: the stub `WorkExecutor` and `LifecycleParticipant` each product copies (foundry `main.rs:162-203`, seraxis `wire.rs:388-427`, raspd `kernel.rs:21-62`, hrc-kernel `main.rs:22-62`, arris twice), the lease/ready-line/flock conventions restated per repo, the supervisor written in TS (foundry), Swift (loggia) and Rust (foundry's recovery supervisor), and arris's router. All of that is removable as library code (§4) without changing who owns the process.

## 3. hrc-kernel into rusthrc

### 3.1 Why the sidecar exists, and what it costs now

The kernel was specified as a facade when the TS daemon owned `state.sqlite` (migration §0, "facade first"): it could be stopped alone, TS did not grow to serve it, and Loggia was its only consumer. Since then: rusthrc is the execution owner on max3, svc and hrcdev; the kernel reads the store directly (`f99c8878`, `hrc-domain/src/native.rs`), which the contract still says it never does (`hrc-rust-migration.yaml:60`, migration §12); and its writes are HTTP loops back into the same node's daemon.

What the separate process costs, from the record:

| cost | evidence |
|---|---|
| **Declaration skew between producer and kernel.** rusthrc projects a field the kernel's hrc-domain has not declared; the kernel refuses the row, never catches up, Loggia shows zero seats. | T-12017 (`19e5dcb2`, `seat.attention`); `hrcpty` on `hrc.runtime` undeclared from `7ee9b501` until `4fc4b10f`. The install now boots a candidate kernel against the live ledger before flipping (T-12019) to catch this class. |
| **Two release links.** rusthrc runs from `var/hrc-owner/hrc-runtime-current` (flips at stage+restart); the kernel runs from `~/.bun/install/hrc-runtime-current` (flips only when Loggia restarts it). | Live 2026-10-29: kernel started 13:33, rusthrc 16:34, different images. |
| **Polling, not wake.** rusthrc has an in-process ledger watch its own followers use; the kernel cannot reach it and polls every 1 s with a 10 min full resync. | `hrc-domain/src/native.rs:184-189`, `hrc-kernel/src/main.rs:223-227`. |
| **Route emulation duplicated.** `NativeRead` re-implements `/v1/sessions` dedup, `/v1/events/tail` and seat parsing that rusthrc already has, behind an HTTP-shaped `ProjectionReader` trait that is now in-process. | `native.rs:75-140, 203-243` vs `hrc-native/src/server/projection/*`. |
| **Writes as HTTP to self.** `seat.summon/restart/send` each spawn a thread and POST to `hrc.sock`, 120 s timeout, no retry; `hrc_unavailable` across every rusthrc restart. | `hrc-domain/src/api.rs:120-160`. |
| **Lifecycle tied to Loggia.** No kernel on svc or hrcdev; an agent on max3 cannot inspect through the kernel unless Loggia is up. | `KernelSupervisor.swift:14`; live ppid check. |
| **Startup hazards found the hard way.** 15–20 GB and 22 min bootstrap before T-11919; "serving" announced before first load (R-00477); a scratch daemon's prune deleting the release the kernel ran from (T-11830). | commit log. |

### 3.2 What folding it in changes

Rusthrc opens one `RuntimeOwner` with `CoreAdapter<CoreDomain>` beside its HTTP server, serves the cardo wire on `hrc-kernel.sock` from the same binary, and feeds the projector from its own ledger watch. Specifically:

- **Ingest becomes a Rust binding over the in-process ledger** (cardo B1/S5, built; `cardo-embedding-guide.md` §9), fed by rusthrc's existing watch instead of a 1 s poll. The projector's reads go through the same `hrc_store::presentation` mappers rusthrc's routes use. `NativeRead` and the HTTP `ProjectionReader` path retire.
- **Operations are function calls.** `seat.summon/restart/send` become `OperationBinding`s that call the same code the HTTP handlers call, off the owner thread (a binding blocks the owner; guide §4). No socket round trip, no `hrc_unavailable`.
- **One declaration source.** The field declarations and the projector live in one crate the daemon links, so a producer cannot ship a field the kernel does not declare. T-12017's class is gone by construction, and the T-12019 bootstrap gate becomes a startup self-check rather than an install stage.
- **One release, one restart doctrine.** The kernel restarts when rusthrc does. That is a change for Loggia: today a mount survives a rusthrc restart; folded, a restart mints a new `host_incarnation`, the mount sees it and resyncs (K1–K5, built, T-11428/T-11429). Rebuild is 3–4 s since T-11919. Loggia already handles this for `cardo-ui`.
- **Available everywhere rusthrc is.** svc and hrcdev get a kernel; `kq.py` and agents inspect without Loggia.
- **Async seam.** rusthrc is tokio; cardo's owner is a blocking crossbeam loop. `cardo-runtime-tokio` (A1, T-11407) exists for exactly this and has no user yet; this is its first.

Costs and decisions:

- **Crate-edge invariant.** `hrc-runtime.rust-crate-edges` (T-11941) forbids hrc-native depending on hrc-domain. Fold means amending it: hrc-domain's projector and declarations become a dependency of the hrc-native library (or move into it), and the `hrc-kernel` binary retires. A rule to amend, not a technical wall.
- **Kernel reads off the store mutex.** rusthrc serialises everything on one `Mutex<Store>` (`CLAUDE.md:76-78`); whole-table reads there stall mail and turns. The projector must keep its own read connection (what `NativeRead` does today). Non-negotiable in the spec.
- **Owner panic ends the process** (A2, `fatal_on_panic`, exit 101). Folded, a kernel panic restarts the daemon. launchd restarts it, brokers reattach (39/39, 50/50 measured). Acceptable, but the spec should say it, and the panic audit (A2) should be re-run on hrc-domain.
- **Memory.** T-11449: per-subscriber memory scales with document size and is not released on close (21.5 GB at 500 subscribers at 10× live set). Inside the daemon that is the daemon's memory. Fix or bound it before the fold; Loggia is the only subscriber today, so the bound is small, but it must be stated.
- **Contract drift to clean up regardless.** The migration contract's "never opens state.sqlite" is already false. Amend it on the same thread.

### 3.3 Relation to the deferred consolidation (Track G)

Migration §9 defers consolidation until finding G0: a strategy for keeping *in-process broker tasks and their harness pipes* alive across an HRC upgrade. Brokers stay in leased tmux and hrc-pty processes under this recommendation; nothing here moves a pipe into the daemon. G0 and Track G stay deferred, untouched. "Port first, consolidate later" (Lance, 2026-10-19) was about brokers; the kernel was never the thing being kept out.

Placement in the parity plan: `hrc-rust-parity.md` N4 already says "the kernel projecting from the native ledger" with gate "Loggia attaches to a seat through the native kernel". N4 is where the fold belongs. It should be decided before N4 builds a second sidecar reader over the native ledger.

## 4. The platform work that is real: an embedding kit

Each row is duplicated today and is a bounded cardo library item. None changes the process model.

| item | duplicated where | shape |
|---|---|---|
| **Standard owner composition**: refusing `WorkExecutor`, trivial `LifecycleParticipant`, `send` helper, single-instance lock, ready line after bind, SIGTERM stop, ordered teardown with a watchdog | foundry, seraxis, raspd, hrc-kernel, arris ×2 | a `cardo-host` crate; `cardo-proof` and `cardo-ui` adopt it first |
| **Multi-owner wire router**: one socket, N owners, routed by document or mount | arris `BoardRouter` + `kernel_socket.rs` (726 lines); seraxis's second ring is a cousin | `wire::bind_many` or a router in `cardo-host`; arris deletes ~1k lines |
| **Supervisor pattern** (lease, ready line, backoff, restart cap) | foundry `kernel.ts` (TS), loggia `KernelSupervisor.swift`, foundry `recovery.rs` | a documented contract plus a Rust reference in `cardo-host`; the TS and Swift copies stay but cite one source |
| **Rev policy** | four revs, one side branch, a shared-rev comment coupling raspd to hrc-runtime | one rule: the collective tracks one cardo rev, bumped as a campaign per quarter or per wire phase; arris retires its pin branch on the next bump as `a67d930d` already intends |
| **Conformance profiles out of cardo** | `conformance/hrc_fake.py`, `aspd_fake.py`, `ServedProductProfile` live in cardo | the suite takes a profile plugin path; each product owns its fake in its own repo |
| **Private-repo fetch** | agent-spaces `privateGitFetchEnv` (7af59c91); every release node needs cargo + ssh | either make cardo public or publish the crates to a registry the release nodes trust |

## 5. Decisions

**RULED (Lance, 2026-10-29):**

1. **Platform-as-process: no.** §0.2 stands.
2. **Fold hrc-kernel into rusthrc.** hrc-runtime T-12067 (`rust-native-parity/fold-hrc-kernel-into-rusthrc`) carries the ten items the spec settles; owner mable@hrc-runtime, review `daedalus@hrc-runtime:T-12067`. N4 (T-11872) completed with the API-fed kernel still separate, so the fold is its successor, not an amendment. **Done 2026-10-30:** spec APPROVED (hrc-runtime 1e5109af §8.1, one reject cycle, F1 resolved by activation order); live fleet-wide at rusthrc 1995ce45 on max3, svc and hrcdev, rusthrc owning `hrc-kernel.sock`, no standalone hrc-kernel anywhere; a daemon restart rebuilds the kernel under a new `host_incarnation` and catches up in about 11 s with Loggia resyncing. Cardo's gate 2: `wire_suite.py --target hrc` grades the installed rusthrc from a scratch daemon through HRC's own routes (T-12146, 2e5e279; `hrc_fake.py` retired): 9/9 green, 14 n/a, `hrc_live` green against max3's socket. T-11449 settled high-water (T-12138).

3. **Embedding kit, rows 1 and 2 landed.** Campaign `cardo/embedding-kit`: T-12068 `cardo-host` crate (54558da, PASS), T-12069 per-connection owner routing, wire v2 §15, daedalus APPROVE fc33286 (12bd05d, PASS). Row 2 is finished by §15 r2 (T-12144: router host ops, selection metadata and release, selection refusal details, owner retirement; cardo-host `Shutdown::wait` and a standalone watchdog), the gaps arris found on its adoption attempt (T-12073 landing 3), with the arris adoption as T-12145 (Lance "go", 2026-10-30). Rows 3–6 ride along or wait.
4. **One collective cardo rev**, bumped per wire phase or notable fix, not by calendar. **Current collective rev: `e080cef`** (2026-10-30: §15 r2 a2e39f1, owner-declared `document.inspect` 2d82b00, retire/name-reuse e080cef, all T-12144/T-12147); foundry, seraxis, raspd and hrc-runtime sit one bump behind at `12bd05d` and move at the next campaign, since nothing after 12bd05d changes a `run` user or a single-owner wire (their source snapshots built unchanged, T-12144). arris pins `3ba6130` (T-12145, landed 487d89b0: `arris serve` on `bind_routed`, `KernelSocket`/`BoardRouter` deleted, net −430 Rust lines, arris routing leg 13/13 in its own `just wire-conformance`). hrc-runtime moves to `2d62819` (T-12170: a wire connection costs one fd and releases it on close; it matters for rusthrc's in-process kernel). **Next bump (RULED, Lance 2026-10-30):** no campaign until the next wire phase or a cardo fix that bites a consumer; that campaign also moves the product profiles (Foundry, Hrc, Aspd, Arris and their fakes) out of `conformance/wire_suite.py` into each product's repo, behind a profile path the suite loads (seraxis's pattern), with each product adopting its profile in the same change as its bump; cardo keeps `CardoProfile` and `UiProfile`, and its `just conformance` reports installed-consumer legs without failing on them. Five §15 gaps were found and fixed by that adoption (r2, owner-declared `document.inspect`, retire/name reuse, `document.query` fence code per dialect, detach without an owner r2.1): the first real multi-owner consumer is what shaped the router. First bump campaign, dispatched 2026-10-30: foundry T-12070, seraxis T-12071 (cody), agent-spaces/raspd T-12072, arris T-12073 (clod). Each moves to one rev, adopts `cardo-host` and deletes its copies; arris also unifies its agent pin, retires `pin/arris-8c3eaa6-T-10256` and adopts owner routing; raspd's activation turns the aspd conformance profile green. hrc-runtime bumps inside T-12067. One bump, two payoffs. The fact that forced the ruling: K1–K4 (minted `host_incarnation`, 6d69518, 2026-10-19) postdate foundry's and arris's runtime pins (both 2026-10-15), so the restart defect of `restart-contract.md` §1.2, a mount silently missing a rebuild after a kernel restart, is live in both today.

## 6. Explicitly not recommended

- A cardo "application host" binary that loads product domains as plugins or dylibs. Seraxis's Unity cdylib and arris's GPUI window cannot run in it; raspd and HRC would have to ship their state to it.
- Moving brokers, aspc or the injector into rusthrc. That is Track G and waits on G0.
- A type-erased multi-domain `RuntimeOwner`. N owners per process is already expressible; arris does it.
