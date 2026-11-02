# cardo wire v2, phase 3: attachable resources

> Amendment 2026-11-02 (P-00919, T-12361; kernel record r1.9): HRC’s projection moved to the praesidium kernel, document `praesidium`, with `seat`, `runtime` and `generation` types at `~/praesidium/var/run/praesidium/kernel.sock`. Earlier HRC document and process descriptions below are historical. A5 is closed (T-11426, 9cc10d1); `bench/hrc_a5.py` is retired. Live conformance: `python3 conformance/wire_suite.py --target praesidium --workdir DIR`.

Status: r2, 2026-10-15, RULED by Lance (D1–D4 below). Author mable. Spec for campaign P-00826 task T-11003 (and the loggia side of T-11004, consumer 3). It cites `cardo-ecosystem-contract-v1.md` ("the contract", §1 resource, §5 phase 3, §6 Terminal/GhosttyKit, §7 order 3), `cardo-wire-v2.md` (phases 1–2, landed) and `loggia-phase1-spec.md`, and restates none. Precondition met: phases 1–2 are graded on cardo-proof (12/12), cardo-ui (11/11) and foundry (5/5 + n/a). **This page is the decision record for Lance before T-11003/T-11004 are built**; it is not dispatched until he rules on §0.

## 0. What the inventory found, and the decisions it forces

Three facts (measured 2026-10-15, hrc-ios/arris/foundry at HEAD):

1. **The terminal attach layer is small and generic.** `TerminalSurfaceView` + `GhosttyRuntime` turn a `TerminalLaunch` into a libghostty surface; `TmuxAttachCommand` validates `{socketPath, target, argv?}` (forbidden tokens, `-S` must equal the socket, `-t` well-formed); `SSHRelay.wrap` multiplexes over an existing master; `BorrowedSurfaceHost` parents a surface without owning it. ~1.4k lines. Everything HRC in the path (`AttachInfoProbe` over the ACP gateway, `SessionAttachRouter`'s tickets, `bindingFence {hostSessionId, runtimeId, generation}`, `SelectedSession`) is the *source* of the descriptor, not its use. The cost is the vendored `GhosttyKit.xcframework`: 129 MB static library, gitignored, built by `scripts/build-libghostty.sh` from a pinned ghostty commit + zig 0.16 (memory: [[mini-ghostmux-scriptable-ghostty]] notes the zig pin matters).
2. **Arris has no canvas stream.** `arris serve`'s socket is one-request-one-response JSON Lines with no push; the only renders are `output.export_png/export_svg` (files) and an in-process thumbnailer (`board_serve/thumbnails.rs`: re-renders a ≤512 px PNG on each `AuthoredCommitted` and wakes in-process consumers; not on the socket). `arris.surface` is a paint container node, not a live surface; the attachable unit is a page or board frame. "canvas-stream" exists only in the contract's example.
3. **Foundry declares nothing attachable, but its seats are tmux windows.** `resident:seat-<id>` on `tmuxSocket` from the host descriptor, with a register-attach / complete-attach handshake in the host (`cli.ts normal()`), read-only first, writer promoted. The kernel's node types are observation-only.

So "resources" is two different things, and the contract's phase 3 line covers both with one word:

- **A terminal attach** (`tmux-attach`): a descriptor the host turns into a libghostty surface. Real today (HRC sessions, foundry seats). Needs GhosttyKit back in loggia.
- **A canvas** (`canvas-stream`): a stream of frames the host paints. Does not exist in any kernel; arris would have to grow a frame stream on its socket (the thumbnailer made socket-reachable, or `events.subscribe` carrying frame digests + `publication.source_asset` pulls).

**Decisions — RULED by Lance, 2026-10-15 12:05 CDT:** D1 (a) tmux-attach only; D2 (a) foundry seats; D3 yes, vendored as HRCMac does it; D4 re-scope T-11004 as below, **with one amendment**: an arris PNG that is live on screen refreshes when the document changes, behind an idle debounce so the host never churns exports.

- **D1. Scope of T-11003.** (a) Specify `tmux-attach` only, with the canvas transport named but explicitly unsupported until a kernel serves frames; or (b) both. *Recommendation: (a).* A transport no kernel produces is a gate that cannot go red; arris's frame stream is arris work (a `canvas.subscribe` on its socket) and should be its own spec when the arris board editor wants an external host.
- **D2. First consumer of the resource leaf.** (a) foundry seats (`work.session` grows an attachable; the handshake exists; the data is live on every mount loggia already has), or (b) HRC sessions (contract §7 order 4, needs HRC cardo-ized first), or (c) arris (needs D1(b)). *Recommendation: (a).* It lands the Terminal/GhosttyKit return against a kernel loggia already mounts, and the exit-proof loop (agent + person at the window) gets a seat terminal beside the dashboard, which is the HRCMac workflow Lance uses today.
- **D3. GhosttyKit in loggia.** The 129 MB xcframework stays gitignored and is built by the copied `build-libghostty.sh` (same pin); `just build` fails with a clear message when `vendor/` is absent. *Recommendation: yes, as HRCMac does it.* The alternative (a Git LFS or a release asset) is release machinery loggia does not want (contract §6).
- **D4. T-11004 "mount arris".** With D1(a), T-11004 is *not* a resource consumer: it is "arris speaks wire v2 and loggia mounts it; the inspector shows pages/groups/surfaces with arris's hints; the canvas is a PNG the inspector requests through `output.export_png` on demand". That is a smaller, real task; the live canvas waits for the arris stream. *Recommendation: re-scope T-11004 that way, or leave it idea-state.*

The rest of this page is the spec for D1(a)+D2(a)+D3+D4. Dispatched 2026-10-15.

## 1. Declaration and discovery (cardo) — class `resources`

`NodeTypeDeclaration` gains one optional closed field:

```json
"attachable": {"transport": "tmux-attach", "fence": ["generation"]}
```

- `transport` is a closed enum, phase 3 admits exactly `tmux-attach`. (`canvas-stream` is reserved, refused at `registry.enable` with `activation_refused`/`transport_unsupported` until a kernel implements it.) The name avoids `cardo_execution::Transport`: the Rust type is `Attachable { transport: AttachTransport }`.
- `fence` names the payload fields whose change invalidates an issued descriptor (foundry: `generation`; a host re-asks when they change, §3).
- Discovery lists it on the node type as `attachable` (absent when not attachable). A kernel with any attachable type also gains one built-in, under `cardo`:

**`resource.attach {document_id, id}`** — `fences_on: document`, `effect: read`, no fence. Returns the kernel's attach descriptor for that node:

```json
{"transport": "tmux-attach", "revision": 41,
 "descriptor": {"socket": "/private/tmp/foundry-bun/<digest>-<uuid>.tmux.sock", "target": "resident:seat-primary",
                "mode": "read-only", "argv": ["/opt/homebrew/bin/tmux", "-S", "…", "attach-session", "-r", "-t", "resident:seat-primary"],
                "label": "wrkq · primary"},
 "handshake": {"begin": "seat.register_attach", "end": "seat.complete_attach", "args": {"seat": "primary"}} }
```

- `descriptor` is the HRCMac shape (`socketPath` → `socket`, `target`, `argv?`, `label?`) plus `mode ∈ {read-only, normal, take-control}` (foundry's three). The host validates it exactly as `TmuxAttachCommand` does today and never builds its own target.
- `revision` is the node's `updated_revision` at issue; `handshake` is optional and names kernel ops the host calls around the attach (foundry's register/complete; HRC later has none). Both ops are ordinary declared operations (`fences_on: none`).
- The kernel decides what `resource.attach` means for its type: foundry's `work.session` answers for live seats on this host (the `tmuxSocket` is local), refuses `resource_unavailable` with `details.reason ∈ {ended, remote, no_tty}` otherwise. An id that is not attachable refuses `not_attachable`.

The `resources` conformance class runs where discovery declares an attachable type (N/A otherwise, derived like the client-write classes): the descriptor validates (absolute tmux path, `-S` equals `socket`, `-t` equals `target`, no forbidden tokens, `mode` in the enum); a second `resource.attach` after a commit that changes a fence field answers a new `revision`; `resource.attach` on a non-attachable type refuses `not_attachable`; an ended seat refuses `resource_unavailable`. Break mode `resources`: the proxy rewrites `descriptor.target` to drop the window suffix (the HRCMac failure that lands on the blank broker window); the class goes red on validation. cardo-proof gets a `wiresuite.terminal` probe type whose `resource.attach` answers a descriptor for a tmux server the suite itself starts (`tmux -S <tmp> new -d`), so the class is exercised on the reference host without foundry.

*As landed (T-11003):* `resource.attach` is listed (and dispatched) only while some type declares `attachable`; a kernel composes one attacher per attachable type (`CoreAdapter::attacher`), and an attachable type with none refuses `not_attachable`. A `fence` naming an undeclared payload field refuses activation (`attach_fence_field`). An unknown `mode` refuses `invalid_argument`. The suite's validation is `TmuxAttachCommand.argv` (local mode) verbatim plus `-t` == `target` and the mode enum; argv stays optional, as in HRCMac.

## 2. Foundry: `work.session` is attachable

`work.session` declares `attachable: {transport: tmux-attach, fence: [generation]}` and gains payload fields `generation` (integer, bumps on respawn) and `window` (the tmux window name). `resource.attach` is served by foundry-kernel from the host descriptor it already holds (`tmuxSocket`, seat window; `cli.ts normal()` is the lift source), answering `read-only` by default; `normal`/`take-control` are requested with `{mode}` in the args and honoured through the existing register/complete handshake, exposed as `seat.register_attach`/`seat.complete_attach` kernel ops. foundry's own acceptance (K-series) gets one check: attach descriptor for the primary seat validates and attaches from a scratch client. The class is N/A on foundry until this lands and green after; foundry never runs the suite against a resident's socket (T-10998 rule).

**Amendment (RULED 2026-10-15, EN-30664, found by loggia's gate 6):** a seat respawn is a new HRC session, so it ends the `work.session` row and starts another (natural key `session`); `generation` never changes on one row and a `{id}` binding to it never re-attaches. The attachable type is therefore **`work.seat`** — one row per seat, natural key `seat`, payload `{seat, window, generation, session, status}`, upserted by the host on every seat start/respawn/end — and `work.session` is not attachable. The fence `[generation]` then means what §1 says. `resource.attach` on `work.seat` answers exactly as the T-11074 attacher does. Loggia additionally re-asks for a descriptor on any upsert of the bound row (not only a fence-field change), so an ended row shows the kernel's `resource_unavailable` instead of a stale surface.

## 3. Loggia: the resource leaf (T-11004 half, or its own task)

- `Terminal/` returns: `TerminalSurfaceView`, `GhosttyRuntime`, `TerminalLaunch`, `AttachDescriptor` (renamed `ResourceDescriptor`, fields as §1), `TmuxAttachCommand`, `SSHRelay` (the `current` global becomes a per-mount relay in the mount row — a remote kernel's descriptors need its relay; phase 3 admits only local sockets and refuses `remote` descriptors, so the relay code is carried but inert), the vendored `Resources/{terminfo,ghostty}`, `mineral.ghostty`, `loggia-terminal.conf`. `HRCMacTerminalGuard` returns as `LoggiaTerminalGuard`. `scripts/build-libghostty.sh` copied with the same pin; `vendor/` gitignored; `just vendor-ghostty` builds it; `just build` refuses without it.
- The `resource` leaf kind (already in the enum) binds `{mount, document_id, id}` and renders through `MacResourcePort.surface`: on mount, `ctx.op(mount, "resource.attach", {document_id, id})` → validate → `handshake.begin` → `TerminalSurfaceView(launch: .attach(descriptor))` → `handshake.end`; on a `query.subscribe` diff that changes a fence field, or `mount_unavailable`, the surface is freed (tmux sees an ordinary detach) and the leaf shows "seat moved / mount down" with a re-attach button; the host re-asks for a descriptor, never reuses one across a fence change (the HRCMac ticket rule, contract §3.2 liveness).
- CLI: `loggia tree op <leaf> bind '{"resource": {"mount": "foundry-wrkq", "document_id": "observations", "id": "work.session-…"}}'`; `loggia resource attach <mount>:<doc> <id> --json` prints the descriptor for an agent to inspect. `loggia pane screenshot` works on a resource leaf as on an island (Metal-backed surfaces screenshot through the window path).
- Gate 6 (new, contract §8 gains one product claim): *a foundry seat opens as a resource leaf from the CLI alone and survives a seat respawn by re-attaching.* Guard: bind a leaf to the wrkq resident's primary seat; screenshot shows the seat's tmux pane; `foundry direct seat.respawn` (or the resident's own respawn path) bumps `generation`; the leaf re-attaches within the resident's readiness window; a second screenshot shows the new pane. Falsification: `break_proxy --mode resources` between loggia and the kernel; the attach must refuse validation and the leaf must show the refusal, never a blank broker window.

## 3b. Arris: wire v2 uplift and the refreshing canvas (T-11004 re-scoped, RULED D4)

**Arris kernel (arris project).** `arris serve`'s kernel socket (`codex-prototype/crates/arris-agent-arris/src/kernel_socket.rs`, its own JSON Lines server, strictly one response per request today) gains the wire v2 phase 1 surface by lifting from `cardo-runtime/src/wire.rs` against the same `RuntimeOwner` it already fronts: `events.subscribe {after}` on a streaming connection (ring from `RuntimeConfig.ring_events/ring_bytes`, 4096 / 32 MiB), `document.query` / `query.subscribe`, and the widened `registry.discover` object with hints where a field exists (`domain.display_name` on `arris.group`, `arris.surface` and the other named types; `arris.page` declares none and renders by the zero-hint rule). Arris keeps its projection (wire revision = core + 1, flat fence spelling, legacy codes): the suite's `ArrisProfile` moves to `WIRE = 2` with its existing code map, so `python3 conformance/wire_suite.py --target arris` grades `discovery`, `query`, `replay` (and `node_verbs`/`refusal_detail` as N/A or green per its declarations) beside the v1 classes and the 14 cells. **Projection rulings (mable, 2026-10-15, EN-30546):** arris adds node rows to its readback, `receipt` events beside `AuthoredCommitted`, and `resync` (all phase 1 adoption); it does not add node-scoped fences or `document.close`. Discovery gains `fence_kinds` (cardo: `[whole_document, node_scoped]`; arris: `[whole_document]`) and any check presenting a node-scoped read is N/A where it is absent; v2 checks count only suite-created rows (arris opens with a page); the "reset on session change" check takes the profile's session-changing op (close on cardo, load/replace on arris); discovery check 8 reuses the profile's provider_on/off hooks or is N/A. Done when the arris suite is green at WIRE 2 and the three new classes go red under `break_proxy` through the arris socket.

**Loggia (new loggia task).** `loggia mount add arris --socket <run_dir>/kernel.sock` against a running `arris serve`; the inspector shows pages/groups/surfaces with arris's hints (hint branch); a shipped island `arris-canvas` (plugin, no host Swift) binds `{mount, document_id, page}` and shows the page as a PNG obtained by `ctx.op(mount:doc, "output.export_png", {document_id, page_id, path: <scratch>, scale})` — a read-effect export to a scratch file the island loads. **Refresh rule (RULED; refined 2026-10-15, EN-30624):** the change signal is the mount's receipt stream, `ctx.events(mount, {documents: [doc], kinds: ["receipt"]})` — a page-row query is correctly silent when only an object inside the page changes (wire v2 §2.2), and an unfiltered document subscription would ship every row on every commit; the export fence is the last receipt's (session, revision), read from the kernel; `ctx.subscribe(doc, {type: "arris.page"})` stays for page add/remove/resize. On any receipt the island arms an idle timer (default 3000 ms — RULED by Lance; `plugin.json` setting `idle_ms`); the export runs when the timer fires with no newer receipt, never more than one export in flight, and a receipt arriving during an export schedules exactly one follow-up. The pane shows the fence revision the picture was exported at. Gate 7 (product claim): *an arris page on screen updates after a commit, once, and not while idle* — guard: mount arris, show a page, commit three edits 100 ms apart through `loggia op`, assert one export within idle+export time (about 3 s after the last commit) and the revision label equals the third commit's revision; then 10 s idle with zero exports (the export count is published via `ctx.publish` and read with `state get`). Falsifier: a proxy that withholds receipt events (`scripts/guards/wire_proxy.py --mode events`: forward everything, drop receipt lines) between loggia and arris; the picture stays at the old revision and the pane says "no change signal since <time>" — never a timer, never a blind re-query. `break_proxy --mode query` is kept only if it still proves page add/remove not landing.

## 4. Explicitly unsupported in phase 3

- `canvas-stream` or any frame transport (D1). Arris's canvas is a PNG re-exported on change behind an idle debounce (§3b), never a frame stream.
- Remote descriptors (a kernel on another node) and SSH relays per mount; the code is carried, the leaf refuses `remote`.
- Writing to a seat from loggia beyond what tmux's own attach mode gives (`take-control` is foundry's law, honoured, not extended).
- HRC sessions as resources: contract §7 order 4, after HRC is a kernel.
- A second resource kind (web view, PDF, image) — islands cover those.

## 5. Build split, if ruled

| track | repo | task | after |
|---|---|---|---|
| `attachable` + `resource.attach` + `resources` class + probe + break mode | cardo | T-11003 (becomes the impl task; this page is its spec) | ruling |
| `work.session` attachable + seat ops + acceptance check | foundry | new task under foundry | T-11003 |
| Terminal/GhosttyKit return + resource leaf + gate 6 | loggia | T-11004 re-scoped, or new | T-11003, the foundry task |
| arris speaks wire v2 (kernel socket) | arris | T-11004 (re-scoped) | independent |
| mount arris in loggia; inspector over arris; refreshing PNG island; gate 7 | loggia | new task | T-11004 |
