# cardo architecture diagrams

These editable Arris v1 natives (`.arris.json`) each have a reviewed PNG preview. They were migrated from the T-08874 design session on 2026-09-25 and updated against the current cardo and arris trees. Edit the native in place with the Arris client; render and inspect the PNG after each change.

| Diagram | Shows | Currency |
|---|---|---|
| `cardo-components` | Built wire, runtime, core (`doms`) and execution; arris integration; deferred Journal | Current. Includes socket `events.subscribe`, ingest runtime, supervised source watchers, natural keys and upsert, rebuildable durability `none`, and the node-scoped fence. |
| `cardo-layers` | Generic product → extension provider → runtime/execution → core ownership stack | Current ownership split from ingest v1 §1.1, with built ingest and the `nvingest` reference provider's ingest operation and source watcher. |
| `arris-on-cardo` | Arris client, Rust domain, cardo kernel and Python provider integration | Current against arris HEAD: `Document<ArrisDomain>` owns a cardo `doms`; native format is arris v1. |
| `cardo-core-fence` | Core's transaction authority and both fences | Current. Whole-document fences remain available; node-scoped `node` / `absent` reads rebase and revalidate on commit when the document moved but those reads still hold. |
| `cardo-worked-edit` | One edit through the whole-document fence to its receipt | Current for the built whole-document fence; candidate state is `doms`. |
| `fence-lifecycle` | Whole-document fence across create, save, reload, commit and undo | Current for the built whole-document fence. |
| `cardo-agent` | Shared effect authority: harness axis vs `cardo-agent`, and what Arris/Codex and Foundry/Pi each own | Spec `docs/cardo-agent-v1.md` r3 (45384f8), not Daedalus-approved; accepted by Lance for implementation. Nothing built yet. |
| `cardo-agent-recovery` | One Foundry `watch.set` tool call through a kernel crash under r3 recovery (§3.5) | Same spec status. It shows the fixed behaviour for the reproduced double-apply (T-09921 b2r). |
| `ecosystem-contract` | Kernels, hosts and the three kinds of verb; what the wire grades vs what the host owns | Spec `docs/cardo-ecosystem-contract-v1.md` r4.2, Daedalus-approved 2026-10-15 (fff24ce). Nothing built yet. |

`cardo-core-components` was removed: its optional forest and opaque `D::State` model were superseded by required `doms`. `cardo-components` covers its component inventory, and `cardo-core-fence` retains its transaction detail. The earlier `cardo-layers` optional-state picture was redrawn in its existing native because it serves as the generic ownership map; the Arris-specific map does not replace it.
