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

`cardo-core-components` was removed: its optional forest and opaque `D::State` model were superseded by required `doms`. `cardo-components` covers its component inventory, and `cardo-core-fence` retains its transaction detail. The earlier `cardo-layers` optional-state picture was redrawn in its existing native because it serves as the generic ownership map; the Arris-specific map does not replace it.
