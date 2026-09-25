# cardo architecture diagrams

These editable Arris v1 natives (`.arris.json`) each have a reviewed PNG preview. They were migrated from the T-08874 design session on 2026-09-25 and updated against the current cardo and arris trees. Edit the native in place with the Arris client; render and inspect the PNG after each change.

| Diagram | Shows | Currency |
|---|---|---|
| `cardo-components` | Built wire, runtime, core (`doms`) and execution; arris integration; deferred Journal | Current for built components. Ingest v1 and wire `events.subscribe` are approved and **in build**, not landed. |
| `cardo-layers` | Generic product → extension provider → runtime/execution → core ownership stack | Current ownership split from ingest v1 §1.1. Ingest rows are **in build**. Extend after T-08919–T-08923 land. |
| `arris-on-cardo` | Arris client, Rust domain, cardo kernel and Python provider integration | Current against arris HEAD: `Document<ArrisDomain>` owns a cardo `doms`; native format is arris v1. |
| `cardo-core-fence` | Core's single whole-document transaction authority and fence | Current for the built whole-document fence. **Node-scoped fence: in build** (ingest v1 §2.3); it is not drawn yet. |
| `cardo-worked-edit` | One edit through the whole-document fence to its receipt | Current for the built whole-document fence; candidate state is `doms`. |
| `fence-lifecycle` | Whole-document fence across create, save, reload, commit and undo | Current for the built whole-document fence. |

`cardo-core-components` was removed: its optional forest and opaque `D::State` model were superseded by required `doms`. `cardo-components` covers its component inventory, and `cardo-core-fence` retains its transaction detail. The earlier `cardo-layers` optional-state picture was redrawn in its existing native because it serves as the generic ownership map; the Arris-specific map does not replace it.
