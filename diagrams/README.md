# cardo architecture diagrams

Arris natives (`.arris.json`, cardo `arris` v1 format), each with a PNG preview. They were migrated on 2026-09-25 from the T-08874 design session (old envelope v6/v9 natives) with `arris/scripts/arris-legacy-native`.

| Diagram | Shows | Currency |
|---|---|---|
| `cardo-components` | clients · wire · runtime · core (`doms`) · execution · product | built/unbuilt marks predate the wire and runtime landings; needs an update |
| `arris-on-cardo` | the four layers, with arris names | says "ArrisState", which predates `doms`; needs an update |
| `cardo-worked-edit` | one edit traced through the whole-document fence to the receipt | current |
| `cardo-core-fence`, `fence-lifecycle` | the whole-document fence and its lifecycle | current for the whole-document fence |
| `cardo-core-components`, `cardo-layers` | early component and layer maps | superseded (forest → `doms`); needs an update |

Edit a native live with `arris serve <file> --gui`, and author into it with `Session.attach()`.
