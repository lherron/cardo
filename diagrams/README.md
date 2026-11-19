# cardo architecture diagrams

Four editable Arris v1 natives (`.arris.json`), each with a PNG preview beside it. The current diagrams cover protocol 3. Historical diagrams keep their original scope and revision.

Edit a native in place with the Arris client, deliver it, look at the picture and copy `<name>.preview/page.png` over `<name>.png`. `cardo.arris-board.json` arranges all four on one board: `arris serve diagrams/cardo.arris-board.json --gui`, or `arris board render diagrams/cardo.arris-board.json --out diagrams/cardo.preview`.

`*.preview/` directories are untracked `arris deliver` and board-render output (gitignored).

| Diagram | Shows | Not drawn today |
|---|---|---|
| [`cardo-components`](cardo-components.arris.json) ([png](cardo-components.png)) | Component inventory after the protocol 3 migration, grouped by operator side, `cardo-app`, wire, runtime, core, execution, store and apps. | Relationships between components (see `cardo-arris-extend` for the request path), `cardo-runtime-tokio`, the conformance suite, and the wire additions listed singly (idempotency keys, cause, `perf.snapshot`, thin receipts, held answers). |
| [`cardo-arris-extend`](cardo-arris-extend.arris.json) ([png](cardo-arris-extend.png)) | Current lattice v1 composition. Arris extends Cardo on protocol 3. cardo runs the lifecycle and serves the operator through the `cardo` CLI; Arris fills openings (rules and handlers, a window service, a directory of extensions). Pair it with `cardo-operator-arris` on `cardo-arris-embed-extend.arris-board.json`. | The managed store (Arris has none), boards and frames as routed owners, the Codex resident and `cardo-agent`. |
| [`cardo-operator-arris`](cardo-operator-arris.arris.json) ([png](cardo-operator-arris.png)) | Historical protocol 2 embed model, paired with the current extend diagram: an agent's Python script, `cardo.wire`, and inside `arris serve` which parts are cardo's crates and which are Arris's own (verbs, refusals, discovery, the window) | The stdio kernel Arris starts when no serve is live, boards and frames as routed owners, the Codex resident and `cardo-agent`, and `cardo-store` (Arris does not link it). |
| [`ecosystem-contract`](ecosystem-contract.arris.json) ([png](ecosystem-contract.png)) | Loggia routing domain and UI graph operations to their mounts on protocol 3. Loggia's own mount exposes unfenced host operations. The application kernel accepts a per-request owner, and the UI graph holds the persisted tree and mount entries. | Idempotency, `perf.snapshot` and held answers. |
