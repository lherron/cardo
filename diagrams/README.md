# cardo architecture diagrams

Four editable Arris v1 natives (`.arris.json`), each with a PNG preview beside it. All four are current at protocol 3.7.

Edit a native in place with the Arris client, deliver it, look at the picture and copy `<name>.preview/page.png` over `<name>.png`. `cardo.arris-board.json` arranges all four on one board: `arris serve diagrams/cardo.arris-board.json --gui`, or `arris board render diagrams/cardo.arris-board.json --out diagrams/cardo.preview`.

`*.preview/` directories are untracked `arris deliver` and board-render output (gitignored).

| Diagram | Shows | Not drawn today |
|---|---|---|
| [`cardo-components`](cardo-components.arris.json) ([png](cardo-components.png)) | Component inventory after the protocol 3 migration, grouped by operator side, `cardo-app`, wire, runtime, core, execution, store and apps. | Relationships between components (see `cardo-arris-extend` for the request path), `cardo-runtime-tokio`, the conformance suite, and the wire additions listed singly (idempotency keys, cause, `perf.snapshot`, thin receipts, held answers). |
| [`cardo-core-fence`](cardo-core-fence.arris.json) ([png](cardo-core-fence.png)) | Core's transaction authority per graph. Every client (app window, code-mode script, CLI or wire client, directory handler) presents a fence to the runtime owner; `Graph<D: Rules>` stages a candidate, checks the whole-graph or node-scoped fence, and commits with history and a receipt (cause, `rebased`). Rules are an app's Rust `Rules` or a directory's `rules.py` through `set_validator`. The managed store holds ledger rows and idempotency outcomes outside the graph. | `Target::Current` (unfenced; a client-sent `"current"` is refused `fence_required`). Extension checks and dry runs. Explicit-save persistence (3.5, 3.6). |
| [`cardo-arris-extend`](cardo-arris-extend.arris.json) ([png](cardo-arris-extend.png)) | Current lattice v1 composition. Arris extends Cardo on protocol 3. cardo runs the lifecycle and serves the operator through the `cardo` CLI; Arris fills openings (rules and handlers, a window service, a directory of extensions). | The managed store (Arris has none), boards and frames as routed owners, the Codex resident and `cardo-agent`. |
| [`ecosystem-contract`](ecosystem-contract.arris.json) ([png](ecosystem-contract.png)) | Loggia routing domain and UI graph operations to their mounts on protocol 3. Loggia's own mount exposes unfenced host operations. The application kernel accepts a per-request owner, and the UI graph holds the persisted tree and mount entries. | Idempotency, `perf.snapshot` and held answers. |
