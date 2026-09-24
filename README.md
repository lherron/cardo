cardo is the shared state, transaction and execution kernel for Praesidium applications, and it is **not an agent runtime**.

It serves arris (the drawing product), the nonvisual reference domain, and planned Foundry consumers. The resident/Codex layer and product domains live outside cardo. Extraction and follow-up work are tracked in Arris campaign P-00545.

## End-to-end proof

`cardo-proof` drives the nonvisual reference domain (`crates/nonvisual-domain`) through the runtime's public surface only, using a real Python worker process for its extension provider. It is the only installed binary in cardo:

```sh
just install-proof            # cargo install --locked --path crates/cardo-proof --root ~/.cargo
cd /tmp && cardo-proof        # or: cardo-proof --out DIR
```

It covers:
- create and edit;
- stale refusal on the whole-document fence;
- undo and redo;
- a trial applied after an unrelated commit (re-staged, keeping that commit);
- an extension operation, including a timeout refusal with no change;
- unavailable content across save and load (byte-identical re-save);
- two documents open at once;
- a per-commit save that survives SIGKILL mid-commit.

It writes `transcript.jsonl` and the saved documents under `DIR` (default `~/praesidium/var/wrkq-artifacts/T-08887`). A failed claim exits non-zero. Sessions and the output path are replaced by placeholders, so rerunning the proof produces a byte-identical transcript.
