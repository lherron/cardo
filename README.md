cardo is the shared state, transaction and execution kernel for Praesidium applications, and it is **not an agent runtime**.

It serves arris (the drawing product), the nonvisual reference domain, and planned Foundry consumers. The resident/Codex layer and product domains live outside cardo. Extraction and follow-up work are tracked in Arris campaign P-00545.

## End-to-end proof

`cardo-proof` drives the nonvisual reference domain (`crates/nonvisual-domain`) through the runtime's public surface only, using a real Python worker process for its extension provider. It is the only installed binary in cardo:

```sh
just install-proof            # cross-built on build1, installed to ~/.cargo/bin
cd /tmp && cardo-proof        # or: cardo-proof --out DIR
```

The install recipe pins CPython (minimum 3.11) in `~/.cargo/lib/cardo-proof/runtime.json` and installs the matching `cardo` package beside it. Select another interpreter with `just install-proof ~/.cargo /absolute/path/to/python`; `CARDO_PROOF_PYTHON` overrides the recorded executable at run time. A missing pin is a refusal.

For a build-tree host, name both paths explicitly:

```sh
export CARDO_PROOF_PYTHON="$(command -v python3)"
export CARDO_PROOF_PACKAGE_DIR="$PWD/crates/cardo-execution/python"
cargo run --locked -p cardo-proof -- serve --socket /tmp/proof.sock \
    --program my_program:main --program-path /absolute/path/to/modules \
    --program-config '{"socket_path":"/tmp/proof.sock"}' --alive-ms 5000 --grace-ms 1000
```

`--program-config-file PATH` instead reads fresh JSON before every spawn. `--alive-ms 0` disables the deadline. `proof.programs` returns the latest process event in `{"programs":[…]}`. The process gates run with `python3 conformance/program_suite.py --binary target/debug/cardo-proof --workdir /tmp/program-proof --prove-red --log-dir /tmp/program-red` and are included in `just conformance`.

A program calls its kernel back with `cardo.wire` (`connect`, `call`, `query`, a `watch` that re-lists after lag or a lost connection, typed `Refused` subclasses; `over` for a child's descriptors). `cardo.worker.serve` is the request loop every Python worker here runs. `cardo/operations.py` is the provider `cardo` table, emitted from the reference host; after changing a built-in, regenerate it with `PYTHONPATH=crates/cardo-execution/python python3 -m cardo.generate --socket /tmp/proof.sock --provider cardo --out crates/cardo-execution/python/cardo/operations.py` against `cardo-proof serve --socket /tmp/proof.sock`. The program suite fails when the committed file differs.

It covers:
- create and edit;
- stale refusal on the whole-document fence;
- undo and redo;
- an extension operation, including a timeout refusal with no change;
- unavailable content across save and load (byte-identical re-save);
- two documents open at once;
- a per-commit save that survives SIGKILL mid-commit.

It writes `transcript.jsonl` and the saved documents under `DIR` (default `~/praesidium/var/wrkq-artifacts/T-08887`). A failed claim exits non-zero. Sessions and the output path are replaced by placeholders, so rerunning the proof produces a byte-identical transcript.

## Wire conformance

`docs/cardo-wire-v1.md` is the socket contract any cardo host is graded against. `conformance/wire_suite.py` (Python stdlib, black-box over a Unix socket) grades it; `conformance/break_proxy.py` breaks one assertion class at a time to prove each can go red.

```sh
just conformance    # serves cardo-proof on a socket (`cardo-proof serve --socket PATH`) and runs the suite
just conformance-live   # grades other projects' installed kernels (aspd's raspd, the praesidium kernel); a report, not cardo's gate
```

arris runs the same suite against its installed `arris serve` with `just wire-conformance` in the arris repo.
