cardo is the shared state, transaction and execution kernel for Praesidium products, and it is **not an agent runtime**. It is a kernel and kernel modules, the base every other Praesidium project builds on: programs start small in its openings and grow there, and cardo carries them (`docs/decisions.md`).

A product links cardo as a library and runs a kernel inside its own process. arris, Foundry and the praesidium kernel embed it today; the nonvisual and `ui` reference kernels live in this repo (crates `nonvisual-domain` and `ui-domain`). Agent harnesses and product kernels live outside cardo.

Each product owns its CLI. The `cardo` developer CLI inspects live kernels,
calls declared operations, authors modules and runs wire conformance. Start with
`cardo help` or `cardo <mount> --help`. Call an operation with
`cardo <mount> op NAME 'ARGS-JSON'`.

[`docs/README.md`](docs/README.md) is the catalog of the specs, guides and diagrams. Build with `cargo build --workspace --locked` and run the gate with `just verify`.

## End-to-end proof

`cardo-proof` drives the nonvisual reference kernel (`crates/nonvisual-domain`) through the runtime's public surface only, using a real Python program as its second provider. cardo installs two binaries, the reference hosts `cardo-proof` and `cardo-ui`:

```sh
just install-proof            # cross-built on build1, installed to ~/.cargo/bin
just install-ui               # the ui-domain reference host: cardo-ui serve --socket PATH [--state DIR]
cd /tmp && cardo-proof        # or: cardo-proof --out DIR
```

`install-proof` pins CPython (minimum 3.11) in `~/.cargo/lib/cardo-proof/runtime.json` and installs the matching `cardo` package beside it. Select another interpreter with `just install-proof ~/.cargo /absolute/path/to/python`; `CARDO_PROOF_PYTHON` overrides the recorded executable at run time. With no pin and no override, starting Python is refused.

The proof run covers:
- create and edit;
- stale refusal on the whole-graph fence;
- undo and redo;
- a program operation, including a timeout refusal with no change;
- unavailable content across save and load (byte-identical re-save);
- two graphs open at once;
- a per-commit save that survives SIGKILL mid-commit.

It writes `transcript.jsonl` and the saved graphs under `DIR` (default `~/praesidium/var/wrkq-artifacts/T-08887`). A failed claim exits non-zero. Sessions and the output path are replaced by placeholders, so rerunning the proof produces a byte-identical transcript.

## Hosting a Python program

`cardo-proof serve` hosts Python programs under `docs/cardo-programs-v1.md`, which also specifies the `cardo` Python package (`cardo.wire`, `cardo.worker`, `cardo.generate`). From a build tree, name the interpreter and the package explicitly:

```sh
export CARDO_PROOF_PYTHON="$(command -v python3)"
export CARDO_PROOF_PACKAGE_DIR="$PWD/crates/cardo-execution/python"
cargo run --locked -p cardo-proof -- serve --socket /tmp/proof.sock \
    --program my_program:main --program-path /absolute/path/to/programs \
    --program-config '{"socket_path":"/tmp/proof.sock"}' --alive-ms 5000 --grace-ms 1000
```

`--program-config-file PATH` instead reads fresh JSON before every spawn. `--alive-ms 0` disables the deadline. `proof.programs` returns the latest process event in `{"programs":[…]}`.

## Conformance

The wire contract is [`docs/cardo-wire-v3.md`](docs/cardo-wire-v3.md). `conformance/wire_suite.py` (Python stdlib, black-box over a Unix socket) grades a host against it; `conformance/break_proxy.py` breaks one assertion class at a time to prove each can go red.

```sh
just conformance        # cardo's gate
just conformance-live   # grades other projects' installed kernels (aspd's raspd, the praesidium kernel); a report, not cardo's gate
```

`just conformance` serves `cardo-proof` and `cardo-ui` on scratch sockets and runs the protocol 3 wire suite against each, green and red behind the break proxy, beside the agent effect suite (`conformance/agent_effect_suite.py`, `docs/cardo-agent-v1.md` §3.6) and the program suite (`conformance/program_suite.py`, `docs/cardo-programs-v1.md` §6), each green and red. `conformance/gate.py` runs all of these legs at once. Each wire leg gets its own hosts, and a cardo leg spreads its classes over several of them (`wire_suite.py --socket A --socket B ...`, each socket in its own directory), one class at a time per host. Each leg's output prints whole when the leg ends, and the run closes with every leg's wall time.

arris runs the same wire suite against its installed `arris serve` with `just wire-conformance` in the arris repo.
