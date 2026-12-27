# Builds run on this machine for its own target. `rbuild`, when it is on PATH,
# is an optional accelerator that runs a build on a remote build host and pulls
# the binaries back; it cross-builds the binaries that run here (`--mac`) into
# target/aarch64-apple-darwin/. Without it, scripts/rbuild-local.sh runs each
# step here and ignores rbuild's flags, so binaries land in target/ as usual.
rbuild := `command -v rbuild || echo scripts/rbuild-local.sh`
bin_dir := if `command -v rbuild || true` != "" { "target/aarch64-apple-darwin" } else { "target" }
bin_debug := bin_dir / "debug"
bin_release := bin_dir / "release"
# Where the install recipes put binaries: ~/.cargo, with forward slashes so
# the recipe shell (Git Bash on Windows) reads the path as written.
cargo_prefix := replace(home_directory(), '\', '/') / ".cargo"
# These four lints are allowed because existing code trips them; every other
# warning is an error.
clippy_allow := "-A clippy::large_enum_variant -A clippy::type_complexity -A clippy::single_match -A clippy::cloned_ref_to_slice_refs"

# List available recipes.
default:
    just --list

# Run the repository verification gate.
verify: check

# Check architecture boundaries, formatting, lints, tests, and dependencies.
[unix]
check: check-windows _check-source
    {{rbuild}} cargo clippy --workspace --all-targets -- -D warnings {{clippy_allow}}
    # nextest runs the test binaries at once (cargo test runs them one after
    # another); it skips doc tests, so cargo test --doc runs those.
    {{rbuild}} bash -c 'export CARDO_PROOF_PYTHON="$(command -v python3)" CARDO_PROOF_PACKAGE_DIR="$PWD/crates/cardo-execution/python"; cargo nextest run --workspace --locked && exec cargo test --doc --workspace --locked'
    cargo machete

# The same gate built and run natively on Windows, with
# no rbuild or cargo-xwin: clippy and the tests already cover the MSVC target.
# Needs the MSVC Build Tools, cargo-nextest and cargo-machete (CONTRIBUTING.md).

# Check architecture boundaries, formatting, lints, tests, and dependencies.
[windows]
check: _check-source
    cargo clippy --workspace --all-targets -- -D warnings {{clippy_allow}}
    # The proof hosts start the real interpreter, not uv's python3 trampoline,
    # and take Windows paths.
    export CARDO_PROOF_PYTHON="$(python3 -c 'import sys; print(sys.executable)')" CARDO_PROOF_PACKAGE_DIR="$(cygpath -w "$PWD/crates/cardo-execution/python")"; cargo nextest run --workspace --locked && cargo test --doc --workspace --locked
    cargo machete

# Architecture boundaries and formatting: no build, the same on every platform.
_check-source:
    python3 scripts/check_layering.py
    python3 scripts/check_graph_adoption.py
    python3 scripts/check_agent_boundary.py
    cargo fmt --check

# `cardo --version` names the lattice tag; a remote build host may have the
# commit but not the tags, so the tag goes with the tree (build.rs).
_lattice-describe:
    printf '%s\n%s\n' "$(git describe --tags --match 'lattice-v*' 2>/dev/null || echo unknown)" "$(git rev-parse HEAD)" > crates/cardo-cli/lattice-describe.new
    cmp -s crates/cardo-cli/lattice-describe.new crates/cardo-cli/lattice-describe && rm crates/cardo-cli/lattice-describe.new || mv crates/cardo-cli/lattice-describe.new crates/cardo-cli/lattice-describe

# Install what this repo ships: the cardo CLI, the proof driver, and
# cardo-ui, the UI reference kernel. A running cardo-ui keeps its old binary
# until it is stopped (`cardo cardo-ui stop`) and started again.

# Install the CLI, proof driver, and UI reference host.
[unix]
install: _lattice-describe && _place-cli _place-proof _place-ui
    {{rbuild}} --mac --pull {{bin_release}}/cardo --pull {{bin_release}}/cardo-proof --pull {{bin_release}}/cardo-ui cargo build --release --locked -p cardo-cli -p cardo-proof -p cardo-ui

# Install the CLI, proof driver, and UI reference host.
[windows]
install: install-cli install-proof install-ui

# Install the cardo CLI (docs/cardo-lattice-v1.md §5): `cardo <mount> <verb> …`
# over any protocol 3 kernel, with the wire suite beside it for `conform`,
# and `cardo serve DIR`'s pinned interpreter.

# Install the CLI, Python interpreter environment, and wire conformance suite.
[unix]
install-cli prefix=cargo_prefix python=`command -v python3`: _lattice-describe && (_place-cli prefix python)
    {{rbuild}} --mac --pull {{bin_release}}/cardo cargo build --release --locked -p cardo-cli

[unix]
_place-cli prefix=cargo_prefix python=`command -v python3`:
    install -d {{prefix}}/bin {{prefix}}/lib/cardo/conformance
    install -m 0755 {{bin_release}}/cardo {{prefix}}/bin/cardo
    # The interpreter `cardo serve DIR` and the directories it loads start
    # from, with cardo's Python package beside it (programs v1 §3).
    {{prefix}}/bin/cardo install-python {{prefix}}/lib/cardo {{python}}
    install -m 0644 conformance/*.py {{prefix}}/lib/cardo/conformance/
    # The suite reads its version from the workspace manifest above it.
    install -m 0644 Cargo.toml {{prefix}}/lib/cardo/Cargo.toml

# Windows builds here; the interpreter pin is the real python.exe behind uv's
# python3 trampoline. A running cardo.exe holds its file: stop it first.

# Install the CLI, Python interpreter environment, and wire conformance suite.
[windows]
install-cli prefix=cargo_prefix python=`python3 -c 'import sys; print(sys.executable)'`: _lattice-describe
    cargo build --release --locked -p cardo-cli
    install -d '{{prefix}}/bin' '{{prefix}}/lib/cardo/conformance'
    install -m 0755 target/release/cardo.exe '{{prefix}}/bin/cardo.exe'
    '{{prefix}}/bin/cardo.exe' install-python '{{prefix}}/lib/cardo' '{{python}}'
    install -m 0644 conformance/*.py '{{prefix}}/lib/cardo/conformance/'
    install -m 0644 Cargo.toml '{{prefix}}/lib/cardo/Cargo.toml'

# Bring this checkout to origin/main and reinstall the CLI (`just
# node-update ~/.local` to install elsewhere; arguments are positional).
# Nothing triggers it automatically. Refuses a dirty tree and a main that has
# diverged.

# Fast-forward this checkout to origin/main and reinstall the CLI.
node-update prefix=cargo_prefix:
    #!/usr/bin/env bash
    set -euo pipefail
    if [ -n "$(git status --porcelain)" ]; then
        echo "node-update: working tree is dirty; refusing" >&2
        git status --short >&2
        exit 1
    fi
    git fetch origin
    git checkout main
    git merge --ff-only origin/main
    just install-cli "{{prefix}}"
    echo "node-update: installed cardo $(git log -1 --oneline) at {{prefix}}/bin/cardo"

# Install the end-to-end proof driver; run it as `cardo-proof [--out DIR]`.
[unix]
install-proof prefix=cargo_prefix python=`command -v python3`: && (_place-proof prefix python)
    {{rbuild}} --mac --pull {{bin_release}}/cardo-proof cargo build --release --locked -p cardo-proof

[unix]
_place-proof prefix=cargo_prefix python=`command -v python3`:
    install -d {{prefix}}/bin
    install -m 0755 {{bin_release}}/cardo-proof {{prefix}}/bin/cardo-proof
    {{prefix}}/bin/cardo-proof install-python {{prefix}}/lib/cardo-proof {{python}}

# Install the end-to-end proof driver; run it as `cardo-proof [--out DIR]`.
[windows]
install-proof prefix=cargo_prefix python=`python3 -c 'import sys; print(sys.executable)'`:
    cargo build --release --locked -p cardo-proof
    install -d '{{prefix}}/bin'
    install -m 0755 target/release/cardo-proof.exe '{{prefix}}/bin/cardo-proof.exe'
    '{{prefix}}/bin/cardo-proof.exe' install-python '{{prefix}}/lib/cardo-proof' '{{python}}'

# Install the protocol 3 UI reference app beside cardo-proof.
[unix]
install-ui prefix=cargo_prefix: && (_place-ui prefix)
    {{rbuild}} --mac --pull {{bin_release}}/cardo-ui cargo build --release --locked -p cardo-ui

[unix]
_place-ui prefix=cargo_prefix:
    install -d {{prefix}}/bin
    install -m 0755 {{bin_release}}/cardo-ui {{prefix}}/bin/cardo-ui

# Install the protocol 3 UI reference app beside cardo-proof.
[windows]
install-ui prefix=cargo_prefix:
    cargo build --release --locked -p cardo-ui
    install -d '{{prefix}}/bin'
    install -m 0755 target/release/cardo-ui.exe '{{prefix}}/bin/cardo-ui.exe'

# Grade the reference hosts on protocol 3 (docs/cardo-wire-v3.md) and the
# cardo-agent effect wire (docs/cardo-agent-v1.md §3.6). Each red leg
# exercises its corresponding break and leaves the assertion log. A host
# break (projections v1 §8) needs cardo-proof's redproof build, kept beside
# the shipped one as target/debug/cardo-proof-redproof. The legs share nothing
# and conformance/gate.py runs them all at once, each wire leg on its own
# served hosts (a cardo leg spreads its classes over several); each leg's
# output prints whole when it ends, and the run ends with every leg's time.

# Run the reference hosts' protocol and agent effect conformance suites.
conformance red_logs="var/agent-effect-red" wire_red_logs="var/wire-red":
    #!/usr/bin/env bash
    set -euo pipefail
    {{rbuild}} --mac --pull {{bin_debug}}/cardo-proof cargo build --locked -p cardo-proof --features redproof
    mkdir -p target/debug
    cp -f {{bin_debug}}/cardo-proof target/debug/cardo-proof-redproof
    {{rbuild}} --mac --pull {{bin_debug}}/cardo --pull {{bin_debug}}/cardo-proof --pull {{bin_debug}}/cardo-ui cargo build --locked -p cardo-cli -p cardo-proof -p cardo-ui
    if [ "{{bin_debug}}" != target/debug ]; then
        cp -f {{bin_debug}}/cardo {{bin_debug}}/cardo-proof {{bin_debug}}/cardo-ui target/debug/
    fi
    export CARDO_PROOF_PYTHON="${CARDO_PROOF_PYTHON:-$(command -v python3)}"
    export CARDO_PROOF_PACKAGE_DIR="$PWD/crates/cardo-execution/python"
    work=$(mktemp -d /tmp/cardo-wire.XXXXXX)
    trap 'rm -rf "$work"' EXIT
    python3 conformance/gate.py --bin-dir target/debug --work "$work" --wire-red-logs "{{wire_red_logs}}" \
        --red-logs "{{red_logs}}" --program-red-logs var/program-red

# The checks that hold for any kernel (conformance/live.py), read-only:
# `just conformance-live PATH/kernel.sock`.

# Grade a running kernel at a socket read-only.
conformance-live socket:
    #!/usr/bin/env bash
    set -euo pipefail
    work=$(mktemp -d "${TMPDIR:-/tmp}/cardo-live.XXXXXX")
    trap 'rm -rf "$work"' EXIT
    python3 conformance/wire_suite.py --target live --socket "{{socket}}" --workdir "$work"

# Red-prove cardo-store's guards (docs/cardo-subscriptions-v1.md §10). Runs the
# guard tests green with the `redproof` feature built in, then each break
# against its test: the test must fail on its own class assertion, not on
# setup. Leaves one <break>.red.log each in `red_logs`.

# Run the store guards and prove each injected failure trips its assertion.
redproof-store red_logs="var/cardo-store-red":
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p "{{red_logs}}"
    {{rbuild}} cargo test --locked -p cardo-store --features redproof
    status=0
    # break | test target | test name | the class assertion's message
    while IFS='|' read -r brk target name class; do
        log="{{red_logs}}/$brk.red.log"
        if {{rbuild}} env CARDO_STORE_BREAK="$brk" cargo test --locked -q -p cardo-store --features redproof \
            --test "$target" -- --exact "$name" > "$log" 2>&1; then
            echo "NOT RED  $brk: $target::$name passed"; status=1
        elif grep -qF "$class" "$log"; then
            echo "red      $brk: $class"
        else
            echo "WRONG    $brk: $target::$name failed, but not on \"$class\" (see $log)"; status=1
        fi
    done <<'ROWS'
    stale_bound|cursors|register_against_chunked_delete_at_every_ordering|F0 fence race:
    prune_by_floor_only|idempotency|prune_ledger_keys_spares_a_key_above_the_committed_cursor|F1 prune race:
    unqualified_floor|idempotency|prune_ledger_keys_ignores_a_floor_from_another_incarnation|F1 replacement:
    clear_on_rearm|idempotency|rearm_keeps_the_row_in_flight|F1 rearm:
    announce_on_append|ledger|f4_hub_announces_only_committed_rows_in_order|F4: the hub announced
    dense_scan|ledger|s1_conformance_kit_over_s2_with_holes|S1 invariant 3 (coverage)
    overscan|ledger|s1_conformance_kit_over_s2_with_holes|S1 invariant 3 (coverage)
    wake_only|subscribe|f0_never_skips_across_a_burst_a_stop_and_a_restart|F0 burst:
    no_claim|subscribe|f1_kill_after_perform_redelivers_without_a_second_attempt|F1 first run:
    ignore_incarnation|subscribe|f3_replace_resets_from_floor_with_incarnation_changed|F3 replace:
    ROWS
    exit $status

# Skipped without cargo-xwin; the Windows gate also runs natively on Windows.

# Cross-check the Windows target with cargo-xwin when it is installed.
check-windows:
    #!/usr/bin/env bash
    set -euo pipefail
    if ! cargo xwin --version >/dev/null 2>&1; then
        echo "check-windows: cargo-xwin not installed; skipping the Windows cross-check" >&2
        exit 0
    fi
    # Always a local build, so it gives way to other work on the machine.
    RUSTFLAGS="-D warnings" CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-4}" nice -n 15 cargo xwin check --locked --target x86_64-pc-windows-msvc --workspace --lib --bins

# Run the bookings example end to end, with no model.
example-bookings cardo="cardo":
    python3 examples/bookings/check.py {{cardo}}
