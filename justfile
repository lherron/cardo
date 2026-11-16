# wrkp: run.settled

# Everything that compiles here runs on build1 through rbuild (installed by arris
# `just install`) to keep that load off max3. clippy and test run natively there.
# Binaries that run on this Mac (the install recipes, conformance's hosts) are
# cross-built there (`--mac`) and pulled back. rbuild runs each step here when
# build1 is down and prints where it ran; without rbuild, scripts/rbuild-local.sh
# runs them here the same way.
rbuild := `command -v rbuild || echo scripts/rbuild-local.sh`
mac_debug := "target/aarch64-apple-darwin/debug"
mac_release := "target/aarch64-apple-darwin/release"

check:
    python3 scripts/check_layering.py
    python3 scripts/check_graph_adoption.py
    python3 scripts/check_agent_boundary.py
    cargo fmt --check
    # The four named lints are present in the extracted Arris source; all others remain denied.
    {{rbuild}} cargo clippy --workspace --all-targets -- -D warnings -A clippy::large_enum_variant -A clippy::type_complexity -A clippy::single_match -A clippy::cloned_ref_to_slice_refs
    # nextest runs the test binaries at once (cargo test runs them one after
    # another); it skips doc tests, so cargo test --doc runs those.
    {{rbuild}} bash -c 'export CARDO_PROOF_PYTHON="$(command -v python3)" CARDO_PROOF_PACKAGE_DIR="$PWD/crates/cardo-execution/python"; cargo nextest run --workspace --locked && exec cargo test --doc --workspace --locked'
    cargo machete

# Install what this repo ships: the cardo CLI and the proof driver.
# `install-ui` stays its own step while Loggia moves to cardo-ui-p2.
install: install-cli install-proof

# Install the cardo CLI (docs/cardo-cli.md, T-13539): `cardo <mount> <verb> …`
# over any protocol 3 kernel, with the wire suite beside it for `conform`,
# and `cardo serve DIR`'s pinned interpreter (T-13541).
install-cli prefix=(env_var('HOME') / ".cargo") python=`command -v python3`:
    {{rbuild}} --mac --pull {{mac_release}}/cardo cargo build --release --locked -p cardo-cli
    install -d {{prefix}}/bin {{prefix}}/lib/cardo/conformance
    install -m 0755 {{mac_release}}/cardo {{prefix}}/bin/cardo
    # The interpreter `cardo serve DIR` and the directories it loads start
    # from, with cardo's Python package beside it (programs v1 §3).
    {{prefix}}/bin/cardo install-python {{prefix}}/lib/cardo {{python}}
    install -m 0644 conformance/*.py {{prefix}}/lib/cardo/conformance/
    # The suite reads its version from the workspace manifest above it.
    install -m 0644 Cargo.toml {{prefix}}/lib/cardo/Cargo.toml

# Bring this node's checkout to origin/main and reinstall the CLI (T-13600).
# A node's Mable seat runs it when cardo's pin moves for the products (`just
# node-update ~/.local` to install elsewhere; arguments are positional); nothing
# triggers it automatically. Refuses a dirty tree and a main that has diverged.
node-update prefix=(env_var('HOME') / ".cargo"):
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

# Install the end-to-end proof driver (T-08887); run it as `cardo-proof [--out DIR]`.
install-proof prefix=(env_var('HOME') / ".cargo") python=`command -v python3`:
    {{rbuild}} --mac --pull {{mac_release}}/cardo-proof cargo build --release --locked -p cardo-proof
    install -d {{prefix}}/bin
    install -m 0755 {{mac_release}}/cardo-proof {{prefix}}/bin/cardo-proof
    {{prefix}}/bin/cardo-proof install-python {{prefix}}/lib/cardo-proof {{python}}

# Install the ui-domain reference app beside cardo-proof (wire v2 §4, T-10990):
# `cardo-ui [--socket PATH] [--root DIR]` serves protocol 3 as a cardo-app App;
# `cardo-ui-p2 serve --socket PATH [--state DIR]` serves protocol 2 for Loggia
# until it converts (T-13538).
install-ui prefix=(env_var('HOME') / ".cargo"):
    {{rbuild}} --mac --pull {{mac_release}}/cardo-ui --pull {{mac_release}}/cardo-ui-p2 cargo build --release --locked -p cardo-ui
    install -d {{prefix}}/bin
    install -m 0755 {{mac_release}}/cardo-ui {{prefix}}/bin/cardo-ui
    install -m 0755 {{mac_release}}/cardo-ui-p2 {{prefix}}/bin/cardo-ui-p2

# Grade the reference hosts: the cardo wire on both protocols (protocol 2:
# docs/cardo-wire-v1.md and v2, T-08877; protocol 3: docs/cardo-wire-v3.md,
# T-13537) and the cardo-agent effect wire (docs/cardo-agent-v1.md §3.6). The effect suite
# owns its served processes (it SIGKILLs them), then proves every class red
# behind its break and leaves one <class>.red.log each in `red_logs`. The wire
# red leg (docs/cardo-wire-v2.md §0) proves each wire v2 class red behind
# break_proxy.py and leaves its <class>.red.log in `wire_red_logs`; protocol 3's
# red leg (docs/cardo-wire-v3.md §0) leaves its logs in `wire_red_logs`/v3. A host
# break (projections v1 §8) needs cardo-proof's redproof build, kept beside
# the shipped one as target/debug/cardo-proof-redproof. The legs share nothing
# and conformance/gate.py runs them all at once, each wire leg on its own
# served hosts (a cardo leg spreads its classes over several); each leg's
# output prints whole when it ends, and the run ends with every leg's time.
conformance red_logs="var/agent-effect-red" wire_red_logs="var/wire-red":
    #!/usr/bin/env bash
    set -euo pipefail
    {{rbuild}} --mac --pull {{mac_debug}}/cardo-proof cargo build --locked -p cardo-proof --features redproof
    mkdir -p target/debug
    cp -cf {{mac_debug}}/cardo-proof target/debug/cardo-proof-redproof
    {{rbuild}} --mac --pull {{mac_debug}}/cardo --pull {{mac_debug}}/cardo-proof --pull {{mac_debug}}/cardo-ui --pull {{mac_debug}}/cardo-ui-p2 cargo build --locked -p cardo-cli -p cardo-proof -p cardo-ui
    cp -cf {{mac_debug}}/cardo {{mac_debug}}/cardo-proof {{mac_debug}}/cardo-ui {{mac_debug}}/cardo-ui-p2 target/debug/
    export CARDO_PROOF_PYTHON="${CARDO_PROOF_PYTHON:-$(command -v python3)}"
    export CARDO_PROOF_PACKAGE_DIR="$PWD/crates/cardo-execution/python"
    work=$(mktemp -d /tmp/cardo-wire.XXXXXX)
    trap 'rm -rf "$work"' EXIT
    python3 conformance/gate.py --bin-dir target/debug --work "$work" --wire-red-logs "{{wire_red_logs}}" \
        --red-logs "{{red_logs}}" --program-red-logs var/program-red

# Grade other projects' installed kernels against this checkout's suite. They
# trail cardo by a pin, so a class assertion added here can turn one red until
# its owner bumps. That is a report to route to the owning project, not
# cardo's own gate, so it is not part of `conformance`. Every leg runs; the
# exit status is red if any leg is.
conformance-live wire_red_logs="var/wire-red":
    #!/usr/bin/env bash
    set -uo pipefail
    work=$(mktemp -d /tmp/cardo-live.XXXXXX)
    trap 'rm -rf "$work"' EXIT
    status=0
    # aspd's raspd kernel (agent-spaces T-11835): the system aspd namespace's
    # selected release's raspd on a private socket over a fake Bun aspd;
    # skips, saying why, where that release carries no raspd.
    python3 conformance/wire_suite.py --target aspd --workdir "$work/aspd-docs" || status=1
    python3 conformance/wire_suite.py --target aspd --workdir "$work/aspd-docs-red" \
        --prove-red --log-dir "{{wire_red_logs}}/aspd" || status=1
    # HRC's projection moved to the praesidium kernel (P-00919, T-12361).
    # Read-only live profile; no scratch mutation or red-break fixture.
    python3 conformance/wire_suite.py --target praesidium --workdir "$work/praesidium-docs" || status=1
    exit $status

# Red-prove cardo-store's guards (docs/cardo-subscriptions-v1.md §10). Runs the
# guard tests green with the `redproof` feature built in, then each break
# against its test: the test must fail on its own class assertion, not on
# setup. Leaves one <break>.red.log each in `red_logs`.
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

# Point git at the tracked hooks in .githooks (git facts for the Foundry resident)
install-hooks:
    git config core.hooksPath .githooks
