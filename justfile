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
    {{rbuild}} bash -c 'export CARDO_PROOF_PYTHON="$(command -v python3)" CARDO_PROOF_PACKAGE_DIR="$PWD/crates/cardo-execution/python"; exec cargo test --workspace --locked'
    cargo machete

# Install the end-to-end proof driver (T-08887); run it as `cardo-proof [--out DIR]`.
install-proof prefix=(env_var('HOME') / ".cargo") python=`command -v python3`:
    {{rbuild}} --mac --pull {{mac_release}}/cardo-proof cargo build --release --locked -p cardo-proof
    install -d {{prefix}}/bin
    install -m 0755 {{mac_release}}/cardo-proof {{prefix}}/bin/cardo-proof
    {{prefix}}/bin/cardo-proof install-python {{prefix}}/lib/cardo-proof {{python}}

# Install the ui-domain reference host beside cardo-proof (wire v2 §4, T-10990);
# run it as `cardo-ui serve --socket PATH [--state DIR]`.
install-ui prefix=(env_var('HOME') / ".cargo"):
    {{rbuild}} --mac --pull {{mac_release}}/cardo-ui cargo build --release --locked -p cardo-ui
    install -d {{prefix}}/bin
    install -m 0755 {{mac_release}}/cardo-ui {{prefix}}/bin/cardo-ui

# Grade the reference hosts: the cardo wire on both protocols (protocol 2:
# docs/cardo-wire-v1.md and v2, T-08877; protocol 3: docs/cardo-wire-v3.md,
# T-13537) and the cardo-agent effect wire (docs/cardo-agent-v1.md §3.6). The effect suite
# owns its served processes (it SIGKILLs them), then proves every class red
# behind its break and leaves one <class>.red.log each in `red_logs`. The wire
# red leg (docs/cardo-wire-v2.md §0) proves each wire v2 class red behind
# break_proxy.py and leaves its <class>.red.log in `wire_red_logs`; protocol 3's
# red leg (docs/cardo-wire-v3.md §0) leaves its logs in `wire_red_logs`/v3. A host
# break (projections v1 §8) needs cardo-proof's redproof build, kept beside
# the shipped one as target/debug/cardo-proof-redproof.
conformance red_logs="var/agent-effect-red" wire_red_logs="var/wire-red":
    #!/usr/bin/env bash
    set -euo pipefail
    {{rbuild}} --mac --pull {{mac_debug}}/cardo-proof cargo build --locked -p cardo-proof --features redproof
    mkdir -p target/debug
    cp -cf {{mac_debug}}/cardo-proof target/debug/cardo-proof-redproof
    {{rbuild}} --mac --pull {{mac_debug}}/cardo-proof --pull {{mac_debug}}/cardo-ui cargo build --locked -p cardo-proof -p cardo-ui
    cp -cf {{mac_debug}}/cardo-proof {{mac_debug}}/cardo-ui target/debug/
    export CARDO_PROOF_PYTHON="${CARDO_PROOF_PYTHON:-$(command -v python3)}"
    export CARDO_PROOF_PACKAGE_DIR="$PWD/crates/cardo-execution/python"
    work=$(mktemp -d /tmp/cardo-wire.XXXXXX)
    socket="$work/host.sock"
    ui_socket="$work/ui.sock"
    socket3="$work/host3.sock"
    ui_socket3="$work/ui3.sock"
    ./target/debug/cardo-proof serve --socket "$socket" --routed > "$work/serve.log" 2>&1 &
    host=$!
    ./target/debug/cardo-ui serve --socket "$ui_socket" --state "$work/ui-state" > "$work/ui-serve.log" 2>&1 &
    ui_host=$!
    ./target/debug/cardo-proof serve --socket "$socket3" --routed --protocol 3 > "$work/serve3.log" 2>&1 &
    host3=$!
    ./target/debug/cardo-ui serve --socket "$ui_socket3" --state "$work/ui3-state" --protocol 3 > "$work/ui3-serve.log" 2>&1 &
    ui_host3=$!
    trap 'kill $host $ui_host $host3 $ui_host3 2>/dev/null; wait $host $ui_host $host3 $ui_host3 2>/dev/null || true; rm -rf "$work"' EXIT
    for _ in $(seq 100); do [ -S "$socket" ] && [ -S "$ui_socket" ] && [ -S "$socket3" ] && [ -S "$ui_socket3" ] && break; sleep 0.1; done
    python3 conformance/wire_suite.py --target cardo --socket "$socket" --workdir "$work/docs"
    python3 conformance/wire_suite.py --target cardo --socket "$socket" --workdir "$work/docs-red" \
        --prove-red --log-dir "{{wire_red_logs}}"
    python3 conformance/wire_suite.py --target cardo-ui --socket "$ui_socket" --workdir "$work/ui-docs"
    python3 conformance/wire_suite.py --target cardo-ui --socket "$ui_socket" --workdir "$work/ui-docs-red" \
        --prove-red --log-dir "{{wire_red_logs}}/cardo-ui"
    python3 conformance/wire_suite.py --protocol 3 --target cardo --socket "$socket3" --workdir "$work/docs3"
    python3 conformance/wire_suite.py --protocol 3 --target cardo --socket "$socket3" --workdir "$work/docs3-red" \
        --prove-red --log-dir "{{wire_red_logs}}/v3"
    python3 conformance/wire_suite.py --protocol 3 --target cardo-ui --socket "$ui_socket3" --workdir "$work/ui3-docs"
    python3 conformance/wire_suite.py --protocol 3 --target cardo-ui --socket "$ui_socket3" --workdir "$work/ui3-docs-red" \
        --prove-red --log-dir "{{wire_red_logs}}/v3/cardo-ui"
    python3 conformance/agent_effect_suite.py --binary ./target/debug/cardo-proof --workdir "$work/agent"
    python3 conformance/agent_effect_suite.py --binary ./target/debug/cardo-proof --workdir "$work/agent-red" \
        --prove-red --log-dir "{{red_logs}}"
    python3 conformance/program_suite.py --binary ./target/debug/cardo-proof --workdir "$work/programs" --prove-red --log-dir var/program-red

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
