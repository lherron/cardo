# clippy and test in `check` run on build1 through rbuild (installed by arris
# `just install`) to keep that load off max3. rbuild runs them here when build1
# is down and prints where each ran; without rbuild they run here unchanged.
rbuild := `command -v rbuild || echo "sh -c 'echo \"rbuild not installed; running locally\" >&2; exec \"\$@\"' rbuild"`

check:
    python3 scripts/check_layering.py
    python3 scripts/check_doms_adoption.py
    python3 scripts/check_agent_boundary.py
    cargo fmt --check
    # The four named lints are present in the extracted Arris source; all others remain denied.
    {{rbuild}} cargo clippy --workspace --all-targets -- -D warnings -A clippy::large_enum_variant -A clippy::type_complexity -A clippy::single_match -A clippy::cloned_ref_to_slice_refs
    {{rbuild}} cargo test --workspace --locked
    cargo machete

# Install the end-to-end proof driver (T-08887); run it as `cardo-proof [--out DIR]`.
install-proof prefix=(env_var('HOME') / ".cargo"):
    cargo install --locked --path crates/cardo-proof --root {{prefix}}

# Install the ui-domain reference host beside cardo-proof (wire v2 §4, T-10990);
# run it as `cardo-ui serve --socket PATH [--state DIR]`.
install-ui prefix=(env_var('HOME') / ".cargo"):
    cargo install --locked --path crates/cardo-ui --root {{prefix}}

# Grade the reference hosts: the cardo wire (docs/cardo-wire-v1.md, T-08877) and
# the cardo-agent effect wire (docs/cardo-agent-v1.md §3.6). The effect suite
# owns its served processes (it SIGKILLs them), then proves every class red
# behind its break and leaves one <class>.red.log each in `red_logs`. The wire
# red leg (docs/cardo-wire-v2.md §0) proves each wire v2 class red behind
# break_proxy.py and leaves its <class>.red.log in `wire_red_logs`. A host
# break (projections v1 §8) needs cardo-proof's redproof build, kept beside
# the shipped one as target/debug/cardo-proof-redproof.
conformance red_logs="var/agent-effect-red" wire_red_logs="var/wire-red":
    #!/usr/bin/env bash
    set -euo pipefail
    cargo build --locked -p cardo-proof --features redproof
    cp target/debug/cardo-proof target/debug/cardo-proof-redproof
    cargo build --locked -p cardo-proof -p cardo-ui
    work=$(mktemp -d /tmp/cardo-wire.XXXXXX)
    socket="$work/host.sock"
    ui_socket="$work/ui.sock"
    ./target/debug/cardo-proof serve --socket "$socket" --routed > "$work/serve.log" 2>&1 &
    host=$!
    ./target/debug/cardo-ui serve --socket "$ui_socket" --state "$work/ui-state" > "$work/ui-serve.log" 2>&1 &
    ui_host=$!
    trap 'kill $host $ui_host 2>/dev/null; wait $host $ui_host 2>/dev/null || true; rm -rf "$work"' EXIT
    for _ in $(seq 100); do [ -S "$socket" ] && [ -S "$ui_socket" ] && break; sleep 0.1; done
    python3 conformance/wire_suite.py --target cardo --socket "$socket" --workdir "$work/docs"
    python3 conformance/wire_suite.py --target cardo --socket "$socket" --workdir "$work/docs-red" \
        --prove-red --log-dir "{{wire_red_logs}}"
    python3 conformance/wire_suite.py --target cardo-ui --socket "$ui_socket" --workdir "$work/ui-docs"
    python3 conformance/wire_suite.py --target cardo-ui --socket "$ui_socket" --workdir "$work/ui-docs-red" \
        --prove-red --log-dir "{{wire_red_logs}}/cardo-ui"
    python3 conformance/agent_effect_suite.py --binary ./target/debug/cardo-proof --workdir "$work/agent"
    python3 conformance/agent_effect_suite.py --binary ./target/debug/cardo-proof --workdir "$work/agent-red" \
        --prove-red --log-dir "{{red_logs}}"
    # aspd's raspd kernel (agent-spaces T-11835): the system aspd namespace's
    # selected release's raspd on a private socket over a fake Bun aspd;
    # skips, saying why, where that release carries no raspd.
    python3 conformance/wire_suite.py --target aspd --workdir "$work/aspd-docs"
    python3 conformance/wire_suite.py --target aspd --workdir "$work/aspd-docs-red" \
        --prove-red --log-dir "{{wire_red_logs}}/aspd"
    # HRC's kernel, folded into rusthrc (hrc-runtime T-12067): the installed
    # rusthrc as a scratch daemon under hrc-runtime's kernel_fold.py --serve;
    # skips, saying why, where none is installed or it predates the fold.
    python3 conformance/wire_suite.py --target hrc --workdir "$work/hrc-docs"
    python3 conformance/wire_suite.py --target hrc --workdir "$work/hrc-docs-red" \
        --prove-red --log-dir "{{wire_red_logs}}/hrc"

# Red-prove cardo-store's guards (docs/cardo-subscriptions-v1.md §10). Runs the
# guard tests green with the `redproof` feature built in, then each break
# against its test: the test must fail on its own class assertion, not on
# setup. Leaves one <break>.red.log each in `red_logs`.
redproof-store red_logs="var/cardo-store-red":
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p "{{red_logs}}"
    cargo test --locked -p cardo-store --features redproof
    status=0
    # break | test target | test name | the class assertion's message
    while IFS='|' read -r brk target name class; do
        log="{{red_logs}}/$brk.red.log"
        if CARDO_STORE_BREAK="$brk" cargo test --locked -q -p cardo-store --features redproof \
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

# A5 performance budget on HRC's stage-1 kernel (T-11426). Measured, never
# gated. Needs an isolated HRC dev env over a sanitized store copy (recipe in
# bench/hrc_a5.py's docstring); the driver refuses roots outside /tmp and owns
# the dev kernel. Writes <out>/a5-results.json.
bench-hrc-a5 out root="/tmp/hrc-a5-T-11426" *args="":
    python3 bench/hrc_a5.py --root {{root}} --out {{out}} {{args}}
