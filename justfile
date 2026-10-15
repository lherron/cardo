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
# break_proxy.py and leaves its <class>.red.log in `wire_red_logs`.
conformance red_logs="var/agent-effect-red" wire_red_logs="var/wire-red":
    #!/usr/bin/env bash
    set -euo pipefail
    cargo build --locked -p cardo-proof -p cardo-ui
    work=$(mktemp -d /tmp/cardo-wire.XXXXXX)
    socket="$work/host.sock"
    ui_socket="$work/ui.sock"
    ./target/debug/cardo-proof serve --socket "$socket" > "$work/serve.log" 2>&1 &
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
