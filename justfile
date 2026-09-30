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

# Grade the reference host on the wire contract (docs/cardo-wire-v1.md, T-08877).
conformance:
    #!/usr/bin/env bash
    set -euo pipefail
    cargo build --locked -p cardo-proof
    work=$(mktemp -d /tmp/cardo-wire.XXXXXX)
    socket="$work/host.sock"
    ./target/debug/cardo-proof serve --socket "$socket" > "$work/serve.log" 2>&1 &
    host=$!
    trap 'kill $host 2>/dev/null; wait $host 2>/dev/null || true; rm -rf "$work"' EXIT
    for _ in $(seq 100); do [ -S "$socket" ] && break; sleep 0.1; done
    python3 conformance/wire_suite.py --target cardo --socket "$socket" --workdir "$work/docs"
