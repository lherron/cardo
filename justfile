check:
    python3 scripts/check_layering.py
    python3 scripts/check_doms_adoption.py
    cargo fmt --check
    # The four named lints are present in the extracted Arris source; all others remain denied.
    cargo clippy --workspace --all-targets -- -D warnings -A clippy::large_enum_variant -A clippy::type_complexity -A clippy::single_match -A clippy::cloned_ref_to_slice_refs
    cargo test --workspace --locked
    cargo machete

# Install the end-to-end proof driver (T-08887); run it as `cardo-proof [--out DIR]`.
install-proof prefix=(env_var('HOME') / ".cargo"):
    cargo install --locked --path crates/cardo-proof --root {{prefix}}
