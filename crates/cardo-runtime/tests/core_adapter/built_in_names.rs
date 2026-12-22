//! What discovery says of the kernel's own names.

/// The codes of a handler that raised or panicked are in discovery's list.
#[test]
fn discovery_lists_the_handler_codes() {
    let listed = cardo_runtime::wire3::card::errors().to_string();
    for code in ["handler_failed", "handler_panicked"] {
        assert!(
            listed.contains(&format!("\"{code}\"")),
            "{code} is not listed"
        );
    }
}
