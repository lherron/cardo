//! Break modes for red-proving guards (docs/cardo-projections-v1.md §8). A
//! break is active only in a build with the `redproof` feature and only
//! while `CARDO_RUNTIME_BREAK` (comma-separated) names it. Without the
//! feature every check is a constant `false`.

#[cfg(feature = "redproof")]
pub(crate) fn broken(name: &str) -> bool {
    std::env::var("CARDO_RUNTIME_BREAK")
        .is_ok_and(|breaks| breaks.split(',').any(|active| active.trim() == name))
}

#[cfg(not(feature = "redproof"))]
#[inline(always)]
pub(crate) fn broken(_name: &str) -> bool {
    false
}
