//! Performance budgets and the comparison rule used by the gates.
//!
//! Numbers live here so a regression names a budget instead of an unexplained
//! slowdown. The microbenchmark in `chaos::plan` enforces the match budget; the
//! operator-facing method and caveats are in `PERFORMANCE.md`.

#![allow(dead_code)] // the remaining budgets are consumed by the nightly harness

/// Per-message chaos match budget for a plan with one rule, in microseconds.
pub(crate) const CHAOS_MATCH_SINGLE_US: f64 = 1.0;

/// Per-message chaos match budget for a plan with twenty rules. Matching is
/// linear in rules, so this is the documented 3x allowance.
pub(crate) const CHAOS_MATCH_TWENTY_US: f64 = 3.0;

/// Default noise tolerance applied before a measured value is called a
/// regression. Debug test builds run the same comparison with a wider factor.
pub(crate) const NOISE_TOLERANCE: f64 = 0.15;

/// `observed` is within `budget` after allowing `tolerance` (a fraction).
#[must_use]
pub(crate) fn within_budget(observed: f64, budget: f64, tolerance: f64) -> bool {
    observed.is_finite() && observed >= 0.0 && observed <= budget * (1.0 + tolerance)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tolerance_is_applied_to_the_budget() {
        assert!(within_budget(1.0, 1.0, 0.15));
        assert!(within_budget(1.14, 1.0, 0.15));
        assert!(!within_budget(1.16, 1.0, 0.15));
    }

    #[test]
    fn invalid_measurements_never_pass() {
        assert!(!within_budget(f64::NAN, 1.0, 0.15));
        assert!(!within_budget(-1.0, 1.0, 0.15));
    }
}
