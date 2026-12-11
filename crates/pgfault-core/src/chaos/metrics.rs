//! Cheap atomic counters for the chaos path.
//!
//! These are the numbers task 10 exports as metrics. They are deliberately
//! separate from the decision log: the log answers "why this message?", the
//! counters answer "how often, and how expensive?".

#![allow(dead_code)] // task 7 scaffolding: exported by task 10

use std::sync::atomic::{AtomicU64, Ordering};

use crate::chaos::decision_log::DecisionResult;

#[derive(Debug, Default)]
pub(crate) struct ChaosMetrics {
    injected: AtomicU64,
    refused: AtomicU64,
    degraded: AtomicU64,
    unevaluable: AtomicU64,
    suppressed: AtomicU64,
    delay_ms: AtomicU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct ChaosMetricsSnapshot {
    pub injected: u64,
    pub refused: u64,
    pub degraded: u64,
    pub unevaluable: u64,
    pub suppressed: u64,
    pub delay_ms: u64,
}

impl ChaosMetrics {
    pub(crate) fn record_result(&self, result: DecisionResult) {
        let counter = match result {
            DecisionResult::Injected => &self.injected,
            DecisionResult::Refused => &self.refused,
            DecisionResult::Degraded => &self.degraded,
            DecisionResult::Unevaluable => &self.unevaluable,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_delay(&self, millis: u64) {
        self.delay_ms.fetch_add(millis, Ordering::Relaxed);
    }

    pub(crate) fn record_suppressed(&self) {
        self.suppressed.fetch_add(1, Ordering::Relaxed);
    }

    #[must_use]
    pub(crate) fn snapshot(&self) -> ChaosMetricsSnapshot {
        ChaosMetricsSnapshot {
            injected: self.injected.load(Ordering::Relaxed),
            refused: self.refused.load(Ordering::Relaxed),
            degraded: self.degraded.load(Ordering::Relaxed),
            unevaluable: self.unevaluable.load(Ordering::Relaxed),
            suppressed: self.suppressed.load(Ordering::Relaxed),
            delay_ms: self.delay_ms.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counters_track_each_outcome() {
        let metrics = ChaosMetrics::default();
        metrics.record_result(DecisionResult::Injected);
        metrics.record_result(DecisionResult::Injected);
        metrics.record_result(DecisionResult::Refused);
        metrics.record_result(DecisionResult::Degraded);
        metrics.record_delay(500);
        metrics.record_suppressed();

        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.injected, 2);
        assert_eq!(snapshot.refused, 1);
        assert_eq!(snapshot.degraded, 1);
        assert_eq!(snapshot.delay_ms, 500);
        assert_eq!(snapshot.suppressed, 1);
    }
}
