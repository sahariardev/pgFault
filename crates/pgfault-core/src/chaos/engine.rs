//! The live chaos engine: one immutable plan behind `ArcSwap`, an epoch
//! notification, the shared decision log, and the shared metrics.
//!
//! Task 8 owns the HTTP surface; this is the in-process object it will drive.
//! Sessions hold a [`ChaosHooks`](crate::chaos::hook::ChaosHooks) created here.

#![allow(dead_code)] // task 7 scaffolding: wired to the control plane in task 8

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use arc_swap::ArcSwap;
use tokio::sync::watch;

use crate::chaos::decision_log::DecisionLog;
use crate::chaos::hook::ChaosHooks;
use crate::chaos::metrics::ChaosMetrics;
use crate::chaos::plan::Plan;
use crate::chaos::session::SessionState;
use crate::relay::{ModePlan, SessionFilters};
use crate::session::SessionStats;

pub(crate) const DEFAULT_DECISION_LOG_CAPACITY: usize = 4_096;

pub(crate) struct ChaosEngine {
    /// The current plan. `pub(crate)` so the hook can load it without an extra
    /// accessor that would need to name the `arc_swap` guard type.
    pub(crate) plan: ArcSwap<Plan>,
    epoch: watch::Sender<u64>,
    pub(crate) log: Arc<DecisionLog>,
    pub(crate) metrics: Arc<ChaosMetrics>,
    /// When the control plane is enabled, keep sessions framed even before a
    /// rule exists so a rule added later can affect live traffic without a
    /// reconnect.
    always_frame: AtomicBool,
}

impl ChaosEngine {
    #[must_use]
    pub(crate) fn new(plan: Plan, log_capacity: usize) -> Arc<Self> {
        let epoch = plan.epoch();
        let (epoch_tx, _epoch_rx) = watch::channel(epoch);
        Arc::new(Self {
            plan: ArcSwap::from_pointee(plan),
            epoch: epoch_tx,
            log: Arc::new(DecisionLog::new(log_capacity)),
            metrics: Arc::new(ChaosMetrics::default()),
            always_frame: AtomicBool::new(false),
        })
    }

    #[must_use]
    pub(crate) fn empty(epoch: u64) -> Arc<Self> {
        Self::new(Plan::empty(epoch), DEFAULT_DECISION_LOG_CAPACITY)
    }

    /// Install a new plan and wake sessions. The caller builds the plan with
    /// `epoch + 1`; the epoch is carried by the plan, not derived here.
    pub(crate) fn install(&self, plan: Plan) {
        let epoch = plan.epoch();
        self.plan.store(Arc::new(plan));
        // A missing receiver only means nobody subscribed yet; the plan is
        // still installed and the next `subscribe()` sees the current epoch.
        let _ = self.epoch.send_replace(epoch);
    }

    #[must_use]
    pub(crate) fn subscribe(&self) -> watch::Receiver<u64> {
        self.epoch.subscribe()
    }

    #[must_use]
    pub(crate) fn plan_epoch(&self) -> u64 {
        self.plan.load().epoch()
    }

    /// Create the per-session hook. It owns the budgets/RNG and shares the
    /// plan, log, and metrics.
    #[must_use]
    pub(crate) fn hooks(self: &Arc<Self>, session_id: u64, filters: SessionFilters) -> ChaosHooks {
        ChaosHooks::new(Arc::clone(self), SessionState::new(session_id, filters))
    }

    #[must_use]
    pub(crate) fn hooks_with_stats(
        self: &Arc<Self>,
        session_id: u64,
        filters: SessionFilters,
        stats: Arc<SessionStats>,
    ) -> ChaosHooks {
        self.hooks(session_id, filters).with_stats(stats)
    }

    #[must_use]
    pub(crate) fn log(&self) -> &Arc<DecisionLog> {
        &self.log
    }

    /// Keep every session in framed mode, even with an empty plan. Called when
    /// the control plane is enabled so a live session can pick up the first
    /// rule without reconnecting.
    pub(crate) fn set_always_frame(&self, enabled: bool) {
        self.always_frame.store(enabled, Ordering::Relaxed);
    }

    #[must_use]
    pub(crate) fn metrics(&self) -> &Arc<ChaosMetrics> {
        &self.metrics
    }
}

impl ModePlan for ChaosEngine {
    fn epoch(&self) -> u64 {
        self.plan.load().epoch()
    }

    fn could_match(&self, filters: &SessionFilters) -> bool {
        self.always_frame.load(Ordering::Relaxed) || self.plan.load().could_match(filters)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chaos::rule::Rule;

    fn rule(yaml: &str) -> Rule {
        serde_yaml::from_str(yaml).expect("rule must deserialize")
    }

    fn plan(epoch: u64) -> Plan {
        Plan::compile(
            vec![rule(
                r#"
id: always
match: {direction: frontend_to_backend}
action: {type: drop}
"#,
            )],
            epoch,
        )
        .expect("plan must compile")
    }

    #[test]
    fn install_swaps_the_plan_and_bumps_the_epoch() {
        let engine = ChaosEngine::new(plan(1), 8);
        assert_eq!(ModePlan::epoch(engine.as_ref()), 1);
        assert_eq!(engine.plan_epoch(), 1);

        engine.install(plan(2));
        assert_eq!(ModePlan::epoch(engine.as_ref()), 2);
        assert_eq!(engine.plan_epoch(), 2);
        assert_eq!(engine.log.capacity(), 8);
    }

    #[test]
    fn subscribe_observes_the_installed_epoch() {
        let engine = ChaosEngine::empty(0);
        let mut rx = engine.subscribe();
        assert_eq!(*rx.borrow_and_update(), 0);

        engine.install(plan(1));
        assert!(rx.has_changed().expect("watch is alive"));
        assert_eq!(*rx.borrow_and_update(), 1);
    }

    #[test]
    fn could_match_delegates_to_the_current_plan() {
        let engine = ChaosEngine::new(plan(1), 8);
        assert!(ModePlan::could_match(
            engine.as_ref(),
            &SessionFilters::default()
        ));

        engine.install(Plan::empty(2));
        assert!(!ModePlan::could_match(
            engine.as_ref(),
            &SessionFilters::default()
        ));
    }

    #[test]
    fn hooks_share_the_engine_log_and_metrics() {
        let engine = ChaosEngine::new(plan(1), 4);
        let hooks = engine.hooks(7, SessionFilters::default());
        assert_eq!(engine.log().len(), 0);
        assert_eq!(hooks.engine.log().len(), 0);
        assert!(Arc::ptr_eq(engine.metrics(), hooks.engine.metrics()));
    }
}
