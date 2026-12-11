//! The relay adapter: one `on_frame` call per message.
//!
//! Responsibilities, in order:
//!
//! 1. honour an active suppression window (hidden backend response),
//! 2. build the allocation-free [`MessageMeta`],
//! 3. ask the plan and the session for a decision,
//! 4. plan the wire effect (safe/raw policy),
//! 5. record the decision and metrics,
//! 6. return a `HookDecision` the relay can execute.
//!
//! Nothing here touches a socket; the relay pump owns all I/O.

use std::collections::VecDeque;
use std::sync::Arc;

use crate::chaos::action::{plan_action, PlannedAction};
use crate::chaos::decision_log::{DecisionEntry, DecisionResult};
use crate::chaos::engine::ChaosEngine;
use crate::chaos::rule::MessageMeta;
use crate::chaos::session::SessionState;
use crate::relay::classification::{Direction, MessageKind, Phase};
use crate::relay::hook::{ChaosAction, FrameContext, HookDecision, RelayHooks};
use crate::relay::{
    BodyAccess, Frame, RelayError, SessionFilters, SuppressionAction, SuppressionWindow, TxnStatus,
};
use crate::session::SessionStats;

/// The fields the log needs from the winning rule/decision. Grouped to keep
/// `record` under the argument-count lint without cloning on the hot path.
struct DecisionRecord<'a> {
    id: &'a str,
    action: &'a str,
    mode: &'a str,
    seed: u64,
    draw: f64,
    hit_index: u64,
    also_matched: &'a [String],
}

pub(crate) struct ChaosHooks {
    pub(crate) engine: Arc<ChaosEngine>,
    pub(crate) session: SessionState,
    filters: SessionFilters,
    suppression: SuppressionWindow,
    /// Decision entries whose suppressed-message counters are still being
    /// updated, oldest window first.
    armed_logs: VecDeque<u64>,
    stats: Option<Arc<SessionStats>>,
}

impl ChaosHooks {
    #[must_use]
    pub(crate) fn new(engine: Arc<ChaosEngine>, session: SessionState) -> Self {
        let filters = session.filters().clone();
        Self {
            engine,
            session,
            filters,
            suppression: SuppressionWindow::new(),
            armed_logs: VecDeque::new(),
            stats: None,
        }
    }

    #[must_use]
    pub(crate) fn with_stats(mut self, stats: Arc<SessionStats>) -> Self {
        self.stats = Some(stats);
        self
    }

    fn handle_suppression(&mut self, ctx: &FrameContext<'_>) -> Option<HookDecision> {
        if ctx.direction != Direction::BackendToFrontend {
            return None;
        }
        if self.suppression.observe_backend(&ctx.info) != SuppressionAction::Drop {
            return None;
        }

        self.engine.metrics.record_suppressed();
        if let Some(id) = self.armed_logs.front().copied() {
            self.engine.log.bump_suppressed(id);
        }
        if ctx.info.kind == MessageKind::ReadyForQuery {
            self.armed_logs.pop_front();
        }

        Some(HookDecision::Drop)
    }

    fn record(
        &self,
        meta: &MessageMeta<'_>,
        planned: &PlannedAction,
        rule: DecisionRecord<'_>,
        epoch: u64,
    ) -> u64 {
        let entry = DecisionEntry {
            id: 0,
            ts_ms: 0,
            session: self.session.session_id(),
            rule: rule.id.to_owned(),
            epoch,
            direction: direction_name(meta.direction).to_owned(),
            message_type: char::from(meta.message_type).to_string(),
            phase: phase_name(meta.phase).to_owned(),
            action: rule.action.to_owned(),
            mode: rule.mode.to_owned(),
            result: planned.result,
            seed: rule.seed,
            draw: rule.draw,
            hit_index: rule.hit_index,
            suppressed_backend_messages: 0,
            synthesized: planned.synthesized.clone(),
            also_matched: rule.also_matched.to_vec(),
            bytes: meta.body_len,
            streamed: meta.streamed,
        };

        self.engine.metrics.record_result(planned.result);
        if let Some(delay) = planned.delay {
            let millis = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
            self.engine.metrics.record_delay(millis);
        }

        self.engine.log.push(entry)
    }
}

impl RelayHooks for ChaosHooks {
    fn on_frame(
        &mut self,
        ctx: &FrameContext<'_>,
        frame: &Frame,
    ) -> Result<HookDecision, RelayError> {
        if let Some(stats) = &self.stats {
            stats.record_message(ctx.direction == Direction::FrontendToBackend);
            stats.set_state(
                txn_code(ctx.txn),
                phase_code(ctx.phase),
                mode_code(ctx.mode),
            );
            stats.set_last_query(ctx.last_query.map(|captured| captured.text.as_str()));
        }

        if let Some(suppressed) = self.handle_suppression(ctx) {
            return Ok(suppressed);
        }

        let meta = MessageMeta {
            direction: ctx.direction,
            phase: ctx.phase,
            message_type: frame.header.type_byte,
            user: self.filters.user.as_deref(),
            database: self.filters.database.as_deref(),
            application_name: self.filters.application_name.as_deref(),
            query_text: ctx.last_query.map(|captured| captured.text.as_str()),
            txn_status: ctx.txn,
            body_len: frame.header.body_len,
            streamed: matches!(ctx.body_access, BodyAccess::Streamed),
        };

        // Clone the Arc so the plan guard does not borrow `self`; that keeps the
        // mutable borrow of the session (for budgets) disjoint.
        let engine = Arc::clone(&self.engine);
        let plan = engine.plan.load();
        let Some(decision) = plan.decide(&meta, &mut self.session) else {
            return Ok(HookDecision::Pass);
        };

        let planned = plan_action(
            decision.rule().mode(),
            decision.action(),
            &meta,
            decision.attempt().draw,
        );

        let rule = DecisionRecord {
            id: decision.rule().id(),
            action: decision.action().kind(),
            mode: decision.rule().mode().as_str(),
            seed: decision.attempt().seed,
            draw: decision.attempt().draw,
            hit_index: decision.attempt().hit_index,
            also_matched: &decision.also_matched,
        };
        let log_id = self.record(&meta, &planned, rule, plan.epoch());

        if planned.result == DecisionResult::Injected {
            if let Some(stats) = &self.stats {
                stats.record_chaos_hit();
            }
        }

        if planned.suppress {
            self.suppression.arm();
            self.armed_logs.push_back(log_id);
        }

        Ok(to_hook_decision(planned))
    }
}

fn to_hook_decision(planned: PlannedAction) -> HookDecision {
    if planned.result == DecisionResult::Refused {
        // A refusal means "leave the stream alone"; the log already explains it.
        return HookDecision::Pass;
    }

    HookDecision::Chaos(ChaosAction {
        delay: planned.delay,
        forward: planned.forward,
        copies: planned.copies.max(1),
        truncate_to: planned.truncate_to,
        to_target: planned.to_target,
        to_client: planned.to_client,
        terminate: planned.terminate,
    })
}

fn direction_name(direction: Direction) -> &'static str {
    match direction {
        Direction::FrontendToBackend => "frontend_to_backend",
        Direction::BackendToFrontend => "backend_to_frontend",
    }
}

fn phase_name(phase: Phase) -> &'static str {
    match phase {
        Phase::Startup => "startup",
        Phase::Auth => "auth",
        Phase::Query => "query",
        Phase::Copy => "copy",
        Phase::Ready => "ready",
        Phase::Terminate => "terminate",
    }
}

fn phase_code(phase: Phase) -> u8 {
    match phase {
        Phase::Startup => 1,
        Phase::Auth => 2,
        Phase::Query => 3,
        Phase::Copy => 4,
        Phase::Ready => 5,
        Phase::Terminate => 6,
    }
}

fn txn_code(txn: TxnStatus) -> u8 {
    match txn {
        TxnStatus::Idle => 0,
        TxnStatus::InTransaction => 1,
        TxnStatus::Failed => 2,
    }
}

fn mode_code(mode: crate::relay::Mode) -> u8 {
    match mode {
        crate::relay::Mode::Raw => 0,
        crate::relay::Mode::Framed => 1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chaos::plan::Plan;
    use crate::chaos::rule::Rule;
    use crate::relay::classification::classify;
    use crate::relay::{CopyMode, TxnStatus};

    fn rule(yaml: &str) -> Rule {
        serde_yaml::from_str(yaml).expect("rule must deserialize")
    }

    fn plan(yaml: &str, epoch: u64) -> Plan {
        Plan::compile(vec![rule(yaml)], epoch).expect("plan must compile")
    }

    fn ctx(
        direction: Direction,
        type_byte: u8,
        phase: Phase,
        txn: TxnStatus,
    ) -> FrameContext<'static> {
        FrameContext {
            direction,
            info: classify(direction, type_byte),
            mode: crate::relay::Mode::Framed,
            phase,
            txn,
            copy: CopyMode::None,
            pending: 0,
            body_access: BodyAccess::Complete,
            last_query: None,
        }
    }

    fn hook(plan: Plan) -> ChaosHooks {
        ChaosEngine::new(plan, 16).hooks(7, SessionFilters::default())
    }

    #[test]
    fn a_delay_rule_forwards_with_the_configured_delay() {
        let mut hooks = hook(plan(
            r#"
id: slow
match: {direction: frontend_to_backend, phase: query}
action: {type: delay, delay_ms: 500}
"#,
            1,
        ));
        let frame = Frame::owned(b'Q', b"select 1\0".to_vec());
        let decision = hooks
            .on_frame(
                &ctx(
                    Direction::FrontendToBackend,
                    b'Q',
                    Phase::Query,
                    TxnStatus::Idle,
                ),
                &frame,
            )
            .expect("hook decision");

        match decision {
            HookDecision::Chaos(action) => {
                assert!(action.forward);
                assert_eq!(action.copies, 1);
                assert_eq!(action.delay, Some(std::time::Duration::from_millis(500)));
                assert!(action.to_client.is_empty());
            }
            _ => panic!("expected a chaos action"),
        }
    }

    #[test]
    fn a_non_matching_message_passes_without_a_log_entry() {
        let mut hooks = hook(plan(
            r#"
id: slow
match: {direction: backend_to_frontend}
action: {type: delay, delay_ms: 5}
"#,
            1,
        ));
        let frame = Frame::owned(b'Q', b"select 1\0".to_vec());
        let decision = hooks
            .on_frame(
                &ctx(
                    Direction::FrontendToBackend,
                    b'Q',
                    Phase::Query,
                    TxnStatus::Idle,
                ),
                &frame,
            )
            .expect("hook decision");

        assert!(matches!(decision, HookDecision::Pass));
        assert_eq!(hooks.engine.log.len(), 0);
    }

    #[test]
    fn safe_drop_of_a_query_synthesizes_and_does_not_forward() {
        let mut hooks = hook(plan(
            r#"
id: drop-it
match: {direction: frontend_to_backend, phase: query}
action: {type: drop}
"#,
            1,
        ));
        let frame = Frame::owned(b'Q', b"select 1\0".to_vec());
        let decision = hooks
            .on_frame(
                &ctx(
                    Direction::FrontendToBackend,
                    b'Q',
                    Phase::Query,
                    TxnStatus::Idle,
                ),
                &frame,
            )
            .expect("hook decision");

        match decision {
            HookDecision::Chaos(action) => {
                assert!(!action.forward);
                assert_eq!(action.to_client.len(), 2);
                assert_eq!(action.to_client[0].header.type_byte, b'E');
                assert_eq!(action.to_client[1].header.type_byte, b'Z');
            }
            _ => panic!("expected a chaos action"),
        }

        let entry = &hooks.engine.log.page_after(None, 1)[0];
        assert_eq!(entry.rule, "drop-it");
        assert_eq!(entry.synthesized, vec!["E", "Z"]);
        assert_eq!(entry.result, DecisionResult::Injected);
    }

    #[test]
    fn refused_action_passes_and_is_logged() {
        let mut hooks = hook(plan(
            r#"
id: bad-drop
match: {direction: backend_to_frontend}
action: {type: drop}
"#,
            1,
        ));
        let frame = Frame::owned(b'Z', b"I".to_vec());
        let decision = hooks
            .on_frame(
                &ctx(
                    Direction::BackendToFrontend,
                    b'Z',
                    Phase::Ready,
                    TxnStatus::Idle,
                ),
                &frame,
            )
            .expect("hook decision");

        assert!(matches!(decision, HookDecision::Pass));
        let entry = &hooks.engine.log.page_after(None, 1)[0];
        assert_eq!(entry.result, DecisionResult::Refused);
        assert_eq!(entry.action, "drop");
    }

    #[test]
    fn error_response_suppresses_the_backend_response_and_counts_it() {
        let mut hooks = hook(plan(
            r#"
id: fail
match: {direction: frontend_to_backend, phase: query}
action: {type: error_response, severity: ERROR, sqlstate: "40001", message: "boom"}
"#,
            1,
        ));

        let query = Frame::owned(b'Q', b"select 1\0".to_vec());
        let decision = hooks
            .on_frame(
                &ctx(
                    Direction::FrontendToBackend,
                    b'Q',
                    Phase::Query,
                    TxnStatus::Idle,
                ),
                &query,
            )
            .expect("hook decision");
        match decision {
            HookDecision::Chaos(action) => {
                assert!(action.forward, "the backend still executes the statement");
                assert_eq!(action.to_client.len(), 2);
            }
            _ => panic!("expected a chaos action"),
        }

        // The real response is hidden, including its Z.
        for (type_byte, phase) in [(b'D', Phase::Query), (b'Z', Phase::Ready)] {
            let frame = Frame::owned(type_byte, b"x".to_vec());
            let decision = hooks
                .on_frame(
                    &ctx(
                        Direction::BackendToFrontend,
                        type_byte,
                        phase,
                        TxnStatus::Idle,
                    ),
                    &frame,
                )
                .expect("suppressed frame");
            assert!(matches!(decision, HookDecision::Drop));
        }

        let entry = &hooks.engine.log.page_after(None, 1)[0];
        assert_eq!(entry.suppressed_backend_messages, 2);
        assert_eq!(entry.synthesized, vec!["E", "Z"]);
        assert_eq!(hooks.engine.metrics().snapshot().suppressed, 2);

        // The next query's response is not suppressed.
        let next = Frame::owned(b'T', b"row".to_vec());
        let decision = hooks
            .on_frame(
                &ctx(
                    Direction::BackendToFrontend,
                    b'T',
                    Phase::Query,
                    TxnStatus::Idle,
                ),
                &next,
            )
            .expect("next frame");
        assert!(matches!(decision, HookDecision::Pass));
    }

    #[test]
    fn the_log_records_the_seed_draw_and_hit_index() {
        let mut hooks = hook(plan(
            r#"
id: seeded
match: {direction: frontend_to_backend, seed: 1234}
action: {type: delay, delay_ms: 1}
"#,
            9,
        ));
        let frame = Frame::owned(b'Q', b"select 1\0".to_vec());
        let _ = hooks
            .on_frame(
                &ctx(
                    Direction::FrontendToBackend,
                    b'Q',
                    Phase::Query,
                    TxnStatus::Idle,
                ),
                &frame,
            )
            .expect("hook decision");

        let entry = &hooks.engine.log.page_after(None, 1)[0];
        assert_eq!(entry.seed, 1234);
        assert_eq!(entry.epoch, 9);
        assert_eq!(entry.hit_index, 0);
        assert!((0.0..1.0).contains(&entry.draw));
    }
}
