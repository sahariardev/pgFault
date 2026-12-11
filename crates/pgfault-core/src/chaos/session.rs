
#![allow(dead_code)]
use std::collections::{HashMap, HashSet};

use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;

use crate::chaos::rule::{CompiledRule, RuleId};
use crate::relay::SessionFilters;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct RuleKey {
    id: RuleId,
    fingerprint: u64,
}

impl RuleKey {
    #[must_use]
    pub(crate) fn from_rule(rule: &CompiledRule) -> Self {
        Self {
            id: rule.id().to_owned(),
            fingerprint: rule.fingerprint(),
        }
    }
}

#[derive(Debug)]
struct RuleState {
    seen: u64,
    hits: u64,
    rng: ChaCha8Rng,
}

impl RuleState {
    fn new(base_seed: u64, session_id: u64) -> Self {
        Self {
            seen: 0,
            hits: 0,
            rng: ChaCha8Rng::seed_from_u64(base_seed ^ mix(session_id)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct RuleAttempt {
    pub(crate) seed: u64,
    pub(crate) draw: f64,
    pub(crate) hit_index: u64,
}

#[derive(Debug)]
pub(crate) struct SessionState {
    session_id: u64,
    entropy_seed: u64,
    filters: SessionFilters,
    rules: HashMap<RuleKey, RuleState>,
}

impl SessionState {
    pub(crate) fn new(session_id: u64, filters: SessionFilters) -> Self {
        let entropy_seed = rand::thread_rng().gen::<u64>();
        Self::with_seed(session_id, entropy_seed, filters)
    }

    pub(crate) fn with_seed(session_id: u64, entropy_seed: u64, filters: SessionFilters) -> Self {
        Self {
            session_id,
            entropy_seed,
            filters,
            rules: HashMap::new(),
        }
    }

    #[must_use]
    pub(crate) fn session_id(&self) -> u64 {
        self.session_id
    }

    #[must_use]
    pub(crate) fn entropy_seed(&self) -> u64 {
        self.entropy_seed
    }

    #[must_use]
    pub(crate) fn filters(&self) -> &SessionFilters {
        &self.filters
    }

    pub(crate) fn attempt(&mut self, rule: &CompiledRule) -> Option<RuleAttempt> {
        let matcher = &rule.rule().matcher;
        let base_seed = matcher.seed.unwrap_or(self.entropy_seed);
        let key = RuleKey::from_rule(rule);

        let state = self
            .rules
            .entry(key)
            .or_insert_with(|| RuleState::new(base_seed, self.session_id));

        if matcher.count.is_some_and(|count| state.hits >= count) {
            return None;
        }

        if state.seen < matcher.skip {
            state.seen = state.seen.saturating_add(1);
            return None;
        }
        state.seen = state.seen.saturating_add(1);

        let draw = state.rng.gen::<f64>();
        if draw >= matcher.probability {
            return None;
        }

        let hit_index = state.hits;
        state.hits = state.hits.saturating_add(1);

        Some(RuleAttempt {
            seed: base_seed,
            draw,
            hit_index,
        })
    }

    pub(crate) fn prune(&mut self, live: &HashSet<RuleKey>) {
        self.rules.retain(|key, _| live.contains(key));
    }

    /// Number of rules with budget state. Used by tests and diagnostics.
    #[must_use]
    pub(crate) fn tracked_rules(&self) -> usize {
        self.rules.len()
    }
}

fn mix(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9E37_79B9_7F4A_7C15);
    value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    value ^ (value >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compiled(yaml: &str) -> CompiledRule {
        serde_yaml::from_str::<crate::chaos::rule::Rule>(yaml)
            .expect("rule must deserialize")
            .compile()
            .expect("rule must compile")
    }

    fn session(seed: u64) -> SessionState {
        SessionState::with_seed(1, seed, SessionFilters::default())
    }

    fn session_id(id: u64) -> SessionState {
        SessionState::with_seed(id, 99, SessionFilters::default())
    }

    fn sequence(rule: &CompiledRule, session: &mut SessionState, count: usize) -> Vec<bool> {
        (0..count)
            .map(|_| session.attempt(rule).is_some())
            .collect()
    }

    #[test]
    fn skip_and_count_are_per_session_and_count_injections() {
        let rule = compiled(
            r#"
id: two-failures
match: {direction: frontend_to_backend, skip: 1, count: 2, seed: 42}
action: {type: delay, delay_ms: 1}
"#,
        );

        let mut a = session(7);
        assert_eq!(
            sequence(&rule, &mut a, 5),
            vec![false, true, true, false, false],
            "skip one, inject twice, then stop"
        );

        let mut b = session(7);
        assert!(
            b.attempt(&rule).is_none(),
            "a second session starts with its own budget"
        );
    }

    #[test]
    fn the_same_seed_replays_exactly() {
        let rule = compiled(
            r#"
id: flaky
match: {direction: frontend_to_backend, probability: 0.5, seed: 42}
action: {type: delay, delay_ms: 1}
"#,
        );

        let first = sequence(&rule, &mut session(99), 32);
        let second = sequence(&rule, &mut session(99), 32);
        assert_eq!(first, second, "same session seed must replay exactly");
    }

    #[test]
    fn different_sessions_are_not_correlated() {
        let rule = compiled(
            r#"
id: flaky
match: {direction: frontend_to_backend, probability: 0.5, seed: 42}
action: {type: delay, delay_ms: 1}
"#,
        );

        let a = sequence(&rule, &mut session_id(1), 32);
        let b = sequence(&rule, &mut session_id(2), 32);
        assert_ne!(a, b, "different sessions must not share a stream");
    }

    #[test]
    fn no_seed_uses_the_session_entropy_seed() {
        let rule = compiled(
            r#"
id: flaky
match: {direction: frontend_to_backend, probability: 0.5}
action: {type: delay, delay_ms: 1}
"#,
        );

        let a = sequence(&rule, &mut session(1), 32);
        let b = sequence(&rule, &mut session(2), 32);
        assert_ne!(a, b, "different entropy seeds must not replay the same");
    }

    #[test]
    fn probability_hits_roughly_half_the_time() {
        let rule = compiled(
            r#"
id: half
match: {direction: frontend_to_backend, probability: 0.5, seed: 1}
action: {type: delay, delay_ms: 1}
"#,
        );

        let hits = sequence(&rule, &mut session(1), 64)
            .into_iter()
            .filter(|hit| *hit)
            .count();
        assert!((16..=48).contains(&hits), "expected ~32 hits, got {hits}");
    }

    #[test]
    fn editing_a_rule_resets_its_budget_but_another_rule_does_not() {
        let first = compiled(
            r#"
id: same-id
match: {direction: frontend_to_backend, count: 1, seed: 5}
action: {type: delay, delay_ms: 10}
"#,
        );
        let edited = compiled(
            r#"
id: same-id
match: {direction: frontend_to_backend, count: 1, seed: 5}
action: {type: delay, delay_ms: 20}
"#,
        );
        let unrelated = compiled(
            r#"
id: other-id
match: {direction: frontend_to_backend, count: 1, seed: 5}
action: {type: delay, delay_ms: 10}
"#,
        );

        let mut state = session(1);
        assert!(state.attempt(&first).is_some());
        assert!(state.attempt(&first).is_none(), "count is exhausted");

        assert!(
            state.attempt(&edited).is_some(),
            "new content is a new rule version"
        );
        assert!(state.attempt(&edited).is_none(), "its own budget is spent");

        assert!(
            state.attempt(&unrelated).is_some(),
            "another rule has its own budget"
        );
    }

    #[test]
    fn prune_forgets_rules_that_left_the_plan() {
        let rule = compiled(
            r#"
id: r
match: {direction: frontend_to_backend, count: 1, seed: 1}
action: {type: delay, delay_ms: 1}
"#,
        );

        let mut state = session(1);
        assert!(state.attempt(&rule).is_some());
        assert_eq!(state.tracked_rules(), 1);

        state.prune(&HashSet::new());
        assert_eq!(state.tracked_rules(), 0);
        assert!(
            state.attempt(&rule).is_some(),
            "a pruned budget starts fresh"
        );
    }

    #[test]
    fn attempt_reports_seed_draw_and_hit_index() {
        let rule = compiled(
            r#"
id: r
match: {direction: frontend_to_backend, count: 2, seed: 1234}
action: {type: delay, delay_ms: 1}
"#,
        );

        let mut state = session(1);
        let first = state.attempt(&rule).expect("first hit");
        let second = state.attempt(&rule).expect("second hit");

        assert_eq!(first.seed, 1234);
        assert_eq!(first.hit_index, 0);
        assert_eq!(second.hit_index, 1);
        assert!((0.0..1.0).contains(&first.draw));
    }
}
