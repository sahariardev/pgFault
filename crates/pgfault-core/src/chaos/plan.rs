#![allow(dead_code)]

use std::collections::HashSet;

use crate::chaos::rule::{
    validate_plan, ActionSpec, CompiledRule, MessageMeta, Rule, RuleError, RuleId,
};
use crate::chaos::session::{RuleAttempt, RuleKey, SessionState};
use crate::relay::{ModePlan, SessionFilters};

#[derive(Debug)]
pub(crate) struct Plan {
    rules: Vec<CompiledRule>,
    epoch: u64,
}

#[derive(Debug)]
pub(crate) struct Decision<'a> {
    pub(crate) rule: &'a CompiledRule,
    pub(crate) attempt: RuleAttempt,
    pub(crate) also_matched: Vec<RuleId>,
}

impl<'a> Decision<'a> {
    #[must_use]
    pub(crate) fn rule(&self) -> &'a CompiledRule {
        self.rule
    }

    #[must_use]
    pub(crate) fn action(&self) -> &'a ActionSpec {
        self.rule.action()
    }

    #[must_use]
    pub(crate) fn attempt(&self) -> RuleAttempt {
        self.attempt
    }
}

impl Plan {
    /// An empty plan, used until rules are installed.
    #[must_use]
    pub(crate) fn empty(epoch: u64) -> Self {
        Self {
            rules: Vec::new(),
            epoch,
        }
    }

    pub(crate) fn compile(rules: Vec<Rule>, epoch: u64) -> Result<Self, RuleError> {
        validate_plan(&rules)?;

        let mut compiled = Vec::with_capacity(rules.len());
        for rule in rules {
            compiled.push(rule.compile()?);
        }
        compiled.sort_by_key(|rule| std::cmp::Reverse(rule.priority()));

        Ok(Self {
            rules: compiled,
            epoch,
        })
    }

    #[must_use]
    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }

    #[must_use]
    pub(crate) fn rules(&self) -> &[CompiledRule] {
        &self.rules
    }

    /// Keys of the live rules, for pruning session state after a plan swap.
    #[must_use]
    pub(crate) fn rule_keys(&self) -> HashSet<RuleKey> {
        self.rules.iter().map(RuleKey::from_rule).collect()
    }

    pub(crate) fn decide<'a>(
        &'a self,
        meta: &MessageMeta<'_>,
        session: &mut SessionState,
    ) -> Option<Decision<'a>> {
        let winner_index = self.rules.iter().position(|rule| rule.matches(meta))?;
        let rule = &self.rules[winner_index];
        let attempt = session.attempt(rule)?;
        let also_matched = self.rules[winner_index + 1..]
            .iter()
            .filter(|candidate| candidate.matches(meta))
            .map(|candidate| candidate.id().to_owned())
            .collect();

        Some(Decision {
            rule,
            attempt,
            also_matched,
        })
    }
}

impl ModePlan for Plan {
    fn epoch(&self) -> u64 {
        self.epoch
    }
    fn could_match(&self, filters: &SessionFilters) -> bool {
        self.rules
            .iter()
            .any(|rule| rule.rule().enabled && filters_allow(rule.rule(), filters))
    }
}

fn filters_allow(rule: &Rule, filters: &SessionFilters) -> bool {
    let matcher = &rule.matcher;
    filter_allows(&matcher.user, &filters.user)
        && filter_allows(&matcher.database, &filters.database)
        && filter_allows(&matcher.application_name, &filters.application_name)
}

fn filter_allows(want: &Option<String>, have: &Option<String>) -> bool {
    match want {
        None => true,
        Some(want) => have.as_deref() == Some(want.as_str()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::relay::classification::{Direction, Phase};
    use crate::relay::TxnStatus;

    fn rule(yaml: &str) -> Rule {
        serde_yaml::from_str(yaml).expect("rule must deserialize")
    }

    fn plan(rules: &[&str], epoch: u64) -> Plan {
        let rules = rules.iter().map(|yaml| rule(yaml)).collect();
        Plan::compile(rules, epoch).expect("plan must compile")
    }

    fn session() -> SessionState {
        SessionState::with_seed(1, 99, SessionFilters::default())
    }

    fn meta(type_byte: u8) -> MessageMeta<'static> {
        MessageMeta {
            direction: Direction::FrontendToBackend,
            phase: Phase::Query,
            message_type: type_byte,
            user: Some("alice"),
            database: Some("appdb"),
            application_name: Some("psql"),
            query_text: Some("select 1"),
            txn_status: TxnStatus::Idle,
            body_len: 16,
            streamed: false,
        }
    }

    #[test]
    fn higher_priority_wins_and_losers_are_reported() {
        let plan = plan(
            &[
                r#"
id: low
priority: 1
match: {direction: frontend_to_backend}
action: {type: delay, delay_ms: 10}
"#,
                r#"
id: high
priority: 10
match: {direction: frontend_to_backend}
action: {type: delay, delay_ms: 99}
"#,
            ],
            1,
        );

        let decision = plan
            .decide(&meta(b'Q'), &mut session())
            .expect("a rule wins");
        assert_eq!(decision.rule().id(), "high");
        assert_eq!(decision.also_matched, vec!["low".to_string()]);
        assert_eq!(decision.action().kind(), "delay");
    }

    #[test]
    fn equal_priority_keeps_insertion_order() {
        let plan = plan(
            &[
                r#"
id: first
match: {direction: frontend_to_backend}
action: {type: drop}
"#,
                r#"
id: second
match: {direction: frontend_to_backend}
action: {type: drop}
"#,
            ],
            1,
        );

        let decision = plan
            .decide(&meta(b'Q'), &mut session())
            .expect("a rule wins");
        assert_eq!(decision.rule().id(), "first");
        assert_eq!(decision.also_matched, vec!["second".to_string()]);
    }

    #[test]
    fn a_probability_miss_on_the_winner_does_not_fall_through() {
        let plan = plan(
            &[
                r#"
id: never
priority: 10
match: {direction: frontend_to_backend, probability: 0.0, seed: 1}
action: {type: delay, delay_ms: 10}
"#,
                r#"
id: always
priority: 1
match: {direction: frontend_to_backend, probability: 1.0, seed: 1}
action: {type: delay, delay_ms: 10}
"#,
            ],
            1,
        );

        assert!(
            plan.decide(&meta(b'Q'), &mut session()).is_none(),
            "the first structural match owns the message, even when its draw misses"
        );
    }

    #[test]
    fn disabled_rules_are_ignored_everywhere() {
        let plan = plan(
            &[r#"
id: off
enabled: false
match: {direction: frontend_to_backend}
action: {type: drop}
"#],
            1,
        );

        assert!(plan.decide(&meta(b'Q'), &mut session()).is_none());
        assert!(!plan.could_match(&SessionFilters::default()));
    }

    #[test]
    fn no_match_returns_none() {
        let plan = plan(
            &[r#"
id: only-backend
match: {direction: backend_to_frontend}
action: {type: drop}
"#],
            1,
        );

        assert!(plan.decide(&meta(b'Q'), &mut session()).is_none());
    }

    #[test]
    fn could_match_uses_session_filters() {
        let plan = plan(
            &[r#"
id: alice-only
match: {direction: frontend_to_backend, user: alice, database: appdb}
action: {type: drop}
"#],
            1,
        );

        let alice = SessionFilters {
            user: Some("alice".into()),
            database: Some("appdb".into()),
            application_name: None,
        };
        let bob = SessionFilters {
            user: Some("bob".into()),
            database: Some("appdb".into()),
            application_name: None,
        };

        assert!(plan.could_match(&alice));
        assert!(!plan.could_match(&bob));
        assert!(
            !plan.could_match(&SessionFilters::default()),
            "an unknown user cannot satisfy a concrete rule filter"
        );
    }

    #[test]
    fn a_rule_without_filters_could_match_any_session() {
        let plan = plan(
            &[r#"
id: everyone
match: {direction: frontend_to_backend}
action: {type: drop}
"#],
            1,
        );

        assert!(plan.could_match(&SessionFilters::default()));
    }

    #[test]
    fn epoch_is_carried_by_the_plan() {
        let plan = plan(
            &[r#"
id: r
match: {direction: frontend_to_backend}
action: {type: drop}
"#],
            7,
        );

        assert_eq!(ModePlan::epoch(&plan), 7);
    }

    #[test]
    fn duplicate_ids_are_rejected_at_plan_build() {
        let error = Plan::compile(
            vec![
                rule(
                    r#"
id: same
match: {direction: frontend_to_backend}
action: {type: drop}
"#,
                ),
                rule(
                    r#"
id: same
match: {direction: backend_to_frontend}
action: {type: drop}
"#,
                ),
            ],
            1,
        )
        .unwrap_err();

        assert!(error.fields().contains(&"rules[1].id".to_string()));
    }

    #[test]
    fn rule_keys_match_session_budget_keys() {
        let plan = plan(
            &[r#"
id: r
match: {direction: frontend_to_backend}
action: {type: drop}
"#],
            1,
        );

        let mut state = session();
        assert!(plan.decide(&meta(b'Q'), &mut state).is_some());
        assert_eq!(state.tracked_rules(), 1);

        state.prune(&plan.rule_keys());
        assert_eq!(state.tracked_rules(), 1, "the live rule is kept");
    }

    #[test]
    fn phase_spec_is_used_by_the_matcher() {
        // Guards against a future refactor that drops the phase comparison.
        let plan = plan(
            &[r#"
id: query-only
match: {direction: frontend_to_backend, phase: query}
action: {type: drop}
"#],
            1,
        );

        let mut ready = meta(b'Z');
        ready.phase = Phase::Ready;
        assert!(plan.decide(&ready, &mut session()).is_none());
    }

    #[test]
    fn chaos_match_cost_stays_within_the_documented_budget() {
        use std::hint::black_box;
        use std::time::Instant;

        let cases = [(0usize, 1.0_f64), (1, 1.5), (20, 4.0)];

        for (rule_count, budget_us) in cases {
            let rules: Vec<Rule> = (0..rule_count)
                .map(|index| {
                    rule(&format!(
                        "id: r{index}\nmatch: {{direction: backend_to_frontend}}\naction: {{type: drop}}\n"
                    ))
                })
                .collect();
            let plan = Plan::compile(rules, 1).expect("plan");
            let message = meta(b'Q');
            let mut state = session();

            for _ in 0..2_000 {
                black_box(plan.decide(black_box(&message), &mut state));
            }

            let iterations = 20_000u32;
            let start = Instant::now();
            for _ in 0..iterations {
                black_box(plan.decide(black_box(&message), &mut state));
            }
            let per_message_us =
                start.elapsed().as_secs_f64() * 1_000_000.0 / f64::from(iterations);

            println!("{rule_count} rules: {per_message_us:.3} us/message");
            assert!(
                per_message_us <= budget_us,
                "{rule_count} rules cost {per_message_us:.3} us/message, budget {budget_us} us"
            );
        }
    }
}
