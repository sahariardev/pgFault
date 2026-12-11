mod chaos;
mod control;
mod observability;
mod perf;
pub mod proxy;
mod relay;
mod session;

pub use observability::init_logging;

/// Test-only hot-path hook used by the allocation gate. It builds a
/// non-matching plan once and runs the matcher in a loop; the integration test
/// wraps the process in a counting allocator and asserts the loop is
/// allocation-free. Not part of the public API contract.
#[doc(hidden)]
pub fn __bench_match_hot_path(iterations: u32) {
    use chaos::plan::Plan;
    use chaos::rule::{
        ActionSpec, ChaosMode, MatchSpec, MessageMeta, PhaseSpec, Rule, RuleDirection,
        TxnStatusSpec,
    };
    use chaos::session::SessionState;
    use relay::classification::{Direction, Phase};
    use relay::{SessionFilters, TxnStatus};

    let rule = Rule {
        schema_version: 1,
        id: "bench".to_owned(),
        enabled: true,
        mode: ChaosMode::Safe,
        priority: 0,
        matcher: MatchSpec {
            direction: RuleDirection::BackendToFrontend,
            phase: PhaseSpec::Any,
            message_type: Vec::new(),
            user: None,
            database: None,
            application_name: None,
            query_regex: None,
            probability: 1.0,
            skip: 0,
            count: None,
            seed: None,
            txn_status: TxnStatusSpec::Any,
        },
        action: ActionSpec::Drop,
    };

    let Ok(plan) = Plan::compile(vec![rule], 0) else {
        return;
    };
    let message = MessageMeta {
        direction: Direction::FrontendToBackend,
        phase: Phase::Query,
        message_type: b'Q',
        user: None,
        database: None,
        application_name: None,
        query_text: None,
        txn_status: TxnStatus::Idle,
        body_len: 0,
        streamed: false,
    };
    let mut session = SessionState::with_seed(0, 0, SessionFilters::default());

    for _ in 0..iterations {
        std::hint::black_box(plan.decide(std::hint::black_box(&message), &mut session));
    }
}
