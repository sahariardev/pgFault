//! Action policy: turn a matched [`ActionSpec`] into a concrete wire plan.
//!
//! This is where "safe by default" lives. The same rule can mean different
//! things depending on the direction, phase, transaction state, body access,
//! and `safe`/`raw` mode. Every outcome is explicit:
//!
//! * [`DecisionResult::Injected`] — apply it,
//! * [`DecisionResult::Refused`] — do nothing, log why,
//! * [`DecisionResult::Degraded`] — apply the nearest safe thing (a delay).
//!
//! The planner does not perform I/O; the relay hook converts the plan into a
//! `HookDecision`.

#![allow(dead_code)] // task 7 scaffolding: consumed by the relay hook

use std::time::Duration;

use crate::chaos::decision_log::DecisionResult;
use crate::chaos::rule::{ActionSpec, ChaosMode, MessageMeta};
use crate::relay::classification::{Direction, Phase};
use crate::relay::{Frame, TxnStatus};

const QUERY_CANCELED: &str = "57014";

/// Everything the relay needs to apply one action.
pub(crate) struct PlannedAction {
    pub(crate) delay: Option<Duration>,
    pub(crate) forward: bool,
    /// Number of times to write the original frame (duplicate = 2).
    pub(crate) copies: u8,
    /// Emit only this many body bytes while still declaring the full length.
    pub(crate) truncate_to: Option<usize>,
    /// Frames written in the original direction (replacements).
    pub(crate) to_target: Vec<Frame>,
    /// Synthesized backend messages written to the client.
    pub(crate) to_client: Vec<Frame>,
    pub(crate) terminate: bool,
    /// Arm the suppression window for the next backend response.
    pub(crate) suppress: bool,
    pub(crate) result: DecisionResult,
    pub(crate) reason: Option<String>,
    /// Frame types invented by this action (`["E", "Z"]`), for the log.
    pub(crate) synthesized: Vec<String>,
}

impl PlannedAction {
    fn injected() -> Self {
        Self {
            delay: None,
            forward: false,
            copies: 0,
            truncate_to: None,
            to_target: Vec::new(),
            to_client: Vec::new(),
            terminate: false,
            suppress: false,
            result: DecisionResult::Injected,
            reason: None,
            synthesized: Vec::new(),
        }
    }

    fn forwarded() -> Self {
        let mut plan = Self::injected();
        plan.forward = true;
        plan.copies = 1;
        plan
    }

    fn refused(reason: impl Into<String>) -> Self {
        let mut plan = Self::injected();
        plan.result = DecisionResult::Refused;
        plan.reason = Some(reason.into());
        plan
    }

    fn degraded(delay: Duration, reason: impl Into<String>) -> Self {
        let mut plan = Self::forwarded();
        plan.delay = Some(delay);
        plan.result = DecisionResult::Degraded;
        plan.reason = Some(reason.into());
        plan
    }
}

/// Plan one action against one message.
///
/// `draw` is the rule's probability draw in `[0, 1)`; it also seeds jitter so a
/// replay produces the same delay.
#[must_use]
pub(crate) fn plan_action(
    mode: ChaosMode,
    action: &ActionSpec,
    meta: &MessageMeta<'_>,
    draw: f64,
) -> PlannedAction {
    match action {
        ActionSpec::Delay {
            delay_ms,
            jitter_ms,
        } => {
            let mut plan = PlannedAction::forwarded();
            let jitter = (draw.clamp(0.0, 1.0) * *jitter_ms as f64) as u64;
            let total = delay_ms.saturating_add(jitter.min(*jitter_ms));
            plan.delay = Some(Duration::from_millis(total));
            plan
        }

        // A true stall stops reading from the peer. At hook level we can only
        // delay forwarding; this preserves the client-visible timing and is
        // documented as an approximation.
        ActionSpec::Stall { stall_ms } => {
            let mut plan = PlannedAction::forwarded();
            plan.delay = Some(Duration::from_millis(*stall_ms));
            plan
        }

        ActionSpec::Notice {
            severity,
            sql_state,
            message,
        } => {
            let mut plan = PlannedAction::forwarded();
            plan.to_client
                .push(encoded_frame(b'N', severity, sql_state, message));
            plan.synthesized.push("N".to_owned());
            plan
        }

        ActionSpec::Terminate { send_error_first } => {
            let mut plan = PlannedAction::injected();
            plan.terminate = true;
            if *send_error_first {
                plan.to_client.push(encoded_frame(
                    b'E',
                    "FATAL",
                    "57P01",
                    "terminating connection due to administrator command",
                ));
                plan.synthesized.push("E".to_owned());
            }
            plan
        }

        // The relay hook cannot reach the socket to set SO_LINGER, so this is a
        // clean close at this layer. The connection owner performs the RST.
        ActionSpec::TcpReset => {
            let mut plan = PlannedAction::injected();
            plan.terminate = true;
            plan.reason =
                Some("session close requested (RST needs the connection owner)".to_owned());
            plan
        }

        ActionSpec::ErrorResponse {
            severity,
            sql_state,
            message,
        } => plan_error_response(mode, meta, severity, sql_state, message),

        ActionSpec::Drop => plan_drop(mode, meta),

        ActionSpec::Duplicate { times } => {
            if meta.streamed {
                return PlannedAction::refused(
                    "duplicate requires the whole body, which is not available for a stream",
                );
            }
            if mode == ChaosMode::Safe && !matches!(meta.message_type, b'N' | b'A' | b'D') {
                return PlannedAction::refused(
                    "safe mode only duplicates asynchronous frame types (N, A, D)",
                );
            }

            let mut plan = PlannedAction::forwarded();
            plan.copies = times.saturating_add(1);
            plan
        }

        ActionSpec::Replace {
            payload_text,
            payload_hex,
        } => {
            if meta.streamed {
                return PlannedAction::degraded(
                    Duration::ZERO,
                    "replace requires the whole body; degraded to no-op delay",
                );
            }
            let Some(payload) = decode_payload(payload_text.as_deref(), payload_hex.as_deref())
            else {
                return PlannedAction::refused(
                    "exactly one of payload_text or payload_hex must be present",
                );
            };

            let mut plan = PlannedAction::injected();
            plan.forward = false;
            plan.to_target
                .push(Frame::owned(meta.message_type, payload));
            plan
        }

        ActionSpec::Truncate { bytes } => {
            if mode == ChaosMode::Safe {
                return PlannedAction::refused(
                    "truncate is a framing violation and is never allowed in safe mode",
                );
            }
            if meta.streamed {
                return PlannedAction::degraded(
                    Duration::ZERO,
                    "truncate requires the whole body; degraded to no-op delay",
                );
            }
            let keep = usize::try_from(*bytes).unwrap_or(usize::MAX);
            if keep >= meta.body_len {
                return PlannedAction::refused(
                    "truncate.bytes must be smaller than the message body",
                );
            }

            let mut plan = PlannedAction::forwarded();
            plan.truncate_to = Some(keep);
            plan
        }
    }
}

fn plan_error_response(
    mode: ChaosMode,
    meta: &MessageMeta<'_>,
    severity: &str,
    sql_state: &str,
    message: &str,
) -> PlannedAction {
    if meta.txn_status == TxnStatus::Failed {
        return PlannedAction::refused(
            "injecting an error inside a failed transaction is meaningless",
        );
    }
    if meta.streamed {
        return PlannedAction::degraded(
            Duration::ZERO,
            "error_response needs the whole frame; degraded to no-op delay",
        );
    }
    if mode == ChaosMode::Raw {
        // Raw deliberately does not suppress: the client sees the fake error
        // and the real result, which is itself the fault under test.
        let mut plan = PlannedAction::forwarded();
        plan.to_client
            .push(encoded_frame(b'E', severity, sql_state, message));
        plan.synthesized.push("E".to_owned());
        return plan;
    }

    if meta.direction != Direction::FrontendToBackend || !matches!(meta.phase, Phase::Query) {
        return PlannedAction::refused("safe error_response is only valid for a frontend query");
    }

    let mut plan = PlannedAction::forwarded();
    plan.to_client
        .push(encoded_frame(b'E', severity, sql_state, message));
    plan.to_client
        .push(Frame::owned(b'Z', vec![ready_status(meta.txn_status)]));
    plan.suppress = true;
    plan.synthesized.push("E".to_owned());
    plan.synthesized.push("Z".to_owned());
    plan
}

fn plan_drop(mode: ChaosMode, meta: &MessageMeta<'_>) -> PlannedAction {
    if mode == ChaosMode::Raw {
        return PlannedAction::injected();
    }

    match (meta.direction, meta.message_type) {
        (Direction::FrontendToBackend, b'Q' | b'P') if matches!(meta.phase, Phase::Query) => {
            if meta.txn_status == TxnStatus::Failed {
                return PlannedAction::refused(
                    "cannot synthesize a query error inside a failed transaction",
                );
            }
            let mut plan = PlannedAction::injected();
            plan.to_client.push(encoded_frame(
                b'E',
                "ERROR",
                QUERY_CANCELED,
                "canceling statement due to user request",
            ));
            plan.to_client
                .push(Frame::owned(b'Z', vec![ready_status(meta.txn_status)]));
            plan.synthesized.push("E".to_owned());
            plan.synthesized.push("Z".to_owned());
            plan
        }
        // Dropping these hides a failure or desynchronises the session.
        (Direction::BackendToFrontend, b'Z' | b'E' | b'C') => {
            PlannedAction::refused("dropping this message desynchronises the session")
        }
        (Direction::FrontendToBackend, _) => PlannedAction::refused(
            "safe mode only rewrites a dropped frontend query; other frontend drops desynchronise",
        ),
        (Direction::BackendToFrontend, _) => PlannedAction::injected(),
    }
}

fn ready_status(txn: TxnStatus) -> u8 {
    match txn {
        TxnStatus::Idle => b'I',
        TxnStatus::InTransaction | TxnStatus::Failed => b'E',
    }
}

fn decode_payload(text: Option<&str>, hex: Option<&str>) -> Option<Vec<u8>> {
    match (text, hex) {
        (Some(text), None) => Some(text.as_bytes().to_vec()),
        (None, Some(hex)) if hex.len() % 2 == 0 => {
            let mut out = Vec::with_capacity(hex.len() / 2);
            let bytes = hex.as_bytes();
            for pair in bytes.chunks_exact(2) {
                let high = (pair[0] as char).to_digit(16)?;
                let low = (pair[1] as char).to_digit(16)?;
                out.push(u8::try_from(high * 16 + low).ok()?);
            }
            Some(out)
        }
        _ => None,
    }
}

fn encoded_frame(type_byte: u8, severity: &str, sql_state: &str, message: &str) -> Frame {
    let mut body = Vec::with_capacity(24 + message.len());
    body.push(b'S');
    body.extend_from_slice(severity.as_bytes());
    body.push(0);
    body.push(b'V');
    body.extend_from_slice(severity.as_bytes());
    body.push(0);
    body.push(b'C');
    body.extend_from_slice(sql_state.as_bytes());
    body.push(0);
    body.push(b'M');
    body.extend_from_slice(message.as_bytes());
    body.push(0);
    body.push(0);
    Frame::owned(type_byte, body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::relay::classification::Phase;

    fn meta(direction: Direction, type_byte: u8, phase: Phase) -> MessageMeta<'static> {
        MessageMeta {
            direction,
            phase,
            message_type: type_byte,
            user: Some("alice"),
            database: Some("appdb"),
            application_name: Some("psql"),
            query_text: None,
            txn_status: TxnStatus::Idle,
            body_len: 32,
            streamed: false,
        }
    }

    fn error() -> ActionSpec {
        ActionSpec::ErrorResponse {
            severity: "ERROR".to_owned(),
            sql_state: "40001".to_owned(),
            message: "serialization failure".to_owned(),
        }
    }

    #[test]
    fn safe_drop_of_a_query_synthesizes_error_and_ready_without_forwarding() {
        let plan = plan_action(
            ChaosMode::Safe,
            &ActionSpec::Drop,
            &meta(Direction::FrontendToBackend, b'Q', Phase::Query),
            0.5,
        );

        assert!(!plan.forward);
        assert!(!plan.suppress);
        assert_eq!(plan.to_client.len(), 2);
        assert_eq!(plan.to_client[0].header.type_byte, b'E');
        assert_eq!(plan.to_client[1].header.type_byte, b'Z');
        assert_eq!(plan.synthesized, vec!["E", "Z"]);
        assert_eq!(plan.result, DecisionResult::Injected);
    }

    #[test]
    fn raw_drop_does_not_forward_and_does_not_synthesize() {
        let plan = plan_action(
            ChaosMode::Raw,
            &ActionSpec::Drop,
            &meta(Direction::FrontendToBackend, b'Q', Phase::Query),
            0.5,
        );

        assert!(!plan.forward);
        assert!(plan.to_client.is_empty());
    }

    #[test]
    fn dropping_ready_or_error_is_refused_in_safe_mode() {
        for type_byte in [b'Z', b'E', b'C'] {
            let plan = plan_action(
                ChaosMode::Safe,
                &ActionSpec::Drop,
                &meta(Direction::BackendToFrontend, type_byte, Phase::Query),
                0.5,
            );
            assert_eq!(plan.result, DecisionResult::Refused, "{type_byte}");
            assert!(!plan.forward);
        }
    }

    #[test]
    fn dropping_a_data_row_is_allowed_in_safe_mode() {
        let plan = plan_action(
            ChaosMode::Safe,
            &ActionSpec::Drop,
            &meta(Direction::BackendToFrontend, b'D', Phase::Query),
            0.5,
        );
        assert_eq!(plan.result, DecisionResult::Injected);
        assert!(!plan.forward);
    }

    #[test]
    fn safe_error_response_forwards_suppresses_and_synthesizes_ready() {
        let plan = plan_action(
            ChaosMode::Safe,
            &error(),
            &meta(Direction::FrontendToBackend, b'Q', Phase::Query),
            0.5,
        );

        assert!(plan.forward);
        assert!(plan.suppress);
        assert_eq!(plan.to_client.len(), 2);
        assert_eq!(plan.to_client[0].header.type_byte, b'E');
        assert_eq!(plan.to_client[1].header.type_byte, b'Z');
        assert_eq!(plan.to_client[1].body_slice(), b"I");
    }

    #[test]
    fn ready_status_follows_the_transaction_state() {
        let mut message = meta(Direction::FrontendToBackend, b'Q', Phase::Query);
        message.txn_status = TxnStatus::InTransaction;
        let plan = plan_action(ChaosMode::Safe, &error(), &message, 0.5);
        assert_eq!(plan.to_client[1].body_slice(), b"E");

        message.txn_status = TxnStatus::Idle;
        let plan = plan_action(ChaosMode::Safe, &error(), &message, 0.5);
        assert_eq!(plan.to_client[1].body_slice(), b"I");
    }

    #[test]
    fn error_injection_in_a_failed_transaction_is_refused() {
        let mut message = meta(Direction::FrontendToBackend, b'Q', Phase::Query);
        message.txn_status = TxnStatus::Failed;

        let plan = plan_action(ChaosMode::Safe, &error(), &message, 0.5);
        assert_eq!(plan.result, DecisionResult::Refused);
    }

    #[test]
    fn safe_duplicate_is_limited_to_async_types() {
        let query = plan_action(
            ChaosMode::Safe,
            &ActionSpec::Duplicate { times: 1 },
            &meta(Direction::FrontendToBackend, b'Q', Phase::Query),
            0.5,
        );
        assert_eq!(query.result, DecisionResult::Refused);

        let notice = plan_action(
            ChaosMode::Safe,
            &ActionSpec::Duplicate { times: 1 },
            &meta(Direction::BackendToFrontend, b'N', Phase::Query),
            0.5,
        );
        assert_eq!(notice.result, DecisionResult::Injected);
        assert_eq!(notice.copies, 2);
    }

    #[test]
    fn truncate_is_refused_in_safe_mode_and_applied_in_raw_mode() {
        let safe = plan_action(
            ChaosMode::Safe,
            &ActionSpec::Truncate { bytes: 4 },
            &meta(Direction::BackendToFrontend, b'D', Phase::Query),
            0.5,
        );
        assert_eq!(safe.result, DecisionResult::Refused);

        let raw = plan_action(
            ChaosMode::Raw,
            &ActionSpec::Truncate { bytes: 4 },
            &meta(Direction::BackendToFrontend, b'D', Phase::Query),
            0.5,
        );
        assert_eq!(raw.result, DecisionResult::Injected);
        assert_eq!(raw.truncate_to, Some(4));
        assert!(raw.forward);
    }

    #[test]
    fn replace_swaps_the_body_and_does_not_forward_the_original() {
        let plan = plan_action(
            ChaosMode::Safe,
            &ActionSpec::Replace {
                payload_text: Some("select 99".to_owned()),
                payload_hex: None,
            },
            &meta(Direction::FrontendToBackend, b'Q', Phase::Query),
            0.5,
        );

        assert!(!plan.forward);
        assert_eq!(plan.to_target.len(), 1);
        assert_eq!(plan.to_target[0].body_slice(), b"select 99");
    }

    #[test]
    fn streamed_body_actions_degrade_to_delay() {
        let mut message = meta(Direction::BackendToFrontend, b'D', Phase::Query);
        message.streamed = true;

        let plan = plan_action(
            ChaosMode::Raw,
            &ActionSpec::Replace {
                payload_text: Some("x".to_owned()),
                payload_hex: None,
            },
            &message,
            0.5,
        );
        assert_eq!(plan.result, DecisionResult::Degraded);
        assert!(plan.forward);
        assert_eq!(plan.delay, Some(Duration::ZERO));
    }

    #[test]
    fn delay_jitter_is_deterministic_from_the_draw() {
        let action = ActionSpec::Delay {
            delay_ms: 100,
            jitter_ms: 50,
        };
        let message = meta(Direction::FrontendToBackend, b'Q', Phase::Query);

        let zero = plan_action(ChaosMode::Safe, &action, &message, 0.0);
        let half = plan_action(ChaosMode::Safe, &action, &message, 0.5);
        let full = plan_action(ChaosMode::Safe, &action, &message, 0.999);

        assert_eq!(zero.delay, Some(Duration::from_millis(100)));
        assert_eq!(half.delay, Some(Duration::from_millis(125)));
        assert_eq!(full.delay, Some(Duration::from_millis(149)));
    }

    #[test]
    fn terminate_can_send_an_error_first() {
        let plan = plan_action(
            ChaosMode::Safe,
            &ActionSpec::Terminate {
                send_error_first: true,
            },
            &meta(Direction::BackendToFrontend, b'C', Phase::Query),
            0.5,
        );

        assert!(plan.terminate);
        assert!(!plan.forward);
        assert_eq!(plan.to_client[0].header.type_byte, b'E');
    }

    #[test]
    fn notice_is_emitted_to_the_client_and_the_original_is_forwarded() {
        let plan = plan_action(
            ChaosMode::Safe,
            &ActionSpec::Notice {
                severity: "NOTICE".to_owned(),
                sql_state: "01000".to_owned(),
                message: "hi".to_owned(),
            },
            &meta(Direction::BackendToFrontend, b'C', Phase::Query),
            0.5,
        );

        assert!(plan.forward);
        assert_eq!(plan.to_client[0].header.type_byte, b'N');
        assert_eq!(plan.synthesized, vec!["N"]);
    }
}
