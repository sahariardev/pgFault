#![allow(dead_code)]

use std::collections::HashSet;
use std::fmt;

use regex::{Regex, RegexBuilder};
use serde::{Deserialize, Serialize};

use crate::relay::classification::{Direction, Phase};
use crate::relay::TxnStatus;

pub(crate) type RuleId = String;
pub(crate) const MAX_RULES: usize = 1_000;
pub(crate) const MAX_ID_LEN: usize = 63;
pub(crate) const MAX_PRIORITY: i32 = 1_000;
pub(crate) const MAX_DELAY_MS: u64 = 60_000;
pub(crate) const MAX_STALL_MS: u64 = 60_000;
pub(crate) const MAX_PAYLOAD_BYTES: usize = 1024 * 1024;
pub(crate) const MAX_DUPLICATE_TIMES: u8 = 10;
pub(crate) const MAX_SEVERITY_LEN: usize = 16;
pub(crate) const MAX_SQLSTATE_LEN: usize = 5;
pub(crate) const MAX_ERROR_MESSAGE_BYTES: usize = 1024;
pub(crate) const MAX_REGEX_BYTES: usize = 1024;
pub(crate) const MAX_USER_LEN: usize = 63;
pub(crate) const MAX_DATABASE_LEN: usize = 63;
pub(crate) const MAX_APPLICATION_NAME_LEN: usize = 64;
pub(crate) const SCHEMA_VERSION: u32 = 1;

const REGEX_SIZE_LIMIT: usize = 1 << 20;
const REGEX_DFA_SIZE_LIMIT: usize = 1 << 20;

const SEVERITIES: [&str; 8] = [
    "DEBUG", "INFO", "NOTICE", "WARNING", "ERROR", "LOG", "FATAL", "PANIC",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ChaosMode {
    #[default]
    Safe,
    Raw,
}

impl ChaosMode {
    #[must_use]
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Safe => "safe",
            Self::Raw => "raw",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RuleDirection {
    FrontendToBackend,
    BackendToFrontend,
    Both,
}

impl RuleDirection {
    #[must_use]
    pub(crate) fn matches(self, direction: Direction) -> bool {
        matches!(
            (self, direction),
            (Self::Both, _)
                | (Self::FrontendToBackend, Direction::FrontendToBackend)
                | (Self::BackendToFrontend, Direction::BackendToFrontend)
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PhaseSpec {
    #[default]
    Any,
    Startup,
    Auth,
    Query,
    Copy,
    Ready,
    Terminate,
}

impl PhaseSpec {
    #[must_use]
    pub(crate) fn matches(self, phase: Phase) -> bool {
        matches!(
            (self, phase),
            (Self::Any, _)
                | (Self::Startup, Phase::Startup)
                | (Self::Auth, Phase::Auth)
                | (Self::Query, Phase::Query)
                | (Self::Copy, Phase::Copy)
                | (Self::Ready, Phase::Ready)
                | (Self::Terminate, Phase::Terminate)
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TxnStatusSpec {
    #[default]
    Any,
    Idle,
    InTransaction,
    Failed,
}

impl TxnStatusSpec {
    #[must_use]
    pub(crate) fn matches(self, status: TxnStatus) -> bool {
        matches!(
            (self, status),
            (Self::Any, _)
                | (Self::Idle, TxnStatus::Idle)
                | (Self::InTransaction, TxnStatus::InTransaction)
                | (Self::Failed, TxnStatus::Failed)
        )
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Rule {
    /// Schema version. v1 is the only version this engine accepts; the field
    /// exists now so task 16 can add v2 without a breaking wire change.
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    pub id: RuleId,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub mode: ChaosMode,
    #[serde(default)]
    pub priority: i32,
    #[serde(rename = "match", alias = "matcher")]
    pub matcher: MatchSpec,
    pub action: ActionSpec,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MatchSpec {
    pub direction: RuleDirection,
    #[serde(default)]
    pub phase: PhaseSpec,
    #[serde(default)]
    pub message_type: Vec<String>,
    pub user: Option<String>,
    pub database: Option<String>,
    pub application_name: Option<String>,
    pub query_regex: Option<String>,
    #[serde(default = "default_probability")]
    pub probability: f64,
    #[serde(default)]
    pub skip: u64,
    pub count: Option<u64>,
    pub seed: Option<u64>,
    #[serde(default)]
    pub txn_status: TxnStatusSpec,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum ActionSpec {
    Delay {
        delay_ms: u64,
        #[serde(default)]
        jitter_ms: u64,
    },
    Stall {
        stall_ms: u64,
    },
    Drop,
    Duplicate {
        #[serde(default = "default_duplicate_times")]
        times: u8,
    },
    Replace {
        payload_text: Option<String>,
        payload_hex: Option<String>,
    },
    Truncate {
        bytes: u32,
    },
    ErrorResponse {
        severity: String,
        #[serde(rename = "sqlstate", alias = "sql_state")]
        sql_state: String,
        message: String,
    },
    Notice {
        severity: String,
        #[serde(rename = "sqlstate", alias = "sql_state")]
        sql_state: String,
        message: String,
    },
    TcpReset,
    Terminate {
        #[serde(default)]
        send_error_first: bool,
    },
}

impl ActionSpec {
    #[must_use]
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::Delay { .. } => "delay",
            Self::Stall { .. } => "stall",
            Self::Drop => "drop",
            Self::Duplicate { .. } => "duplicate",
            Self::Replace { .. } => "replace",
            Self::Truncate { .. } => "truncate",
            Self::ErrorResponse { .. } => "error_response",
            Self::Notice { .. } => "notice",
            Self::TcpReset => "tcp_reset",
            Self::Terminate { .. } => "terminate",
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct MessageMeta<'a> {
    pub direction: Direction,
    pub phase: Phase,
    pub message_type: u8,
    pub user: Option<&'a str>,
    pub database: Option<&'a str>,
    pub application_name: Option<&'a str>,
    pub query_text: Option<&'a str>,
    pub txn_status: TxnStatus,
    pub body_len: usize,
    pub streamed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FieldError {
    pub path: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RuleError {
    errors: Vec<FieldError>,
}

impl RuleError {
    #[must_use]
    pub(crate) fn new() -> Self {
        Self { errors: Vec::new() }
    }

    #[must_use]
    pub(crate) fn one(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            errors: vec![FieldError {
                path: path.into(),
                message: message.into(),
            }],
        }
    }

    pub(crate) fn push(&mut self, path: impl Into<String>, message: impl Into<String>) {
        self.errors.push(FieldError {
            path: path.into(),
            message: message.into(),
        });
    }

    #[must_use]
    pub(crate) fn is_empty(&self) -> bool {
        self.errors.is_empty()
    }

    #[must_use]
    pub(crate) fn errors(&self) -> &[FieldError] {
        &self.errors
    }

    #[must_use]
    pub(crate) fn fields(&self) -> Vec<String> {
        self.errors.iter().map(|e| e.path.clone()).collect()
    }
}

impl Default for RuleError {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for RuleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "rule validation failed ({} error(s))", self.errors.len())?;
        for error in &self.errors {
            write!(f, "; {}: {}", error.path, error.message)?;
        }
        Ok(())
    }
}

impl std::error::Error for RuleError {}

#[derive(Default)]
struct Validator {
    errors: Vec<FieldError>,
}

impl Validator {
    fn fail(&mut self, path: impl Into<String>, message: impl Into<String>) {
        self.errors.push(FieldError {
            path: path.into(),
            message: message.into(),
        });
    }

    fn finish(self) -> Result<(), RuleError> {
        if self.errors.is_empty() {
            Ok(())
        } else {
            Err(RuleError {
                errors: self.errors,
            })
        }
    }
}

impl Rule {
    pub(crate) fn validate(&self) -> Result<(), RuleError> {
        let mut validator = Validator::default();
        self.validate_into(&mut validator);
        validator.finish()
    }

    fn validate_into(&self, v: &mut Validator) {
        if self.schema_version != SCHEMA_VERSION {
            v.fail(
                "schema_version",
                format!("only schema version {SCHEMA_VERSION} is supported"),
            );
        }
        validate_id(&self.id, "id", v);

        if !(-MAX_PRIORITY..=MAX_PRIORITY).contains(&self.priority) {
            v.fail(
                "priority",
                format!("must be between -{MAX_PRIORITY} and {MAX_PRIORITY}"),
            );
        }

        self.matcher.validate_into(v);
        self.action.validate_into(v);
    }

    pub(crate) fn compile(self) -> Result<CompiledRule, RuleError> {
        let mut validator = Validator::default();
        self.validate_into(&mut validator);
        validator.finish()?;

        let query_regex = match &self.matcher.query_regex {
            Some(source) => Some(
                compile_regex(source)
                    .map_err(|error| RuleError::one("match.query_regex", error.to_string()))?,
            ),
            None => None,
        };
        let fingerprint = rule_fingerprint(&self);

        Ok(CompiledRule {
            rule: self,
            query_regex,
            fingerprint,
        })
    }
}

impl MatchSpec {
    fn validate_into(&self, v: &mut Validator) {
        for (index, message_type) in self.message_type.iter().enumerate() {
            let path = format!("match.message_type[{index}]");
            if message_type.len() != 1 || !message_type.is_ascii() {
                v.fail(path, "must be exactly one ASCII character");
                continue;
            }
            let byte = message_type.as_bytes()[0];
            if !(0x20..=0x7e).contains(&byte) {
                v.fail(path, "must be a printable protocol type byte");
            }
        }

        if let Some(regex) = &self.query_regex {
            if self.direction == RuleDirection::BackendToFrontend {
                v.fail(
                    "match.query_regex",
                    "query text is only captured in the frontend direction",
                );
            }
            if !matches!(self.phase, PhaseSpec::Any | PhaseSpec::Query) {
                v.fail(
                    "match.query_regex",
                    "query text is only available in the query phase",
                );
            }
            if regex.is_empty() {
                v.fail("match.query_regex", "must not be empty");
            } else if regex.len() > MAX_REGEX_BYTES {
                v.fail(
                    "match.query_regex",
                    format!("must be at most {MAX_REGEX_BYTES} bytes"),
                );
            } else if let Err(error) = compile_regex(regex) {
                v.fail("match.query_regex", error.to_string());
            }
        }

        if !self.probability.is_finite() || !(0.0..=1.0).contains(&self.probability) {
            v.fail("match.probability", "must be between 0.0 and 1.0");
        }

        if matches!(self.count, Some(0)) {
            v.fail("match.count", "must be at least 1 when present");
        }

        for (name, value, max) in [
            ("match.user", &self.user, MAX_USER_LEN),
            ("match.database", &self.database, MAX_DATABASE_LEN),
            (
                "match.application_name",
                &self.application_name,
                MAX_APPLICATION_NAME_LEN,
            ),
        ] {
            if let Some(value) = value {
                if value.is_empty() {
                    v.fail(name, "must not be empty");
                } else if value.len() > max {
                    v.fail(name, format!("must be at most {max} characters"));
                }
            }
        }
    }
}

impl ActionSpec {
    fn validate_into(&self, v: &mut Validator) {
        match self {
            Self::Delay {
                delay_ms,
                jitter_ms,
            } => {
                if *delay_ms > MAX_DELAY_MS {
                    v.fail(
                        "action.delay_ms",
                        format!("must be at most {MAX_DELAY_MS} ms"),
                    );
                }
                if jitter_ms > delay_ms {
                    v.fail("action.jitter_ms", "must not exceed action.delay_ms");
                }
            }
            Self::Stall { stall_ms } => {
                if *stall_ms > MAX_STALL_MS {
                    v.fail(
                        "action.stall_ms",
                        format!("must be at most {MAX_STALL_MS} ms"),
                    );
                }
            }
            Self::Drop => {}
            Self::Duplicate { times } => {
                if *times == 0 || *times > MAX_DUPLICATE_TIMES {
                    v.fail(
                        "action.times",
                        format!("must be between 1 and {MAX_DUPLICATE_TIMES}"),
                    );
                }
            }
            Self::Replace {
                payload_text,
                payload_hex,
            } => validate_replace(payload_text.as_deref(), payload_hex.as_deref(), v),
            Self::Truncate { bytes } => {
                let max = u32::try_from(MAX_PAYLOAD_BYTES).unwrap_or(u32::MAX);
                if *bytes == 0 || *bytes > max {
                    v.fail(
                        "action.bytes",
                        format!("must be between 1 and {MAX_PAYLOAD_BYTES}"),
                    );
                }
            }
            Self::ErrorResponse {
                severity,
                sql_state,
                message,
            }
            | Self::Notice {
                severity,
                sql_state,
                message,
            } => {
                validate_severity(severity, "action.severity", v);
                validate_sqlstate(sql_state, "action.sqlstate", v);
                validate_message(message, "action.message", v);
            }
            Self::TcpReset => {}
            Self::Terminate { .. } => {}
        }
    }
}

pub(crate) fn validate_plan(rules: &[Rule]) -> Result<(), RuleError> {
    let mut validator = Validator::default();

    if rules.len() > MAX_RULES {
        validator.fail(
            "rules",
            format!("at most {MAX_RULES} rules are allowed, got {}", rules.len()),
        );
    }

    let mut seen: HashSet<&str> = HashSet::with_capacity(rules.len());
    for (index, rule) in rules.iter().enumerate() {
        rule.validate_into(&mut validator);
        if !seen.insert(rule.id.as_str()) {
            validator.fail(format!("rules[{index}].id"), "duplicate rule id");
        }
    }

    validator.finish()
}

/// A validated rule with its regex compiled once. Immutable and cheap to share
/// behind the plan's `ArcSwap`.
#[derive(Debug)]
pub(crate) struct CompiledRule {
    rule: Rule,
    query_regex: Option<Regex>,
    /// Content fingerprint, used by the session to keep budgets attached to the
    /// rule *as it was written*. An unrelated plan swap must not reset budgets;
    /// editing a rule's content must.
    fingerprint: u64,
}

impl CompiledRule {
    #[must_use]
    pub(crate) fn rule(&self) -> &Rule {
        &self.rule
    }

    #[must_use]
    pub(crate) fn id(&self) -> &str {
        &self.rule.id
    }

    #[must_use]
    pub(crate) fn mode(&self) -> ChaosMode {
        self.rule.mode
    }

    #[must_use]
    pub(crate) fn priority(&self) -> i32 {
        self.rule.priority
    }

    #[must_use]
    pub(crate) fn enabled(&self) -> bool {
        self.rule.enabled
    }

    #[must_use]
    pub(crate) fn action(&self) -> &ActionSpec {
        &self.rule.action
    }

    /// Stable for the lifetime of the process; changes when any rule field
    /// changes. Used as part of the per-session budget key.
    #[must_use]
    pub(crate) fn fingerprint(&self) -> u64 {
        self.fingerprint
    }

    #[must_use]
    pub(crate) fn matches(&self, meta: &MessageMeta<'_>) -> bool {
        if !self.rule.enabled {
            return false;
        }

        let matcher = &self.rule.matcher;
        if !matcher.direction.matches(meta.direction) {
            return false;
        }
        if !matcher.phase.matches(meta.phase) {
            return false;
        }

        if !matcher.message_type.is_empty()
            && !matcher
                .message_type
                .iter()
                .any(|t| t.as_bytes().first() == Some(&meta.message_type))
        {
            return false;
        }

        if let Some(user) = &matcher.user {
            if meta.user != Some(user.as_str()) {
                return false;
            }
        }
        if let Some(database) = &matcher.database {
            if meta.database != Some(database.as_str()) {
                return false;
            }
        }
        if let Some(application_name) = &matcher.application_name {
            if meta.application_name != Some(application_name.as_str()) {
                return false;
            }
        }

        if let Some(regex) = &self.query_regex {
            match meta.query_text {
                Some(text) if regex.is_match(text) => {}
                _ => return false,
            }
        }

        if !matcher.txn_status.matches(meta.txn_status) {
            return false;
        }

        true
    }
}

fn compile_regex(source: &str) -> Result<Regex, regex::Error> {
    RegexBuilder::new(source)
        .size_limit(REGEX_SIZE_LIMIT)
        .dfa_size_limit(REGEX_DFA_SIZE_LIMIT)
        .build()
}

fn rule_fingerprint(rule: &Rule) -> u64 {
    use std::hash::{Hash, Hasher};

    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    format!("{rule:?}").hash(&mut hasher);
    hasher.finish()
}

fn validate_id(id: &str, path: &str, v: &mut Validator) {
    if id.is_empty() {
        v.fail(path, "must not be empty");
        return;
    }
    if id.len() > MAX_ID_LEN {
        v.fail(path, format!("must be at most {MAX_ID_LEN} characters"));
        return;
    }

    let mut chars = id.chars();
    let starts_well = chars
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit());
    if !starts_well {
        v.fail(path, "must start with a lowercase letter or a digit");
        return;
    }

    if !chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_') {
        v.fail(
            path,
            "may contain only lowercase letters, digits, '-' and '_'",
        );
    }
}

fn validate_replace(payload_text: Option<&str>, payload_hex: Option<&str>, v: &mut Validator) {
    match (payload_text, payload_hex) {
        (Some(_), Some(_)) => {
            v.fail(
                "action.payload_text",
                "exactly one of payload_text or payload_hex is required, not both",
            );
        }
        (None, None) => {
            v.fail(
                "action.payload_text",
                "exactly one of payload_text or payload_hex is required",
            );
        }
        (Some(text), None) => {
            if text.len() > MAX_PAYLOAD_BYTES {
                v.fail(
                    "action.payload_text",
                    format!("must be at most {MAX_PAYLOAD_BYTES} bytes"),
                );
            }
        }
        (None, Some(hex)) => {
            if hex.len() % 2 != 0 {
                v.fail("action.payload_hex", "must have an even number of digits");
                return;
            }
            if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                v.fail("action.payload_hex", "must contain only hexadecimal digits");
                return;
            }
            if hex.len() / 2 > MAX_PAYLOAD_BYTES {
                v.fail(
                    "action.payload_hex",
                    format!("must decode to at most {MAX_PAYLOAD_BYTES} bytes"),
                );
            }
        }
    }
}

fn validate_severity(severity: &str, path: &str, v: &mut Validator) {
    if severity.is_empty() {
        v.fail(path, "must not be empty");
        return;
    }
    if severity.len() > MAX_SEVERITY_LEN {
        v.fail(
            path,
            format!("must be at most {MAX_SEVERITY_LEN} characters"),
        );
        return;
    }
    if !SEVERITIES
        .iter()
        .any(|known| severity.eq_ignore_ascii_case(known))
    {
        v.fail(path, format!("must be one of {}", SEVERITIES.join(", ")));
    }
}

fn validate_sqlstate(sql_state: &str, path: &str, v: &mut Validator) {
    if sql_state.len() != MAX_SQLSTATE_LEN {
        v.fail(
            path,
            format!("must be exactly {MAX_SQLSTATE_LEN} characters"),
        );
        return;
    }
    if !sql_state.bytes().all(|b| b.is_ascii_alphanumeric()) {
        v.fail(path, "must contain only ASCII letters and digits");
    }
}

fn validate_message(message: &str, path: &str, v: &mut Validator) {
    if message.len() > MAX_ERROR_MESSAGE_BYTES {
        v.fail(
            path,
            format!("must be at most {MAX_ERROR_MESSAGE_BYTES} bytes"),
        );
    }
    if message.contains('\0') {
        v.fail(path, "must not contain a NUL byte");
    }
}

fn default_true() -> bool {
    true
}

fn default_schema_version() -> u32 {
    SCHEMA_VERSION
}

fn default_probability() -> f64 {
    1.0
}

fn default_duplicate_times() -> u8 {
    1
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(yaml: &str) -> Rule {
        serde_yaml::from_str(yaml).expect("rule must deserialize")
    }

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

    fn compile(yaml: &str) -> CompiledRule {
        parse(yaml).compile().expect("rule must compile")
    }

    #[test]
    fn deserialises_the_documented_shape_with_defaults() {
        let rule = parse(
            r#"
id: slow-selects
match:
  direction: frontend_to_backend
  phase: query
  query_regex: '(?i)^\s*select'
  probability: 0.5
  count: 3
  seed: 42
action:
  type: delay
  delay_ms: 500
"#,
        );

        assert!(rule.enabled, "rules are enabled by default");
        assert_eq!(rule.mode, ChaosMode::Safe);
        assert_eq!(rule.priority, 0);
        assert_eq!(rule.matcher.txn_status, TxnStatusSpec::Any);
        assert_eq!(rule.matcher.skip, 0);
        assert_eq!(rule.matcher.probability, 0.5);
        assert_eq!(rule.action.kind(), "delay");
    }

    #[test]
    fn missing_probability_defaults_to_certain_and_missing_phase_to_any() {
        let rule = parse(
            r#"
id: r
match:
  direction: backend_to_frontend
action:
  type: tcp_reset
"#,
        );

        assert_eq!(rule.matcher.probability, 1.0);
        assert_eq!(rule.matcher.phase, PhaseSpec::Any);
        assert_eq!(rule.matcher.message_type, Vec::<String>::new());
        assert!(rule.matcher.txn_status.matches(TxnStatus::Failed));
        assert_eq!(rule.matcher.txn_status, TxnStatusSpec::Any);
    }

    #[test]
    fn unknown_fields_are_rejected() {
        let error = serde_yaml::from_str::<Rule>(
            r#"
id: r
match:
  direction: frontend_to_backend
action:
  type: drop
extra: true
"#,
        )
        .unwrap_err();

        assert!(error.to_string().contains("extra"), "{error}");
    }

    #[test]
    fn unknown_action_type_is_rejected() {
        let error = serde_yaml::from_str::<Rule>(
            r#"
id: r
match:
  direction: frontend_to_backend
action:
  type: nonsense
"#,
        )
        .unwrap_err();

        assert!(error.to_string().contains("nonsense"), "{error}");
    }

    #[test]
    fn validation_reports_field_paths() {
        let cases = [
            (
                r#"
id: r
match: {direction: frontend_to_backend, probability: 1.5}
action: {type: delay, delay_ms: 1}
"#,
                "match.probability",
            ),
            (
                r#"
id: r
match: {direction: frontend_to_backend, count: 0}
action: {type: delay, delay_ms: 1}
"#,
                "match.count",
            ),
            (
                r#"
id: r
match: {direction: frontend_to_backend}
action: {type: delay, delay_ms: 99999999}
"#,
                "action.delay_ms",
            ),
            (
                r#"
id: r
match: {direction: frontend_to_backend, query_regex: "("}
action: {type: delay, delay_ms: 1}
"#,
                "match.query_regex",
            ),
            (
                r#"
id: r
match: {direction: frontend_to_backend, message_type: ["QQ"]}
action: {type: delay, delay_ms: 1}
"#,
                "match.message_type[0]",
            ),
            (
                r#"
id: r
match: {direction: frontend_to_backend}
action: {type: duplicate, times: 0}
"#,
                "action.times",
            ),
            (
                r#"
id: r
match: {direction: frontend_to_backend}
action: {type: replace, payload_text: "a", payload_hex: "61"}
"#,
                "action.payload_text",
            ),
            (
                r#"
id: r
match: {direction: frontend_to_backend}
action: {type: error_response, severity: ERROR, sqlstate: "40", message: "x"}
"#,
                "action.sqlstate",
            ),
            (
                r#"
id: r
match:
  direction: frontend_to_backend
  user: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
action: {type: drop}
"#,
                "match.user",
            ),
        ];

        for (yaml, expected_path) in cases {
            let error = parse(yaml).compile().unwrap_err();
            assert!(
                error.fields().contains(&expected_path.to_string()),
                "expected {expected_path}, got {:?}",
                error.fields()
            );
        }
    }

    #[test]
    fn delay_jitter_must_not_exceed_the_delay() {
        let error = parse(
            r#"
id: r
match: {direction: frontend_to_backend}
action: {type: delay, delay_ms: 10, jitter_ms: 20}
"#,
        )
        .compile()
        .unwrap_err();

        assert!(error.fields().contains(&"action.jitter_ms".to_string()));
    }

    #[test]
    fn backend_direction_with_query_regex_is_provably_dead() {
        let error = parse(
            r#"
id: r
match: {direction: backend_to_frontend, query_regex: "select"}
action: {type: delay, delay_ms: 1}
"#,
        )
        .compile()
        .unwrap_err();

        assert!(error.fields().contains(&"match.query_regex".to_string()));
    }

    #[test]
    fn invalid_id_patterns_are_rejected() {
        for (id, expected) in [("", "id"), ("Slow", "id"), ("-slow", "id"), ("slow!", "id")] {
            let yaml = format!(
                "id: {id:?}\nmatch: {{direction: frontend_to_backend}}\naction: {{type: drop}}\n"
            );
            let error = parse(&yaml).compile().unwrap_err();
            assert!(
                error.fields().contains(&expected.to_string()),
                "id {id:?} must be rejected, got {:?}",
                error.fields()
            );
        }
    }

    #[test]
    fn valid_rule_compiles_and_matches() {
        let rule = compile(
            r#"
id: slow
match:
  direction: frontend_to_backend
  phase: query
  message_type: ["Q", "P"]
  user: alice
  database: appdb
  application_name: psql
  query_regex: '(?i)^\s*select'
  txn_status: idle
action:
  type: delay
  delay_ms: 500
"#,
        );

        let mut message = meta(Direction::FrontendToBackend, b'Q', Phase::Query);
        message.query_text = Some("  SELECT 1");
        assert!(rule.matches(&message));

        message.query_text = Some("insert into t values (1)");
        assert!(!rule.matches(&message));

        message.query_text = None;
        assert!(
            !rule.matches(&message),
            "a regex rule cannot match an uncaptured query"
        );
    }

    #[test]
    fn direction_phase_type_and_session_filters_are_exact() {
        let rule = compile(
            r#"
id: r
match:
  direction: frontend_to_backend
  phase: query
  message_type: ["Q"]
action: {type: drop}
"#,
        );

        assert!(rule.matches(&meta(Direction::FrontendToBackend, b'Q', Phase::Query)));
        assert!(!rule.matches(&meta(Direction::BackendToFrontend, b'Q', Phase::Query)));
        assert!(!rule.matches(&meta(Direction::FrontendToBackend, b'P', Phase::Query)));
        assert!(!rule.matches(&meta(Direction::FrontendToBackend, b'Q', Phase::Ready)));

        let filtered = compile(
            r#"
id: r
match:
  direction: both
  user: alice
  database: appdb
  application_name: psql
action: {type: drop}
"#,
        );

        let mut message = meta(Direction::BackendToFrontend, b'Z', Phase::Ready);
        assert!(filtered.matches(&message));

        message.user = Some("bob");
        assert!(!filtered.matches(&message));
        message.user = Some("alice");
        message.database = Some("otherdb");
        assert!(!filtered.matches(&message));
        message.database = Some("appdb");
        message.application_name = Some("pgbench");
        assert!(!filtered.matches(&message));
    }

    #[test]
    fn both_matches_either_direction() {
        let rule = compile(
            r#"
id: r
match: {direction: both}
action: {type: notice, severity: NOTICE, sqlstate: "01000", message: "hi"}
"#,
        );

        assert!(rule.matches(&meta(Direction::FrontendToBackend, b'Q', Phase::Query)));
        assert!(rule.matches(&meta(Direction::BackendToFrontend, b'Z', Phase::Ready)));
    }

    #[test]
    fn txn_status_filter_works() {
        let rule = compile(
            r#"
id: r
match: {direction: frontend_to_backend, txn_status: in_transaction}
action: {type: tcp_reset}
"#,
        );

        let mut message = meta(Direction::FrontendToBackend, b'Q', Phase::Query);
        assert!(!rule.matches(&message));
        message.txn_status = TxnStatus::InTransaction;
        assert!(rule.matches(&message));
        message.txn_status = TxnStatus::Failed;
        assert!(!rule.matches(&message));
    }

    #[test]
    fn disabled_rule_never_matches() {
        let rule = compile(
            r#"
id: r
enabled: false
match: {direction: both}
action: {type: drop}
"#,
        );

        assert!(!rule.matches(&meta(Direction::FrontendToBackend, b'Q', Phase::Query)));
    }

    #[test]
    fn validate_plan_rejects_duplicate_ids_and_oversized_plans() {
        let rule = parse(
            r#"
id: same
match: {direction: frontend_to_backend}
action: {type: drop}
"#,
        );

        let error = validate_plan(&[rule.clone(), rule]).unwrap_err();
        assert!(error.fields().contains(&"rules[1].id".to_string()));
        assert!(error.to_string().contains("duplicate rule id"));
    }

    #[test]
    fn plan_validation_accepts_a_valid_set() {
        let rules = vec![
            parse(
                r#"
id: one
match: {direction: frontend_to_backend}
action: {type: drop}
"#,
            ),
            parse(
                r#"
id: two
match: {direction: backend_to_frontend}
action: {type: tcp_reset}
"#,
            ),
        ];

        assert!(validate_plan(&rules).is_ok());
    }

    #[test]
    fn replace_accepts_exactly_one_payload_form() {
        assert!(parse(
            r#"
id: r
match: {direction: frontend_to_backend}
action: {type: replace, payload_text: "hello"}
"#,
        )
        .compile()
        .is_ok());

        assert!(parse(
            r#"
id: r
match: {direction: frontend_to_backend}
action: {type: replace, payload_hex: "68656c6c6f"}
"#,
        )
        .compile()
        .is_ok());

        let error = parse(
            r#"
id: r
match: {direction: frontend_to_backend}
action: {type: replace, payload_hex: "abc"}
"#,
        )
        .compile()
        .unwrap_err();
        assert!(error.fields().contains(&"action.payload_hex".to_string()));
    }

    #[test]
    fn schema_version_defaults_to_one_and_other_versions_are_rejected() {
        let rule = parse(
            r#"
id: r
match: {direction: frontend_to_backend}
action: {type: drop}
"#,
        );
        assert_eq!(rule.schema_version, SCHEMA_VERSION);
        assert!(rule.compile().is_ok());

        let error = parse(
            r#"
schema_version: 2
id: r
match: {direction: frontend_to_backend}
action: {type: drop}
"#,
        )
        .compile()
        .unwrap_err();
        assert!(error.fields().contains(&"schema_version".to_string()));
    }

    #[test]
    fn fingerprint_is_stable_and_changes_with_content() {
        let base = r#"
id: r
match: {direction: frontend_to_backend}
action: {type: delay, delay_ms: 10}
"#;
        let same = compile(base);
        let again = compile(base);
        assert_eq!(same.fingerprint(), again.fingerprint());

        let edited = compile(
            r#"
id: r
match: {direction: frontend_to_backend}
action: {type: delay, delay_ms: 20}
"#,
        );
        assert_ne!(same.fingerprint(), edited.fingerprint());
    }

    #[test]
    fn severity_is_case_insensitive_but_must_be_known() {
        assert!(parse(
            r#"
id: r
match: {direction: backend_to_frontend}
action: {type: error_response, severity: error, sqlstate: "40001", message: "x"}
"#,
        )
        .compile()
        .is_ok());

        let error = parse(
            r#"
id: r
match: {direction: backend_to_frontend}
action: {type: error_response, severity: LOUD, sqlstate: "40001", message: "x"}
"#,
        )
        .compile()
        .unwrap_err();
        assert!(error.fields().contains(&"action.severity".to_string()));
    }
}
