//! HTTP control plane (task 8).
//!
//! The API is a thin front end over the chaos engine and the session registry:
//! it validates rules, swaps immutable plans, and reads snapshots. It never
//! touches the data path's sockets or holds a plan lock across I/O.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::rejection::JsonRejection;
use axum::extract::{DefaultBodyLimit, Path, Query, Request, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::json;
use subtle::ConstantTimeEq;

use crate::chaos::action::plan_action;
use crate::chaos::decision_log::DecisionEntry;
use crate::chaos::engine::ChaosEngine;
use crate::chaos::plan::Plan;
use crate::chaos::rule::{MessageMeta, Rule, RuleError};
use crate::chaos::session::SessionState;
use crate::proxy::auth::credentials::CredentialStore;
use crate::proxy::config::Config;
use crate::relay::classification::{Direction, Phase};
use crate::relay::{SessionFilters, TxnStatus};
use crate::session::SessionRegistry;

#[derive(Default)]
struct ApiMetrics {
    requests: AtomicU64,
    auth_failures: AtomicU64,
    rate_limited: AtomicU64,
}

struct RateBucket {
    window: Instant,
    used: u32,
}

impl RateBucket {
    fn new() -> Self {
        Self {
            window: Instant::now(),
            used: 0,
        }
    }
}

pub(crate) struct ControlState {
    engine: Arc<ChaosEngine>,
    sessions: Arc<SessionRegistry>,
    config: Arc<Config>,
    credentials: Arc<CredentialStore>,
    token: Option<String>,
    /// Serialises plan mutations; held only for clone + validate + store.
    write: Mutex<()>,
    rate: Mutex<RateBucket>,
    metrics: ApiMetrics,
}

impl ControlState {
    pub(crate) fn new(
        engine: Arc<ChaosEngine>,
        sessions: Arc<SessionRegistry>,
        config: Arc<Config>,
        credentials: Arc<CredentialStore>,
        token: Option<String>,
    ) -> Arc<Self> {
        Arc::new(Self {
            engine,
            sessions,
            config,
            credentials,
            token,
            write: Mutex::new(()),
            rate: Mutex::new(RateBucket::new()),
            metrics: ApiMetrics::default(),
        })
    }

    fn allow_request(&self) -> bool {
        let limit = self.config.control.rate_limit_per_second;
        if limit == 0 {
            return true;
        }

        let mut bucket = self
            .rate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if bucket.window.elapsed() >= Duration::from_secs(1) {
            bucket.window = Instant::now();
            bucket.used = 0;
        }
        if bucket.used >= limit {
            return false;
        }
        bucket.used = bucket.used.saturating_add(1);
        true
    }
}

/// Start the API listener. Errors are returned to the caller so startup can
/// log them without taking the data plane down.
pub(crate) async fn serve(bind: SocketAddr, state: Arc<ControlState>) -> anyhow::Result<()> {
    let limit = state.config.control.max_body_bytes;
    let app = router(Arc::clone(&state)).layer(DefaultBodyLimit::max(limit));
    let listener = tokio::net::TcpListener::bind(bind).await?;
    tracing::info!(%bind, "control plane listening");
    axum::serve(listener, app).await?;
    Ok(())
}

fn router(state: Arc<ControlState>) -> Router {
    let public = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/version", get(version))
        .route("/metrics", get(metrics));

    let private = Router::new()
        .route("/v1/config", get(get_config))
        .route(
            "/v1/rules",
            get(list_rules).post(create_rule).delete(delete_all_rules),
        )
        .route(
            "/v1/rules/:id",
            get(get_rule).put(replace_rule).delete(delete_rule),
        )
        .route("/v1/rules/:id/enable", post(enable_rule))
        .route("/v1/rules/:id/disable", post(disable_rule))
        .route("/v1/simulate", post(simulate))
        .route("/v1/sessions", get(list_sessions))
        .route("/v1/sessions/:id", get(get_session).delete(kill_session))
        .route("/v1/decisions", get(list_decisions))
        .route("/v1/credentials/reload", post(reload_credentials))
        .route_layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            authorize,
        ));

    public.merge(private).fallback(not_found).with_state(state)
}

async fn authorize(
    State(state): State<Arc<ControlState>>,
    request: Request,
    next: Next,
) -> Response {
    state.metrics.requests.fetch_add(1, Ordering::Relaxed);

    if !state.allow_request() {
        state.metrics.rate_limited.fetch_add(1, Ordering::Relaxed);
        return ApiError::new(
            StatusCode::TOO_MANY_REQUESTS,
            "rate_limited",
            "too many requests",
            "control.rate_limit_per_second was exceeded",
        )
        .into_response();
    }

    let Some(expected) = state.token.as_deref() else {
        state.metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
        return ApiError::new(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "unauthorized",
            "set the bearer token in the configured environment variable",
        )
        .into_response();
    };

    let supplied = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));

    let ok = supplied
        .map(|value| bool::from(value.as_bytes().ct_eq(expected.as_bytes())))
        .unwrap_or(false);

    if !ok {
        state.metrics.auth_failures.fetch_add(1, Ordering::Relaxed);
        return ApiError::new(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "unauthorized",
            "missing or invalid bearer token",
        )
        .into_response();
    }

    next.run(request).await
}

// ---------- public endpoints ----------

async fn healthz() -> &'static str {
    "ok"
}

async fn readyz() -> &'static str {
    "ready"
}

async fn version(State(state): State<Arc<ControlState>>) -> Json<serde_json::Value> {
    Json(json!({
        "name": "pgfault",
        "version": env!("CARGO_PKG_VERSION"),
        "epoch": state.engine.plan_epoch(),
    }))
}

async fn metrics(State(state): State<Arc<ControlState>>) -> Response {
    let snapshot = state.engine.metrics().snapshot();
    let plan = state.engine.plan.load();
    let rules = plan.rules();
    let enabled = rules.iter().filter(|rule| rule.enabled()).count();
    let body = format!(
        "# HELP pgfault_plan_epoch Current immutable plan epoch.\n\
         # TYPE pgfault_plan_epoch gauge\n\
         pgfault_plan_epoch {}\n\
         # HELP pgfault_rules_total Rules in the active plan.\n\
         # TYPE pgfault_rules_total gauge\n\
         pgfault_rules_total {}\n\
         # HELP pgfault_rules_enabled Enabled rules in the active plan.\n\
         # TYPE pgfault_rules_enabled gauge\n\
         pgfault_rules_enabled {}\n\
         # HELP pgfault_sessions_active Live proxy sessions.\n\
         # TYPE pgfault_sessions_active gauge\n\
         pgfault_sessions_active {}\n\
         # TYPE pgfault_chaos_injected_total counter\n\
         pgfault_chaos_injected_total {}\n\
         # TYPE pgfault_chaos_refused_total counter\n\
         pgfault_chaos_refused_total {}\n\
         # TYPE pgfault_chaos_degraded_total counter\n\
         pgfault_chaos_degraded_total {}\n\
         # TYPE pgfault_chaos_suppressed_total counter\n\
         pgfault_chaos_suppressed_total {}\n\
         # TYPE pgfault_chaos_delay_ms_total counter\n\
         pgfault_chaos_delay_ms_total {}\n\
         # TYPE pgfault_api_requests_total counter\n\
         pgfault_api_requests_total {}\n\
         # TYPE pgfault_api_auth_failures_total counter\n\
         pgfault_api_auth_failures_total {}\n\
         # TYPE pgfault_api_rate_limited_total counter\n\
         pgfault_api_rate_limited_total {}\n",
        plan.epoch(),
        rules.len(),
        enabled,
        state.sessions.active(),
        snapshot.injected,
        snapshot.refused,
        snapshot.degraded,
        snapshot.suppressed,
        snapshot.delay_ms,
        state.metrics.requests.load(Ordering::Relaxed),
        state.metrics.auth_failures.load(Ordering::Relaxed),
        state.metrics.rate_limited.load(Ordering::Relaxed),
    );

    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], body).into_response()
}

// ---------- rules ----------

fn current_rules(state: &ControlState) -> Vec<Rule> {
    state
        .engine
        .plan
        .load()
        .rules()
        .iter()
        .map(|rule| rule.rule().clone())
        .collect()
}

fn install(state: &ControlState, rules: Vec<Rule>) -> Result<u64, ApiError> {
    let _guard = state
        .write
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let epoch = state.engine.plan_epoch().saturating_add(1);
    let plan = Plan::compile(rules, epoch).map_err(ApiError::from)?;
    state.engine.install(plan);
    Ok(epoch)
}

async fn list_rules(State(state): State<Arc<ControlState>>) -> Json<Vec<Rule>> {
    Json(current_rules(&state))
}

async fn create_rule(
    State(state): State<Arc<ControlState>>,
    payload: Result<Json<Rule>, JsonRejection>,
) -> Result<Response, ApiError> {
    let Json(rule) = payload.map_err(ApiError::from_json)?;
    let mut rules = current_rules(&state);
    if rules.iter().any(|existing| existing.id == rule.id) {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "duplicate_rule",
            "duplicate rule id",
            format!("a rule with id {:?} already exists", rule.id),
        ));
    }

    let id = rule.id.clone();
    rules.push(rule.clone());
    let epoch = install(&state, rules)?;

    let mut response = (StatusCode::CREATED, Json(rule)).into_response();
    response.headers_mut().insert(
        header::LOCATION,
        HeaderValue::from_str(&format!("/v1/rules/{id}"))
            .unwrap_or_else(|_| HeaderValue::from_static("/v1/rules")),
    );
    response.headers_mut().insert(
        "x-pgfault-epoch",
        HeaderValue::from_str(&epoch.to_string()).unwrap_or_else(|_| HeaderValue::from_static("0")),
    );
    Ok(response)
}

async fn get_rule(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
) -> Result<Json<Rule>, ApiError> {
    current_rules(&state)
        .into_iter()
        .find(|rule| rule.id == id)
        .map(Json)
        .ok_or_else(|| unknown_rule(&id))
}

async fn replace_rule(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
    payload: Result<Json<Rule>, JsonRejection>,
) -> Result<Json<Rule>, ApiError> {
    let Json(rule) = payload.map_err(ApiError::from_json)?;
    if rule.id != id {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "id_mismatch",
            "rule id mismatch",
            "the body id must match the path id",
        ));
    }

    let mut rules = current_rules(&state);
    let Some(index) = rules.iter().position(|existing| existing.id == id) else {
        return Err(unknown_rule(&id));
    };
    rules[index] = rule.clone();
    install(&state, rules)?;
    Ok(Json(rule))
}

async fn delete_rule(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let mut rules = current_rules(&state);
    let before = rules.len();
    rules.retain(|rule| rule.id != id);
    if rules.len() != before {
        install(&state, rules)?;
    }
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct Confirm {
    confirm: Option<String>,
}

async fn delete_all_rules(
    State(state): State<Arc<ControlState>>,
    Query(query): Query<Confirm>,
) -> Result<StatusCode, ApiError> {
    if query.confirm.as_deref() != Some("yes") {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "confirmation_required",
            "confirmation required",
            "append ?confirm=yes to clear every rule",
        ));
    }
    install(&state, Vec::new())?;
    Ok(StatusCode::NO_CONTENT)
}

async fn enable_rule(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
) -> Result<Json<Rule>, ApiError> {
    set_enabled(&state, &id, true)
}

async fn disable_rule(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<String>,
) -> Result<Json<Rule>, ApiError> {
    set_enabled(&state, &id, false)
}

fn set_enabled(state: &ControlState, id: &str, enabled: bool) -> Result<Json<Rule>, ApiError> {
    let mut rules = current_rules(state);
    let Some(index) = rules.iter().position(|rule| rule.id == id) else {
        return Err(unknown_rule(id));
    };
    rules[index].enabled = enabled;
    let rule = rules[index].clone();
    install(state, rules)?;
    Ok(Json(rule))
}

// ---------- simulate ----------

#[derive(Deserialize)]
struct SimulateRequest {
    rule: Rule,
    message: SimulateMessage,
}

#[derive(Deserialize)]
struct SimulateMessage {
    direction: String,
    #[serde(rename = "type")]
    message_type: String,
    phase: Option<String>,
    query_text: Option<String>,
    user: Option<String>,
    database: Option<String>,
    application_name: Option<String>,
    txn_status: Option<String>,
}

async fn simulate(
    State(_state): State<Arc<ControlState>>,
    payload: Result<Json<SimulateRequest>, JsonRejection>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let Json(request) = payload.map_err(ApiError::from_json)?;
    let message = &request.message;

    let direction = match message.direction.as_str() {
        "frontend_to_backend" => Direction::FrontendToBackend,
        "backend_to_frontend" => Direction::BackendToFrontend,
        other => {
            return Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "bad_message",
                "invalid direction",
                format!("unknown direction {other:?}"),
            ))
        }
    };

    let phase = match message.phase.as_deref() {
        None | Some("any") | Some("query") => Phase::Query,
        Some("startup") => Phase::Startup,
        Some("auth") => Phase::Auth,
        Some("copy") => Phase::Copy,
        Some("ready") => Phase::Ready,
        Some("terminate") => Phase::Terminate,
        Some(other) => {
            return Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "bad_message",
                "invalid phase",
                format!("unknown phase {other:?}"),
            ))
        }
    };

    let txn = match message.txn_status.as_deref() {
        None | Some("idle") => TxnStatus::Idle,
        Some("in_transaction") => TxnStatus::InTransaction,
        Some("failed") => TxnStatus::Failed,
        Some(other) => {
            return Err(ApiError::new(
                StatusCode::BAD_REQUEST,
                "bad_message",
                "invalid transaction status",
                format!("unknown txn_status {other:?}"),
            ))
        }
    };

    let Some(type_byte) = message.message_type.as_bytes().first().copied() else {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "bad_message",
            "invalid message type",
            "message.type must be one character",
        ));
    };

    let filters = SessionFilters {
        user: message.user.clone(),
        database: message.database.clone(),
        application_name: message.application_name.clone(),
    };
    let meta = MessageMeta {
        direction,
        phase,
        message_type: type_byte,
        user: filters.user.as_deref(),
        database: filters.database.as_deref(),
        application_name: filters.application_name.as_deref(),
        query_text: message.query_text.as_deref(),
        txn_status: txn,
        body_len: 0,
        streamed: false,
    };

    let plan = Plan::compile(vec![request.rule], 0).map_err(ApiError::from)?;
    let mut session = SessionState::with_seed(0, 0, filters.clone());

    let Some(decision) = plan.decide(&meta, &mut session) else {
        return Ok(Json(json!({
            "matched": false,
            "note": "the rule did not match, or its budgets/probability did not fire",
        })));
    };

    let planned = plan_action(
        decision.rule().mode(),
        decision.action(),
        &meta,
        decision.attempt().draw,
    );

    Ok(Json(json!({
        "matched": true,
        "mode": decision.rule().mode().as_str(),
        "action": decision.action().kind(),
        "result": planned.result.as_str(),
        "would_apply": describe(&planned),
        "reason": planned.reason,
        "synthesized": planned.synthesized,
        "also_matched": decision.also_matched,
        "seed": decision.attempt().seed,
        "draw": decision.attempt().draw,
    })))
}

fn describe(planned: &crate::chaos::action::PlannedAction) -> String {
    if let Some(reason) = &planned.reason {
        if planned.result == crate::chaos::decision_log::DecisionResult::Refused {
            return format!("leave the message unchanged: {reason}");
        }
    }
    if let Some(delay) = planned.delay {
        return format!("forward after {} ms", delay.as_millis());
    }
    if planned.truncate_to.is_some() {
        return "write a deliberately short body".to_owned();
    }
    if !planned.to_client.is_empty() {
        return "synthesize backend messages for the client".to_owned();
    }
    if !planned.to_target.is_empty() {
        return "replace the frame body".to_owned();
    }
    if !planned.forward {
        return "do not forward the frame".to_owned();
    }
    "apply the action".to_owned()
}

// ---------- sessions ----------

async fn list_sessions(State(state): State<Arc<ControlState>>) -> Json<serde_json::Value> {
    Json(json!(state.sessions.list()))
}

async fn get_session(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<u64>,
) -> Result<Json<serde_json::Value>, ApiError> {
    state
        .sessions
        .get(id)
        .map(|session| Json(json!(session)))
        .ok_or_else(|| {
            ApiError::new(
                StatusCode::NOT_FOUND,
                "unknown_session",
                "unknown session",
                format!("no session with id {id}"),
            )
        })
}

async fn kill_session(
    State(state): State<Arc<ControlState>>,
    Path(id): Path<u64>,
) -> Result<StatusCode, ApiError> {
    if state.sessions.kill(id) {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "unknown_session",
            "unknown session",
            format!("no session with id {id}"),
        ))
    }
}

// ---------- decisions ----------

#[derive(Deserialize)]
struct DecisionQuery {
    cursor: Option<u64>,
    limit: Option<usize>,
    rule: Option<String>,
    session: Option<u64>,
    result: Option<String>,
}

async fn list_decisions(
    State(state): State<Arc<ControlState>>,
    Query(query): Query<DecisionQuery>,
) -> Json<Vec<DecisionEntry>> {
    let limit = query.limit.unwrap_or(100).clamp(1, 1_000);
    let entries: Vec<DecisionEntry> = state
        .engine
        .log
        .page_after(query.cursor, limit)
        .into_iter()
        .filter(|entry| {
            query
                .rule
                .as_deref()
                .map_or(true, |rule| entry.rule == rule)
                && query
                    .session
                    .map_or(true, |session| entry.session == session)
                && query
                    .result
                    .as_deref()
                    .map_or(true, |result| entry.result.as_str() == result)
        })
        .collect();
    Json(entries)
}

// ---------- config ----------

async fn reload_credentials(
    State(state): State<Arc<ControlState>>,
) -> Result<StatusCode, ApiError> {
    state
        .credentials
        .reload()
        .map(|_| StatusCode::OK)
        .map_err(|error| {
            ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "credentials_reload_failed",
                "credential reload failed",
                format!("{error:?}"),
            )
        })
}

async fn get_config(State(state): State<Arc<ControlState>>) -> Json<serde_json::Value> {
    let config = &state.config;
    Json(json!({
        "listen": { "frontend": config.listen.frontend },
        "backend": { "address": config.backend.address },
        "control": {
            "bind": config.control.bind,
            "enabled": config.control.enabled,
            "token_env": config.control.token_env,
            "token_configured": state.token.is_some(),
            "max_body_bytes": config.control.max_body_bytes,
            "rate_limit_per_second": config.control.rate_limit_per_second,
        },
        "limits": {
            "max_connections": config.limits.max_connections,
            "max_message_size": config.limits.max_message_size,
            "capture_query_text": config.limits.capture_query_text,
            "max_captured_query_bytes": config.limits.max_captured_query_bytes,
            "authentication_timeout_ms": config.limits.authentication_timeout_ms,
        }
    }))
}

async fn not_found() -> ApiError {
    ApiError::new(
        StatusCode::NOT_FOUND,
        "not_found",
        "not found",
        "no such endpoint",
    )
}

// ---------- errors ----------

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    slug: &'static str,
    title: &'static str,
    detail: String,
    errors: Vec<FieldProblem>,
}

#[derive(Debug)]
struct FieldProblem {
    path: String,
    message: String,
}

impl ApiError {
    fn new(
        status: StatusCode,
        slug: &'static str,
        title: &'static str,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            status,
            slug,
            title,
            detail: detail.into(),
            errors: Vec::new(),
        }
    }

    fn from_json(rejection: JsonRejection) -> Self {
        let status = rejection.status();
        let status = if status == StatusCode::UNPROCESSABLE_ENTITY {
            status
        } else {
            StatusCode::BAD_REQUEST
        };
        Self::new(
            status,
            "bad_json",
            "invalid request body",
            rejection.body_text(),
        )
    }
}

impl From<RuleError> for ApiError {
    fn from(error: RuleError) -> Self {
        Self {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            slug: "validation",
            title: "rule validation failed",
            detail: format!("{} field error(s)", error.errors().len()),
            errors: error
                .errors()
                .iter()
                .map(|field| FieldProblem {
                    path: field.path.clone(),
                    message: field.message.clone(),
                })
                .collect(),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let errors: Vec<serde_json::Value> = self
            .errors
            .iter()
            .map(|field| json!({ "path": field.path, "message": field.message }))
            .collect();

        let body = json!({
            "type": format!("https://pgfault.dev/problems/{}", self.slug),
            "title": self.title,
            "status": self.status.as_u16(),
            "detail": self.detail,
            "errors": errors,
        });

        (
            self.status,
            [(header::CONTENT_TYPE, "application/problem+json")],
            body.to_string(),
        )
            .into_response()
    }
}

fn unknown_rule(id: &str) -> ApiError {
    ApiError::new(
        StatusCode::NOT_FOUND,
        "unknown_rule",
        "unknown rule",
        format!("no rule with id {id:?}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    fn state(token: Option<&str>) -> Arc<ControlState> {
        let config = Arc::new(Config::default());
        ControlState::new(
            ChaosEngine::empty(0),
            SessionRegistry::new(),
            config,
            Arc::new(crate::proxy::auth::credentials::CredentialStore::with_password("u", "p")),
            token.map(ToOwned::to_owned),
        )
    }

    fn auth(request: axum::http::request::Builder) -> axum::http::request::Builder {
        request.header(header::AUTHORIZATION, "Bearer secret")
    }

    async fn body_json(response: Response) -> serde_json::Value {
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        serde_json::from_slice(&bytes).expect("json")
    }

    #[tokio::test]
    async fn health_is_public_and_private_routes_need_a_token() {
        let app = router(state(Some("secret")));

        let health = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/healthz")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("health");
        assert_eq!(health.status(), StatusCode::OK);

        let unauthorized = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/v1/rules")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("unauthorized");
        assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

        let authorized = app
            .oneshot(
                auth(axum::http::Request::builder().uri("/v1/rules"))
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("authorized");
        assert_eq!(authorized.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn rule_crud_lifecycle_and_validation() {
        let state = state(Some("secret"));
        let app = router(Arc::clone(&state));

        let rule = r#"{
            "id": "slow",
            "match": {"direction": "frontend_to_backend", "phase": "query"},
            "action": {"type": "delay", "delay_ms": 5}
        }"#;

        let created = app
            .clone()
            .oneshot(
                auth(
                    axum::http::Request::builder()
                        .method("POST")
                        .uri("/v1/rules")
                        .header(header::CONTENT_TYPE, "application/json"),
                )
                .body(Body::from(rule))
                .expect("request"),
            )
            .await
            .expect("create");
        assert_eq!(created.status(), StatusCode::CREATED);

        let duplicate = app
            .clone()
            .oneshot(
                auth(
                    axum::http::Request::builder()
                        .method("POST")
                        .uri("/v1/rules")
                        .header(header::CONTENT_TYPE, "application/json"),
                )
                .body(Body::from(rule))
                .expect("request"),
            )
            .await
            .expect("duplicate");
        assert_eq!(duplicate.status(), StatusCode::CONFLICT);

        let invalid = app
            .clone()
            .oneshot(
                auth(axum::http::Request::builder()
                    .method("POST")
                    .uri("/v1/rules")
                    .header(header::CONTENT_TYPE, "application/json"))
                .body(Body::from(
                    r#"{"id":"bad","match":{"direction":"frontend_to_backend","probability":2.0},"action":{"type":"drop"}}"#,
                ))
                .expect("request"),
            )
            .await
            .expect("invalid");
        assert_eq!(invalid.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let problem = body_json(invalid).await;
        assert_eq!(problem["errors"][0]["path"], "match.probability");

        let deleted = app
            .clone()
            .oneshot(
                auth(
                    axum::http::Request::builder()
                        .method("DELETE")
                        .uri("/v1/rules/slow"),
                )
                .body(Body::empty())
                .expect("request"),
            )
            .await
            .expect("delete");
        assert_eq!(deleted.status(), StatusCode::NO_CONTENT);

        let missing = app
            .oneshot(
                auth(axum::http::Request::builder().uri("/v1/rules/slow"))
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("missing");
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn simulate_reports_a_match_and_a_refusal() {
        let app = router(state(Some("secret")));

        let matched = r#"{
            "rule": {"id":"slow","match":{"direction":"frontend_to_backend"},
                     "action":{"type":"delay","delay_ms":500}},
            "message": {"direction":"frontend_to_backend","type":"Q","phase":"query","query_text":"select 1"}
        }"#;

        let response = app
            .clone()
            .oneshot(
                auth(
                    axum::http::Request::builder()
                        .method("POST")
                        .uri("/v1/simulate")
                        .header(header::CONTENT_TYPE, "application/json"),
                )
                .body(Body::from(matched))
                .expect("request"),
            )
            .await
            .expect("simulate");
        assert_eq!(response.status(), StatusCode::OK);
        let body = body_json(response).await;
        assert_eq!(body["matched"], true);
        assert_eq!(body["action"], "delay");

        let refused = r#"{
            "rule": {"id":"cut","mode":"safe","match":{"direction":"backend_to_frontend"},
                     "action":{"type":"truncate","bytes":4}},
            "message": {"direction":"backend_to_frontend","type":"D"}
        }"#;
        let response = app
            .oneshot(
                auth(
                    axum::http::Request::builder()
                        .method("POST")
                        .uri("/v1/simulate")
                        .header(header::CONTENT_TYPE, "application/json"),
                )
                .body(Body::from(refused))
                .expect("request"),
            )
            .await
            .expect("simulate");
        let body = body_json(response).await;
        assert_eq!(body["result"], "refused");
    }

    #[tokio::test]
    async fn sessions_are_listed_and_killed() {
        let state = state(Some("secret"));
        let handle = state.sessions.register(
            crate::session::SessionInfo {
                user: Some("alice".to_owned()),
                database: Some("appdb".to_owned()),
                application_name: Some("psql".to_owned()),
                peer: "127.0.0.1:5000".to_owned(),
                backend: "127.0.0.1:5432".to_owned(),
            },
            true,
        );
        let id = handle.id;
        let app = router(Arc::clone(&state));

        let response = app
            .clone()
            .oneshot(
                auth(axum::http::Request::builder().uri("/v1/sessions"))
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("sessions");
        let body = body_json(response).await;
        assert_eq!(body[0]["id"], id);

        let response = app
            .oneshot(
                auth(
                    axum::http::Request::builder()
                        .method("DELETE")
                        .uri(format!("/v1/sessions/{id}")),
                )
                .body(Body::empty())
                .expect("request"),
            )
            .await
            .expect("kill");
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert!(*handle.shutdown.borrow());
    }

    #[tokio::test]
    async fn metrics_expose_plan_and_chaos_counters() {
        let app = router(state(None));

        let response = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("metrics");
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        let text = String::from_utf8_lossy(&bytes);
        assert!(text.contains("pgfault_plan_epoch 0"));
        assert!(text.contains("pgfault_sessions_active 0"));
    }
}
