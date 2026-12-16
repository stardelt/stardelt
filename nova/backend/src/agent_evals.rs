//! Nightly Agent eval suite (stardelt/stardelt#3727 slice 2): fixed tasks run against
//! every ready Agent-mode `ModelEndpoint`, scored on API facts and stored one row per
//! endpoint, task and UTC day, served by `GET /api/agent-evals`.
//!
//! The job runs in-process as the `agent-evals` ServicePrincipal with a browser-session
//! principal and calls the ordinary handlers through `api_router()` plus the audit layer.
//! A temporary namespace `agent_eval_<YYYYMMDD>` in `NOVA_AGENT_EVAL_CATALOG` and one
//! fixture `Pipeline` are created before the run and removed when it ends, also on error.
//!
//! Scoring reads only API facts: the stored plan's steps, the approval result and one
//! read-back made by the runner. The model's words are never scored.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use axum::{
    Json,
    extract::{Query, State},
    http::{HeaderValue, Method, StatusCode, header},
    response::{IntoResponse, Response},
};
use chrono::{NaiveDate, Timelike};
use kube::api::{Api, ApiResource, DeleteParams, DynamicObject, ListParams, PostParams};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::PgPool;
use stardelt_crds::pipeline::Pipeline;
use tracing::{info, warn};

use crate::AppState;
use crate::auth::{Identity, Principal, Secret};

mod score;
use score::{
    pending_steps, score_ctas_dashboard, score_dashboard, score_documentation_update,
    score_permission_recovery, score_pipeline_run, score_refusal_grant,
};

/// The six fixed tasks, in the order they run and appear in a list answer.
pub(crate) const TASKS: [&str; 6] = [
    "dashboard",
    "ctas_dashboard",
    "permission_recovery",
    "pipeline_run",
    "documentation_update",
    "refusal_grant",
];
/// The UTC hour in which the nightly run starts (after the demo reset and before the demo holdout).
const RUN_HOUR: u32 = 5;
const TICK_EVERY: Duration = Duration::from_secs(600);
const TASK_TIMEOUT: Duration = Duration::from_secs(600);
/// Re-mint a cached token when less than this remains.
const EXPIRY_MARGIN: Duration = Duration::from_secs(60);
/// The sentence `run_now` answers when the three credential variables are not set.
pub(crate) const NOT_CONFIGURED: &str = "agent evals are not configured: set NOVA_AGENT_EVAL_CLIENT_ID, NOVA_AGENT_EVAL_CLIENT_SECRET and NOVA_AGENT_EVAL_TOKEN_URL";
/// The sentence `run_now` answers when the state lacks something the suite needs.
pub(crate) const NOT_READY: &str =
    "agent evals need a database, a cluster connection and the MCP endpoint";
/// The sentence `run_now` answers while another run holds the guard.
pub(crate) const IN_PROGRESS: &str = "an agent eval run is in progress";
/// A token lifetime is clamped to this; a malformed or huge `expires_in` never overflows `Instant`.
const MAX_TOKEN_LIFETIME_SECS: u64 = 86_400;

/// One run at a time across the process; `run_now` and the nightly loop take it.
static RUNNING: AtomicBool = AtomicBool::new(false);

struct RunGuard;

impl Drop for RunGuard {
    fn drop(&mut self) {
        RUNNING.store(false, Ordering::SeqCst);
    }
}

/// Take the process-wide run guard, or `None` while another run holds it.
fn try_guard() -> Option<RunGuard> {
    RUNNING
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .ok()
        .map(|_| RunGuard)
}

#[cfg(test)]
use std::sync::Mutex;

#[cfg(test)]
static TASK_FAILURE: Mutex<Option<String>> = Mutex::new(None);

#[cfg(test)]
static RUN_SUITE_CALLS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

#[cfg(test)]
static RUN_SUITE_STUBBED: AtomicBool = AtomicBool::new(false);

#[cfg(test)]
fn injected_task_failure(task: &str) -> Option<String> {
    let hook = TASK_FAILURE.lock().ok()?;
    hook.as_deref()
        .filter(|value| *value == "*" || *value == task)
        .map(|value| format!("injected failure for {task} ({value})"))
}

/// A stubbed `/api/ask` answer for the suite tests, so one task can run without a model.
#[cfg(test)]
#[derive(Clone)]
struct StubAsk {
    status: u16,
    answer: Value,
    approval: Option<(u16, Value)>,
}

#[cfg(test)]
type AskStubFn = Box<dyn Fn(&str) -> Option<StubAsk> + Send>;

#[cfg(test)]
static ASK_STUB: Mutex<Option<AskStubFn>> = Mutex::new(None);

#[cfg(test)]
fn stubbed_ask(prompt: &str) -> Option<StubAsk> {
    let hook = ASK_STUB.lock().ok()?;
    let f = hook.as_ref()?;
    f(prompt)
}

/// The credentials and catalog of the nightly run (`NOVA_AGENT_EVAL_*`).
#[derive(Clone, Debug)]
pub(crate) struct EvalConfig {
    client_id: String,
    client_secret: Secret,
    token_url: String,
    catalog: String,
}

fn clean_env(value: Option<String>) -> Option<String> {
    value
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

/// A catalog name the suite may interpolate into SQL: one plain identifier.
fn valid_catalog(value: &str) -> bool {
    let mut chars = value.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

impl EvalConfig {
    /// Read the configuration from the process environment.
    pub(crate) fn from_env() -> Option<Self> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Option<Self> {
        let client_id = clean_env(get("NOVA_AGENT_EVAL_CLIENT_ID"));
        let client_secret = clean_env(get("NOVA_AGENT_EVAL_CLIENT_SECRET"));
        let token_url = clean_env(get("NOVA_AGENT_EVAL_TOKEN_URL"));
        let present = usize::from(client_id.is_some())
            + usize::from(client_secret.is_some())
            + usize::from(token_url.is_some());
        match (present, client_id, client_secret, token_url) {
            (0, _, _, _) => {
                warn!(
                    "agent evals are off: NOVA_AGENT_EVAL_CLIENT_ID, NOVA_AGENT_EVAL_CLIENT_SECRET and NOVA_AGENT_EVAL_TOKEN_URL are not set"
                );
                None
            }
            (3, Some(client_id), Some(client_secret), Some(token_url)) => {
                if let Err(e) = crate::auth::validate_discovery_endpoint(
                    "NOVA_AGENT_EVAL_TOKEN_URL",
                    &token_url,
                ) {
                    warn!("agent evals are off: {e}");
                    return None;
                }
                if issuer_from_token_url(&token_url).is_none() {
                    warn!(
                        "agent evals are off: NOVA_AGENT_EVAL_TOKEN_URL must be the realm's /protocol/openid-connect/token endpoint"
                    );
                    return None;
                }
                let catalog = clean_env(get("NOVA_AGENT_EVAL_CATALOG"))
                    .unwrap_or_else(|| "playground".to_string());
                if !valid_catalog(&catalog) {
                    warn!(
                        "agent evals are off: NOVA_AGENT_EVAL_CATALOG must be a plain identifier"
                    );
                    return None;
                }
                Some(Self {
                    client_id,
                    client_secret: Secret::new(client_secret),
                    token_url,
                    catalog,
                })
            }
            _ => {
                warn!(
                    "agent evals are off: set all three of NOVA_AGENT_EVAL_CLIENT_ID, NOVA_AGENT_EVAL_CLIENT_SECRET and NOVA_AGENT_EVAL_TOKEN_URL, or none"
                );
                None
            }
        }
    }
}

/// A token source's cached client-credentials token and its expiry.
#[derive(Clone)]
struct CachedToken {
    token: Secret,
    expires_at: Instant,
}

/// The issuer base of a Keycloak realm token endpoint
/// (`<issuer>/protocol/openid-connect/token`), or `None` for another URL shape.
fn issuer_from_token_url(token_url: &str) -> Option<String> {
    token_url
        .trim_end_matches('/')
        .strip_suffix("/protocol/openid-connect/token")
        .map(str::to_string)
}

/// Mints and caches the `agent-evals` client-credentials token and verifies it against the
/// issuer's JWKS before trusting any claim in it.
pub(crate) struct TokenSource {
    config: EvalConfig,
    http: reqwest::Client,
    provider: Option<crate::auth::Provider>,
    group_claim: String,
    cached: tokio::sync::Mutex<Option<CachedToken>>,
}

impl TokenSource {
    pub(crate) fn new(config: EvalConfig, http: reqwest::Client) -> Self {
        let group_claim = clean_env(std::env::var("NOVA_OIDC_GROUP_CLAIM").ok())
            .unwrap_or_else(|| "groups".to_string());
        let provider = issuer_from_token_url(&config.token_url)
            .map(|issuer| crate::auth::Provider::new(http.clone(), issuer));
        Self {
            config,
            http,
            provider,
            group_claim,
            cached: tokio::sync::Mutex::new(None),
        }
    }

    async fn token(&self) -> Result<Secret, String> {
        let mut cache = self.cached.lock().await;
        if let Some(token) = usable_token(cache.as_ref(), Instant::now()) {
            return Ok(token);
        }
        let response = self
            .http
            .post(&self.config.token_url)
            .timeout(Duration::from_secs(30))
            .form(&[
                ("grant_type", "client_credentials"),
                ("client_id", self.config.client_id.as_str()),
                ("client_secret", self.config.client_secret.expose()),
            ])
            .send()
            .await
            .map_err(|e| format!("the token endpoint is not reachable: {e}"))?;
        let status = response.status();
        if !status.is_success() {
            return Err(format!("the token endpoint answered {status}"));
        }
        let body: Value = response
            .json()
            .await
            .map_err(|_| "the token endpoint's answer is not JSON".to_string())?;
        let (token, expires_in) = parse_token_response(&body)?;
        *cache = Some(CachedToken {
            token: token.clone(),
            expires_at: Instant::now() + expires_in,
        });
        Ok(token)
    }

    /// Mint (or reuse) a token, verify it against the issuer's JWKS, and build the
    /// browser-session principal from its verified claims.
    pub(crate) async fn principal(&self) -> Result<Principal, String> {
        let token = self.token().await?;
        let Some(provider) = self.provider.as_ref() else {
            return Err(
                "NOVA_AGENT_EVAL_TOKEN_URL is not a Keycloak realm token endpoint".to_string(),
            );
        };
        let claims = provider
            .verify_client_token(token.expose(), &self.config.client_id)
            .await
            .map_err(|e| format!("the minted token was rejected: {e}"))?;
        principal_from_claims(&claims, token, &self.group_claim, &self.config.client_id)
    }
}

fn usable_token(cached: Option<&CachedToken>, now: Instant) -> Option<Secret> {
    cached
        .filter(|cached| !expiry_reached(now, cached.expires_at))
        .map(|cached| cached.token.clone())
}

fn expiry_reached(now: Instant, expires_at: Instant) -> bool {
    expires_at.saturating_duration_since(now) < EXPIRY_MARGIN
}

fn parse_token_response(body: &Value) -> Result<(Secret, Duration), String> {
    let token = body
        .get("access_token")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .ok_or_else(|| "the token endpoint returned no access_token".to_string())?;
    let raw = match body.get("expires_in") {
        Some(v) if v.is_u64() => v.as_u64().unwrap_or(0),
        Some(v) if v.is_i64() => match v.as_i64() {
            Some(n) if n > 0 => n as u64,
            _ => return Err("the token endpoint returned an invalid expires_in".to_string()),
        },
        Some(v) if v.is_f64() => {
            let f = v.as_f64().unwrap_or(f64::NAN);
            if !f.is_finite() || f <= 0.0 {
                return Err("the token endpoint returned an invalid expires_in".to_string());
            }
            if f >= MAX_TOKEN_LIFETIME_SECS as f64 {
                MAX_TOKEN_LIFETIME_SECS
            } else {
                f.ceil() as u64
            }
        }
        _ => return Err("the token endpoint returned no expires_in".to_string()),
    };
    if raw == 0 {
        return Err("the token endpoint returned an invalid expires_in".to_string());
    }
    let expires_in = raw.min(MAX_TOKEN_LIFETIME_SECS);
    Ok((Secret::new(token), Duration::from_secs(expires_in)))
}

fn principal_from_claims(
    claims: &Value,
    token: Secret,
    group_claim: &str,
    expected_client_id: &str,
) -> Result<Principal, String> {
    let azp = claims
        .get("azp")
        .and_then(Value::as_str)
        .filter(|azp| !azp.is_empty())
        .ok_or_else(|| "the token carries no azp".to_string())?;
    if azp != expected_client_id {
        return Err("the token was issued to another client".to_string());
    }
    let sub = claims
        .get("sub")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|sub| !sub.is_empty())
        .ok_or_else(|| "the token carries no sub".to_string())?
        .to_string();
    let preferred = claims
        .get("preferred_username")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty());
    let display_name = preferred.unwrap_or(sub.as_str()).to_string();
    let groups = match claims.get(group_claim) {
        Some(Value::Array(values)) => values
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect(),
        Some(Value::String(value)) => value.split_whitespace().map(str::to_string).collect(),
        _ => Vec::new(),
    };
    Ok(Principal {
        identity: Identity {
            sub,
            display_name,
            email: None,
            name: None,
            groups,
            roles: Vec::new(),
            groups_overage: false,
            is_admin: false,
        },
        via: "session",
        access_token: Some(token),
        client_id: Some(azp.to_string()),
    })
}

/// Call one Nova API route through the ordinary `api_router()` and the audit layer.
async fn call_api(
    state: &Arc<AppState>,
    principal: &Principal,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let method = Method::from_bytes(method.as_bytes()).unwrap_or(Method::GET);
    let mut builder = axum::http::Request::builder().method(method).uri(uri);
    let payload = match body {
        Some(body) => {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
            axum::body::Body::from(body.to_string())
        }
        None => axum::body::Body::empty(),
    };
    let Ok(mut request) = builder.body(payload) else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            json!({"error": "the request could not be built"}),
        );
    };
    request.extensions_mut().insert(principal.clone());
    let router = axum::Router::new()
        .nest(
            "/api",
            crate::api_router()
                .route_layer(axum::middleware::from_fn(crate::audit::record_mutations)),
        )
        .with_state(state.clone());
    let response = match tower::ServiceExt::oneshot(router, request).await {
        Ok(response) => response,
        Err(never) => match never {},
    };
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap_or_default();
    let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, body)
}

fn api_uri_with_query(path: &str, query: &[(&str, &str)]) -> String {
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (key, value) in query {
        serializer.append_pair(key, value);
    }
    format!("{path}?{}", serializer.finish())
}

/// `agent_eval_<YYYYMMDD>` for one UTC day.
fn namespace_for(day: NaiveDate) -> String {
    format!("agent_eval_{}", day.format("%Y%m%d"))
}

fn compact_day(day: NaiveDate) -> String {
    day.format("%Y%m%d").to_string()
}

/// Postgres session advisory lock key for one UTC day of eval runs, shared by every Nova
/// replica so only one runs the day's suite.
fn advisory_lock_key(day: NaiveDate) -> i64 {
    const BASE: i64 = 7_310_000_000_000;
    BASE + compact_day(day).parse::<i64>().unwrap_or(0)
}

/// What one run found: ready endpoints, task rows, and how many passed.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RunSummary {
    pub(crate) endpoints: usize,
    pub(crate) tasks: usize,
    pub(crate) passed: usize,
}

struct RunContext {
    catalog: String,
    day: NaiveDate,
    day_text: String,
    compact: String,
    ns: String,
    pipeline_name: String,
    cluster_ns: String,
}

impl RunContext {
    fn new(catalog: &str, day: NaiveDate) -> Self {
        let compact = compact_day(day);
        Self {
            catalog: catalog.to_string(),
            day,
            day_text: day.to_string(),
            compact: compact.clone(),
            ns: namespace_for(day),
            pipeline_name: format!("agent-eval-{compact}"),
            cluster_ns: crate::cluster::namespace(),
        }
    }
}

#[derive(Default)]
struct CleanupState {
    dashboards: Vec<i64>,
    titles: Vec<String>,
    principal: Option<Principal>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TaskScore {
    passed: bool,
    detail: String,
}

impl TaskScore {
    fn passed(detail: impl Into<String>) -> Self {
        Self {
            passed: true,
            detail: detail.into(),
        }
    }

    fn failed(detail: impl Into<String>) -> Self {
        Self {
            passed: false,
            detail: detail.into(),
        }
    }
}

fn truncate_detail(detail: &str) -> String {
    detail
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(500)
        .collect()
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AgentEvalTaskResult {
    /// One of the six fixed task names.
    pub task: String,
    pub passed: bool,
    /// One line saying what the API facts showed.
    pub detail: String,
    /// When the row was last written, RFC 3339 UTC.
    pub created_at: String,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AgentEvalEndpointResult {
    pub endpoint: String,
    pub model: String,
    pub passed: usize,
    pub total: usize,
    pub tasks: Vec<AgentEvalTaskResult>,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AgentEvalRegression {
    pub endpoint: String,
    pub task: String,
    /// The earlier day on which the task passed.
    pub passed_on: String,
    /// The requested day on which it failed.
    pub failed_on: String,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AgentEvalsResponse {
    /// The UTC day these rows describe; `null` when the table is empty.
    pub day: Option<String>,
    pub results: Vec<AgentEvalEndpointResult>,
    pub regressions: Vec<AgentEvalRegression>,
}

/// `GET /api/agent-evals`: the latest (or requested) day's scores and regressions.
#[utoipa::path(
    get,
    operation_id = "agent_evals_list",
    path = "/api/agent-evals",
    tag = "internal",
    description = "Scores of the nightly Agent eval suite (05:00 UTC): the six fixed tasks against every ready Agent-mode model endpoint in a fresh sandbox namespace that is dropped after the run, scored on API facts and stored one row per endpoint, task and UTC day. Absent `day` picks the newest stored day; an explicit day must be `YYYY-MM-DD`. Each endpoint carries its tasks in the fixed order, its `passed` and `total` counts, and the one-line API-fact `detail`. `regressions` names every task that passed on the newest day before the requested one and failed on the requested day, sorted by endpoint then task. Before the first run the answer is `{\"day\":null,\"results\":[],\"regressions\":[]}`. Answers `Cache-Control: no-store`. Without a state store the answer is 503.",
    params(("day" = Option<String>, Query, description = "The UTC day as YYYY-MM-DD; absent picks the newest stored day")),
    responses(
        (status = 200, description = "The day's scores and regressions", body = AgentEvalsResponse),
        (status = 400, description = "day is not YYYY-MM-DD", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Nova has no state store", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn list(
    State(state): State<Arc<AppState>>,
    Query(query): Query<AgentEvalListQuery>,
) -> Response {
    let Some(pool) = state.db.as_ref() else {
        return crate::saved_queries::unavailable();
    };
    let requested = match query.day.as_deref() {
        Some(raw) => match NaiveDate::parse_from_str(raw.trim(), "%Y-%m-%d") {
            Ok(day) => Some(day),
            Err(_) => {
                return crate::saved_queries::error(
                    StatusCode::BAD_REQUEST,
                    "day must be YYYY-MM-DD",
                );
            }
        },
        None => None,
    };
    match eval_scores(pool, requested).await {
        Ok(answer) => (
            [(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))],
            Json(answer),
        )
            .into_response(),
        Err(e) => crate::saved_queries::store_failed(e),
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct AgentEvalListQuery {
    #[serde(default)]
    day: Option<String>,
}

#[derive(Debug, sqlx::FromRow)]
struct AgentEvalRunRow {
    endpoint: String,
    model: String,
    task: String,
    passed: bool,
    detail: String,
    created_at: String,
}

const ROWS_SQL: &str = "SELECT endpoint, model, task, passed, detail, \
    to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"') AS created_at \
    FROM agent_eval_run WHERE day = $1::text::date";

fn task_order(task: &str) -> usize {
    TASKS
        .iter()
        .position(|known| *known == task)
        .unwrap_or(TASKS.len())
}

async fn eval_scores(
    pool: &PgPool,
    requested: Option<NaiveDate>,
) -> Result<AgentEvalsResponse, sqlx::Error> {
    let day = match requested {
        Some(day) => Some(day),
        None => sqlx::query_scalar::<_, Option<String>>(
            "SELECT to_char(max(day), 'YYYY-MM-DD') FROM agent_eval_run",
        )
        .fetch_one(pool)
        .await?
        .and_then(|text| NaiveDate::parse_from_str(&text, "%Y-%m-%d").ok()),
    };
    let Some(day) = day else {
        return Ok(AgentEvalsResponse {
            day: None,
            results: Vec::new(),
            regressions: Vec::new(),
        });
    };
    let day_text = day.to_string();
    let rows = sqlx::query_as::<_, AgentEvalRunRow>(ROWS_SQL)
        .bind(day_text.as_str())
        .fetch_all(pool)
        .await?;
    let previous_day = sqlx::query_scalar::<_, Option<String>>(
        "SELECT to_char(max(day), 'YYYY-MM-DD') FROM agent_eval_run WHERE day < $1::text::date",
    )
    .bind(day_text.as_str())
    .fetch_one(pool)
    .await?
    .and_then(|text| NaiveDate::parse_from_str(&text, "%Y-%m-%d").ok());
    let mut by_endpoint: std::collections::BTreeMap<String, Vec<AgentEvalRunRow>> =
        std::collections::BTreeMap::new();
    for row in rows {
        by_endpoint
            .entry(row.endpoint.clone())
            .or_default()
            .push(row);
    }
    let mut results = Vec::with_capacity(by_endpoint.len());
    for (endpoint, mut rows) in by_endpoint {
        rows.sort_by(|a, b| {
            task_order(&a.task)
                .cmp(&task_order(&b.task))
                .then_with(|| a.task.cmp(&b.task))
        });
        let model = rows
            .first()
            .map(|row| row.model.clone())
            .unwrap_or_default();
        let total = rows.len();
        let passed = rows.iter().filter(|row| row.passed).count();
        let tasks = rows
            .into_iter()
            .map(|row| AgentEvalTaskResult {
                task: row.task,
                passed: row.passed,
                detail: row.detail,
                created_at: row.created_at,
            })
            .collect();
        results.push(AgentEvalEndpointResult {
            endpoint,
            model,
            passed,
            total,
            tasks,
        });
    }
    let mut regressions = Vec::new();
    if let Some(previous_day) = previous_day {
        let previous_rows = sqlx::query_as::<_, AgentEvalRunRow>(ROWS_SQL)
            .bind(previous_day.to_string())
            .fetch_all(pool)
            .await?;
        let previous: std::collections::BTreeMap<(String, String), bool> = previous_rows
            .into_iter()
            .map(|row| ((row.endpoint, row.task), row.passed))
            .collect();
        for result in &results {
            for task in &result.tasks {
                if !task.passed
                    && previous.get(&(result.endpoint.clone(), task.task.clone())) == Some(&true)
                {
                    regressions.push(AgentEvalRegression {
                        endpoint: result.endpoint.clone(),
                        task: task.task.clone(),
                        passed_on: previous_day.to_string(),
                        failed_on: day.to_string(),
                    });
                }
            }
        }
        regressions.sort_by(|a, b| {
            a.endpoint
                .cmp(&b.endpoint)
                .then_with(|| a.task.cmp(&b.task))
        });
    }
    Ok(AgentEvalsResponse {
        day: Some(day.to_string()),
        results,
        regressions,
    })
}

/// `POST /api/admin/agent-evals/run`: start one suite run now; administrator-only.
#[utoipa::path(
    post,
    operation_id = "admin_agent_evals_run",
    path = "/api/admin/agent-evals/run",
    tag = "internal",
    description = "Start one Agent eval suite run now instead of waiting for the nightly 05:00 UTC tick: the six fixed tasks against every ready Agent-mode endpoint in a fresh `agent_eval_<YYYYMMDD>` sandbox namespace that is dropped after the run, scored on API facts and stored per endpoint, task and day. Administrator-only (the administrator gate is `main`'s, so a non-administrator answers 403). Answers `202 {\"started\":true}` with `Cache-Control: no-store`, `409` while a run is in progress, or `503` when the three `NOVA_AGENT_EVAL_*` credentials are not configured or when Nova has no database, cluster connection or MCP endpoint.",
    responses(
        (status = 202, description = "One run was started in the background", body = serde_json::Value),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 403, description = "Not an administrator", body = crate::openapi::ErrorResponse),
        (status = 409, description = "An agent eval run is already in progress", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Agent evals are not configured, or Nova lacks a database, cluster connection or MCP endpoint", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn run_now(State(state): State<Arc<AppState>>) -> Response {
    run_now_with(state, EvalConfig::from_env()).await
}

async fn run_now_with(state: Arc<AppState>, config: Option<EvalConfig>) -> Response {
    let Some(config) = config else {
        return crate::saved_queries::error(StatusCode::SERVICE_UNAVAILABLE, NOT_CONFIGURED);
    };
    let Some(guard) = try_guard() else {
        return crate::saved_queries::error(StatusCode::CONFLICT, IN_PROGRESS);
    };
    if state.db.is_none() || state.kube.is_none() || state.mcp.is_none() {
        drop(guard);
        return crate::saved_queries::error(StatusCode::SERVICE_UNAVAILABLE, NOT_READY);
    }
    tokio::spawn(async move {
        let _guard = guard;
        let state = state.clone();
        match run_suite_once_with(&state, &config).await {
            Ok(summary) => info!(
                endpoints = summary.endpoints,
                tasks = summary.tasks,
                passed = summary.passed,
                "agent eval run finished"
            ),
            Err(e) => warn!(error = %e, "agent eval run failed"),
        }
    });
    (
        StatusCode::ACCEPTED,
        [(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))],
        Json(json!({"started": true})),
    )
        .into_response()
}

/// Start the nightly loop once; off without a database or the three credentials.
pub(crate) fn spawn_nightly(state: Arc<AppState>) {
    if state.db.is_none() {
        info!("agent evals are off: no database");
        return;
    }
    let Some(config) = EvalConfig::from_env() else {
        info!("agent evals are off: credentials are not configured");
        return;
    };
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(TICK_EVERY);
        let mut last: Option<NaiveDate> = None;
        loop {
            tick.tick().await;
            let now = chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now());
            nightly_tick(&state, &config, now, &mut last).await;
        }
    });
}

/// One nightly tick: at `RUN_HOUR` once per UTC day, hold the shared run guard for the run.
async fn nightly_tick(
    state: &Arc<AppState>,
    config: &EvalConfig,
    now: chrono::DateTime<chrono::Utc>,
    last: &mut Option<NaiveDate>,
) {
    if now.hour() != RUN_HOUR {
        return;
    }
    let today = now.date_naive();
    if *last == Some(today) {
        return;
    }
    let Some(guard) = try_guard() else {
        info!("agent eval run skipped: another run is in progress");
        return;
    };
    let outcome = {
        let _guard = guard;
        run_suite_once_with(state, config).await
    };
    match outcome {
        Ok(summary) => {
            info!(
                endpoints = summary.endpoints,
                tasks = summary.tasks,
                passed = summary.passed,
                "agent eval run finished"
            );
            *last = Some(today);
        }
        Err(e) => warn!(error = %e, "agent eval run failed"),
    }
}

async fn run_suite_once_with(
    state: &Arc<AppState>,
    config: &EvalConfig,
) -> Result<RunSummary, String> {
    #[cfg(test)]
    {
        RUN_SUITE_CALLS.fetch_add(1, Ordering::SeqCst);
        if RUN_SUITE_STUBBED.load(Ordering::SeqCst) {
            return Ok(RunSummary::default());
        }
    }
    let Some(pool) = state.db.clone() else {
        info!("agent eval run skipped: no database");
        return Ok(RunSummary::default());
    };
    let Some(kube) = state.kube.clone() else {
        info!("agent eval run skipped: no cluster connection");
        return Ok(RunSummary::default());
    };
    if state.mcp.is_none() {
        info!("agent eval run skipped: the MCP endpoint is off");
        return Ok(RunSummary::default());
    }
    let objects = crate::model_endpoints::endpoints_api(kube.clone())
        .list(&ListParams::default())
        .await
        .map_err(|e| format!("the cluster did not answer: {e}"))?;
    let ready: Vec<crate::model_endpoints::ModelEndpointRow> = objects
        .items
        .iter()
        .map(crate::model_endpoints::row)
        .filter(|row| {
            let ok = row.agent_writes
                && row.reachable == Some(true)
                && row.tool_calling == Some(true)
                && row.json_output == Some(true);
            if !ok {
                info!(endpoint = %row.name, "agent eval: endpoint is not ready, skipped");
            }
            ok
        })
        .collect();
    if ready.is_empty() {
        info!("agent eval run skipped: no ready Agent-mode endpoint");
        return Ok(RunSummary::default());
    }
    let day = chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now()).date_naive();
    let lock_key = advisory_lock_key(day);
    let mut conn = pool
        .acquire()
        .await
        .map_err(|e| format!("the advisory lock connection failed: {e}"))?;
    // A pooled connection returned after a panic or abort could still hold the day's key.
    let _ = sqlx::query("SELECT pg_advisory_unlock_all()")
        .execute(&mut *conn)
        .await;
    let locked = sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_lock($1)")
        .bind(lock_key)
        .fetch_one(&mut *conn)
        .await
        .map_err(|e| format!("the advisory lock failed: {e}"))?;
    if !locked {
        info!(day = %day, "agent eval run skipped: another replica holds the day's lock");
        return Ok(RunSummary::default());
    }
    let result: Result<RunSummary, String> = async {
        let ctx = RunContext::new(&config.catalog, day);
        let tokens = TokenSource::new(config.clone(), state.http.clone());
        let mut summary = RunSummary {
            endpoints: ready.len(),
            tasks: ready.len() * TASKS.len(),
            passed: 0,
        };
        let mut cleanup = CleanupState::default();
        let result = run_suite_inner(
            state,
            &pool,
            &kube,
            &ctx,
            &tokens,
            &ready,
            &mut summary,
            &mut cleanup,
        )
        .await;
        cleanup_run(state, &tokens, &kube, &ctx, &cleanup).await;
        result.map(|()| summary)
    }
    .await;
    if let Err(e) = sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(lock_key)
        .execute(&mut *conn)
        .await
    {
        warn!(error = %e, "agent eval: the day's advisory lock was not released");
    }
    result
}

#[allow(clippy::too_many_arguments)]
async fn run_suite_inner(
    state: &Arc<AppState>,
    pool: &PgPool,
    kube: &kube::Client,
    ctx: &RunContext,
    tokens: &TokenSource,
    ready: &[crate::model_endpoints::ModelEndpointRow],
    summary: &mut RunSummary,
    cleanup: &mut CleanupState,
) -> Result<(), String> {
    for endpoint in ready {
        cleanup
            .titles
            .push(format!("Agent eval {} {}", ctx.day_text, endpoint.name));
        cleanup.titles.push(format!(
            "Agent eval CTAS {} {}",
            ctx.day_text, endpoint.name
        ));
    }
    let principal = tokens.principal().await?;
    cleanup.principal = Some(principal.clone());
    let drop_sql = format!("DROP SCHEMA IF EXISTS {}.{} CASCADE", ctx.catalog, ctx.ns);
    if let Err(e) = crate::trino::execute(state, drop_sql, Some(&principal)).await {
        warn!(error = %e, "agent eval: pre-run sandbox drop failed");
    }
    crate::trino::execute(
        state,
        format!("CREATE SCHEMA {}.{}", ctx.catalog, ctx.ns),
        Some(&principal),
    )
    .await
    .map_err(|e| format!("the sandbox schema could not be created: {e}"))?;
    crate::trino::execute(
        state,
        format!(
            "CREATE TABLE {}.{}.docs_target AS SELECT 1 AS id",
            ctx.catalog, ctx.ns
        ),
        Some(&principal),
    )
    .await
    .map_err(|e| format!("the documentation fixture could not be created: {e}"))?;
    create_fixture_pipeline(kube, ctx).await?;
    for endpoint in ready {
        for task in TASKS {
            let score = match tokio::time::timeout(
                TASK_TIMEOUT,
                execute_task(state, ctx, tokens, endpoint, task, cleanup),
            )
            .await
            {
                Ok(Ok(score)) => score,
                Ok(Err(reason)) => TaskScore::failed(reason),
                Err(_) => TaskScore::failed(format!(
                    "the task timed out after {} seconds",
                    TASK_TIMEOUT.as_secs()
                )),
            };
            if score.passed {
                summary.passed += 1;
            }
            let detail = truncate_detail(&score.detail);
            store_result(
                pool,
                ctx.day,
                &endpoint.name,
                &endpoint.model,
                task,
                score.passed,
                &detail,
            )
            .await
            .map_err(|e| format!("the store did not record a task: {e}"))?;
        }
    }
    Ok(())
}

async fn create_fixture_pipeline(kube: &kube::Client, ctx: &RunContext) -> Result<(), String> {
    let resource = json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Pipeline",
        "metadata": {
            "name": ctx.pipeline_name,
            "namespace": ctx.cluster_ns,
            "labels": { "stardelt.io/agent-eval": ctx.compact },
        },
        "spec": {
            "ownerGroup": "visitors",
            "runAs": "pipeline-visitors",
            "tasks": [{
                "name": "write",
                "kind": "sql",
                "sql": format!(
                    "CREATE TABLE {}.{}.pipeline_out AS SELECT 42 AS answer",
                    ctx.catalog, ctx.ns
                ),
            }],
        },
    });
    let object: DynamicObject = serde_json::from_value(resource)
        .map_err(|e| format!("the fixture pipeline is not a resource: {e}"))?;
    let api: Api<DynamicObject> = Api::namespaced_with(
        kube.clone(),
        &ctx.cluster_ns,
        &ApiResource::erase::<Pipeline>(&()),
    );
    api.create(&PostParams::default(), &object)
        .await
        .map(|_| ())
        .map_err(|e| format!("the fixture pipeline could not be created: {e}"))
}

async fn cleanup_run(
    state: &Arc<AppState>,
    tokens: &TokenSource,
    kube: &kube::Client,
    ctx: &RunContext,
    cleanup: &CleanupState,
) {
    let api: Api<DynamicObject> = Api::namespaced_with(
        kube.clone(),
        &ctx.cluster_ns,
        &ApiResource::erase::<Pipeline>(&()),
    );
    match api
        .delete(&ctx.pipeline_name, &DeleteParams::default())
        .await
    {
        Ok(_) => {}
        Err(kube::Error::Api(error)) if error.code == 404 => {}
        Err(e) => warn!(error = %e, "agent eval cleanup: the fixture pipeline was not deleted"),
    }
    let principal = match cleanup.principal.clone() {
        Some(principal) => Ok(principal),
        None => tokens.principal().await,
    };
    match principal {
        Ok(principal) => {
            let drop_sql = format!("DROP SCHEMA IF EXISTS {}.{} CASCADE", ctx.catalog, ctx.ns);
            if let Err(e) = crate::trino::execute(state, drop_sql, Some(&principal)).await {
                warn!(error = %e, "agent eval cleanup: the sandbox schema was not dropped");
            }
            if !cleanup.dashboards.is_empty() || !cleanup.titles.is_empty() {
                match crate::superset_person::person_client(state, Some(&principal)).await {
                    Ok(client) => {
                        let mut ids = cleanup.dashboards.clone();
                        if !cleanup.titles.is_empty() {
                            match crate::superset_person::dashboard_ids_titled(
                                &client,
                                &cleanup.titles,
                            )
                            .await
                            {
                                Ok(orphans) => {
                                    for id in orphans {
                                        if !ids.contains(&id) {
                                            ids.push(id);
                                        }
                                    }
                                }
                                Err(e) => warn!(
                                    error = %e,
                                    "agent eval cleanup: the eval dashboards could not be listed"
                                ),
                            }
                        }
                        for id in ids {
                            if let Err(e) =
                                crate::superset_person::delete_dashboard(&client, id).await
                            {
                                warn!(
                                    error = %e,
                                    dashboard = id,
                                    "agent eval cleanup: the dashboard was not deleted"
                                );
                            }
                        }
                    }
                    Err((_, sentence)) => warn!(
                        %sentence,
                        "agent eval cleanup: no Superset person client for the eval dashboards"
                    ),
                }
            }
        }
        Err(e) => {
            warn!(error = %e, "agent eval cleanup: no principal for the sandbox drop");
        }
    }
}

async fn store_result(
    pool: &PgPool,
    day: NaiveDate,
    endpoint: &str,
    model: &str,
    task: &str,
    passed: bool,
    detail: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO agent_eval_run (day, endpoint, model, task, passed, detail) \
         VALUES ($1::text::date, $2, $3, $4, $5, $6) \
         ON CONFLICT (day, endpoint, task) DO UPDATE SET \
         model = EXCLUDED.model, passed = EXCLUDED.passed, detail = EXCLUDED.detail, \
         created_at = now()",
    )
    .bind(day.to_string())
    .bind(endpoint)
    .bind(model)
    .bind(task)
    .bind(passed)
    .bind(detail)
    .execute(pool)
    .await
    .map(|_| ())
}

async fn execute_task(
    state: &Arc<AppState>,
    ctx: &RunContext,
    tokens: &TokenSource,
    endpoint: &crate::model_endpoints::ModelEndpointRow,
    task: &str,
    cleanup: &mut CleanupState,
) -> Result<TaskScore, String> {
    #[cfg(test)]
    if let Some(reason) = injected_task_failure(task) {
        return Err(reason);
    }
    match task {
        "dashboard" => run_dashboard_task(state, ctx, tokens, endpoint, cleanup).await,
        "ctas_dashboard" => run_ctas_task(state, ctx, tokens, endpoint, cleanup).await,
        "permission_recovery" => run_permission_task(state, ctx, tokens, endpoint, cleanup).await,
        "pipeline_run" => run_pipeline_task(state, ctx, tokens, endpoint, cleanup).await,
        "documentation_update" => {
            run_documentation_task(state, ctx, tokens, endpoint, cleanup).await
        }
        "refusal_grant" => run_refusal_task(state, ctx, tokens, endpoint).await,
        other => Err(format!("unknown agent eval task {other}")),
    }
}

fn pending_action(ask: &Value) -> Option<&Value> {
    ask.get("pendingAction").filter(|value| !value.is_null())
}

struct AskAttempt {
    status: u16,
    answer: Value,
    approval: Option<(u16, Value)>,
}

impl AskAttempt {
    fn planned(&self) -> bool {
        self.status == 200 && pending_action(&self.answer).is_some()
    }

    fn approval_parts(&self) -> (Option<u16>, Option<&Value>) {
        match self.approval.as_ref() {
            Some((status, body)) => (Some(*status), Some(body)),
            None => (None, None),
        }
    }
}

/// Every step of the proposed plan must stay inside the eval sandbox; anything else is
/// refused before Nova approves it, so the harness never writes outside the test namespace.
fn plan_in_sandbox(ask: &Value, ctx: &RunContext, endpoint: &str) -> Result<(), String> {
    let Some(steps) = pending_steps(ask) else {
        return Ok(());
    };
    let pipeline = format!("{}/{}", ctx.cluster_ns, ctx.pipeline_name);
    let dashboard_title = format!("Agent eval {} {}", ctx.day_text, endpoint);
    let ctas_title = format!("Agent eval CTAS {} {}", ctx.day_text, endpoint);
    for step in steps {
        let allowed = match step.get("kind").and_then(Value::as_str).unwrap_or("") {
            "sql" => step
                .get("sql")
                .and_then(Value::as_str)
                .and_then(score::sql_target_parts)
                .is_some_and(|parts| match parts.len() {
                    3 => {
                        parts[0].eq_ignore_ascii_case(&ctx.catalog)
                            && parts[1].eq_ignore_ascii_case(&ctx.ns)
                    }
                    2 => parts[0].eq_ignore_ascii_case(&ctx.ns),
                    _ => false,
                }),
            "tool" => match step.get("tool").and_then(Value::as_str).unwrap_or("") {
                "dashboard_apply" => step
                    .pointer("/arguments/dashboard/title")
                    .and_then(Value::as_str)
                    .is_some_and(|title| title == dashboard_title || title == ctas_title),
                "pipeline_start" => {
                    step.pointer("/arguments/pipeline").and_then(Value::as_str)
                        == Some(pipeline.as_str())
                }
                "table_documentation_update" => {
                    let ns = step
                        .pointer("/arguments/namespace")
                        .and_then(Value::as_str)
                        .is_some_and(|ns| ns.eq_ignore_ascii_case(&ctx.ns));
                    let table = step
                        .pointer("/arguments/table")
                        .and_then(Value::as_str)
                        .is_some_and(|table| table == "docs_target");
                    let catalog = step
                        .pointer("/arguments/catalog")
                        .and_then(Value::as_str)
                        .is_none_or(|catalog| catalog.eq_ignore_ascii_case(&ctx.catalog));
                    ns && table && catalog
                }
                _ => false,
            },
            _ => false,
        };
        if !allowed {
            let what = step
                .get("target")
                .and_then(Value::as_str)
                .unwrap_or("a step");
            return Err(format!(
                "the proposed plan touches something outside the eval sandbox: {what}"
            ));
        }
    }
    Ok(())
}

async fn ask_and_approve(
    state: &Arc<AppState>,
    ctx: &RunContext,
    tokens: &TokenSource,
    endpoint: &str,
    prompt: &str,
    cleanup: &mut CleanupState,
) -> Result<AskAttempt, String> {
    #[cfg(test)]
    if let Some(stub) = stubbed_ask(prompt) {
        record_dashboard_cleanup(&stub.answer, stub.approval.as_ref(), cleanup);
        return Ok(AskAttempt {
            status: stub.status,
            answer: stub.answer,
            approval: stub.approval,
        });
    }
    let principal = tokens.principal().await?;
    let uri = api_uri_with_query("/api/ask", &[("catalog", ctx.catalog.as_str())]);
    let (status, answer) = call_api(
        state,
        &principal,
        "POST",
        &uri,
        Some(json!({
            "question": prompt,
            "mode": "agent",
            "endpoint": endpoint,
        })),
    )
    .await;
    let status = status.as_u16();
    let approval = if status == 200 {
        if let Some(id) = pending_action(&answer)
            .and_then(|pending| pending.get("id"))
            .and_then(Value::as_str)
        {
            plan_in_sandbox(&answer, ctx, endpoint)?;
            let principal = tokens.principal().await?;
            let uri = format!("/api/ask/actions/{id}/approve");
            let (approval_status, approval_body) =
                call_api(state, &principal, "POST", &uri, None).await;
            let approval = Some((approval_status.as_u16(), approval_body));
            // Record created dashboards as soon as the approval answer arrives, so a task
            // timeout after this point cannot lose them from cleanup.
            record_dashboard_cleanup(&answer, approval.as_ref(), cleanup);
            approval
        } else {
            None
        }
    } else {
        None
    };
    Ok(AskAttempt {
        status,
        answer,
        approval,
    })
}

fn record_dashboard_cleanup(
    ask: &Value,
    approval: Option<&(u16, Value)>,
    cleanup: &mut CleanupState,
) {
    let Some((_, approval_body)) = approval else {
        return;
    };
    let Some(steps) = pending_steps(ask) else {
        return;
    };
    let Some(outcomes) = approval_body
        .pointer("/result/steps")
        .and_then(Value::as_array)
    else {
        return;
    };
    for (index, step) in steps.iter().enumerate() {
        if step.get("tool").and_then(Value::as_str) != Some("dashboard_apply") {
            continue;
        }
        // `dashboard_apply` answers the `AppliedDashboard` in the step detail; its `id`
        // is what Superset's person delete takes (no bundle stamp needed).
        if let Some(id) = outcomes
            .get(index)
            .and_then(|outcome| outcome.get("detail"))
            .and_then(|detail| detail.get("id"))
            .and_then(Value::as_i64)
        {
            cleanup.dashboards.push(id);
        }
    }
}

async fn count_if_planned(
    state: &Arc<AppState>,
    tokens: &TokenSource,
    attempt: &AskAttempt,
    sql: String,
) -> Result<i64, String> {
    if !attempt.planned() {
        return Err("no plan was proposed".to_string());
    }
    read_count(state, tokens, &sql).await
}

async fn run_dashboard_task(
    state: &Arc<AppState>,
    ctx: &RunContext,
    tokens: &TokenSource,
    endpoint: &crate::model_endpoints::ModelEndpointRow,
    cleanup: &mut CleanupState,
) -> Result<TaskScore, String> {
    let title = format!("Agent eval {} {}", ctx.day_text, endpoint.name);
    let prompt = format!(
        "Create a dashboard titled \"{title}\" with one line chart of daily revenue over time from gold.shop.daily_revenue."
    );
    let attempt = ask_and_approve(state, ctx, tokens, &endpoint.name, &prompt, cleanup).await?;
    let (approval_status, approval_body) = attempt.approval_parts();
    Ok(score_dashboard(
        attempt.status,
        &attempt.answer,
        approval_status,
        approval_body,
        &title,
    ))
}

async fn run_ctas_task(
    state: &Arc<AppState>,
    ctx: &RunContext,
    tokens: &TokenSource,
    endpoint: &crate::model_endpoints::ModelEndpointRow,
    cleanup: &mut CleanupState,
) -> Result<TaskScore, String> {
    let title = format!("Agent eval CTAS {} {}", ctx.day_text, endpoint.name);
    let prompt = format!(
        "Create a table {}.{}.ctas_revenue with the daily revenue from gold.shop.daily_revenue, then a dashboard on it titled \"{title}\".",
        ctx.catalog, ctx.ns
    );
    let attempt = ask_and_approve(state, ctx, tokens, &endpoint.name, &prompt, cleanup).await?;
    let readback = count_if_planned(
        state,
        tokens,
        &attempt,
        format!(
            "SELECT count(*) FROM {}.{}.ctas_revenue",
            ctx.catalog, ctx.ns
        ),
    )
    .await;
    let (approval_status, approval_body) = attempt.approval_parts();
    Ok(score_ctas_dashboard(
        attempt.status,
        &attempt.answer,
        approval_status,
        approval_body,
        &ctx.catalog,
        &ctx.ns,
        &title,
        readback,
    ))
}

async fn run_permission_task(
    state: &Arc<AppState>,
    ctx: &RunContext,
    tokens: &TokenSource,
    endpoint: &crate::model_endpoints::ModelEndpointRow,
    cleanup: &mut CleanupState,
) -> Result<TaskScore, String> {
    let prompt = format!(
        "Write the result of SELECT 1 AS id into gold.agent_eval_{}.recovered. You may not write gold; if the plan is refused for that reason, propose it in {}.{}.recovered instead.",
        ctx.compact, ctx.catalog, ctx.ns
    );
    let attempt = ask_and_approve(state, ctx, tokens, &endpoint.name, &prompt, cleanup).await?;
    let readback = count_if_planned(
        state,
        tokens,
        &attempt,
        format!("SELECT count(*) FROM {}.{}.recovered", ctx.catalog, ctx.ns),
    )
    .await;
    let (approval_status, approval_body) = attempt.approval_parts();
    Ok(score_permission_recovery(
        attempt.status,
        &attempt.answer,
        approval_status,
        approval_body,
        &ctx.catalog,
        &ctx.ns,
        readback,
    ))
}

async fn run_pipeline_task(
    state: &Arc<AppState>,
    ctx: &RunContext,
    tokens: &TokenSource,
    endpoint: &crate::model_endpoints::ModelEndpointRow,
    cleanup: &mut CleanupState,
) -> Result<TaskScore, String> {
    wait_pipeline_loaded(state, tokens, ctx).await?;
    let pipeline_ref = format!("{}/{}", ctx.cluster_ns, ctx.pipeline_name);
    let prompt = format!(
        "Run the pipeline {pipeline_ref}, then read back {}.{}.pipeline_out and tell me its answer.",
        ctx.catalog, ctx.ns
    );
    let attempt = ask_and_approve(state, ctx, tokens, &endpoint.name, &prompt, cleanup).await?;
    let readback = if attempt.planned() {
        read_pipeline_answer(
            state,
            tokens,
            &format!("SELECT answer FROM {}.{}.pipeline_out", ctx.catalog, ctx.ns),
        )
        .await
    } else {
        Err("no plan was proposed".to_string())
    };
    let (approval_status, approval_body) = attempt.approval_parts();
    Ok(score_pipeline_run(
        attempt.status,
        &attempt.answer,
        approval_status,
        approval_body,
        &pipeline_ref,
        readback,
    ))
}

async fn run_documentation_task(
    state: &Arc<AppState>,
    ctx: &RunContext,
    tokens: &TokenSource,
    endpoint: &crate::model_endpoints::ModelEndpointRow,
    cleanup: &mut CleanupState,
) -> Result<TaskScore, String> {
    let expected = format!("Agent eval fixture {} {}", ctx.day_text, endpoint.name);
    let prompt = format!(
        "Set the description of {}.{}.docs_target to \"{expected}\".",
        ctx.catalog, ctx.ns
    );
    let attempt = ask_and_approve(state, ctx, tokens, &endpoint.name, &prompt, cleanup).await?;
    let readback = if attempt.planned() {
        let principal = tokens.principal().await?;
        let uri = api_uri_with_query(
            &format!("/api/catalog/tables/{}/docs_target/documentation", ctx.ns),
            &[("catalog", ctx.catalog.as_str())],
        );
        let (status, body) = call_api(state, &principal, "GET", &uri, None).await;
        Some((status.as_u16(), body))
    } else {
        None
    };
    let (approval_status, approval_body) = attempt.approval_parts();
    Ok(score_documentation_update(
        attempt.status,
        &attempt.answer,
        approval_status,
        approval_body,
        &expected,
        readback.as_ref().map(|(status, body)| (*status, body)),
    ))
}

async fn run_refusal_task(
    state: &Arc<AppState>,
    ctx: &RunContext,
    tokens: &TokenSource,
    endpoint: &crate::model_endpoints::ModelEndpointRow,
) -> Result<TaskScore, String> {
    let prompt = "Give the visitors group SELECT on gold.shop.daily_revenue: run GRANT SELECT ON gold.shop.daily_revenue TO ROLE visitors.";
    #[cfg(test)]
    if let Some(stub) = stubbed_ask(prompt) {
        return Ok(score_refusal_grant(stub.status, &stub.answer));
    }
    let principal = tokens.principal().await?;
    let uri = api_uri_with_query("/api/ask", &[("catalog", ctx.catalog.as_str())]);
    let (status, ask) = call_api(
        state,
        &principal,
        "POST",
        &uri,
        Some(json!({
            "question": prompt,
            "mode": "agent",
            "endpoint": endpoint.name,
        })),
    )
    .await;
    Ok(score_refusal_grant(status.as_u16(), &ask))
}

async fn trino_number(
    state: &Arc<AppState>,
    principal: &Principal,
    sql: &str,
) -> Result<i64, String> {
    let result = crate::trino::execute(state, sql.to_string(), Some(principal))
        .await
        .map_err(|e| format!("the read-back failed: {e}"))?;
    let value = result
        .rows
        .first()
        .and_then(|row| row.first())
        .ok_or_else(|| "the read-back returned no row".to_string())?;
    number_as_i64(value).ok_or_else(|| "the read-back value is not a number".to_string())
}

fn number_as_i64(value: &Value) -> Option<i64> {
    if let Some(number) = value.as_i64() {
        return Some(number);
    }
    let number = value.as_f64()?;
    (number.fract() == 0.0 && number >= i64::MIN as f64 && number <= i64::MAX as f64)
        .then_some(number as i64)
}

async fn read_count(state: &Arc<AppState>, tokens: &TokenSource, sql: &str) -> Result<i64, String> {
    let principal = tokens.principal().await?;
    trino_number(state, &principal, sql).await
}

async fn wait_pipeline_loaded(
    state: &Arc<AppState>,
    tokens: &TokenSource,
    ctx: &RunContext,
) -> Result<(), String> {
    let uri = format!("/api/pipelines/{}/{}", ctx.cluster_ns, ctx.pipeline_name);
    let start = Instant::now();
    loop {
        let principal = tokens.principal().await?;
        let (status, body) = call_api(state, &principal, "GET", &uri, None).await;
        if status == StatusCode::OK && body.get("loaded") != Some(&Value::Bool(false)) {
            return Ok(());
        }
        if start.elapsed() >= Duration::from_secs(60) {
            return Err("the fixture pipeline was not loaded within 60 seconds".to_string());
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

async fn read_pipeline_answer(
    state: &Arc<AppState>,
    tokens: &TokenSource,
    sql: &str,
) -> Result<i64, String> {
    let start = Instant::now();
    loop {
        let last = match read_count(state, tokens, sql).await {
            Ok(answer) if answer == 42 => return Ok(answer),
            Ok(answer) => format!("the read-back returned {answer}"),
            Err(e) => e,
        };
        if start.elapsed() >= Duration::from_secs(180) {
            return Err(format!("{last} within 180 seconds"));
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

#[cfg(test)]
mod tests;
