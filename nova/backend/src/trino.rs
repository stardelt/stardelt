//! Submit SQL to Trino, follow the nextUri pagination, return all rows JSON.
//!
//! Trino's HTTP statement protocol returns an initial response with a
//! `nextUri`; the client polls that until the response has no `nextUri`,
//! collecting `data` arrays along the way. We aggregate everything into one
//! response — fine for MVP, fine for queries that return up to a few-thousand
//! rows. Real streaming/cursor support is a future enhancement.

use std::{sync::Arc, time::Duration};

use axum::{
    Json,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::time::sleep;

use crate::{AppState, api_json::ApiJson, jobs};

#[derive(Deserialize, utoipa::ToSchema)]
pub struct QueryRequest {
    /// One SQL statement, run with the caller's identity.
    pub sql: String,
}

#[derive(Serialize, Clone, utoipa::ToSchema)]
pub struct QueryResult {
    pub columns: Vec<Column>,
    /// One array per row, in column order; values are JSON scalars, arrays or objects.
    #[schema(value_type = Vec<Vec<Value>>)]
    pub rows: Vec<Vec<Value>>,
    pub row_count: usize,
    pub query_id: Option<String>,
    /// The engine's statistics object, passed through unchanged.
    #[schema(value_type = Option<Object>)]
    pub stats: Option<Value>,
    /// True when rows were cut at [`MAX_ROWS`] or [`MAX_BYTES`]: the result is a prefix, not the
    /// whole answer. The UI says so instead of showing a silent partial table.
    pub truncated: bool,
}

#[derive(Serialize, Clone, utoipa::ToSchema)]
pub struct Column {
    pub name: String,
    /// The engine's type name, for example `varchar` or `bigint`.
    #[schema(rename = "type")]
    pub r#type: String,
}

#[derive(Deserialize)]
pub(crate) struct TrinoColumn {
    pub(crate) name: String,
    #[serde(rename = "type")]
    pub(crate) ty: String,
}

#[derive(Deserialize)]
pub(crate) struct TrinoResponse {
    pub(crate) id: Option<String>,
    #[serde(rename = "nextUri")]
    pub(crate) next_uri: Option<String>,
    pub(crate) columns: Option<Vec<TrinoColumn>>,
    pub(crate) data: Option<Vec<Vec<Value>>>,
    pub(crate) error: Option<Value>,
    pub(crate) stats: Option<Value>,
}

/// Rows Nova will hold in memory for one query. The page granularity means a
/// result is cut to exactly this many rows, not approximately.
const MAX_ROWS: usize = 50_000;

/// Rough bytes of rows one query (or one statement of the statement API) keeps; past this the result is
/// a prefix and says `truncated`, like [`MAX_ROWS`]: a few very wide rows must not fill the memory.
pub(crate) const MAX_BYTES: usize = 64 * 1024 * 1024;

/// A rough size of a value in memory: enough to bound what is held, not an exact count.
fn value_bytes(value: &Value) -> usize {
    32 + match value {
        Value::String(s) => s.len(),
        Value::Array(a) => a.iter().map(value_bytes).sum(),
        Value::Object(o) => o.iter().map(|(k, v)| k.len() + value_bytes(v)).sum(),
        _ => 0,
    }
}

pub(crate) fn row_bytes(row: &[Value]) -> usize {
    24 + row.iter().map(value_bytes).sum::<usize>()
}

/// Cut `rows` to [`MAX_ROWS`] rows and [`MAX_BYTES`] rough bytes; true when anything was cut. `from` is
/// where the newest page starts in `rows`, and `bytes` counts the rows before it and is updated.
fn apply_row_cap(rows: &mut Vec<Vec<Value>>, from: usize, bytes: &mut usize) -> bool {
    for i in from..rows.len() {
        let size = row_bytes(&rows[i]);
        if i >= MAX_ROWS || *bytes + size > MAX_BYTES {
            rows.truncate(i);
            return true;
        }
        *bytes += size;
    }
    false
}

/// Headers that identify the caller to Trino; identical on the statement POST
/// and every nextUri poll.
///
/// With a forwarded identity the token *is* the user: the platform switch sets
/// `principal-field=sub`, so the engine principal is the person's sub. Sending
/// `X-Trino-User: <preferred_username>` alongside the token would ask Trino to
/// impersonate the username as the sub — refused by the file rules and the OPA
/// bridge (platform#311). The header stays for dev mode, where no token is
/// forwarded and Trino records it as the user.
fn upstream_headers(
    dev_user: &str,
    forward: bool,
    caller: Option<&crate::auth::Principal>,
) -> Vec<(reqwest::header::HeaderName, String)> {
    match crate::auth::upstream_authorization(forward, caller) {
        Some(v) => vec![(reqwest::header::AUTHORIZATION, v)],
        None => {
            let user = caller
                .map(|c| c.identity.display_name.as_str())
                .unwrap_or(dev_user);
            vec![(
                reqwest::header::HeaderName::from_static("x-trino-user"),
                user.to_string(),
            )]
        }
    }
}

/// Attach the caller's identity to a Trino request: the initial POST, every
/// `nextUri` poll and the cancel DELETE all carry the same `X-Trino-User` and
/// the same forwarded `Authorization` (when the platform asked for it).
pub(crate) fn trino_request(
    state: &AppState,
    caller: Option<&crate::auth::Principal>,
    rb: reqwest::RequestBuilder,
) -> reqwest::RequestBuilder {
    let mut req = rb;
    for (k, v) in &upstream_headers(&state.dev_user, state.forward_identity, caller) {
        req = req.header(k, v);
    }
    req
}

/// How long `execute` waits for Trino before giving up (`NOVA_QUERY_TIMEOUT_SECS`,
/// default 300 s). The ingress cuts browser connections at 60 s regardless; the
/// default only matters when that timeout is raised or for in-cluster callers.
fn query_timeout_secs_from(get: impl Fn(&str) -> Option<String>) -> u64 {
    get("NOVA_QUERY_TIMEOUT_SECS")
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(300)
}

fn query_timeout() -> Duration {
    Duration::from_secs(query_timeout_secs_from(|k| std::env::var(k).ok()))
}

/// Cancels the Trino query when it is dropped with a `nextUri` still armed.
///
/// `Drop` cannot be async, so the DELETE is spawned: a dropped future (client
/// disconnect, query timeout) still cancels the query server-side instead of
/// leaving it on the single Trino worker until Trino times out the abandoned
/// client itself. Disarm on every terminal exit — a DELETE against a finished
/// query is a harmless but noisy 404.
struct CancelOnDrop {
    http: reqwest::Client,
    next: Option<String>,
    user: String,
    auth: Option<String>,
}

impl CancelOnDrop {
    fn arm(&mut self, uri: String) {
        self.next = Some(uri);
    }

    fn disarm(&mut self) {
        self.next = None;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(uri) = self.next.take() {
            let http = self.http.clone();
            let user = self.user.clone();
            let auth = self.auth.clone();
            tokio::spawn(async move {
                let _ = cancel_request(&http, uri, &user, auth.as_deref())
                    .send()
                    .await;
            });
        }
    }
}

/// The cancel DELETE carries the same single identity header as the statement POST:
/// the forwarded bearer when the caller has one, `X-Trino-User` in dev mode. Sending
/// both would make the cancel an impersonation request (platform#311).
fn cancel_request(
    http: &reqwest::Client,
    uri: String,
    user: &str,
    auth: Option<&str>,
) -> reqwest::RequestBuilder {
    match auth {
        Some(token) => http
            .delete(uri)
            .header(reqwest::header::AUTHORIZATION, token),
        None => http.delete(uri).header("X-Trino-User", user),
    }
}

/// The engine's `source` for statements Nova runs on its own behalf (loads, transfers); the query
/// log shows it so a person can tell where a statement came from.
const SOURCE_NOVA: &str = "nova";

/// [`statement_post`] with explicit client tags (the MCP tools name their tool and client).
pub(crate) fn statement_post_tagged(
    state: &AppState,
    caller: Option<&crate::auth::Principal>,
    source: &str,
    client_tags: &str,
) -> reqwest::RequestBuilder {
    trino_request(
        state,
        caller,
        state
            .http
            .post(format!("{}/v1/statement", state.trino_url))
            .header("Content-Type", "text/plain")
            .header("X-Trino-Source", source)
            .header("X-Trino-Client-Tags", client_tags),
    )
}

/// The statement POST: the caller's identity plus where the statement comes from. The engine records
/// `source` and the client tag in its query events, and the query log keeps them.
pub(crate) fn statement_post(
    state: &AppState,
    caller: Option<&crate::auth::Principal>,
    source: &str,
) -> reqwest::RequestBuilder {
    statement_post_tagged(state, caller, source, "nova")
}

/// The text of the error when the engine did not answer at all (not a failed statement).
pub const ENGINE_UNREACHABLE: &str = "the query engine is not reachable";

/// The HTTP status for an error from [`execute_from`]: 502 when the engine did not answer,
/// 403 when catalog supervision refused the statement, 400 for a failed statement.
pub fn error_status(message: &str) -> StatusCode {
    if message == ENGINE_UNREACHABLE {
        StatusCode::BAD_GATEWAY
    } else if message.starts_with(crate::catalog::SUPERVISION_REFUSAL_PREFIX) {
        StatusCode::FORBIDDEN
    } else {
        StatusCode::BAD_REQUEST
    }
}

/// Run SQL and return the aggregated result. Used by the query handler and by
/// load/transfer, which issue DDL/DML through the same path.
pub async fn execute(
    state: &AppState,
    sql: String,
    caller: Option<&crate::auth::Principal>,
) -> Result<QueryResult, String> {
    execute_from(state, sql, caller, SOURCE_NOVA).await
}

/// [`execute`] with an explicit `source` (the SQL editor passes `nova-sql-editor`).
pub async fn execute_from(
    state: &AppState,
    sql: String,
    caller: Option<&crate::auth::Principal>,
    source: &str,
) -> Result<QueryResult, String> {
    execute_from_tagged(state, sql, caller, source, "nova").await
}

/// [`execute_from`] with explicit client tags, so the query log says which tool and client asked.
pub async fn execute_from_tagged(
    state: &AppState,
    sql: String,
    caller: Option<&crate::auth::Principal>,
    source: &str,
    client_tags: &str,
) -> Result<QueryResult, String> {
    execute_inner(state, sql, caller, source, client_tags, false).await
}

/// Run SQL a person already approved as a proposal (#4225): identical to [`execute`], except
/// that the direct-editor supervision guard is bypassed (the approver check ran in
/// `agent_actions`). Every other check and the caller's identity are unchanged.
pub async fn execute_approved_sql(
    state: &AppState,
    sql: String,
    caller: Option<&crate::auth::Principal>,
) -> Result<QueryResult, String> {
    execute_inner(state, sql, caller, "nova-agent-action", "nova", true).await
}

async fn execute_inner(
    state: &AppState,
    sql: String,
    caller: Option<&crate::auth::Principal>,
    source: &str,
    client_tags: &str,
    approved: bool,
) -> Result<QueryResult, String> {
    if !approved && let Some(sentence) = crate::catalog::direct_sql_refusal(state, &sql).await {
        return Err(sentence);
    }
    let guard_user = caller
        .map(|c| c.identity.display_name.as_str())
        .unwrap_or(&state.dev_user)
        .to_string();
    let guard_auth = crate::auth::upstream_authorization(state.forward_identity, caller);
    let mut guard = CancelOnDrop {
        http: state.http.clone(),
        next: None,
        user: guard_user,
        auth: guard_auth,
    };

    let request = statement_post_tagged(state, caller, source, client_tags);
    let initial = request.body(sql).send().await.map_err(|e| {
        tracing::warn!(error = %e, "trino request failed");
        ENGINE_UNREACHABLE.to_string()
    })?;

    let mut current: TrinoResponse = decode_answer(initial).await?;

    let mut all_rows: Vec<Vec<Value>> = Vec::new();
    let mut held_bytes = 0usize;
    let mut columns: Vec<Column> = Vec::new();
    let query_id = current.id.clone();
    let mut last_stats: Option<Value> = None;
    let mut truncated = false;
    let mut poll_count = 0usize;

    let timeout = query_timeout();
    let secs = timeout.as_secs();
    let polled = tokio::time::timeout(timeout, async {
        loop {
            if let Some(err) = current.error.take() {
                guard.disarm();
                return Err(client_error(&err));
            }

            if columns.is_empty()
                && let Some(cols) = current.columns.take()
            {
                columns = cols
                    .into_iter()
                    .map(|c| Column {
                        name: c.name,
                        r#type: c.ty,
                    })
                    .collect();
            }

            if let Some(d) = current.data.take() {
                let from = all_rows.len();
                all_rows.extend(d);
                if apply_row_cap(&mut all_rows, from, &mut held_bytes) {
                    truncated = true;
                    // Trino cancels a query on DELETE nextUri: abandon the rest
                    // server-side instead of leaving it RUNNING.
                    if let Some(next) = current.next_uri.take() {
                        let _ = trino_request(state, caller, state.http.delete(&next))
                            .send()
                            .await;
                    }
                    guard.disarm();
                    break;
                }
            }

            if let Some(stats) = current.stats.take() {
                last_stats = Some(stats);
            }

            let Some(next) = current.next_uri.take() else {
                guard.disarm();
                break;
            };

            guard.arm(next.clone());

            let delay_ms = (50u64 + (poll_count as u64) * 25).min(500);
            sleep(Duration::from_millis(delay_ms)).await;
            poll_count += 1;

            // A poll without the caller's identity fails closed: Trino answers
            // 401 and the query surfaces as an error, never as another user's.
            let response = trino_request(state, caller, state.http.get(&next))
                .send()
                .await
                .map_err(|e| {
                    tracing::warn!(error = %e, "trino paginated request failed");
                    ENGINE_UNREACHABLE.to_string()
                })?;
            current = decode_answer(response).await?;
        }
        Ok::<(), String>(())
    })
    .await;

    match polled {
        Err(_) => Err(format!(
            "query exceeded the {secs}s limit and was cancelled"
        )),
        Ok(Err(e)) => Err(e),
        Ok(Ok(())) => Ok(QueryResult {
            row_count: all_rows.len(),
            columns,
            rows: all_rows,
            query_id,
            stats: last_stats,
            truncated,
        }),
    }
}

/// One line for the UI and the activity feed: Trino's `errorName` and its `message`.
///
/// Trino's error document also carries `failureInfo` — the full Java stack, the
/// coordinator and worker URLs, the build — internals no signed-in user needs and which
/// the Query page used to print verbatim. The document is logged once at debug level;
/// the response says what went wrong.
pub(crate) fn client_error(err: &Value) -> String {
    tracing::debug!(error = %err, "trino error");
    let name = err
        .get("errorName")
        .and_then(Value::as_str)
        .unwrap_or("Trino query failed");
    match err.get("message").and_then(Value::as_str) {
        // Trino's message already starts with `line L:C:`, so no location is added.
        Some(message) if !message.trim().is_empty() => {
            scrub_internal(&format!("{name}: {message}"))
        }
        _ => name.to_string(),
    }
}

/// The sentence for an answer that is not Trino's JSON: the status, its content type and the
/// first bytes of the body. Trino answers errors in plain text (`401 … Invalid credentials`),
/// and the body is what names the cause — a proxy page or an HTML gateway is recognised the
/// same way. The body is cut at 200 bytes and its line breaks become spaces, so one refusal is
/// always one line in a log or a UI.
pub(crate) fn refused_answer(
    status: reqwest::StatusCode,
    content_type: Option<&str>,
    body: &str,
) -> String {
    let flat = body.replace(['\n', '\r'], " ");
    // Cut at 200 bytes without splitting a multi-byte character.
    let end = (0..=200.min(flat.len()))
        .rev()
        .find(|&i| flat.is_char_boundary(i))
        .unwrap_or(0);
    let head = &flat[..end];
    match content_type {
        Some(content_type) => {
            format!(
                "the query engine answered HTTP {} {content_type}: {head}",
                status.as_u16()
            )
        }
        None => format!("the query engine answered HTTP {}: {head}", status.as_u16()),
    }
}

/// Decode one statement answer: its JSON, or the sentence that names the refusal.
///
/// The status and the content type are read before the body is consumed, and the body is read
/// as text once, so a plain-text refusal (every wrong-audience, expired or unauthorised token)
/// names itself instead of becoming "malformed Trino response".
async fn decode_answer(response: reqwest::Response) -> Result<TrinoResponse, String> {
    let status = response.status();
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let body = response.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(refused_answer(status, content_type.as_deref(), &body));
    }
    serde_json::from_str::<TrinoResponse>(&body)
        .map_err(|_| refused_answer(status, content_type.as_deref(), &body))
}

/// Replace every URL-shaped token with `<internal>`: Trino's messages can name the
/// worker a task ran on (`http://10.244.0.59:8080/v1/task/...`). No regex crate for
/// this; splitting on whitespace is enough and keeps the dependency set as it is.
fn scrub_internal(message: &str) -> String {
    message
        .split_whitespace()
        .map(|token| {
            if token.starts_with("http://") || token.starts_with("https://") {
                "<internal>"
            } else {
                token
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// The statement without surrounding whitespace and trailing `;`: Trino refuses a
/// trailing `;`, and people (and the CLI) send one.
fn trim_statement(sql: &str) -> String {
    sql.trim().trim_end_matches(';').trim_end().to_string()
}

#[utoipa::path(
    post,
    operation_id = "query_run",
    path = "/api/query",
    tag = "public",
    description = "Run one SQL statement as the caller and return the whole result. Synchronous: the call returns when the query ends. At most 50 000 rows or about 64 MiB of data are returned; past that `truncated` is true and the rows are a prefix.",
    request_body = QueryRequest,
    responses(
        (status = 200, description = "The columns, the rows and the engine's query id", body = QueryResult),
        (status = 400, description = "The statement is empty, was refused or failed in the engine", body = crate::openapi::ErrorResponse),
        (status = 403, description = "A destructive or schema-breaking statement on a production catalog must be approved as a proposal", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The query engine is not reachable", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
    )
)]
pub async fn run_query(
    State(s): State<Arc<AppState>>,
    caller: Option<axum::Extension<crate::auth::Principal>>,
    // The body extractor has to be last: axum consumes the request for it.
    ApiJson(req): ApiJson<QueryRequest>,
) -> Response {
    let sql = trim_statement(&req.sql);
    let title = truncate(&sql, 90);
    let (user, owner) = caller
        .as_ref()
        .map(|c| (c.0.identity.display_name.clone(), c.0.identity.sub.clone()))
        .unwrap_or_else(|| (s.dev_user.clone(), s.dev_user.clone()));

    match execute_from(&s, sql, caller.as_ref().map(|c| &c.0), "nova-sql-editor").await {
        Ok(r) => {
            jobs::record(
                &s.jobs,
                "query",
                title,
                "succeeded",
                r.query_id.clone(),
                Some(r.row_count),
                &user,
                &owner,
            );
            Json(r).into_response()
        }
        Err(e) => {
            jobs::record(
                &s.jobs,
                "query",
                title,
                "failed",
                Some(e.clone()),
                None,
                &user,
                &owner,
            );
            (error_status(&e), Json(serde_json::json!({ "error": e }))).into_response()
        }
    }
}

fn truncate(s: &str, n: usize) -> String {
    let one_line = s.split_whitespace().collect::<Vec<_>>().join(" ");
    if one_line.chars().count() > n {
        format!("{}…", one_line.chars().take(n).collect::<String>())
    } else {
        one_line
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trim_statement_drops_the_trailing_semicolon() {
        assert_eq!(trim_statement("SELECT 1;"), "SELECT 1");
        assert_eq!(trim_statement("  SELECT 1 ;  \n"), "SELECT 1");
        assert_eq!(trim_statement("SELECT ';'"), "SELECT ';'");
    }

    /// Shaped like a real Trino `TABLE_NOT_FOUND` answer, `failureInfo.stack` included.
    fn table_not_found() -> Value {
        serde_json::json!({
            "errorCode": 46,
            "errorLocation": { "lineNumber": 1, "columnNumber": 15 },
            "errorName": "TABLE_NOT_FOUND",
            "errorType": "USER_ERROR",
            "message": "line 1:15: Table 'warehouse.demo.nonexistent_tbl' does not exist",
            "failureInfo": {
                "type": "io.trino.sql.analyzer.SemanticExceptions$SemanticException",
                "message": "line 1:15: Table 'warehouse.demo.nonexistent_tbl' does not exist",
                "stack": [
                    "io.trino.sql.analyzer.SemanticExceptions.semanticException(SemanticExceptions.java:58)",
                    "io.trino.sql.analyzer.Analyzer.analyze(Analyzer.java:123)",
                    "io.trino.execution.QueryStateMachine$State.execute(QueryStateMachine.java:456)"
                ],
                "suppressed": [],
                "errorLocation": { "lineNumber": 1, "columnNumber": 15 }
            }
        })
    }

    #[test]
    fn client_error_keeps_message_and_drops_stack() {
        let out = client_error(&table_not_found());
        assert_eq!(
            out,
            "TABLE_NOT_FOUND: line 1:15: Table 'warehouse.demo.nonexistent_tbl' does not exist"
        );
        assert!(!out.contains("io.trino."), "stack leaked: {out}");
        assert!(!out.contains("failureInfo"), "raw document leaked: {out}");
    }

    #[test]
    fn a_client_error_document_is_unchanged() {
        // The JSON path keeps its `NAME: message` sentence; the new helper does not take over.
        assert_eq!(
            client_error(&table_not_found()),
            "TABLE_NOT_FOUND: line 1:15: Table 'warehouse.demo.nonexistent_tbl' does not exist"
        );
    }

    #[test]
    fn a_plain_text_refusal_names_status_body_and_type() {
        assert_eq!(
            refused_answer(
                StatusCode::UNAUTHORIZED,
                Some("text/plain;charset=utf-8"),
                "Invalid credentials"
            ),
            "the query engine answered HTTP 401 text/plain;charset=utf-8: Invalid credentials"
        );
    }

    #[test]
    fn a_refusal_body_is_cut_and_flattened() {
        let body = format!("Invalid credentials\n{}", "x".repeat(500));
        let out = refused_answer(StatusCode::UNAUTHORIZED, None, &body);
        let head = out
            .strip_prefix("the query engine answered HTTP 401: ")
            .expect("the status is named");
        assert!(!out.contains('\n'), "one refusal is one line: {out}");
        assert!(head.len() <= 200, "body was not cut: {} bytes", head.len());
        assert!(
            head.starts_with("Invalid credentials "),
            "the line break did not become a space: {head}"
        );
        assert!(!head.contains('\n'));
    }

    #[test]
    fn an_empty_refusal_body_ends_after_the_status() {
        assert_eq!(
            refused_answer(StatusCode::BAD_GATEWAY, None, ""),
            "the query engine answered HTTP 502: "
        );
    }

    #[test]
    fn client_error_falls_back_when_trino_is_terse() {
        assert_eq!(
            client_error(&serde_json::json!({ "errorName": "SYNTAX_ERROR" })),
            "SYNTAX_ERROR"
        );
        assert_eq!(
            client_error(&serde_json::json!({})),
            "Trino query failed",
            "an error document Nova cannot read still yields one line"
        );
    }

    #[test]
    fn an_unreachable_engine_is_a_bad_gateway() {
        assert_eq!(error_status(ENGINE_UNREACHABLE), StatusCode::BAD_GATEWAY);
    }

    #[test]
    fn a_failed_statement_stays_a_bad_request() {
        assert_eq!(
            error_status("line 1:8: Column 'x' cannot be resolved"),
            StatusCode::BAD_REQUEST
        );
    }

    #[test]
    fn scrub_internal_hides_urls() {
        assert_eq!(
            scrub_internal("Error fetching http://10.244.0.59:8080/v1/task/x: boom"),
            "Error fetching <internal> boom"
        );
        assert_eq!(
            scrub_internal("see https://trino.example/v1/info now"),
            "see <internal> now"
        );
        assert_eq!(scrub_internal("plain message"), "plain message");
    }

    #[test]
    fn client_error_scrubs_urls_inside_the_message() {
        let err = serde_json::json!({
            "errorName": "WORKER_FAILURE",
            "message": "Error fetching http://10.244.0.59:8080/v1/task/x: 503",
        });
        let out = client_error(&err);
        assert_eq!(out, "WORKER_FAILURE: Error fetching <internal> 503");
        assert!(!out.contains("10.244.0.59"), "pod IP leaked: {out}");
    }

    use crate::auth::{Identity, Principal, Secret};

    fn alice(token: Option<&str>) -> Principal {
        Principal {
            identity: Identity {
                sub: "s".into(),
                display_name: "alice".into(),
                email: None,
                name: None,
                groups: vec![],
                roles: vec![],
                groups_overage: false,
                is_admin: false,
            },
            via: "session",
            access_token: token.map(Secret::new),
            client_id: None,
        }
    }

    fn test_state(forward: bool, dev_user: &str) -> AppState {
        AppState {
            dev_user: dev_user.into(),
            auth_dev: false,
            default_theme: "graphite",
            trino_url: "http://trino:8080".into(),
            lakekeeper_url: "http://lakekeeper:8181".into(),
            shared_accounts: vec![],
            // No catalog client in these tests: Lakekeeper is called as before (#222).
            catalog_token: None,
            exchange: None,
            superset_url: "http://superset:8088".into(),
            superset_api_url: "http://superset:8088".into(),
            superset: None,
            superset_exchange: None,
            jupyterhub_url: "http://proxy-public:80".into(),
            warehouse_name: "warehouse".into(),
            stage_name: None,
            stage_kind: "dev",
            stages: Vec::new(),
            catalog_ids: std::sync::RwLock::new(std::collections::HashMap::new()),
            catalog_access: std::sync::Mutex::new(std::collections::HashMap::new()),
            catalog_access_inflight: std::sync::Mutex::new(std::collections::HashMap::new()),
            catalog_metrics: std::sync::Mutex::new(std::collections::HashMap::new()),
            metrics_in_flight: std::sync::Mutex::new(std::collections::HashSet::new()),
            metrics_round: tokio::sync::Mutex::new(()),
            metrics_refresh: std::sync::Mutex::new(None),
            catalog_layers: std::sync::Mutex::new(None),
            principal_owners: std::sync::Mutex::new(None),
            http: reqwest::Client::new(),
            forward_identity: forward,
            redact_query_log_literals: false,
            showback: None,
            mcp: None,
            auth: None,
            agent_write_groups: Vec::new(),
            jobs: std::sync::Mutex::new(Vec::new()),
            kube: None,
            agent_image: None,
            agent_door: None,
            workloads: crate::cluster::WorkloadCache::default(),
            admin_console_url: None,
            db: None,
            store: None,
            break_glass_reads: std::sync::Mutex::new(std::collections::HashMap::new()),
            run_starts: std::sync::Mutex::new(std::collections::HashMap::new()),
            pipeline_creates: std::sync::Mutex::new(std::collections::HashMap::new()),
            catalog_access_changes: std::sync::Mutex::new(std::collections::HashMap::new()),
            team_creates: std::sync::Mutex::new(std::collections::HashMap::new()),
            airflow: None,
            table_locks: std::sync::Mutex::new(std::collections::HashMap::new()),
            people_touched: std::sync::Mutex::new(std::collections::HashMap::new()),
            notebooks: None,
            volume_store: None,
            volume_link_key: [0u8; 32],
            workspace: None,
            statements: Default::default(),
        }
    }

    #[test]
    fn headers_without_caller_use_dev_user() {
        let h = upstream_headers("dev", true, None);
        assert_eq!(h.len(), 1);
        assert_eq!(h[0].0.as_str(), "x-trino-user");
        assert_eq!(h[0].1, "dev");
    }

    #[test]
    fn headers_forward_the_token_only_when_asked() {
        let p = alice(Some("t"));
        // With a forwarded token the sub is the engine user; an X-Trino-User header
        // would be an impersonation request (platform#311), so it must not be sent.
        let on = upstream_headers("dev", true, Some(&p));
        assert_eq!(on.len(), 1);
        assert_eq!(on[0].0, reqwest::header::AUTHORIZATION);
        assert_eq!(on[0].1, "Bearer t");

        let off = upstream_headers("dev", false, Some(&p));
        assert_eq!(off.len(), 1);
        assert_eq!(off[0].0.as_str(), "x-trino-user");
        assert_eq!(off[0].1, "alice");
    }

    #[test]
    fn cancel_on_drop_sends_bearer_without_user() {
        let client = reqwest::Client::new();
        let req = cancel_request(&client, "http://example/".into(), "alice", Some("Bearer t"))
            .build()
            .unwrap();
        assert!(req.headers().get("x-trino-user").is_none());
        assert_eq!(req.headers().get("authorization").unwrap(), "Bearer t");

        let dev = cancel_request(&client, "http://example/".into(), "dev", None)
            .build()
            .unwrap();
        assert_eq!(dev.headers().get("x-trino-user").unwrap(), "dev");
        assert!(dev.headers().get("authorization").is_none());
    }

    #[test]
    fn dev_mode_still_sends_the_user_header() {
        // No bearer forwarded: Trino has no authentication and trusts the header.
        let h = upstream_headers("dev", false, Some(&alice(Some("t"))));
        assert_eq!(h.len(), 1);
        assert_eq!(h[0].0.as_str(), "x-trino-user");
        assert_eq!(h[0].1, "alice");

        // Nobody signed in: the dev user.
        let h = upstream_headers("dev", true, None);
        assert_eq!(h.len(), 1);
        assert_eq!(h[0].1, "dev");
    }

    #[test]
    fn the_statement_post_names_its_source_and_the_nova_tag() {
        let state = test_state(true, "dev");
        let p = alice(Some("t"));
        let req = statement_post(&state, Some(&p), "nova-sql-editor")
            .build()
            .unwrap();
        assert_eq!(req.method(), reqwest::Method::POST);
        assert!(req.url().path().ends_with("/v1/statement"));
        assert_eq!(
            req.headers().get("x-trino-source").unwrap(),
            "nova-sql-editor"
        );
        assert_eq!(req.headers().get("x-trino-client-tags").unwrap(), "nova");
        // A forwarded token is the identity; no impersonation header (platform#311).
        assert!(req.headers().get("x-trino-user").is_none());
        assert_eq!(req.headers().get("authorization").unwrap(), "Bearer t");
        assert_eq!(req.headers().get("content-type").unwrap(), "text/plain");

        // Polls and cancels carry the identity but not the source (the engine takes it from the POST).
        let poll = trino_request(&state, Some(&p), state.http.get("http://example/"))
            .build()
            .unwrap();
        assert!(poll.headers().get("x-trino-source").is_none());

        // Everything Nova runs for itself reports the generic source.
        let own = statement_post(&state, None, SOURCE_NOVA).build().unwrap();
        assert_eq!(own.headers().get("x-trino-source").unwrap(), "nova");
    }

    #[test]
    fn a_tagged_statement_carries_its_tool_and_client() {
        let state = test_state(true, "dev");
        let req = statement_post_tagged(
            &state,
            None,
            "stardelt-mcp",
            "nova,tool=sql_read,client=stardelt-mcp",
        )
        .build()
        .unwrap();
        assert_eq!(req.headers().get("x-trino-source").unwrap(), "stardelt-mcp");
        assert_eq!(
            req.headers().get("x-trino-client-tags").unwrap(),
            "nova,tool=sql_read,client=stardelt-mcp"
        );
        // The untagged twin is unchanged.
        let plain = statement_post(&state, None, SOURCE_NOVA).build().unwrap();
        assert_eq!(plain.headers().get("x-trino-client-tags").unwrap(), "nova");
    }

    #[test]
    fn trino_request_adds_authorization_when_forwarding() {
        let state = test_state(true, "dev");
        let p = alice(Some("t"));
        let req = trino_request(&state, Some(&p), state.http.get("http://example/"))
            .build()
            .unwrap();
        assert!(
            req.headers().get("x-trino-user").is_none(),
            "a forwarded token must not be combined with an impersonation header"
        );
        assert_eq!(
            req.headers().get(reqwest::header::AUTHORIZATION).unwrap(),
            "Bearer t"
        );

        // Forwarding off: same user, no bearer.
        let off_state = test_state(false, "dev");
        let req = trino_request(&off_state, Some(&p), off_state.http.get("http://example/"))
            .build()
            .unwrap();
        assert_eq!(req.headers().get("x-trino-user").unwrap(), "alice");
        assert!(req.headers().get(reqwest::header::AUTHORIZATION).is_none());

        // No caller: dev user, no bearer even when forwarding is on.
        let req = trino_request(&state, None, state.http.get("http://example/"))
            .build()
            .unwrap();
        assert_eq!(req.headers().get("x-trino-user").unwrap(), "dev");
        assert!(req.headers().get(reqwest::header::AUTHORIZATION).is_none());
    }

    #[test]
    fn query_timeout_defaults_to_300s() {
        assert_eq!(query_timeout_secs_from(|_| None), 300);
        assert_eq!(
            query_timeout_secs_from(|k| (k == "NOVA_QUERY_TIMEOUT_SECS").then(|| "45".to_string())),
            45
        );
        // Garbage and zero fail closed to the default / stay positive.
        assert_eq!(
            query_timeout_secs_from(|_| Some("not-a-number".into())),
            300
        );
        assert_eq!(query_timeout_secs_from(|_| Some("0".into())), 300);
    }

    #[test]
    fn row_cap_cuts_to_exactly_max_rows() {
        let mut big: Vec<Vec<Value>> = (0..55_000).map(|i| vec![serde_json::json!(i)]).collect();
        let mut bytes = 0;
        assert!(apply_row_cap(&mut big, 0, &mut bytes));
        assert_eq!(big.len(), MAX_ROWS);

        let mut small: Vec<Vec<Value>> = (0..10).map(|i| vec![serde_json::json!(i)]).collect();
        let mut bytes = 0;
        assert!(!apply_row_cap(&mut small, 0, &mut bytes));
        assert_eq!(small.len(), 10);
        assert_eq!(bytes, small.iter().map(|r| row_bytes(r)).sum::<usize>());
    }

    #[tokio::test]
    async fn a_query_whose_rows_pass_the_byte_budget_over_two_pages_is_cut_and_says_so() {
        let wide = serde_json::json!("x".repeat(1024 * 1024));
        let rows: Vec<Vec<Value>> = (0..40).map(|_| vec![wide.clone()]).collect();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let first = serde_json::json!({
            "id": "q1", "nextUri": format!("{base}/v1/statement/q1/1"),
            "columns": [{ "name": "x", "type": "varchar" }], "data": rows,
        });
        let second = serde_json::json!({ "id": "q1", "data": rows });
        let engine = axum::Router::new()
            .route(
                "/v1/statement",
                axum::routing::post(move || {
                    let page = first.clone();
                    async move { axum::Json(page) }
                }),
            )
            .route(
                "/v1/statement/q1/1",
                axum::routing::get(move || {
                    let page = second.clone();
                    async move { axum::Json(page) }
                }),
            );
        tokio::spawn(async move { axum::serve(listener, engine).await.unwrap() });
        let state = crate::router_tests::test_state_with_trino(&base);
        let result = execute(&state, "select x".into(), None).await.unwrap();
        assert!(result.truncated);
        assert_eq!(result.rows.len(), MAX_BYTES / row_bytes(&[wide]));
        assert_eq!(result.row_count, result.rows.len());
    }

    #[test]
    fn rows_past_the_byte_budget_are_cut_across_pages() {
        let wide = serde_json::json!("x".repeat(1024 * 1024));
        let each = row_bytes(std::slice::from_ref(&wide));
        let per_page = MAX_BYTES / each / 2 + 1;
        let mut rows: Vec<Vec<Value>> = (0..per_page).map(|_| vec![wide.clone()]).collect();
        let mut bytes = 0;
        assert!(!apply_row_cap(&mut rows, 0, &mut bytes));
        assert_eq!(rows.len(), per_page);

        let from = rows.len();
        rows.extend((0..per_page).map(|_| vec![wide.clone()]));
        assert!(apply_row_cap(&mut rows, from, &mut bytes));
        assert_eq!(rows.len(), MAX_BYTES / each);
        assert!(bytes <= MAX_BYTES);
    }

    #[tokio::test]
    async fn direct_schema_breaking_sql_on_a_production_catalog_is_refused_before_the_engine() {
        let kube = crate::router_tests::fake_catalogs(vec![serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Catalog",
            "metadata": { "name": "gold" },
            "spec": { "supervision": "production" }
        })])
        .await;
        let state = crate::router_tests::test_state_with_kube(kube);

        let err = execute(&state, "DROP TABLE gold.shop.orders".into(), None)
            .await
            .err()
            .expect("a direct destructive statement on production is refused");
        assert!(
            err.starts_with(crate::catalog::SUPERVISION_REFUSAL_PREFIX),
            "{err}"
        );
        assert_eq!(
            err,
            "catalog supervision: a destructive or schema-breaking statement on the production catalog gold must be approved as a proposal"
        );
        assert_eq!(error_status(&err), StatusCode::FORBIDDEN);
        assert_eq!(error_status(ENGINE_UNREACHABLE), StatusCode::BAD_GATEWAY);

        // A read on the same catalog passes the guard and reaches the unreachable engine.
        let err = execute(&state, "SELECT * FROM gold.shop.orders".into(), None)
            .await
            .err()
            .expect("the engine is unreachable");
        assert_eq!(err, ENGINE_UNREACHABLE);
    }

    #[tokio::test]
    async fn approved_sql_bypasses_the_direct_editor_supervision_guard() {
        let kube = crate::router_tests::fake_catalogs(vec![serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Catalog",
            "metadata": { "name": "gold" },
            "spec": { "supervision": "production" }
        })])
        .await;
        let state = crate::router_tests::test_state_with_kube(kube);
        let err = execute_approved_sql(&state, "DROP TABLE gold.shop.orders".into(), None)
            .await
            .err()
            .expect("the engine is unreachable");
        assert_eq!(
            err, ENGINE_UNREACHABLE,
            "the approval check ran earlier; execute_approved_sql keeps only the engine call"
        );
    }
}
