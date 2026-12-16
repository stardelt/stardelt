//! The administrator's audit view of the hosted MCP endpoint (design agent-access.md §4, T7).
//! One row per tool call, written from `mcp.rs` after the call; the tracing line stays. Reads
//! newest first, administrators only (`admin_router()` puts `auth::require_admin` in front).
//!
//! Since nova#2471 a row also carries the tool's class, what it touched, and — for the in-Nova
//! Agent — the conversation and the model endpoint; and [`mine`] lets a person read their own
//! trail without an administrator.

use std::sync::Arc;
use std::time::Duration;

use axum::{
    Extension, Json,
    extract::{Query, State},
    http::{HeaderValue, header},
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgPool};
use tracing::{info, warn};
use utoipa::ToSchema;

use crate::AppState;
use crate::auth::Principal;
use crate::saved_queries::{store_failed, unavailable};

/// How long rows are kept when `NOVA_MCP_AUDIT_RETENTION_DAYS` is not set.
const DEFAULT_RETENTION_DAYS: i64 = 30;

/// How often old rows are removed.
const PURGE_EVERY: Duration = Duration::from_secs(3600);

const DEFAULT_LIMIT: i64 = 50;
const MAX_LIMIT: i64 = 500;

/// One recorded call. `atMs` is epoch milliseconds, like every other time in Nova's API.
///
/// Since nova#2471 (D2) a row also says what kind of call it was (`class`), what it touched
/// (`target`), and — for the in-Nova Agent — the conversation the call belongs to, the model
/// endpoint that answered and the mode the question was answered in (#2874). A row written
/// before that change has `None` there. Arguments and results are still never stored.
#[derive(Debug, Serialize, FromRow, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct McpCall {
    pub at_ms: i64,
    pub sub: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client: Option<String>,
    pub tool: String,
    pub status: String,
    pub duration_ms: i64,
    pub arguments_sha256: String,
    /// The tool's kind: `read`, `metadata`, `change`, `data`, `destructive` or `execute`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub class: Option<String>,
    /// What the call touched, in words: `bronze.shop.customers`, `pipeline demo/shop-1-bronze`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    /// The Agent conversation the call belongs to, when an agent made it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub conversation_id: Option<i64>,
    /// The model endpoint that asked, when an agent made the call.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// The mode the question was answered in (`ask` or `agent`; `sql` makes no tool call),
    /// when an agent made the call and the mode is known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    /// The `agent_action` approval this step ran under (stardelt/stardelt#2877); `None`
    /// for every other call. Arguments and results are still never stored.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approval_id: Option<String>,
}

/// The columns every read of `mcp_call` answers, so `list` and `mine` report one shape.
const COLUMNS: &str = "(extract(epoch FROM at) * 1000)::bigint AS at_ms, sub, client, tool, status, \
     duration_ms, arguments_sha256, class, target, conversation_id, endpoint, mode, \
     approval_id::text AS approval_id";

#[derive(Debug, Deserialize)]
pub(crate) struct AuditParams {
    limit: Option<i64>,
    sub: Option<String>,
    tool: Option<String>,
}

/// The answer of `GET /api/admin/mcp-audit`: the calls, newest first.
#[derive(Debug, Serialize, ToSchema)]
pub struct McpCalls {
    pub calls: Vec<McpCall>,
}

/// One call to store, as `mcp.rs` knows it when the tool has answered (nova#2471).
pub(crate) struct CallRecord<'a> {
    pub sub: &'a str,
    pub client: Option<&'a str>,
    pub tool: &'a str,
    pub status: &'a str,
    pub duration_ms: u64,
    pub arguments_sha256: &'a str,
    /// The tool's kind (D3): `read`, `metadata`, `change`, `data`, `destructive` or `execute`.
    pub class: &'a str,
    /// What the call touched (D3), or `None`.
    pub target: Option<&'a str>,
    /// The Agent conversation, when an agent made the call.
    pub conversation_id: Option<i64>,
    /// The model endpoint that asked, when an agent made the call.
    pub endpoint: Option<&'a str>,
    /// The mode the question was answered in (`ask` or `agent`), when known.
    pub mode: Option<&'a str>,
    /// The `agent_action` approval this step ran under (stardelt/stardelt#2877).
    pub approval_id: Option<&'a str>,
}

/// Best effort: a failed insert must never fail the tool call.
pub(crate) async fn record(pool: &PgPool, call: CallRecord<'_>) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO mcp_call (sub, client, tool, status, duration_ms, arguments_sha256, class, \
            target, conversation_id, endpoint, mode, approval_id) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::uuid)",
    )
    .bind(call.sub)
    .bind(call.client)
    .bind(call.tool)
    .bind(call.status)
    .bind(i64::try_from(call.duration_ms).unwrap_or(i64::MAX))
    .bind(call.arguments_sha256)
    .bind(call.class)
    .bind(call.target)
    .bind(call.conversation_id)
    .bind(call.endpoint)
    .bind(call.mode)
    .bind(call.approval_id)
    .execute(pool)
    .await
    .map(|_| ())
}

#[utoipa::path(
    get,
    operation_id = "admin_mcp_audit",
    path = "/api/admin/mcp-audit",
    tag = "internal",
    description = "The last calls of the hosted MCP endpoint (`/mcp`), newest first: when, the signed-in subject, the client id (`azp`), the tool, its class (`read`, `metadata`, `change`, `data`, `destructive` or `execute`), what it touched, the status, the duration and a SHA-256 of the arguments — never the arguments themselves, and never a result. The in-Nova Agent's calls also name the conversation, the model endpoint and the mode (`ask` or `agent`). `limit` is 1 to 500 (50 by default); `sub` and `tool` narrow by exact match. Administrator-only; a non-administrator answers 403 `this view is for platform administrators`. Without a state store the answer is 503. Answers `Cache-Control: no-store`.",
    params(
        ("limit" = Option<i64>, Query, description = "How many calls, 1 to 500 (default 50)"),
        ("sub" = Option<String>, Query, description = "Only this subject"),
        ("tool" = Option<String>, Query, description = "Only this tool"),
    ),
    responses(
        (status = 200, description = "The calls, newest first", body = McpCalls),
        (status = 401, description = "No session", body = crate::openapi::ErrorResponse),
        (status = 403, description = "The caller is not a platform administrator", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Nova has no state store", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn list(
    State(state): State<Arc<AppState>>,
    Query(params): Query<AuditParams>,
) -> Response {
    let Some(pool) = state.db.as_ref() else {
        return unavailable();
    };
    let limit = params.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT);
    let rows: Result<Vec<McpCall>, sqlx::Error> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {COLUMNS} FROM mcp_call \
         WHERE ($1::text IS NULL OR sub = $1) AND ($2::text IS NULL OR tool = $2) \
         ORDER BY at DESC LIMIT $3"
    )))
    .bind(params.sub.as_deref())
    .bind(params.tool.as_deref())
    .bind(limit)
    .fetch_all(pool)
    .await;
    match rows {
        Ok(calls) => (
            [(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))],
            Json(McpCalls { calls }),
        )
            .into_response(),
        Err(e) => store_failed(e),
    }
}

/// What `GET /api/agent-calls` narrows by.
#[derive(Debug, Deserialize)]
pub(crate) struct MineParams {
    limit: Option<i64>,
}

#[utoipa::path(
    get,
    operation_id = "agent_calls",
    path = "/api/agent-calls",
    tag = "public",
    description = "The caller's own agent trail (nova#2471, D6): every tool call through the hosted MCP endpoint made as this person, newest first — when, the client id (`azp`), the tool, its class (`read`, `metadata`, `change`, `data`, `destructive` or `execute`), what it touched (`target`), the status, the duration, a SHA-256 of the arguments (never the arguments themselves or a result), and — for the in-Nova Agent — the conversation, the model endpoint and the mode (`ask` or `agent`). Only the caller's own rows, whatever `sub` they ask for. `limit` is 1 to 500 (50 by default). Without a state store the answer is 503. Answers `Cache-Control: no-store`.",
    params(
        ("limit" = Option<i64>, Query, description = "How many calls, 1 to 500 (default 50)"),
    ),
    responses(
        (status = 200, description = "The caller's own calls, newest first", body = McpCalls),
        (status = 401, description = "No session", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Nova has no state store", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn mine(
    State(state): State<Arc<AppState>>,
    caller: Option<Extension<Principal>>,
    Query(params): Query<MineParams>,
) -> Response {
    let Some(pool) = state.db.as_ref() else {
        return unavailable();
    };
    let sub = caller
        .as_ref()
        .map(|caller| caller.0.identity.sub.clone())
        .unwrap_or_else(|| state.dev_user.clone());
    let limit = params.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT);
    let rows: Result<Vec<McpCall>, sqlx::Error> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT {COLUMNS} FROM mcp_call WHERE sub = $1 ORDER BY at DESC LIMIT $2"
    )))
    .bind(&sub)
    .bind(limit)
    .fetch_all(pool)
    .await;
    match rows {
        Ok(calls) => (
            [(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))],
            Json(McpCalls { calls }),
        )
            .into_response(),
        Err(e) => store_failed(e),
    }
}

/// Remove old rows once an hour for as long as Nova runs.
pub(crate) fn spawn_retention(pool: PgPool) {
    let days = retention_days_from(|name| std::env::var(name).ok());
    let Some(days) = days else {
        info!("mcp audit retention is off (NOVA_MCP_AUDIT_RETENTION_DAYS=0)");
        return;
    };
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(PURGE_EVERY);
        loop {
            tick.tick().await;
            match purge(&pool, days).await {
                Ok(0) => {}
                Ok(rows) => info!(rows, days, "removed old mcp call rows"),
                Err(e) => warn!(error = %e, "mcp audit purge failed"),
            }
        }
    });
}

/// Delete the rows older than `days`.
pub(crate) async fn purge(pool: &PgPool, days: i64) -> sqlx::Result<u64> {
    let result =
        sqlx::query("DELETE FROM mcp_call WHERE at < now() - make_interval(days => $1::int)")
            .bind(days as i32)
            .execute(pool)
            .await?;
    Ok(result.rows_affected())
}

/// Retention from the environment: unset or unparsable gives the default, `0` switches the
/// purge off (`None`), anything else is the number of days.
fn retention_days_from(get: impl Fn(&str) -> Option<String>) -> Option<i64> {
    match get("NOVA_MCP_AUDIT_RETENTION_DAYS").map(|v| v.trim().to_string()) {
        None => Some(DEFAULT_RETENTION_DAYS),
        Some(v) if v.is_empty() => Some(DEFAULT_RETENTION_DAYS),
        Some(v) => match v.parse::<i64>() {
            Ok(0) => None,
            Ok(days) if days > 0 => Some(days),
            _ => {
                warn!(value = %v, "the NOVA_MCP_AUDIT_RETENTION_DAYS value is not a positive number; using the default");
                Some(DEFAULT_RETENTION_DAYS)
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::test_support::migrated_pool;

    /// A call with only the fields the tests do not vary: no target, no agent.
    fn plain<'a>(sub: &'a str, tool: &'a str) -> CallRecord<'a> {
        CallRecord {
            sub,
            client: None,
            tool,
            status: "ok",
            duration_ms: 1,
            arguments_sha256: "aa",
            class: "read",
            target: None,
            conversation_id: None,
            endpoint: None,
            mode: None,
            approval_id: None,
        }
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn a_recorded_call_is_readable() {
        let pool = migrated_pool().await;
        record(
            &pool,
            CallRecord {
                sub: "alice",
                client: Some("stardelt-mcp"),
                tool: "sql_read",
                status: "ok",
                duration_ms: 7,
                arguments_sha256: "abc",
                class: "read",
                target: Some("bronze.shop.customers"),
                conversation_id: None,
                endpoint: None,
                mode: None,
                approval_id: None,
            },
        )
        .await
        .unwrap();
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM mcp_call")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 1);
        let (sub, client, tool, status, duration_ms, arguments_sha256): (
            String,
            Option<String>,
            String,
            String,
            i64,
            String,
        ) = sqlx::query_as(
            "SELECT sub, client, tool, status, duration_ms, arguments_sha256 FROM mcp_call",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(sub, "alice");
        assert_eq!(client.as_deref(), Some("stardelt-mcp"));
        assert_eq!(tool, "sql_read");
        assert_eq!(status, "ok");
        assert_eq!(duration_ms, 7);
        assert_eq!(arguments_sha256, "abc");
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn a_recorded_agent_call_keeps_class_target_and_conversation() {
        let pool = migrated_pool().await;
        record(
            &pool,
            CallRecord {
                sub: "alice",
                client: Some("nova-agent"),
                tool: "table_documentation",
                status: "ok",
                duration_ms: 3,
                arguments_sha256: "def",
                class: "read",
                target: Some("bronze.shop.customers"),
                conversation_id: Some(42),
                endpoint: Some("shop-model"),
                mode: Some("agent"),
                approval_id: None,
            },
        )
        .await
        .unwrap();
        let stored: (Option<String>, Option<String>, Option<i64>, Option<String>) = sqlx::query_as(
            "SELECT class, target, conversation_id, endpoint FROM mcp_call WHERE sub = 'alice'",
        )
        .fetch_one(&pool)
        .await
        .expect("the stored row");
        assert_eq!(stored.0.as_deref(), Some("read"));
        assert_eq!(stored.1.as_deref(), Some("bronze.shop.customers"));
        assert_eq!(stored.2, Some(42));
        assert_eq!(stored.3.as_deref(), Some("shop-model"));
        // The answer carries the same four fields under the API's camelCase names.
        let response = list(
            State(crate::router_tests::test_state_with_db(Some(pool.clone()))),
            Query(AuditParams {
                limit: None,
                sub: None,
                tool: None,
            }),
        )
        .await;
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("a body");
        let body: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(body["calls"][0]["class"], "read");
        assert_eq!(body["calls"][0]["target"], "bronze.shop.customers");
        assert_eq!(body["calls"][0]["conversationId"], 42);
        assert_eq!(body["calls"][0]["endpoint"], "shop-model");
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn mcp_call_records_the_mode() {
        let pool = migrated_pool().await;
        record(
            &pool,
            CallRecord {
                mode: Some("ask"),
                ..plain("alice", "sql_read")
            },
        )
        .await
        .unwrap();
        let stored: Option<String> =
            sqlx::query_scalar("SELECT mode FROM mcp_call WHERE sub = 'alice'")
                .fetch_one(&pool)
                .await
                .expect("the stored row");
        assert_eq!(stored.as_deref(), Some("ask"));
        // The answer carries it too, and a row without one leaves the key out.
        let response = mine(
            State(crate::router_tests::test_state_with_db(Some(pool.clone()))),
            Some(Extension(Principal {
                identity: crate::auth::Identity::dev_admin("alice"),
                via: "bearer",
                access_token: None,
                client_id: None,
            })),
            Query(MineParams { limit: None }),
        )
        .await;
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("a body");
        let body: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(body["calls"][0]["mode"], "ask");
        record(&pool, plain("bob", "sql_read")).await.unwrap();
        let response = mine(
            State(crate::router_tests::test_state_with_db(Some(pool.clone()))),
            Some(Extension(Principal {
                identity: crate::auth::Identity::dev_admin("bob"),
                via: "bearer",
                access_token: None,
                client_id: None,
            })),
            Query(MineParams { limit: None }),
        )
        .await;
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("a body");
        let body: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert!(
            body["calls"][0].get("mode").is_none(),
            "no mode, no key: {body}"
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn mine_answers_only_the_callers_rows() {
        let pool = migrated_pool().await;
        record(&pool, plain("alice", "sql_read")).await.unwrap();
        record(&pool, plain("bob", "sql_read")).await.unwrap();
        record(&pool, plain("alice", "catalog_list")).await.unwrap();
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let alice = Principal {
            identity: crate::auth::Identity::dev_admin("alice"),
            via: "bearer",
            access_token: None,
            client_id: None,
        };
        let response = mine(
            State(state),
            Some(Extension(alice)),
            Query(MineParams { limit: None }),
        )
        .await;
        assert_eq!(
            response.headers().get(header::CACHE_CONTROL),
            Some(&HeaderValue::from_static("no-store"))
        );
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("a body");
        let body: serde_json::Value = serde_json::from_slice(&body).expect("json");
        let calls = body["calls"].as_array().expect("calls");
        assert_eq!(calls.len(), 2, "{body}");
        assert!(
            calls.iter().all(|call| call["sub"] == "alice"),
            "another person's rows never appear: {body}"
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn retention_removes_only_old_rows() {
        let pool = migrated_pool().await;
        record(&pool, plain("old", "sql_read")).await.unwrap();
        sqlx::query("UPDATE mcp_call SET at = now() - interval '40 days'")
            .execute(&pool)
            .await
            .unwrap();
        record(&pool, plain("new", "sql_read")).await.unwrap();
        assert_eq!(purge(&pool, 30).await.unwrap(), 1);
        let left: Vec<String> = sqlx::query_scalar("SELECT sub FROM mcp_call")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(left, ["new"]);
    }
}
