//! The Agent's data changes: proposed by the model, decided by a person (stardelt/stardelt#2417).
//!
//! D47 says AI writes, people approve, the platform verifies. Ask's agent may therefore
//! **propose** one data change — `INSERT`, `UPDATE`, `DELETE`, `MERGE` or `CREATE TABLE … AS`
//! — and never run it: the statement is `EXPLAIN`ed as the asking person, stored in
//! `agent_action` and shown in the panel, and it runs only when that person clicks Approve.
//!
//! The rules here:
//!
//! - **One person, one use, 15 minutes.** A row belongs to the `sub` that proposed it; another
//!   person's id (or a missing one) is a `404`, and a row older than its `expires_at` is a `410`.
//! - **Nova adds no right.** [`approve`] runs the statement through [`crate::trino::run_query`]
//!   as the caller, so the engine and the catalog decide whether that person may write; a
//!   refusal is stored as `failed` and shown with the engine's own sentence.
//! - **Every decision is on the audit target**, one line, with the statement's first 200
//!   characters and never a row it touched.

use std::sync::Arc;

use axum::{
    Extension, Json,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Serialize;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::AppState;
use crate::auth::Principal;

/// The tool the loop handles itself, in every stage: the approval is the gate (D1).
pub(crate) const PROPOSE_TOOL: &str = "propose_data_change";
/// What the model hears when its statement is not one of the five kinds (D2).
pub(crate) const ONLY_FIVE: &str =
    "only INSERT, UPDATE, DELETE, MERGE and CREATE TABLE AS can be proposed";
/// What the model hears when it sends two statements (D2).
pub(crate) const ONE_STATEMENT: &str = "one statement only";
/// How long a proposal waits for its person (D3).
pub(crate) const TTL_MINUTES: i64 = 15;
/// What the person reads when the proposal waited too long (D4).
pub(crate) const EXPIRED: &str = "this proposal has expired; ask again";
/// What the person reads when it was already decided.
const DECIDED: &str = "this proposal was already decided";
/// What the person reads for somebody else's id, or one that does not exist.
const NOT_FOUND: &str = "this proposal was not found";
/// The longest statement a proposal may carry, as the migration's `CHECK` says.
const MAX_STATEMENT_CHARS: usize = 20_000;
/// The longest reason a proposal may carry, as the migration's `CHECK` says.
const MAX_REASON_CHARS: usize = 500;

/// One data change the Agent proposed and a person has not decided on yet (D3).
#[derive(Clone, Debug, PartialEq, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PendingAction {
    /// The `agent_action` row the decision names.
    pub id: String,
    /// The statement exactly as the model proposed it.
    pub statement: String,
    /// Why the model proposes it, in the model's words.
    pub reason: String,
    /// RFC 3339: the proposal is refused after this.
    pub expires_at: String,
}

/// The first keyword family of one statement, or the sentence that says why it may not be
/// proposed (D2).
///
/// Comments and leading whitespace are skipped; quoted text stays text. `CREATE TABLE` counts
/// only with ` AS `, so a bare `CREATE TABLE` (a table with no rows) is refused too.
pub(crate) fn data_change_kind(sql: &str) -> Result<&'static str, &'static str> {
    if sql.trim().is_empty() {
        return Err("the statement is empty");
    }
    let (text, another) = crate::mcp::strip_comments(sql);
    if another {
        return Err(ONE_STATEMENT);
    }
    let statement = text.trim().trim_end_matches(';').trim();
    let words: Vec<String> = statement
        .split_whitespace()
        .map(|word| word.to_lowercase())
        .collect();
    let Some(first) = words.first() else {
        return Err("the statement is empty");
    };
    let first = first.trim_start_matches('(');
    match first {
        "insert" => Ok("INSERT"),
        "update" => Ok("UPDATE"),
        "delete" => Ok("DELETE"),
        "merge" => Ok("MERGE"),
        "create" => {
            // `CREATE [OR REPLACE] TABLE <name> AS <query>` and nothing else: a view, a schema
            // and a bare `CREATE TABLE` (a table with no rows) are DDL, which is never proposed.
            let table_at = match (words.get(1), words.get(2), words.get(3)) {
                (Some(word), _, _) if word == "table" => Some(1),
                (Some(or), Some(replace), Some(table))
                    if or == "or" && replace == "replace" && table == "table" =>
                {
                    Some(3)
                }
                _ => None,
            };
            // `AS <query>` or, as Trino also writes it, `AS(<query>)`.
            let as_at = words
                .iter()
                .position(|word| word == "as" || word.starts_with("as("));
            match (table_at, as_at) {
                (Some(table), Some(as_at)) if table < as_at => Ok("CREATE TABLE AS"),
                _ => Err(ONLY_FIVE),
            }
        }
        _ => Err(ONLY_FIVE),
    }
}

/// The catalog a data change writes, when its target names one (#2553, D3): the first
/// identifier after `INSERT INTO`, `UPDATE`, `DELETE FROM`, `MERGE INTO` or
/// `CREATE [OR REPLACE] TABLE [IF NOT EXISTS]`, when that identifier has three dot-separated
/// parts. Its first part, unquoted and lower-cased, is the catalog; anything else is `None`
/// and the engine decides at approval.
pub(crate) fn target_catalog(sql: &str) -> Option<String> {
    let (text, _) = crate::mcp::strip_comments(sql);
    let words: Vec<String> = text
        .split_whitespace()
        .map(|word| word.to_lowercase())
        .collect();
    let keyword = |at: usize, word: &str| words.get(at).map(String::as_str) == Some(word);
    let at = match words.first()?.trim_start_matches('(') {
        "insert" if keyword(1, "into") => 2,
        "update" => 1,
        "delete" if keyword(1, "from") => 2,
        "merge" if keyword(1, "into") => 2,
        "create" => {
            let mut at = 1;
            if keyword(at, "or") && keyword(at + 1, "replace") {
                at += 2;
            }
            if !keyword(at, "table") {
                return None;
            }
            at += 1;
            if keyword(at, "if") && keyword(at + 1, "not") && keyword(at + 2, "exists") {
                at += 3;
            }
            at
        }
        _ => return None,
    };
    let target = words.get(at)?.trim_end_matches(';').trim_end_matches(',');
    let parts: Vec<String> = target
        .split('.')
        .map(|part| part.trim_matches('"').to_string())
        .collect();
    if parts.len() != 3 || parts.iter().any(String::is_empty) {
        return None;
    }
    Some(parts[0].clone())
}

/// Store one passing proposal as a `pending` row (D3) and answer its id and `expires_at`
/// as RFC 3339.
pub(crate) async fn create(
    pool: &sqlx::PgPool,
    sub: &str,
    statement: &str,
    reason: &str,
) -> Result<(String, String), sqlx::Error> {
    // The database makes the id (`gen_random_uuid()`, as migration 0005 does).
    let row: (String, i64) = sqlx::query_as(
        "INSERT INTO agent_action (id, sub, statement, reason, expires_at) \
         VALUES (gen_random_uuid(), $1, $2, $3, now() + make_interval(mins => $4)) \
         RETURNING id::text, extract(epoch FROM expires_at)::bigint",
    )
    .bind(sub)
    .bind(statement)
    .bind(reason)
    .bind(TTL_MINUTES as i32)
    .fetch_one(pool)
    .await?;
    Ok((row.0, crate::rfc3339::format_rfc3339(row.1)))
}

/// Why a statement or a reason may not be stored, or `None` when it may.
pub(crate) fn size_refusal(statement: &str, reason: &str) -> Option<String> {
    if statement.chars().count() > MAX_STATEMENT_CHARS {
        return Some(format!(
            "the statement is longer than {MAX_STATEMENT_CHARS} characters"
        ));
    }
    if reason.trim().is_empty() || reason.chars().count() > MAX_REASON_CHARS {
        return Some(format!(
            "the reason must be 1 to {MAX_REASON_CHARS} characters"
        ));
    }
    None
}

/// What `approve` and `reject` answer: how the proposal ended, and the engine's result when
/// it ran.
#[derive(Debug, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ActionAnswer {
    /// `approved`, `failed` or `rejected`.
    pub status: String,
    /// The engine's result object (`columns`, `rows`, `row_count`, …) for an approved change,
    /// `{"error": "<the engine's sentence>"}` for a failed one, `null` for a rejection.
    #[schema(value_type = Option<Object>)]
    pub result: Option<Value>,
}

/// A refusable decision: the row, or the sentence and status that end the request.
struct Refusal {
    status: StatusCode,
    message: &'static str,
}

/// The row a decision names, when it is the caller's and still `pending` (D4).
async fn pending(
    pool: &sqlx::PgPool,
    id: Uuid,
    sub: &str,
) -> Result<Result<String, Refusal>, sqlx::Error> {
    let row: Option<(String, String, bool)> = sqlx::query_as(
        "SELECT statement, status, (expires_at <= now()) AS expired \
         FROM agent_action WHERE id = $1::uuid AND sub = $2",
    )
    .bind(id.to_string())
    .bind(sub)
    .fetch_optional(pool)
    .await?;
    let Some((statement, status, expired)) = row else {
        // Another person's id is the same answer as a missing one: the API never confirms it.
        return Ok(Err(Refusal {
            status: StatusCode::NOT_FOUND,
            message: NOT_FOUND,
        }));
    };
    if expired {
        return Ok(Err(Refusal {
            status: StatusCode::GONE,
            message: EXPIRED,
        }));
    }
    if status != "pending" {
        return Ok(Err(Refusal {
            status: StatusCode::CONFLICT,
            message: DECIDED,
        }));
    }
    Ok(Ok(statement))
}

/// `POST /api/ask/actions/{id}/approve` (D4): run the proposal's statement as the caller,
/// store how it ended, and answer `{status, result}`.
#[utoipa::path(
    post,
    operation_id = "ask_action_approve",
    path = "/api/ask/actions/{id}/approve",
    tag = "public",
    description = "Approve one data change the Agent proposed: the statement runs **as the caller**, exactly as the person's own SQL editor would, and the engine and the catalog decide whether they may write. Nova adds no right. A proposal that another person made, or that does not exist, is a `404`; one older than 15 minutes is a `410`; one already decided is a `409`. The answer's `status` is `approved` with the engine's result, or `failed` with the engine's sentence — a refusal is a `200`, because the decision itself was taken. The decision is recorded on the audit target.",
    params(("id" = String, Path, description = "The proposal's id, from the answer's `pendingAction.id`")),
    responses(
        (status = 200, description = "The decision and how it ended", body = ActionAnswer),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such proposal for this person", body = crate::openapi::ErrorResponse),
        (status = 409, description = "The proposal was already decided", body = crate::openapi::ErrorResponse),
        (status = 410, description = "The proposal has expired", body = crate::openapi::ErrorResponse),
        (status = 503, description = "The state store is not configured", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn approve(
    State(state): State<Arc<AppState>>,
    caller: Option<Extension<Principal>>,
    Path(id): Path<String>,
) -> Response {
    let Some(pool) = state.db.as_ref() else {
        return unavailable();
    };
    let Ok(id) = Uuid::parse_str(id.trim()) else {
        return not_found();
    };
    let sub = sub_of(caller.as_ref().map(|c| &c.0), &state.dev_user);
    let statement = match pending(pool, id, &sub).await {
        Ok(Ok(row)) => row,
        Ok(Err(refusal)) => return fail(refusal.status, refusal.message),
        Err(e) => return store_failed(e),
    };
    // Claim the row before the statement runs, so two clicks cannot run it twice.
    let claimed = sqlx::query(
        "UPDATE agent_action SET status = 'approved' \
         WHERE id = $1::uuid AND sub = $2 AND status = 'pending' AND expires_at > now()",
    )
    .bind(id.to_string())
    .bind(&sub)
    .execute(pool)
    .await;
    match claimed {
        Ok(done) if done.rows_affected() == 1 => {}
        Ok(_) => return fail(StatusCode::CONFLICT, DECIDED),
        Err(e) => return store_failed(e),
    }
    let request = crate::trino::QueryRequest {
        sql: statement.clone(),
    };
    let response = crate::trino::run_query(
        State(Arc::clone(&state)),
        caller,
        crate::api_json::ApiJson(request),
    )
    .await;
    let (status, body) = body_of(response).await;
    let (outcome, result) = if status == StatusCode::OK {
        ("approved", body)
    } else {
        let sentence = body
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("the engine did not run the statement")
            .to_string();
        ("failed", json!({ "error": sentence }))
    };
    let stored = sqlx::query(
        "UPDATE agent_action SET status = $2, result = $3, decided_at = now() WHERE id = $1::uuid",
    )
    .bind(id.to_string())
    .bind(outcome)
    .bind(&result)
    .execute(pool)
    .await;
    if let Err(e) = stored {
        tracing::warn!(error = %e, "agent action: the decision was not stored");
    }
    crate::audit::agent_data_change_event(&sub, &id.to_string(), outcome, &statement);
    no_store(
        (
            StatusCode::OK,
            Json(ActionAnswer {
                status: outcome.to_string(),
                result: Some(result),
            }),
        )
            .into_response(),
    )
}

/// `POST /api/ask/actions/{id}/reject` (D4): store `rejected`; nothing runs.
#[utoipa::path(
    post,
    operation_id = "ask_action_reject",
    path = "/api/ask/actions/{id}/reject",
    tag = "public",
    description = "Reject one data change the Agent proposed: nothing runs, and the row is stored as `rejected`. A proposal that another person made, or that does not exist, is a `404`; one older than 15 minutes is a `410`; one already decided is a `409`. The decision is recorded on the audit target.",
    params(("id" = String, Path, description = "The proposal's id, from the answer's `pendingAction.id`")),
    responses(
        (status = 200, description = "The rejection was stored", body = ActionAnswer),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such proposal for this person", body = crate::openapi::ErrorResponse),
        (status = 409, description = "The proposal was already decided", body = crate::openapi::ErrorResponse),
        (status = 410, description = "The proposal has expired", body = crate::openapi::ErrorResponse),
        (status = 503, description = "The state store is not configured", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn reject(
    State(state): State<Arc<AppState>>,
    caller: Option<Extension<Principal>>,
    Path(id): Path<String>,
) -> Response {
    let Some(pool) = state.db.as_ref() else {
        return unavailable();
    };
    let Ok(id) = Uuid::parse_str(id.trim()) else {
        return not_found();
    };
    let sub = sub_of(caller.as_ref().map(|c| &c.0), &state.dev_user);
    let statement = match pending(pool, id, &sub).await {
        Ok(Ok(row)) => row,
        Ok(Err(refusal)) => return fail(refusal.status, refusal.message),
        Err(e) => return store_failed(e),
    };
    let stored = sqlx::query(
        "UPDATE agent_action SET status = 'rejected', decided_at = now() \
         WHERE id = $1::uuid AND sub = $2 AND status = 'pending' AND expires_at > now()",
    )
    .bind(id.to_string())
    .bind(&sub)
    .execute(pool)
    .await;
    match stored {
        Ok(done) if done.rows_affected() == 1 => {}
        Ok(_) => return fail(StatusCode::CONFLICT, DECIDED),
        Err(e) => return store_failed(e),
    }
    crate::audit::agent_data_change_event(&sub, &id.to_string(), "rejected", &statement);
    no_store(
        (
            StatusCode::OK,
            Json(ActionAnswer {
                status: "rejected".to_string(),
                result: None,
            }),
        )
            .into_response(),
    )
}

/// The `sub` a decision is made as: the caller's, or the static dev user without sign-in.
fn sub_of(caller: Option<&Principal>, dev_user: &str) -> String {
    caller
        .map(|caller| caller.identity.sub.clone())
        .unwrap_or_else(|| dev_user.to_string())
}

/// A handler's `Response` as its status and JSON body (an unreadable body is `null`).
async fn body_of(response: Response) -> (StatusCode, Value) {
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap_or_default();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn fail(status: StatusCode, message: impl Into<String>) -> Response {
    (status, Json(json!({ "error": message.into() }))).into_response()
}

fn not_found() -> Response {
    fail(StatusCode::NOT_FOUND, NOT_FOUND)
}

fn unavailable() -> Response {
    fail(
        StatusCode::SERVICE_UNAVAILABLE,
        "this needs Nova's database, and this installation has none",
    )
}

fn store_failed(e: sqlx::Error) -> Response {
    tracing::warn!(error = %e, "agent action: the state store failed");
    fail(
        StatusCode::SERVICE_UNAVAILABLE,
        "the state store did not answer",
    )
}

/// Answers are never cached: a decision is one person's, once.
fn no_store(response: Response) -> Response {
    let mut response = response;
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn insert_update_delete_merge_and_ctas_may_be_proposed() {
        assert_eq!(
            data_change_kind("INSERT INTO bronze.shop.customers VALUES (1)"),
            Ok("INSERT")
        );
        assert_eq!(
            data_change_kind("insert into bronze.shop.customers (id) select 1"),
            Ok("INSERT")
        );
        assert_eq!(
            data_change_kind("UPDATE gold.orders SET total = 0"),
            Ok("UPDATE")
        );
        assert_eq!(
            data_change_kind("DELETE FROM gold.orders WHERE id = 1"),
            Ok("DELETE")
        );
        assert_eq!(
            data_change_kind(
                "MERGE INTO gold.orders t USING src s ON t.id = s.id WHEN MATCHED THEN DELETE"
            ),
            Ok("MERGE")
        );
        assert_eq!(
            data_change_kind("CREATE TABLE gold.copy AS SELECT * FROM gold.orders"),
            Ok("CREATE TABLE AS")
        );
        assert_eq!(
            data_change_kind("create table if not exists gold.copy as select 1"),
            Ok("CREATE TABLE AS")
        );
        assert_eq!(
            data_change_kind("CREATE OR REPLACE TABLE gold.copy AS SELECT 1"),
            Ok("CREATE TABLE AS")
        );
        // Trino writes the query in parentheses too.
        assert_eq!(
            data_change_kind("CREATE TABLE gold.copy AS(SELECT * FROM gold.orders)"),
            Ok("CREATE TABLE AS")
        );
        assert_eq!(
            data_change_kind("  INSERT INTO t VALUES (1);  "),
            Ok("INSERT")
        );
    }

    #[test]
    fn target_catalog_reads_the_five_kinds() {
        assert_eq!(
            target_catalog("INSERT INTO bronze.shop.customers VALUES (1)").as_deref(),
            Some("bronze")
        );
        assert_eq!(
            target_catalog("DELETE FROM \"Gold\".s.t WHERE 1=1").as_deref(),
            Some("gold")
        );
        assert_eq!(
            target_catalog("MERGE INTO silver.a.b USING src s ON 1=1").as_deref(),
            Some("silver")
        );
        assert_eq!(
            target_catalog("CREATE OR REPLACE TABLE playground.x.y AS SELECT 1").as_deref(),
            Some("playground")
        );
        assert_eq!(
            target_catalog("CREATE TABLE IF NOT EXISTS playground.x.y AS SELECT 1").as_deref(),
            Some("playground")
        );
        // Two parts name no catalog: the engine decides at approval.
        assert_eq!(target_catalog("UPDATE orders SET total = 0"), None);
        assert_eq!(
            target_catalog("-- note\nINSERT INTO bronze.a.b SELECT 1").as_deref(),
            Some("bronze")
        );
    }

    #[test]
    fn drop_alter_grant_truncate_are_refused() {
        for sql in [
            "DROP TABLE gold.orders",
            "ALTER TABLE gold.orders ADD COLUMN x int",
            "GRANT SELECT ON gold.orders TO bob",
            "REVOKE SELECT ON gold.orders FROM bob",
            "TRUNCATE TABLE gold.orders",
            "CALL system.sync_partition_metadata('gold')",
            "SELECT * FROM gold.orders",
            // A bare `CREATE TABLE` writes no rows: it is not a data change.
            "CREATE TABLE gold.empty (id bigint)",
            // Other DDL is never proposed, even with the word `table` before `AS`.
            "CREATE VIEW gold.v AS SELECT 1",
            "CREATE SCHEMA gold",
            "CREATE VIEW gold.v COMMENT 'the table view' AS SELECT 1",
        ] {
            assert_eq!(data_change_kind(sql), Err(ONLY_FIVE), "{sql}");
        }
        assert_eq!(data_change_kind("   "), Err("the statement is empty"));
    }

    #[test]
    fn two_statements_are_refused() {
        assert_eq!(
            data_change_kind("INSERT INTO t VALUES (1); INSERT INTO t VALUES (2)"),
            Err(ONE_STATEMENT)
        );
        // A `;` inside a literal is text, not a second statement.
        assert_eq!(
            data_change_kind("INSERT INTO t VALUES ('a;b');"),
            Ok("INSERT")
        );
    }

    #[test]
    fn a_leading_comment_is_skipped() {
        assert_eq!(
            data_change_kind("-- 50 new customers\nINSERT INTO bronze.shop.customers VALUES (1)"),
            Ok("INSERT")
        );
        assert_eq!(
            data_change_kind("/* a block comment */\n  DELETE FROM bronze.shop.customers"),
            Ok("DELETE")
        );
    }

    #[test]
    fn a_long_statement_or_a_missing_reason_is_refused_before_the_store() {
        assert!(size_refusal("INSERT INTO t VALUES (1)", "50 new customers").is_none());
        assert!(size_refusal("INSERT INTO t VALUES (1)", "   ").is_some());
        assert!(size_refusal("INSERT INTO t VALUES (1)", &"x".repeat(501)).is_some());
        assert!(size_refusal(&"x".repeat(20_001), "why").is_some());
    }

    // --- the two routes, against a real database ---------------------------------------

    /// One caller, as the middleware would put it on the request.
    fn principal(sub: &str) -> crate::auth::Principal {
        crate::auth::Principal {
            identity: crate::auth::Identity {
                sub: sub.into(),
                display_name: sub.into(),
                email: None,
                name: None,
                groups: vec![],
                roles: vec![],
                groups_overage: false,
                is_admin: false,
            },
            via: "session",
            access_token: None,
            client_id: None,
        }
    }

    /// The two decision routes as one person sees them.
    fn action_app(state: Arc<AppState>, sub: &str) -> axum::Router {
        use axum::routing::post;

        axum::Router::new()
            .route("/api/ask/actions/{id}/approve", post(approve))
            .route("/api/ask/actions/{id}/reject", post(reject))
            .with_state(state)
            .layer(axum::Extension(principal(sub)))
    }

    /// One `POST …/approve` or `…/reject`, its status and its body.
    async fn action_call(app: &axum::Router, decision: &str, id: &str) -> (StatusCode, Value) {
        use tower::ServiceExt;

        let response = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri(format!("/api/ask/actions/{id}/{decision}"))
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn another_persons_action_is_not_found() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        sqlx::query("DELETE FROM agent_action")
            .execute(&pool)
            .await
            .unwrap();
        let (id, _) = create(
            &pool,
            "alice",
            "INSERT INTO bronze.shop.customers VALUES (1)",
            "one more customer",
        )
        .await
        .unwrap();
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));

        // Bob is answered exactly as for an id that does not exist, and nothing changes.
        let (status, body) =
            action_call(&action_app(Arc::clone(&state), "bob"), "approve", &id).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], json!(NOT_FOUND));
        let (status, _) = action_call(&action_app(Arc::clone(&state), "bob"), "reject", &id).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let status_of: String =
            sqlx::query_scalar("SELECT status FROM agent_action WHERE id = $1::uuid")
                .bind(&id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status_of, "pending");

        // An id that is not a proposal at all is the same answer.
        let (status, _) = action_call(
            &action_app(Arc::clone(&state), "alice"),
            "approve",
            "6f1e4d2c-0000-4000-8000-000000000000",
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn an_expired_action_is_gone() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        sqlx::query("DELETE FROM agent_action")
            .execute(&pool)
            .await
            .unwrap();
        let (id, _) = create(
            &pool,
            "alice",
            "INSERT INTO bronze.shop.customers VALUES (1)",
            "one more customer",
        )
        .await
        .unwrap();
        // 15 minutes pass.
        sqlx::query("UPDATE agent_action SET expires_at = now() - interval '1 minute'")
            .execute(&pool)
            .await
            .unwrap();
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));

        for decision in ["approve", "reject"] {
            let (status, body) =
                action_call(&action_app(Arc::clone(&state), "alice"), decision, &id).await;
            assert_eq!(status, StatusCode::GONE, "{decision}: {body}");
            assert_eq!(body["error"], json!(EXPIRED));
        }
        // A decision past its deadline changed nothing.
        let status_of: String =
            sqlx::query_scalar("SELECT status FROM agent_action WHERE id = $1::uuid")
                .bind(&id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status_of, "pending");
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn an_already_decided_action_is_a_409() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        sqlx::query("DELETE FROM agent_action")
            .execute(&pool)
            .await
            .unwrap();
        let (id, _) = create(
            &pool,
            "alice",
            "INSERT INTO bronze.shop.customers VALUES (1)",
            "one more customer",
        )
        .await
        .unwrap();
        // A decision that was already taken: the claim's `status = 'pending'` is the guard.
        sqlx::query(
            "UPDATE agent_action SET status = 'rejected', decided_at = now() WHERE id = $1::uuid",
        )
        .bind(&id)
        .execute(&pool)
        .await
        .unwrap();
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));

        for decision in ["approve", "reject"] {
            let (status, body) =
                action_call(&action_app(Arc::clone(&state), "alice"), decision, &id).await;
            assert_eq!(status, StatusCode::CONFLICT, "{decision}: {body}");
            assert_eq!(body["error"], json!(DECIDED));
        }
        // Nothing ran and the stored decision stands.
        let status_of: String =
            sqlx::query_scalar("SELECT status FROM agent_action WHERE id = $1::uuid")
                .bind(&id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status_of, "rejected");
    }
}
