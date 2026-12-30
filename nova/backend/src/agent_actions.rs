//! The Agent's plans: proposed steps a person decides on (stardelt/stardelt#2877).
//!
//! Slice 5 of the Ask/Agent modes design. Agent mode proposes a plan of up to 5 steps —
//! SQL data changes and `pipeline_start` runs — and one Approve in the person's own browser
//! session runs them in order, as the caller.
//!
//! The rules here:
//!
//! - **One person, one use, 15 minutes.** A row belongs to the `sub` that proposed it; another
//!   person's id (or a missing one) is a `404`, and a row older than its `expires_at` is a `410`.
//! - **Nova adds no right.** Each step is checked before it is stored (SQL through `EXPLAIN`
//!   as the caller plus the catalog write check; a pipeline through the caller's pipeline
//!   view `can_run`), is checked again as the approver at approval — a grant revoked in
//!   between refuses the step before it runs — and runs as the caller, so the engine, the
//!   catalog and the pipeline view decide. A refusal is stored as `failed`.
//! - **Session only.** Approve and reject answer `403` unless the caller is a browser session
//!   or dev mode (no principal).
//! - **Every decision is on the audit target**, and every step that ran writes one `mcp_call`
//!   row with `mode: agent` and the approval id.

use std::sync::Arc;

use axum::{
    Extension, Json,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::AppState;
use crate::api_json::ApiJson;
use crate::auth::Principal;

/// The tool the loop handles itself, in every stage: the approval is the gate (D1).
pub(crate) const PROPOSE_TOOL: &str = "propose_actions";
/// At most this many steps in one plan (#2555 Q2).
pub(crate) const MAX_STEPS: usize = 5;
/// What the model hears when a tool cannot be part of a plan yet (#2877).
pub(crate) const NOT_PLANNABLE: &str = "this tool cannot be part of a plan yet";
/// The MCP tools a plan step may name (#2555 D6): the pipeline start (class `data`) and the
/// four metadata writes (`dashboard_apply`, #3060). `admin`, `destructive` and `execute` tools never are (#2872 Q3).
pub(crate) const PLAN_TOOLS: &[&str] = &[
    "pipeline_start",
    "table_documentation_update",
    "eval_create",
    "notebook_save",
    "dashboard_apply",
];
/// The API operations a plan step may name by `operationId` (#3100 slice 5, first part), each
/// with its class from `nova/openapi/agent-classes.json`: the person's own buttons that take no
/// request body. A step runs the operation through Nova's API router as the approver, so the
/// handler decides exactly as for the person's click. The five `destructive` deletes (#4001)
/// carry a written confirmation object the browser session types before Approve;
/// `catalog_metrics_refresh` is `metadata` and lives on the administrator's router, so a step
/// gets the same 403 an administrator-only click gives to anyone else.
pub(crate) const PLAN_OPERATIONS: &[(&str, &str)] = &[
    ("catalog_metrics_refresh", "metadata"),
    ("compute_start", "execute"),
    ("compute_stop", "execute"),
    ("destinations_test", "execute"),
    ("eval_delete", "destructive"),
    ("metric_definitions_delete", "destructive"),
    ("pipelines_backfill_cancel", "execute"),
    ("pipelines_pause", "data"),
    ("pipelines_resume", "data"),
    ("pipelines_run_retry", "data"),
    ("pipelines_run_stop", "execute"),
    ("samples_load", "data"),
    ("saved_queries_remove", "destructive"),
    ("saved_queries_unshare", "destructive"),
    ("verified_queries_delete", "destructive"),
    ("agent_skills_delete", "metadata"),
    ("warehouses_start", "execute"),
    ("workspace_start", "execute"),
    ("workspace_stop", "execute"),
];

/// The plan operations that take a JSON request body (#3100 slice 5b, slice 5c, slice 5d): the
/// eight metadata writes (the person's own annotations and Agent Skills), refused in production,
/// and the eleven data and execute writes, planned in production as `pipeline_start` is. A step
/// for one carries `body`, checked against the operation's request schema before it is proposed.
pub(crate) const PLAN_BODY_OPERATIONS: &[(&str, &str)] = &[
    ("agent_skills_create", "metadata"),
    ("agent_skills_update", "metadata"),
    ("column_description_update", "metadata"),
    ("metric_definitions_create", "metadata"),
    ("saved_queries_create", "metadata"),
    ("saved_queries_share", "metadata"),
    ("table_freshness_update", "metadata"),
    ("verified_queries_create", "metadata"),
    ("namespaces_create", "data"),
    ("pipelines_backfill_start", "data"),
    ("pipelines_create", "data"),
    ("pipelines_update", "data"),
    ("streams_patch", "data"),
    ("streams_put", "data"),
    ("compute_ensure", "execute"),
    ("eval_run_create", "execute"),
    ("ingest_upload", "data"),
    ("tables_transfer", "data"),
    ("volume_files_move", "data"),
];

/// One plannable operation and its class, from either list.
fn plan_operation(operation: &str) -> Option<(&'static str, &'static str)> {
    PLAN_OPERATIONS
        .iter()
        .chain(PLAN_BODY_OPERATIONS)
        .copied()
        .find(|(name, _)| *name == operation)
}

/// How long a proposal waits for its person (D3).
pub(crate) const TTL_MINUTES: i64 = 15;
/// What the person reads when the proposal waited too long (D4).
pub(crate) const EXPIRED: &str = "this proposal has expired; ask again";
/// What a pod job records and reads when its plan expired without a decision.
const EXPIRED_OBSERVATION: &str = "the plan expired before the person approved it";
/// What the person reads when it was already decided.
const DECIDED: &str = "this proposal was already decided";
/// What the person reads for somebody else's id, or one that does not exist.
const NOT_FOUND: &str = "this proposal was not found";
/// What a bearer or agent caller reads on approve/reject (#2877).
const SESSION_ONLY: &str = "a plan is approved in your own browser session";
/// The longest statement a proposal may carry, as the migration's `CHECK` says.
const MAX_STATEMENT_CHARS: usize = 20_000;
/// The longest reason a proposal may carry, as the migration's `CHECK` says.
const MAX_REASON_CHARS: usize = 500;
/// `EXPLAIN` budget for one proposed SQL step, as Ask uses.
const EXPLAIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// One step of a plan (#2877).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PlanStep {
    /// `sql` or `tool`.
    pub kind: String,
    /// The SQL text, for a `sql` step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql: Option<String>,
    /// The MCP tool name, for a `tool` step (`pipeline_start` only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    /// The tool arguments, for a `tool` step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub arguments: Option<Value>,
    /// The step class: `change` or `destructive` for SQL, `metadata` for metadata tools
    /// and operations, `data` or `execute` for other tool and operation steps.
    pub class: String,
    /// What the step touches: the catalog for SQL, `pipeline <ns>/<name>` for a run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    /// The written object name for a destructive step's typed confirmation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object: Option<String>,
    /// Hex SHA-256 of the step's exact SQL or canonical arguments (never the values).
    pub arguments_sha256: String,
}

/// One plan the Agent proposed and a person has not decided on yet (#2877).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PendingAction {
    /// The `agent_action` row the decision names.
    pub id: String,
    /// The statement exactly as the model proposed it. Stays filled for a one-step SQL plan,
    /// so History and #2417's card keep working; empty for a multi-step or tool-only plan.
    pub statement: String,
    /// Why the model proposes it, in the model's words.
    pub reason: String,
    /// RFC 3339: the proposal is refused after this.
    pub expires_at: String,
    /// The ordered steps, 1 to `MAX_STEPS`.
    pub steps: Vec<PlanStep>,
}

/// The stored step for one checked SQL statement.
fn plan_sql_step(
    sql: String,
    class: crate::sql_class::Class,
    target: Option<crate::sql_class::Target>,
) -> PlanStep {
    let arguments_sha256 = sha256_hex(sql.as_bytes());
    let object = target.as_ref().and_then(crate::sql_class::Target::written);
    let catalog = target.as_ref().and_then(|t| t.catalog.clone());
    PlanStep {
        kind: "sql".to_string(),
        sql: Some(sql),
        tool: None,
        arguments: None,
        class: class.as_str().to_string(),
        target: catalog,
        object,
        arguments_sha256,
    }
}

/// The sentence a caller without the grant hears, naming the refused catalog — or the
/// target as written when it names no catalog (stardelt/stardelt#3227).
fn no_write_sentence(name: &str) -> String {
    format!(
        "you may not write {name}: none of your groups holds write or create on it; call my_access to see which groups may"
    )
}

fn external_read_only_sentence(name: &str) -> String {
    format!(
        "you may not write {name}: it is an external read-only catalog, so SQL writes and DDL are refused even for administrators"
    )
}

/// Hex SHA-256 of a canonical JSON value (never the values themselves in a log line).
fn sha256_hex(text: &[u8]) -> String {
    Sha256::digest(text)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Store one passing proposal as a `pending` row (D3) and answer its id and `expires_at`
/// as RFC 3339. Kept for single-statement rows (History, #2417): `steps` stays `NULL` and
/// [`pending_row`] synthesizes the one step on read.
#[allow(dead_code)]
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

/// Check every step before storing (#2555 D2) and store the passing plan as `pending`.
/// The first failure is the sentence the model hears, as `propose_data_change` does today.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn create_plan(
    state: &Arc<AppState>,
    pool: &sqlx::PgPool,
    sub: &str,
    principal: &Principal,
    raw_steps: Vec<Value>,
    reason: &str,
) -> Result<PendingAction, String> {
    if raw_steps.is_empty() || raw_steps.len() > MAX_STEPS {
        return Err(format!("a plan holds 1 to {MAX_STEPS} steps"));
    }
    if let Some(refusal) = reason_refusal(reason) {
        return Err(refusal);
    }
    let mut steps: Vec<PlanStep> = Vec::with_capacity(raw_steps.len());
    for raw in &raw_steps {
        steps.push(check_step(state, principal, raw, reason).await?);
    }
    let steps_json = serde_json::to_value(&steps).map_err(|e| {
        tracing::warn!(error = %e, "agent action: the plan could not be serialized");
        "the plan could not be stored; try again".to_string()
    })?;
    // `statement` stays filled for a one-step SQL plan, so History and #2417's card keep
    // working; otherwise it is NULL and the `…_or_steps` check holds through `steps`.
    let statement: Option<String> = match steps.as_slice() {
        [only] if only.kind == "sql" => only.sql.clone(),
        _ => None,
    };
    let row: (String, i64) = sqlx::query_as(
        "INSERT INTO agent_action (id, sub, statement, reason, steps, expires_at) \
         VALUES (gen_random_uuid(), $1, $2, $3, $4, now() + make_interval(mins => $5)) \
         RETURNING id::text, extract(epoch FROM expires_at)::bigint",
    )
    .bind(sub)
    .bind(statement.clone())
    .bind(reason.trim())
    .bind(steps_json)
    .bind(TTL_MINUTES as i32)
    .fetch_one(pool)
    .await
    .map_err(|e| {
        tracing::warn!(error = %e, "agent action: the proposal was not stored");
        "the proposal could not be stored; try again".to_string()
    })?;
    Ok(PendingAction {
        id: row.0,
        statement: statement.unwrap_or_default(),
        reason: reason.trim().to_string(),
        expires_at: crate::rfc3339::format_rfc3339(row.1),
        steps,
    })
}

/// Check one raw model step and answer the stored [`PlanStep`], or the sentence the model hears.
async fn check_step(
    state: &Arc<AppState>,
    principal: &Principal,
    raw: &Value,
    plan_reason: &str,
) -> Result<PlanStep, String> {
    if let Some(sql) = raw.get("sql").and_then(Value::as_str) {
        let sql = sql.trim().trim_end_matches(';').trim().to_string();
        if sql.is_empty() {
            return Err("the statement is empty".to_string());
        }
        if sql.chars().count() > MAX_STATEMENT_CHARS {
            return Err(format!(
                "the statement is longer than {MAX_STATEMENT_CHARS} characters"
            ));
        }
        let (class, _kind, target) =
            crate::sql_class::statement_class(&sql).map_err(|r| r.sentence)?;
        if class == crate::sql_class::Class::Read {
            return Err("read statements run directly with sql_read, not in a plan".to_string());
        }
        let schema_breaking = crate::sql_class::is_schema_breaking(&sql);
        if schema_breaking {
            let catalog = target.as_ref().and_then(|t| t.catalog.as_deref());
            let (supervision, owner) = match catalog {
                Some(catalog) => {
                    crate::catalog::catalog_supervision_and_owner(state, catalog).await
                }
                None => (crate::catalog::CatalogSupervision::Sandbox, None),
            };
            let owner = owner.as_deref();
            let environment = (supervision == crate::catalog::CatalogSupervision::Production)
                .then_some("production");
            if let Some(sentence) = crate::sql_class::destructive_refusal(
                schema_breaking,
                target.as_ref(),
                principal.identity.is_admin,
                crate::catalog::caller_is_owner(&principal.identity, owner),
                environment,
            ) {
                return Err(sentence);
            }
        }
        let Some(catalog) = target.as_ref().and_then(|t| t.catalog.clone()) else {
            // No catalog names no writer: refuse with the same no-write sentence, naming
            // the target the model wrote (#3227).
            return Err(no_write_sentence(
                &target
                    .as_ref()
                    .and_then(crate::sql_class::Target::written)
                    .unwrap_or_else(|| "an unqualified table".to_string()),
            ));
        };
        if crate::catalog::catalog_external_read_only(state, &catalog).await {
            return Err(external_read_only_sentence(&catalog));
        }
        if !crate::catalog::catalog_can_write(state, Some(principal), &catalog).await {
            return Err(no_write_sentence(&catalog));
        }
        explain_as_caller(state, principal, &sql).await?;
        return Ok(plan_sql_step(sql, class, target));
    }
    if let Some(operation) = raw.get("operation").and_then(Value::as_str) {
        return api_step(state, operation, raw);
    }
    if let Some(tool) = raw.get("tool").and_then(Value::as_str) {
        if !PLAN_TOOLS.contains(&tool) {
            return Err(NOT_PLANNABLE.to_string());
        }
        let class = crate::mcp::tool_class(tool);
        if class == "metadata" {
            return metadata_step(state, tool, raw, plan_reason);
        }
        if class != "data" {
            return Err(NOT_PLANNABLE.to_string());
        }
        let arguments = raw.get("arguments").cloned().unwrap_or(Value::Null);
        let pipeline = arguments
            .get("pipeline")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim()
            .to_string();
        let Some((namespace, name)) = pipeline.split_once('/') else {
            return Err("pipeline must be <namespace>/<name>".to_string());
        };
        if namespace.trim().is_empty() || name.trim().is_empty() {
            return Err("pipeline must be <namespace>/<name>".to_string());
        }
        let resources = crate::pipelines::resources(state);
        if !crate::pipelines::caller_can_run(
            resources.as_ref(),
            &principal.identity,
            namespace.trim(),
            name.trim(),
        )
        .await
        {
            return Err(format!(
                "you may not run {pipeline}: no such pipeline, or it is not visible to you"
            ));
        }
        let target = Some(format!("pipeline {}", pipeline.trim()));
        let arguments_sha256 = sha256_hex(&serde_json::to_vec(&arguments).unwrap_or_default());
        return Ok(PlanStep {
            kind: "tool".to_string(),
            sql: None,
            tool: Some(tool.to_string()),
            arguments: Some(arguments),
            class: "data".to_string(),
            target,
            object: None,
            arguments_sha256,
        });
    }
    Err(NOT_PLANNABLE.to_string())
}

/// A metadata step (#2872 Q2): the arguments are stored as the model sent them, with the
/// plan's reason when the step names none, and run through `mcp::call_tool` at approval.
/// A production stage refuses it here, so the card never offers a step that cannot run.
fn metadata_step(
    state: &Arc<AppState>,
    tool: &str,
    raw: &Value,
    plan_reason: &str,
) -> Result<PlanStep, String> {
    if state.stage_kind == "prod" {
        return Err(format!(
            "{tool} cannot be planned in production: a person makes this change"
        ));
    }
    let mut arguments = raw.get("arguments").cloned().unwrap_or_else(|| json!({}));
    let Some(object) = arguments.as_object_mut() else {
        return Err(format!("{tool}: arguments must be an object"));
    };
    object
        .entry("reason")
        .or_insert_with(|| Value::String(plan_reason.trim().to_string()));
    let target = crate::mcp::target_of(tool, &arguments);
    let arguments_sha256 = sha256_hex(&serde_json::to_vec(&arguments).unwrap_or_default());
    Ok(PlanStep {
        kind: "tool".to_string(),
        sql: None,
        tool: Some(tool.to_string()),
        arguments: Some(arguments),
        class: "metadata".to_string(),
        target,
        object: None,
        arguments_sha256,
    })
}

/// The method an operation of `PLAN_OPERATIONS` or `PLAN_BODY_OPERATIONS` is served with (each
/// has exactly one).
fn method_of(operation: &str) -> Option<axum::http::Method> {
    use axum::http::Method;
    [Method::POST, Method::PUT, Method::PATCH, Method::DELETE]
        .into_iter()
        .find(|method| crate::mcp::path_of(method, operation).is_some())
}

/// A pipeline create or update runs exactly one of a statement, a task list and a
/// notebook (`checked_statement`/`checked_run`); a plan whose body leaves the choice open
/// could only fail at Approve, so it is refused when it is proposed (#3100 slice 5c).
fn check_pipeline_body(operation: &str, body: &Value) -> Result<(), String> {
    let given = [
        body.get("sql")
            .and_then(Value::as_str)
            .is_some_and(|sql| !sql.trim().is_empty()),
        body.get("tasks").is_some_and(|tasks| !tasks.is_null()),
        body.get("notebook")
            .is_some_and(|notebook| !notebook.is_null()),
    ];
    if given.iter().filter(|given| **given).count() == 1 {
        Ok(())
    } else {
        Err(format!(
            "{operation}: the body needs exactly one of sql, tasks and notebook; two or none is refused"
        ))
    }
}

/// An API step (#3100 slice 5): `{"operation": "<operationId>", "path": {…}, "query": {…}}`,
/// plus `body` for the operations of `PLAN_BODY_OPERATIONS`. The URI is built now, so a missing
/// parameter is refused before the plan is stored, and the body is checked against the
/// operation's request schema; the card names it as `METHOD /api/…`. A `metadata` operation is
/// refused in production, as every metadata step is; the handler checks the person's rights
/// when the step runs.
fn api_step(state: &Arc<AppState>, operation: &str, raw: &Value) -> Result<PlanStep, String> {
    let Some((name, class)) = plan_operation(operation) else {
        return Err(NOT_PLANNABLE.to_string());
    };
    if class == "metadata" && state.stage_kind == "prod" {
        return Err(format!(
            "{name} cannot be planned in production: a person makes this change"
        ));
    }
    let takes_body = PLAN_BODY_OPERATIONS
        .iter()
        .any(|(name, _)| *name == operation);
    let body = match raw.get("body") {
        Some(body) => {
            if !takes_body {
                return Err(format!("{name} does not take a body"));
            }
            crate::mcp::validate_request_body(name, body)
                .map_err(|sentence| format!("{name}: {sentence}"))?;
            if matches!(name, "pipelines_create" | "pipelines_update") {
                check_pipeline_body(name, body)?;
            }
            Some(body.clone())
        }
        None if takes_body => {
            return Err(format!(
                "{name} needs a body: call operation_schema with {name:?} for its shape"
            ));
        }
        None => None,
    };
    let method = method_of(name).ok_or_else(|| NOT_PLANNABLE.to_string())?;
    let mut arguments = json!({
        "path": raw.get("path").cloned().unwrap_or_else(|| json!({})),
        "query": raw.get("query").cloned().unwrap_or_else(|| json!({})),
    });
    if let Some(body) = body {
        arguments["body"] = body;
    }
    let uri = crate::mcp::operation_uri(&method, name, &arguments)?;
    let object = if class == "destructive" {
        let id = path_parameter(&arguments, "id")
            .ok_or_else(|| format!("{name} needs a non-empty object to confirm"))?;
        let object = if name == "saved_queries_unshare" {
            let group = path_parameter(&arguments, "group")
                .ok_or_else(|| format!("{name} needs a non-empty object to confirm"))?;
            format!("{id}/{group}")
        } else {
            id
        };
        if object.trim().is_empty() {
            return Err(format!("{name} needs a non-empty object to confirm"));
        }
        Some(object)
    } else {
        None
    };
    let arguments_sha256 = sha256_hex(&serde_json::to_vec(&arguments).unwrap_or_default());
    Ok(PlanStep {
        kind: "api".to_string(),
        sql: None,
        tool: Some(name.to_string()),
        arguments: Some(arguments),
        class: class.to_string(),
        target: Some(format!("{method} {uri}")),
        object,
        arguments_sha256,
    })
}

/// One validated path parameter as text, trimmed; `None` when missing or empty.
fn path_parameter(arguments: &Value, name: &str) -> Option<String> {
    let value = arguments.get("path")?.get(name)?;
    let text = match value {
        Value::String(text) => text.clone(),
        Value::Number(number) => number.to_string(),
        Value::Bool(flag) => flag.to_string(),
        _ => return None,
    };
    let trimmed = text.trim().to_string();
    (!trimmed.is_empty()).then_some(trimmed)
}

/// Run one API step as the approver through Nova's own API router, with the audit layer the
/// browser's request passes through. Answers `(step status, detail, audit tool, audit status)`.
async fn run_api(
    state: &Arc<AppState>,
    caller: Option<Principal>,
    step: &PlanStep,
) -> (&'static str, Value, &'static str, &'static str) {
    let operation = step.tool.as_deref().unwrap_or_default();
    let Some((name, _)) = plan_operation(operation) else {
        return ("failed", json!({"error": NOT_PLANNABLE}), "api", "error");
    };
    let arguments = step.arguments.clone().unwrap_or_else(|| json!({}));
    let uri = method_of(name)
        .ok_or_else(|| NOT_PLANNABLE.to_string())
        .and_then(|method| {
            crate::mcp::operation_uri(&method, name, &arguments).map(|uri| (method, uri))
        });
    let (method, uri) = match uri {
        Ok(found) => found,
        Err(sentence) => return ("failed", json!({"error": sentence}), name, "error"),
    };
    let body = arguments.get("body").cloned();
    let mut builder = axum::http::Request::builder().method(method).uri(&uri);
    if body.is_some() {
        builder = builder.header(axum::http::header::CONTENT_TYPE, "application/json");
    }
    let payload = body
        .map(|body| axum::body::Body::from(body.to_string()))
        .unwrap_or_else(axum::body::Body::empty);
    let Ok(mut request) = builder.body(payload) else {
        return (
            "failed",
            json!({"error": "the step's parameters do not make a valid request"}),
            name,
            "error",
        );
    };
    // The click's request carries a `Principal` only when someone signed in. In dev mode
    // `approve` has no caller and `main` mounts no `Extension<Principal>`, so the step leaves
    // it absent too: `SignedIn` takes the dev administrator, as the click does, and the audit
    // layer records `actor = "dev"` (`nova/backend/src/audit.rs:54-63`).
    if let Some(who) = caller {
        request.extensions_mut().insert(who);
    }
    // `app()` serves both routers under `/api`; the contract's paths carry that prefix.
    // `catalog_metrics_refresh` is mounted in `admin_router()` only, and its gate there is
    // `auth::require_admin` — so the step passes the same gate the button does: an
    // administrator's step runs, anyone else's answers 403 `forbidden`. `approve` only accepts
    // a browser session (`session_only`), so in `oidc` mode the caller's `Principal` is in the
    // extensions, which is what `require_admin` reads. In `dev` mode (`state.auth_dev`) `main`
    // merges `admin_router()` with no gate, so the step does the same. The audit layer stays
    // inside the gate, as in `main`: a refusal is logged by `require_admin`, not by
    // `audit::record_mutations`.
    let mut admin = crate::admin_router()
        .route_layer(axum::middleware::from_fn(crate::audit::record_mutations));
    if !state.auth_dev {
        admin = admin.route_layer(axum::middleware::from_fn(crate::auth::require_admin));
    }
    let router = axum::Router::new()
        .nest(
            "/api",
            crate::api_router()
                .route_layer(axum::middleware::from_fn(crate::audit::record_mutations))
                .merge(admin),
        )
        .with_state(state.clone());
    let response = match tower::ServiceExt::oneshot(router, request).await {
        Ok(response) => response,
        Err(never) => match never {},
    };
    let (status, body) = body_of(response).await;
    if status.is_success() {
        ("ran", body, name, "ok")
    } else {
        let sentence = body
            .get("error")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| format!("{name} answered {status}"));
        ("failed", json!({"error": sentence}), name, "error")
    }
}

/// One `EXPLAIN` as the caller: the engine's sentence when it does not plan. Nothing is run.
async fn explain_as_caller(
    state: &Arc<AppState>,
    principal: &Principal,
    sql: &str,
) -> Result<(), String> {
    let statement = format!("EXPLAIN {}", sql.trim().trim_end_matches(';').trim());
    crate::mcp::run_statement(
        state,
        Some(principal),
        &statement,
        1,
        EXPLAIN_TIMEOUT,
        "ask",
        None,
        None,
    )
    .await
    .map(|_| ())
}

/// Why a reason may not be stored, or `None` when it may.
fn reason_refusal(reason: &str) -> Option<String> {
    if reason.trim().is_empty() || reason.chars().count() > MAX_REASON_CHARS {
        return Some(format!(
            "the reason must be 1 to {MAX_REASON_CHARS} characters"
        ));
    }
    None
}

/// Why a statement or a reason may not be stored, or `None` when it may.
#[allow(dead_code)]
pub(crate) fn size_refusal(statement: &str, reason: &str) -> Option<String> {
    if statement.chars().count() > MAX_STATEMENT_CHARS {
        return Some(format!(
            "the statement is longer than {MAX_STATEMENT_CHARS} characters"
        ));
    }
    reason_refusal(reason)
}

/// What `approve` and `reject` answer: how the proposal ended, and the engine's result when
/// it ran.
#[derive(Clone, Debug, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ActionAnswer {
    /// `approved`, `failed` or `rejected`.
    pub status: String,
    /// For a plan, `{"steps": [{"status": "ran"|"failed"|"not_run", "detail": …}]}`; for a
    /// single change, the engine's result object (`columns`, `rows`, `row_count`, …) or
    /// `{"error": "<the engine's sentence>"}` for a failed one; `null` for a rejection.
    #[schema(value_type = Option<Object>)]
    pub result: Option<Value>,
}

/// The plan's steps as one stored row reads: the stored `steps`, or the one SQL
/// step of a row from before the plan migration (or `create`'s single change).
fn plan_steps_of(statement: Option<&str>, steps: Option<Value>) -> Vec<PlanStep> {
    let mut out: Vec<PlanStep> = match steps {
        Some(value) => serde_json::from_value(value).unwrap_or_default(),
        None => Vec::new(),
    };
    if out.is_empty()
        && let Some(sql) = statement
    {
        // A row from before the plan migration, or `create`'s single change: the one step.
        let (class, _kind, target) = crate::sql_class::statement_class(sql).unwrap_or((
            crate::sql_class::Class::Change,
            "UNPARSED",
            None,
        ));
        out.push(plan_sql_step(sql.to_string(), class, target));
    }
    out
}

/// One plan's status and result for its owner (stardelt/stardelt#3903): the stored row,
/// restricted to `sub`, with `pending` past its expiry answered as `expired`. Another
/// person's id and a malformed one answer `None`, so the API never confirms an id.
pub(crate) async fn get_for_sub(
    pool: &sqlx::PgPool,
    id: &str,
    sub: &str,
) -> Result<Option<Value>, String> {
    let Ok(id) = Uuid::parse_str(id.trim()) else {
        return Ok(None);
    };
    type StatusRow = (
        String,
        String,
        i64,
        Option<i64>,
        Option<String>,
        Option<Value>,
        Option<Value>,
        bool,
    );
    let row: Option<StatusRow> = sqlx::query_as(
        "SELECT status, reason, extract(epoch FROM expires_at)::bigint, \
                extract(epoch FROM decided_at)::bigint, statement, steps, result, \
                (expires_at <= now()) AS expired \
         FROM agent_action WHERE id = $1::uuid AND sub = $2",
    )
    .bind(id.to_string())
    .bind(sub)
    .fetch_optional(pool)
    .await
    .map_err(|e| {
        tracing::warn!(error = %e, "agent action: the proposal status was not read");
        "the proposal was not read; try again".to_string()
    })?;
    let Some((
        status,
        reason,
        expires_epoch,
        decided_epoch,
        statement,
        steps_json,
        result,
        expired,
    )) = row
    else {
        return Ok(None);
    };
    let status = if status == "pending" && expired {
        "expired".to_string()
    } else {
        status
    };
    let steps = plan_steps_of(statement.as_deref(), steps_json);
    Ok(Some(json!({
        "id": id.to_string(),
        "status": status,
        "reason": reason,
        "expiresAt": crate::rfc3339::format_rfc3339(expires_epoch),
        "decidedAt": decided_epoch.map(crate::rfc3339::format_rfc3339),
        "steps": steps,
        "result": result,
    })))
}

/// A refusable decision: the row, or the sentence and status that end the request.
struct Refusal {
    status: StatusCode,
    message: &'static str,
}

/// The row a decision names, when it is the caller's and still `pending` (D4).
struct PendingRow {
    statement: Option<String>,
    steps: Vec<PlanStep>,
    reason: String,
    expires_at: String,
}

/// The row a decision names, when it is the caller's and still `pending` (D4): the statement
/// (possibly `NULL` for a multi-step plan), the steps as stored, the reason and the expiry.
async fn pending_row(
    pool: &sqlx::PgPool,
    id: Uuid,
    sub: &str,
) -> Result<Result<PendingRow, Refusal>, sqlx::Error> {
    type PendingRowQuery = (Option<String>, Option<Value>, String, bool, String, i64);
    let row: Option<PendingRowQuery> = sqlx::query_as(
        "SELECT statement, steps, status, (expires_at <= now()) AS expired, reason, \
                extract(epoch FROM expires_at)::bigint \
         FROM agent_action WHERE id = $1::uuid AND sub = $2",
    )
    .bind(id.to_string())
    .bind(sub)
    .fetch_optional(pool)
    .await?;
    let Some((statement, steps_json, status, expired, reason, expires_epoch)) = row else {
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
    let steps: Vec<PlanStep> = plan_steps_of(statement.as_deref(), steps_json);
    Ok(Ok(PendingRow {
        statement,
        steps,
        reason,
        expires_at: crate::rfc3339::format_rfc3339(expires_epoch),
    }))
}

/// Whether the decision caller may decide: a browser session, or dev mode with no principal.
fn session_only(caller: Option<&Principal>) -> bool {
    matches!(caller.map(|p| p.via), None | Some("session"))
}

/// The user message sent to the model after approval: the observation JSON (row-bearing
/// details follow the endpoint's `sendRows`/`sendAggregates` policy), cut at 8,000 characters.
pub(crate) fn continuation_observation(
    action: &PendingAction,
    answer: &ActionAnswer,
    send_rows: bool,
    send_aggregates: bool,
) -> String {
    let outcomes = answer
        .result
        .as_ref()
        .and_then(|result| result.get("steps"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let steps: Vec<Value> = action
        .steps
        .iter()
        .enumerate()
        .map(|(index, step)| {
            let outcome = outcomes
                .get(index)
                .cloned()
                .unwrap_or_else(|| json!({"status": "not_run", "detail": Value::Null}));
            let status = outcome
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("not_run")
                .to_string();
            let detail = outcome.get("detail").cloned().unwrap_or(Value::Null);
            let row_bearing = detail.get("rows").is_some()
                || detail.get("row_count").is_some()
                || detail.get("rowCount").is_some();
            let detail = if row_bearing {
                crate::ask_agent::with_rows_policy(detail, send_rows, send_aggregates)
            } else {
                detail
            };
            json!({
                "index": index + 1,
                "kind": step.kind,
                "class": step.class,
                "target": step.target,
                "status": status,
                "detail": detail,
            })
        })
        .collect();
    let observation = json!({
        "status": answer.status,
        "steps": steps,
    });
    let observation = crate::ask_agent::cut(observation, crate::ask_agent::MAX_TOOL_RESULT_CHARS);
    let rendered = serde_json::to_string(&observation).unwrap_or_else(|_| "{}".to_string());
    let outcome = if answer.status == "approved" {
        "All steps ran."
    } else {
        "One or more steps failed."
    };
    format!(
        "The person approved the plan. {outcome} The observation is:\n{rendered}\nContinue the task: read every write back with sql_read and cite the check in your final answer. If another change is needed, propose it again with propose_actions. If a step failed, explain the failure and do not silently retry it."
    )
}

/// `POST /api/agent-jobs/{id}/propose` body: the plan a pod job's model proposes.
#[derive(Deserialize, ToSchema)]
pub(crate) struct AgentJobProposeRequest {
    /// The plan's steps (1 to 5, same shapes as `propose_actions`): SQL, tool or operation.
    #[schema(value_type = Vec<Object>)]
    pub steps: Vec<Value>,
    /// Why the model proposes the plan, at most 500 characters.
    pub reason: String,
}

/// One plan's state for the pod job polling its decision.
#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AgentJobProposalState {
    /// `pending`, `approved`, `rejected`, `expired`, `cancelled` or `failed`.
    pub state: String,
    /// What the model continues from, present for `approved`, `rejected` and `expired`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observation: Option<String>,
}

/// The endpoint's row policy for a pod job observation, or both off when it cannot be read.
async fn observation_policy(state: &AppState, endpoint: Option<&str>) -> (bool, bool) {
    let Some(name) = endpoint.filter(|name| !name.trim().is_empty()) else {
        return (false, false);
    };
    let Some(kube) = state.kube.clone() else {
        return (false, false);
    };
    match crate::model_endpoints::endpoints_api(kube).get(name).await {
        Ok(object) => {
            let row = crate::model_endpoints::row(&object);
            (row.send_rows, row.send_aggregates)
        }
        Err(_) => (false, false),
    }
}

/// The job a proposal route names, when it is the caller's own pod job (foreign is `404`).
async fn pod_job_for_caller(
    pool: &sqlx::PgPool,
    state: &AppState,
    caller: Option<&Extension<Principal>>,
    id: &str,
) -> Result<crate::agent_jobs::PodJobInfo, crate::error::Fail> {
    let not_found = || crate::error::Fail::new(StatusCode::NOT_FOUND, NOT_FOUND);
    let sub = crate::ask::caller_sub(state, caller);
    let info = match crate::agent_jobs::pod_job(pool, id).await {
        Ok(Some(info)) => info,
        Ok(None) => return Err(not_found()),
        Err(e) => {
            tracing::warn!(error = %e, "agent job: the job was not read");
            return Err(crate::error::Fail::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the Agent job was not read",
            ));
        }
    };
    if info.sub != sub {
        return Err(not_found());
    }
    if caller.map(|caller| caller.0.via) == Some("agent") {
        let pod = crate::agent_pods::name_for(&sub);
        // A pod job must name this person's own pod; an inline job (no pod) reaches the
        // route's own `409 this job is not a pod job`.
        if let Some(job_pod) = info.pod.as_deref()
            && job_pod != pod
        {
            return Err(not_found());
        }
    }
    Ok(info)
}

/// `POST /api/agent-jobs/{id}/propose`: check and store one plan a pod job proposed.
#[utoipa::path(
    post,
    operation_id = "agent_job_propose",
    path = "/api/agent-jobs/{id}/propose",
    tag = "public",
    description = "Checks every step of a plan a managed pod job's model proposed, as the job's person, and stores it as a `pending` action: answers the `PendingAction` JSON (`id`, `statement`, `reason`, `expiresAt`, `steps`). A step that cannot be planned answers `400` `{\"error\": \"<sentence>\"}` and stores nothing. The job must be the caller's own (a foreign or missing job is a `404`; an agent principal may only reach its own pod's job), `running`, a pod job, and have no plan waiting: otherwise `409`. A job may propose at most 10 plans (`POD_MAX_PROPOSALS`): the eleventh is a `409` `this job has proposed 10 plans, its limit`. The pod still holds no right: the plan is checked and later approved as the person.",
    params(("id" = String, Path, description = "The job id")),
    request_body = AgentJobProposeRequest,
    responses(
        (status = 200, description = "The checked plan, now pending the person's decision", body = PendingAction),
        (status = 400, description = "The plan is not plannable as written", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such job for the caller", body = crate::openapi::ErrorResponse),
        (status = 409, description = "The job is not running, is not a pod job, has a plan waiting, or reached its plan limit", body = crate::openapi::ErrorResponse),
        (status = 500, description = "The plan was not stored", body = crate::openapi::ErrorResponse),
        (status = 503, description = "No state store", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn job_propose(
    State(state): State<Arc<AppState>>,
    caller: Option<Extension<Principal>>,
    Path(id): Path<String>,
    body: ApiJson<AgentJobProposeRequest>,
) -> Response {
    let Some(pool) = state.db.as_ref() else {
        return unavailable();
    };
    let info = match pod_job_for_caller(pool, &state, caller.as_ref(), &id).await {
        Ok(info) => info,
        Err(failure) => return failure.into_response(),
    };
    match crate::agent_jobs::reserve_proposal_slot(pool, &id).await {
        Ok(crate::agent_jobs::ProposalSlot::Ready) => {}
        Ok(crate::agent_jobs::ProposalSlot::NotFound) => {
            return fail(StatusCode::NOT_FOUND, NOT_FOUND);
        }
        Ok(crate::agent_jobs::ProposalSlot::NotRunning) => {
            return fail(StatusCode::CONFLICT, "the job is not running");
        }
        Ok(crate::agent_jobs::ProposalSlot::NotPod) => {
            return fail(StatusCode::CONFLICT, "this job is not a pod job");
        }
        Ok(crate::agent_jobs::ProposalSlot::PendingPlan) => {
            return fail(
                StatusCode::CONFLICT,
                "a plan is already waiting for the person in this job",
            );
        }
        Ok(crate::agent_jobs::ProposalSlot::Limit) => {
            return fail(
                StatusCode::CONFLICT,
                format!(
                    "this job has proposed {} plans, its limit",
                    crate::ask_agent::POD_MAX_PROPOSALS
                ),
            );
        }
        Err(e) => {
            tracing::warn!(error = %e, "agent job: the proposed plans were not counted");
            return fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the plan was not stored; try again",
            );
        }
    }
    let who = crate::auth::caller_identity(&state.dev_user, caller.as_ref().map(|c| &c.0));
    let principal = match caller.as_ref() {
        Some(Extension(caller)) => caller.clone(),
        None => Principal {
            identity: who,
            via: "session",
            access_token: None,
            client_id: None,
        },
    };
    let plan = match create_plan(
        &state,
        pool,
        &info.sub,
        &principal,
        body.0.steps,
        &body.0.reason,
    )
    .await
    {
        Ok(plan) => plan,
        Err(sentence) => return fail(StatusCode::BAD_REQUEST, sentence),
    };
    let data = match serde_json::to_value(&plan) {
        Ok(data) => data,
        Err(e) => {
            tracing::warn!(error = %e, "agent job: the plan could not be serialized");
            return fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the plan could not be stored; try again",
            );
        }
    };
    match crate::agent_jobs::record_pending(pool, &id, &plan.id, &data).await {
        Ok(true) => no_store((StatusCode::OK, Json(plan)).into_response()),
        Ok(false) => {
            discard_plan(pool, &plan.id).await;
            fail(StatusCode::CONFLICT, "the job is no longer running")
        }
        Err(e) => {
            discard_plan(pool, &plan.id).await;
            tracing::warn!(error = %e, "agent job: the pending plan was not stored");
            fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the plan could not be stored; try again",
            )
        }
    }
}

/// Deletes a newly stored plan whose job would not take it, so no orphan row stays behind.
async fn discard_plan(pool: &sqlx::PgPool, action_id: &str) {
    if let Err(e) = sqlx::query("DELETE FROM agent_action WHERE id = $1::uuid")
        .bind(action_id)
        .execute(pool)
        .await
    {
        tracing::warn!(error = %e, "agent action: the unused proposal was not deleted");
    }
}

/// `GET /api/agent-jobs/{id}/proposal/{actionId}`: what became of a pod job's plan.
#[utoipa::path(
    get,
    operation_id = "agent_job_proposal",
    path = "/api/agent-jobs/{id}/proposal/{actionId}",
    tag = "public",
    description = "What became of one plan a managed pod job proposed: `{\"state\": \"pending\"|\"approved\"|\"rejected\"|\"expired\"|\"cancelled\"|\"failed\", \"observation\": \"...\"}`. `observation` is present for `approved`, `rejected` and `expired`: the text the model continues from, built as approval builds it. A job `cancelled` answers `cancelled`; a job `failed` or `interrupted` answers `failed`; otherwise a recorded `observation` event answers `approved` or `rejected`, a pending action past its expiry answers `expired`, and an already decided action with no recorded observation yet answers `approved` or `rejected` from the action row. The job and the action must belong to the caller; anything else is a `404`.",
    params(
        ("id" = String, Path, description = "The job id"),
        ("actionId" = String, Path, description = "The plan's id"),
    ),
    responses(
        (status = 200, description = "The plan's state", body = AgentJobProposalState),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such job or plan for the caller", body = crate::openapi::ErrorResponse),
        (status = 500, description = "The proposal was not read", body = crate::openapi::ErrorResponse),
        (status = 503, description = "No state store", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn job_proposal(
    State(state): State<Arc<AppState>>,
    caller: Option<Extension<Principal>>,
    Path((id, action_id)): Path<(String, String)>,
) -> Response {
    let Some(pool) = state.db.as_ref() else {
        return unavailable();
    };
    let info = match pod_job_for_caller(pool, &state, caller.as_ref(), &id).await {
        Ok(info) => info,
        Err(failure) => return failure.into_response(),
    };
    let Ok(action_uuid) = Uuid::parse_str(action_id.trim()) else {
        return not_found();
    };
    let action_id = action_uuid.to_string();
    match crate::agent_jobs::action_belongs_to_job(pool, &id, &action_id).await {
        Ok(true) => {}
        Ok(false) => return not_found(),
        Err(e) => {
            tracing::warn!(error = %e, "agent job: the proposal binding was not read");
            return fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the proposal was not read",
            );
        }
    }
    type ActionRow = (
        Option<String>,
        Option<Value>,
        String,
        Option<Value>,
        String,
        bool,
        i64,
    );
    let row: Option<ActionRow> = match sqlx::query_as(
        "SELECT statement, steps, status, result, reason, (expires_at <= now()), \
                extract(epoch FROM expires_at)::bigint \
         FROM agent_action WHERE id = $1::uuid AND sub = $2",
    )
    .bind(&action_id)
    .bind(&info.sub)
    .fetch_optional(pool)
    .await
    {
        Ok(row) => row,
        Err(e) => {
            tracing::warn!(error = %e, "agent job: the proposal was not read");
            return fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the proposal was not read",
            );
        }
    };
    let Some((statement, steps_json, status, result, reason, expired, expires_epoch)) = row else {
        return not_found();
    };
    let answer_state = |proposal_state: &str, observation: Option<String>| {
        no_store(
            (
                StatusCode::OK,
                Json(AgentJobProposalState {
                    state: proposal_state.to_string(),
                    observation,
                }),
            )
                .into_response(),
        )
    };
    if info.state == "cancelled" {
        return answer_state("cancelled", None);
    }
    if info.state == "failed" || info.state == "interrupted" {
        return answer_state("failed", None);
    }
    if status == "pending" && expired {
        if let Err(e) = crate::agent_jobs::finish_proposal_for_action(
            pool,
            &action_id,
            false,
            EXPIRED_OBSERVATION,
        )
        .await
        {
            tracing::warn!(error = %e, "agent job: the expired proposal was not recorded");
        }
        return answer_state("expired", Some(EXPIRED_OBSERVATION.to_string()));
    }
    match crate::agent_jobs::observation_for_action(pool, &id, &action_id).await {
        Ok(Some(observation)) => {
            return answer_state(
                if observation.approved {
                    "approved"
                } else {
                    "rejected"
                },
                Some(observation.text),
            );
        }
        Ok(None) => {}
        Err(e) => {
            tracing::warn!(error = %e, "agent job: the observation was not read");
            return fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the proposal was not read",
            );
        }
    }
    if status == "pending" {
        return answer_state("pending", None);
    }
    if status == "rejected" {
        return answer_state("rejected", Some("the person rejected the plan".to_string()));
    }
    if status != "approved" && status != "failed" {
        return fail(StatusCode::CONFLICT, "the proposal is not pending");
    }
    let steps = plan_steps_of(statement.as_deref(), steps_json);
    let action = PendingAction {
        id: action_id.clone(),
        statement: statement.unwrap_or_default(),
        reason,
        expires_at: crate::rfc3339::format_rfc3339(expires_epoch),
        steps,
    };
    let outcome = ActionAnswer { status, result };
    let (send_rows, send_aggregates) = observation_policy(&state, info.endpoint.as_deref()).await;
    let observation = continuation_observation(&action, &outcome, send_rows, send_aggregates);
    answer_state("approved", Some(observation))
}

/// `POST /api/ask/actions/{id}/approve` (D4): run the plan's steps in order as the caller,
/// stop at the first failure, store how it ended, and answer `{status, result}`.
#[utoipa::path(
    post,
    operation_id = "ask_action_approve",
    path = "/api/ask/actions/{id}/approve",
    tag = "public",
    description = "Approve one plan the Agent proposed: the steps run in order **as the caller** — SQL exactly as the person's own SQL editor would, `pipeline_start` as the Pipelines page starts it — and the engine, the catalog and the pipeline view decide whether they may. Nova adds no right. Approve only in your own browser session: a bearer token or an agent call is a `403`. A proposal that another person made, or that does not exist, is a `404`; one older than 15 minutes is a `410`; one already decided is a `409`. The answer's `status` is `approved` with `{\"steps\": [{\"status\": \"ran\", …}]}`, or `failed` with the failing step's sentence and the later steps as `not_run` — a refusal is a `200`, because the decision itself was taken. Every step that ran writes one `mcp_call` row with `mode: agent` and the approval id. The decision is recorded on the audit target.",
    params(("id" = String, Path, description = "The proposal's id, from the answer's `pendingAction.id`")),
    responses(
        (status = 200, description = "The decision and how it ended", body = ActionAnswer),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 403, description = "Not your own browser session", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such proposal for this person", body = crate::openapi::ErrorResponse),
        (status = 409, description = "The proposal was already decided", body = crate::openapi::ErrorResponse),
        (status = 410, description = "The proposal has expired", body = crate::openapi::ErrorResponse),
        (status = 500, description = "The plan ran but its continuation could not be read", body = crate::openapi::ErrorResponse),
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
    if !session_only(caller.as_ref().map(|c| &c.0)) {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "forbidden", "detail": SESSION_ONLY})),
        )
            .into_response();
    }
    let Ok(id) = Uuid::parse_str(id.trim()) else {
        return not_found();
    };
    let sub = sub_of(caller.as_ref().map(|c| &c.0), &state.dev_user);
    let PendingRow {
        statement,
        steps,
        reason,
        expires_at,
    } = match pending_row(pool, id, &sub).await {
        Ok(Ok(row)) => row,
        Ok(Err(refusal)) => {
            if matches!(refusal.status, StatusCode::GONE | StatusCode::CONFLICT) {
                crate::ask::forget_continuation(pool, &id.to_string()).await;
            }
            return fail(refusal.status, refusal.message);
        }
        Err(e) => return store_failed(e),
    };
    if steps.is_empty() {
        return fail(StatusCode::NOT_FOUND, NOT_FOUND);
    }
    // Claim the row before anything runs, so two clicks cannot run it twice.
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
        Ok(_) => {
            crate::ask::forget_continuation(pool, &id.to_string()).await;
            return fail(StatusCode::CONFLICT, DECIDED);
        }
        Err(e) => return store_failed(e),
    }
    let principal = caller.as_ref().map(|c| c.0.clone());
    let mut outcomes: Vec<Value> = Vec::with_capacity(steps.len());
    let mut failed_at: Option<usize> = None;
    for step in &steps {
        if failed_at.is_some() {
            outcomes.push(json!({"status": "not_run", "detail": Value::Null}));
            continue;
        }
        if let Some(sentence) = approve_refusal(&state, principal.as_ref(), step).await {
            // A grant revoked after propose: the step never runs and writes no audit row;
            // later steps are `not_run`, the same shape as an engine refusal.
            failed_at = Some(outcomes.len());
            outcomes.push(json!({"status": "failed", "detail": json!({"error": sentence})}));
            continue;
        }
        let (status, detail, audit_tool, audit_status) =
            run_step(&state, principal.clone(), step, &id.to_string()).await;
        // Every step that ran writes one `mcp_call` row, with the approval id (#2877).
        if !(step.kind == "tool" && step.class == "metadata")
            && let Some(pool) = state.db.as_ref()
        {
            let record = crate::mcp_audit::CallRecord {
                sub: &sub,
                client: None,
                tool: audit_tool,
                status: audit_status,
                duration_ms: 0,
                arguments_sha256: &step.arguments_sha256,
                class: &step.class,
                target: step.target.as_deref(),
                conversation_id: None,
                endpoint: None,
                mode: Some("agent"),
                approval_id: Some(&id.to_string()),
            };
            if let Err(e) = crate::mcp_audit::record(pool, record).await {
                tracing::warn!(error = %e, "agent action: the step audit row was not stored");
            }
        }
        if status != "ran" {
            failed_at = Some(outcomes.len());
        }
        outcomes.push(json!({"status": status, "detail": detail}));
    }
    let outcome = if failed_at.is_some() {
        "failed"
    } else {
        "approved"
    };
    let result = json!({"steps": outcomes});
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
    let first = statement
        .as_deref()
        .or_else(|| steps.first().and_then(|s| s.sql.as_deref()))
        .unwrap_or("");
    crate::audit::agent_data_change_event(&sub, &id.to_string(), outcome, first);
    let action_answer = ActionAnswer {
        status: outcome.to_string(),
        result: Some(result),
    };
    let approved = PendingAction {
        id: id.to_string(),
        statement: statement.clone().unwrap_or_default(),
        reason,
        expires_at,
        steps: steps.clone(),
    };
    // A pod job waits on this plan through `pending_action`: record the observation the pod
    // continues from. Inline jobs have no `pending_action`, so this matches nothing.
    let (pod_send_rows, pod_send_aggregates) =
        match crate::agent_jobs::pending_pod_endpoint(pool, &id.to_string()).await {
            Ok(Some(endpoint)) => observation_policy(&state, endpoint.as_deref()).await,
            _ => (false, false),
        };
    let pod_observation = continuation_observation(
        &approved,
        &action_answer,
        pod_send_rows,
        pod_send_aggregates,
    );
    if let Err(e) =
        crate::agent_jobs::finish_proposal_for_action(pool, &id.to_string(), true, &pod_observation)
            .await
    {
        tracing::warn!(error = %e, "agent action: the pod job observation was not stored");
    }
    match crate::ask::take_continuation(pool, &id.to_string(), &sub).await {
        Ok(Some(continuation)) => {
            let observation = continuation_observation(
                &approved,
                &action_answer,
                continuation.send_rows,
                continuation.send_aggregates,
            );
            crate::ask::spawn_continuation(
                &state,
                continuation,
                principal,
                approved,
                action_answer.clone(),
                observation,
            )
            .await;
        }
        Ok(None) => {}
        Err(e) => {
            tracing::warn!(error = %e, "agent action: the continuation was not read");
            return continuation_lost();
        }
    }
    no_store((StatusCode::OK, Json(action_answer)).into_response())
}

/// Re-check one stored step as the approving principal (#3227): a grant revoked between
/// propose and approve refuses the step here, before anything runs. Answers the refusal
/// sentence, or `None` when the step may run.
async fn approve_refusal(
    state: &Arc<AppState>,
    caller: Option<&Principal>,
    step: &PlanStep,
) -> Option<String> {
    if (step.kind == "tool" && step.class == "metadata") || step.kind == "api" {
        return None;
    }
    if step.kind == "sql" {
        let sql = step.sql.as_deref().unwrap_or_default();
        let schema_breaking = crate::sql_class::is_schema_breaking(sql);
        let target = crate::sql_class::statement_class(sql)
            .ok()
            .and_then(|(_, _, target)| target)
            .or_else(|| crate::sql_class::schema_breaking_target(sql));
        if schema_breaking {
            let dev;
            let identity = match caller {
                Some(principal) => &principal.identity,
                None => {
                    dev = crate::auth::Identity::dev_admin(&state.dev_user);
                    &dev
                }
            };
            if let Some(catalog) = target.as_ref().and_then(|t| t.catalog.as_deref())
                && let Some(sentence) =
                    crate::catalog::supervision_step_refusal(state, identity, catalog).await
            {
                return Some(sentence);
            }
        }
        match target.as_ref().and_then(|t| t.catalog.as_deref()) {
            Some(catalog) if crate::catalog::catalog_external_read_only(state, catalog).await => {
                Some(external_read_only_sentence(catalog))
            }
            Some(catalog) if crate::catalog::catalog_can_write(state, caller, catalog).await => {
                None
            }
            Some(catalog) => Some(no_write_sentence(catalog)),
            None => Some(no_write_sentence(
                &target
                    .as_ref()
                    .and_then(crate::sql_class::Target::written)
                    .unwrap_or_else(|| "an unqualified table".to_string()),
            )),
        }
    } else {
        // `pipeline_start`: the same visibility read propose used, as the approver.
        let pipeline = step
            .arguments
            .as_ref()
            .and_then(|args| args.get("pipeline"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim()
            .to_string();
        let Some((namespace, name)) = pipeline.split_once('/') else {
            return Some("pipeline must be <namespace>/<name>".to_string());
        };
        if namespace.trim().is_empty() || name.trim().is_empty() {
            return Some("pipeline must be <namespace>/<name>".to_string());
        }
        let dev;
        let identity = match caller {
            Some(principal) => &principal.identity,
            None => {
                // Dev mode without sign-in: the identity is the static dev user.
                dev = crate::auth::Identity::dev_admin(&state.dev_user);
                &dev
            }
        };
        let resources = crate::pipelines::resources(state);
        if crate::pipelines::caller_can_run(
            resources.as_ref(),
            identity,
            namespace.trim(),
            name.trim(),
        )
        .await
        {
            None
        } else {
            Some(format!(
                "you may not run {pipeline}: no such pipeline, or it is not visible to you"
            ))
        }
    }
}

/// Run one plan step as the caller: SQL through Trino, a pipeline through `run_now`.
/// Answers `(step status, detail, audit tool, audit status)`.
async fn run_step(
    state: &Arc<AppState>,
    caller: Option<Principal>,
    step: &PlanStep,
    approval_id: &str,
) -> (&'static str, Value, &'static str, &'static str) {
    if step.kind == "sql" {
        let sql = step.sql.as_deref().unwrap_or_default().to_string();
        match crate::trino::execute_approved_sql(state, sql, caller.as_ref()).await {
            Ok(result) => (
                "ran",
                serde_json::to_value(result).unwrap_or(Value::Null),
                "sql",
                "ok",
            ),
            Err(sentence) => ("failed", json!({"error": sentence}), "sql", "error"),
        }
    } else if step.kind == "api" {
        run_api(state, caller, step).await
    } else {
        if step.class == "metadata" {
            return run_metadata(state, caller, step, approval_id).await;
        }
        let pipeline = step
            .arguments
            .as_ref()
            .and_then(|args| args.get("pipeline"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim()
            .to_string();
        let Some((namespace, name)) = pipeline.split_once('/') else {
            return (
                "failed",
                json!({"error": "pipeline must be <namespace>/<name>"}),
                "pipeline_start",
                "error",
            );
        };
        let Some(principal) = caller else {
            // Dev mode without sign-in: the identity is the static dev user.
            let identity = crate::auth::Identity::dev_admin(&state.dev_user);
            return run_pipeline(state, &identity, namespace.trim(), name.trim()).await;
        };
        run_pipeline(state, &principal.identity, namespace.trim(), name.trim()).await
    }
}

/// Start one pipeline run as the caller and answer the step outcome.
async fn run_pipeline(
    state: &Arc<AppState>,
    identity: &crate::auth::Identity,
    namespace: &str,
    name: &str,
) -> (&'static str, Value, &'static str, &'static str) {
    let resources = crate::pipelines::resources(state);
    match crate::pipelines::run_now(
        resources.as_ref(),
        state.airflow.as_ref(),
        &state.run_starts,
        identity,
        namespace,
        name,
        &crate::pipelines::RunStart::default(),
    )
    .await
    {
        Ok(run) => {
            let detail = serde_json::to_value(&run).unwrap_or(Value::Null);
            ("ran", detail, "pipeline_start", "ok")
        }
        Err(fail) => {
            let detail = json!({"error": fail.message().to_string()});
            ("failed", detail, "pipeline_start", "error")
        }
    }
}

/// Run one metadata step through the MCP tool, as the approver, with the write scope. The
/// tool writes its own `mcp_call` row; the approval id travels in the agent context.
async fn run_metadata(
    state: &Arc<AppState>,
    caller: Option<Principal>,
    step: &PlanStep,
    approval_id: &str,
) -> (&'static str, Value, &'static str, &'static str) {
    let tool = step.tool.clone().unwrap_or_default();
    let Some(cfg) = state.mcp.as_ref() else {
        let detail =
            json!({"error": "Nova's MCP endpoint is off (mcpEnabled), so this step cannot run"});
        return ("failed", detail, "metadata", "error");
    };
    let principal = crate::ask::tool_principal(caller.as_ref(), state);
    let facts = crate::auth::BearerFacts {
        scopes: vec![
            crate::mcp::READ_SCOPE.to_string(),
            crate::mcp::WRITE_SCOPE.to_string(),
        ],
        client_id: Some("nova-agent-plan".to_string()),
        agent: Some(crate::auth::AgentContext {
            mode: "agent".to_string(),
            approval_id: Some(approval_id.to_string()),
            ..Default::default()
        }),
    };
    let request = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": tool, "arguments": step.arguments.clone().unwrap_or(Value::Null)},
    });
    let response =
        crate::mcp::call_tool(state, cfg, &principal, &facts, Some(json!(1)), &request).await;
    let (_, body) = body_of(response).await;
    let value = crate::ask::tool_value(&tool, &body);
    if value.get("error").is_some() {
        ("failed", value, "metadata", "error")
    } else {
        ("ran", value, "metadata", "ok")
    }
}

/// `POST /api/ask/actions/{id}/reject` (D4): store `rejected`; nothing runs.
#[utoipa::path(
    post,
    operation_id = "ask_action_reject",
    path = "/api/ask/actions/{id}/reject",
    tag = "public",
    description = "Reject one plan the Agent proposed: nothing runs, and the row is stored as `rejected`. Reject only in your own browser session: a bearer token or an agent call is a `403`. A proposal that another person made, or that does not exist, is a `404`; one older than 15 minutes is a `410`; one already decided is a `409`. The decision is recorded on the audit target.",
    params(("id" = String, Path, description = "The proposal's id, from the answer's `pendingAction.id`")),
    responses(
        (status = 200, description = "The rejection was stored", body = ActionAnswer),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 403, description = "Not your own browser session", body = crate::openapi::ErrorResponse),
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
    if !session_only(caller.as_ref().map(|c| &c.0)) {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "forbidden", "detail": SESSION_ONLY})),
        )
            .into_response();
    }
    let Ok(id) = Uuid::parse_str(id.trim()) else {
        return not_found();
    };
    let sub = sub_of(caller.as_ref().map(|c| &c.0), &state.dev_user);
    let PendingRow { statement, .. } = match pending_row(pool, id, &sub).await {
        Ok(Ok(row)) => row,
        Ok(Err(refusal)) => {
            if matches!(refusal.status, StatusCode::GONE | StatusCode::CONFLICT) {
                crate::ask::forget_continuation(pool, &id.to_string()).await;
            }
            return fail(refusal.status, refusal.message);
        }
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
        Ok(_) => {
            crate::ask::forget_continuation(pool, &id.to_string()).await;
            return fail(StatusCode::CONFLICT, DECIDED);
        }
        Err(e) => return store_failed(e),
    }
    crate::audit::agent_data_change_event(
        &sub,
        &id.to_string(),
        "rejected",
        statement.as_deref().unwrap_or(""),
    );
    crate::ask::forget_continuation(pool, &id.to_string()).await;
    if let Err(e) = crate::agent_jobs::finish_proposal_for_action(
        pool,
        &id.to_string(),
        false,
        "the person rejected the plan",
    )
    .await
    {
        tracing::warn!(error = %e, "agent action: the pod job rejection was not stored");
    }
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

/// One of the caller's plans as the Proposals page lists it (#123): the plan, how it stands
/// and, once decided, how it ended.
#[derive(Debug, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AgentPlan {
    /// The plan, as the card draws it.
    pub action: PendingAction,
    /// `pending`, `approved`, `rejected` or `failed`; a pending plan past `expiresAt` is `expired`.
    pub status: String,
    /// The decision's result, as `approve` answered it; `null` while pending and for a rejection.
    #[schema(value_type = Option<Object>)]
    pub result: Option<Value>,
    /// RFC 3339: when the Agent proposed it.
    pub created_at: String,
}

/// The answer of `GET /api/ask/actions`.
#[derive(Debug, Serialize, utoipa::ToSchema)]
pub(crate) struct AgentPlans {
    pub plans: Vec<AgentPlan>,
}

/// One stored `agent_action` row as the list reads it: the id, statement, reason, steps,
/// status, result, whether the window passed, and the two epochs.
type AgentPlanRow = (
    String,
    Option<String>,
    String,
    Option<Value>,
    String,
    Option<Value>,
    bool,
    i64,
    i64,
);

/// `GET /api/ask/actions` (#123): the caller's own plans of the last 7 days, newest first.
#[utoipa::path(
    get,
    operation_id = "ask_actions_list",
    path = "/api/ask/actions",
    tag = "public",
    description = "The caller's own Agent plans of the last 7 days, newest first, at most 50: each plan's steps and reason, its status (`pending`, `expired`, `approved`, `rejected` or `failed`), the decision's result and when it was proposed. Only the caller's rows, never another person's. A pending plan is decided with `/api/ask/actions/{id}/approve` or `/reject` in the person's own browser session. Without a state store the answer is 503. Answers `Cache-Control: no-store`.",
    responses(
        (status = 200, description = "The caller's plans", body = AgentPlans),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 503, description = "The state store is not configured", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn list(
    State(state): State<Arc<AppState>>,
    caller: Option<Extension<Principal>>,
) -> Response {
    let Some(pool) = state.db.as_ref() else {
        return unavailable();
    };
    let sub = sub_of(caller.as_ref().map(|c| &c.0), &state.dev_user);
    let rows: Result<Vec<AgentPlanRow>, _> = sqlx::query_as(
        "SELECT id::text, statement, reason, steps, status, result, (expires_at <= now()) AS expired, \
                extract(epoch FROM expires_at)::bigint, extract(epoch FROM created_at)::bigint \
         FROM agent_action WHERE sub = $1 AND created_at > now() - interval '7 days' \
         ORDER BY created_at DESC LIMIT 50",
    )
    .bind(&sub)
    .fetch_all(pool)
    .await;
    let rows = match rows {
        Ok(rows) => rows,
        Err(e) => return store_failed(e),
    };
    let plans = rows
        .into_iter()
        .map(
            |(id, statement, reason, steps, status, result, expired, expires, created)| {
                let steps = plan_steps_of(statement.as_deref(), steps);
                let status = if status == "pending" && expired {
                    "expired".to_string()
                } else {
                    status
                };
                AgentPlan {
                    action: PendingAction {
                        id,
                        statement: statement.unwrap_or_default(),
                        reason,
                        expires_at: crate::rfc3339::format_rfc3339(expires),
                        steps,
                    },
                    status,
                    result,
                    created_at: crate::rfc3339::format_rfc3339(created),
                }
            },
        )
        .collect();
    no_store((StatusCode::OK, Json(AgentPlans { plans })).into_response())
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

/// The plan ran, but its continuation could not be read from the database.
fn continuation_lost() -> Response {
    no_store(fail(
        StatusCode::INTERNAL_SERVER_ERROR,
        "the plan ran, but its continuation could not be read",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn continuation_lost_answers_500_with_no_store() {
        let response = continuation_lost();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::CACHE_CONTROL)
                .unwrap(),
            "no-store"
        );
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            body,
            json!({"error": "the plan ran, but its continuation could not be read"})
        );
    }

    #[test]
    fn insert_update_delete_merge_and_ctas_may_be_proposed() {
        let class_of = |sql: &str| {
            let (class, kind, _) = crate::sql_class::statement_class(sql).expect(sql);
            (class, kind)
        };
        for (sql, kind) in [
            ("INSERT INTO bronze.shop.customers VALUES (1)", "INSERT"),
            ("insert into bronze.shop.customers (id) select 1", "INSERT"),
            ("UPDATE gold.orders SET total = 0", "UPDATE"),
            ("DELETE FROM gold.orders WHERE id = 1", "DELETE"),
            (
                "MERGE INTO gold.orders t USING src s ON t.id = s.id WHEN MATCHED THEN DELETE",
                "MERGE",
            ),
            (
                "CREATE TABLE gold.copy AS SELECT * FROM gold.shop.orders",
                "CREATE TABLE AS",
            ),
            (
                "create table if not exists gold.copy as select 1",
                "CREATE TABLE AS",
            ),
            (
                "CREATE OR REPLACE TABLE gold.copy AS SELECT 1",
                "CREATE TABLE AS",
            ),
            // Trino writes the query in parentheses too.
            (
                "CREATE TABLE gold.copy AS(SELECT * FROM gold.shop.orders)",
                "CREATE TABLE AS",
            ),
            ("  INSERT INTO t VALUES (1);  ", "INSERT"),
        ] {
            let (class, got) = class_of(sql);
            let expected = if sql.contains("OR REPLACE") {
                crate::sql_class::Class::Destructive
            } else {
                crate::sql_class::Class::Change
            };
            assert_eq!((class, got), (expected, kind), "{sql}");
        }
    }

    #[test]
    fn target_catalog_reads_the_five_kinds() {
        let catalog_of = |sql: &str| {
            crate::sql_class::statement_class(sql)
                .expect(sql)
                .2
                .and_then(|target| target.catalog)
        };
        assert_eq!(
            catalog_of("INSERT INTO bronze.shop.customers VALUES (1)").as_deref(),
            Some("bronze")
        );
        assert_eq!(
            catalog_of("DELETE FROM \"Gold\".s.t WHERE 1=1").as_deref(),
            Some("gold")
        );
        assert_eq!(
            catalog_of("MERGE INTO silver.a.b USING src s ON 1=1").as_deref(),
            Some("silver")
        );
        assert_eq!(
            catalog_of("CREATE OR REPLACE TABLE playground.x.y AS SELECT 1").as_deref(),
            Some("playground")
        );
        assert_eq!(
            catalog_of("CREATE TABLE IF NOT EXISTS playground.x.y AS SELECT 1").as_deref(),
            Some("playground")
        );
        // Two parts name no catalog: the engine decides at approval.
        assert_eq!(catalog_of("UPDATE orders SET total = 0"), None);
        assert_eq!(
            catalog_of("-- note\nINSERT INTO bronze.a.b SELECT 1").as_deref(),
            Some("bronze")
        );
    }

    #[test]
    fn drop_alter_grant_truncate_are_classified() {
        let classify = |sql: &str| crate::sql_class::statement_class(sql);
        for sql in [
            "DROP TABLE gold.shop.orders",
            "TRUNCATE TABLE gold.orders",
            "ALTER TABLE gold.orders DROP COLUMN x",
        ] {
            let (class, _, _) = classify(sql).expect(sql);
            assert_eq!(class, crate::sql_class::Class::Destructive, "{sql}");
        }
        for sql in [
            "ALTER TABLE gold.orders ADD COLUMN x int",
            // A bare `CREATE TABLE` and a view/schema are changes now.
            "CREATE TABLE gold.empty (id bigint)",
            "CREATE VIEW gold.v AS SELECT 1",
            "CREATE SCHEMA gold",
            "CREATE VIEW gold.v COMMENT 'the table view' AS SELECT 1",
        ] {
            let (class, _, _) = classify(sql).expect(sql);
            assert_eq!(class, crate::sql_class::Class::Change, "{sql}");
        }
        for sql in [
            "GRANT SELECT ON gold.orders TO bob",
            "REVOKE SELECT ON gold.orders FROM bob",
        ] {
            let refusal = classify(sql).expect_err(sql);
            assert_eq!(refusal.class, crate::sql_class::Class::Never);
            assert_eq!(
                refusal.sentence, "access is managed on the Catalog resource, not with SQL",
                "{sql}"
            );
        }
        let refusal = classify("SELECT * FROM gold.shop.orders").expect("read");
        assert_eq!(refusal.0, crate::sql_class::Class::Read);
        let refusal =
            classify("CALL system.sync_partition_metadata('gold')").expect_err("other CALL");
        assert_eq!(refusal.sentence, "this statement cannot be proposed");
        let refusal = classify("   ").expect_err("empty");
        assert_eq!(refusal.sentence, "the statement is empty");
    }

    #[test]
    fn two_statements_are_refused() {
        let refusal =
            crate::sql_class::statement_class("INSERT INTO t VALUES (1); INSERT INTO t VALUES (2)")
                .expect_err("two statements");
        assert_eq!(refusal.sentence, "one statement only");
        // A `;` inside a literal is text, not a second statement.
        let (class, kind, _) =
            crate::sql_class::statement_class("INSERT INTO t VALUES ('a;b');").expect("one");
        assert_eq!(class, crate::sql_class::Class::Change);
        assert_eq!(kind, "INSERT");
    }

    #[test]
    fn a_leading_comment_is_skipped() {
        let (_, kind, _) = crate::sql_class::statement_class(
            "-- 50 new customers\nINSERT INTO bronze.shop.customers VALUES (1)",
        )
        .expect("comment before insert");
        assert_eq!(kind, "INSERT");
        let (class, kind, _) = crate::sql_class::statement_class(
            "/* a block comment */\n  DELETE FROM bronze.shop.customers",
        )
        .expect("comment before delete");
        assert_eq!(
            (class, kind),
            (crate::sql_class::Class::Destructive, "DELETE")
        );
    }

    #[test]
    fn a_sql_step_stores_its_class_and_target_catalog() {
        let sql = "INSERT INTO bronze.shop.customers VALUES (1)";
        let (class, _, target) = crate::sql_class::statement_class(sql).expect(sql);
        let step = plan_sql_step(sql.to_string(), class, target);
        assert_eq!(step.class, "change");
        assert_eq!(step.target.as_deref(), Some("bronze"));
        assert_eq!(step.object.as_deref(), Some("bronze.shop.customers"));
        let sql = "DROP TABLE bronze.shop.customers";
        let (class, _, target) = crate::sql_class::statement_class(sql).expect(sql);
        let step = plan_sql_step(sql.to_string(), class, target);
        assert_eq!(step.class, "destructive");
        assert_eq!(step.target.as_deref(), Some("bronze"));
        assert_eq!(step.object.as_deref(), Some("bronze.shop.customers"));
        let sql = "INSERT INTO shop.orders VALUES (1)";
        let (class, _, target) = crate::sql_class::statement_class(sql).expect(sql);
        let step = plan_sql_step(sql.to_string(), class, target);
        assert_eq!(step.target, None);
        assert_eq!(step.object.as_deref(), Some("shop.orders"));
    }

    #[tokio::test]
    async fn a_read_statement_is_refused_as_a_plan_step() {
        let state = crate::router_tests::test_state_with_db(None);
        let who = principal("alice");
        let raw = json!({"sql": "SELECT * FROM gold.shop.orders"});
        let err = check_step(&state, &who, &raw, "look")
            .await
            .expect_err("a read statement must be refused");
        assert_eq!(
            err,
            "read statements run directly with sql_read, not in a plan"
        );
    }

    #[tokio::test]
    async fn a_destructive_statement_naming_no_catalog_is_refused_for_a_non_administrator() {
        let state = crate::router_tests::test_state_with_db(None);
        let who = principal("alice");
        let raw = json!({"sql": "DROP TABLE orders"});
        let err = check_step(&state, &who, &raw, "drop")
            .await
            .expect_err("non-administrator destructive step without a catalog");
        assert_eq!(
            err,
            "a destructive or schema-breaking statement must name its catalog; the production check cannot be made"
        );
        let mut root = principal("root");
        root.identity.is_admin = true;
        let err = check_step(&state, &root, &raw, "drop")
            .await
            .expect_err("no catalog: the writer check still refuses");
        assert_eq!(err, no_write_sentence("orders"));
    }

    /// A cluster client whose API server answers `Catalog` GETs from `items`.
    async fn fake_catalog_kube(items: Vec<Value>) -> kube::Client {
        use axum::{
            Json, Router,
            extract::{Path, State},
            http::StatusCode,
            routing::get,
        };

        async fn one(
            State(items): State<Arc<Vec<Value>>>,
            Path((_namespace, name)): Path<(String, String)>,
        ) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
            items
                .iter()
                .find(|item| item["metadata"]["name"] == name.as_str())
                .cloned()
                .map(Json)
                .ok_or_else(|| {
                    (
                        StatusCode::NOT_FOUND,
                        Json(json!({
                            "kind": "Status",
                            "apiVersion": "v1",
                            "status": "Failure",
                            "reason": "NotFound",
                            "code": 404,
                            "message": format!("catalogs.stardelt.io \"{name}\" not found")
                        })),
                    )
                })
        }

        let app = Router::new()
            .route(
                "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/catalogs/{name}",
                get(one),
            )
            .with_state(Arc::new(items));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let url = format!("http://{addr}").parse().unwrap();
        kube::Client::try_from(kube::Config::new(url)).expect("a client for the fake API")
    }

    #[tokio::test]
    async fn a_sql_write_against_an_external_catalog_is_refused_even_for_an_administrator() {
        let kube = fake_catalog_kube(vec![json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Catalog",
            "metadata": { "name": "partner" },
            "spec": {
                "source": "external",
                "external": { "connectionRef": "partner-iceberg", "readOnly": true }
            }
        })])
        .await;
        let state = crate::router_tests::test_state_with_kube(kube);
        let mut root = principal("root");
        root.identity.is_admin = true;

        let sql = "INSERT INTO partner.shop.orders VALUES (1)";
        let err = check_step(&state, &root, &json!({ "sql": sql }), "add a row")
            .await
            .expect_err("an external catalog write must be refused");
        assert_eq!(err, external_read_only_sentence("partner"));

        // A stored plan is checked again at approval, and stays refused.
        let (class, _, target) = crate::sql_class::statement_class(sql).unwrap();
        let step = plan_sql_step(sql.to_string(), class, target);
        assert_eq!(
            approve_refusal(&state, Some(&root), &step).await,
            Some(external_read_only_sentence("partner"))
        );

        // An internal catalog is not refused by the external check; the unreachable engine
        // is what fails the rest of the step.
        let err = check_step(
            &state,
            &root,
            &json!({ "sql": "INSERT INTO finance.shop.orders VALUES (1)" }),
            "add a row",
        )
        .await
        .expect_err("the engine is unreachable");
        assert!(!err.contains("external and read-only"), "{err}");
    }

    #[tokio::test]
    async fn a_destructive_step_on_a_production_catalog_needs_an_admin_or_owner() {
        let kube = fake_catalog_kube(vec![json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Catalog",
            "metadata": { "name": "gold" },
            "spec": {
                "supervision": "production",
                "owner": "stardelt-finops",
                "grants": [{ "group": "stardelt-finops", "verb": "write" }]
            }
        })])
        .await;
        let state = crate::router_tests::test_state_with_kube(kube);
        let alice = principal("alice");
        let sql = "DROP TABLE gold.shop.orders";
        let expected = "a destructive or schema-breaking statement on the production catalog gold is proposed only by an administrator or the catalog owner";

        let err = check_step(&state, &alice, &json!({ "sql": sql }), "drop")
            .await
            .expect_err("a non-owner cannot propose a destructive production step");
        assert_eq!(err, expected);

        let (class, _, target) = crate::sql_class::statement_class(sql).unwrap();
        let step = plan_sql_step(sql.to_string(), class, target);
        assert_eq!(
            approve_refusal(&state, Some(&alice), &step)
                .await
                .as_deref(),
            Some(expected)
        );

        let mut owner = principal("owner");
        owner.identity.groups = vec!["stardelt-finops".into()];
        assert_eq!(approve_refusal(&state, Some(&owner), &step).await, None);

        let mut root = principal("root");
        root.identity.is_admin = true;
        assert_eq!(approve_refusal(&state, Some(&root), &step).await, None);

        // The approved step runs through `execute_approved_sql`: the direct-editor guard is
        // bypassed, so this internal catalog is not refused before the unreachable engine.
        let (status, detail, tool, audit) = run_step(&state, Some(alice), &step, "a1").await;
        assert_eq!((status, tool, audit), ("failed", "sql", "error"));
        assert_eq!(detail["error"], crate::trino::ENGINE_UNREACHABLE);
    }

    #[tokio::test]
    async fn the_legacy_production_label_also_supervises_destructive_steps() {
        let kube = fake_catalog_kube(vec![json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Catalog",
            "metadata": {
                "name": "gold",
                "labels": { crate::catalog::ENVIRONMENT_LABEL: "production" }
            },
            "spec": { "owner": "stardelt-finops" }
        })])
        .await;
        let state = crate::router_tests::test_state_with_kube(kube);
        let alice = principal("alice");
        let err = check_step(
            &state,
            &alice,
            &json!({ "sql": "ALTER TABLE gold.shop.orders RENAME TO gold.shop.orders_old" }),
            "rename",
        )
        .await
        .expect_err("the legacy production label is enforced");
        assert_eq!(
            err,
            "a destructive or schema-breaking statement on the production catalog gold is proposed only by an administrator or the catalog owner"
        );
    }

    #[test]
    fn a_long_statement_or_a_missing_reason_is_refused_before_the_store() {
        assert!(size_refusal("INSERT INTO t VALUES (1)", "50 new customers").is_none());
        assert!(size_refusal("INSERT INTO t VALUES (1)", "   ").is_some());
        assert!(size_refusal("INSERT INTO t VALUES (1)", &"x".repeat(501)).is_some());
        assert!(size_refusal(&"x".repeat(20_001), "why").is_some());
    }

    #[test]
    fn the_observation_strips_rows_without_send_rows_and_keeps_one_aggregate() {
        let action = PendingAction {
            id: "5c1f1a2e-0000-4000-8000-000000000001".to_string(),
            statement: String::new(),
            reason: "shape the table".to_string(),
            expires_at: "2026-12-21T12:00:00Z".to_string(),
            steps: vec![
                PlanStep {
                    kind: "sql".to_string(),
                    sql: Some("CREATE TABLE bronze.shop.t AS SELECT 1 AS id".to_string()),
                    tool: None,
                    arguments: None,
                    class: "change".to_string(),
                    target: Some("bronze".to_string()),
                    object: None,
                    arguments_sha256: "abc".to_string(),
                },
                PlanStep {
                    kind: "sql".to_string(),
                    sql: Some("SELECT count(*) AS n FROM bronze.shop.t".to_string()),
                    tool: None,
                    arguments: None,
                    class: "change".to_string(),
                    target: Some("bronze".to_string()),
                    object: None,
                    arguments_sha256: "def".to_string(),
                },
            ],
        };
        let two_rows = json!({
            "columns": [{"name": "id", "type": "bigint"}],
            "rows": [[1], [2]],
            "row_count": 2,
        });
        let one_value = json!({
            "columns": [{"name": "n", "type": "bigint"}],
            "rows": [[2]],
            "row_count": 1,
        });
        let answer = ActionAnswer {
            status: "approved".to_string(),
            result: Some(json!({
                "steps": [
                    {"status": "ran", "detail": two_rows},
                    {"status": "ran", "detail": one_value},
                ]
            })),
        };
        let message = continuation_observation(&action, &answer, false, false);
        assert!(
            message.contains("The person approved the plan."),
            "{message}"
        );
        assert!(message.contains("All steps ran."), "{message}");
        assert!(message.contains("sql_read"), "{message}");
        assert!(message.contains("\"rowCount\":2"), "{message}");
        assert!(!message.contains("[1]"), "rows leaked: {message}");
        assert!(message.contains("\"index\":1"), "{message}");
        assert!(message.contains("\"kind\":\"sql\""), "{message}");
        assert!(message.contains("\"class\":\"change\""), "{message}");
        assert!(message.contains("\"target\":\"bronze\""), "{message}");
        let aggregate = continuation_observation(&action, &answer, false, true);
        let last = aggregate.rsplit("\n").next().unwrap_or(&aggregate);
        assert!(
            aggregate.contains("[[2]]") || last.contains("[[2]]"),
            "a one-row one-column detail stays whole with sendAggregates: {aggregate}"
        );
        let failed = ActionAnswer {
            status: "failed".to_string(),
            result: answer.result.clone(),
        };
        let message = continuation_observation(&action, &failed, true, false);
        assert!(message.contains("One or more steps failed."), "{message}");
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

    /// A caller on another channel: a bearer token, or an agent pod.
    fn foreign_principal(sub: &str, via: &'static str) -> crate::auth::Principal {
        let mut p = principal(sub);
        p.via = via;
        p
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

    /// The two decision routes with an explicit `via`.
    fn action_app_via(state: Arc<AppState>, who: crate::auth::Principal) -> axum::Router {
        use axum::routing::post;

        axum::Router::new()
            .route("/api/ask/actions/{id}/approve", post(approve))
            .route("/api/ask/actions/{id}/reject", post(reject))
            .with_state(state)
            .layer(axum::Extension(who))
    }

    /// The list route as one person sees it.
    fn list_app(state: Arc<AppState>, sub: &str) -> axum::Router {
        use axum::routing::get;

        axum::Router::new()
            .route("/api/ask/actions", get(list))
            .with_state(state)
            .layer(axum::Extension(principal(sub)))
    }

    /// One `GET /api/ask/actions`, its status and its body.
    async fn list_call(app: &axum::Router) -> (StatusCode, Value) {
        use tower::ServiceExt;

        let response = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("GET")
                    .uri("/api/ask/actions")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let cache = response
            .headers()
            .get(axum::http::header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let mut body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        if let Some(object) = body.as_object_mut() {
            object.insert("cacheControl".to_string(), Value::String(cache));
        }
        (status, body)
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

    async fn insert_plan(
        pool: &sqlx::PgPool,
        sub: &str,
        statement: Option<&str>,
        steps: Value,
        reason: &str,
    ) -> String {
        let row: (String,) = sqlx::query_as(
            "INSERT INTO agent_action (id, sub, statement, reason, steps, expires_at) \
             VALUES (gen_random_uuid(), $1, $2, $3, $4, now() + make_interval(mins => 15)) \
             RETURNING id::text",
        )
        .bind(sub)
        .bind(statement)
        .bind(reason)
        .bind(steps)
        .fetch_one(pool)
        .await
        .unwrap();
        row.0
    }

    fn sql_step(sql: &str) -> Value {
        let (class, _kind, target) = crate::sql_class::statement_class(sql).unwrap_or((
            crate::sql_class::Class::Change,
            "UNPARSED",
            None,
        ));
        json!({
            "kind": "sql",
            "sql": sql,
            "class": class.as_str(),
            "target": target.and_then(|target| target.catalog),
            "argumentsSha256": sha256_hex(sql.as_bytes()),
        })
    }

    fn tool_step(pipeline: &str) -> Value {
        let arguments = json!({"pipeline": pipeline});
        json!({
            "kind": "tool",
            "tool": "pipeline_start",
            "arguments": arguments,
            "class": "data",
            "target": format!("pipeline {pipeline}"),
            "argumentsSha256": sha256_hex(&serde_json::to_vec(&arguments).unwrap()),
        })
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn the_list_is_the_callers_own_newest_first() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        sqlx::query("DELETE FROM agent_action")
            .execute(&pool)
            .await
            .unwrap();
        let steps = serde_json::to_value(vec![
            serde_json::from_value::<PlanStep>(sql_step(
                "INSERT INTO bronze.shop.customers VALUES (1)",
            ))
            .unwrap(),
        ])
        .unwrap();
        let older = insert_plan(&pool, "alice", None, steps.clone(), "one row").await;
        let newer = insert_plan(&pool, "alice", None, steps.clone(), "another row").await;
        let _bobs = insert_plan(&pool, "bob", None, steps.clone(), "bob's row").await;
        // Separate the two `created_at` values, so newest-first is not a coin toss, and
        // let the older plan's window pass while it stays `pending`.
        sqlx::query(
            "UPDATE agent_action SET created_at = now() - interval '1 hour' \
             WHERE id = $1::uuid",
        )
        .bind(&older)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE agent_action SET expires_at = now() - interval '1 minute' \
             WHERE id = $1::uuid",
        )
        .bind(&older)
        .execute(&pool)
        .await
        .unwrap();
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));

        let (status, body) = list_call(&list_app(Arc::clone(&state), "alice")).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            body["cacheControl"],
            json!("no-store"),
            "a person's decisions are never cached",
        );
        let plans = body["plans"].as_array().expect("plans");
        assert_eq!(plans.len(), 2, "{body}");
        // Newest first: the fresh plan, then the older one, now past its window.
        assert_eq!(plans[0]["action"]["id"], json!(newer));
        assert_eq!(plans[0]["status"], json!("pending"));
        assert_eq!(plans[1]["action"]["id"], json!(older));
        assert_eq!(plans[1]["status"], json!("expired"));
        // No plan of bob's: the list is the caller's own.
        assert!(
            plans
                .iter()
                .all(|plan| plan["action"]["id"].as_str() != Some(_bobs.as_str())),
            "{body}"
        );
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

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn proposal_status_is_owner_scoped_and_reports_expiry() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        sqlx::query("DELETE FROM agent_action")
            .execute(&pool)
            .await
            .unwrap();
        let steps = serde_json::to_value(vec![
            serde_json::from_value::<PlanStep>(sql_step(
                "INSERT INTO bronze.shop.customers VALUES (1)",
            ))
            .unwrap(),
        ])
        .unwrap();
        let id = insert_plan(&pool, "alice", None, steps, "one row").await;
        let bobs = insert_plan(&pool, "bob", None, json!([]), "bob's plan").await;

        let own = get_for_sub(&pool, &id, "alice")
            .await
            .expect("read")
            .expect("alice's own plan");
        assert_eq!(own["id"], json!(id));
        assert_eq!(own["status"], json!("pending"));
        assert_eq!(own["reason"], json!("one row"));
        assert!(
            own["expiresAt"]
                .as_str()
                .is_some_and(|at| at.ends_with('Z'))
        );
        assert_eq!(own["decidedAt"], json!(null));
        assert_eq!(own["result"], json!(null));
        assert_eq!(own["steps"].as_array().map(Vec::len), Some(1));

        // Another person's id and an id that is not a UUID are both absent.
        assert_eq!(get_for_sub(&pool, &id, "bob").await.unwrap(), None);
        assert_eq!(get_for_sub(&pool, &bobs, "alice").await.unwrap(), None);
        assert_eq!(
            get_for_sub(&pool, "not-a-uuid", "alice").await.unwrap(),
            None
        );

        // Pending past its expiry answers `expired`; nothing changed on the row.
        sqlx::query(
            "UPDATE agent_action SET expires_at = now() - interval '1 minute' WHERE id = $1::uuid",
        )
        .bind(&id)
        .execute(&pool)
        .await
        .unwrap();
        let expired = get_for_sub(&pool, &id, "alice")
            .await
            .unwrap()
            .expect("still alice's plan");
        assert_eq!(expired["status"], json!("expired"));

        // A decided plan keeps its stored status and carries its result and decision time.
        let result = json!({"steps": [{"status": "ran", "detail": {}}]});
        sqlx::query(
            "UPDATE agent_action SET status = 'approved', result = $2, decided_at = now() \
             WHERE id = $1::uuid",
        )
        .bind(&id)
        .bind(&result)
        .execute(&pool)
        .await
        .unwrap();
        let decided = get_for_sub(&pool, &id, "alice")
            .await
            .unwrap()
            .expect("alice's plan");
        assert_eq!(decided["status"], json!("approved"));
        assert_eq!(decided["result"], result);
        assert!(
            decided["decidedAt"]
                .as_str()
                .is_some_and(|at| at.ends_with('Z'))
        );
    }

    #[tokio::test]
    async fn a_plan_of_sql_and_pipeline_start_is_checked_before_it_is_stored() {
        // A SQL step that is `never` never reaches the store.
        let state = crate::router_tests::test_state_with_db(None);
        let pool = sqlx::PgPool::connect_lazy("postgres://127.0.0.1:1/none").unwrap();
        let who = principal("alice");
        let bad = vec![json!({"sql": "GRANT SELECT ON gold.orders TO bob"})];
        let err = create_plan(&state, &pool, "alice", &who, bad, "access")
            .await
            .expect_err("GRANT is never plannable");
        assert_eq!(
            err,
            "access is managed on the Catalog resource, not with SQL"
        );
    }

    #[tokio::test]
    async fn a_plan_longer_than_five_steps_is_refused() {
        let state = crate::router_tests::test_state_with_db(None);
        let pool = sqlx::PgPool::connect_lazy("postgres://127.0.0.1:1/none").unwrap();
        let who = principal("alice");
        let steps: Vec<Value> = (0..6)
            .map(|i| json!({"sql": format!("INSERT INTO bronze.shop.customers VALUES ({i})")}))
            .collect();
        let err = create_plan(&state, &pool, "alice", &who, steps, "six rows")
            .await
            .expect_err("six steps must be refused");
        assert!(err.contains("1 to 5"), "{err}");
        // Zero steps is refused too.
        let err = create_plan(&state, &pool, "alice", &who, vec![], "nothing")
            .await
            .expect_err("zero steps must be refused");
        assert!(err.contains("1 to 5"), "{err}");
    }

    #[tokio::test]
    async fn a_destructive_or_unknown_tool_cannot_be_planned() {
        let state = crate::router_tests::test_state_with_db(None);
        let pool = sqlx::PgPool::connect_lazy("postgres://127.0.0.1:1/none").unwrap();
        let who = principal("alice");
        for raw in [
            json!({"tool": "pipeline_delete", "arguments": {"pipeline": "demo/shop-1-bronze"}}),
            json!({"tool": "sql_read", "arguments": {"sql": "SELECT 1"}}),
            json!({"unknown": 1}),
        ] {
            let err = create_plan(&state, &pool, "alice", &who, vec![raw.clone()], "why")
                .await
                .expect_err("must be refused");
            assert_eq!(err, NOT_PLANNABLE, "{raw}");
        }
    }

    #[tokio::test]
    async fn a_metadata_write_is_a_plan_step_with_the_plan_reason() {
        let state = crate::router_tests::test_state_with_db(None);
        let who = principal("alice");
        let raw = json!({"tool": "table_documentation_update", "arguments": {"catalog": "bronze", "namespace": "shop", "table": "customers", "description": "One row per customer"}});
        let step = check_step(&state, &who, &raw, "document the table")
            .await
            .expect("a metadata step");
        assert_eq!(step.class, "metadata");
        assert_eq!(step.tool.as_deref(), Some("table_documentation_update"));
        assert_eq!(
            step.arguments.as_ref().unwrap()["reason"],
            json!("document the table")
        );
    }

    #[tokio::test]
    async fn an_unknown_or_admin_tool_is_still_not_plannable() {
        let state = crate::router_tests::test_state_with_db(None);
        let who = principal("alice");
        for tool in ["sql_read", "notebook_read", "pipeline_delete"] {
            let raw = json!({"tool": tool, "arguments": {}});
            let err = check_step(&state, &who, &raw, "why")
                .await
                .expect_err("refused");
            assert_eq!(err, NOT_PLANNABLE, "{tool}");
        }
    }

    #[tokio::test]
    async fn a_metadata_step_is_refused_in_production() {
        let mut state = crate::router_tests::test_state_with_db(None);
        Arc::get_mut(&mut state).expect("a fresh state").stage_kind = "prod";
        let who = principal("alice");
        let raw = json!({"tool": "table_documentation_update", "arguments": {"catalog": "bronze", "namespace": "shop", "table": "customers", "description": "One row per customer"}});
        let err = check_step(&state, &who, &raw, "document the table")
            .await
            .expect_err("refused in prod");
        assert!(err.contains("cannot be planned in production"), "{err}");
    }

    #[tokio::test]
    async fn a_dashboard_apply_is_a_plan_step_with_the_plan_reason() {
        let state = crate::router_tests::test_state_with_db(None);
        let who = principal("alice");
        let raw = json!({"tool": "dashboard_apply", "arguments": {"dashboard": {"kind": "Dashboard", "title": "Shop revenue", "slug": "shop-revenue", "datasets": [{"name": "daily", "table": "gold.shop.daily_revenue"}], "charts": [{"name": "Orders", "dataset": "daily", "type": "big_number", "metrics": ["COUNT(*)"]}]}}});
        let step = check_step(&state, &who, &raw, "a revenue dashboard")
            .await
            .expect("a metadata step");
        assert_eq!(step.class, "metadata");
        assert_eq!(step.tool.as_deref(), Some("dashboard_apply"));
        assert_eq!(step.target.as_deref(), Some("dashboard shop-revenue"));
        assert_eq!(
            step.arguments.as_ref().unwrap()["reason"],
            json!("a revenue dashboard")
        );
    }

    #[tokio::test]
    async fn a_dashboard_apply_step_is_refused_in_production() {
        let mut state = crate::router_tests::test_state_with_db(None);
        Arc::get_mut(&mut state).expect("a fresh state").stage_kind = "prod";
        let who = principal("alice");
        let raw = json!({"tool": "dashboard_apply", "arguments": {"dashboard": {"kind": "Dashboard", "title": "Shop revenue"}}});
        let err = check_step(&state, &who, &raw, "a revenue dashboard")
            .await
            .expect_err("refused in prod");
        assert_eq!(
            err,
            "dashboard_apply cannot be planned in production: a person makes this change"
        );
    }

    #[tokio::test]
    async fn an_api_operation_is_a_plan_step_named_by_its_method_and_path() {
        let state = crate::router_tests::test_state_with_db(None);
        let who = principal("alice");
        let raw = json!({"operation": "pipelines_pause", "path": {"namespace": "stardelt", "name": "shop-1-bronze"}});
        let step = check_step(&state, &who, &raw, "pause the shop")
            .await
            .expect("an api step");
        assert_eq!(step.kind, "api");
        assert_eq!(step.class, "data");
        assert_eq!(step.tool.as_deref(), Some("pipelines_pause"));
        assert_eq!(
            step.target.as_deref(),
            Some("POST /api/pipelines/stardelt/shop-1-bronze/pause")
        );
        let missing = json!({"operation": "pipelines_pause", "path": {"namespace": "stardelt"}});
        let err = check_step(&state, &who, &missing, "why")
            .await
            .expect_err("name is missing");
        assert_eq!(
            err,
            "pipelines_pause needs the path parameter name (POST /api/pipelines/{namespace}/{name}/pause)"
        );
    }

    #[tokio::test]
    async fn an_api_step_needs_and_checks_a_body_operations_body() {
        let state = crate::router_tests::test_state_with_db(None);
        let who = principal("alice");
        let raw = json!({
            "operation": "column_description_update",
            "path": {"ns": "shop", "tbl": "customers", "column": "email"},
        });
        let err = check_step(&state, &who, &raw, "describe the column")
            .await
            .expect_err("a body operation needs its body");
        assert_eq!(
            err,
            "column_description_update needs a body: call operation_schema with \"column_description_update\" for its shape"
        );
        // The contract's required key is checked before anything is stored.
        let raw = json!({
            "operation": "table_freshness_update",
            "path": {"ns": "shop", "tbl": "customers"},
            "body": {"graceMinutes": 30},
        });
        let err = check_step(&state, &who, &raw, "promise 06:00")
            .await
            .expect_err("by is required");
        assert_eq!(err, "table_freshness_update: the body has no by");
        // A property's type, including the contract's type list `["string", "null"]`.
        let raw = json!({
            "operation": "table_freshness_update",
            "path": {"ns": "shop", "tbl": "customers"},
            "body": {"by": 600},
        });
        let err = check_step(&state, &who, &raw, "promise 06:00")
            .await
            .expect_err("by is not a string");
        assert_eq!(err, "table_freshness_update: by has the wrong type");
        let raw = json!({
            "operation": "table_freshness_update",
            "path": {"ns": "shop", "tbl": "customers"},
            "body": {"by": null},
        });
        assert!(
            check_step(&state, &who, &raw, "remove the promise")
                .await
                .is_ok(),
            "null removes the promise and the type list allows it"
        );
        // An operation of the other list takes no body.
        let raw = json!({
            "operation": "pipelines_pause",
            "path": {"namespace": "stardelt", "name": "shop-1-bronze"},
            "body": {},
        });
        let err = check_step(&state, &who, &raw, "pause the shop")
            .await
            .expect_err("pipelines_pause takes no body");
        assert_eq!(err, "pipelines_pause does not take a body");
        // A valid body is stored in the step's arguments, and the hash covers it.
        let raw = json!({
            "operation": "metric_definitions_create",
            "path": {"ns": "shop", "tbl": "customers"},
            "body": {"name": "daily_revenue", "description": "Revenue per day", "expression": "SUM(revenue)"},
        });
        let step = check_step(&state, &who, &raw, "add the metric")
            .await
            .expect("a body step");
        assert_eq!(step.class, "metadata");
        assert_eq!(
            step.target.as_deref(),
            Some("POST /api/catalog/tables/shop/customers/metrics")
        );
        assert_eq!(
            step.arguments.as_ref().expect("arguments")["body"]["name"],
            json!("daily_revenue")
        );
        let other = json!({
            "operation": "metric_definitions_create",
            "path": {"ns": "shop", "tbl": "customers"},
            "body": {"name": "weekly_revenue", "description": "Revenue per day", "expression": "SUM(revenue)"},
        });
        let other = check_step(&state, &who, &other, "add the metric")
            .await
            .expect("a body step");
        assert_ne!(
            step.arguments_sha256, other.arguments_sha256,
            "the hash includes the body"
        );
    }

    #[tokio::test]
    async fn an_api_step_sends_a_body_operations_body() {
        let state = crate::router_tests::test_state_with_db(None);
        let raw = json!({
            "operation": "saved_queries_create",
            "body": {"title": "daily revenue", "sql": "SELECT 1"},
        });
        let step = check_step(&state, &principal("alice"), &raw, "save the query")
            .await
            .expect("a body step");
        let (status, detail, tool, audit) =
            run_step(&state, Some(principal("alice")), &step, "a1").await;
        // The handler's own `ApiJson` extractor parsed the body, so the request reached the
        // handler and it refused for the reason it has no database: 503, not a 400/422.
        assert_eq!(
            (status, tool, audit),
            ("failed", "saved_queries_create", "error"),
            "{detail}"
        );
        assert!(
            detail["error"]
                .as_str()
                .unwrap_or_default()
                .contains("this needs Nova's database"),
            "{detail}"
        );
    }

    #[tokio::test]
    async fn a_data_body_operation_is_checked_against_the_contract() {
        let state = crate::router_tests::test_state_with_db(None);
        let who = principal("alice");
        let raw = json!({
            "operation": "streams_put",
            "path": {"namespace": "shop", "name": "orders"},
            "body": {},
        });
        let err = check_step(&state, &who, &raw, "why")
            .await
            .expect_err("name is required");
        assert_eq!(err, "streams_put: the body has no name");
        let raw = json!({
            "operation": "namespaces_create",
            "body": {"namespace": 3},
        });
        let err = check_step(&state, &who, &raw, "why")
            .await
            .expect_err("namespace is a string");
        assert_eq!(err, "namespaces_create: namespace has the wrong type");
    }

    #[tokio::test]
    async fn the_last_four_body_operations_are_plan_steps() {
        let state = crate::router_tests::test_state_with_db(None);
        let who = principal("alice");
        let cases = [
            (
                "compute_ensure",
                json!({"operation": "compute_ensure", "body": {"group": "shop"}}),
                "execute",
                "POST /api/compute/ensure",
            ),
            (
                "eval_run_create",
                json!({
                    "operation": "eval_run_create",
                    "path": {"id": "abc"},
                    "body": {"endpoint": "default", "sql": "SELECT 1"},
                }),
                "execute",
                "POST /api/evals/abc/runs",
            ),
            (
                "ingest_upload",
                json!({
                    "operation": "ingest_upload",
                    "body": {
                        "namespace": "shop",
                        "table": "t",
                        "content": "a,b\n1,2",
                        "format": "csv",
                    },
                }),
                "data",
                "POST /api/ingest/upload",
            ),
            (
                "tables_transfer",
                json!({
                    "operation": "tables_transfer",
                    "body": {"source": "bronze.shop.a", "target": "silver.shop.b"},
                }),
                "data",
                "POST /api/transfer",
            ),
        ];
        for (operation, raw, class, target) in cases {
            let step = check_step(&state, &who, &raw, "why")
                .await
                .unwrap_or_else(|err| panic!("{operation}: {err}"));
            assert_eq!(step.class, class, "{operation}");
            assert_eq!(step.target.as_deref(), Some(target), "{operation}");
        }
    }

    #[tokio::test]
    async fn the_last_four_body_operations_check_required_fields_and_types() {
        let state = crate::router_tests::test_state_with_db(None);
        let who = principal("alice");
        let raw = json!({"operation": "compute_ensure", "body": {}});
        let err = check_step(&state, &who, &raw, "why")
            .await
            .expect_err("group is required");
        assert_eq!(err, "compute_ensure: the body has no group");
        let raw =
            json!({"operation": "ingest_upload", "body": {"namespace": "shop", "table": "t"}});
        let err = check_step(&state, &who, &raw, "why")
            .await
            .expect_err("content is required");
        assert_eq!(err, "ingest_upload: the body has no content");
        let raw = json!({"operation": "tables_transfer", "body": {"target": "silver.shop.b"}});
        let err = check_step(&state, &who, &raw, "why")
            .await
            .expect_err("source is required");
        assert_eq!(err, "tables_transfer: the body has no source");
        let raw = json!({"operation": "compute_ensure", "body": {"group": 7}});
        let err = check_step(&state, &who, &raw, "why")
            .await
            .expect_err("group is a string");
        assert_eq!(err, "compute_ensure: group has the wrong type");
        let raw = json!({"operation": "eval_run_create", "body": {"sql": "SELECT 1"}});
        let err = check_step(&state, &who, &raw, "why")
            .await
            .expect_err("id is required in the path");
        assert_eq!(
            err,
            "eval_run_create needs the path parameter id (POST /api/evals/{id}/runs)"
        );
    }

    #[tokio::test]
    async fn a_tables_transfer_step_stores_and_hashes_its_body() {
        let state = crate::router_tests::test_state_with_db(None);
        let who = principal("alice");
        let raw = json!({
            "operation": "tables_transfer",
            "body": {"source": "bronze.shop.a", "target": "silver.shop.b"},
        });
        let step = check_step(&state, &who, &raw, "why")
            .await
            .expect("a body step");
        assert_eq!(step.class, "data");
        assert_eq!(
            step.arguments.as_ref().expect("arguments")["body"],
            json!({"source": "bronze.shop.a", "target": "silver.shop.b"})
        );
        let other = json!({
            "operation": "tables_transfer",
            "body": {"source": "bronze.shop.a", "target": "silver.shop.c"},
        });
        let other = check_step(&state, &who, &other, "why")
            .await
            .expect("a body step");
        assert_ne!(
            step.arguments_sha256, other.arguments_sha256,
            "the hash includes the body"
        );
    }

    #[tokio::test]
    async fn a_data_body_pipeline_needs_exactly_one_statement() {
        let state = crate::router_tests::test_state_with_db(None);
        let who = principal("alice");
        let raw = json!({
            "operation": "pipelines_create",
            "body": {"name": "p", "ownerGroup": "shop"},
        });
        let err = check_step(&state, &who, &raw, "why")
            .await
            .expect_err("no statement");
        assert_eq!(
            err,
            "pipelines_create: the body needs exactly one of sql, tasks and notebook; two or none is refused"
        );
        let raw = json!({
            "operation": "pipelines_create",
            "body": {"name": "p", "ownerGroup": "shop", "sql": "select 1", "tasks": []},
        });
        let err = check_step(&state, &who, &raw, "why")
            .await
            .expect_err("both sql and tasks");
        assert_eq!(
            err,
            "pipelines_create: the body needs exactly one of sql, tasks and notebook; two or none is refused"
        );
        let raw = json!({
            "operation": "pipelines_create",
            "body": {"name": "p", "ownerGroup": "shop", "sql": "select 1"},
        });
        let step = check_step(&state, &who, &raw, "why")
            .await
            .expect("one statement");
        assert_eq!(step.target.as_deref(), Some("POST /api/pipelines"));
    }

    #[tokio::test]
    async fn an_api_step_sends_a_data_body_operations_body() {
        let mut state = crate::router_tests::test_state_with_db(None);
        Arc::get_mut(&mut state).expect("a fresh state").auth_dev = true;
        let raw = json!({
            "operation": "pipelines_create",
            "body": {"name": "p", "ownerGroup": "shop", "sql": "select 1"},
        });
        let step = check_step(&state, &principal("alice"), &raw, "why")
            .await
            .expect("a data body step");
        let (status, detail, tool, audit) = run_step(&state, None, &step, "a1").await;
        // The handler parsed the JSON body and reached the cluster connection check: 503.
        assert_eq!(
            (status, tool, audit),
            ("failed", "pipelines_create", "error"),
            "{detail}"
        );
        assert_eq!(detail["error"], "no cluster connection", "{detail}");
    }

    #[tokio::test]
    async fn an_operation_outside_the_list_is_not_plannable() {
        let state = crate::router_tests::test_state_with_db(None);
        let who = principal("alice");
        for operation in [
            "pipelines_delete",
            "streams_delete",
            "table_rollback",
            "deployments_rollback",
            "admin_compute_delete",
            "query_run",
            "me",
            "",
        ] {
            let raw = json!({"operation": operation});
            let err = check_step(&state, &who, &raw, "why")
                .await
                .expect_err("refused");
            assert_eq!(err, NOT_PLANNABLE, "{operation}");
        }
    }

    #[tokio::test]
    async fn destructive_api_operations_carry_a_confirmation_object() {
        let state = crate::router_tests::test_state_with_db(None);
        let who = principal("alice");
        for (operation, path, object) in [
            ("eval_delete", json!({"id": "42"}), "42"),
            ("metric_definitions_delete", json!({"id": "42"}), "42"),
            ("verified_queries_delete", json!({"id": "42"}), "42"),
            ("saved_queries_remove", json!({"id": "42"}), "42"),
            (
                "saved_queries_unshare",
                json!({"id": "42", "group": "sales"}),
                "42/sales",
            ),
        ] {
            let raw = json!({"operation": operation, "path": path});
            let step = check_step(&state, &who, &raw, "why")
                .await
                .expect("a destructive api step");
            assert_eq!(step.kind, "api", "{operation}");
            assert_eq!(step.class, "destructive", "{operation}");
            assert_eq!(step.object.as_deref(), Some(object), "{operation}");
        }
        // A missing path parameter leaves no object to confirm: refused.
        for (operation, path) in [
            ("eval_delete", json!({})),
            ("saved_queries_unshare", json!({"id": "42"})),
        ] {
            let raw = json!({"operation": operation, "path": path});
            let err = check_step(&state, &who, &raw, "why")
                .await
                .expect_err("no object to confirm");
            assert!(
                err.contains("path parameter") || err.contains("object to confirm"),
                "{operation}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn a_metadata_operation_is_refused_in_production() {
        let mut state = crate::router_tests::test_state_with_db(None);
        Arc::get_mut(&mut state).expect("a fresh state").stage_kind = "prod";
        let who = principal("alice");
        let raw = json!({"operation": "catalog_metrics_refresh"});
        let err = check_step(&state, &who, &raw, "refresh")
            .await
            .expect_err("refused in prod");
        assert!(err.contains("cannot be planned in production"), "{err}");
        // A data operation is planned in production, as pipeline_start is.
        let raw = json!({"operation": "pipelines_resume", "path": {"namespace": "stardelt", "name": "shop"}});
        assert!(check_step(&state, &who, &raw, "resume").await.is_ok());
    }

    #[test]
    fn every_plan_operation_matches_the_contract() {
        let classes: Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../openapi/",
            "agent-classes.json"
        )))
        .unwrap();
        for (operation, class) in PLAN_OPERATIONS.iter().chain(PLAN_BODY_OPERATIONS) {
            let entry = &classes["operations"][operation];
            assert_eq!(entry["class"], *class, "{operation}");
            assert_eq!(entry["exposed"], true, "{operation}");
            assert!(
                method_of(operation).is_some(),
                "{operation} has no write method"
            );
        }
        for (operation, _) in PLAN_BODY_OPERATIONS {
            assert!(
                crate::mcp::request_schema(operation).is_some(),
                "{operation} has no JSON request body in the contract"
            );
        }
    }

    #[tokio::test]
    async fn an_api_step_runs_through_the_handler_as_the_approver() {
        let state = crate::router_tests::test_state_with_db(None);
        let raw = json!({"operation": "pipelines_pause", "path": {"namespace": "stardelt", "name": "shop-1-bronze"}});
        let step = check_step(&state, &principal("alice"), &raw, "pause")
            .await
            .expect("an api step");
        let (status, detail, tool, audit) =
            run_step(&state, Some(principal("alice")), &step, "a1").await;
        // The handler's own extractor (`SignedIn`) read the approver's principal and refused
        // it for having no token: the step reached the handler through the router, as a click.
        assert_eq!(
            (status, tool, audit),
            ("failed", "pipelines_pause", "error"),
            "{detail}"
        );
        assert_eq!(detail["error"], "sign in again", "{detail}");
    }

    #[tokio::test]
    async fn a_dev_api_step_acts_as_the_dev_administrator() {
        let mut state = crate::router_tests::test_state_with_db(None);
        Arc::get_mut(&mut state).expect("a fresh state").auth_dev = true;
        let raw = json!({"operation": "pipelines_pause", "path": {"namespace": "stardelt", "name": "shop-1-bronze"}});
        let who = crate::ask::tool_principal(None, &state);
        let step = check_step(&state, &who, &raw, "pause")
            .await
            .expect("an api step");
        // In dev mode the click carries no `Principal` extension and `SignedIn` takes the dev
        // fallback; the step must do the same rather than carry a tokenless session.
        let (status, detail, tool, audit) = run_step(&state, None, &step, "a1").await;
        assert_ne!(detail["error"], "sign in again", "{detail}");
        assert_eq!(
            (tool, audit),
            ("pipelines_pause", "error"),
            "{status} {detail}"
        );
    }

    #[tokio::test]
    async fn an_admin_operation_needs_an_administrator() {
        let state = crate::router_tests::test_state_with_db(None);
        let raw = json!({"operation": "catalog_metrics_refresh"});
        let step = check_step(&state, &principal("alice"), &raw, "refresh")
            .await
            .expect("an api step");
        // `catalog_metrics_refresh` lives in `admin_router()`: the non-admin approver is
        // refused by the same layer that refuses the button, not by the handler.
        let (status, detail, tool, audit) =
            run_step(&state, Some(principal("alice")), &step, "a1").await;
        assert_eq!(
            (status, tool, audit),
            ("failed", "catalog_metrics_refresh", "error")
        );
        assert_eq!(detail["error"], "forbidden", "{detail}");
        let mut root = principal("root");
        root.identity.is_admin = true;
        let (status, detail, tool, audit) = run_step(&state, Some(root), &step, "a2").await;
        // `202`: the round itself runs in the background and finds no database here.
        assert_eq!(
            (status, tool, audit),
            ("ran", "catalog_metrics_refresh", "ok"),
            "{detail}"
        );
    }

    #[tokio::test]
    async fn two_part_sql_is_refused_at_propose() {
        // No catalog names no writer: the same no-write sentence as a refused grant (#3227).
        let state = crate::router_tests::test_state_with_db(None);
        let pool = sqlx::PgPool::connect_lazy("postgres://127.0.0.1:1/none").unwrap();
        let who = principal("alice");
        let err = create_plan(
            &state,
            &pool,
            "alice",
            &who,
            vec![json!({"sql": "INSERT INTO shop.missing_table VALUES (1)"})],
            "one row",
        )
        .await
        .expect_err("two-part SQL names no catalog and must be refused");
        assert_eq!(
            err,
            "you may not write shop.missing_table: none of your groups holds write or create on it; call my_access to see which groups may",
        );
        // An unqualified target names its table in the same sentence.
        let err = create_plan(
            &state,
            &pool,
            "alice",
            &who,
            vec![json!({"sql": "UPDATE orders SET total = 0"})],
            "reset totals",
        )
        .await
        .expect_err("unqualified SQL names no catalog and must be refused");
        assert_eq!(
            err,
            "you may not write orders: none of your groups holds write or create on it; call my_access to see which groups may",
        );
        // A three-part name the caller may not write hears the same sentence.
        let err = create_plan(
            &state,
            &pool,
            "alice",
            &who,
            vec![json!({"sql": "INSERT INTO bronze.shop.customers VALUES (1)"})],
            "one row",
        )
        .await
        .expect_err("an ungranted catalog must be refused");
        assert_eq!(
            err,
            "you may not write bronze: none of your groups holds write or create on it; call my_access to see which groups may",
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn revoked_grant_is_refused_at_approve() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        sqlx::query("DELETE FROM agent_action")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM mcp_call")
            .execute(&pool)
            .await
            .unwrap();
        // The row was stored when the grant held (stored the way a writer's passing
        // propose stores it); at approve the caller holds no grant on `bronze`.
        let steps = serde_json::to_value(vec![
            serde_json::from_value::<PlanStep>(sql_step(
                "INSERT INTO bronze.shop.customers VALUES (1)",
            ))
            .unwrap(),
        ])
        .unwrap();
        let id = insert_plan(&pool, "alice", None, steps, "one row").await;
        let mut state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        // Trino would run the statement: the refusal below is Nova's guard, not the
        // engine's, so the sentence names the grant, not a missing table.
        {
            let guard = Arc::get_mut(&mut state).expect("a fresh state");
            guard.trino_url = "http://127.0.0.1:1".to_string();
        }
        let (status, body) =
            action_call(&action_app(Arc::clone(&state), "alice"), "approve", &id).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], json!("failed"));
        let got = body["result"]["steps"].as_array().expect("steps");
        assert_eq!(got.len(), 1);
        assert_eq!(got[0]["status"], json!("failed"));
        assert!(
            got[0]["detail"]["error"]
                .as_str()
                .unwrap_or_default()
                .contains("you may not write bronze"),
            "{body}"
        );
        let status_of: String =
            sqlx::query_scalar("SELECT status FROM agent_action WHERE id = $1::uuid")
                .bind(&id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status_of, "failed");
        // The refused step never ran: no audit row for a run exists.
        let rows: Vec<(String,)> =
            sqlx::query_as("SELECT tool FROM mcp_call WHERE approval_id = $1::uuid")
                .bind(&id)
                .fetch_all(&pool)
                .await
                .unwrap();
        assert!(rows.is_empty(), "{rows:?}");
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn approve_runs_in_order_and_stops_at_the_first_failure() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        sqlx::query("DELETE FROM agent_action")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM mcp_call")
            .execute(&pool)
            .await
            .unwrap();
        // The plan's first SQL names a catalog the approver holds no grant on, so the
        // Nova guard refuses it and the pipeline never starts.
        let steps = serde_json::to_value(vec![
            serde_json::from_value::<PlanStep>(sql_step(
                "INSERT INTO bronze.shop.missing_table VALUES (1)",
            ))
            .unwrap(),
            serde_json::from_value::<PlanStep>(tool_step("demo/shop-1-bronze")).unwrap(),
        ])
        .unwrap();
        let id = insert_plan(&pool, "alice", None, steps, "one row then a run").await;
        let mut state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        // The Nova guard refuses the ungranted catalog before Trino is reached.
        {
            let guard = Arc::get_mut(&mut state).expect("a fresh state");
            guard.trino_url = "http://127.0.0.1:1".to_string();
        }
        let (status, body) =
            action_call(&action_app(Arc::clone(&state), "alice"), "approve", &id).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], json!("failed"));
        let got = body["result"]["steps"].as_array().expect("steps");
        assert_eq!(got.len(), 2);
        assert_eq!(got[0]["status"], json!("failed"));
        assert_eq!(got[1]["status"], json!("not_run"));
        let status_of: String =
            sqlx::query_scalar("SELECT status FROM agent_action WHERE id = $1::uuid")
                .bind(&id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(status_of, "failed");
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn approve_from_a_bearer_or_an_agent_is_refused() {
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
        for via in ["bearer", "agent"] {
            for decision in ["approve", "reject"] {
                let app = action_app_via(Arc::clone(&state), foreign_principal("alice", via));
                let (status, body) = action_call(&app, decision, &id).await;
                assert_eq!(status, StatusCode::FORBIDDEN, "{via}/{decision}: {body}");
                assert_eq!(body["error"], json!("forbidden"));
                assert_eq!(body["detail"], json!(SESSION_ONLY));
            }
        }
        // Nothing was decided.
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
    async fn each_step_writes_one_audit_row_with_the_approval_id() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        sqlx::query("DELETE FROM agent_action")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM mcp_call")
            .execute(&pool)
            .await
            .unwrap();
        // Two SQL steps; the approver holds the grant, Trino is unreachable so the first
        // fails in the engine and the second never runs.
        let failing = "INSERT INTO bronze.shop.missing_table VALUES (1)";
        let steps = serde_json::to_value(vec![
            serde_json::from_value::<PlanStep>(sql_step(failing)).unwrap(),
            serde_json::from_value::<PlanStep>(sql_step(
                "INSERT INTO bronze.shop.customers VALUES (2)",
            ))
            .unwrap(),
        ])
        .unwrap();
        let id = insert_plan(&pool, "alice", None, steps, "two rows").await;
        let mut state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        {
            let guard = Arc::get_mut(&mut state).expect("a fresh state");
            guard.trino_url = "http://127.0.0.1:1".to_string();
        }
        // An administrator holds every grant, so the Nova guard passes and the engine
        // refusal is what the audit row records.
        let mut approver = principal("alice");
        approver.identity.is_admin = true;
        let app = action_app_via(Arc::clone(&state), approver);
        let (status, body) = action_call(&app, "approve", &id).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let rows: Vec<(String, Option<String>, Option<String>)> = sqlx::query_as(
            "SELECT tool, mode, approval_id::text FROM mcp_call WHERE approval_id = $1::uuid ORDER BY at",
        )
        .bind(&id)
        .fetch_all(&pool)
        .await
        .unwrap();
        // Only the step that ran wrote a row: the failing first step. The `not_run` step wrote none.
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].0, "sql");
        assert_eq!(rows[0].1.as_deref(), Some("agent"));
        assert_eq!(rows[0].2.as_deref(), Some(id.as_str()));
    }
    // --- pod job proposals against a real database -------------------------------------

    fn job_metadata_step() -> Value {
        json!({
            "tool": "table_documentation_update",
            "arguments": {
                "catalog": "bronze",
                "namespace": "shop",
                "table": "customers",
                "description": "One row per customer",
            },
        })
    }

    fn pod_job_app(state: Arc<AppState>, who: crate::auth::Principal) -> axum::Router {
        use axum::routing::{get, post};

        axum::Router::new()
            .route("/api/agent-jobs/{id}/propose", post(job_propose))
            .route(
                "/api/agent-jobs/{id}/proposal/{actionId}",
                get(job_proposal),
            )
            .with_state(state)
            .layer(axum::Extension(who))
    }

    async fn pod_job_propose_call(
        app: &axum::Router,
        id: &str,
        body: Value,
    ) -> (StatusCode, Value) {
        use tower::ServiceExt;

        let response = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri(format!("/api/agent-jobs/{id}/propose"))
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(body.to_string()))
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

    async fn pod_job_proposal_call(
        app: &axum::Router,
        id: &str,
        action_id: &str,
    ) -> (StatusCode, Value) {
        use tower::ServiceExt;

        let response = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("GET")
                    .uri(format!("/api/agent-jobs/{id}/proposal/{action_id}"))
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

    async fn register_pod_job(pool: &sqlx::PgPool, sub: &str) -> String {
        crate::agent_jobs::register_pod_job(pool, sub, "do the work", "default", "pod-1")
            .await
            .expect("a pod job registers")
            .id
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn pod_job_propose_stores_the_checked_plan_and_refuses_waiting_or_foreign() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let job_id = register_pod_job(&pool, "alice").await;
        let alice = pod_job_app(Arc::clone(&state), principal("alice"));
        let bob = pod_job_app(Arc::clone(&state), principal("bob"));
        let body = json!({"steps": [job_metadata_step()], "reason": "document the table"});

        let (status, answer) = pod_job_propose_call(&bob, &job_id, body.clone()).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{answer}");

        let (status, answer) = pod_job_propose_call(&alice, &job_id, body.clone()).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        let action_id = answer["id"].as_str().expect("plan id").to_string();
        assert_eq!(answer["reason"], json!("document the table"));
        assert_eq!(answer["steps"].as_array().unwrap().len(), 1);
        assert!(answer["expiresAt"].is_string(), "{answer}");

        let row: (String, String) =
            sqlx::query_as("SELECT sub, status FROM agent_action WHERE id = $1::uuid")
                .bind(&action_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(row, ("alice".to_string(), "pending".to_string()));
        let pending: Option<String> =
            sqlx::query_scalar("SELECT pending_action::text FROM agent_job WHERE id = $1::uuid")
                .bind(&job_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(pending.as_deref(), Some(action_id.as_str()));
        assert_eq!(
            crate::agent_jobs::pending_event_count(&pool, &job_id)
                .await
                .unwrap(),
            1
        );

        let (status, answer) = pod_job_propose_call(&alice, &job_id, body).await;
        assert_eq!(status, StatusCode::CONFLICT, "{answer}");
        assert_eq!(
            answer["error"],
            json!("a plan is already waiting for the person in this job")
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn pod_job_propose_refuses_an_unplannable_step_and_stores_nothing() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let job_id = register_pod_job(&pool, "alice").await;
        let alice = pod_job_app(Arc::clone(&state), principal("alice"));
        let body = json!({"steps": [{"sql": "SELECT 1"}], "reason": "read one"});

        let (status, answer) = pod_job_propose_call(&alice, &job_id, body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{answer}");
        assert_eq!(
            answer["error"],
            json!("read statements run directly with sql_read, not in a plan")
        );
        let actions: i64 = sqlx::query_scalar("SELECT count(*) FROM agent_action")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(actions, 0, "a refused plan stores no action");
        let pending: Option<String> =
            sqlx::query_scalar("SELECT pending_action::text FROM agent_job WHERE id = $1::uuid")
                .bind(&job_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(pending.is_none());
        assert_eq!(
            crate::agent_jobs::pending_event_count(&pool, &job_id)
                .await
                .unwrap(),
            0
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn pod_job_propose_refuses_the_eleventh_plan() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let job_id = register_pod_job(&pool, "alice").await;
        for seq in 1..=10i64 {
            sqlx::query(
                "INSERT INTO agent_job_event (job_id, seq, event, data) \
                 VALUES ($1::uuid, $2, 'pending', $3)",
            )
            .bind(&job_id)
            .bind(seq)
            .bind(json!({"id": format!("old-{seq}"), "statement": "", "reason": "old", "expiresAt": "2026-12-21T00:00:00Z", "steps": []}))
            .execute(&pool)
            .await
            .unwrap();
        }
        let alice = pod_job_app(Arc::clone(&state), principal("alice"));
        let body = json!({"steps": [job_metadata_step()], "reason": "document the table"});
        let (status, answer) = pod_job_propose_call(&alice, &job_id, body).await;
        assert_eq!(status, StatusCode::CONFLICT, "{answer}");
        assert_eq!(
            answer["error"],
            json!("this job has proposed 10 plans, its limit")
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn pod_job_proposal_walks_pending_approved_expired_cancelled_and_failed() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let job_id = register_pod_job(&pool, "alice").await;
        let alice = pod_job_app(Arc::clone(&state), principal("alice"));
        let body = json!({"steps": [job_metadata_step()], "reason": "document the table"});
        let (status, plan) = pod_job_propose_call(&alice, &job_id, body.clone()).await;
        assert_eq!(status, StatusCode::OK, "{plan}");
        let action_id = plan["id"].as_str().unwrap().to_string();

        let (status, answer) = pod_job_proposal_call(&alice, &job_id, &action_id).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(
            answer,
            json!({"state": "pending"}),
            "no observation while pending"
        );

        let bob = pod_job_app(Arc::clone(&state), principal("bob"));
        let (status, _) = pod_job_proposal_call(&bob, &job_id, &action_id).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "a foreign job is a 404");

        assert!(
            crate::agent_jobs::finish_proposal_for_action(&pool, &action_id, true, "the plan ran")
                .await
                .unwrap()
        );
        let (status, answer) = pod_job_proposal_call(&alice, &job_id, &action_id).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(
            answer,
            json!({"state": "approved", "observation": "the plan ran"})
        );

        // A pending plan past its expiry answers expired with the sentence.
        let expired_job =
            crate::agent_jobs::register_pod_job(&pool, "carol", "do the work", "default", "pod-1")
                .await
                .unwrap()
                .id;
        let carol = pod_job_app(Arc::clone(&state), principal("carol"));
        let (status, plan) = pod_job_propose_call(&carol, &expired_job, body.clone()).await;
        assert_eq!(status, StatusCode::OK, "{plan}");
        let expired_action = plan["id"].as_str().unwrap().to_string();
        sqlx::query(
            "UPDATE agent_action SET expires_at = now() - interval '1 minute' WHERE id = $1::uuid",
        )
        .bind(&expired_action)
        .execute(&pool)
        .await
        .unwrap();
        let (status, answer) = pod_job_proposal_call(&carol, &expired_job, &expired_action).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(
            answer,
            json!({
                "state": "expired",
                "observation": "the plan expired before the person approved it",
            })
        );

        // Cancelling the job answers cancelled.
        crate::agent_jobs::cancel_job(&pool, &expired_job, "carol")
            .await
            .expect("cancelled");
        let (status, answer) = pod_job_proposal_call(&carol, &expired_job, &expired_action).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer, json!({"state": "cancelled"}));

        // A failed job answers failed.
        let failed_job =
            crate::agent_jobs::register_pod_job(&pool, "dave", "do the work", "default", "pod-1")
                .await
                .unwrap()
                .id;
        let dave = pod_job_app(Arc::clone(&state), principal("dave"));
        let (status, plan) = pod_job_propose_call(&dave, &failed_job, body).await;
        assert_eq!(status, StatusCode::OK, "{plan}");
        let failed_action = plan["id"].as_str().unwrap().to_string();
        crate::agent_jobs::complete_failed(&pool, &failed_job, json!({"error": "down"}))
            .await
            .unwrap();
        let (status, answer) = pod_job_proposal_call(&dave, &failed_job, &failed_action).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer, json!({"state": "failed"}));
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn approving_a_pod_plan_writes_the_observation_and_no_continuation() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let job_id = register_pod_job(&pool, "alice").await;
        let alice = pod_job_app(Arc::clone(&state), principal("alice"));
        let body = json!({"steps": [job_metadata_step()], "reason": "document the table"});
        let (status, plan) = pod_job_propose_call(&alice, &job_id, body).await;
        assert_eq!(status, StatusCode::OK, "{plan}");
        let action_id = plan["id"].as_str().unwrap().to_string();

        let (status, answer) = action_call(
            &action_app(Arc::clone(&state), "alice"),
            "approve",
            &action_id,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(
            answer["status"],
            json!("failed"),
            "MCP is off in the test state"
        );

        let observation = crate::agent_jobs::observation_for_action(&pool, &job_id, &action_id)
            .await
            .unwrap()
            .expect("the approval wrote an observation event");
        assert!(observation.approved);
        assert!(
            observation
                .text
                .starts_with("The person approved the plan."),
            "{}",
            observation.text
        );
        let pending: Option<String> =
            sqlx::query_scalar("SELECT pending_action::text FROM agent_job WHERE id = $1::uuid")
                .bind(&job_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(pending.is_none(), "the wait is cleared");
        let continuations: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM agent_continuation WHERE action_id = $1::uuid",
        )
        .bind(&action_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            continuations, 0,
            "a pod job never stores an inline continuation"
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn rejecting_a_pod_plan_writes_the_rejected_observation_and_poll_reads_it() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let job_id = register_pod_job(&pool, "alice").await;
        let alice = pod_job_app(Arc::clone(&state), principal("alice"));
        let body = json!({"steps": [job_metadata_step()], "reason": "document the table"});
        let (status, plan) = pod_job_propose_call(&alice, &job_id, body).await;
        assert_eq!(status, StatusCode::OK, "{plan}");
        let action_id = plan["id"].as_str().unwrap().to_string();

        let (status, answer) = action_call(
            &action_app(Arc::clone(&state), "alice"),
            "reject",
            &action_id,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer["status"], json!("rejected"));
        let observation = crate::agent_jobs::observation_for_action(&pool, &job_id, &action_id)
            .await
            .unwrap()
            .expect("the rejection wrote an observation event");
        assert!(!observation.approved);
        assert_eq!(observation.text, "the person rejected the plan");
        let (status, answer) = pod_job_proposal_call(&alice, &job_id, &action_id).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(
            answer,
            json!({"state": "rejected", "observation": "the person rejected the plan"})
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn expired_pod_plan_clears_pending_action_and_the_job_can_propose_again() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let job_id = register_pod_job(&pool, "alice").await;
        let alice = pod_job_app(Arc::clone(&state), principal("alice"));
        let body = json!({"steps": [job_metadata_step()], "reason": "document the table"});
        let (status, plan) = pod_job_propose_call(&alice, &job_id, body.clone()).await;
        assert_eq!(status, StatusCode::OK, "{plan}");
        let action_id = plan["id"].as_str().unwrap().to_string();

        sqlx::query(
            "UPDATE agent_action SET expires_at = now() - interval '1 minute' WHERE id = $1::uuid",
        )
        .bind(&action_id)
        .execute(&pool)
        .await
        .unwrap();

        let (status, answer) = pod_job_proposal_call(&alice, &job_id, &action_id).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(
            answer,
            json!({
                "state": "expired",
                "observation": "the plan expired before the person approved it",
            })
        );
        let pending: Option<String> =
            sqlx::query_scalar("SELECT pending_action::text FROM agent_job WHERE id = $1::uuid")
                .bind(&job_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(pending.is_none(), "expiry clears the job's waiting plan");
        let (event, data): (String, Value) = sqlx::query_as(
            "SELECT event, data FROM agent_job_event \
             WHERE job_id = $1::uuid AND event = 'observation' ORDER BY seq DESC LIMIT 1",
        )
        .bind(&job_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(event, "observation");
        assert_eq!(data["actionId"], json!(action_id));
        assert_eq!(data["approved"], json!(false));

        let (status, plan) = pod_job_propose_call(&alice, &job_id, body).await;
        assert_eq!(status, StatusCode::OK, "{plan}");
        assert_eq!(plan["reason"], json!("document the table"));
        let pending: Option<String> =
            sqlx::query_scalar("SELECT pending_action::text FROM agent_job WHERE id = $1::uuid")
                .bind(&job_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(
            pending.is_some(),
            "the job waits on its new plan: {pending:?}"
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn job_proposal_answers_404_for_an_action_of_another_job() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let first_job = register_pod_job(&pool, "alice").await;
        let alice = pod_job_app(Arc::clone(&state), principal("alice"));
        let body = json!({"steps": [job_metadata_step()], "reason": "document the table"});
        let (status, plan) = pod_job_propose_call(&alice, &first_job, body).await;
        assert_eq!(status, StatusCode::OK, "{plan}");
        let action_id = plan["id"].as_str().unwrap().to_string();

        crate::agent_jobs::cancel_job(&pool, &first_job, "alice")
            .await
            .expect("cancelled");
        let second_job = register_pod_job(&pool, "alice").await;
        let (status, answer) = pod_job_proposal_call(&alice, &second_job, &action_id).await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "an action of another job of the same user is not found: {answer}"
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn agent_principal_reaches_only_its_own_pods_job() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let body = json!({"steps": [job_metadata_step()], "reason": "document the table"});

        // Own pod's job is reachable through `via: "agent"`.
        let alice_pod = crate::agent_pods::name_for("alice");
        let own_job = crate::agent_jobs::register_pod_job(
            &pool,
            "alice",
            "do the work",
            "default",
            &alice_pod,
        )
        .await
        .unwrap()
        .id;
        let agent_alice = pod_job_app(Arc::clone(&state), foreign_principal("alice", "agent"));
        let (status, plan) = pod_job_propose_call(&agent_alice, &own_job, body.clone()).await;
        assert_eq!(status, StatusCode::OK, "{plan}");
        let action_id = plan["id"].as_str().unwrap().to_string();
        let (status, answer) = pod_job_proposal_call(&agent_alice, &own_job, &action_id).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer, json!({"state": "pending"}));

        // Another person's job is a 404.
        let bob_job = crate::agent_jobs::register_pod_job(
            &pool,
            "bob",
            "bob's work",
            "default",
            &crate::agent_pods::name_for("bob"),
        )
        .await
        .unwrap()
        .id;
        let (status, answer) = pod_job_propose_call(&agent_alice, &bob_job, body.clone()).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{answer}");
        let (status, answer) = pod_job_proposal_call(&agent_alice, &bob_job, &action_id).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{answer}");

        // A job naming a different pod than the caller's own is a 404.
        let carol_job = crate::agent_jobs::register_pod_job(
            &pool,
            "carol",
            "do the work",
            "default",
            "some-other-pod",
        )
        .await
        .unwrap()
        .id;
        let agent_carol = pod_job_app(Arc::clone(&state), foreign_principal("carol", "agent"));
        let (status, answer) = pod_job_propose_call(&agent_carol, &carol_job, body.clone()).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{answer}");

        // An inline job is reached and refused with 409 on propose.
        let inline_job = crate::agent_jobs::register(&pool, "dave", "inline", None, None, None)
            .await
            .unwrap()
            .id;
        let agent_dave = pod_job_app(Arc::clone(&state), foreign_principal("dave", "agent"));
        let (status, answer) = pod_job_propose_call(&agent_dave, &inline_job, body).await;
        assert_eq!(status, StatusCode::CONFLICT, "{answer}");
        assert_eq!(answer["error"], json!("this job is not a pod job"));
    }
}
