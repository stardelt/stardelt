//! `POST /api/ask` — a question in, checked SQL out (design nova#891 slice a).
//!
//! Ask is the product's AI door: a person asks in words, a model endpoint that an
//! administrator connected with purpose `ask` writes one statement, and Nova checks that
//! statement with `EXPLAIN` **as the asking person** before it answers. The statement is
//! never run here — the UI runs it, if the person asks for it.
//!
//! Two rules the module keeps:
//!
//! - **Metadata only.** The model receives the question and the documentation of at most
//!   five candidate tables (description, tags, owner, domain, columns, and the table's
//!   metric definitions: name, description, expression, time column, dimensions). Never a
//!   row, never a result, whatever `spec.sendRows` says (this module's path; the tool modes,
//!   `ask` and `agent`, follow `sendRows` for query results and `sendLogs` for task logs, see `ask_agent.rs`).
//! - **The endpoint's URL and key never leave the call.** They are read from the
//!   `ModelEndpoint` object and the projected key file, used in the one `chat()` call, and
//!   are in no answer, header, log line or `model_call` row.

use std::sync::Arc;

use axum::{
    Json,
    extract::{Path, Query, State},
    http::{HeaderValue, StatusCode, header},
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::Row;
use stardelt_crds::model_endpoint::ModelEndpoint;

use crate::AppState;
use crate::api_json::ApiJson;

/// The longest question Ask takes.
const MAX_QUESTION_CHARS: usize = 2_000;
/// How many tables the model may choose from.
const CANDIDATES: usize = 5;
/// How many catalogs a question without `?catalog=` searches, in `list_catalogs` order.
const MAX_CATALOGS: usize = 10;
/// How long the `EXPLAIN` check of one statement may take.
const ASK_QUERY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
/// The sentence a person reads when nothing matches their question.
const NO_TABLE: &str =
    "I found no table you can see that matches. Try the table's name, or browse the Catalog.";
/// The one sentence that says why Ask cannot answer: no endpoint, or no usable endpoint.
const NO_ENDPOINT: &str =
    "no ask model is ready: connect a ModelEndpoint with purpose ask, and wait for its probe";
const SYSTEM_PROMPT: &str = "You write one Trino SQL statement for a question about the tables you are given. Use only these tables, fully qualified as catalog.namespace.table, and only the columns their documentation lists; never invent a table or a column. You receive metadata only, never rows. When an entry carries a verifiedQueries list and one of its questions matches the question, copy that query's shape — its tables, joins and filters — instead of writing a new one from scratch. When an entry carries a guide, follow it: it says how the table's values join, which rows to leave out and what its numbers mean. Answer with one JSON object with exactly two fields: \"sql\" — one SELECT or WITH statement, no trailing semicolon — and \"sentence\" — one sentence of at most 200 characters saying what the statement answers. Never write DDL or DML, and never write EXPLAIN.";

/// The platform know-how the CLI's skill carries (stardelt/stardelt#2593). One file, two
/// readers: the CLI installs these bytes with `stardelt skill --write`, and the in-panel
/// Agent reads them here, so the two cannot drift.
const PLATFORM_SKILL: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../..", // two levels up: nova/backend (or /src/backend) to the repository/worktree root
    "/python/stardelt/SKILL.md"
));

/// The system prompt of an agent question built from the tools a policy enables: the
/// generated prompt, then the platform skill.
#[cfg(test)]
fn agent_system_prompt_for(mcp_tools: &Value) -> String {
    agent_system_prompt_for_skills(mcp_tools, "")
}

/// The system prompt with the compact list of visible Agent Skills when there is one.
fn agent_system_prompt_for_skills(mcp_tools: &Value, available_skills: &str) -> String {
    format!(
        "{}\n\n{}",
        crate::agent_prompt::agent_prompt_for_with_skills(mcp_tools, available_skills),
        PLATFORM_SKILL
    )
}

/// The system prompt of an agent question under the built-in defaults.
#[cfg(test)]
fn agent_system_prompt() -> String {
    agent_system_prompt_for(&crate::mcp::tools())
}

/// How many of a table's verified queries the model receives (newest first).
const VERIFIED_QUERIES_IN_CONTEXT: usize = 5;
/// Longest verified SQL kept in the context; a longer one is cut with `…`.
const MAX_VERIFIED_SQL_CHARS: usize = 4000;
/// The longest previous statement a follow-up may send back.
const MAX_PREVIOUS_SQL_CHARS: usize = 8_000;
/// How many earlier turns of the conversation one question may carry.
const MAX_THREAD_TURNS: usize = 10;
/// The longest answer in words one earlier turn may carry.
const MAX_TURN_ANSWER_CHARS: usize = 8_000;
/// How many endpoints one auto-mode question may ask: the ranked one, and one fallback (D3).
const FALLBACK_ENDPOINTS: usize = 2;

/// How a question is answered (stardelt/stardelt#2874): one checked statement (`sql`), the
/// read-only agent (`ask`), or the agent that may also propose a plan whose steps may write
/// metadata outside production (`agent`, #3263).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum AskMode {
    Sql,
    Ask,
    Agent,
}

impl AskMode {
    fn as_str(self) -> &'static str {
        match self {
            AskMode::Sql => "sql",
            AskMode::Ask => "ask",
            AskMode::Agent => "agent",
        }
    }
}

/// The kinds of asset a person may pin to a question (`Pinned context`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ContextKind {
    Catalog,
    Table,
    Pipeline,
    Notebook,
    Volume,
}

impl ContextKind {
    fn as_str(self) -> &'static str {
        match self {
            ContextKind::Catalog => "catalog",
            ContextKind::Table => "table",
            ContextKind::Pipeline => "pipeline",
            ContextKind::Notebook => "notebook",
            ContextKind::Volume => "volume",
        }
    }
}

/// One pinned asset on a question: an asset the person picked in the composer.
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ContextRef {
    /// The asset kind.
    pub kind: ContextKind,
    /// The asset id: a catalog name, `catalog.namespace.table`, `namespace/name` for a
    /// pipeline, `group/name` for a notebook, or a volume name.
    pub id: String,
    /// A short label the person saw, for the `Pinned context` section.
    #[serde(default)]
    pub label: Option<String>,
}

/// The most pinned references one request may carry.
const MAX_CONTEXT_REFS: usize = 10;
/// The longest pinned reference id.
const MAX_CONTEXT_ID_CHARS: usize = 256;

/// `POST /api/ask` body.
#[derive(Deserialize, utoipa::ToSchema)]
pub(crate) struct AskRequest {
    /// The question, in words, 1 to 2000 characters.
    pub question: String,
    /// Assets the person pinned for this question (`@` in the composer), at most 10. Each is
    /// checked for the caller's read access before it reaches a prompt; unreadable ones are
    /// silently dropped.
    #[serde(default)]
    pub context: Vec<ContextRef>,
    /// Agent Skills selected for this turn, at most 5, each an id or a slug. Only skills
    /// visible to the caller are loaded, and their instructions are added to the turn prompt.
    #[serde(default)]
    pub skills: Vec<String>,
    /// The turn this question refines (the panel's last answered turn), or absent.
    #[serde(default)]
    pub previous: Option<AskPrevious>,
    /// The conversation so far since **New question**, oldest first, without the question
    /// being asked now, at most 10 turns. In the tool modes (`ask` and `agent`) the model
    /// reads it as earlier messages, and `previous` is then not used.
    #[serde(default)]
    pub thread: Vec<AskTurn>,
    /// The `ModelEndpoint` that answers. Absent or `auto` uses auto mode: the ready
    /// endpoints ranked by this catalog's eval results, falling back once. A name asks
    /// that endpoint only, and is a `400` when it cannot answer Ask now.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// `mode` is `ask`, `agent` or `sql`. Absent is `ask` when the endpoint can use tools
    /// and Nova's MCP endpoint is on, and `sql` otherwise. In `ask` mode the model gets the
    /// read-only tools and the `stardelt:read` scope only, and it cannot propose a change. In
    /// `agent` mode it may also propose a plan (`propose_actions`: 1 to 5 steps — SQL steps,
    /// `change` or `destructive`, plus tool and operation steps) whose steps may also write
    /// documentation, evals and notebooks outside production.
    #[serde(default)]
    pub mode: Option<String>,
    /// The conversation this question continues (`GET /api/ask/conversations`): absent
    /// starts a new one, and an id that is not one of the caller's is a `404` (D2).
    #[serde(default)]
    pub conversation: Option<i64>,
}

/// The answered turn a follow-up refines, as the panel sends it: the earlier question, the
/// statement it got and the tables it was written for.
#[derive(Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AskPrevious {
    /// The earlier question, 1 to 2000 characters.
    pub question: String,
    /// The earlier statement, 1 to 8000 characters.
    pub sql: String,
    /// The tables the earlier answer named, at most five.
    pub tables: Vec<AskTable>,
}

/// One earlier turn of the conversation: the question and the answer in words the person saw.
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AskTurn {
    /// The earlier question, 1 to 2000 characters.
    pub question: String,
    /// The earlier answer in words, 1 to 8000 characters.
    pub answer: String,
}

/// `POST /api/ask` query: the catalog to search, or the default one.
#[derive(Debug, Default, Deserialize)]
pub(crate) struct AskQuery {
    pub catalog: Option<String>,
}

/// One table the model was given.
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AskTable {
    pub catalog: String,
    pub namespace: String,
    pub table: String,
}

/// What Ask answers: the statement, the sentence, the tables it chose from and the check.
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AskAnswer {
    /// The `ModelEndpoint` that answered — never its URL.
    pub endpoint: String,
    pub model: String,
    /// The endpoints asked, in order: one, or two when auto mode fell back.
    pub tried: Vec<String>,
    /// The `model_call` row the answer's last call wrote; `null` when the store failed.
    pub call_id: Option<i64>,
    /// The statement; `null` when no table matched, kept when the check failed.
    pub sql: Option<String>,
    /// One sentence saying what the statement answers, or why there is none.
    pub sentence: String,
    pub tables: Vec<AskTable>,
    /// `passed`, `failed` or `not_run`
    pub explain: String,
    /// Why the `EXPLAIN` check failed, when it did.
    pub error: Option<String>,
    /// `ask`, `agent` or `sql`: `ask` when the model used the read-only tools, `agent` when
    /// it may also propose a plan (`propose_actions`: SQL steps, `change` or `destructive`,
    /// plus tool and operation steps, whose steps may also write documentation, evals and
    /// notebooks outside production), `sql` for one checked statement.
    pub mode: String,
    /// The agent's answer in words; `null` for a `sql` answer.
    pub text: Option<String>,
    /// The model's thinking, cut at 8,000 characters, when the server sent it; part of the
    /// live answer only and never stored (nova#2397 D2, D3).
    pub thinking: Option<String>,
    /// The tool calls an agent answer made, in order; empty for a `sql` answer.
    pub steps: Vec<crate::ask_agent::AskStep>,
    /// The statement the agent drafted for a change it cannot run, ready to review and run
    /// in the SQL editor; absent when the answer carries none (#2436).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub draft_sql: Option<String>,
    /// The data change the agent proposed and the person has not decided on yet (D3 of
    /// #2417, steps in #2877): the statement (filled for a one-step SQL plan), the steps, why,
    /// and when it stops being approvable. Absent when the answer carries none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pending_action: Option<crate::agent_actions::PendingAction>,
    /// The task budget's limits and the usage so far; present on `ask` and `agent` answers
    /// and absent on the `sql` path.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub budget: Option<crate::ask_agent::TaskBudgetStatus>,
    /// The outcome of the plan the person approved when this continuation proposed no new plan.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub action_outcome: Option<crate::agent_actions::ActionAnswer>,
    /// The conversation this answer belongs to, as `GET /api/ask/conversations` names it;
    /// `null` when the answer was not stored (D2).
    pub conversation_id: Option<i64>,
}

/// The state an approved plan resumes: the conversation messages, steps, budget and
/// elapsed seconds of the task so far, keyed by the pending action id in
/// `agent_continuation` until approval or rejection.
#[derive(Serialize, Deserialize)]
pub(crate) struct PendingContinuation {
    pub(crate) sub: String,
    pub(crate) group: Option<String>,
    pub(crate) question: String,
    pub(crate) conversation: Option<i64>,
    pub(crate) mode: AskMode,
    /// The origin of the job that proposed the plan: `ui`, `mcp` or `autonomous`.
    #[serde(default = "default_continuation_origin")]
    pub(crate) origin: String,
    pub(crate) endpoint: String,
    pub(crate) messages: Vec<Value>,
    pub(crate) steps: Vec<crate::ask_agent::AskStep>,
    pub(crate) tables: Vec<AskTable>,
    pub(crate) last_sql: Option<String>,
    pub(crate) usage: crate::ask_agent::TaskUsage,
    pub(crate) budget: crate::ask_agent::TaskBudget,
    /// Whole seconds since the task started, counted across restarts.
    pub(crate) elapsed_seconds: u64,
    pub(crate) pending: crate::agent_actions::PendingAction,
    pub(crate) send_rows: bool,
    pub(crate) send_aggregates: bool,
    pub(crate) send_logs: bool,
}

fn default_continuation_origin() -> String {
    "ui".to_string()
}

/// One conversation from a person's History.
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AskConversation {
    pub id: i64,
    pub question: String,
    pub endpoint: String,
    pub model: Option<String>,
    pub call_id: Option<i64>,
    pub sql: Option<String>,
    pub sentence: String,
    pub tables: Value,
    pub explain: String,
    pub error: Option<String>,
    pub created_at: String,
    /// Kept: a pinned conversation is never pruned.
    pub pinned: bool,
}

/// One conversation in History (`GET /api/ask/conversations`, D3): its first question, how
/// many turns it holds, and when its last turn came.
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AskConversationSummary {
    /// The conversation's id: its first row's `id`, what `POST /api/ask` takes as `conversation`.
    pub id: i64,
    /// The conversation's first question, cut at 120 characters.
    pub title: String,
    /// How many turns it holds.
    pub turns: i64,
    /// When its last turn came, in UTC.
    pub updated_at: String,
    /// Kept: a pinned conversation is never pruned and is listed first.
    pub pinned: bool,
}

/// One turn of a stored conversation, as History restores it (D3).
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AskStoredTurn {
    pub question: String,
    pub answer: AskStoredAnswer,
}

/// The answer History keeps: the words, the steps without their rows, the drafted statement
/// and the statement itself (D1, D3).
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AskStoredAnswer {
    pub endpoint: String,
    pub model: Option<String>,
    pub call_id: Option<i64>,
    pub sql: Option<String>,
    pub sentence: String,
    pub explain: String,
    pub error: Option<String>,
    /// `ask`, `agent` or `sql`; `null` for a row stored before the conversation had a mode.
    pub mode: Option<String>,
    /// The agent's answer in words; `null` for a `sql` answer.
    pub text: Option<String>,
    /// The tool calls an agent answer made, in order, each with `rows: null`: History never
    /// keeps a query result.
    #[schema(value_type = Vec<crate::ask_agent::AskStep>)]
    pub steps: Value,
    pub draft_sql: Option<String>,
    /// The data change the turn proposed, as it stands now (D2 of #2511): `null` when the
    /// turn proposed none, and when the `agent_action` row no longer exists.
    pub action: Option<AskStoredAction>,
}

/// The proposal one stored turn carried, as it stands now (D2 of stardelt/stardelt#2511).
///
/// Read through a `LEFT JOIN` on the turn's `action_id` and its own `sub`, so another
/// person's proposal never shows; a missing row is `null`. `status` is `pending`,
/// `approved`, `rejected` or `failed`; `result` is the engine's object for an approved
/// change and `{ error }` for a failed one.
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AskStoredAction {
    pub id: String,
    /// The statement exactly as the model proposed it.
    pub statement: String,
    /// The stored plan steps, in order; empty for a row stored before plans (#3226).
    pub steps: Vec<crate::agent_actions::PlanStep>,
    /// Why the model proposed it, in its words.
    pub reason: String,
    /// RFC 3339: the proposal is refused after this.
    pub expires_at: String,
    /// `pending`, `approved`, `rejected` or `failed`.
    pub status: String,
    /// The engine's result object, once a person decided.
    #[schema(value_type = Option<Object>)]
    pub result: Option<Value>,
}

/// One stored conversation with every turn (`GET /api/ask/conversations/{id}`).
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AskConversationDetail {
    pub id: i64,
    pub pinned: bool,
    /// The turns, oldest first.
    pub turns: Vec<AskStoredTurn>,
}

/// Every endpoint that may answer Ask, in name order: purpose `ask`, the probe found it
/// reachable, and it answered in a JSON shape. Empty means the feature is off.
fn ready_ask_endpoints(objects: &[ModelEndpoint]) -> Vec<(String, ModelEndpoint)> {
    let mut ready: Vec<(String, ModelEndpoint)> = objects
        .iter()
        .filter_map(|object| {
            let row = crate::model_endpoints::row(object);
            (row.purposes.iter().any(|purpose| purpose == "ask")
                && row.reachable == Some(true)
                && row.json_output == Some(true))
            .then(|| (row.name, object.clone()))
        })
        .collect();
    ready.sort_by(|a, b| a.0.cmp(&b.0));
    ready
}

/// How many of one endpoint's eval runs on this catalog passed in the last 30 days:
/// `endpoint → (passed, total)`.
async fn eval_shares(
    pool: &sqlx::PgPool,
    catalog: &str,
) -> Result<std::collections::HashMap<String, (i64, i64)>, sqlx::Error> {
    let rows = sqlx::query(
        "SELECT r.endpoint, count(*) FILTER (WHERE r.passed), count(*) \
         FROM eval_run r JOIN eval e ON e.id = r.eval_id \
         WHERE e.catalog = $1 AND r.endpoint IS NOT NULL AND r.created_at > now() - interval '30 days' \
         GROUP BY r.endpoint",
    )
    .bind(catalog)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            (
                row.get::<String, _>(0),
                (row.get::<i64, _>(1), row.get::<i64, _>(2)),
            )
        })
        .collect())
}

/// How many of one endpoint's Agent eval tasks passed on the newest stored day:
/// `endpoint → (passed, total)`.
async fn agent_eval_shares(
    pool: &sqlx::PgPool,
) -> Result<std::collections::HashMap<String, (i64, i64)>, sqlx::Error> {
    let rows = sqlx::query(
        "SELECT endpoint, count(*) FILTER (WHERE passed), count(*) \
         FROM agent_eval_run WHERE day = (SELECT max(day) FROM agent_eval_run) \
         GROUP BY endpoint",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            (
                row.get::<String, _>(0),
                (row.get::<i64, _>(1), row.get::<i64, _>(2)),
            )
        })
        .collect())
}

/// An endpoint's pass share on the catalog, or `None` when it has fewer than three runs:
/// three runs are the least that says anything.
fn pass_share(shares: &std::collections::HashMap<String, (i64, i64)>, name: &str) -> Option<f64> {
    let (passed, total) = *shares.get(name)?;
    (total >= 3).then_some(passed as f64 / total as f64)
}

/// Auto mode's order: the endpoints with at least three eval runs by their pass share,
/// highest first; the others after them, in name order; ties by name.
fn rank(
    mut ready: Vec<(String, ModelEndpoint)>,
    shares: &std::collections::HashMap<String, (i64, i64)>,
) -> Vec<(String, ModelEndpoint)> {
    ready.sort_by(|a, b| {
        match (pass_share(shares, &a.0), pass_share(shares, &b.0)) {
            (Some(one), Some(other)) => other.total_cmp(&one),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        }
        .then_with(|| a.0.cmp(&b.0))
    });
    ready
}

/// The endpoint a request names, when it names one: absent, blank or `auto` is auto mode.
fn requested_endpoint(requested: Option<&str>) -> Option<&str> {
    match requested.map(str::trim) {
        Some(name) if !name.is_empty() && name != "auto" => Some(name),
        _ => None,
    }
}

/// The endpoints one question may ask, in the order it asks them: the named one, or the
/// auto ranking of D2. A named endpoint that cannot answer Ask is a `400`.
// The `Err` is the ready-made refusal this returns, as in `catalog_search::filter_value`.
#[allow(clippy::result_large_err)]
fn choose_endpoints(
    ready: Vec<(String, ModelEndpoint)>,
    requested: Option<&str>,
    shares: &std::collections::HashMap<String, (i64, i64)>,
) -> Result<Vec<(String, ModelEndpoint)>, Response> {
    match requested_endpoint(requested) {
        Some(name) => match ready.into_iter().find(|(ready, _)| ready == name) {
            Some(found) => Ok(vec![found]),
            None => Err(fail(
                StatusCode::BAD_REQUEST,
                format!("endpoint `{name}` cannot answer Ask now"),
            )),
        },
        None => Ok(rank(ready, shares)),
    }
}

/// The synchronous Agent-mode preflight `POST /api/ask/jobs` runs before registering a job:
/// the same endpoint rules `/api/ask/stream` applies — Nova's MCP endpoint on, a ready
/// endpoint that uses tools, and (named or auto) one with `spec.agentWrites`.
#[allow(clippy::result_large_err)]
async fn job_agent_endpoints(
    state: &AppState,
    pool: &sqlx::PgPool,
    requested: Option<&str>,
) -> Result<(), Response> {
    let Some(kube) = state.kube.clone() else {
        return Err(fail(
            StatusCode::SERVICE_UNAVAILABLE,
            "no model endpoint is connected",
        ));
    };
    let objects: Vec<ModelEndpoint> = match crate::model_endpoints::endpoints_api(kube)
        .list(&kube::api::ListParams::default())
        .await
    {
        Ok(list) => list.items,
        Err(e) => {
            tracing::warn!(error = %e, "ask: model endpoint list failed");
            return Err(fail(StatusCode::BAD_GATEWAY, "the cluster did not answer"));
        }
    };
    let ready = ready_ask_endpoints(&objects);
    if ready.is_empty() {
        return Err(fail(StatusCode::SERVICE_UNAVAILABLE, NO_ENDPOINT));
    }
    let shares = if requested_endpoint(requested).is_some() {
        std::collections::HashMap::new()
    } else {
        match agent_eval_shares(pool).await {
            Ok(shares) => shares,
            Err(e) => {
                tracing::warn!(error = %e, "ask: the eval shares were not read");
                std::collections::HashMap::new()
            }
        }
    };
    let endpoints = choose_endpoints(ready, requested, &shares)?;
    let Some((_, first_object)) = endpoints.first() else {
        return Err(fail(StatusCode::SERVICE_UNAVAILABLE, NO_ENDPOINT));
    };
    let mcp_on = state.mcp.is_some();
    let can_use_tools =
        mcp_on && crate::model_endpoints::row(first_object).tool_calling == Some(true);
    ask_mode(Some(AskMode::Agent.as_str()), can_use_tools, !mcp_on)
        .map_err(|message| fail(StatusCode::BAD_REQUEST, message))?;
    agent_endpoints(endpoints, requested_endpoint(requested).is_some())?;
    Ok(())
}

/// Whether a question is short enough for the every-word catalog search. A longer one goes
/// straight to `search_any_word`: the search refuses `q` over its 100 characters.
fn every_word_search(question: &str) -> bool {
    question.chars().count() <= crate::catalog_search::MAX_QUERY_CHARS
}

/// The context the model receives: one entry per candidate table, metadata only. A field
/// the documentation does not have is `null`.
fn context_of(
    candidates: &[AskTable],
    docs: &[Value],
    verified: &[Value],
    metrics: &[Vec<crate::metric_definitions::MetricDefinition>],
) -> Value {
    let field = |doc: &Value, name: &str| doc.get(name).cloned().unwrap_or(Value::Null);
    let entries: Vec<Value> = candidates
        .iter()
        .enumerate()
        .map(|(index, table)| {
            let doc = docs.get(index).unwrap_or(&Value::Null);
            let empty = Vec::new();
            let table_metrics =
                serde_json::to_value(metrics.get(index).unwrap_or(&empty)).unwrap_or(Value::Null);
            json!({
                "name": format!("{}.{}.{}", table.catalog, table.namespace, table.table),
                "description": field(doc, "description"),
                "tags": field(doc, "tags"),
                "owner": field(doc, "owner"),
                "domain": field(doc, "domain"),
                "guide": field(doc, "guide"),
                "columns": field(doc, "columns"),
                "metrics": table_metrics,
                "verifiedQueries": verified
                    .get(index)
                    .map(verified_of)
                    .unwrap_or_else(|| Value::Array(Vec::new())),
            })
        })
        .collect();
    Value::Array(entries)
}

/// What the model receives of one table's verified queries: question and SQL, newest first,
/// at most [`VERIFIED_QUERIES_IN_CONTEXT`]. No expected rows and no author.
fn verified_of(list: &Value) -> Value {
    let rows = list.as_array().map(Vec::as_slice).unwrap_or(&[]);
    let entries: Vec<Value> = rows
        .iter()
        .take(VERIFIED_QUERIES_IN_CONTEXT)
        .filter_map(|row| {
            let sql = row.get("sql")?.as_str()?;
            let sql = if sql.chars().count() > MAX_VERIFIED_SQL_CHARS {
                sql.chars()
                    .take(MAX_VERIFIED_SQL_CHARS - 1)
                    .collect::<String>()
                    + "…"
            } else {
                sql.to_string()
            };
            Some(json!({
                "question": row.get("question").cloned().unwrap_or(Value::Null),
                "sql": sql,
            }))
        })
        .collect();
    Value::Array(entries)
}

/// A `Response` that must not be cached: every answer of this module carries `no-store`.
fn no_store(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// One refusal in the API's envelope.
fn fail(status: StatusCode, message: impl Into<String>) -> Response {
    no_store(crate::error::Fail::new(status, message).into_response())
}

/// The `200` answer.
fn answer(body: AskAnswer) -> Response {
    no_store((StatusCode::OK, Json(body)).into_response())
}

/// One refusal from the answering path, as the `Err` that `answer_question` answers with.
// The `Err` is the ready-made refusal this returns, as in `catalog_search::filter_value`.
#[allow(clippy::result_large_err)]
fn refused(status: StatusCode, message: impl Into<String>) -> Result<AskAnswer, Response> {
    Err(fail(status, message))
}

/// Where a running answer reports each tool call as the tool returns (D2 of #2418). The
/// answering path holds it behind a `Mutex` because the agent path only borrows itself
/// shared while it asks the endpoints.
type StepSink<'a> =
    &'a std::sync::Mutex<Box<dyn FnMut(&crate::ask_agent::AskStep) + Send + 'static>>;
/// Where a running answer reports each task budget snapshot.
type BudgetSink<'a> =
    &'a std::sync::Mutex<Box<dyn FnMut(&crate::ask_agent::TaskBudgetStatus) + Send + 'static>>;

/// How many unpinned conversations one person keeps; older ones are pruned (D4).
const KEPT_CONVERSATIONS: i64 = 20;

/// A step as History stores it: the tool, its arguments, its line and a `sql_read`'s column
/// names. A `sql_read` step's `rows` is never stored, so no query result is copied into
/// Nova's database (D1); names are not data (D2 of stardelt/stardelt#2515).
fn steps_without_rows(steps: &[crate::ask_agent::AskStep]) -> Value {
    Value::Array(
        steps
            .iter()
            .map(|step| {
                json!({
                    "tool": step.tool,
                    "arguments": step.arguments,
                    "summary": step.summary,
                    "columns": step.columns,
                })
            })
            .collect(),
    )
}

/// Keep one turn for the person's History, and answer the conversation it belongs to.
///
/// A new conversation is inserted without an id and then named by its own row's id (D1). A
/// failed write is a warning, never a failed answer: the person asked a question and the
/// answer is what matters. `tables` is stored as the answer's own JSON.
async fn record_conversation(
    pool: &sqlx::PgPool,
    sub: &str,
    question: &str,
    conversation: Option<i64>,
    body: &AskAnswer,
) -> Option<i64> {
    let tables = serde_json::to_value(&body.tables).unwrap_or_else(|_| json!([]));
    let steps = steps_without_rows(&body.steps);
    let inserted = sqlx::query_scalar::<_, i64>(
        "INSERT INTO ask_conversation \
         (sub, question, endpoint, model, call_id, sql, sentence, tables, explain, error, \
          conversation_id, text, steps, draft_sql, mode, action_id) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16::uuid) \
         RETURNING id",
    )
    .bind(sub)
    .bind(question)
    .bind(&body.endpoint)
    .bind(&body.model)
    .bind(body.call_id)
    .bind(&body.sql)
    .bind(&body.sentence)
    .bind(tables)
    .bind(&body.explain)
    .bind(&body.error)
    .bind(conversation)
    .bind(&body.text)
    .bind(steps)
    .bind(&body.draft_sql)
    .bind(&body.mode)
    .bind(
        body.pending_action
            .as_ref()
            .and_then(|action| uuid::Uuid::parse_str(&action.id).ok())
            .map(|id| id.to_string()),
    )
    .fetch_one(pool)
    .await;
    let id = match inserted {
        Ok(id) => id,
        Err(e) => {
            tracing::warn!(error = %e, "ask: the conversation was not stored");
            return None;
        }
    };
    let conversation = match conversation {
        Some(conversation) => conversation,
        None => {
            // The conversation's first row names it (D1).
            let named =
                sqlx::query("UPDATE ask_conversation SET conversation_id = id WHERE id = $1")
                    .bind(id)
                    .execute(pool)
                    .await;
            if let Err(e) = named {
                tracing::warn!(error = %e, "ask: the conversation was not named");
                return None;
            }
            id
        }
    };
    // D4: keep the newest 20 unpinned conversations, counted by their newest row, and delete
    // every row of an older one. A conversation with any pinned row stays whole, so the
    // per-question pin of an older client never leaves half a conversation behind.
    let pruned = sqlx::query(
        "DELETE FROM ask_conversation \
         WHERE sub = $1 AND conversation_id IS NOT NULL \
           AND conversation_id NOT IN ( \
             SELECT conversation_id FROM ( \
               SELECT conversation_id, max(created_at) AS last \
               FROM ask_conversation WHERE sub = $1 AND conversation_id IS NOT NULL \
               GROUP BY conversation_id \
               HAVING NOT bool_or(pinned) \
               ORDER BY last DESC, conversation_id DESC LIMIT 20) kept) \
           AND conversation_id NOT IN ( \
             SELECT conversation_id FROM ask_conversation \
             WHERE sub = $1 AND pinned AND conversation_id IS NOT NULL)",
    )
    .bind(sub)
    .execute(pool)
    .await;
    if let Err(e) = pruned {
        tracing::warn!(error = %e, "ask: old conversations were not pruned");
    }
    Some(conversation)
}

/// Updates the conversation row of the approved plan with the continuation's answer;
/// `Ok(None)` when no row matched (the caller falls back to inserting a new row).
async fn update_continuation_turn(
    pool: &sqlx::PgPool,
    sub: &str,
    approved_action_id: &str,
    body: &AskAnswer,
) -> Result<Option<i64>, sqlx::Error> {
    let tables = serde_json::to_value(&body.tables).unwrap_or_else(|_| json!([]));
    let steps = steps_without_rows(&body.steps);
    let pending_id = body
        .pending_action
        .as_ref()
        .and_then(|action| uuid::Uuid::parse_str(&action.id).ok())
        .map(|id| id.to_string());
    let result = sqlx::query_scalar::<_, Option<i64>>(
        "UPDATE ask_conversation SET endpoint = $3, model = $4, call_id = $5, sql = $6, \
         sentence = $7, tables = $8, explain = $9, error = $10, text = $11, steps = $12, \
         draft_sql = $13, mode = $14, action_id = $15::uuid \
         WHERE sub = $1 AND action_id = $2::uuid RETURNING conversation_id",
    )
    .bind(sub)
    .bind(approved_action_id)
    .bind(&body.endpoint)
    .bind(&body.model)
    .bind(body.call_id)
    .bind(&body.sql)
    .bind(&body.sentence)
    .bind(tables)
    .bind(&body.explain)
    .bind(&body.error)
    .bind(&body.text)
    .bind(steps)
    .bind(&body.draft_sql)
    .bind(&body.mode)
    .bind(pending_id)
    .fetch_optional(pool)
    .await;
    match result {
        Ok(Some(Some(conversation))) => Ok(Some(conversation)),
        Ok(_) => Ok(None),
        Err(e) => {
            tracing::warn!(error = %e, "ask: the continuation turn was not updated");
            Err(e)
        }
    }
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

/// The model's content as `(sql, sentence)`, or `None` when it is not that JSON.
pub(crate) fn parse_answer(content: &str) -> Option<(String, String)> {
    let value: Value = serde_json::from_str(content.trim()).ok()?;
    let sql = value.get("sql")?.as_str()?.trim().to_string();
    let sentence = value.get("sentence")?.as_str()?.trim().to_string();
    (!sql.is_empty()).then_some((sql, sentence))
}

/// True when the endpoint sent no content and said it ran out of tokens: a reasoning model
/// spent the whole answer budget thinking, so no retry in the same shape can help (nova#2395).
fn empty_by_length(answer_content: &str, finish_reason: Option<&str>) -> bool {
    answer_content.trim().is_empty() && finish_reason == Some("length")
}

/// One parsed answer, with the text it came from (the retry shows it to the model).
struct First {
    sql: String,
    sentence: String,
    content: String,
    /// The `model_call` row this answer wrote, when the store took it.
    call_id: Option<i64>,
    /// The call's thinking, already cut (nova#2397).
    thinking: Option<String>,
}

/// Why one endpoint did not answer, and whether another one may be asked.
struct CallFailure {
    /// The refusal the person reads.
    response: Response,
    /// `true` for the reasons D3 names — a transport error, an upstream 5xx or 429, and an
    /// answer that is not the JSON shape. Our own budget refusal is `false`: the person's
    /// spent budget stays visible.
    retryable: bool,
}

/// What one endpoint answered, before the question's own fields (`tables`, `tried`).
#[derive(Debug)]
struct Answered {
    endpoint: String,
    model: String,
    call_id: Option<i64>,
    sql: Option<String>,
    sentence: String,
    explain: String,
    error: Option<String>,
    /// `ask`, `agent` or `sql`.
    mode: &'static str,
    /// The agent's answer in words; `None` on the `sql` path.
    text: Option<String>,
    /// The model's thinking, already cut; `None` when no server sent any (nova#2397).
    thinking: Option<String>,
    /// The tool calls an agent answer made; empty on the `sql` path.
    steps: Vec<crate::ask_agent::AskStep>,
    /// The data change the agent proposed, undecided; `None` on the `sql` path and when the
    /// turn proposed nothing (D3 of #2417).
    pending: Option<crate::agent_actions::PendingAction>,
    /// The task budget snapshot at the end of the turn.
    budget: crate::ask_agent::TaskBudgetStatus,
    /// The conversation messages after the loop, ready to continue the task.
    messages: Vec<Value>,
    /// When the task started, for a continuation.
    started_at: std::time::Instant,
    send_rows: bool,
    send_aggregates: bool,
    send_logs: bool,
}

/// The budget snapshot an `sql` answer carries internally (it is not exposed on `AskAnswer`).
fn default_budget_status() -> crate::ask_agent::TaskBudgetStatus {
    crate::ask_agent::TaskBudgetStatus {
        limits: crate::ask_agent::TaskBudget::inline(),
        used: crate::ask_agent::TaskUsage::default(),
    }
}

/// True when an upstream refusal is a `5xx` or a `429` — the case another endpoint may
/// answer. The status is the refusal's first field (`model_chat::ChatError::Refused`).
fn refusable_by_another(message: &str) -> bool {
    let status: Option<u16> = message
        .split(':')
        .next()
        .map(str::trim)
        .and_then(|status| status.parse().ok());
    matches!(status, Some(429) | Some(500..=599))
}

/// Everything a chat call needs that does not change between the first call and the retry.
#[derive(Clone)]
struct Attempt<'a> {
    client: &'a reqwest::Client,
    pool: &'a sqlx::PgPool,
    object: &'a ModelEndpoint,
    /// The `ModelEndpoint` object's name — never its URL.
    name: &'a str,
    model: &'a str,
    /// The endpoint's base URL; it stays inside this module.
    url: &'a str,
    key: Option<&'a str>,
    sub: &'a str,
    group: Option<&'a str>,
    /// What is stored as the call's prompt and hashed into its row.
    prompt: &'a str,
}

impl Attempt<'_> {
    /// One budget check, one chat call, one `model_call` row.
    // The `Err` is the ready-made refusal this returns, as in `catalog_search::filter_value`.
    #[allow(clippy::result_large_err)]
    async fn call(&self, messages: &Value) -> Result<First, CallFailure> {
        if let Err(refusal) = crate::model_calls::check(
            self.pool,
            &crate::model_calls::quota_of(self.object),
            self.group,
            self.sub,
        )
        .await
        {
            // The person's spent budget is not a reason to ask another endpoint.
            return Err(CallFailure {
                response: crate::model_calls::refuse(&refusal),
                retryable: false,
            });
        }
        let extra = json!({
            "response_format": {
                "type": "json_schema",
                "json_schema": {
                    "name": "answer",
                    "schema": {
                        "type": "object",
                        "properties": {"sql": {"type": "string"}, "sentence": {"type": "string"}},
                        "required": ["sql", "sentence"]
                    }
                }
            }
        });
        let started = std::time::Instant::now();
        let call = crate::model_chat::Chat {
            base_url: self.url,
            model: self.model,
            key: self.key,
            messages: messages.clone(),
            extra,
        };
        let answer = match crate::model_chat::chat(self.client, &call).await {
            Ok(answer) => answer,
            Err(error) => {
                use crate::model_chat::ChatError;
                let (outcome, sentence, retryable) = match &error {
                    ChatError::Refused(sentence) => {
                        ("refused", sentence.clone(), refusable_by_another(sentence))
                    }
                    ChatError::Transport(sentence) => ("error", sentence.clone(), true),
                };
                let _ = self
                    .record(outcome, None, None, started.elapsed().as_millis() as u64)
                    .await;
                return Err(CallFailure {
                    response: fail(
                        StatusCode::BAD_GATEWAY,
                        format!("the model endpoint did not answer: {sentence}"),
                    ),
                    retryable,
                });
            }
        };
        let parsed = parse_answer(&answer.content);
        let outcome = if parsed.is_some() { "ok" } else { "error" };
        let call_id = self
            .record(
                outcome,
                answer.usage.as_ref(),
                Some(&answer.content),
                answer.latency_ms,
            )
            .await;
        match parsed {
            Some((sql, sentence)) => Ok(First {
                sql,
                sentence,
                content: answer.content,
                call_id,
                thinking: answer
                    .thinking
                    .map(|text| crate::model_chat::cut_thinking(&text)),
            }),
            // Not the JSON shape: another endpoint may answer it. An empty answer cut by
            // the token cap names that instead, since no fallback of ours would help the
            // person understand why every model answered nothing (nova#2395).
            None => {
                let refusal = if empty_by_length(&answer.content, answer.finish_reason.as_deref()) {
                    let budget = answer
                        .usage
                        .as_ref()
                        .and_then(|usage| usage.get("completion_tokens"))
                        .and_then(Value::as_u64)
                        .unwrap_or(u64::from(crate::model_chat::MAX_TOKENS));
                    format!(
                        "the model used its whole answer budget ({budget} tokens) before answering; try another model"
                    )
                } else {
                    "the model did not answer with SQL. Try again, or ask differently.".to_string()
                };
                Err(CallFailure {
                    response: fail(StatusCode::BAD_GATEWAY, refusal),
                    retryable: true,
                })
            }
        }
    }

    /// The one row this call writes, and its `id` when the store took it. Best effort: a
    /// failure is a warning, never a failed answer.
    async fn record(
        &self,
        outcome: &str,
        usage: Option<&Value>,
        answer: Option<&str>,
        latency_ms: u64,
    ) -> Option<i64> {
        let call = crate::model_calls::Call {
            sub: self.sub,
            group: self.group,
            feature: "ask",
            endpoint: self.name,
            model: self.model,
            tokens: crate::model_calls::tokens(usage, self.prompt, answer),
            latency_ms,
            outcome,
            prompt: self.prompt,
            answer,
        };
        match crate::model_calls::record(self.pool, &call).await {
            Ok(id) => Some(id),
            Err(e) => {
                tracing::warn!(error = %e, "could not store the ask model call");
                None
            }
        }
    }
}

/// What the agent's model closure shares with the handler that awaits it: the budget refusal
/// (so a spent budget stays a `429`, never a `502`), and the last `model_call` row written.
#[derive(Default)]
struct AgentShared {
    /// The refusal the person reads; set when the budget check said no.
    refusal: Option<Response>,
    /// The row the answer reports as `callId`.
    last_call: Option<i64>,
    /// Every model call's thinking, in call order, kept for the answer (nova#2397 D4).
    thinking: Vec<String>,
}

/// One agent chat call: the budget check first, then the call and its own `model_call` row
/// (D3). The endpoint's URL and key stay in the [`Attempt`], as on the `sql` path.
async fn agent_model_call(
    attempt: Attempt<'_>,
    messages: Value,
    with_tools: bool,
    offered: &Value,
    shared: &std::sync::Mutex<AgentShared>,
) -> Result<crate::model_chat::Answer, crate::model_chat::ChatError> {
    use crate::model_chat::ChatError;
    if let Err(refusal) = crate::model_calls::check(
        attempt.pool,
        &crate::model_calls::quota_of(attempt.object),
        attempt.group,
        attempt.sub,
    )
    .await
    {
        if let Ok(mut state) = shared.lock() {
            state.refusal = Some(crate::model_calls::refuse(&refusal));
        }
        // Never surfaces: the handler answers with the refusal from the slot above.
        return Err(ChatError::Refused(String::new()));
    }
    let extra = if with_tools {
        json!({ "tools": offered })
    } else {
        json!({})
    };
    let started = std::time::Instant::now();
    let result = crate::model_chat::chat(
        attempt.client,
        &crate::model_chat::Chat {
            base_url: attempt.url,
            model: attempt.model,
            key: attempt.key,
            messages,
            extra,
        },
    )
    .await;
    let call_id = match &result {
        Ok(answer) => {
            // A tool call carries no text; its row keeps the message so the call is visible.
            let stored = (!answer.content.is_empty())
                .then(|| answer.content.clone())
                .or_else(|| serde_json::to_string(&answer.message).ok());
            // The thinking is the answer's live only: it never reaches the call's row
            // (nova#2397 D3), so it is kept here beside it.
            if let Some(thinking) = answer
                .thinking
                .as_ref()
                .filter(|text| !text.trim().is_empty())
                && let Ok(mut state) = shared.lock()
            {
                state.thinking.push(thinking.clone());
            }
            attempt
                .record(
                    "ok",
                    answer.usage.as_ref(),
                    stored.as_deref(),
                    answer.latency_ms,
                )
                .await
        }
        Err(error) => {
            let (outcome, sentence) = match error {
                ChatError::Refused(sentence) => ("refused", sentence.clone()),
                ChatError::Transport(sentence) => ("error", sentence.clone()),
            };
            attempt
                .record(
                    outcome,
                    None,
                    Some(&sentence),
                    started.elapsed().as_millis() as u64,
                )
                .await
        }
    };
    if let Ok(mut state) = shared.lock() {
        state.last_call = call_id;
    }
    result
}

/// One `tools/call` answer as the value the model receives: the tool's structured body, or
/// its sentence when the call failed. Every refusal reuses [`crate::ask_agent::not_available`]
/// for the tool, its class, the mode, the rule and what would allow it (#3215): the handler's
/// own sentence is kept after it, never as a second shape.
pub(crate) fn tool_value(tool: &str, body: &Value) -> Value {
    // `mcp::call_tool` answers a missing scope (403) and the write limit (429) as a raw HTTP
    // error, not as a JSON-RPC result: the sentence is in `error`, never in `result`.
    if body.get("result").is_none() {
        let refused = crate::ask_agent::not_available(tool);
        let sentence = match body.get("error").and_then(Value::as_str) {
            Some("insufficient_scope") => format!(
                "{refused}: this conversation holds no {} scope: Ask mode and every production stage may read only",
                body.get("required_scope")
                    .and_then(Value::as_str)
                    .unwrap_or("stardelt:write")
            ),
            Some("too_many_requests") => format!(
                "{refused}: the hourly limit of {} write calls is spent; the person can try again later",
                body.get("limit").and_then(Value::as_u64).unwrap_or(0)
            ),
            Some(other) => format!("{refused}: {other}"),
            None => format!("{refused}: the platform answered no tool result and gave no reason"),
        };
        return json!({ "error": sentence });
    }
    let result = body.get("result").cloned().unwrap_or(Value::Null);
    if result.get("isError") == Some(&Value::Bool(true)) {
        let refused = crate::ask_agent::not_available(tool);
        let sentence = result
            .pointer("/content/0/text")
            .and_then(Value::as_str)
            .unwrap_or("the tool failed and the platform named no reason");
        return json!({ "error": format!("{refused}: {sentence}") });
    }
    if let Some(structured) = result.get("structuredContent") {
        return structured.clone();
    }
    let text = result
        .pointer("/content/0/text")
        .and_then(Value::as_str)
        .unwrap_or_default();
    serde_json::from_str(text).unwrap_or_else(|_| json!({ "text": text }))
}

/// The person the tools run as: the caller's own `Principal`, or dev mode's administrator.
pub(crate) fn tool_principal(
    caller: Option<&crate::auth::Principal>,
    state: &AppState,
) -> crate::auth::Principal {
    match caller {
        Some(caller) => caller.clone(),
        None => crate::auth::Principal {
            identity: crate::auth::Identity::dev_admin(&state.dev_user),
            via: "session",
            access_token: None,
            client_id: None,
        },
    }
}

/// Everything the agent path needs that the handler already resolved (D1, D2, D6).
struct AgentAsk<'a> {
    state: &'a Arc<AppState>,
    principal: Option<&'a crate::auth::Principal>,
    pool: &'a sqlx::PgPool,
    question: &'a str,
    /// Where this question came from: `ui`, `mcp` or `autonomous`.
    origin: &'a str,
    previous: Option<&'a AskPrevious>,
    /// The conversation so far; when it is not empty, `previous` is not used (D2).
    thread: &'a [AskTurn],
    /// The validated `Pinned context` section for the turn prompt, or empty.
    pinned_context: &'a str,
    /// The selected skills' instructions for the turn prompt, or empty.
    skill_instructions: &'a str,
    /// The compact list of visible skills for the Agent system prompt, or empty.
    available_skills: &'a str,
    /// The endpoints the question may ask, in order: the named one, or the auto ranking.
    endpoints: &'a [(String, ModelEndpoint)],
    /// The MCP tool list (`mcp::tools()`): its `read` entries are offered (#2876, #3263).
    mcp_tools: &'a Value,
    /// `ask` offers the read-only tools only; `agent` may also propose (metadata writes are plan steps).
    mode: AskMode,
    sub: &'a str,
    group: Option<&'a str>,
    /// The conversation this question continues, when it names one (D2).
    conversation: Option<i64>,
    /// Where each tool call is reported as it returns (D2 of #2418); `/api/ask` is a no-op.
    on_step: StepSink<'a>,
    /// Where each budget snapshot is reported; `/api/ask` is a no-op.
    on_budget: BudgetSink<'a>,
}

/// Everything one agent question needs that does not change between its endpoints.
struct AgentCall<'a> {
    state: &'a Arc<AppState>,
    principal: Option<&'a crate::auth::Principal>,
    pool: &'a sqlx::PgPool,
    client: &'a reqwest::Client,
    sub: &'a str,
    group: Option<&'a str>,
    messages: &'a Value,
    /// The OpenAI `tools` array: the endpoints' menu.
    offered: &'a Value,
    /// Always false since #3263: direct writes are gone — metadata writes run as approved plan steps.
    writes: bool,
    /// `ask` offers the read-only tools only; `agent` may also propose.
    mode: AskMode,
    /// What the rows store as the call's prompt.
    prompt: &'a str,
    /// Where each tool call is reported as it returns (D2 of #2418).
    on_step: StepSink<'a>,
    /// Where each budget snapshot is reported.
    on_budget: BudgetSink<'a>,
}

impl AgentCall<'_> {
    /// Runs one task against one endpoint with the carried budget, usage and start time.
    #[allow(clippy::result_large_err)]
    async fn execute(
        &self,
        name: &str,
        object: &ModelEndpoint,
        budget: crate::ask_agent::TaskBudget,
        usage: crate::ask_agent::TaskUsage,
        started_at: std::time::Instant,
    ) -> Result<(crate::ask_agent::AgentOutcome, Option<i64>, Option<String>), CallFailure> {
        let model = endpoint_model(object);
        let url = object.spec.url.trim().to_string();
        if url.is_empty() || model.is_empty() {
            return Err(CallFailure {
                response: fail(StatusCode::SERVICE_UNAVAILABLE, NO_ENDPOINT),
                retryable: true,
            });
        }
        let key = crate::model_chat::key_for(name);
        let attempt = Attempt {
            client: self.client,
            pool: self.pool,
            object,
            name,
            model: &model,
            url: &url,
            key: key.as_deref(),
            sub: self.sub,
            group: self.group,
            prompt: self.prompt,
        };
        let shared = std::sync::Arc::new(std::sync::Mutex::new(AgentShared::default()));
        let model_call = {
            let shared = std::sync::Arc::clone(&shared);
            let offered = self.offered.clone();
            move |messages: Value, with_tools: bool| {
                let shared = std::sync::Arc::clone(&shared);
                let offered = offered.clone();
                let attempt = attempt.clone();
                async move { agent_model_call(attempt, messages, with_tools, &offered, &shared).await }
            }
        };
        let state = Arc::clone(self.state);
        let cfg = std::sync::Arc::new(
            state
                .mcp
                .clone()
                .expect("the handler checked Nova's MCP endpoint"),
        );
        let principal = tool_principal(self.principal, &state);
        // The agent's context travels with every call (nova#2471, D1): the model endpoint that
        // answered, and the conversation once Ask has one (nova#2466). The person stays the
        // principal — the agent never acts as anybody else.
        let endpoint = name.to_string();
        let agent = crate::auth::AgentContext {
            conversation_id: None,
            endpoint,
            mode: self.mode.as_str().to_string(),
            approval_id: None,
        };
        let scopes = scopes_for(self.writes);
        let tool_call = move |name: String, arguments: Value| {
            let state = Arc::clone(&state);
            let cfg = std::sync::Arc::clone(&cfg);
            let principal = principal.clone();
            let scopes = scopes.clone();
            let agent = agent.clone();
            async move {
                let request = json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": { "name": name, "arguments": arguments },
                });
                let facts = crate::auth::BearerFacts {
                    scopes,
                    client_id: Some("nova-agent".to_string()),
                    agent: Some(agent),
                };
                let response = crate::mcp::call_tool(
                    &state,
                    &cfg,
                    &principal,
                    &facts,
                    Some(json!(1)),
                    &request,
                )
                .await;
                let (_, body) = body_of(response).await;
                tool_value(&name, &body)
            }
        };
        let endpoint_row = crate::model_endpoints::row(object);
        let send_rows = endpoint_row.send_rows;
        let send_aggregates = endpoint_row.send_aggregates;
        let send_logs = endpoint_row.send_logs;
        // #2877: a plan is checked step by step and stored; a refusal goes back to the model
        // as its tool result, so it can fix the steps.
        let proposing_state = Arc::clone(self.state);
        let proposing_pool: &sqlx::PgPool = self.pool;
        let proposing_principal = tool_principal(self.principal, self.state);
        let proposing_sub = self.sub.to_string();
        let propose = move |steps: Value, reason: String| {
            let state = Arc::clone(&proposing_state);
            let pool = proposing_pool;
            let principal = proposing_principal.clone();
            let sub = proposing_sub.clone();
            async move {
                let raw_steps: Vec<Value> = match steps {
                    Value::Array(items) => items,
                    _ => {
                        return Err(
                            "steps must be an array of {\"sql\": \"…\"} or {\"tool\": \"pipeline_start\", \"arguments\": {\"pipeline\": \"<ns>/<name>\"}}"
                                .to_string(),
                        );
                    }
                };
                crate::agent_actions::create_plan(
                    &state, pool, &sub, &principal, raw_steps, &reason,
                )
                .await
            }
        };
        // D2 of #2418: a step reaches the person the moment its tool returned, before the
        // model is asked again. The sink is a `Mutex`, since the endpoint loop borrows
        // itself shared; the guard never lives across an await.
        let on_step = self.on_step;
        let report_step = |step: &crate::ask_agent::AskStep| {
            if let Ok(mut sink) = on_step.lock() {
                sink(step);
            }
        };
        let on_budget = self.on_budget;
        let report_budget = |status: &crate::ask_agent::TaskBudgetStatus| {
            if let Ok(mut sink) = on_budget.lock() {
                sink(status);
            }
        };
        let outcome = match crate::ask_agent::run(
            model_call,
            tool_call,
            propose,
            self.messages.clone(),
            self.offered,
            send_rows,
            send_logs,
            send_aggregates,
            budget,
            usage,
            started_at,
            report_budget,
            report_step,
        )
        .await
        {
            Ok(outcome) => outcome,
            Err(error) => {
                let refusal = shared
                    .lock()
                    .ok()
                    .and_then(|mut state| state.refusal.take());
                if let Some(response) = refusal {
                    return Err(CallFailure {
                        response,
                        retryable: false,
                    });
                }
                use crate::model_chat::ChatError;
                let (sentence, retryable) = match &error {
                    ChatError::Refused(sentence) => {
                        (sentence.clone(), refusable_by_another(sentence))
                    }
                    ChatError::Transport(sentence) => (sentence.clone(), true),
                };
                return Err(CallFailure {
                    response: fail(
                        StatusCode::BAD_GATEWAY,
                        format!("the model endpoint did not answer: {sentence}"),
                    ),
                    retryable,
                });
            }
        };
        let call_id = shared.lock().ok().and_then(|state| state.last_call);
        // D4: every call's thinking, in order, one blank line between, under the same cap.
        let thinking = shared
            .lock()
            .ok()
            .map(|state| state.thinking.join("\n\n"))
            .filter(|text| !text.is_empty())
            .map(|text| crate::model_chat::cut_thinking(&text));
        Ok((outcome, call_id, thinking))
    }

    /// The answer one endpoint gives in agent mode, or the refusal another one may answer.
    // The `Err` is the ready-made refusal this returns, as in `catalog_search::filter_value`.
    #[allow(clippy::result_large_err)]
    async fn one(&self, name: &str, object: &ModelEndpoint) -> Result<Answered, CallFailure> {
        let model = endpoint_model(object);
        let row = crate::model_endpoints::row(object);
        let budget = crate::ask_agent::TaskBudget {
            max_model_calls: row.max_model_calls as usize,
            max_tool_calls: row.max_tool_calls as usize,
            max_proposals: row.max_proposals as usize,
            max_minutes: row.max_minutes as usize,
        };
        let started_at = std::time::Instant::now();
        let (outcome, call_id, thinking) = self
            .execute(
                name,
                object,
                budget,
                crate::ask_agent::TaskUsage::default(),
                started_at,
            )
            .await?;
        let text = outcome.text;
        let sentence = text
            .as_deref()
            .and_then(|text| text.lines().find(|line| !line.trim().is_empty()))
            .map(|line| line.trim().to_string())
            .unwrap_or_else(|| "the model answered without words".to_string());
        Ok(Answered {
            endpoint: name.to_string(),
            model,
            call_id,
            sql: outcome.last_sql,
            sentence,
            explain: "not_run".to_string(),
            error: None,
            mode: self.mode.as_str(),
            text,
            thinking,
            steps: outcome.steps,
            pending: outcome.pending,
            budget: outcome.budget,
            messages: outcome.messages,
            started_at,
            send_rows: row.send_rows,
            send_aggregates: row.send_aggregates,
            send_logs: row.send_logs,
        })
    }
}

/// The messages one agent question sends (D2): the system prompt, then the conversation so
/// far when there is one (each turn's question and answer), else the `previous` pair, then
/// the question.
#[cfg(test)]
fn agent_messages_for(
    mcp_tools: &Value,
    thread: &[AskTurn],
    previous: Option<&AskPrevious>,
    question: &str,
    pinned: &str,
) -> Value {
    agent_messages_for_with_skills(mcp_tools, thread, previous, question, pinned, "", "")
}

/// [`agent_messages_for`] with the visible-skills catalog in the system prompt and the
/// selected skills' instructions appended to the turn prompt.
fn agent_messages_for_with_skills(
    mcp_tools: &Value,
    thread: &[AskTurn],
    previous: Option<&AskPrevious>,
    question: &str,
    pinned: &str,
    available_skills: &str,
    skill_instructions: &str,
) -> Value {
    let mut messages: Vec<Value> = vec![json!({
        "role": "system",
        "content": agent_system_prompt_for_skills(mcp_tools, available_skills),
    })];
    if thread.is_empty() {
        // D2: older clients and the CLI keep the single `previous` pair.
        if let Some(previous) = previous {
            messages.push(json!({"role": "user", "content": previous.question}));
            messages.push(json!({"role": "assistant", "content": previous.sql}));
        }
    } else {
        for turn in thread {
            messages.push(json!({"role": "user", "content": turn.question}));
            messages.push(json!({"role": "assistant", "content": turn.answer}));
        }
    }
    let mut content = question.to_string();
    for extra in [pinned, skill_instructions] {
        if !extra.is_empty() {
            content.push_str("\n\n");
            content.push_str(extra);
        }
    }
    messages.push(json!({"role": "user", "content": content}));
    Value::Array(messages)
}

/// The messages one agent question sends under the built-in defaults.
#[cfg(test)]
fn agent_messages(thread: &[AskTurn], previous: Option<&AskPrevious>, question: &str) -> Value {
    agent_messages_for(&crate::mcp::tools(), thread, previous, question, "")
}

/// The agent path: the model works with the read-only tools and answers in words (D1–D6).
// The `Err` is the ready-made refusal this returns, as in `catalog_search::filter_value`.
#[allow(clippy::result_large_err)]
async fn agent_ask(plan: AgentAsk<'_>) -> Result<AskAnswer, Response> {
    let Some(client) = crate::model_probe::http_client() else {
        return refused(StatusCode::SERVICE_UNAVAILABLE, NO_ENDPOINT);
    };
    // #3263: both modes are read-only at the tool level — metadata writes are plan steps gated by approval.
    let (offered, writes) = capabilities(plan.mode, plan.state.stage_kind, plan.mcp_tools);
    let messages = agent_messages_for_with_skills(
        plan.mcp_tools,
        plan.thread,
        plan.previous,
        plan.question,
        plan.pinned_context,
        plan.available_skills,
        plan.skill_instructions,
    );
    // A fallback endpoint that cannot use tools cannot do what this question asks for.
    let endpoints: Vec<(String, ModelEndpoint)> = plan
        .endpoints
        .iter()
        .take(FALLBACK_ENDPOINTS)
        .filter(|(_, object)| crate::model_endpoints::row(object).tool_calling == Some(true))
        .cloned()
        .collect();
    let asking = AgentCall {
        state: plan.state,
        principal: plan.principal,
        pool: plan.pool,
        client: &client,
        sub: plan.sub,
        group: plan.group,
        messages: &messages,
        offered: &offered,
        writes,
        mode: plan.mode,
        prompt: plan.question,
        on_step: plan.on_step,
        on_budget: plan.on_budget,
    };
    let (answered, tried) = match ask_ranked(&endpoints, |index| {
        let (name, object) = &endpoints[index];
        let asking = &asking;
        async move { asking.one(name, object).await }
    })
    .await
    {
        Ok(answer) => answer,
        Err(response) => return Err(response),
    };
    // D2 of #2436: the statement the model drafted for a change it cannot run.
    let draft_sql = answered.text.as_deref().and_then(draft_sql_of);
    // D3 of #2417: a proposal the person has not decided on yet.
    let pending_action = answered.pending.clone();
    let budget_snapshot = answered.budget;
    let messages_after = answered.messages;
    let continuation = pending_action.as_ref().map(|pending| PendingContinuation {
        sub: plan.sub.to_string(),
        group: plan.group.map(str::to_string),
        question: plan.question.to_string(),
        conversation: None,
        mode: plan.mode,
        origin: plan.origin.to_string(),
        endpoint: answered.endpoint.clone(),
        messages: messages_after,
        steps: answered.steps.clone(),
        tables: Vec::new(),
        last_sql: answered.sql.clone(),
        usage: budget_snapshot.used.clone(),
        budget: budget_snapshot.limits.clone(),
        elapsed_seconds: answered.started_at.elapsed().as_secs(),
        pending: pending.clone(),
        send_rows: answered.send_rows,
        send_aggregates: answered.send_aggregates,
        send_logs: answered.send_logs,
    });
    let mut body = AskAnswer {
        endpoint: answered.endpoint,
        model: answered.model,
        tried,
        call_id: answered.call_id,
        sql: answered.sql,
        sentence: answered.sentence,
        tables: Vec::new(),
        explain: answered.explain,
        error: answered.error,
        mode: answered.mode.to_string(),
        text: answered.text,
        // D3: the thinking is part of the live answer only; `record_conversation` keeps
        // the answer's fields it has named and never this one.
        thinking: answered.thinking,
        steps: answered.steps,
        draft_sql,
        pending_action,
        budget: Some(budget_snapshot),
        action_outcome: None,
        conversation_id: None,
    };
    body.conversation_id =
        record_conversation(plan.pool, plan.sub, plan.question, plan.conversation, &body).await;
    if let Some(mut continuation) = continuation {
        continuation.conversation = body.conversation_id;
        let key = continuation.pending.id.clone();
        if let Err(e) = remember_continuation(plan.pool, &key, &continuation).await {
            tracing::warn!(error = %e, "ask: the continuation was not remembered");
            return Err(fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the Agent plan was not stored; ask again",
            ));
        }
    }
    Ok(body)
}

/// Remembers the task continuation a pending plan can resume from in `agent_continuation`.
pub(crate) async fn remember_continuation(
    pool: &sqlx::PgPool,
    action_id: &str,
    continuation: &PendingContinuation,
) -> Result<(), sqlx::Error> {
    let context = serde_json::to_value(continuation)
        .map_err(|e| sqlx::Error::Protocol(format!("continuation JSON: {e}")))?;
    crate::agent_jobs::remember_continuation(pool, action_id, &context).await
}

/// Takes the caller's continuation for `action_id`; an approval resumes it once.
pub(crate) async fn take_continuation(
    pool: &sqlx::PgPool,
    action_id: &str,
    sub: &str,
) -> Result<Option<PendingContinuation>, sqlx::Error> {
    let context = crate::agent_jobs::take_continuation(pool, action_id, sub).await?;
    let Some(context) = context else {
        return Ok(None);
    };
    match serde_json::from_value::<PendingContinuation>(context) {
        Ok(continuation) if continuation.sub == sub => Ok(Some(continuation)),
        Ok(_) => Ok(None),
        Err(e) => {
            tracing::warn!(error = %e, "ask: the continuation was not readable");
            Ok(None)
        }
    }
}

/// Drops the continuation for `action_id`; a rejection ends the task.
pub(crate) async fn forget_continuation(pool: &sqlx::PgPool, action_id: &str) {
    crate::agent_jobs::forget_continuation(pool, action_id).await;
}

/// One question's attempt on one endpoint: the model call, `EXPLAIN` as the caller, and at
/// most one correction. Everything that does not change between the endpoints is here.
struct Asking<'a> {
    state: &'a Arc<AppState>,
    principal: Option<&'a crate::auth::Principal>,
    pool: &'a sqlx::PgPool,
    client: &'a reqwest::Client,
    /// What is stored as the call's prompt and hashed into its row.
    user_text: &'a str,
    messages: &'a Value,
    sub: &'a str,
    group: Option<&'a str>,
}

impl Asking<'_> {
    /// Asks one endpoint and checks what it wrote, then asks it once more with the
    /// engine's sentence when the statement does not run.
    // The `Err` is the ready-made refusal this returns, as in `catalog_search::filter_value`.
    #[allow(clippy::result_large_err)]
    async fn one(&self, name: &str, object: &ModelEndpoint) -> Result<Answered, CallFailure> {
        let url = object.spec.url.trim().to_string();
        let model = object.spec.model.trim().to_string();
        if url.is_empty() || model.is_empty() {
            // A broken object is not an answer: the next endpoint may still say it.
            return Err(CallFailure {
                response: fail(StatusCode::SERVICE_UNAVAILABLE, NO_ENDPOINT),
                retryable: true,
            });
        }
        let key = crate::model_chat::key_for(name);
        let attempt = Attempt {
            client: self.client,
            pool: self.pool,
            object,
            name,
            model: &model,
            url: &url,
            key: key.as_deref(),
            sub: self.sub,
            group: self.group,
            prompt: self.user_text,
        };
        let first = attempt.call(self.messages).await?;
        let Some(error) = check_statement(self.state, self.principal, &first.sql)
            .await
            .err()
        else {
            return Ok(Answered {
                endpoint: name.to_string(),
                model,
                call_id: first.call_id,
                sql: Some(first.sql),
                sentence: first.sentence,
                explain: "passed".to_string(),
                error: None,
                mode: "sql",
                text: None,
                thinking: first.thinking,
                steps: Vec::new(),
                pending: None,
                budget: default_budget_status(),
                messages: Vec::new(),
                started_at: std::time::Instant::now(),
                send_rows: false,
                send_aggregates: false,
                send_logs: false,
            });
        };

        // One correction: the model sees its own statement and why it does not run.
        let correction = format!(
            "That statement is not runnable: {error}. Answer with the corrected statement in the same JSON shape."
        );
        let retry = json!([
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": self.user_text},
            {"role": "assistant", "content": first.content},
            {"role": "user", "content": correction},
        ]);
        let second = attempt.call(&retry).await?;
        Ok(
            match check_statement(self.state, self.principal, &second.sql).await {
                Ok(()) => Answered {
                    endpoint: name.to_string(),
                    model,
                    call_id: second.call_id,
                    sql: Some(second.sql),
                    sentence: second.sentence,
                    explain: "passed".to_string(),
                    error: None,
                    mode: "sql",
                    text: None,
                    thinking: second.thinking,
                    steps: Vec::new(),
                    pending: None,
                    budget: default_budget_status(),
                    messages: Vec::new(),
                    started_at: std::time::Instant::now(),
                    send_rows: false,
                    send_aggregates: false,
                    send_logs: false,
                },
                Err(second_error) => Answered {
                    endpoint: name.to_string(),
                    model,
                    call_id: second.call_id,
                    sql: Some(second.sql),
                    sentence: second.sentence,
                    explain: "failed".to_string(),
                    error: Some(second_error),
                    mode: "sql",
                    text: None,
                    thinking: second.thinking,
                    steps: Vec::new(),
                    pending: None,
                    budget: default_budget_status(),
                    messages: Vec::new(),
                    started_at: std::time::Instant::now(),
                    send_rows: false,
                    send_aggregates: false,
                    send_logs: false,
                },
            },
        )
    }
}

/// Asks the endpoints in their order, at most [`FALLBACK_ENDPOINTS`] of them, and answers
/// with what it tried. A named endpoint is a one-item list, so it never falls back; our
/// own budget refusal stops the loop too (`CallFailure::retryable`).
// The `Err` is the ready-made refusal this returns, as in `catalog_search::filter_value`.
#[allow(clippy::result_large_err)]
async fn ask_ranked<F, Fut>(
    endpoints: &[(String, ModelEndpoint)],
    mut one: F,
) -> Result<(Answered, Vec<String>), Response>
where
    F: FnMut(usize) -> Fut,
    Fut: std::future::Future<Output = Result<Answered, CallFailure>>,
{
    let mut tried = Vec::new();
    let mut failure: Option<Response> = None;
    for (index, (name, _)) in endpoints.iter().take(FALLBACK_ENDPOINTS).enumerate() {
        tried.push(name.clone());
        match one(index).await {
            Ok(answered) => return Ok((answered, tried)),
            Err(call) => {
                failure = Some(call.response);
                if !call.retryable {
                    break;
                }
            }
        }
    }
    Err(failure.unwrap_or_else(|| fail(StatusCode::SERVICE_UNAVAILABLE, NO_ENDPOINT)))
}

/// The refusal when the requested mode needs Nova's MCP endpoint and it is off.
const MCP_OFF_ASK: &str = "ask mode needs Nova's MCP endpoint, and it is off on this install; set mcpEnabled=1 in the stardelt-identity ConfigMap and roll Nova";
const MCP_OFF_AGENT: &str = "agent mode needs Nova's MCP endpoint, and it is off on this install; set mcpEnabled=1 in the stardelt-identity ConfigMap and roll Nova";
/// The refusal when the requested mode needs a model that can use tools.
const NO_TOOLS: &str = "this model cannot use tools; send mode \"sql\" or choose another model";
/// The refusal when the caller is in none of the groups `NOVA_AGENT_WRITE_GROUPS` names (#2879).
pub(crate) const AGENT_GROUPS_REFUSAL: &str =
    "agent mode is limited to the groups an administrator named (agentWriteGroups)";
/// The refusal when the answering endpoint may not act in Agent mode (#2879).
pub(crate) const AGENT_WRITES_REFUSAL: &str =
    "this model may not act; an administrator allows it with spec.agentWrites, or use Ask";

/// The endpoints an Agent-mode question may ask (#2879): a named endpoint that may not act is
/// refused; auto mode drops the endpoints that may not act, and refuses when none is left.
// The `Err` is the ready-made refusal this returns, as in `catalog_search::filter_value`.
#[allow(clippy::result_large_err)]
fn agent_endpoints(
    endpoints: Vec<(String, ModelEndpoint)>,
    named: bool,
) -> Result<Vec<(String, ModelEndpoint)>, Response> {
    if named {
        let may_act = endpoints
            .first()
            .is_some_and(|(_, object)| object.spec.agent_writes);
        if !may_act {
            return Err(fail(StatusCode::FORBIDDEN, AGENT_WRITES_REFUSAL));
        }
        return Ok(endpoints);
    }
    let acting: Vec<_> = endpoints
        .into_iter()
        .filter(|(_, object)| object.spec.agent_writes)
        .collect();
    if acting.is_empty() {
        return Err(fail(StatusCode::FORBIDDEN, AGENT_WRITES_REFUSAL));
    }
    Ok(acting)
}

/// D1: how one question is answered. Absent means `ask` when the model can use tools and
/// `sql` otherwise (#2874). An explicit `ask` or `agent` is refused for two reasons, and the
/// sentence names which: Nova's MCP endpoint is off on this install (named, with the switch
/// that turns it on), or the model's probe found no tool calling.
fn ask_mode(
    requested: Option<&str>,
    can_use_tools: bool,
    mcp_off: bool,
) -> Result<AskMode, &'static str> {
    match requested {
        Some("sql") => Ok(AskMode::Sql),
        Some("ask") if mcp_off => Err(MCP_OFF_ASK),
        Some("agent") if mcp_off => Err(MCP_OFF_AGENT),
        Some("ask") if can_use_tools => Ok(AskMode::Ask),
        Some("agent") if can_use_tools => Ok(AskMode::Agent),
        Some("ask") | Some("agent") => Err(NO_TOOLS),
        Some(_) => Err("mode is ask, agent or sql"),
        None if can_use_tools => Ok(AskMode::Ask),
        None => Ok(AskMode::Sql),
    }
}

/// The menu and the write capability one mode gets in a stage (#2874, #3263): `ask` offers the
/// read-only tools and nothing else; `agent` offers the read tools and the proposal in every
/// stage — metadata writes are plan steps, never direct calls. The scopes `scopes_for`
/// derives from `writes` re-check the write on every call, whatever the menu said.
fn capabilities(mode: AskMode, stage_kind: &str, mcp_tools: &Value) -> (Value, bool) {
    let writes = false;
    let _ = stage_kind;
    let offered = crate::ask_agent::openai_tools(mcp_tools, writes, mode == AskMode::Agent);
    (offered, writes)
}

/// The scopes the agent loop hands `mcp::call_tool` for a mode's write capability (#2874,
/// #3263): the read scope alone — direct writes are gone, metadata writes run as approved
/// plan steps with the write scope. That is the server-side re-check, whatever the menu said.
fn scopes_for(writes: bool) -> Vec<String> {
    if writes {
        vec![
            crate::mcp::READ_SCOPE.to_string(),
            crate::mcp::WRITE_SCOPE.to_string(),
        ]
    } else {
        vec![crate::mcp::READ_SCOPE.to_string()]
    }
}

/// The model's statement, through the MCP guard and then `EXPLAIN` — never run.
async fn check_statement(
    state: &Arc<AppState>,
    principal: Option<&crate::auth::Principal>,
    sql: &str,
) -> Result<(), String> {
    let statement = crate::mcp::classify(sql, true)?;
    explain_as_caller(state, principal, &statement).await
}

/// One `EXPLAIN` statement as the caller: the engine's sentence when it does not plan.
async fn explain_as_caller(
    state: &Arc<AppState>,
    principal: Option<&crate::auth::Principal>,
    statement: &str,
) -> Result<(), String> {
    crate::mcp::run_statement(
        state,
        principal,
        statement,
        1,
        ASK_QUERY_TIMEOUT,
        "ask",
        None,
        None,
    )
    .await
    .map(|_| ())
}

/// Why a previous turn may not be refined, or `None` when it may.
fn previous_refusal(previous: &AskPrevious) -> Option<String> {
    if previous.question.trim().is_empty() || previous.question.chars().count() > MAX_QUESTION_CHARS
    {
        return Some(format!(
            "the previous question must be 1 to {MAX_QUESTION_CHARS} characters"
        ));
    }
    if previous.sql.trim().is_empty() {
        return Some(format!(
            "the previous statement must be 1 to {MAX_PREVIOUS_SQL_CHARS} characters"
        ));
    }
    if previous.sql.chars().count() > MAX_PREVIOUS_SQL_CHARS {
        return Some(format!(
            "the previous statement is longer than {MAX_PREVIOUS_SQL_CHARS} characters"
        ));
    }
    if previous.tables.len() > CANDIDATES {
        return Some(format!(
            "the previous turn names more than {CANDIDATES} tables"
        ));
    }
    None
}

/// Why a conversation thread may not be sent, or `None` when it may.
pub(crate) fn thread_refusal(thread: &[AskTurn]) -> Option<String> {
    if thread.len() > MAX_THREAD_TURNS {
        return Some(format!(
            "the thread must be at most {MAX_THREAD_TURNS} turns"
        ));
    }
    for turn in thread {
        if turn.question.trim().is_empty() || turn.question.chars().count() > MAX_QUESTION_CHARS {
            return Some(format!(
                "each thread question must be 1 to {MAX_QUESTION_CHARS} characters"
            ));
        }
        if turn.answer.trim().is_empty() || turn.answer.chars().count() > MAX_TURN_ANSWER_CHARS {
            return Some(format!(
                "each thread answer must be 1 to {MAX_TURN_ANSWER_CHARS} characters"
            ));
        }
    }
    None
}

/// Why pinned context references may not be sent, or `None` when they may.
pub(crate) fn context_refusal(context: &[ContextRef]) -> Option<String> {
    if context.len() > MAX_CONTEXT_REFS {
        return Some(format!(
            "at most {MAX_CONTEXT_REFS} context references are allowed"
        ));
    }
    for reference in context {
        if reference.id.trim().is_empty() || reference.id.chars().count() > MAX_CONTEXT_ID_CHARS {
            return Some(format!(
                "each context id must be 1 to {MAX_CONTEXT_ID_CHARS} characters"
            ));
        }
    }
    None
}

/// Why the selected Agent Skills may not be sent, or `None` when they may.
pub(crate) fn skills_refusal(skills: &[String]) -> Option<String> {
    if skills.len() > crate::agent_skills::MAX_SELECTED_SKILLS {
        return Some(format!(
            "at most {} skills are allowed",
            crate::agent_skills::MAX_SELECTED_SKILLS
        ));
    }
    for skill in skills {
        if skill.trim().is_empty() || skill.chars().count() > MAX_CONTEXT_ID_CHARS {
            return Some(format!(
                "each skill must be 1 to {MAX_CONTEXT_ID_CHARS} characters"
            ));
        }
    }
    None
}

/// The validated pinned context a turn carries: the refs to put in the prompt, and the
/// pinned tables to add to the `sql` mode candidate list.
#[derive(Default)]
pub(crate) struct ResolvedContext {
    pub refs: Vec<crate::agent_prompt::PinnedContextRef>,
    pub tables: Vec<AskTable>,
}

/// The `catalog.namespace.table` parts of a pinned table id.
fn pinned_table(id: &str) -> Option<AskTable> {
    let parts: Vec<&str> = id.split('.').collect();
    if parts.len() != 3 || parts.iter().any(|part| part.is_empty()) {
        return None;
    }
    Some(AskTable {
        catalog: parts[0].to_string(),
        namespace: parts[1].to_string(),
        table: parts[2].to_string(),
    })
}

/// The ids of the pipelines the caller may read, both as `namespace/name` and as `name`.
async fn visible_pipeline_ids(
    state: &Arc<AppState>,
    identity: &crate::auth::Identity,
) -> Vec<String> {
    let Some(resources) = crate::pipelines::resources(state) else {
        return Vec::new();
    };
    let Ok(list) = resources.list().await else {
        return Vec::new();
    };
    let mut ids = Vec::new();
    for resource in list {
        let spec = resource.get("spec").unwrap_or(&Value::Null);
        if !crate::pipelines::visible(identity, spec) {
            continue;
        }
        let Some(name) = resource.pointer("/metadata/name").and_then(Value::as_str) else {
            continue;
        };
        let namespace = resource
            .pointer("/metadata/namespace")
            .and_then(Value::as_str)
            .unwrap_or_default();
        ids.push(format!("{namespace}/{name}"));
        ids.push(name.to_string());
    }
    ids
}

/// The `group/name` ids of the notebooks the caller may read.
async fn visible_notebook_ids(
    state: &Arc<AppState>,
    principal: &crate::auth::Principal,
) -> Vec<String> {
    let response = crate::notebooks::list(
        State(Arc::clone(state)),
        Some(axum::Extension(principal.clone())),
    )
    .await;
    let (status, body) = body_of(response).await;
    if status != StatusCode::OK {
        return Vec::new();
    }
    body.as_array()
        .map(|rows| {
            rows.iter()
                .filter_map(|row| {
                    let group = row.get("group")?.as_str()?;
                    let name = row.get("name")?.as_str()?;
                    Some(format!("{group}/{name}"))
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The names of the volumes the caller may read.
async fn visible_volume_ids(
    state: &Arc<AppState>,
    principal: &crate::auth::Principal,
) -> Vec<String> {
    let response = crate::volumes::list(
        State(Arc::clone(state)),
        Some(axum::Extension(principal.clone())),
    )
    .await;
    let (status, body) = body_of(response).await;
    if status != StatusCode::OK {
        return Vec::new();
    }
    body.as_array()
        .map(|rows| {
            rows.iter()
                .filter(|row| {
                    row.get("verbs")
                        .and_then(Value::as_array)
                        .is_some_and(|verbs| {
                            verbs
                                .iter()
                                .filter_map(Value::as_str)
                                .any(|verb| verb == "read" || verb == "manage")
                        })
                })
                .filter_map(|row| row.get("name")?.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// Validate the caller's read access to every pinned reference and enrich readable tables
/// with their documentation's guide. Unreadable refs are silently dropped: no metadata of an
/// asset the caller cannot read reaches the prompt.
pub(crate) async fn resolve_context(
    state: &Arc<AppState>,
    caller: &Option<axum::Extension<crate::auth::Principal>>,
    refs: &[ContextRef],
) -> ResolvedContext {
    if refs.is_empty() {
        return ResolvedContext::default();
    }
    let principal = caller.as_ref().map(|extension| &extension.0);
    let who = tool_principal(principal, state);
    let needs = |kind: ContextKind| refs.iter().any(|reference| reference.kind == kind);
    let catalogs = if needs(ContextKind::Catalog) {
        crate::catalog::allowed_catalogs(state, principal)
            .await
            .unwrap_or_default()
    } else {
        std::collections::BTreeSet::new()
    };
    let pipeline_ids = if needs(ContextKind::Pipeline) {
        visible_pipeline_ids(state, &who.identity).await
    } else {
        Vec::new()
    };
    let notebook_ids = if needs(ContextKind::Notebook) {
        visible_notebook_ids(state, &who).await
    } else {
        Vec::new()
    };
    let volume_ids = if needs(ContextKind::Volume) {
        visible_volume_ids(state, &who).await
    } else {
        Vec::new()
    };
    let mut resolved = ResolvedContext::default();
    for reference in refs {
        let id = reference.id.trim();
        let label = reference
            .label
            .as_deref()
            .map(str::trim)
            .filter(|label| !label.is_empty())
            .map(str::to_string);
        match reference.kind {
            ContextKind::Catalog => {
                if catalogs.contains(id) {
                    resolved.refs.push(crate::agent_prompt::PinnedContextRef {
                        kind: reference.kind.as_str(),
                        id: id.to_string(),
                        label,
                        guide: None,
                    });
                }
            }
            ContextKind::Table => {
                let Some(table) = pinned_table(id) else {
                    continue;
                };
                let Ok((_catalog, documentation)) = crate::catalog_docs::documentation_for(
                    state,
                    principal,
                    Some(&table.catalog),
                    &table.namespace,
                    &table.table,
                )
                .await
                else {
                    continue;
                };
                resolved.tables.push(table);
                resolved.refs.push(crate::agent_prompt::PinnedContextRef {
                    kind: reference.kind.as_str(),
                    id: id.to_string(),
                    label,
                    guide: documentation.guide,
                });
            }
            ContextKind::Pipeline => {
                if pipeline_ids.iter().any(|known| known == id) {
                    resolved.refs.push(crate::agent_prompt::PinnedContextRef {
                        kind: reference.kind.as_str(),
                        id: id.to_string(),
                        label,
                        guide: None,
                    });
                }
            }
            ContextKind::Notebook => {
                if notebook_ids.iter().any(|known| known == id) {
                    resolved.refs.push(crate::agent_prompt::PinnedContextRef {
                        kind: reference.kind.as_str(),
                        id: id.to_string(),
                        label,
                        guide: None,
                    });
                }
            }
            ContextKind::Volume => {
                if volume_ids.iter().any(|known| known == id) {
                    resolved.refs.push(crate::agent_prompt::PinnedContextRef {
                        kind: reference.kind.as_str(),
                        id: id.to_string(),
                        label,
                        guide: None,
                    });
                }
            }
        }
    }
    resolved
}

/// Two table names are the same table when all three parts are equal.
fn same_table(a: &AskTable, b: &AskTable) -> bool {
    a.catalog == b.catalog && a.namespace == b.namespace && a.table == b.table
}

/// The tables a follow-up may choose from: the previous turn's first, then the new search's
/// matches, without duplicates and at most [`CANDIDATES`]. Without a previous turn the
/// search's answer is used unchanged.
fn follow_up_candidates(previous: Option<&AskPrevious>, found: Vec<AskTable>) -> Vec<AskTable> {
    let Some(previous) = previous else {
        return found;
    };
    let mut merged: Vec<AskTable> = previous
        .tables
        .iter()
        .map(|table| AskTable {
            catalog: table.catalog.clone(),
            namespace: table.namespace.clone(),
            table: table.table.clone(),
        })
        .collect();
    for table in found {
        if !merged.iter().any(|kept| same_table(kept, &table)) {
            merged.push(table);
        }
    }
    merged.truncate(CANDIDATES);
    merged
}

/// Every `catalog.namespace.table` the question names, in order (D1). Trailing punctuation
/// (`?`, `.`, `,`, `!`) is ignored.
fn qualified_names(question: &str) -> Vec<AskTable> {
    let allowed = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-';
    question
        .split_whitespace()
        .filter_map(|word| {
            let word = word.to_lowercase();
            let word = word.trim_end_matches(['?', '.', ',', '!']);
            let parts: Vec<&str> = word.split('.').collect();
            if parts.len() != 3
                || parts
                    .iter()
                    .any(|part| part.is_empty() || !part.chars().all(allowed))
            {
                return None;
            }
            Some(AskTable {
                catalog: parts[0].to_string(),
                namespace: parts[1].to_string(),
                table: parts[2].to_string(),
            })
        })
        .collect()
}

/// D1 names first, then the searched matches; duplicates dropped; at most [`CANDIDATES`].
fn merge_candidates(named: Vec<AskTable>, searched: Vec<AskTable>) -> Vec<AskTable> {
    let mut merged: Vec<AskTable> = Vec::with_capacity(named.len() + searched.len());
    for table in named.into_iter().chain(searched) {
        if !merged.iter().any(|kept| same_table(kept, &table)) {
            merged.push(table);
        }
        if merged.len() == CANDIDATES {
            break;
        }
    }
    merged
}

/// The tables the question matches in `catalogs`, in that order (D2): the every-word search
/// in each, then — when none matched in any — the any-word fallback in each, until
/// [`CANDIDATES`] are collected. A catalog that does not answer is the `502` a failed
/// search answers today.
// The `Err` is the ready-made refusal this returns, as in `Attempt::call`.
#[allow(clippy::result_large_err)]
async fn search_in_catalogs(
    state: &Arc<AppState>,
    caller: &Option<axum::Extension<crate::auth::Principal>>,
    question: &str,
    catalogs: &[String],
) -> Result<Vec<AskTable>, Response> {
    let mut found: Vec<AskTable> = Vec::new();
    // The search refuses `q` over 100 characters; such a question goes to the fallback.
    if every_word_search(question) {
        for catalog in catalogs {
            let response = crate::catalog_search::search(
                State(Arc::clone(state)),
                Query(crate::catalog_search::SearchParams {
                    q: Some(question.to_string()),
                    catalog: Some(catalog.clone()),
                    limit: Some(CANDIDATES - found.len()),
                    tag: None,
                    owner: None,
                    domain: None,
                }),
                caller.clone(),
            )
            .await;
            let (status, body) = body_of(response).await;
            if status != StatusCode::OK {
                let sentence = body
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("the catalog did not answer")
                    .to_string();
                return Err(fail(StatusCode::BAD_GATEWAY, sentence));
            }
            if let Some(matches) = body.get("matches").and_then(Value::as_array) {
                found.extend(matches.iter().filter_map(ask_table));
            }
            if found.len() >= CANDIDATES {
                found.truncate(CANDIDATES);
                return Ok(found);
            }
        }
    }
    if found.is_empty() {
        let words: Vec<String> = question.split_whitespace().map(str::to_lowercase).collect();
        for catalog in catalogs {
            match crate::catalog_search::search_any_word(
                state,
                caller.as_ref().map(|c| &c.0),
                Some(catalog),
                &words,
                CANDIDATES - found.len(),
            )
            .await
            {
                Ok(matches) => found.extend(matches.into_iter().map(|table| AskTable {
                    catalog: table.catalog,
                    namespace: table.namespace,
                    table: table.table,
                })),
                Err(sentence) => return Err(fail(StatusCode::BAD_GATEWAY, sentence)),
            }
            if found.len() >= CANDIDATES {
                found.truncate(CANDIDATES);
                break;
            }
        }
        if !found.is_empty() {
            tracing::info!(
                tables = found.len(),
                "ask: no table had every word; using the best word matches"
            );
        }
    }
    Ok(found)
}

/// Drop the candidates whose documentation is `Value::Null` — the caller may not read that
/// table, so it is not in the prompt — together with their documentation entries.
fn drop_unreadable(candidates: Vec<AskTable>, docs: Vec<Value>) -> (Vec<AskTable>, Vec<Value>) {
    candidates
        .into_iter()
        .zip(docs)
        .filter(|(_, doc)| !doc.is_null())
        .unzip()
}

/// The user message: the previous turn in words when this question refines it, the question,
/// and the candidate tables' documentation. `previous.question` follows the question's own
/// limit, its statement the 8000-character one.
fn user_text_of(
    question: &str,
    previous: Option<&AskPrevious>,
    context: &Value,
    pinned: &str,
) -> String {
    let before = previous
        .map(|previous| {
            format!(
                "The previous question: {}\nIts statement: {}\nThe question below refines it; change that statement unless the question asks for something new.\n\n",
                previous.question, previous.sql
            )
        })
        .unwrap_or_default();
    let pinned = if pinned.is_empty() {
        String::new()
    } else {
        format!("{pinned}\n\n")
    };
    format!(
        "{before}{pinned}The question: {question}\n\nThe tables you may use, with their documentation:\n{context}"
    )
}

/// The model an endpoint object names, trimmed; empty when the object has none.
fn endpoint_model(object: &ModelEndpoint) -> String {
    object.spec.model.trim().to_string()
}

/// The answer when no candidate table is left: no statement, and a sentence saying so.
fn no_table_answer(endpoint: String, model: String, tried: Vec<String>) -> AskAnswer {
    AskAnswer {
        endpoint,
        model,
        tried,
        call_id: None,
        sql: None,
        sentence: NO_TABLE.to_string(),
        tables: Vec::new(),
        explain: "not_run".to_string(),
        error: None,
        mode: "sql".to_string(),
        text: None,
        thinking: None,
        steps: Vec::new(),
        draft_sql: None,
        pending_action: None,
        budget: None,
        action_outcome: None,
        conversation_id: None,
    }
}

/// The draft statement an agent answer carries (D2 of #2436): the last ```` ```sql ````
/// fenced block in its words, trimmed, and only when that block's first keyword is not a
/// read — a query the model merely quoted is not a draft. Nova never checks or runs it.
fn draft_sql_of(text: &str) -> Option<String> {
    let mut last: Option<String> = None;
    let mut block: Option<Vec<&str>> = None;
    for line in text.lines() {
        if let Some(language) = line.trim().strip_prefix("```") {
            if let Some(body) = block.take() {
                last = Some(body.join("\n"));
            } else if language.trim().eq_ignore_ascii_case("sql") {
                block = Some(Vec::new());
            }
            continue;
        }
        if let Some(body) = block.as_mut() {
            body.push(line);
        }
    }
    if let Some(body) = block {
        last = Some(body.join("\n"));
    }
    let statement = last?.trim().to_string();
    let first = statement
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty() && !line.starts_with("--"))?;
    let keyword = first
        .split(|c: char| !c.is_alphanumeric() && c != '_')
        .next()
        .unwrap_or_default()
        .to_ascii_uppercase();
    const READ: [&str; 7] = [
        "SELECT", "WITH", "SHOW", "DESCRIBE", "EXPLAIN", "VALUES", "TABLE",
    ];
    (!READ.contains(&keyword.as_str())).then_some(statement)
}

/// `POST /api/ask` — a question in, checked SQL out.
#[utoipa::path(
    post,
    operation_id = "ask_answer",
    path = "/api/ask",
    tag = "public",
    description = "A question in words, one Trino statement out. A follow-up may name the answered turn it refines in `previous` — that turn's question, statement and tables — so a second message like \"only org domains\" changes the first statement instead of starting over: the previous turn's tables are tried first and each is re-read as the caller, which drops the ones the caller may not read. In `ask` and `agent` mode, `thread` (at most 10 turns, each its question and the answer in words) is the conversation so far and is sent to the model as earlier messages; with a `thread`, `previous` is not used in either tool mode. Nova searches as the caller for at most five tables — a table the question names in full (`catalog.namespace.table`) first, then, in every catalog the caller may browse (the configured layer order, NOVA_CATALOG_LAYERS, then the rest alphabetically, at most ten; the one `catalog` names, when given), the tables whose name contains every word of the question, or, when none does, the tables sharing the most words with it — sends the question and **the documentation of those tables** — description, tags, owner, domain, column names and their descriptions, and the tables' metric definitions (name, description, expression, time column, dimensions) — **and up to five of their verified queries** (question and statement only, never the expected rows) to one `ModelEndpoint` whose purpose list contains `ask` and whose probe found it reachable with JSON output, and answers the statement the model writes. `endpoint` names the one that answers; absent or `auto` is auto mode, which in `ask` and `sql` mode asks the ready endpoint whose eval runs on this catalog passed most often in the last 30 days (three runs at least; ties and endpoints with fewer runs in name order) and in `agent` mode ranks by the newest Agent eval day (`agent_eval_run`: pass share over the six tasks, ties and unscored endpoints in name order), and, when the first fails with no answer, an upstream 5xx or 429, or an answer that is not the JSON shape, once more to the next one — at most two endpoints per question, and a named endpoint never falls back. `tried` names the endpoints asked, in order. `mode` is `ask`, `agent` or `sql`. Absent is `ask` when the endpoint that answers can use tools (its probe found tool calling, and Nova's MCP endpoint is on) and `sql` otherwise. In `ask` mode the model gets the read-only tools and the `stardelt:read` scope only, and it cannot propose a change. In `agent` mode it may also propose a plan (`propose_actions`: 1 to 5 steps, SQL first because anything that can be said in SQL is proposed as SQL, plus tool and operation steps such as `pipeline_start` runs) whose steps may also write documentation, evals and notebooks outside production. A SQL step is in one of three classes: `change` (`INSERT`, `UPDATE`, `DELETE` with `WHERE`, `MERGE`, `CREATE TABLE … AS`), which runs after the person approves; `destructive` (`DROP`, `TRUNCATE`, `DELETE` without `WHERE`, `ALTER … DROP`, `CREATE OR REPLACE` over an existing object), whose card shows the step red and asks the person to type the object's name, which must name its catalog and on a production catalog may be proposed only by an administrator; or `never` (`GRANT`, `REVOKE` and role/access statements), refused with `access is managed on the Catalog resource, not with SQL`, while a statement that cannot be parsed is refused with `this statement cannot be proposed`. In both tool modes, per task at most 16 model calls, 24 tool calls, 3 plans and 10 minutes (the endpoint's `maxModelCalls`, `maxToolCalls`, `maxProposals` and `maxMinutes` may lower them), every tool result cut at 8 000 characters, and the endpoint's `sendRows` decides whether a `sql_read` result reaches the model whole or without its rows, while the endpoint's `sendLogs` decides whether a `pipeline_task_log` result reaches the model whole or without its log text. The answer then carries `text` (the answer in words) and `steps` (the tool calls, with at most 50 rows of a `sql_read` for the panel); `sql` is the last statement it ran, and nothing is `EXPLAIN`-checked because the tools themselves are read-only. The proposal is available in `agent` mode, in every stage: a plan of 1 to 5 steps (SQL steps, `change` or `destructive`, or tool and operation steps such as a `pipeline_start` run), which runs nothing — every step is checked as the caller before it is stored (SQL through `EXPLAIN` and the catalog write check, a pipeline through the caller's pipeline view), stored for 15 minutes and answered as `pendingAction` (`id`, `statement` filled for a one-step SQL plan, `steps`, `reason`, `expiresAt`), for that person to approve or reject once in their own browser session with `/api/ask/actions/{id}/approve` and `/api/ask/actions/{id}/reject`; the turn then ends. Approval runs the steps in order as the caller and stops at the first failure; when the continuation is held in memory, approving sends the steps' results back to the model as an observation and continues the same task with a read-back, updating the same conversation row with a combined answer and `actionOutcome` for the approved plan, while rejecting forgets the continuation and calls no model. An explicit `ask` or `agent` on a model that cannot use tools is a `400`; so is an explicit `ask` or `agent` while Nova's MCP endpoint is off; the answer names `mcpEnabled`. In `sql` mode the model receives table documentation only, never a row or a query result. In `ask` and `agent` mode a `sql_read` result reaches the model with its rows only when an administrator set `sendRows` on that endpoint (off by default), and a `pipeline_task_log` result with its text only when `sendLogs` is on for that endpoint (on by default); otherwise the model gets the columns and the row count, or the log's line count. An eval's expected answer never reaches the model, and a verified query's expected rows only when `sendRows` is on. With `sendAggregates` on, a `sql_read` result of one row and one column reaches the model whole even when `sendRows` is off. The endpoint's URL and key are never sent. The statement is **checked with `EXPLAIN` as the caller and is not run**: `explain` is `passed` or `failed`, and a failed check keeps the SQL in the answer with the engine's sentence in `error` (one correction is asked of the model first). No matching table is a `200` with `sql: null` and a sentence saying so; a model endpoint that is refused, unreachable or does not answer in the JSON shape is a `502`. A spent budget is the `429` the model budget answers (see `/api/admin/model-usage`). The answer carries `budget` (the task limits and usage) on `ask` and `agent` answers, and `actionOutcome` when a continuation kept the approved plan's result. Every answer carries `Cache-Control: no-store`.",
    params(("catalog" = Option<String>, Query, description = "The catalog to search for tables; omitted, every catalog the caller may browse")),
    request_body = AskRequest,
    responses(
        (status = 200, description = "The statement, its sentence, the tables it was written for and the `EXPLAIN` result", body = AskAnswer),
        (status = 400, description = "The question is empty or longer than 2000 characters, the previous turn's question, statement or table list breaks its limit, `endpoint` names a `ModelEndpoint` that cannot answer Ask now, `mode` is neither `ask`, `agent` nor `sql`, or `mode` is `ask` or `agent` and Nova's MCP endpoint is off, or the model cannot use tools", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 429, description = "The person's or their group's model budget is spent", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The catalog, the cluster or the model endpoint did not answer", body = crate::openapi::ErrorResponse),
        (status = 503, description = "No state store, no cluster connection, no HTTP client, or no ready `ask` endpoint", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn ask(
    State(state): State<Arc<AppState>>,
    caller: Option<axum::Extension<crate::auth::Principal>>,
    Query(params): Query<AskQuery>,
    Json(request): Json<AskRequest>,
) -> Response {
    // One JSON answer at the end, as the CLI and the tests read it (D1 of #2418).
    match answer_question(state, caller, params, request, |_| {}, |_| {}).await {
        Ok(body) => answer(body),
        Err(response) => response,
    }
}

/// The answering path both routes share: validation, the endpoints, and the answer. `on_step`
/// hears every tool call of an agent answer the moment its tool returned; `/api/ask` passes
/// a no-op and `/api/ask/stream` sends each one on (D2 of #2418).
// The `Err` is the ready-made refusal this returns, as in `catalog_search::filter_value`.
#[allow(clippy::result_large_err)]
async fn answer_question(
    state: Arc<AppState>,
    caller: Option<axum::Extension<crate::auth::Principal>>,
    params: AskQuery,
    request: AskRequest,
    on_step: impl FnMut(&crate::ask_agent::AskStep) + Send + 'static,
    on_budget: impl FnMut(&crate::ask_agent::TaskBudgetStatus) + Send + 'static,
) -> Result<AskAnswer, Response> {
    answer_question_with_limit(
        state,
        caller,
        params,
        request,
        MAX_QUESTION_CHARS,
        "ui",
        on_step,
        on_budget,
    )
    .await
}

/// [`answer_question`] with the question limit and origin its route allows: 2000 characters
/// and `ui` for Ask, and the goal limit plus the requested origin for an autonomous job.
#[allow(clippy::result_large_err, clippy::too_many_arguments)]
async fn answer_question_with_limit(
    state: Arc<AppState>,
    caller: Option<axum::Extension<crate::auth::Principal>>,
    params: AskQuery,
    request: AskRequest,
    max_question_chars: usize,
    origin: &str,
    on_step: impl FnMut(&crate::ask_agent::AskStep) + Send + 'static,
    on_budget: impl FnMut(&crate::ask_agent::TaskBudgetStatus) + Send + 'static,
) -> Result<AskAnswer, Response> {
    // The sinks are shared because the agent path holds itself shared while it asks the
    // endpoints, and boxed because a question has one callback whatever it reports. The
    // guards never live across an await.
    let step_sink = std::sync::Mutex::new(
        Box::new(on_step) as Box<dyn FnMut(&crate::ask_agent::AskStep) + Send>
    );
    let budget_sink = std::sync::Mutex::new(
        Box::new(on_budget) as Box<dyn FnMut(&crate::ask_agent::TaskBudgetStatus) + Send>
    );
    let on_step: StepSink<'_> = &step_sink;
    let on_budget: BudgetSink<'_> = &budget_sink;
    let question = request.question.trim().to_string();
    if question.is_empty() || question.chars().count() > max_question_chars {
        return refused(
            StatusCode::BAD_REQUEST,
            format!("a question is required: 1 to {max_question_chars} characters"),
        );
    }
    if let Some(refusal) = request.previous.as_ref().and_then(previous_refusal) {
        return refused(StatusCode::BAD_REQUEST, refusal);
    }
    if let Some(refusal) = thread_refusal(&request.thread) {
        return refused(StatusCode::BAD_REQUEST, refusal);
    }
    if let Some(refusal) = context_refusal(&request.context) {
        return refused(StatusCode::BAD_REQUEST, refusal);
    }
    if let Some(refusal) = skills_refusal(&request.skills) {
        return refused(StatusCode::BAD_REQUEST, refusal);
    }
    let Some(pool) = state.db.as_ref() else {
        return refused(
            StatusCode::SERVICE_UNAVAILABLE,
            "Ask needs Nova's database, and this installation has none",
        );
    };
    let Some(kube) = state.kube.clone() else {
        return refused(
            StatusCode::SERVICE_UNAVAILABLE,
            "no model endpoint is connected",
        );
    };
    let objects: Vec<ModelEndpoint> = match crate::model_endpoints::endpoints_api(kube)
        .list(&kube::api::ListParams::default())
        .await
    {
        Ok(list) => list.items,
        Err(e) => {
            tracing::warn!(error = %e, "ask: model endpoint list failed");
            return refused(StatusCode::BAD_GATEWAY, "the cluster did not answer");
        }
    };
    let ready = ready_ask_endpoints(&objects);
    if ready.is_empty() {
        return refused(StatusCode::SERVICE_UNAVAILABLE, NO_ENDPOINT);
    }
    // Auto mode ranks the ready endpoints by this catalog's evals; a named endpoint is
    // taken as asked and refused when it cannot answer (D1).
    let catalog = params
        .catalog
        .clone()
        .unwrap_or_else(|| state.warehouse_name.clone());
    let agent_ranked = request.mode.as_deref() == Some("agent");
    let shares = match if agent_ranked {
        agent_eval_shares(pool).await
    } else {
        eval_shares(pool, &catalog).await
    } {
        Ok(shares) => shares,
        Err(e) => {
            // Without the eval history auto is today's behaviour, name order.
            tracing::warn!(error = %e, "ask: the eval shares were not read");
            std::collections::HashMap::new()
        }
    };
    let endpoints = match choose_endpoints(ready, request.endpoint.as_deref(), &shares) {
        Ok(endpoints) => endpoints,
        Err(response) => return Err(response),
    };
    let Some((first_name, first_object)) = endpoints.first() else {
        return refused(StatusCode::SERVICE_UNAVAILABLE, NO_ENDPOINT);
    };
    // Owned, so the endpoint list can be filtered below without holding the borrow.
    let (first_name, first_object) = (first_name.clone(), first_object.clone());
    // The same group is checked against the quota and written to the row, so spend and
    // limit agree.
    let who = crate::auth::caller_identity(&state.dev_user, caller.as_ref().map(|c| &c.0));
    let sub = who.sub.clone();
    let group = who.groups.first().cloned();

    // D2: a question that names a conversation must name one of the caller's own, checked
    // before any model call. Another person's id and a missing one get the same 404.
    if let Some(conversation) = request.conversation {
        let found = sqlx::query_scalar::<_, i64>(
            "SELECT 1::bigint FROM ask_conversation WHERE sub = $1 AND conversation_id = $2 LIMIT 1",
        )
        .bind(&sub)
        .bind(conversation)
        .fetch_optional(pool)
        .await;
        match found {
            Ok(Some(_)) => {}
            Ok(None) => return refused(StatusCode::NOT_FOUND, "no such conversation"),
            Err(e) => {
                tracing::warn!(error = %e, "ask: the conversation was not read");
                return refused(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "the conversation was not read",
                );
            }
        }
    }

    // D1: `ask` (the read-only tools) is the default when the endpoint that answers can use
    // tools; `sql` otherwise (#2874). Without Nova's MCP endpoint there are no tools to run,
    // so the model cannot use them here.
    let policy = crate::agent_tools::load_policy(Some(pool)).await;
    let mcp_tools = state.mcp.as_ref().map(|_| crate::mcp::tools_for(&policy));
    let mcp_off = mcp_tools.is_none();
    let can_use_tools =
        !mcp_off && crate::model_endpoints::row(&first_object).tool_calling == Some(true);
    let mode = match ask_mode(request.mode.as_deref(), can_use_tools, mcp_off) {
        Ok(mode) => mode,
        Err(message) => return refused(StatusCode::BAD_REQUEST, message),
    };
    // #2879: Agent mode is the administrator's to give, twice over — to the caller's groups,
    // and to the model endpoint that would answer.
    let endpoints = if mode == AskMode::Agent {
        if !state.may_use_agent(caller.as_ref().map(|caller| &caller.0.identity)) {
            return refused(StatusCode::FORBIDDEN, AGENT_GROUPS_REFUSAL);
        }
        match agent_endpoints(
            endpoints,
            requested_endpoint(request.endpoint.as_deref()).is_some(),
        ) {
            Ok(endpoints) => endpoints,
            Err(response) => return Err(response),
        }
    } else {
        endpoints
    };
    let resolved = resolve_context(&state, &caller, &request.context).await;
    let pinned = crate::agent_prompt::pinned_context_section(&resolved.refs);
    let available = match crate::agent_skills::list_visible(pool, &who).await {
        Ok(skills) => skills,
        Err(e) => {
            tracing::warn!(error = %e, "ask: the visible skills were not read");
            Vec::new()
        }
    };
    let available_skills = crate::agent_skills::available_skills_section(&available);
    let selected = match crate::agent_skills::select_visible(pool, &who, &request.skills).await {
        Ok(skills) => skills,
        Err(e) => {
            tracing::warn!(error = %e, "ask: the selected skills were not read");
            Vec::new()
        }
    };
    let skill_instructions = crate::agent_skills::skill_instructions_section(&selected);
    if matches!(mode, AskMode::Ask | AskMode::Agent) {
        let tools = mcp_tools.expect("checked by can_use_tools");
        return agent_ask(AgentAsk {
            state: &state,
            principal: caller.as_ref().map(|caller| &caller.0),
            pool,
            question: &question,
            origin,
            previous: request.previous.as_ref(),
            thread: &request.thread,
            pinned_context: &pinned,
            skill_instructions: &skill_instructions,
            available_skills: &available_skills,
            endpoints: &endpoints,
            mcp_tools: &tools,
            mode,
            sub: &sub,
            group: group.as_deref(),
            conversation: request.conversation,
            on_step,
            on_budget,
        })
        .await;
    }

    // D1: a table the question names in full is a candidate first, whatever the search says.
    let named = qualified_names(&question);
    // D2: without `?catalog=` every catalog the caller may browse is searched, in
    // `list_catalogs` order; with it, that catalog only, as before.
    let catalogs: Vec<String> = match params.catalog.clone() {
        Some(catalog) => vec![catalog],
        None => {
            let response =
                crate::catalog::list_catalogs(State(Arc::clone(&state)), caller.clone()).await;
            let (status, body) = body_of(response).await;
            if status != StatusCode::OK {
                let sentence = body
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("the catalog did not answer")
                    .to_string();
                return refused(StatusCode::BAD_GATEWAY, sentence);
            }
            body.get("catalogs")
                .and_then(Value::as_array)
                .map(|catalogs| {
                    catalogs
                        .iter()
                        .filter_map(|catalog| catalog.get("name")?.as_str().map(str::to_string))
                        .take(MAX_CATALOGS)
                        .collect()
                })
                .unwrap_or_default()
        }
    };
    let searched = match search_in_catalogs(&state, &caller, &question, &catalogs).await {
        Ok(searched) => searched,
        Err(response) => return Err(response),
    };
    // A follow-up keeps the previous turn's tables first, so a question that names no table
    // still has the statement it refines.
    let mut candidates = merge_candidates(
        resolved.tables.clone(),
        follow_up_candidates(request.previous.as_ref(), merge_candidates(named, searched)),
    );
    if candidates.is_empty() {
        let mut body = no_table_answer(
            first_name.clone(),
            endpoint_model(&first_object),
            vec![first_name.clone()],
        );
        body.conversation_id =
            record_conversation(pool, &sub, &question, request.conversation, &body).await;
        return Ok(body);
    }

    let mut docs = Vec::with_capacity(candidates.len());
    for table in &candidates {
        let response = crate::catalog_docs::read(
            State(Arc::clone(&state)),
            Path((table.namespace.clone(), table.table.clone())),
            Query(crate::catalog::CatalogParam {
                catalog: Some(table.catalog.clone()),
            }),
            caller.clone(),
        )
        .await;
        let (status, body) = body_of(response).await;
        docs.push(if status == StatusCode::OK {
            body
        } else {
            Value::Null
        });
    }
    // A table the caller may not read is not in the prompt, and not in the answer: sending
    // its name back would name a table the person learned nothing about.
    let readable = drop_unreadable(candidates, docs);
    candidates = readable.0;
    docs = readable.1;
    if candidates.is_empty() {
        let mut body = no_table_answer(
            first_name.clone(),
            endpoint_model(&first_object),
            vec![first_name.clone()],
        );
        body.conversation_id =
            record_conversation(pool, &sub, &question, request.conversation, &body).await;
        return Ok(body);
    }

    let mut verified = Vec::with_capacity(candidates.len());
    for table in &candidates {
        let response = crate::verified_queries::list(
            State(Arc::clone(&state)),
            Path((table.namespace.clone(), table.table.clone())),
            Query(crate::catalog::CatalogParam {
                catalog: Some(table.catalog.clone()),
            }),
            caller.clone(),
        )
        .await;
        let (status, body) = body_of(response).await;
        verified.push(if status == StatusCode::OK {
            body
        } else {
            Value::Null
        });
    }

    let mut metrics = Vec::with_capacity(candidates.len());
    for table in &candidates {
        let rows = crate::metric_definitions::list_rows(
            pool,
            &table.catalog,
            &table.namespace,
            &table.table,
        )
        .await
        .unwrap_or_default();
        metrics.push(rows);
    }

    let context = context_of(&candidates, &docs, &verified, &metrics);
    let turn_context = [pinned.as_str(), skill_instructions.as_str()]
        .into_iter()
        .filter(|section| !section.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n");
    let user_text = user_text_of(
        &question,
        request.previous.as_ref(),
        &context,
        &turn_context,
    );
    let messages = json!([
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": user_text},
    ]);

    let Some(client) = crate::model_probe::http_client() else {
        return refused(StatusCode::SERVICE_UNAVAILABLE, NO_ENDPOINT);
    };
    let asking = Asking {
        state: &state,
        principal: caller.as_ref().map(|caller| &caller.0),
        pool,
        client: &client,
        user_text: &user_text,
        messages: &messages,
        sub: &sub,
        group: group.as_deref(),
    };
    let (answered, tried) = match ask_ranked(&endpoints, |index| {
        asking.one(&endpoints[index].0, &endpoints[index].1)
    })
    .await
    {
        Ok(answer) => answer,
        Err(response) => return Err(response),
    };
    let mut body = AskAnswer {
        endpoint: answered.endpoint,
        model: answered.model,
        tried,
        call_id: answered.call_id,
        sql: answered.sql,
        sentence: answered.sentence,
        tables: candidates,
        explain: answered.explain,
        error: answered.error,
        mode: answered.mode.to_string(),
        text: answered.text,
        // D3: the thinking is part of the live answer only; `record_conversation` keeps
        // the answer's fields it has named and never this one.
        thinking: answered.thinking,
        steps: answered.steps,
        draft_sql: None,
        pending_action: None,
        budget: None,
        action_outcome: None,
        conversation_id: None,
    };
    body.conversation_id =
        record_conversation(pool, &sub, &question, request.conversation, &body).await;
    Ok(body)
}

/// Writes a run's `step` and `budget` events to `agent_job_event` in arrival order, and to
/// the live SSE response when one is attached.
#[derive(Clone)]
struct EventWriter {
    tx: tokio::sync::mpsc::UnboundedSender<WriteCmd>,
}

enum WriteCmd {
    Event { kind: &'static str, data: Value },
    Flush(tokio::sync::oneshot::Sender<()>),
}

impl EventWriter {
    fn start(
        pool: sqlx::PgPool,
        id: String,
        sse: Option<tokio::sync::mpsc::Sender<Event>>,
    ) -> Self {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<WriteCmd>();
        tokio::spawn(async move {
            while let Some(cmd) = rx.recv().await {
                match cmd {
                    WriteCmd::Event { kind, data } => {
                        let result = if kind == "step" {
                            crate::agent_jobs::record_step(&pool, &id, data.clone()).await
                        } else {
                            crate::agent_jobs::record_budget(&pool, &id, data.clone()).await
                        };
                        match result {
                            Ok(true) => {
                                if let Some(tx) = &sse {
                                    let stored = crate::agent_jobs::StoredEvent {
                                        event: kind.to_string(),
                                        data,
                                    };
                                    if let Ok(event) = stored.to_sse() {
                                        let _ = tx.send(event).await;
                                    }
                                }
                            }
                            Ok(false) => crate::agent_jobs::live_abort(&id),
                            Err(e) => {
                                tracing::warn!(error = %e, "ask: the run event was not stored");
                            }
                        }
                    }
                    WriteCmd::Flush(done) => {
                        let _ = done.send(());
                    }
                }
            }
        });
        Self { tx }
    }

    fn step(&self, data: Value) {
        let _ = self.tx.send(WriteCmd::Event { kind: "step", data });
    }

    fn budget(&self, data: Value) {
        let _ = self.tx.send(WriteCmd::Event {
            kind: "budget",
            data,
        });
    }

    /// Waits until every event sent so far is stored.
    async fn flush(&self) {
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        if self.tx.send(WriteCmd::Flush(done_tx)).is_ok() {
            let _ = done_rx.await;
        }
    }
}

async fn fail_job(
    pool: &sqlx::PgPool,
    id: &str,
    writer: &EventWriter,
    payload: Value,
) -> Option<crate::agent_jobs::StoredEvent> {
    writer.flush().await;
    match crate::agent_jobs::complete_failed(pool, id, payload).await {
        Ok(stored) => stored,
        Err(e) => {
            tracing::warn!(error = %e, "ask: the failed run was not stored");
            None
        }
    }
}

/// Spawns the continuation of an approved task: a normal Agent run that carries the task's
/// budget, usage, messages, steps and tables, sends the observation to the model, and updates
/// the approved plan's conversation row with the follow-up answer.
pub(crate) async fn spawn_continuation(
    state: &Arc<AppState>,
    continuation: PendingContinuation,
    principal: Option<crate::auth::Principal>,
    action: crate::agent_actions::PendingAction,
    action_answer: crate::agent_actions::ActionAnswer,
    observation: String,
) {
    let Some(pool) = state.db.as_ref() else {
        tracing::warn!("ask: the continuation run was not started");
        return;
    };
    let job = match crate::agent_jobs::register_continuation(
        pool,
        &continuation.sub,
        &continuation.question,
        Some(continuation.mode.as_str().to_string()),
        Some(continuation.endpoint.clone()),
        continuation.conversation,
        &continuation.origin,
    )
    .await
    {
        Ok(job) => job,
        Err(e) => {
            tracing::warn!(error = %e, "ask: the continuation run was not started");
            return;
        }
    };
    let pool = pool.clone();
    let id = job.id.clone();
    let state = Arc::clone(state);
    let started_at = std::time::Instant::now()
        .checked_sub(std::time::Duration::from_secs(continuation.elapsed_seconds))
        .unwrap_or_else(std::time::Instant::now);
    let tracked = id.clone();
    crate::agent_jobs::spawn_tracked(&id, None, async move {
        let job_id = tracked;
        let _guard = crate::agent_jobs::LiveGuard::new(pool.clone(), job_id.clone());
        let writer = EventWriter::start(pool.clone(), job_id.clone(), None);
        let endpoint_name = continuation.endpoint.clone();
        let not_ready = || {
            json!({
                "error": format!("the model endpoint {endpoint_name} is not ready to continue the task"),
                "status": 503,
            })
        };
        if continuation.mode == AskMode::Agent
            && !state.may_use_agent(principal.as_ref().map(|caller| &caller.identity))
        {
            fail_job(
                &pool,
                &job_id,
                &writer,
                json!({
                    "error": AGENT_GROUPS_REFUSAL,
                    "status": 403,
                }),
            )
            .await;
            return;
        }
        let Some(client) = crate::model_probe::http_client() else {
            fail_job(&pool, &job_id, &writer, not_ready()).await;
            return;
        };
        let object = match state.kube.clone() {
            Some(kube) => match crate::model_endpoints::endpoints_api(kube)
                .get(&endpoint_name)
                .await
            {
                Ok(object) => Some(object),
                Err(kube::Error::Api(e)) if e.code == 404 => None,
                Err(e) => {
                    tracing::warn!(error = %e, "ask: the continuation endpoint was not read");
                    None
                }
            },
            None => None,
        };
        let Some(object) = object.filter(|object| {
            let row = crate::model_endpoints::row(object);
            row.purposes.iter().any(|purpose| purpose == "ask")
                && row.reachable == Some(true)
                && row.json_output == Some(true)
                && row.tool_calling == Some(true)
        }) else {
            fail_job(&pool, &job_id, &writer, not_ready()).await;
            return;
        };
        if continuation.mode == AskMode::Agent && !object.spec.agent_writes {
            fail_job(
                &pool,
                &job_id,
                &writer,
                json!({
                    "error": AGENT_WRITES_REFUSAL,
                    "status": 403,
                }),
            )
            .await;
            return;
        }
        if state.mcp.is_none() {
            fail_job(&pool, &job_id, &writer, not_ready()).await;
            return;
        }
        let deadline = std::time::Duration::from_secs(continuation.budget.max_minutes as u64 * 60);
        if continuation.usage.model_calls >= continuation.budget.max_model_calls
            || started_at.elapsed() >= deadline
        {
            fail_job(
                &pool,
                &job_id,
                &writer,
                json!({
                    "error": "the task budget is spent; the approved plan ran, but Nova could not read it back",
                    "status": 429,
                }),
            )
            .await;
            return;
        }
        let policy = crate::agent_tools::load_policy(Some(&pool)).await;
        let mcp_tools = crate::mcp::tools_for(&policy);
        let (offered, writes) = capabilities(continuation.mode, state.stage_kind, &mcp_tools);
        let mut messages = continuation.messages.clone();
        let who = crate::auth::caller_identity(&state.dev_user, principal.as_ref());
        let available_skills = crate::agent_skills::list_visible(&pool, &who)
            .await
            .map(|skills| crate::agent_skills::available_skills_section(&skills))
            .unwrap_or_default();
        let system_prompt = agent_system_prompt_for_skills(&mcp_tools, &available_skills);
        match messages.first_mut() {
            Some(first) if first.get("role").and_then(Value::as_str) == Some("system") => {
                first["content"] = json!(system_prompt);
            }
            _ => messages.insert(0, json!({"role": "system", "content": system_prompt})),
        }
        messages.push(json!({"role": "user", "content": observation}));
        let messages_value = Value::Array(messages);
        let step_writer = writer.clone();
        let step_sink = std::sync::Mutex::new(Box::new(move |step: &crate::ask_agent::AskStep| {
            let data = serde_json::to_value(step).unwrap_or(Value::Null);
            step_writer.step(data);
        })
            as Box<dyn FnMut(&crate::ask_agent::AskStep) + Send + 'static>);
        let budget_writer = writer.clone();
        let budget_sink = std::sync::Mutex::new(Box::new(
            move |status: &crate::ask_agent::TaskBudgetStatus| {
                let data = serde_json::to_value(status).unwrap_or(Value::Null);
                budget_writer.budget(data);
            },
        )
            as Box<dyn FnMut(&crate::ask_agent::TaskBudgetStatus) + Send + 'static>);
        let on_step: StepSink<'_> = &step_sink;
        let on_budget: BudgetSink<'_> = &budget_sink;
        let asking = AgentCall {
            state: &state,
            principal: principal.as_ref(),
            pool: &pool,
            client: &client,
            sub: &continuation.sub,
            group: continuation.group.as_deref(),
            messages: &messages_value,
            offered: &offered,
            writes,
            mode: continuation.mode,
            prompt: &continuation.question,
            on_step,
            on_budget,
        };
        let result = asking
            .execute(
                &endpoint_name,
                &object,
                continuation.budget.clone(),
                continuation.usage.clone(),
                started_at,
            )
            .await;
        let (outcome, call_id, thinking) = match result {
            Ok(value) => value,
            Err(call) => {
                let (status, body) = body_of(call.response).await;
                let sentence = body
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("the continuation did not answer")
                    .to_string();
                fail_job(
                    &pool,
                    &job_id,
                    &writer,
                    json!({
                        "error": sentence,
                        "status": status.as_u16(),
                    }),
                )
                .await;
                return;
            }
        };
        let crate::ask_agent::AgentOutcome {
            text,
            steps: new_steps,
            last_sql: new_last_sql,
            pending: new_pending,
            budget: final_budget,
            messages: outcome_messages,
        } = outcome;
        let sentence = text
            .as_deref()
            .and_then(|text| text.lines().find(|line| !line.trim().is_empty()))
            .map(|line| line.trim().to_string())
            .unwrap_or_else(|| "the model answered without words".to_string());
        let draft_sql = text.as_deref().and_then(draft_sql_of);
        let mut steps = continuation.steps.clone();
        steps.extend(new_steps);
        let sql = new_last_sql.or(continuation.last_sql.clone());
        let pending_action = new_pending.clone().or_else(|| Some(action.clone()));
        let next_pending_id = new_pending.as_ref().map(|pending| pending.id.clone());
        let action_outcome = if new_pending.is_some() {
            None
        } else {
            Some(action_answer.clone())
        };
        let mut body = AskAnswer {
            endpoint: continuation.endpoint.clone(),
            model: endpoint_model(&object),
            tried: vec![continuation.endpoint.clone()],
            call_id,
            sql,
            sentence,
            tables: continuation.tables.clone(),
            explain: "not_run".to_string(),
            error: None,
            mode: continuation.mode.as_str().to_string(),
            text,
            thinking,
            steps,
            draft_sql,
            pending_action,
            budget: Some(final_budget.clone()),
            action_outcome,
            conversation_id: None,
        };
        let updated = update_continuation_turn(&pool, &continuation.sub, &action.id, &body).await;
        body.conversation_id = match updated {
            Ok(Some(id)) => Some(id),
            Ok(None) => {
                record_conversation(
                    &pool,
                    &continuation.sub,
                    &continuation.question,
                    None,
                    &body,
                )
                .await
            }
            Err(_) => None,
        };
        if let Some(pending) = new_pending {
            let key = pending.id.clone();
            let next = PendingContinuation {
                sub: continuation.sub.clone(),
                group: continuation.group.clone(),
                question: continuation.question.clone(),
                conversation: body.conversation_id,
                mode: continuation.mode,
                origin: continuation.origin.clone(),
                endpoint: continuation.endpoint.clone(),
                messages: outcome_messages,
                steps: body.steps.clone(),
                tables: body.tables.clone(),
                last_sql: body.sql.clone(),
                usage: final_budget.used.clone(),
                budget: final_budget.limits.clone(),
                elapsed_seconds: started_at.elapsed().as_secs(),
                pending,
                send_rows: continuation.send_rows,
                send_aggregates: continuation.send_aggregates,
                send_logs: continuation.send_logs,
            };
            if let Err(e) = remember_continuation(&pool, &key, &next).await {
                tracing::warn!(error = %e, "ask: the continuation was not remembered");
                fail_job(
                    &pool,
                    &job_id,
                    &writer,
                    json!({
                        "error": "the Agent plan was not stored; ask again",
                        "status": 500,
                    }),
                )
                .await;
                return;
            }
        }
        writer.flush().await;
        let payload = serde_json::to_value(&body).unwrap_or(Value::Null);
        if let Err(e) = crate::agent_jobs::complete_answered_with_pending(
            &pool,
            &job_id,
            body.conversation_id,
            payload,
            next_pending_id.as_deref(),
        )
        .await
        {
            tracing::warn!(error = %e, "ask: the answered continuation was not stored");
        }
    });
}

/// The longest goal a `POST /api/ask/jobs` request may carry.
const MAX_JOB_GOAL_CHARS: usize = MAX_QUESTION_CHARS;

/// `POST /api/ask/jobs` body: one autonomous Agent job in propose-only `agent` mode.
#[derive(Deserialize, utoipa::ToSchema)]
pub(crate) struct AskJobRequest {
    /// The goal the Agent works toward, 1 to 2000 characters after trimming.
    pub goal: String,
    /// Assets the person pinned to the job (`@` in the composer), at most 10. Each is checked
    /// for the caller's read access before it reaches a prompt.
    #[serde(default)]
    pub context: Vec<ContextRef>,
    /// Agent Skills selected for this job, at most 5, each an id or a slug. Only skills
    /// visible to the caller are loaded.
    #[serde(default)]
    pub skills: Vec<String>,
    /// The `ModelEndpoint` that answers; absent or `auto` uses auto mode.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Where the job came from: `autonomous` (the default) or `mcp`. Caller-declared attribution, not verified by Nova.
    #[serde(default)]
    pub origin: Option<String>,
}

/// `POST /api/ask/jobs` — start one durable, propose-only Agent job in the background.
#[utoipa::path(
    post,
    operation_id = "ask_jobs_create",
    path = "/api/ask/jobs",
    tag = "public",
    description = "Starts one durable autonomous Agent job in propose-only `agent` mode and answers `202 Accepted` immediately with its `AskRunSummary` (`id`, `state: \"running\"`, `origin`, `executor`, `startedAt`). The job runs the same Ask/Agent loop as `/api/ask/stream` in a background task, records its `step` and `budget` events in `agent_job_event` with the same heartbeat lease and abort handle, and never auto-approves a write: any plan from `propose_actions` is a normal pending `agent_action` linked to the job's `pendingAction` for a person to review in Nova. `goal` is 1 to 2000 characters after trimming. `endpoint` names the `ModelEndpoint` that answers; absent or `auto` uses auto mode. `origin` is `autonomous` (the default) or `mcp`; any other value is a `400`. `origin` is caller-declared (advisory) attribution, not verified by Nova. The caller must be allowed Agent mode (the same groups and endpoint rules as `/api/ask/stream`), and at most three running Agent questions per person apply: a fourth is a `429` `three Agent questions are already running; wait for one to finish`. Every answer carries `Cache-Control: no-store`.",
    request_body = AskJobRequest,
    responses(
        (status = 202, description = "The job was registered and is running in the background", body = crate::agent_jobs::AskRunSummary),
        (status = 400, description = "`goal` is empty or longer than 2000 characters, `origin` is not `autonomous` or `mcp`, the named endpoint cannot answer Ask now, the model cannot use tools, or Nova's MCP endpoint is off", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 403, description = "The caller or the named endpoint is not allowed Agent mode", body = crate::openapi::ErrorResponse),
        (status = 429, description = "The caller already has three running Agent questions", body = crate::openapi::ErrorResponse),
        (status = 500, description = "The Agent job was not started", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The cluster did not answer the ModelEndpoint list", body = crate::openapi::ErrorResponse),
        (status = 503, description = "No state store, or no model endpoint is connected", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn ask_jobs_create(
    State(state): State<Arc<AppState>>,
    caller: Option<axum::Extension<crate::auth::Principal>>,
    Json(request): Json<AskJobRequest>,
) -> Response {
    let goal = request.goal.trim().to_string();
    if goal.is_empty() || goal.chars().count() > MAX_JOB_GOAL_CHARS {
        return fail(
            StatusCode::BAD_REQUEST,
            format!("a goal is required: 1 to {MAX_JOB_GOAL_CHARS} characters"),
        );
    }
    if let Some(refusal) = context_refusal(&request.context) {
        return fail(StatusCode::BAD_REQUEST, refusal);
    }
    if let Some(refusal) = skills_refusal(&request.skills) {
        return fail(StatusCode::BAD_REQUEST, refusal);
    }
    let origin = match request.origin.as_deref().unwrap_or("autonomous") {
        "autonomous" => "autonomous",
        "mcp" => "mcp",
        _ => return fail(StatusCode::BAD_REQUEST, "origin must be autonomous or mcp"),
    };
    let Some(pool) = state.db.as_ref() else {
        return fail(
            StatusCode::SERVICE_UNAVAILABLE,
            "Ask needs Nova's database, and this installation has none",
        );
    };
    if !state.may_use_agent(caller.as_ref().map(|caller| &caller.0.identity)) {
        return fail(StatusCode::FORBIDDEN, AGENT_GROUPS_REFUSAL);
    }
    if let Err(response) = job_agent_endpoints(&state, pool, request.endpoint.as_deref()).await {
        return response;
    }
    let sub = caller_sub(&state, caller.as_ref());
    let job = match crate::agent_jobs::register_with_origin(
        pool,
        &sub,
        &goal,
        Some(AskMode::Agent.as_str().to_string()),
        request.endpoint.clone(),
        None,
        origin,
    )
    .await
    {
        Ok(job) => job,
        Err(crate::agent_jobs::RegisterError::LimitReached) => {
            return fail(
                StatusCode::TOO_MANY_REQUESTS,
                crate::agent_jobs::LIMIT_REFUSAL,
            );
        }
        Err(crate::agent_jobs::RegisterError::Db(e)) => {
            tracing::warn!(error = %e, "ask: the autonomous job was not registered");
            return fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the Agent job was not started",
            );
        }
    };
    let summary = crate::agent_jobs::running_summary(&job, &goal, origin);
    let pool = pool.clone();
    let task_state = Arc::clone(&state);
    let task_id = job.id.clone();
    let endpoint = request.endpoint;
    let context = request.context;
    let skills = request.skills;
    crate::agent_jobs::spawn_tracked(&job.id, None, async move {
        let _guard = crate::agent_jobs::LiveGuard::new(pool.clone(), task_id.clone());
        let writer = EventWriter::start(pool.clone(), task_id.clone(), None);
        let step_writer = writer.clone();
        let report_step = move |step: &crate::ask_agent::AskStep| {
            let data = serde_json::to_value(step).unwrap_or(Value::Null);
            step_writer.step(data);
        };
        let budget_writer = writer.clone();
        let report_budget = move |status: &crate::ask_agent::TaskBudgetStatus| {
            let data = serde_json::to_value(status).unwrap_or(Value::Null);
            budget_writer.budget(data);
        };
        let ask_request = AskRequest {
            question: goal,
            context,
            skills,
            previous: None,
            thread: Vec::new(),
            endpoint,
            mode: Some(AskMode::Agent.as_str().to_string()),
            conversation: None,
        };
        match answer_question_with_limit(
            task_state,
            caller,
            AskQuery::default(),
            ask_request,
            MAX_JOB_GOAL_CHARS,
            origin,
            report_step,
            report_budget,
        )
        .await
        {
            Ok(body) => {
                writer.flush().await;
                let payload = serde_json::to_value(&body).unwrap_or(Value::Null);
                let pending = body.pending_action.as_ref().map(|p| p.id.as_str());
                if let Err(e) = crate::agent_jobs::complete_answered_with_pending(
                    &pool,
                    &task_id,
                    body.conversation_id,
                    payload,
                    pending,
                )
                .await
                {
                    tracing::warn!(error = %e, "ask: the autonomous job answer was not stored");
                }
            }
            Err(response) => {
                let (status, body) = body_of(response).await;
                let sentence = body
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("the goal was not answered")
                    .to_string();
                let payload = json!({
                    "error": sentence,
                    "status": status.as_u16(),
                });
                fail_job(&pool, &task_id, &writer, payload).await;
            }
        }
    });
    no_store((StatusCode::ACCEPTED, Json(summary)).into_response())
}

/// The same question as `/api/ask`, answered as it happens (D1 of stardelt/stardelt#2418):
/// the body is `/api/ask`'s, and the answer is `text/event-stream`:
///
/// - `run`, the first event: `{"id": "...", "conversation": <request.conversation or null>,
///   "startedAt": "<RFC3339 UTC seconds>"}`;
/// - `step`, one `AskStep` as JSON, sent the moment the tool returned;
/// - `answer`, the final `AskAnswer`, exactly what `/api/ask` would answer;
/// - `error`, `{"error": "<sentence>", "status": <code>}`, in place of an `answer`.
///
/// A keep-alive comment goes out every 15 s, so a minute-long agent question does not look
/// like a connection that died.
#[utoipa::path(
    post,
    operation_id = "ask_stream",
    path = "/api/ask/stream",
    tag = "public",
    description = "The same question as `/api/ask`, with the same body and the same answer, as a `text/event-stream`: one `step` event — one `AskStep`, exactly as the answer's `steps` carries it — the moment a tool call of an agent answer returned; `budget` events carrying one `TaskBudgetStatus` as the task starts and after every model call, tool call and proposal (the task budget is 16 model calls, 24 tool calls, 3 plans and 10 minutes — the endpoint's `maxModelCalls`, `maxToolCalls`, `maxProposals` and `maxMinutes` lower them; approval continues the same task with a read-back and the same budget); then one `answer` event with the `AskAnswer` that `/api/ask` would answer; or one `error` event, `{\"error\": \"<sentence>\", \"status\": <code>}`, in place of the `answer` when the question is refused or the model does not answer (the status is the one `/api/ask` would answer with). The first event is `run`, `{\"id\": \"...\", \"conversation\": <request.conversation or null>, \"startedAt\": \"<RFC3339 UTC seconds>\"}`. A person may have at most three running Agent questions at once: a fourth answers `429` `{\"error\":\"three Agent questions are already running; wait for one to finish\"}` without opening a stream. In `agent` mode the plan is SQL-first (anything that can be said in SQL is proposed as SQL): a SQL step is `change` (`INSERT`, `UPDATE`, `DELETE` with `WHERE`, `MERGE`, `CREATE TABLE … AS`), `destructive` (`DROP`, `TRUNCATE`, `DELETE` without `WHERE`, `ALTER … DROP`, `CREATE OR REPLACE` over an existing object; the card shows it red and the person must type the object's name; it must name its catalog and on a production catalog only an administrator may propose it) or `never` (`GRANT`, `REVOKE` and role/access statements, refused with `access is managed on the Catalog resource, not with SQL`; a statement that cannot be parsed is refused with `this statement cannot be proposed`). A keep-alive comment every 15 s. Every answer carries `Cache-Control: no-store`, and the rules of `/api/ask` — metadata only, the endpoint's URL and key never leaving the call — hold unchanged.",
    params(("catalog" = Option<String>, Query, description = "The catalog to search for tables; omitted, every catalog the caller may browse")),
    request_body = AskRequest,
    responses(
        (status = 200, description = "One `run` event, `step` events as the tools return, then one `answer` event or one `error` event", body = String, content_type = "text/event-stream"),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 429, description = "The caller already has three running Agent questions", body = crate::openapi::ErrorResponse),
        (status = 500, description = "The Agent run was not started", body = crate::openapi::ErrorResponse),
        (status = 503, description = "No state store", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn ask_stream(
    State(state): State<Arc<AppState>>,
    caller: Option<axum::Extension<crate::auth::Principal>>,
    Query(params): Query<AskQuery>,
    Json(request): Json<AskRequest>,
) -> Response {
    let sub = caller_sub(&state, caller.as_ref());
    let Some(pool) = state.db.as_ref() else {
        return fail(
            StatusCode::SERVICE_UNAVAILABLE,
            "Ask needs Nova's database, and this installation has none",
        );
    };
    let job = match crate::agent_jobs::register(
        pool,
        &sub,
        request.question.trim(),
        request.mode.clone(),
        request.endpoint.clone(),
        request.conversation,
    )
    .await
    {
        Ok(job) => job,
        Err(crate::agent_jobs::RegisterError::LimitReached) => {
            return fail(
                StatusCode::TOO_MANY_REQUESTS,
                crate::agent_jobs::LIMIT_REFUSAL,
            );
        }
        Err(crate::agent_jobs::RegisterError::Db(e)) => {
            tracing::warn!(error = %e, "ask: the run was not registered");
            return fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the Agent run was not started",
            );
        }
    };
    let pool = pool.clone();
    stream_run(pool, job, move |report| -> AnswerFuture {
        let RunReporter { on_step, on_budget } = report;
        Box::pin(async move {
            answer_question(state, caller, params, request, on_step, on_budget).await
        })
    })
}

/// The reporters `stream_run` hands to the answering path.
pub(crate) struct RunReporter {
    pub(crate) on_step: Box<dyn FnMut(&crate::ask_agent::AskStep) + Send + 'static>,
    pub(crate) on_budget: Box<dyn FnMut(&crate::ask_agent::TaskBudgetStatus) + Send + 'static>,
}
/// The answering future `stream_run` drives.
pub(crate) type AnswerFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<AskAnswer, Response>> + Send>>;

/// Streams one registered job: the `run` event first, then every `step`/`budget` event as it
/// is recorded and the terminal event. An RAII guard marks the job `interrupted` if the task
/// drops while it is still running, and its abort handle is registered for cancel.
pub(crate) fn stream_run<F>(pool: sqlx::PgPool, job: crate::agent_jobs::Job, answer: F) -> Response
where
    F: FnOnce(RunReporter) -> AnswerFuture + Send + 'static,
{
    // The channel is what makes the steps and budgets live on this response: the answering
    // task sends, the response body reads. The database is the shared record.
    let (tx, rx) = tokio::sync::mpsc::channel::<Event>(128);
    let _ = tx.try_send(job.run_event());
    let id = job.id.clone();
    let writer = EventWriter::start(pool.clone(), id.clone(), Some(tx.clone()));
    let task_pool = pool.clone();
    let task_id = id.clone();
    crate::agent_jobs::spawn_tracked(&id, Some(tx.clone()), async move {
        let _guard = crate::agent_jobs::LiveGuard::new(task_pool.clone(), task_id.clone());
        let step_writer = writer.clone();
        let report_step = move |step: &crate::ask_agent::AskStep| {
            let data = serde_json::to_value(step).unwrap_or(Value::Null);
            step_writer.step(data);
        };
        let budget_writer = writer.clone();
        let report_budget = move |status: &crate::ask_agent::TaskBudgetStatus| {
            let data = serde_json::to_value(status).unwrap_or(Value::Null);
            budget_writer.budget(data);
        };
        let reporter = RunReporter {
            on_step: Box::new(report_step),
            on_budget: Box::new(report_budget),
        };
        let event = match answer(reporter).await {
            Ok(body) => {
                writer.flush().await;
                let payload = serde_json::to_value(&body).unwrap_or(Value::Null);
                match crate::agent_jobs::complete_answered(
                    &task_pool,
                    &task_id,
                    body.conversation_id,
                    payload.clone(),
                )
                .await
                {
                    Ok(Some(stored)) => stored.to_sse().ok(),
                    Ok(None) => Event::default().event("answer").json_data(&payload).ok(),
                    Err(e) => {
                        tracing::warn!(error = %e, "ask: the answer was not stored");
                        Event::default().event("answer").json_data(&payload).ok()
                    }
                }
            }
            // A refusal before any answer is the stream's own error event: the person sees
            // the sentence the JSON route would have answered with.
            Err(response) => {
                let (status, body) = body_of(response).await;
                let sentence = body
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("the question was not answered")
                    .to_string();
                let payload = json!({
                    "error": sentence,
                    "status": status.as_u16(),
                });
                match fail_job(&task_pool, &task_id, &writer, payload.clone()).await {
                    Some(stored) => stored.to_sse().ok(),
                    None => Event::default().event("error").json_data(&payload).ok(),
                }
            }
        };
        if let Some(event) = event {
            let _ = tx.send(event).await;
        }
    });
    // No `tokio-stream` here: the body is a stream over the receiver, built from `futures`.
    let events = futures::stream::unfold(rx, |mut rx| async move {
        rx.recv()
            .await
            .map(|event| (Ok::<_, std::convert::Infallible>(event), rx))
    });
    no_store(
        Sse::new(events)
            .keep_alive(KeepAlive::new().interval(std::time::Duration::from_secs(15)))
            .into_response(),
    )
}

/// `GET /api/ask/harness` — Nova's canonical Agent loop specification, the same JSON the
/// MCP tool `harness_config` returns; the Python harness reads it at start.
#[utoipa::path(
    get, operation_id = "harness_config", path = "/api/ask/harness", tag = "public", description = "Nova's canonical Agent loop specification, the same JSON the MCP tool `harness_config` returns: the system prompt, capability card, worked examples, tool schemas, recovery hints and inline/pod budgets. Any signed-in person may read it; it holds no platform or personal data. The Python harness (`stardelt agent`, `stardelt agent serve`) reads it at start so it hard-codes no copy. Answers `Cache-Control: no-store`.",
    responses((status = 200, description = "The loop specification", body = Object), (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse))
)]
pub(crate) async fn harness_config(State(state): State<Arc<AppState>>) -> Response {
    let policy = crate::agent_tools::load_policy(state.db.as_ref()).await;
    no_store(axum::Json(crate::mcp::harness_config_for(&policy)).into_response())
}

/// `POST /api/ask/feedback` body.
#[derive(Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AskFeedback {
    /// The `model_call` row `POST /api/ask` answered as `callId`.
    pub call_id: i64,
    /// `up` or `down`.
    pub vote: String,
}

/// `POST /api/ask/feedback` — one 👍 or 👎 on the row an Ask answer wrote (nova#891 slice b).
#[utoipa::path(
    post,
    operation_id = "ask_feedback",
    path = "/api/ask/feedback",
    tag = "public",
    description = "Writes the caller's own 👍 or 👎 on the `model_call` row that `/api/ask` returned as `callId` — the row the answer's model call wrote, and the input of the model check. A vote is `up` or `down`. A call id that belongs to somebody else is a `404`, never a `403`: an id probe learns nothing. The vote overwrites the row's earlier one; retention is the row's own. Every answer carries `Cache-Control: no-store`.",
    request_body = AskFeedback,
    responses(
        (status = 204, description = "The vote is stored"),
        (status = 400, description = "`vote` is not `up` or `down`", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No call with that id belongs to the caller", body = crate::openapi::ErrorResponse),
        (status = 500, description = "The vote was not stored", body = crate::openapi::ErrorResponse),
        (status = 503, description = "No state store", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn feedback(
    State(state): State<Arc<AppState>>,
    caller: Option<axum::Extension<crate::auth::Principal>>,
    Json(body): Json<AskFeedback>,
) -> Response {
    if body.vote != "up" && body.vote != "down" {
        return fail(StatusCode::BAD_REQUEST, "a vote is up or down");
    }
    let Some(pool) = state.db.as_ref() else {
        return fail(
            StatusCode::SERVICE_UNAVAILABLE,
            "Ask needs Nova's database, and this installation has none",
        );
    };
    let sub = match caller.as_ref() {
        Some(caller) => caller.0.identity.sub.clone(),
        None => state.dev_user.clone(),
    };
    let result = sqlx::query("UPDATE model_call SET feedback = $1 WHERE id = $2 AND sub = $3")
        .bind(&body.vote)
        .bind(body.call_id)
        .bind(&sub)
        .execute(pool)
        .await;
    match result {
        Ok(done) if done.rows_affected() == 1 => StatusCode::NO_CONTENT.into_response(),
        Ok(_) => fail(StatusCode::NOT_FOUND, "no such call"),
        Err(e) => {
            tracing::warn!(error = %e, "could not store the ask vote");
            fail(StatusCode::INTERNAL_SERVER_ERROR, "the vote was not stored")
        }
    }
}

/// `GET /api/ask/history` — the caller's last 20 conversations (nova#891 slice c).
#[utoipa::path(
    get,
    operation_id = "ask_history",
    path = "/api/ask/history",
    tag = "public",
    description = "The caller's own last 20 Ask questions and answers, newest first. Nobody else's conversations are readable, and there is no way to ask for another person's. Every answer carries `Cache-Control: no-store`.",
    responses(
        (status = 200, description = "The conversations, newest first", body = Vec<AskConversation>),
        (status = 503, description = "No state store", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn history(
    State(state): State<Arc<AppState>>,
    caller: Option<axum::Extension<crate::auth::Principal>>,
) -> Response {
    let Some(pool) = state.db.as_ref() else {
        return fail(
            StatusCode::SERVICE_UNAVAILABLE,
            "Ask needs Nova's database, and this installation has none",
        );
    };
    let sub = match caller.as_ref() {
        Some(caller) => caller.0.identity.sub.clone(),
        None => state.dev_user.clone(),
    };
    let rows: Result<Vec<sqlx::postgres::PgRow>, sqlx::Error> = sqlx::query(
        "(SELECT id, question, endpoint, model, call_id, sql, sentence, tables, explain, error, \
                 to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS created_at, \
                 pinned \
          FROM ask_conversation WHERE sub = $1 AND pinned \
          ORDER BY ask_conversation.created_at DESC, id DESC LIMIT 20) \
         UNION ALL \
         (SELECT id, question, endpoint, model, call_id, sql, sentence, tables, explain, error, \
                 to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS created_at, \
                 pinned \
          FROM ask_conversation WHERE sub = $1 AND NOT pinned \
          ORDER BY ask_conversation.created_at DESC, id DESC LIMIT 20)",
    )
    .bind(&sub)
    .fetch_all(pool)
    .await;
    match rows {
        Ok(rows) => {
            let items: Vec<AskConversation> = rows.into_iter().map(conversation_of).collect();
            no_store((StatusCode::OK, Json(items)).into_response())
        }
        Err(e) => {
            tracing::warn!(error = %e, "ask: the history could not be read");
            fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the history was not read",
            )
        }
    }
}

/// One `ask_conversation` row as `AskConversation`; the select names every column.
fn conversation_of(row: sqlx::postgres::PgRow) -> AskConversation {
    AskConversation {
        id: row.get("id"),
        question: row.get("question"),
        endpoint: row.get("endpoint"),
        model: row.get("model"),
        call_id: row.get("call_id"),
        sql: row.get("sql"),
        sentence: row.get("sentence"),
        tables: row.get("tables"),
        explain: row.get("explain"),
        error: row.get("error"),
        created_at: row.get("created_at"),
        pinned: row.get("pinned"),
    }
}

/// The pin body: `pinned` keeps the conversation, or lets it fall off.
#[derive(Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PinRequest {
    /// `true` keeps the conversation for good; `false` lets it fall off with the other unpinned ones.
    pub pinned: bool,
}

/// `PUT …/pin` — keep one of the caller's conversations, or let it go.
///
/// A pinned conversation is never pruned: the prune keeps the newest 20 **unpinned** ones
/// (maintainer, 2026-11-28). A person holds at most 20 pinned; the 21st is a `409`.
#[utoipa::path(
    put,
    operation_id = "ask_history_pin",
    path = "/api/ask/history/{id}/pin",
    tag = "public",
    description = "Keeps one of the caller's own conversations (`pinned: true`) or lets it fall off with the newest 20 unpinned (`pinned: false`), and answers the row. A pinned conversation is never pruned. A person holds at most 20 pinned conversations; a 21st is a `409` `at most 20 conversations can be pinned; unpin one first`. Only the caller's own conversations can be pinned: another person's id, or a missing one, is a `404` `no such conversation`, the same answer for both, so an id probe learns nothing. Every answer carries `Cache-Control: no-store`.",
    params(("id" = i64, Path, description = "The conversation's id, from History")),
    request_body = PinRequest,
    responses(
        (status = 200, description = "The conversation, as History lists it", body = AskConversation),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No conversation with that id belongs to the caller", body = crate::openapi::ErrorResponse),
        (status = 409, description = "The caller already holds 20 pinned conversations", body = crate::openapi::ErrorResponse),
        (status = 500, description = "The conversation was not pinned", body = crate::openapi::ErrorResponse),
        (status = 503, description = "No state store", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn history_pin(
    State(state): State<Arc<AppState>>,
    caller: Option<axum::Extension<crate::auth::Principal>>,
    Path(id): Path<i64>,
    ApiJson(body): ApiJson<PinRequest>,
) -> Response {
    let Some(pool) = state.db.as_ref() else {
        return fail(
            StatusCode::SERVICE_UNAVAILABLE,
            "Ask needs Nova's database, and this installation has none",
        );
    };
    let sub = match caller.as_ref() {
        Some(caller) => caller.0.identity.sub.clone(),
        None => state.dev_user.clone(),
    };
    if body.pinned {
        // The row itself does not count against the limit, so pinning a pinned row is a no-op.
        let held = sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM ask_conversation WHERE sub = $1 AND pinned AND id <> $2",
        )
        .bind(&sub)
        .bind(id)
        .fetch_one(pool)
        .await;
        match held {
            Ok(held) if held >= 20 => {
                return fail(
                    StatusCode::CONFLICT,
                    "at most 20 conversations can be pinned; unpin one first",
                );
            }
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(error = %e, "ask: the pinned count could not be read");
                return fail(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "the conversation was not pinned",
                );
            }
        }
    }
    let updated = sqlx::query(
        "UPDATE ask_conversation SET pinned = $3 WHERE id = $1 AND sub = $2 \
         RETURNING id, question, endpoint, model, call_id, sql, sentence, tables, explain, error, \
                   to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS created_at, \
                   pinned",
    )
    .bind(id)
    .bind(&sub)
    .bind(body.pinned)
    .fetch_optional(pool)
    .await;
    match updated {
        Ok(Some(row)) => no_store((StatusCode::OK, Json(conversation_of(row))).into_response()),
        Ok(None) => fail(StatusCode::NOT_FOUND, "no such conversation"),
        Err(e) => {
            tracing::warn!(error = %e, "ask: the conversation was not pinned");
            fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the conversation was not pinned",
            )
        }
    }
}

/// `DELETE …/{id}` — remove one of the caller's own conversations.
#[utoipa::path(
    delete,
    operation_id = "ask_history_delete",
    path = "/api/ask/history/{id}",
    tag = "public",
    description = "Removes one of the caller's own Ask conversations for good. Only the caller's own: another person's id, or a missing one, is a `404` `no such conversation`, the same answer for both, so an id probe learns nothing. Every answer carries `Cache-Control: no-store`.",
    params(("id" = i64, Path, description = "The conversation's id, from History")),
    responses(
        (status = 204, description = "The conversation is gone"),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No conversation with that id belongs to the caller", body = crate::openapi::ErrorResponse),
        (status = 500, description = "The conversation was not deleted", body = crate::openapi::ErrorResponse),
        (status = 503, description = "No state store", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn history_delete(
    State(state): State<Arc<AppState>>,
    caller: Option<axum::Extension<crate::auth::Principal>>,
    Path(id): Path<i64>,
) -> Response {
    let Some(pool) = state.db.as_ref() else {
        return fail(
            StatusCode::SERVICE_UNAVAILABLE,
            "Ask needs Nova's database, and this installation has none",
        );
    };
    let sub = match caller.as_ref() {
        Some(caller) => caller.0.identity.sub.clone(),
        None => state.dev_user.clone(),
    };
    let deleted = sqlx::query("DELETE FROM ask_conversation WHERE id = $1 AND sub = $2")
        .bind(id)
        .bind(&sub)
        .execute(pool)
        .await;
    match deleted {
        Ok(done) if done.rows_affected() == 1 => no_store(StatusCode::NO_CONTENT.into_response()),
        Ok(_) => fail(StatusCode::NOT_FOUND, "no such conversation"),
        Err(e) => {
            tracing::warn!(error = %e, "ask: the conversation was not deleted");
            fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the conversation was not deleted",
            )
        }
    }
}

// --- the conversation routes (D3, stardelt/stardelt#2466) ---------------------------

/// The caller's `sub`, or the development user's when there is no sign-in.
pub(crate) fn caller_sub(
    state: &AppState,
    caller: Option<&axum::Extension<crate::auth::Principal>>,
) -> String {
    match caller {
        Some(caller) => caller.0.identity.sub.clone(),
        None => state.dev_user.clone(),
    }
}

/// `GET /api/ask/conversations` — the caller's conversations (D3).
#[utoipa::path(
    get,
    operation_id = "ask_conversations",
    path = "/api/ask/conversations",
    tag = "public",
    description = "The caller's own Ask conversations: the pinned ones first, then by their last turn, newest first. Each carries its id, its first question as `title` (cut at 120 characters), how many turns it holds, when its last turn came, and whether it is pinned. Nobody else's conversations are readable, and there is no way to ask for another person's. Every answer carries `Cache-Control: no-store`.",
    responses(
        (status = 200, description = "The conversations, pinned first, then newest first", body = Vec<AskConversationSummary>),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 500, description = "The conversations were not read", body = crate::openapi::ErrorResponse),
        (status = 503, description = "No state store", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn conversations(
    State(state): State<Arc<AppState>>,
    caller: Option<axum::Extension<crate::auth::Principal>>,
) -> Response {
    let Some(pool) = state.db.as_ref() else {
        return fail(
            StatusCode::SERVICE_UNAVAILABLE,
            "Ask needs Nova's database, and this installation has none",
        );
    };
    let sub = caller_sub(&state, caller.as_ref());
    let rows: Result<Vec<sqlx::postgres::PgRow>, sqlx::Error> = sqlx::query(
        "SELECT conversation_id AS id, \
                (array_agg(question ORDER BY created_at, id))[1] AS title, \
                count(*) AS turns, \
                to_char(max(created_at) AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS updated_at, \
                bool_or(pinned) AS pinned \
         FROM ask_conversation WHERE sub = $1 AND conversation_id IS NOT NULL \
         GROUP BY conversation_id \
         ORDER BY bool_or(pinned) DESC, max(created_at) DESC, conversation_id DESC",
    )
    .bind(&sub)
    .fetch_all(pool)
    .await;
    match rows {
        Ok(rows) => {
            let items: Vec<AskConversationSummary> = rows
                .into_iter()
                .map(|row| {
                    let title: String = row.get("title");
                    AskConversationSummary {
                        id: row.get("id"),
                        title: title.chars().take(120).collect(),
                        turns: row.get("turns"),
                        updated_at: row.get("updated_at"),
                        pinned: row.get("pinned"),
                    }
                })
                .collect();
            no_store((StatusCode::OK, Json(items)).into_response())
        }
        Err(e) => {
            tracing::warn!(error = %e, "ask: the conversations could not be read");
            fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the conversations were not read",
            )
        }
    }
}

/// The stored steps as the answer carries them: one object per step, `rows` always `null` —
/// History never keeps a query result (D1).
fn steps_with_null_rows(stored: &Value) -> Value {
    let steps = stored.as_array().map(Vec::as_slice).unwrap_or(&[]);
    Value::Array(
        steps
            .iter()
            .map(|step| {
                let mut step = step.clone();
                if let Some(object) = step.as_object_mut() {
                    object.insert("rows".to_string(), Value::Null);
                }
                step
            })
            .collect(),
    )
}

/// One conversation's rows as `AskConversationDetail`, or `None` when it is not the caller's.
///
/// Each turn's proposal is read beside it (D2 of #2511), through a `LEFT JOIN` on the turn's
/// own `sub` as well, so another person's `agent_action` never shows; a pruned row is `null`.
async fn conversation_detail(
    pool: &sqlx::PgPool,
    sub: &str,
    id: i64,
) -> Result<Option<AskConversationDetail>, sqlx::Error> {
    let rows = sqlx::query(
        "SELECT c.question, c.endpoint, c.model, c.call_id, c.sql, c.sentence, c.explain, \
                c.error, c.text, c.steps, c.draft_sql, c.mode, c.pinned, \
                a.id::text AS action_id, a.statement AS action_statement, a.steps AS action_steps, \
                a.reason AS action_reason, \
                to_char(a.expires_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') \
                    AS action_expires_at, \
                a.status AS action_status, a.result AS action_result \
         FROM ask_conversation c \
         LEFT JOIN agent_action a ON a.id = c.action_id AND a.sub = c.sub \
         WHERE c.sub = $1 AND c.conversation_id = $2 \
         ORDER BY c.created_at, c.id",
    )
    .bind(sub)
    .bind(id)
    .fetch_all(pool)
    .await?;
    let Some(first) = rows.first() else {
        return Ok(None);
    };
    let pinned: bool = first.get("pinned");
    let turns: Vec<AskStoredTurn> = rows
        .into_iter()
        .map(|row| {
            let action_id: Option<String> = row.get("action_id");
            AskStoredTurn {
                question: row.get("question"),
                answer: AskStoredAnswer {
                    endpoint: row.get("endpoint"),
                    model: row.get("model"),
                    call_id: row.get("call_id"),
                    sql: row.get("sql"),
                    sentence: row.get("sentence"),
                    explain: row.get("explain"),
                    error: row.get("error"),
                    mode: row.get("mode"),
                    text: row.get("text"),
                    steps: steps_with_null_rows(&row.get::<Value, _>("steps")),
                    draft_sql: row.get("draft_sql"),
                    action: action_id.map(|action_id| AskStoredAction {
                        id: action_id,
                        statement: row
                            .get::<Option<String>, _>("action_statement")
                            .unwrap_or_default(),
                        steps: row
                            .get::<Option<Value>, _>("action_steps")
                            .and_then(|steps| serde_json::from_value(steps).ok())
                            .unwrap_or_default(),
                        reason: row.get("action_reason"),
                        expires_at: row.get("action_expires_at"),
                        status: row.get("action_status"),
                        result: row.get("action_result"),
                    }),
                },
            }
        })
        .collect();
    Ok(Some(AskConversationDetail { id, pinned, turns }))
}

/// `GET /api/ask/conversations/{id}` — one conversation with every turn (D3).
#[utoipa::path(
    get,
    operation_id = "ask_conversation",
    path = "/api/ask/conversations/{id}",
    tag = "public",
    description = "One of the caller's own Ask conversations with every turn, oldest first. Each turn carries its question and the stored answer: the words (`text`), the steps (each with `rows: null` — History keeps no query result), the drafted statement, the statement and its `EXPLAIN` check. Only the caller's own conversations can be read: another person's id, or a missing one, is a `404` `no such conversation`, the same answer for both, so an id probe learns nothing. Every answer carries `Cache-Control: no-store`.",
    params(("id" = i64, Path, description = "The conversation's id, from History")),
    responses(
        (status = 200, description = "The conversation, oldest turn first", body = AskConversationDetail),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No conversation with that id belongs to the caller", body = crate::openapi::ErrorResponse),
        (status = 500, description = "The conversation was not read", body = crate::openapi::ErrorResponse),
        (status = 503, description = "No state store", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn conversation(
    State(state): State<Arc<AppState>>,
    caller: Option<axum::Extension<crate::auth::Principal>>,
    Path(id): Path<i64>,
) -> Response {
    let Some(pool) = state.db.as_ref() else {
        return fail(
            StatusCode::SERVICE_UNAVAILABLE,
            "Ask needs Nova's database, and this installation has none",
        );
    };
    let sub = caller_sub(&state, caller.as_ref());
    match conversation_detail(pool, &sub, id).await {
        Ok(Some(detail)) => no_store((StatusCode::OK, Json(detail)).into_response()),
        Ok(None) => fail(StatusCode::NOT_FOUND, "no such conversation"),
        Err(e) => {
            tracing::warn!(error = %e, "ask: the conversation could not be read");
            fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the conversation was not read",
            )
        }
    }
}

/// `PUT …/{id}/pin` — keep a conversation, or let it go (D3).
#[utoipa::path(
    put,
    operation_id = "ask_conversation_pin",
    path = "/api/ask/conversations/{id}/pin",
    tag = "public",
    description = "Keeps one of the caller's own conversations (`pinned: true`) or lets it fall off with the newest 20 unpinned (`pinned: false`), on every turn of it, and answers the conversation. A pinned conversation is never pruned. A person holds at most 20 pinned conversations; a 21st is a `409` `at most 20 conversations can be pinned; unpin one first`. Only the caller's own conversations can be pinned: another person's id, or a missing one, is a `404` `no such conversation`, the same answer for both, so an id probe learns nothing. Every answer carries `Cache-Control: no-store`.",
    params(("id" = i64, Path, description = "The conversation's id, from History")),
    request_body = PinRequest,
    responses(
        (status = 200, description = "The conversation, with every turn", body = AskConversationDetail),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No conversation with that id belongs to the caller", body = crate::openapi::ErrorResponse),
        (status = 409, description = "The caller already holds 20 pinned conversations", body = crate::openapi::ErrorResponse),
        (status = 500, description = "The conversation was not pinned", body = crate::openapi::ErrorResponse),
        (status = 503, description = "No state store", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn conversation_pin(
    State(state): State<Arc<AppState>>,
    caller: Option<axum::Extension<crate::auth::Principal>>,
    Path(id): Path<i64>,
    ApiJson(body): ApiJson<PinRequest>,
) -> Response {
    let Some(pool) = state.db.as_ref() else {
        return fail(
            StatusCode::SERVICE_UNAVAILABLE,
            "Ask needs Nova's database, and this installation has none",
        );
    };
    let sub = caller_sub(&state, caller.as_ref());
    let exists = sqlx::query_scalar::<_, i64>(
        "SELECT 1::bigint FROM ask_conversation WHERE sub = $1 AND conversation_id = $2 LIMIT 1",
    )
    .bind(&sub)
    .bind(id)
    .fetch_optional(pool)
    .await;
    match exists {
        Ok(Some(_)) => {}
        Ok(None) => return fail(StatusCode::NOT_FOUND, "no such conversation"),
        Err(e) => {
            tracing::warn!(error = %e, "ask: the conversation was not read");
            return fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the conversation was not pinned",
            );
        }
    }
    if body.pinned {
        // The conversation itself does not count against the limit, so pinning a pinned one
        // is a no-op.
        let held = sqlx::query_scalar::<_, i64>(
            "SELECT count(DISTINCT conversation_id) FROM ask_conversation \
             WHERE sub = $1 AND pinned AND conversation_id <> $2",
        )
        .bind(&sub)
        .bind(id)
        .fetch_one(pool)
        .await;
        match held {
            Ok(held) if held >= KEPT_CONVERSATIONS => {
                return fail(
                    StatusCode::CONFLICT,
                    "at most 20 conversations can be pinned; unpin one first",
                );
            }
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(error = %e, "ask: the pinned count could not be read");
                return fail(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "the conversation was not pinned",
                );
            }
        }
    }
    let updated = sqlx::query(
        "UPDATE ask_conversation SET pinned = $3 WHERE sub = $1 AND conversation_id = $2",
    )
    .bind(&sub)
    .bind(id)
    .bind(body.pinned)
    .execute(pool)
    .await;
    if let Err(e) = updated {
        tracing::warn!(error = %e, "ask: the conversation was not pinned");
        return fail(
            StatusCode::INTERNAL_SERVER_ERROR,
            "the conversation was not pinned",
        );
    }
    match conversation_detail(pool, &sub, id).await {
        Ok(Some(detail)) => no_store((StatusCode::OK, Json(detail)).into_response()),
        Ok(None) => fail(StatusCode::NOT_FOUND, "no such conversation"),
        Err(e) => {
            tracing::warn!(error = %e, "ask: the conversation could not be read");
            fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the conversation was not pinned",
            )
        }
    }
}

/// `DELETE …/{id}` — remove one of the caller's own conversations, every turn of it.
#[utoipa::path(
    delete,
    operation_id = "ask_conversation_delete",
    path = "/api/ask/conversations/{id}",
    tag = "public",
    description = "Removes one of the caller's own Ask conversations for good, every turn of it. Only the caller's own: another person's id, or a missing one, is a `404` `no such conversation`, the same answer for both, so an id probe learns nothing. Every answer carries `Cache-Control: no-store`.",
    params(("id" = i64, Path, description = "The conversation's id, from History")),
    responses(
        (status = 204, description = "The conversation is gone"),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No conversation with that id belongs to the caller", body = crate::openapi::ErrorResponse),
        (status = 500, description = "The conversation was not deleted", body = crate::openapi::ErrorResponse),
        (status = 503, description = "No state store", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn conversation_delete(
    State(state): State<Arc<AppState>>,
    caller: Option<axum::Extension<crate::auth::Principal>>,
    Path(id): Path<i64>,
) -> Response {
    let Some(pool) = state.db.as_ref() else {
        return fail(
            StatusCode::SERVICE_UNAVAILABLE,
            "Ask needs Nova's database, and this installation has none",
        );
    };
    let sub = caller_sub(&state, caller.as_ref());
    let deleted =
        sqlx::query("DELETE FROM ask_conversation WHERE sub = $1 AND conversation_id = $2")
            .bind(&sub)
            .bind(id)
            .execute(pool)
            .await;
    match deleted {
        Ok(done) if done.rows_affected() > 0 => no_store(StatusCode::NO_CONTENT.into_response()),
        Ok(_) => fail(StatusCode::NOT_FOUND, "no such conversation"),
        Err(e) => {
            tracing::warn!(error = %e, "ask: the conversation was not deleted");
            fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the conversation was not deleted",
            )
        }
    }
}

/// One search match as a table; a match without all three parts is dropped.
fn ask_table(match_: &Value) -> Option<AskTable> {
    let part = |name: &str| match_.get(name)?.as_str().map(str::to_string);
    Some(AskTable {
        catalog: part("catalog")?,
        namespace: part("namespace")?,
        table: part("table")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::body::Body;
    use axum::http::Request;
    use axum::routing::post;
    use tower::ServiceExt;

    /// One endpoint as the API server holds it, with the probe's answer.
    fn endpoint(
        name: &str,
        purposes: &[&str],
        reachable: Value,
        json_output: Value,
    ) -> ModelEndpoint {
        serde_json::from_value(json!({
            "metadata": {"name": name},
            "spec": {
                "url": "https://llm.internal.example/v1",
                "model": "qwen3-4b",
                "purposes": purposes,
                "keyRef": {"name": "llm-key", "key": "api-key"}
            },
            "status": {"reachable": reachable, "toolCalling": true, "jsonOutput": json_output},
        }))
        .expect("a ModelEndpoint")
    }

    /// One ModelEndpoint as the API server lists it, for the fake kube client.
    fn endpoint_json(name: &str, agent_writes: bool) -> Value {
        json!({
            "metadata": {"name": name},
            "spec": {
                "url": "http://127.0.0.1:1/v1",
                "model": "qwen3-4b",
                "purposes": ["ask"],
                "agentWrites": agent_writes,
                "keyRef": {"name": "llm-key", "key": "api-key"}
            },
            "status": {"reachable": true, "toolCalling": true, "jsonOutput": true}
        })
    }

    #[test]
    fn ready_lists_every_ask_endpoint_that_is_reachable_with_json_in_name_order() {
        let objects = vec![
            endpoint("agents-only", &["agents"], json!(true), json!(true)),
            endpoint("no-json", &["ask"], json!(true), Value::Null),
            endpoint("unreachable", &["ask"], json!(false), json!(true)),
            endpoint("works", &["ask", "agents"], json!(true), json!(true)),
            endpoint("alpha", &["ask"], json!(true), json!(true)),
        ];
        let ready = ready_ask_endpoints(&objects);
        let names: Vec<&str> = ready.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, vec!["alpha", "works"], "name order, every ready one");
        assert_eq!(ready[1].1.spec.model, "qwen3-4b");
        assert!(ready_ask_endpoints(&[]).is_empty());
    }

    /// One identity in the given groups, for the #2879 rules.
    fn identity_in(groups: &[&str]) -> crate::auth::Identity {
        crate::auth::Identity {
            sub: "alice@example.org".into(),
            display_name: "Alice".into(),
            email: None,
            name: None,
            groups: groups.iter().map(|group| (*group).to_string()).collect(),
            roles: Vec::new(),
            groups_overage: false,
            is_admin: false,
        }
    }

    /// The `error` sentence of a refusal the helper returned.
    async fn refusal_body(response: Response) -> Value {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("a refusal body");
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    }

    /// The synchronous Agent-mode preflight: the refusal status and sentence.
    async fn job_preflight(state: &Arc<AppState>, endpoint: Option<&str>) -> (StatusCode, Value) {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(std::time::Duration::from_millis(100))
            .connect_lazy("postgres://127.0.0.1:1/none")
            .expect("a lazy pool");
        match job_agent_endpoints(state, &pool, endpoint).await {
            Ok(()) => (StatusCode::OK, Value::Null),
            Err(response) => {
                let status = response.status();
                (status, refusal_body(response).await)
            }
        }
    }

    /// #4003: the preflight needs a cluster client and reports its list failure as a `502`.
    #[tokio::test]
    async fn job_agent_endpoints_needs_a_cluster_and_reports_a_list_error() {
        let state = crate::router_tests::test_state();
        let (status, body) = job_preflight(&state, None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["error"], json!("no model endpoint is connected"));

        let kube = kube::Client::try_from(kube::Config::new(
            "http://127.0.0.1:1".parse().expect("a URL"),
        ))
        .expect("a client");
        let state = crate::router_tests::test_state_with_kube(kube);
        let (status, body) = job_preflight(&state, None).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert_eq!(body["error"], json!("the cluster did not answer"));
    }

    /// #4003: the preflight requires Nova's MCP endpoint and a model that can use tools.
    #[tokio::test]
    async fn job_agent_endpoints_requires_mcp_and_tool_calling() {
        let kube =
            crate::router_tests::fake_model_endpoints(vec![endpoint_json("default", true)]).await;
        let state = crate::router_tests::test_state_with_kube(kube);
        let (status, body) = job_preflight(&state, Some("default")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], json!(MCP_OFF_AGENT));

        let mut no_tools = endpoint_json("default", true);
        no_tools["status"]["toolCalling"] = json!(false);
        let kube = crate::router_tests::fake_model_endpoints(vec![no_tools]).await;
        let mut state = crate::router_tests::test_state_with_kube(kube);
        crate::router_tests::enable_mcp(&mut state);
        let (status, body) = job_preflight(&state, Some("default")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], json!(NO_TOOLS));
    }

    /// #4003: a named endpoint must be ready and allowed to act; auto mode drops the rest.
    #[tokio::test]
    async fn job_agent_endpoints_preflights_named_and_auto_endpoints() {
        let mut cold = endpoint_json("cold", true);
        cold["status"]["reachable"] = json!(false);
        let kube = crate::router_tests::fake_model_endpoints(vec![
            cold.clone(),
            endpoint_json("acting", true),
            endpoint_json("plain", false),
        ])
        .await;
        let mut state = crate::router_tests::test_state_with_kube(kube);
        crate::router_tests::enable_mcp(&mut state);

        let (status, body) = job_preflight(&state, Some("cold")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            body["error"],
            json!("endpoint `cold` cannot answer Ask now")
        );

        let (status, body) = job_preflight(&state, Some("plain")).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(body["error"], json!(AGENT_WRITES_REFUSAL));

        let (status, _) = job_preflight(&state, Some("acting")).await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = job_preflight(&state, None).await;
        assert_eq!(status, StatusCode::OK);

        let kube =
            crate::router_tests::fake_model_endpoints(vec![endpoint_json("plain", false)]).await;
        let mut state = crate::router_tests::test_state_with_kube(kube);
        crate::router_tests::enable_mcp(&mut state);
        let (status, body) = job_preflight(&state, None).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(body["error"], json!(AGENT_WRITES_REFUSAL));

        let kube = crate::router_tests::fake_model_endpoints(vec![cold]).await;
        let mut state = crate::router_tests::test_state_with_kube(kube);
        crate::router_tests::enable_mcp(&mut state);
        let (status, body) = job_preflight(&state, None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["error"], json!(NO_ENDPOINT));
    }

    /// #4003: `POST /api/ask/jobs` refuses an empty or oversized goal and an unknown origin
    /// with `400`, before touching the database; `autonomous` defaults and `mcp` passes
    /// validation (the test state has no database, so it reaches the `503`).
    #[tokio::test]
    async fn ask_jobs_create_validates_goal_and_origin() {
        let state = crate::router_tests::test_state();
        let principal = crate::auth::Principal {
            identity: identity_in(&[]),
            via: "session",
            access_token: None,
            client_id: None,
        };
        let app = Router::new()
            .route("/api/ask/jobs", post(ask_jobs_create))
            .with_state(state)
            .layer(axum::Extension(principal));
        for (body, expected) in [
            (json!({"goal": "   "}), StatusCode::BAD_REQUEST),
            (json!({"goal": "x".repeat(2001)}), StatusCode::BAD_REQUEST),
            (
                json!({"goal": "do it", "origin": "ui"}),
                StatusCode::BAD_REQUEST,
            ),
            (
                json!({"goal": "do it", "origin": "other"}),
                StatusCode::BAD_REQUEST,
            ),
            (
                json!({"goal": "x".repeat(2000)}),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                json!({"goal": "do it", "origin": "mcp"}),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
        ] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/api/ask/jobs")
                        .header("content-type", "application/json")
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), expected, "{body}");
            assert_eq!(
                response.headers().get(axum::http::header::CACHE_CONTROL),
                Some(&axum::http::HeaderValue::from_static("no-store")),
                "{body}"
            );
            if expected == StatusCode::BAD_REQUEST {
                let value = refusal_body(response).await;
                assert!(value["error"].is_string(), "{body}");
            }
        }
    }

    /// #4003: the endpoint rules of Agent mode are checked synchronously, before a durable
    /// job is registered: an endpoint that may not act is a `403`, not a `202` that fails later.
    #[tokio::test]
    async fn ask_jobs_create_refuses_an_endpoint_that_may_not_act() {
        let kube =
            crate::router_tests::fake_model_endpoints(vec![endpoint_json("default", false)]).await;
        let mut state = crate::router_tests::test_state_with_kube(kube);
        crate::router_tests::enable_mcp(&mut state);
        Arc::get_mut(&mut state).expect("a fresh state").db =
            Some(sqlx::PgPool::connect_lazy("postgres://127.0.0.1:1/none").unwrap());
        let principal = crate::auth::Principal {
            identity: identity_in(&[]),
            via: "session",
            access_token: None,
            client_id: None,
        };
        let app = Router::new()
            .route("/api/ask/jobs", post(ask_jobs_create))
            .with_state(state)
            .layer(axum::Extension(principal));
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/ask/jobs")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({"goal": "do it", "endpoint": "default"}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert_eq!(
            response.headers().get(axum::http::header::CACHE_CONTROL),
            Some(&axum::http::HeaderValue::from_static("no-store"))
        );
        let value = refusal_body(response).await;
        assert_eq!(value["error"], json!(AGENT_WRITES_REFUSAL));
    }

    /// #4003: `POST /api/ask/jobs` refuses a caller outside `NOVA_AGENT_WRITE_GROUPS` with
    /// `403` before registering a job.
    #[tokio::test]
    async fn ask_jobs_create_refuses_a_caller_outside_the_agent_groups() {
        let mut state = crate::router_tests::test_state_with_db(Some(
            sqlx::PgPool::connect_lazy("postgres://127.0.0.1:1/none").unwrap(),
        ));
        Arc::get_mut(&mut state)
            .expect("a fresh state")
            .agent_write_groups = vec!["data-eng".into()];
        let principal = crate::auth::Principal {
            identity: identity_in(&["demo"]),
            via: "session",
            access_token: None,
            client_id: None,
        };
        let app = Router::new()
            .route("/api/ask/jobs", post(ask_jobs_create))
            .with_state(state)
            .layer(axum::Extension(principal));
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/ask/jobs")
                    .header("content-type", "application/json")
                    .body(Body::from(json!({"goal": "do it"}).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert_eq!(
            response.headers().get(axum::http::header::CACHE_CONTROL),
            Some(&axum::http::HeaderValue::from_static("no-store"))
        );
        let value = refusal_body(response).await;
        assert_eq!(value["error"], json!(AGENT_GROUPS_REFUSAL));
    }

    /// #2879: `NOVA_AGENT_WRITE_GROUPS` names the groups that may use Agent mode. An unset
    /// list is everyone; `dev` mode's administrator has no groups and is never refused.
    #[test]
    fn agent_mode_is_refused_outside_the_named_groups() {
        let mut state = crate::router_tests::test_state();
        Arc::get_mut(&mut state)
            .expect("a fresh state")
            .agent_write_groups = vec!["data-eng".into(), "analytics".into()];
        assert!(state.may_use_agent(None), "dev mode has no groups to check");
        assert!(state.may_use_agent(Some(&identity_in(&["data-eng"]))));
        assert!(state.may_use_agent(Some(&identity_in(&["demo", "analytics"]))));
        assert!(!state.may_use_agent(Some(&identity_in(&["demo", "/team-a"]))));
        assert!(!state.may_use_agent(Some(&identity_in(&[]))));
        assert_eq!(
            AGENT_GROUPS_REFUSAL,
            "agent mode is limited to the groups an administrator named (agentWriteGroups)"
        );
        // An unset list lets everyone who may ask also use Agent mode.
        let open = crate::router_tests::test_state();
        assert!(open.may_use_agent(Some(&identity_in(&["demo"]))));
    }

    /// #2879: a named endpoint that may not act is refused with the sentence the panel shows.
    #[tokio::test]
    async fn agent_mode_is_refused_for_an_endpoint_without_agent_writes() {
        let mut acting = endpoint("acting", &["ask"], json!(true), json!(true));
        acting.spec.agent_writes = true;
        let kept = agent_endpoints(vec![("acting".to_string(), acting)], true)
            .expect("an endpoint that may act is kept");
        assert_eq!(kept.len(), 1);

        let refused = endpoint("refused", &["ask"], json!(true), json!(true));
        assert!(!refused.spec.agent_writes, "off by default");
        let response = agent_endpoints(vec![("refused".to_string(), refused)], true)
            .expect_err("an endpoint that may not act is refused");
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert_eq!(
            refusal_body(response).await["error"],
            json!(AGENT_WRITES_REFUSAL)
        );
        assert_eq!(
            AGENT_WRITES_REFUSAL,
            "this model may not act; an administrator allows it with spec.agentWrites, or use Ask"
        );
    }

    /// #2879: auto mode keeps the ranking but asks only the endpoints that may act.
    #[tokio::test]
    async fn auto_mode_in_agent_asks_only_endpoints_with_agent_writes() {
        let mut b = endpoint("b", &["ask"], json!(true), json!(true));
        let mut c = endpoint("c", &["ask"], json!(true), json!(true));
        b.spec.agent_writes = true;
        c.spec.agent_writes = true;
        let a = endpoint("a", &["ask"], json!(true), json!(true));
        assert!(!a.spec.agent_writes, "off by default");
        let ranked = vec![
            ("a".to_string(), a),
            ("b".to_string(), b),
            ("c".to_string(), c),
        ];
        let kept = agent_endpoints(ranked, false).expect("two endpoints may act");
        let names: Vec<&str> = kept.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(
            names,
            vec!["b", "c"],
            "the ranking is kept, the rest dropped"
        );

        let none = vec![
            (
                "a".to_string(),
                endpoint("a", &["ask"], json!(true), json!(true)),
            ),
            (
                "b".to_string(),
                endpoint("b", &["ask"], json!(true), json!(true)),
            ),
        ];
        let response =
            agent_endpoints(none, false).expect_err("no endpoint may act, so none is asked");
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert_eq!(
            refusal_body(response).await["error"],
            json!(AGENT_WRITES_REFUSAL)
        );
    }

    /// The two D2 tests ask the same question of `rank`: what the catalog's evals say.
    fn ready_pair() -> Vec<(String, ModelEndpoint)> {
        vec![
            (
                "a".to_string(),
                endpoint("a", &["ask"], json!(true), json!(true)),
            ),
            (
                "b".to_string(),
                endpoint("b", &["ask"], json!(true), json!(true)),
            ),
        ]
    }

    #[test]
    fn auto_ranks_by_the_catalogs_eval_share() {
        let mut shares = std::collections::HashMap::new();
        shares.insert("a".to_string(), (1, 4));
        shares.insert("b".to_string(), (4, 4));
        let ranked = rank(ready_pair(), &shares);
        let names: Vec<&str> = ranked.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, vec!["b", "a"], "four of four before one of four");
    }

    #[test]
    fn agent_auto_ranks_by_the_agent_eval_day() {
        let mut shares = std::collections::HashMap::new();
        shares.insert("a".to_string(), (2, 6));
        shares.insert("b".to_string(), (5, 6));
        let ranked = rank(ready_pair(), &shares);
        let names: Vec<&str> = ranked.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, vec!["b", "a"], "five of six before two of six");
        // An equal share is decided by name.
        let mut ties = std::collections::HashMap::new();
        ties.insert("a".to_string(), (4, 6));
        ties.insert("b".to_string(), (4, 6));
        let ranked = rank(ready_pair(), &ties);
        let names: Vec<&str> = ranked.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, vec!["a", "b"], "a tie goes by name");
        // An endpoint with no row on the newest day sorts after a ranked one.
        let mut one = std::collections::HashMap::new();
        one.insert("a".to_string(), (6, 6));
        let ranked = rank(ready_pair(), &one);
        let names: Vec<&str> = ranked.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, vec!["a", "b"], "the unscored endpoint comes after");
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn agent_eval_shares_reads_the_latest_day() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        let insert = |day: &str,
                      endpoint: &str,
                      model: &str,
                      task: &str,
                      passed: bool,
                      detail: &str| {
            sqlx::query("INSERT INTO agent_eval_run (day, endpoint, model, task, passed, detail) VALUES ($1::text::date, $2, $3, $4, $5, $6)")
                .bind(day)
                .bind(endpoint)
                .bind(model)
                .bind(task)
                .bind(passed)
                .bind(detail)
                .execute(&pool)
        };
        // The older day: every task passed, and it must be ignored.
        insert("2026-12-15", "a", "model-a", "task-1", true, "old day")
            .await
            .expect("insert the older day");
        for task in 1..=6 {
            let passed = task <= 3;
            insert(
                "2026-12-16",
                "a",
                "model-a",
                &format!("task-{task}"),
                passed,
                "a day",
            )
            .await
            .expect("insert a row for a");
            insert(
                "2026-12-16",
                "b",
                "model-b",
                &format!("task-{task}"),
                true,
                "b day",
            )
            .await
            .expect("insert a row for b");
        }
        let shares = agent_eval_shares(&pool).await.expect("read the shares");
        assert_eq!(shares.get("a"), Some(&(3, 6)), "the older day is ignored");
        assert_eq!(shares.get("b"), Some(&(6, 6)));
        let fresh = migrated_pool().await;
        assert!(
            agent_eval_shares(&fresh)
                .await
                .expect("an empty map")
                .is_empty(),
            "no rows, no shares"
        );
    }

    #[test]
    fn auto_without_evals_keeps_name_order() {
        let ranked = rank(ready_pair(), &std::collections::HashMap::new());
        let names: Vec<&str> = ranked.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, vec!["a", "b"], "today's behaviour without evals");
        // Fewer than three runs is no verdict: those endpoints come after a ranked one.
        let mut shares = std::collections::HashMap::new();
        shares.insert("a".to_string(), (0, 2));
        shares.insert("b".to_string(), (1, 3));
        let ranked = rank(ready_pair(), &shares);
        let names: Vec<&str> = ranked.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, vec!["b", "a"], "one of three beats two runs");
        // An equal share is decided by name.
        let mut ties = std::collections::HashMap::new();
        ties.insert("a".to_string(), (2, 4));
        ties.insert("b".to_string(), (3, 6));
        let ranked = rank(ready_pair(), &ties);
        let names: Vec<&str> = ranked.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, vec!["a", "b"], "a tie goes by name");
    }

    /// One answer as `Asking::one` would return it for `name`.
    fn answered(name: &str) -> Answered {
        Answered {
            endpoint: name.to_string(),
            model: "qwen3-4b".to_string(),
            call_id: None,
            sql: Some("SELECT 1".to_string()),
            sentence: "One.".to_string(),
            explain: "passed".to_string(),
            error: None,
            mode: "sql",
            text: None,
            thinking: None,
            steps: Vec::new(),
            pending: None,
            budget: default_budget_status(),
            messages: Vec::new(),
            started_at: std::time::Instant::now(),
            send_rows: false,
            send_aggregates: false,
            send_logs: false,
        }
    }

    #[tokio::test]
    async fn auto_falls_back_once_on_an_upstream_429() {
        let ranked = vec![
            (
                "a".to_string(),
                endpoint("a", &["ask"], json!(true), json!(true)),
            ),
            (
                "b".to_string(),
                endpoint("b", &["ask"], json!(true), json!(true)),
            ),
            (
                "c".to_string(),
                endpoint("c", &["ask"], json!(true), json!(true)),
            ),
        ];
        let (answer, tried) = ask_ranked(&ranked, |index| async move {
            if index == 0 {
                return Err(CallFailure {
                    response: fail(
                        StatusCode::BAD_GATEWAY,
                        "the model endpoint did not answer: 429: slow down",
                    ),
                    retryable: true,
                });
            }
            Ok(answered("b"))
        })
        .await
        .expect("the second endpoint answers");
        assert_eq!(tried, vec!["a", "b"], "two endpoints at most");
        assert_eq!(answer.endpoint, "b");
    }

    #[tokio::test]
    async fn auto_does_not_fall_back_on_the_persons_budget() {
        let ranked = ready_pair();
        let asked = std::cell::Cell::new(0);
        let response = ask_ranked(&ranked, |_| {
            asked.set(asked.get() + 1);
            async {
                Err(CallFailure {
                    response: fail(
                        StatusCode::TOO_MANY_REQUESTS,
                        "Your group used its 2 M tokens",
                    ),
                    retryable: false,
                })
            }
        })
        .await
        .expect_err("a spent budget is the answer");
        assert_eq!(asked.get(), 1, "the second endpoint is not asked");
        let (status, body) = body_of(response).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(body["error"], json!("Your group used its 2 M tokens"));
    }

    #[tokio::test]
    async fn a_named_endpoint_that_is_not_ready_is_refused() {
        let ready = ready_pair();
        let shares = std::collections::HashMap::new();
        let response = choose_endpoints(ready.clone(), Some("gone"), &shares).expect_err("a 400");
        let (status, body) = body_of(response).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            body["error"],
            json!("endpoint `gone` cannot answer Ask now")
        );
        // A ready one by name is taken as asked, even when the ranking prefers another.
        let mut shares = std::collections::HashMap::new();
        shares.insert("a".to_string(), (4, 4));
        let chosen = choose_endpoints(ready, Some("b"), &shares).expect("b answers");
        let names: Vec<&str> = chosen.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, vec!["b"]);
    }

    #[tokio::test]
    async fn a_named_endpoint_never_falls_back() {
        let ready = ready_pair();
        let shares = std::collections::HashMap::new();
        let chosen = choose_endpoints(ready, Some("b"), &shares).expect("b answers");
        let mut asked = Vec::new();
        let response = ask_ranked(&chosen, |index| {
            asked.push(chosen[index].0.clone());
            async {
                Err(CallFailure {
                    response: fail(
                        StatusCode::BAD_GATEWAY,
                        "the model endpoint did not answer: 503: busy",
                    ),
                    retryable: true,
                })
            }
        })
        .await
        .expect_err("the named endpoint's failure is the answer");
        assert_eq!(asked, vec!["b"], "no other endpoint is asked");
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    }

    #[test]
    fn ask_mode_is_ask_only_when_the_model_can_use_tools() {
        assert_eq!(ask_mode(None, true, false), Ok(AskMode::Ask));
        assert_eq!(ask_mode(Some("ask"), true, false), Ok(AskMode::Ask));
        assert_eq!(ask_mode(None, false, false), Ok(AskMode::Sql));
        assert_eq!(
            ask_mode(Some("sql"), true, false),
            Ok(AskMode::Sql),
            "`sql` is forced"
        );
        assert_eq!(ask_mode(Some("agent"), true, false), Ok(AskMode::Agent));
        assert!(
            ask_mode(Some("agent"), false, false).is_err(),
            "no tools, no agent"
        );
        assert!(
            ask_mode(Some("ask"), false, false).is_err(),
            "no tools, no ask mode either"
        );
        assert!(
            ask_mode(Some("chat"), true, false).is_err(),
            "an unknown mode is refused"
        );
        assert_eq!(
            ask_mode(Some("agent"), false, true),
            Err(
                "agent mode needs Nova's MCP endpoint, and it is off on this install; set mcpEnabled=1 in the stardelt-identity ConfigMap and roll Nova"
            )
        );
        assert_eq!(
            ask_mode(Some("agent"), true, true),
            Err(
                "agent mode needs Nova's MCP endpoint, and it is off on this install; set mcpEnabled=1 in the stardelt-identity ConfigMap and roll Nova"
            ),
            "MCP off is named even when the model's probe says tools work"
        );
        assert_eq!(
            ask_mode(Some("ask"), true, true),
            Err(
                "ask mode needs Nova's MCP endpoint, and it is off on this install; set mcpEnabled=1 in the stardelt-identity ConfigMap and roll Nova"
            ),
            "ask mode names itself and mcpEnabled when MCP is off"
        );
        assert_eq!(
            ask_mode(Some("agent"), false, false),
            Err("this model cannot use tools; send mode \"sql\" or choose another model")
        );
        assert_eq!(
            ask_mode(None, false, true),
            Ok(AskMode::Sql),
            "absent mode still falls back to `sql`, it does not error"
        );
        assert_eq!(
            ask_mode(Some("agent or sql"), true, false),
            Err("mode is ask, agent or sql"),
            "the refusal names every mode"
        );
    }

    #[test]
    fn an_ask_mode_call_cannot_write() {
        // The scopes the loop hands `mcp::call_tool` are the read scope alone (#2874, #3263):
        // direct writes are gone, metadata writes run as approved plan steps.
        assert_eq!(scopes_for(false), vec![crate::mcp::READ_SCOPE.to_string()]);
    }

    #[test]
    fn the_mode_decides_the_menu_and_the_write_capability() {
        // The two lines `agent_ask` uses to turn a mode into what the model sees (#2874).
        let list = json!([
            {
                "name": "sql_read",
                "description": "Run one read-only statement",
                "inputSchema": {"type": "object"},
                "annotations": {"readOnlyHint": true, "destructiveHint": false},
                "_meta": {"stardelt.io/class": "read"},
            },
            {
                "name": "table_documentation_update",
                "description": "Write a table's documentation",
                "inputSchema": {"type": "object"},
                "annotations": {"readOnlyHint": false, "destructiveHint": false},
                "_meta": {"stardelt.io/class": "metadata"},
            },
            {
                "name": "pipeline_start",
                "description": "Start a pipeline run",
                "inputSchema": {"type": "object"},
                "annotations": {"readOnlyHint": false, "destructiveHint": true},
                "_meta": {"stardelt.io/class": "data"},
            },
        ]);
        let names = |offered: &Value| -> Vec<String> {
            offered
                .as_array()
                .expect("the menu is an array")
                .iter()
                .filter_map(|tool| tool.pointer("/function/name")?.as_str().map(str::to_string))
                .collect()
        };
        // Ask: the read tool only, in a development stage too, and the read scope.
        let (offered, writes) = capabilities(AskMode::Ask, "dev", &list);
        assert!(!writes, "ask never writes");
        assert_eq!(
            names(&offered),
            vec!["sql_read"],
            "no write tool, no proposal"
        );
        assert_eq!(scopes_for(writes), vec![crate::mcp::READ_SCOPE.to_string()]);
        // Agent outside production: the read tool and the proposal, no direct write (#3263).
        let (offered, writes) = capabilities(AskMode::Agent, "dev", &list);
        assert!(!writes);
        assert_eq!(
            names(&offered),
            vec!["sql_read", crate::agent_actions::PROPOSE_TOOL]
        );
        // Agent in production: no write tool, but the proposal stays (it runs nothing).
        let (offered, writes) = capabilities(AskMode::Agent, "prod", &list);
        assert!(!writes);
        assert_eq!(
            names(&offered),
            vec!["sql_read", crate::agent_actions::PROPOSE_TOOL]
        );
    }

    #[test]
    fn the_context_carries_the_documented_fields_and_no_rows() {
        let candidates = vec![
            AskTable {
                catalog: "warehouse".into(),
                namespace: "bronze".into(),
                table: "trips".into(),
            },
            AskTable {
                catalog: "warehouse".into(),
                namespace: "bronze".into(),
                table: "zones".into(),
            },
        ];
        let docs = vec![
            json!({
                "description": "One row per trip",
                "tags": ["raw", "gold"],
                "owner": "analytics",
                "domain": "mobility",
                "guide": "Join zones on id; drop cancelled trips.",
                "columns": [
                    {"name": "id", "type": "bigint", "description": "the trip"},
                    {"name": "zone", "type": "varchar", "description": null}
                ],
                "canEdit": false
            }),
            Value::Null,
        ];
        let metrics = vec![
            vec![crate::metric_definitions::MetricDefinition {
                id: 1,
                name: "revenue".into(),
                description: "Orders times their unit price, in euros".into(),
                expression: "sum(total_cents) / 100.0".into(),
                time_column: Some("ordered_at".into()),
                dimensions: vec!["country".into()],
                verified_by: "data-eng".into(),
                verified_at: "2026-11-27T00:00:00.000Z".into(),
            }],
            Vec::new(),
        ];
        let context = context_of(&candidates, &docs, &[], &metrics);
        assert_eq!(context[0]["name"], json!("warehouse.bronze.trips"));
        assert_eq!(context[0]["description"], json!("One row per trip"));
        assert_eq!(context[0]["tags"], json!(["raw", "gold"]));
        assert_eq!(context[0]["owner"], json!("analytics"));
        assert_eq!(context[0]["domain"], json!("mobility"));
        assert_eq!(
            context[0]["guide"],
            json!("Join zones on id; drop cancelled trips.")
        );
        assert_eq!(context[0]["columns"].as_array().map(Vec::len), Some(2));
        assert_eq!(context[0]["columns"][1]["description"], Value::Null);
        // An unreadable documentation is the table with `null` fields, not an error.
        assert_eq!(context[1]["name"], json!("warehouse.bronze.zones"));
        assert_eq!(context[1]["description"], Value::Null);
        assert_eq!(context[1]["columns"], Value::Null);
        assert_eq!(context[1]["guide"], Value::Null);
        assert_eq!(context[0]["metrics"][0]["name"], json!("revenue"));
        assert_eq!(context[0]["metrics"][0]["timeColumn"], json!("ordered_at"));
        assert_eq!(context[1]["metrics"], json!([]));
        assert_eq!(context[0]["verifiedQueries"], json!([]));
    }

    #[test]
    fn the_context_carries_at_most_five_verified_queries_and_cuts_a_long_one() {
        let candidates = vec![AskTable {
            catalog: "warehouse".into(),
            namespace: "bronze".into(),
            table: "trips".into(),
        }];
        let rows: Vec<Value> = (0..7)
            .map(|i| {
                json!({
                    "question": format!("question {i}"),
                    "sql": if i == 0 {
                        "x".repeat(MAX_VERIFIED_SQL_CHARS + 10)
                    } else {
                        format!("SELECT {i}")
                    },
                    "expected": [[1]],
                    "verifiedBy": "demo",
                })
            })
            .collect();
        let context = context_of(&candidates, &[Value::Null], &[Value::Array(rows)], &[]);
        let sent = context[0]["verifiedQueries"].as_array().expect("a list");
        assert_eq!(sent.len(), VERIFIED_QUERIES_IN_CONTEXT, "at most five");
        assert_eq!(sent[0]["question"], json!("question 0"));
        assert_eq!(sent[4]["sql"], json!("SELECT 4"), "newest five, in order");
        let sql = sent[0]["sql"].as_str().expect("a string");
        assert_eq!(sql.chars().count(), MAX_VERIFIED_SQL_CHARS, "cut with …");
        assert!(sql.ends_with('…'));
        assert_eq!(sent[0].get("expected"), None, "no rows are sent");
        assert_eq!(sent[0].get("verifiedBy"), None, "no author is sent");
        // A table whose read failed carries an empty list, not `null`.
        let empty = context_of(&candidates, &[Value::Null], &[Value::Null], &[]);
        assert_eq!(empty[0]["verifiedQueries"], json!([]));
    }

    #[test]
    fn an_answer_serialises_in_camel_case_with_null_sql() {
        let answer = AskAnswer {
            endpoint: "default".into(),
            model: "qwen3-4b".into(),
            tried: vec!["default".into()],
            call_id: Some(7),
            sql: None,
            sentence: NO_TABLE.into(),
            tables: vec![AskTable {
                catalog: "warehouse".into(),
                namespace: "bronze".into(),
                table: "trips".into(),
            }],
            explain: "not_run".into(),
            error: None,
            mode: "sql".into(),
            text: None,
            thinking: None,
            steps: Vec::new(),
            draft_sql: None,
            pending_action: None,
            budget: None,
            action_outcome: None,
            conversation_id: None,
        };
        let value = serde_json::to_value(&answer).unwrap();
        assert_eq!(value["explain"], json!("not_run"));
        assert_eq!(value["sql"], Value::Null);
        assert_eq!(value["error"], Value::Null);
        assert_eq!(value["tables"][0]["catalog"], json!("warehouse"));
        assert!(value.get("endpoint").is_some());
        // The id the feedback route takes back, in camel case.
        assert_eq!(value["callId"], json!(7));
        assert!(
            serde_json::to_string(&answer)
                .unwrap()
                .contains("\"callId\":7")
        );
    }

    #[test]
    fn an_answer_without_a_stored_call_answers_a_null_call_id() {
        let answer = AskAnswer {
            endpoint: "default".into(),
            model: "qwen3-4b".into(),
            tried: vec!["default".into()],
            call_id: None,
            sql: Some("SELECT 1".into()),
            sentence: "One.".into(),
            tables: vec![],
            explain: "passed".into(),
            error: None,
            mode: "sql".into(),
            text: None,
            thinking: None,
            steps: Vec::new(),
            draft_sql: None,
            pending_action: None,
            budget: None,
            action_outcome: None,
            conversation_id: None,
        };
        let value = serde_json::to_value(&answer).unwrap();
        assert_eq!(value["callId"], Value::Null);
        assert!(
            serde_json::to_string(&answer)
                .unwrap()
                .contains("\"callId\":null")
        );
    }

    #[test]
    fn a_model_answer_is_read_from_its_json() {
        assert_eq!(
            parse_answer("{\"sql\": \"SELECT 1\", \"sentence\": \"One.\"}"),
            Some(("SELECT 1".into(), "One.".into()))
        );
        assert_eq!(parse_answer("not json"), None);
        assert_eq!(parse_answer("{\"sql\": \" \", \"sentence\": \"x\"}"), None);
    }

    /// An empty answer the endpoint cut at `length` is named; a non-empty one, or another
    /// finish reason, is not (nova#2395).
    #[test]
    fn an_empty_answer_cut_by_length_is_named() {
        assert!(empty_by_length("", Some("length")));
        assert!(!empty_by_length("x", Some("length")));
        assert!(!empty_by_length("", Some("stop")));
    }

    fn app(state: Arc<AppState>) -> Router {
        Router::new().route("/api/ask", post(ask)).with_state(state)
    }

    /// A request to `POST /api/ask`, its status, its body and its `Cache-Control`.
    async fn ask_call(app: &Router, question: &str) -> (StatusCode, Value, Option<String>) {
        ask_body_call(app, json!({ "question": question })).await
    }

    /// One `POST /api/ask` with the given body, its status, its body and its `Cache-Control`.
    async fn ask_body_call(app: &Router, body: Value) -> (StatusCode, Value, Option<String>) {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/ask")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let cache = response
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
            cache,
        )
    }

    #[tokio::test]
    async fn an_empty_question_is_a_400() {
        let (status, body, _) = ask_call(&app(crate::router_tests::test_state()), "   ").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            body["error"],
            json!("a question is required: 1 to 2000 characters")
        );
    }

    #[tokio::test]
    async fn a_question_without_a_state_store_is_a_503_and_is_not_cached() {
        let (status, body, cache) =
            ask_call(&app(crate::router_tests::test_state()), "how many rows?").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            body["error"],
            json!("Ask needs Nova's database, and this installation has none")
        );
        assert_eq!(cache.as_deref(), Some("no-store"));
    }

    // --- a follow-up refines the previous statement (nova#2341) ------------------------

    fn table(namespace: &str, table: &str) -> AskTable {
        AskTable {
            catalog: "bronze".into(),
            namespace: namespace.into(),
            table: table.into(),
        }
    }

    fn previous_turn() -> AskPrevious {
        AskPrevious {
            question: "can you tell me what I can do here?".into(),
            sql: "SELECT id, display_name FROM bronze.public_db.rnacentral_databases".into(),
            tables: vec![table("public_db", "rnacentral_databases")],
        }
    }

    #[test]
    fn agent_messages_puts_the_thread_between_system_and_question() {
        let thread = vec![
            AskTurn {
                question: "where is my shop data?".into(),
                answer: "It is in silver.shop and gold.shop_dbt.".into(),
            },
            AskTurn {
                question: "and how many customers?".into(),
                answer: "12 in silver.shop.customers.".into(),
            },
        ];
        let messages = agent_messages(&thread, Some(&previous_turn()), "and last month?");
        let messages = messages.as_array().expect("an array of messages");
        assert_eq!(messages.len(), 6, "system, two pairs, the question");
        assert_eq!(messages[0].pointer("/role"), Some(&json!("system")));
        assert_eq!(
            messages[0].pointer("/content"),
            Some(&json!(agent_system_prompt()))
        );
        assert_eq!(messages[1].pointer("/role"), Some(&json!("user")));
        assert_eq!(
            messages[1].pointer("/content"),
            Some(&json!("where is my shop data?"))
        );
        assert_eq!(messages[2].pointer("/role"), Some(&json!("assistant")));
        assert_eq!(
            messages[2].pointer("/content"),
            Some(&json!("It is in silver.shop and gold.shop_dbt."))
        );
        assert_eq!(
            messages[3].pointer("/content"),
            Some(&json!("and how many customers?"))
        );
        assert_eq!(
            messages[4].pointer("/content"),
            Some(&json!("12 in silver.shop.customers."))
        );
        assert_eq!(messages[5].pointer("/role"), Some(&json!("user")));
        assert_eq!(
            messages[5].pointer("/content"),
            Some(&json!("and last month?"))
        );
    }

    #[test]
    fn the_agent_prompt_proposes_dashboards() {
        assert!(
            crate::agent_prompt::capability_card().contains("dashboard_apply"),
            "the card must name dashboard_apply"
        );
        let examples = crate::agent_prompt::worked_examples();
        assert!(
            examples.contains("dashboard_apply") && examples.to_lowercase().contains("dashboard"),
            "a worked example must describe a dashboard"
        );
    }

    #[test]
    fn the_agent_prompt_carries_the_platform_skill() {
        let prompt = agent_system_prompt();
        let generated = crate::agent_prompt::agent_prompt();
        assert!(
            prompt.contains(&generated),
            "the generated prompt stays ahead of the skill"
        );
        assert!(
            prompt.find(&generated).unwrap() < prompt.find(PLATFORM_SKILL).unwrap(),
            "the skill is appended after the generated prompt"
        );
        assert!(
            prompt.contains(
                "A documentation, eval, notebook or dashboard write is not a data change"
            ),
            "the metadata-write clarification"
        );
        for heading in [
            "## Bundles",
            "## Deployments (what runs where)",
            "## Nova's own MCP server",
            "dashboards_list",
        ] {
            assert!(prompt.contains(heading), "the agent prompt lost {heading}");
        }
        assert!(
            prompt.contains("never claim a check you did not make"),
            "the grounding rule"
        );
        for marker in [
            "## Two name sets",
            "do not exist in Nova",
            "Never invent a check either",
        ] {
            assert!(prompt.contains(marker), "the agent prompt lost {marker}");
        }
        assert!(
            prompt.chars().count() < 40_000,
            "the agent prompt grew to {} characters",
            prompt.chars().count()
        );
    }

    #[test]
    fn agent_messages_without_a_thread_keeps_the_previous_pair() {
        let messages = agent_messages(&[], Some(&previous_turn()), "and only org domains?");
        let messages = messages.as_array().expect("an array of messages");
        assert_eq!(messages.len(), 4, "system, the previous pair, the question");
        assert_eq!(messages[0].pointer("/role"), Some(&json!("system")));
        assert_eq!(
            messages[1].pointer("/content"),
            Some(&json!("can you tell me what I can do here?"))
        );
        assert_eq!(messages[2].pointer("/role"), Some(&json!("assistant")));
        assert_eq!(
            messages[2].pointer("/content"),
            Some(&json!(
                "SELECT id, display_name FROM bronze.public_db.rnacentral_databases"
            ))
        );
        assert_eq!(
            messages[3].pointer("/content"),
            Some(&json!("and only org domains?"))
        );
        // Neither a thread nor a previous turn: just the system prompt and the question.
        let bare = agent_messages(&[], None, "hello?");
        assert_eq!(bare.as_array().expect("an array of messages").len(), 2);
    }

    #[test]
    fn agent_messages_prefers_the_thread_over_previous() {
        let thread = vec![AskTurn {
            question: "where is my shop data?".into(),
            answer: "It is in silver.shop.".into(),
        }];
        let messages = agent_messages(&thread, Some(&previous_turn()), "and per month?");
        let messages = messages.as_array().expect("an array of messages");
        assert_eq!(messages.len(), 4, "system, the thread's pair, the question");
        assert!(
            !messages.iter().any(|message| message.pointer("/content")
                == Some(&json!(
                    "SELECT id, display_name FROM bronze.public_db.rnacentral_databases"
                ))),
            "the previous statement is not sent when a thread is there: {messages:?}"
        );
        assert_eq!(
            messages[2].pointer("/content"),
            Some(&json!("It is in silver.shop."))
        );
    }

    #[test]
    fn thread_refusal_refuses_eleven_turns_and_an_empty_answer() {
        let turn = || AskTurn {
            question: "where is my shop data?".into(),
            answer: "It is in silver.shop.".into(),
        };
        assert_eq!(thread_refusal(&[]), None, "no thread is fine");
        assert_eq!(thread_refusal(&vec![turn(); MAX_THREAD_TURNS]), None);
        let refusal =
            thread_refusal(&vec![turn(); MAX_THREAD_TURNS + 1]).expect("eleven turns are refused");
        assert!(refusal.contains("10"), "{refusal}");
        let empty_answer = AskTurn {
            question: "and then?".into(),
            answer: "   ".into(),
        };
        let refusal = thread_refusal(&[empty_answer]).expect("an empty answer is refused");
        assert!(refusal.contains("answer"), "{refusal}");
        let empty_question = AskTurn {
            question: String::new(),
            answer: "It is in silver.shop.".into(),
        };
        assert!(
            thread_refusal(&[empty_question]).is_some(),
            "an empty question is refused"
        );
        let long_answer = AskTurn {
            question: "and then?".into(),
            answer: "x".repeat(MAX_TURN_ANSWER_CHARS + 1),
        };
        assert!(
            thread_refusal(&[long_answer]).is_some(),
            "an 8001-character answer is refused"
        );
    }

    fn context_ref(kind: ContextKind, id: &str) -> ContextRef {
        ContextRef {
            kind,
            id: id.into(),
            label: None,
        }
    }

    #[test]
    fn context_ref_refuses_more_than_ten_empty_and_overlong_ids() {
        let rows = |n: usize| -> Vec<ContextRef> {
            (0..n)
                .map(|i| context_ref(ContextKind::Catalog, &format!("c{i}")))
                .collect()
        };
        assert_eq!(context_refusal(&[]), None);
        assert_eq!(context_refusal(&rows(MAX_CONTEXT_REFS)), None);
        let refusal = context_refusal(&rows(MAX_CONTEXT_REFS + 1)).expect("11 refs refused");
        assert!(refusal.contains("10"), "{refusal}");
        let empty = context_ref(ContextKind::Table, "   ");
        assert!(context_refusal(&[empty]).is_some());
        let long = context_ref(ContextKind::Table, &"x".repeat(MAX_CONTEXT_ID_CHARS + 1));
        assert!(context_refusal(&[long]).is_some());
        let at_limit = context_ref(ContextKind::Table, &"x".repeat(MAX_CONTEXT_ID_CHARS));
        assert_eq!(context_refusal(&[at_limit]), None);
    }

    #[test]
    fn skills_refusal_refuses_more_than_five_empty_and_overlong_ids() {
        assert_eq!(skills_refusal(&[]), None);
        let five = |n: usize| -> Vec<String> { (0..n).map(|i| format!("skill-{i}")).collect() };
        assert_eq!(skills_refusal(&five(5)), None);
        let refusal = skills_refusal(&five(6)).expect("6 skills refused");
        assert!(refusal.contains("5"), "{refusal}");
        assert!(skills_refusal(&["   ".to_string()]).is_some());
        let long = "x".repeat(MAX_CONTEXT_ID_CHARS + 1);
        assert!(skills_refusal(&[long]).is_some());
        let at_limit = "x".repeat(MAX_CONTEXT_ID_CHARS);
        assert_eq!(skills_refusal(&[at_limit]), None);
    }

    #[test]
    fn selected_skills_reach_the_agent_and_sql_turn_prompts() {
        let skill = crate::agent_skills::AgentSkill {
            id: "6f1e4d2c-0000-4000-8000-000000000000".into(),
            slug: "daily-check".into(),
            name: "Daily check".into(),
            description: "Use when checking daily numbers.".into(),
            body: "Read the table, then summarise.".into(),
            scope: "personal".into(),
            owner_sub: Some("alice".into()),
            owner_group: None,
            default_mode: None,
            created_by: "alice".into(),
            updated_by: "alice".into(),
            created_at: "2026-01-01T00:00:00.000Z".into(),
            updated_at: "2026-01-01T00:00:00.000Z".into(),
        };
        let available = crate::agent_skills::available_skills_section(std::slice::from_ref(&skill));
        let selected =
            crate::agent_skills::skill_instructions_section(std::slice::from_ref(&skill));
        let messages = agent_messages_for_with_skills(
            &crate::mcp::tools(),
            &[],
            None,
            "check today's numbers",
            "",
            &available,
            &selected,
        );
        let items = messages.as_array().expect("messages");
        let system = items[0]["content"].as_str().expect("system prompt");
        assert!(
            system.contains("`daily-check` — Use when checking daily numbers."),
            "{system}"
        );
        assert!(system.contains("agent_skill_read"), "{system}");
        assert!(
            !system.contains("Read the table, then summarise."),
            "the skill body stays out of the catalog: {system}"
        );
        let user = items
            .last()
            .and_then(|item| item["content"].as_str())
            .expect("user prompt");
        assert!(user.contains("check today's numbers"), "{user}");
        assert!(user.contains("Skill instructions"), "{user}");
        assert!(user.contains("Skill: Daily check"), "{user}");
        assert!(user.contains("Read the table, then summarise."), "{user}");

        let sql = user_text_of("how many rows?", None, &json!([]), &selected);
        assert!(sql.contains("Skill: Daily check"), "{sql}");
        assert!(sql.contains("Read the table, then summarise."), "{sql}");
    }

    #[tokio::test]
    async fn context_validation_is_a_400_before_the_state_store() {
        let app = app(crate::router_tests::test_state());
        let many = json!({
            "question": "how many rows?",
            "context": (0..11)
                .map(|i| json!({"kind": "catalog", "id": format!("c{i}")}))
                .collect::<Vec<_>>(),
        });
        let (status, body, cache) = ask_body_call(&app, many).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["error"].as_str().unwrap_or_default().contains("10"));
        assert_eq!(cache.as_deref(), Some("no-store"));

        let empty = json!({
            "question": "how many rows?",
            "context": [{"kind": "table", "id": ""}],
        });
        let (status, body, _) = ask_body_call(&app, empty).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(
            body["error"]
                .as_str()
                .unwrap_or_default()
                .contains("context id")
        );

        let long = json!({
            "question": "how many rows?",
            "context": [{"kind": "table", "id": "x".repeat(257)}],
        });
        let (status, _, _) = ask_body_call(&app, long).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let ten = json!({
            "question": "how many rows?",
            "context": (0..10)
                .map(|i| json!({"kind": "catalog", "id": format!("c{i}")}))
                .collect::<Vec<_>>(),
        });
        let (status, _, _) = ask_body_call(&app, ten).await;
        assert_eq!(
            status,
            StatusCode::SERVICE_UNAVAILABLE,
            "ten refs pass validation and reach the state store"
        );
    }

    #[tokio::test]
    async fn skills_validation_is_a_400_before_the_state_store() {
        let app = app(crate::router_tests::test_state());
        let many = json!({
            "question": "check today's numbers?",
            "skills": (0..6).map(|i| format!("skill-{i}")).collect::<Vec<_>>(),
        });
        let (status, body, cache) = ask_body_call(&app, many).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["error"].as_str().unwrap_or_default().contains("5"));
        assert_eq!(cache.as_deref(), Some("no-store"));

        let empty = json!({
            "question": "check today's numbers?",
            "skills": ["   "],
        });
        let (status, _, _) = ask_body_call(&app, empty).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let five = json!({
            "question": "check today's numbers?",
            "skills": (0..5).map(|i| format!("skill-{i}")).collect::<Vec<_>>(),
        });
        let (status, _, _) = ask_body_call(&app, five).await;
        assert_eq!(
            status,
            StatusCode::SERVICE_UNAVAILABLE,
            "five skills pass validation and reach the state store"
        );
    }

    #[tokio::test]
    async fn resolve_context_drops_refs_the_caller_cannot_read() {
        let state = crate::router_tests::test_state();
        let allowed = state.warehouse_name.clone();
        let refs = vec![
            context_ref(ContextKind::Catalog, &allowed),
            context_ref(ContextKind::Catalog, "secret"),
            context_ref(ContextKind::Table, &format!("{allowed}.shop.sales")),
            context_ref(ContextKind::Pipeline, "default/daily"),
            context_ref(ContextKind::Notebook, "analytics/report.ipynb"),
            context_ref(ContextKind::Volume, "data"),
        ];
        let resolved = resolve_context(&state, &None, &refs).await;
        assert_eq!(resolved.refs.len(), 1);
        assert_eq!(resolved.refs[0].kind, "catalog");
        assert_eq!(resolved.refs[0].id, allowed);
        assert!(resolved.tables.is_empty());
        let prompt = crate::agent_prompt::pinned_context_section(&resolved.refs);
        assert!(!prompt.contains("secret"), "{prompt}");
        assert!(!prompt.contains("shop.sales"), "{prompt}");
    }

    #[test]
    fn pinned_table_guide_reaches_sql_and_agent_turn_prompts() {
        let pinned =
            crate::agent_prompt::pinned_context_section(&[crate::agent_prompt::PinnedContextRef {
                kind: "table",
                id: "gold.shop.sales".into(),
                label: Some("Sales".into()),
                guide: Some("Only count rows where status = 'paid'.".into()),
            }]);
        assert!(pinned.contains("Pinned context"), "{pinned}");
        let sql_prompt = user_text_of("how much did we sell?", None, &json!([]), &pinned);
        assert!(sql_prompt.contains("gold.shop.sales"), "{sql_prompt}");
        assert!(
            sql_prompt.contains("Only count rows where status = 'paid'."),
            "{sql_prompt}"
        );
        let messages = agent_messages_for(
            &crate::mcp::tools(),
            &[],
            None,
            "how much did we sell?",
            &pinned,
        );
        let last = messages
            .as_array()
            .and_then(|items| items.last())
            .and_then(|item| item.get("content"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        assert!(last.contains("Pinned context"), "{last}");
        assert!(
            last.contains("Only count rows where status = 'paid'."),
            "{last}"
        );
    }

    #[test]
    fn pinned_tables_are_candidates_before_search_matches() {
        let pinned = full("gold", "shop", "sales");
        let searched = full("silver", "shop", "customers");
        let merged = merge_candidates(vec![pinned.clone()], vec![searched.clone(), pinned.clone()]);
        assert_eq!(merged, vec![pinned, searched]);
    }

    #[test]
    fn a_follow_up_keeps_the_previous_tables_when_the_new_words_match_none() {
        let previous = previous_turn();
        // "rewrite the query to find only org domains" names no table, so the search finds
        // none and the handler would otherwise answer `NO_TABLE`.
        let candidates = follow_up_candidates(Some(&previous), Vec::new());
        assert_eq!(candidates, previous.tables);
        // The model receives that table in its context, with the refinement.
        let docs = vec![json!({"description": "Rfam RNA databases"})];
        let context = context_of(&candidates, &docs, &[], &[]);
        let prompt = user_text_of(
            "rewrite the query to find only org domains",
            Some(&previous),
            &context,
            "",
        );
        assert!(
            prompt.contains("bronze.public_db.rnacentral_databases"),
            "{prompt}"
        );
        assert!(prompt.contains("Rfam RNA databases"), "{prompt}");
        // A new match is kept after the previous turn's tables, once.
        let found = vec![
            table("public_db", "rnacentral_databases"),
            table("public_db", "other"),
        ];
        let merged = follow_up_candidates(Some(&previous), found);
        assert_eq!(
            merged,
            vec![
                table("public_db", "rnacentral_databases"),
                table("public_db", "other")
            ]
        );
        // A plain question uses the search's answer unchanged.
        assert_eq!(
            follow_up_candidates(None, vec![table("public_db", "other")]),
            vec![table("public_db", "other")]
        );
    }

    #[test]
    fn a_follow_up_drops_a_previous_table_the_caller_cannot_read() {
        let previous = previous_turn();
        // The docs loop above turns a 403 or 404 documentation read into `Value::Null`.
        let (candidates, docs) = drop_unreadable(previous.tables.clone(), vec![Value::Null]);
        assert!(
            candidates.is_empty(),
            "an unreadable table stays in the prompt"
        );
        assert!(docs.is_empty());
        // A readable one survives with its documentation.
        let (candidates, docs) = drop_unreadable(
            previous.tables.clone(),
            vec![json!({"description": "Rfam"})],
        );
        assert_eq!(candidates, previous.tables);
        assert_eq!(docs.len(), 1);
        // With no other candidate the answer is `NO_TABLE`, exactly as the empty search is.
        let body = no_table_answer("default".into(), "qwen3-4b".into(), vec!["default".into()]);
        assert_eq!(body.sentence, NO_TABLE);
        assert_eq!(body.sql, None);
        assert_eq!(body.explain, "not_run");
    }

    // --- every catalog is searched, and a name in full wins (stardelt/stardelt#2364) ----

    fn full(catalog: &str, namespace: &str, table: &str) -> AskTable {
        AskTable {
            catalog: catalog.into(),
            namespace: namespace.into(),
            table: table.into(),
        }
    }

    #[test]
    fn a_question_naming_a_table_in_full_yields_it() {
        assert_eq!(
            qualified_names("how to query that table silver.shop.stg_customers?"),
            vec![full("silver", "shop", "stg_customers")]
        );
        // Lower case first, then the trailing punctuation.
        assert_eq!(
            qualified_names("Silver.Shop.Stg_Customers."),
            vec![full("silver", "shop", "stg_customers")]
        );
    }

    #[test]
    fn two_part_names_and_urls_are_not_tables() {
        assert!(qualified_names("see shop.orders or https://x.io/a").is_empty());
        assert!(qualified_names("gold.shop").is_empty());
        assert!(qualified_names("a.b.c.d").is_empty());
    }

    #[test]
    fn named_tables_come_first_and_duplicates_go() {
        let a = full("silver", "shop", "stg_customers");
        let b = full("gold", "shop", "sales");
        let c = full("bronze", "shop", "raw_sales");
        assert_eq!(
            merge_candidates(vec![a.clone()], vec![b.clone(), a.clone(), c.clone()]),
            vec![a, b, c]
        );
    }

    #[test]
    fn merge_stops_at_five() {
        let named: Vec<AskTable> = (0..3)
            .map(|i| full("silver", "shop", &format!("named_{i}")))
            .collect();
        let searched: Vec<AskTable> = (0..4)
            .map(|i| full("gold", "shop", &format!("found_{i}")))
            .collect();
        let merged = merge_candidates(named, searched);
        assert_eq!(merged.len(), CANDIDATES);
        assert_eq!(merged[0].table, "named_0");
        assert_eq!(merged[4].table, "found_1");
    }

    #[test]
    fn a_follow_up_puts_the_previous_statement_in_the_prompt() {
        let previous = previous_turn();
        let prompt = user_text_of("only org domains", Some(&previous), &json!([]), "");
        assert!(prompt.contains("Its statement:"), "{prompt}");
        assert!(prompt.contains(&previous.sql), "{prompt}");
        assert!(
            prompt.contains("The previous question: can you tell me what I can do here?"),
            "{prompt}"
        );
        assert!(
            prompt.contains(
                "The question below refines it; change that statement unless the question asks for something new."
            ),
            "{prompt}"
        );
        // The question still comes after the previous turn.
        assert!(
            prompt.find("The question: only org domains") > prompt.find("Its statement:"),
            "{prompt}"
        );
        // A plain question carries none of the previous turn.
        let plain = user_text_of("how many rows?", None, &json!([]), "");
        assert!(!plain.contains("Its statement:"));
        assert!(plain.starts_with("The question: how many rows?"));
    }

    #[tokio::test]
    async fn a_previous_statement_over_8000_characters_is_refused() {
        let body = json!({
            "question": "only org domains",
            "previous": {
                "question": "can you tell me what I can do here?",
                "sql": format!("SELECT {}", "x".repeat(8000)),
                "tables": [{"catalog": "bronze", "namespace": "public_db", "table": "rnacentral_databases"}]
            }
        });
        let (status, body, cache) =
            ask_body_call(&app(crate::router_tests::test_state()), body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            body["error"],
            json!("the previous statement is longer than 8000 characters")
        );
        assert_eq!(cache.as_deref(), Some("no-store"));
        // At the limit it is accepted: the request goes on to the state store's 503.
        let at_limit = json!({
            "question": "only org domains",
            "previous": {
                "question": "can you tell me what I can do here?",
                "sql": "x".repeat(8000),
                "tables": []
            }
        });
        let (status, _, _) = ask_body_call(&app(crate::router_tests::test_state()), at_limit).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn harness_config_route_serves_the_mcp_payload() {
        let app = Router::new()
            .route("/api/ask/harness", axum::routing::get(harness_config))
            .with_state(crate::router_tests::test_state());
        let response = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/api/ask/harness")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get("cache-control")
                .and_then(|value| value.to_str().ok()),
            Some("no-store")
        );
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body, crate::mcp::harness_config());
    }

    // --- the feedback route (slice b) -------------------------------------------------

    fn feedback_app(state: Arc<AppState>) -> Router {
        Router::new()
            .route("/api/ask/feedback", post(feedback))
            .with_state(state)
    }

    /// One `POST /api/ask/feedback`, its status and its body.
    async fn feedback_call(app: &Router, body: Value) -> (StatusCode, Value) {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/ask/feedback")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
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
    async fn a_vote_that_is_neither_up_nor_down_is_a_400() {
        let (status, body) = feedback_call(
            &feedback_app(crate::router_tests::test_state()),
            json!({"callId": 1, "vote": "sideways"}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], json!("a vote is up or down"));
    }

    #[tokio::test]
    async fn a_vote_without_a_state_store_is_a_503_and_does_not_panic() {
        let (status, body) = feedback_call(
            &feedback_app(crate::router_tests::test_state()),
            json!({"callId": 1, "vote": "up"}),
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            body["error"],
            json!("Ask needs Nova's database, and this installation has none")
        );
    }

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

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn a_vote_lands_on_the_callers_own_row_and_another_persons_id_is_a_404() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        let call = |sub: &'static str| crate::model_calls::Call {
            sub,
            group: None,
            feature: "ask",
            endpoint: "default",
            model: "qwen3-4b",
            tokens: crate::model_calls::Tokens {
                input: 10,
                output: 5,
                estimated: false,
            },
            latency_ms: 120,
            outcome: "ok",
            prompt: "how many rows?",
            answer: Some("{\"sql\": \"SELECT 1\", \"sentence\": \"One.\"}"),
        };
        // The id `/api/ask` would have answered as `callId`.
        let id = crate::model_calls::record(&pool, &call("alice"))
            .await
            .unwrap();
        let feedback_of = |id: i64| {
            sqlx::query_scalar::<_, Option<String>>("SELECT feedback FROM model_call WHERE id = $1")
                .bind(id)
                .fetch_one(&pool)
        };

        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let vote = |call_id: i64| json!({"callId": call_id, "vote": "down"});

        // Somebody else's id: a 404, and nothing is written.
        let response = feedback(
            State(Arc::clone(&state)),
            Some(axum::Extension(principal("bob"))),
            Json(serde_json::from_value(vote(id)).unwrap()),
        )
        .await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(feedback_of(id).await.unwrap(), None);

        // The caller's own id: a 204, and the row carries the vote.
        let response = feedback(
            State(Arc::clone(&state)),
            Some(axum::Extension(principal("alice"))),
            Json(serde_json::from_value(vote(id)).unwrap()),
        )
        .await;
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert_eq!(feedback_of(id).await.unwrap().as_deref(), Some("down"));
    }

    // --- the history route (slice c) --------------------------------------------------

    fn history_app(state: Arc<AppState>) -> Router {
        Router::new()
            .route("/api/ask/history", axum::routing::get(history))
            .with_state(state)
    }

    /// One `GET /api/ask/history`, its status, its body and its cache control.
    async fn history_call(app: &Router) -> (StatusCode, Value, Option<String>) {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/api/ask/history")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let cache = response
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
            cache,
        )
    }

    #[tokio::test]
    async fn a_history_without_a_state_store_is_a_503() {
        let (status, body, cache) =
            history_call(&history_app(crate::router_tests::test_state())).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            body["error"],
            json!("Ask needs Nova's database, and this installation has none")
        );
        assert_eq!(cache.as_deref(), Some("no-store"));
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn the_history_keeps_the_last_20_of_ones_own_conversations() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        sqlx::query("DELETE FROM ask_conversation")
            .execute(&pool)
            .await
            .unwrap();
        let answer_of = |question: &str| AskAnswer {
            endpoint: "default".into(),
            model: "qwen3-4b".into(),
            tried: vec!["default".into()],
            call_id: None,
            sql: Some("SELECT 1".into()),
            sentence: format!("the answer to {question}"),
            tables: Vec::new(),
            explain: "passed".into(),
            error: None,
            mode: "sql".into(),
            text: None,
            thinking: None,
            steps: Vec::new(),
            draft_sql: None,
            pending_action: None,
            budget: None,
            action_outcome: None,
            conversation_id: None,
        };
        // Twenty-one of alice's, then one of bob's.
        for number in 0..21 {
            let question = format!("alice question {number}");
            record_conversation(&pool, "alice", &question, None, &answer_of(&question)).await;
        }
        let bobs = "bob question 0";
        record_conversation(&pool, "bob", bobs, None, &answer_of(bobs)).await;

        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let as_person = |sub: &str| -> Router {
            Router::new()
                .route("/api/ask/history", axum::routing::get(history))
                .with_state(Arc::clone(&state))
                .layer(axum::Extension(principal(sub)))
        };

        // The retention is the table's, not the read's: alice keeps 20 rows.
        let stored = sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM ask_conversation WHERE sub = 'alice'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stored, 20);

        // Alice keeps exactly 20, newest first, and none of bob's.
        let (status, body, cache) = history_call(&as_person("alice")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(cache.as_deref(), Some("no-store"));
        let items = body.as_array().expect("a list of conversations");
        assert_eq!(items.len(), 20);
        assert_eq!(items[0]["question"], json!("alice question 20"));
        assert!(
            !body.to_string().contains(bobs),
            "bob's question is in alice's history: {body}"
        );

        // Bob sees his one, and none of alice's.
        let (status, body, _) = history_call(&as_person("bob")).await;
        assert_eq!(status, StatusCode::OK);
        let items = body.as_array().expect("a list of conversations");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["question"], json!(bobs));
    }

    // --- pinning and deleting (maintainer, 2026-11-28) --------------------------------

    /// One answer as `record_conversation` stores it.
    fn conversation_answer(question: &str) -> AskAnswer {
        AskAnswer {
            endpoint: "default".into(),
            model: "qwen3-4b".into(),
            tried: vec!["default".into()],
            call_id: None,
            sql: Some("SELECT 1".into()),
            sentence: format!("the answer to {question}"),
            tables: Vec::new(),
            explain: "passed".into(),
            error: None,
            mode: "sql".into(),
            text: None,
            thinking: None,
            steps: Vec::new(),
            draft_sql: None,
            pending_action: None,
            budget: None,
            action_outcome: None,
            conversation_id: None,
        }
    }

    /// The three history routes as one person sees them.
    fn conversation_app(state: Arc<AppState>, sub: &str) -> Router {
        Router::new()
            .route("/api/ask/history", axum::routing::get(history))
            .route("/api/ask/history/{id}/pin", axum::routing::put(history_pin))
            .route(
                "/api/ask/history/{id}",
                axum::routing::delete(history_delete),
            )
            .with_state(state)
            .layer(axum::Extension(principal(sub)))
    }

    /// One `PUT …/pin` (with a body) or `DELETE …` (without), its status and its body.
    async fn conversation_call(
        app: &Router,
        method: &str,
        uri: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let request = Request::builder().method(method).uri(uri);
        let request = match body {
            Some(body) => request
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
            None => request.body(Body::empty()).unwrap(),
        };
        let response = app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    /// One stored conversation's id.
    async fn conversation_id(pool: &sqlx::PgPool, sub: &str, question: &str) -> i64 {
        sqlx::query_scalar::<_, i64>(
            "SELECT id FROM ask_conversation WHERE sub = $1 AND question = $2",
        )
        .bind(sub)
        .bind(question)
        .fetch_one(pool)
        .await
        .unwrap()
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn a_stored_conversation_carries_its_proposal_and_its_outcome() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        sqlx::query("DELETE FROM ask_conversation")
            .execute(&pool)
            .await
            .unwrap();
        let statement = "INSERT INTO t VALUES (1)";
        let (action_id, expires_at) =
            crate::agent_actions::create(&pool, "alice", statement, "one row")
                .await
                .unwrap();

        // Alice's turn carries the proposal it made.
        let question = "insert one row into t";
        let mut answer = conversation_answer(question);
        answer.pending_action = Some(crate::agent_actions::PendingAction {
            id: action_id.clone(),
            statement: statement.into(),
            reason: "one row".into(),
            expires_at,
            steps: vec![],
        });
        record_conversation(&pool, "alice", question, None, &answer).await;
        let id = conversation_id(&pool, "alice", question).await;

        // The person decides: History reads the decision, not the proposal as it was made.
        sqlx::query("UPDATE agent_action SET status = 'approved', result = $2 WHERE id = $1::uuid")
            .bind(&action_id)
            .bind(json!({"row_count": 1}))
            .execute(&pool)
            .await
            .unwrap();

        let detail = conversation_detail(&pool, "alice", id)
            .await
            .unwrap()
            .expect("alice's conversation");
        let action = detail.turns[0]
            .answer
            .action
            .as_ref()
            .expect("the turn carries its proposal");
        assert_eq!(action.id, action_id);
        assert_eq!(action.status, "approved");
        assert_eq!(action.statement, statement);
        assert_eq!(action.result, Some(json!({"row_count": 1})));

        // Bob's turn points at alice's id: another person's proposal never shows.
        let bobs = "bob asks about t";
        let mut bobs_answer = conversation_answer(bobs);
        bobs_answer.pending_action = Some(crate::agent_actions::PendingAction {
            id: action_id.clone(),
            statement: statement.into(),
            reason: "one row".into(),
            expires_at: "2099-01-01T00:00:00Z".into(),
            steps: vec![],
        });
        record_conversation(&pool, "bob", bobs, None, &bobs_answer).await;
        let bobs_id = conversation_id(&pool, "bob", bobs).await;
        let detail = conversation_detail(&pool, "bob", bobs_id)
            .await
            .unwrap()
            .expect("bob's conversation");
        assert!(
            detail.turns[0].answer.action.is_none(),
            "alice's proposal is in bob's history"
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn a_stored_two_step_plan_keeps_its_steps_and_outcomes() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        sqlx::query("DELETE FROM ask_conversation")
            .execute(&pool)
            .await
            .unwrap();
        let steps = json!([
            {
                "kind": "sql",
                "sql": "INSERT INTO t VALUES (1)",
                "class": "data",
                "target": null,
                "argumentsSha256": "abc123",
            },
            {
                "kind": "tool",
                "tool": "pipeline_start",
                "arguments": {"pipeline": "ns/pipe"},
                "class": "data",
                "target": "pipeline ns/pipe",
                "argumentsSha256": "def456",
            },
        ]);
        let action_id: String = sqlx::query_scalar(
            "INSERT INTO agent_action (id, sub, statement, reason, steps, expires_at) \
              VALUES (gen_random_uuid(), 'alice', NULL, 'two steps', $1, \
              now() + make_interval(mins => 15)) RETURNING id::text",
        )
        .bind(steps)
        .fetch_one(&pool)
        .await
        .unwrap();

        // Alice's turn carries the two-step proposal it made.
        let question = "insert one row then run the pipeline";
        let mut answer = conversation_answer(question);
        answer.pending_action = Some(crate::agent_actions::PendingAction {
            id: action_id.clone(),
            statement: String::new(),
            reason: "two steps".into(),
            expires_at: "2099-01-01T00:00:00Z".into(),
            steps: vec![],
        });
        record_conversation(&pool, "alice", question, None, &answer).await;
        let id = conversation_id(&pool, "alice", question).await;

        // The person approves: History reads both steps with their outcomes.
        sqlx::query("UPDATE agent_action SET status = 'approved', result = $2 WHERE id = $1::uuid")
            .bind(&action_id)
            .bind(json!({"steps": [{"status": "ran", "detail": 1}, {"status": "ran", "detail": "ns/pipe"}]}))
            .execute(&pool)
            .await
            .unwrap();

        let detail = conversation_detail(&pool, "alice", id)
            .await
            .unwrap()
            .expect("alice's conversation");
        let action = detail.turns[0]
            .answer
            .action
            .as_ref()
            .expect("the turn carries its plan");
        assert_eq!(action.id, action_id);
        assert_eq!(action.status, "approved");
        assert_eq!(action.steps.len(), 2, "both plan steps");
        assert_eq!(action.steps[0].kind, "sql");
        assert_eq!(
            action.steps[0].sql.as_deref(),
            Some("INSERT INTO t VALUES (1)")
        );
        assert_eq!(action.steps[1].kind, "tool");
        assert_eq!(action.steps[1].tool.as_deref(), Some("pipeline_start"));
        assert_eq!(
            action.result,
            Some(
                json!({"steps": [{"status": "ran", "detail": 1}, {"status": "ran", "detail": "ns/pipe"}]})
            )
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn a_pinned_conversation_survives_the_prune() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        sqlx::query("DELETE FROM ask_conversation")
            .execute(&pool)
            .await
            .unwrap();
        let kept = "alice question to keep";
        record_conversation(&pool, "alice", kept, None, &conversation_answer(kept)).await;
        let id = conversation_id(&pool, "alice", kept).await;

        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let app = conversation_app(Arc::clone(&state), "alice");
        let (status, body) = conversation_call(
            &app,
            "PUT",
            &format!("/api/ask/history/{id}/pin"),
            Some(json!({"pinned": true})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["pinned"], json!(true));
        assert_eq!(body["question"], json!(kept));

        // Twenty-one more answers: the prune keeps the newest 20 unpinned, and never the pinned one.
        for number in 0..21 {
            let question = format!("alice question {number}");
            record_conversation(
                &pool,
                "alice",
                &question,
                None,
                &conversation_answer(&question),
            )
            .await;
        }

        let (status, body, _) = history_call(&app).await;
        assert_eq!(status, StatusCode::OK);
        let items = body.as_array().expect("a list of conversations");
        assert_eq!(items.len(), 21, "20 unpinned and the pinned one: {body}");
        assert_eq!(items[0]["question"], json!(kept), "pinned first: {body}");
        assert_eq!(items[0]["pinned"], json!(true));
        assert_eq!(items[1]["question"], json!("alice question 20"));
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn another_persons_history_row_is_not_found() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        sqlx::query("DELETE FROM ask_conversation")
            .execute(&pool)
            .await
            .unwrap();
        let question = "alice question 0";
        record_conversation(
            &pool,
            "alice",
            question,
            None,
            &conversation_answer(question),
        )
        .await;
        let id = conversation_id(&pool, "alice", question).await;

        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let bob = conversation_app(Arc::clone(&state), "bob");
        let (status, body) = conversation_call(
            &bob,
            "PUT",
            &format!("/api/ask/history/{id}/pin"),
            Some(json!({"pinned": true})),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], json!("no such conversation"));
        let (status, body) =
            conversation_call(&bob, "DELETE", &format!("/api/ask/history/{id}"), None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], json!("no such conversation"));

        // Bob touched nothing of alice's, and an id that does not exist is the same 404.
        let pinned = sqlx::query_scalar::<_, bool>(
            "SELECT pinned FROM ask_conversation WHERE sub = 'alice' AND id = $1",
        )
        .bind(id)
        .fetch_optional(&pool)
        .await
        .unwrap();
        assert_eq!(
            pinned,
            Some(false),
            "bob's pin or delete touched alice's row"
        );
        let alice = conversation_app(Arc::clone(&state), "alice");
        let (status, _) =
            conversation_call(&alice, "DELETE", "/api/ask/history/999999", None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn the_twenty_first_pin_is_refused() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        sqlx::query("DELETE FROM ask_conversation")
            .execute(&pool)
            .await
            .unwrap();
        for number in 0..20 {
            let question = format!("alice question {number}");
            record_conversation(
                &pool,
                "alice",
                &question,
                None,
                &conversation_answer(&question),
            )
            .await;
        }

        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let app = conversation_app(Arc::clone(&state), "alice");
        for number in 0..20 {
            let id = conversation_id(&pool, "alice", &format!("alice question {number}")).await;
            let (status, _) = conversation_call(
                &app,
                "PUT",
                &format!("/api/ask/history/{id}/pin"),
                Some(json!({"pinned": true})),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "pin {number}");
        }

        // A 21st unpinned conversation stays (20 is the prune's limit for unpinned rows) and
        // cannot be pinned.
        let extra = "alice question extra";
        record_conversation(&pool, "alice", extra, None, &conversation_answer(extra)).await;
        let id = conversation_id(&pool, "alice", extra).await;
        let (status, body) = conversation_call(
            &app,
            "PUT",
            &format!("/api/ask/history/{id}/pin"),
            Some(json!({"pinned": true})),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(
            body["error"],
            json!("at most 20 conversations can be pinned; unpin one first")
        );

        // Unpinning one makes room.
        let first = conversation_id(&pool, "alice", "alice question 0").await;
        let (status, _) = conversation_call(
            &app,
            "PUT",
            &format!("/api/ask/history/{first}/pin"),
            Some(json!({"pinned": false})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = conversation_call(
            &app,
            "PUT",
            &format!("/api/ask/history/{id}/pin"),
            Some(json!({"pinned": true})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
    }

    // --- conversations (#2466) ---------------------------------------------------------

    /// The four conversation routes as one person sees them.
    fn conversations_app(state: Arc<AppState>, sub: &str) -> Router {
        Router::new()
            .route("/api/ask/conversations", axum::routing::get(conversations))
            .route(
                "/api/ask/conversations/{id}",
                axum::routing::get(conversation),
            )
            .route(
                "/api/ask/conversations/{id}/pin",
                axum::routing::put(conversation_pin),
            )
            .route(
                "/api/ask/conversations/{id}",
                axum::routing::delete(conversation_delete),
            )
            .with_state(state)
            .layer(axum::Extension(principal(sub)))
    }

    #[test]
    fn steps_without_rows_drops_rows() {
        let steps = vec![crate::ask_agent::AskStep {
            tool: "sql_read".into(),
            arguments: json!({"sql": "SELECT 1"}),
            summary: "sql_read: 1 row".into(),
            rows: Some(json!([["a"]])),
            columns: Some(json!(["a"])),
        }];
        let stored = steps_without_rows(&steps);
        assert_eq!(
            stored,
            json!([{
                "tool": "sql_read",
                "arguments": {"sql": "SELECT 1"},
                "summary": "sql_read: 1 row",
                "columns": ["a"],
            }]),
            "the tool, its arguments, its line and its column names; never the rows"
        );
        assert_eq!(steps_without_rows(&[]), json!([]));
        // History serves the step with `rows: null`: no query result is ever stored.
        assert_eq!(steps_with_null_rows(&stored)[0]["rows"], Value::Null);
        assert_eq!(steps_with_null_rows(&Value::Null), json!([]));
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn a_follow_up_joins_its_conversation() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        sqlx::query("DELETE FROM ask_conversation")
            .execute(&pool)
            .await
            .unwrap();
        let first = record_conversation(
            &pool,
            "alice",
            "how many orders came in?",
            None,
            &conversation_answer("how many orders came in?"),
        )
        .await
        .expect("the first turn is stored");
        let second = record_conversation(
            &pool,
            "alice",
            "and last week?",
            Some(first),
            &conversation_answer("and last week?"),
        )
        .await
        .expect("the follow-up is stored");
        assert_eq!(second, first, "a follow-up joins the conversation it names");

        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let app = conversations_app(Arc::clone(&state), "alice");
        let (status, list) = conversation_call(&app, "GET", "/api/ask/conversations", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            list.as_array().expect("a list").len(),
            1,
            "one conversation"
        );
        assert_eq!(list[0]["id"], json!(first));
        assert_eq!(list[0]["title"], json!("how many orders came in?"));
        assert_eq!(list[0]["turns"], json!(2));
        assert_eq!(list[0]["pinned"], json!(false));

        let (status, detail) = conversation_call(
            &app,
            "GET",
            &format!("/api/ask/conversations/{first}"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(detail["id"], json!(first));
        let turns = detail["turns"].as_array().expect("the turns");
        assert_eq!(turns.len(), 2);
        assert_eq!(turns[0]["question"], json!("how many orders came in?"));
        assert_eq!(turns[1]["question"], json!("and last week?"));
        assert_eq!(turns[1]["answer"]["endpoint"], json!("default"));
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn another_persons_conversation_is_not_found() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        sqlx::query("DELETE FROM ask_conversation")
            .execute(&pool)
            .await
            .unwrap();
        let question = "alice question 0";
        record_conversation(
            &pool,
            "alice",
            question,
            None,
            &conversation_answer(question),
        )
        .await
        .unwrap();
        let id = sqlx::query_scalar::<_, i64>(
            "SELECT conversation_id FROM ask_conversation WHERE sub = 'alice'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();

        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let bob = conversations_app(Arc::clone(&state), "bob");
        let (status, body) =
            conversation_call(&bob, "GET", &format!("/api/ask/conversations/{id}"), None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], json!("no such conversation"));
        let (status, body) = conversation_call(
            &bob,
            "PUT",
            &format!("/api/ask/conversations/{id}/pin"),
            Some(json!({"pinned": true})),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], json!("no such conversation"));
        let (status, body) = conversation_call(
            &bob,
            "DELETE",
            &format!("/api/ask/conversations/{id}"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], json!("no such conversation"));

        // Bob touched nothing of alice's, and an id that does not exist is the same 404.
        let pinned = sqlx::query_scalar::<_, bool>(
            "SELECT pinned FROM ask_conversation WHERE sub = 'alice' AND conversation_id = $1",
        )
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(!pinned, "bob's pin or delete touched alice's rows");
        let alice = conversations_app(Arc::clone(&state), "alice");
        let (status, _) =
            conversation_call(&alice, "GET", "/api/ask/conversations/999999", None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn prune_keeps_twenty_conversations_not_twenty_rows() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        sqlx::query("DELETE FROM ask_conversation")
            .execute(&pool)
            .await
            .unwrap();
        // The oldest conversation holds three turns; twenty newer ones hold one each.
        let old = record_conversation(
            &pool,
            "alice",
            "an old question",
            None,
            &conversation_answer("an old question"),
        )
        .await
        .unwrap();
        for number in 0..2 {
            let question = format!("an old follow-up {number}");
            let same = record_conversation(
                &pool,
                "alice",
                &question,
                Some(old),
                &conversation_answer(&question),
            )
            .await;
            assert_eq!(same, Some(old));
        }
        let stored_rows = sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM ask_conversation WHERE sub = 'alice' AND conversation_id = $1",
        )
        .bind(old)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stored_rows, 3, "three turns, three rows");

        for number in 0..20 {
            let question = format!("alice question {number}");
            record_conversation(
                &pool,
                "alice",
                &question,
                None,
                &conversation_answer(&question),
            )
            .await;
        }

        // Twenty conversations stay, and the old one goes with all three of its rows.
        let kept = sqlx::query_scalar::<_, i64>(
            "SELECT count(DISTINCT conversation_id) FROM ask_conversation WHERE sub = 'alice'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(kept, 20);
        let rows = sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM ask_conversation WHERE sub = 'alice'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(rows, 20, "twenty one-turn conversations, not twenty rows");
        let old_rows = sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM ask_conversation WHERE sub = 'alice' AND conversation_id = $1",
        )
        .bind(old)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(old_rows, 0, "every row of the pruned conversation is gone");
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn pin_marks_every_turn() {
        use crate::db::test_support::migrated_pool;

        let pool = migrated_pool().await;
        sqlx::query("DELETE FROM ask_conversation")
            .execute(&pool)
            .await
            .unwrap();
        let question = "how many orders came in?";
        let id = record_conversation(
            &pool,
            "alice",
            question,
            None,
            &conversation_answer(question),
        )
        .await
        .unwrap();
        let follow_up = "and last week?";
        record_conversation(
            &pool,
            "alice",
            follow_up,
            Some(id),
            &conversation_answer(follow_up),
        )
        .await
        .unwrap();

        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let app = conversations_app(Arc::clone(&state), "alice");
        let (status, body) = conversation_call(
            &app,
            "PUT",
            &format!("/api/ask/conversations/{id}/pin"),
            Some(json!({"pinned": true})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["pinned"], json!(true));
        assert_eq!(body["turns"].as_array().expect("the turns").len(), 2);

        let pinned = sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM ask_conversation WHERE sub = 'alice' AND pinned",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(pinned, 2, "every turn of the conversation is pinned");

        // The list agrees, and a 21st pinned conversation is refused.
        let (_, list) = conversation_call(&app, "GET", "/api/ask/conversations", None).await;
        assert_eq!(list[0]["pinned"], json!(true));
        for number in 0..19 {
            let question = format!("alice question {number}");
            let held = record_conversation(
                &pool,
                "alice",
                &question,
                None,
                &conversation_answer(&question),
            )
            .await
            .unwrap();
            let (status, _) = conversation_call(
                &app,
                "PUT",
                &format!("/api/ask/conversations/{held}/pin"),
                Some(json!({"pinned": true})),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "pin {number} of nineteen more");
        }

        let one_more = "alice question one more";
        let one_more_id = record_conversation(
            &pool,
            "alice",
            one_more,
            None,
            &conversation_answer(one_more),
        )
        .await
        .unwrap();
        let (status, body) = conversation_call(
            &app,
            "PUT",
            &format!("/api/ask/conversations/{one_more_id}/pin"),
            Some(json!({"pinned": true})),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(
            body["error"],
            json!("at most 20 conversations can be pinned; unpin one first")
        );
    }

    #[test]
    fn a_question_of_100_characters_uses_the_every_word_search() {
        assert!(every_word_search(&"a".repeat(100)));
    }

    #[test]
    fn a_longer_question_skips_it() {
        assert!(!every_word_search(&"a".repeat(101)));
    }

    #[test]
    fn characters_not_bytes_count() {
        assert!(every_word_search(&"ä".repeat(100)));
    }

    // --- the drafted statement (#2436) -------------------------------------------------

    #[test]
    fn draft_sql_of_takes_the_last_insert_block() {
        let text = "I cannot run it, but here is the statement:\n\
                    ```sql\nINSERT INTO bronze.shop.customers VALUES (1, 'a')\n```\n\
                    Or, all at once:\n\
                    ```SQL\nINSERT INTO bronze.shop.customers VALUES (2, 'b')\n```\n\
                    Review it and run it in the SQL editor.";
        assert_eq!(
            draft_sql_of(text).as_deref(),
            Some("INSERT INTO bronze.shop.customers VALUES (2, 'b')")
        );
    }

    #[test]
    fn draft_sql_of_ignores_a_select_block() {
        let text = "Here is how you would look:\n```sql\nSELECT * FROM bronze.shop.customers\n```";
        assert_eq!(draft_sql_of(text), None);
    }

    #[test]
    fn draft_sql_of_skips_leading_comments() {
        let text = "```sql\n-- add the new customers\n-- one row each\nUPDATE bronze.shop.customers SET segment = 'retail' WHERE id = 1\n```";
        assert_eq!(
            draft_sql_of(text).as_deref(),
            Some(
                "-- add the new customers\n-- one row each\nUPDATE bronze.shop.customers SET segment = 'retail' WHERE id = 1"
            )
        );
    }

    #[test]
    fn draft_sql_of_without_a_block_is_none() {
        assert_eq!(
            draft_sql_of("I cannot change data; my tools are read-only."),
            None
        );
    }

    #[test]
    fn tool_value_names_the_missing_scope() {
        let body = json!({"error": "insufficient_scope", "required_scope": "stardelt:write"});
        let value = tool_value("table_documentation_update", &body);
        assert!(
            value
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("")
                .contains("stardelt:write"),
            "{value}"
        );
    }

    #[test]
    fn tool_value_names_the_write_limit() {
        let body = json!({"error": "too_many_requests", "limit": 5, "window_seconds": 3600, "scope": "stardelt:write"});
        let value = tool_value("table_documentation_update", &body);
        assert!(
            value
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("")
                .contains("5 write calls"),
            "{value}"
        );
    }

    #[test]
    fn tool_value_never_answers_an_empty_text() {
        let value = tool_value("notebook_read", &Value::Null);
        assert!(
            value
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("")
                .contains("no reason"),
            "{value}"
        );
        let body = json!({"result": {"content": [{"type": "text", "text": "{\"a\":1}"}]}});
        assert_eq!(tool_value("notebook_read", &body), json!({"a": 1}));
    }

    fn test_sub(tag: &str) -> String {
        format!(
            "ask-cont-{tag}-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        )
    }

    /// One answer for `update_continuation_turn` tests, carrying the pending action id.
    fn continuation_body(pending_id: &str, text: &str) -> AskAnswer {
        AskAnswer {
            endpoint: "default".into(),
            model: "qwen3-4b".into(),
            tried: vec!["default".into()],
            call_id: None,
            sql: Some("SELECT 1".into()),
            sentence: text.into(),
            tables: Vec::new(),
            explain: "not_run".into(),
            error: None,
            mode: "agent".into(),
            text: Some(text.into()),
            thinking: None,
            steps: vec![crate::ask_agent::AskStep {
                tool: "sql_read".into(),
                arguments: json!({"sql": "SELECT 1"}),
                summary: "sql_read: 1 rows".into(),
                rows: None,
                columns: None,
            }],
            draft_sql: None,
            pending_action: Some(crate::agent_actions::PendingAction {
                id: pending_id.into(),
                statement: String::new(),
                reason: "why".into(),
                expires_at: "2026-12-21T12:00:00Z".into(),
                steps: vec![],
            }),
            budget: Some(crate::ask_agent::TaskBudgetStatus {
                limits: crate::ask_agent::TaskBudget::inline(),
                used: crate::ask_agent::TaskUsage {
                    model_calls: 2,
                    tool_calls: 1,
                    proposals: 1,
                    elapsed_seconds: 3,
                },
            }),
            action_outcome: Some(crate::agent_actions::ActionAnswer {
                status: "approved".into(),
                result: Some(json!({"steps": []})),
            }),
            conversation_id: None,
        }
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn update_continuation_turn_updates_the_same_row() {
        let pool = crate::db::test_support::migrated_pool().await;
        let sub = test_sub("update");
        let approved = "5c1f1a2e-0000-4000-8000-000000000011";
        let next = "5c1f1a2e-0000-4000-8000-000000000012";
        let first = continuation_body(approved, "proposed");
        let conversation = record_conversation(&pool, &sub, "create the table", None, &first)
            .await
            .expect("the first turn is stored");
        let mut second = continuation_body(next, "read-back done");
        second.steps.push(crate::ask_agent::AskStep {
            tool: "sql_read".into(),
            arguments: json!({"sql": "SELECT count(*) FROM t"}),
            summary: "sql_read: 1 rows".into(),
            rows: None,
            columns: None,
        });
        let updated = update_continuation_turn(&pool, &sub, approved, &second)
            .await
            .expect("the same row is updated")
            .expect("one row matched");
        assert_eq!(updated, conversation);
        let row: (i64, Option<String>, String, Option<String>) = sqlx::query_as(
            "SELECT count(*) OVER (), text, sentence, action_id::text FROM ask_conversation \
             WHERE sub = $1 AND conversation_id = $2",
        )
        .bind(&sub)
        .bind(conversation)
        .fetch_one(&pool)
        .await
        .expect("one row");
        assert_eq!(
            row.0, 1,
            "the continuation updated the same row, not a new one"
        );
        assert_eq!(row.1.as_deref(), Some("read-back done"));
        assert_eq!(row.2, "read-back done");
        assert_eq!(row.3.as_deref(), Some(next));
        let steps: (Value,) = sqlx::query_as(
            "SELECT steps FROM ask_conversation WHERE sub = $1 AND conversation_id = $2",
        )
        .bind(&sub)
        .bind(conversation)
        .fetch_one(&pool)
        .await
        .expect("the updated row");
        assert_eq!(steps.0.as_array().map(Vec::len), Some(2), "combined steps");
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn update_continuation_turn_inserts_when_no_row_matches() {
        let pool = crate::db::test_support::migrated_pool().await;
        let sub = test_sub("insert");
        let approved = "5c1f1a2e-0000-4000-8000-000000000021";
        let body = continuation_body(approved, "fallback");
        assert!(
            update_continuation_turn(&pool, &sub, approved, &body)
                .await
                .expect("the query ran")
                .is_none(),
            "no row matched the approved action"
        );
        let inserted = record_conversation(&pool, &sub, "create the table", None, &body)
            .await
            .expect("fallback inserts a new row");
        let (count, text): (i64, Option<String>) = sqlx::query_as(
            "SELECT count(*) OVER (), text FROM ask_conversation WHERE sub = $1 AND conversation_id = $2",
        )
        .bind(&sub)
        .bind(inserted)
        .fetch_one(&pool)
        .await
        .expect("one row");
        assert_eq!(count, 1);
        assert_eq!(text.as_deref(), Some("fallback"));
    }
}
