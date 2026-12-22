//! Ask's agent loop — slice 1 of stardelt/stardelt#2344 (stardelt/stardelt#2365).
//!
//! In agent mode Ask talks to the model over several turns, offering it the platform's
//! **read** MCP tools (#3263: metadata writes are plan steps, never offered directly).
//! Ask mode is a read-only agent: it offers the read tools only, and no proposal
//! (`openai_tools`, #2874).
//! The rules of this module:
//!
//! - **By class, as the person.** Only a tool whose `_meta["stardelt.io/class"]` is `read` is
//!   offered; a `metadata` tool (a documentation, eval or notebook write) is never offered
//!   directly either — it is a plan step (#3263). A `data`, `destructive` or `execute` tool —
//!   and a tool with no class at all — is never offered directly: `pipeline_start` is `data`,
//!   and in Agent mode the data and destructive tools are reached only as the steps of a plan
//!   (#2876). A call
//!   naming anything else is answered to the model with [`not_available`] and is never run. The
//!   caller runs the tools with that person's own `Principal` and the read scope; the loop
//!   here only decides *which* call is allowed, never as whom it runs.
//! - **A write is visible.** A write call's step list line reads `wrote: <tool> <target>`, so
//!   the person sees what changed and where.
//! - **Bounded.** At most [`MAX_MODEL_CALLS`] model calls per task, the endpoint's
//!   `maxToolCalls` tool calls ([`MAX_TOOL_CALLS`] by default), [`MAX_PROPOSALS`]
//!   proposals and [`MAX_TASK_MINUTES`] minutes, and every tool result is cut to
//!   [`MAX_TOOL_RESULT_CHARS`] characters before it goes back to the model.
//! - **Rows follow the endpoint.** When the endpoint's `sendRows` is off, a `sql_read`
//!   result reaches the model as its columns and row count only ([`without_rows`]), and when
//!   the endpoint's `sendLogs` is off, a `pipeline_task_log` result as its line count only
//!   ([`without_log_text`]); with `sendAggregates`, a one-row, one-column `sql_read` result reaches the model whole; the person
//!   still sees the rows in the step list.
//!
//! The loop is generic over the three calls it makes, so the tests drive it with closures and
//! need no network and no cluster.

use std::future::Future;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::agent_actions::{PROPOSE_TOOL, PendingAction};
use crate::model_chat::{Answer, ChatError};

/// How many model calls one task may make (D3).
pub(crate) const MAX_MODEL_CALLS: usize = 16;
/// How many tool calls one task may make when the endpoint names no cap (D3).
pub(crate) const MAX_TOOL_CALLS: usize = 24;
/// How many minutes one task may run.
pub(crate) const MAX_TASK_MINUTES: usize = 10;
/// The longest tool result that goes back to the model (D3).
pub(crate) const MAX_TOOL_RESULT_CHARS: usize = 8_000;
/// How many rows of a `sql_read` the answer keeps for the panel (D5).
const STEP_ROWS: usize = 50;
/// The last message the model gets when the tool cap is reached (D3).
pub(crate) const ANSWER_NOW: &str = "You have used every tool call this task allows. Answer now in words with what you have. Name only checks you made with the tool calls above, and say plainly what you could not check.";
/// How many times one task may reach `propose`: one proposal and two re-proposals.
pub(crate) const MAX_PROPOSALS: usize = 3;
/// How many model calls one managed-pod task may make.
pub(crate) const POD_MAX_MODEL_CALLS: usize = 60;
/// How many tool calls one managed-pod task may make.
pub(crate) const POD_MAX_TOOL_CALLS: usize = 120;
/// How many times one managed-pod task may reach `propose`.
pub(crate) const POD_MAX_PROPOSALS: usize = 10;
/// How many minutes one managed-pod task may run.
pub(crate) const POD_MAX_TASK_MINUTES: usize = 120;
/// The message the model gets after the third refused proposal.
pub(crate) const PROPOSALS_SPENT: &str =
    "You have proposed three plans and each was refused. Answer now in words with what you have.";
/// The message the model gets when its final answer hands over a write instead of proposing it.
pub(crate) const WRITE_INTENT_NUDGE: &str =
    "You can propose this yourself with propose_actions; do it now.";
/// The error the model hears when it calls `propose_actions` past the proposal limit.
const USED_ALL_PROPOSALS: &str =
    "you have used all 3 plan attempts this task; answer in words with what you have";
/// What the model hears beside a permission refusal.
pub(crate) const PERMISSION_HINT: &str = "Permission denied: call my_access to see which catalogs and namespaces the person may write, then propose the step in one of them; when none is writable, say which groups may write it.";
/// What the model hears beside a missing table, column or name.
pub(crate) const NOT_FOUND_HINT: &str = "Not found: call catalog_search with part of the name to see the closest tables, use one of the names it returns, and catalog_describe a table before naming its columns.";
/// What the model hears beside a step that cannot be proposed.
pub(crate) const NOT_PLANNABLE_HINT: &str = "This step cannot be proposed: propose the plannable tool or operation that does it (propose_actions lists them), or give the person the SQL to run in the SQL editor.";
/// What the model hears when its tool or proposal budget is spent.
pub(crate) const BUDGET_HINT: &str = "Answer now in words with what you have; name only checks you made with the tool calls above, and say plainly what you could not check.";

/// Whether a final answer hands over a write: a fenced code block that is a change or
/// destructive statement, or a phrase telling the person to run it themselves.
pub(crate) fn write_intent(text: &str) -> bool {
    let lower = text.to_lowercase();
    if [
        "run this yourself",
        "run it yourself",
        "run the sql yourself",
    ]
    .iter()
    .any(|phrase| lower.contains(phrase))
    {
        return true;
    }
    let mut body: Vec<&str> = Vec::new();
    let mut in_block = false;
    for line in text.lines() {
        if line.trim().starts_with("```") {
            if in_block {
                let statement = body.join("\n");
                if let Ok((class, _, _)) = crate::sql_class::statement_class(&statement)
                    && matches!(
                        class,
                        crate::sql_class::Class::Change | crate::sql_class::Class::Destructive
                    )
                {
                    return true;
                }
                body.clear();
                in_block = false;
            } else {
                in_block = true;
            }
        } else if in_block {
            body.push(line);
        }
    }
    false
}

/// The next step for an error the model just got, from its wording alone (#3728 decision 2).
/// Permission comes first: `no such pipeline, or it is not visible to you` is a refusal, not a
/// missing name. `None` when the sentence names no class.
pub(crate) fn recovery_hint(error: &str) -> Option<&'static str> {
    let lower = error.to_lowercase();
    let has = |needles: &[&str]| needles.iter().any(|needle| lower.contains(needle));
    if has(&[
        "you may not write",
        "you cannot write",
        "you cannot browse",
        "you may not run",
        "proposed only by an administrator",
        "access denied",
        "not visible to you",
    ]) {
        return Some(PERMISSION_HINT);
    }
    if has(&[
        "not found",
        "does not exist",
        "no such",
        "cannot be resolved",
        "unknown table",
        "unknown column",
    ]) {
        return Some(NOT_FOUND_HINT);
    }
    if has(&[
        "cannot be part of a plan",
        "cannot be planned in production",
        "cannot be proposed",
        "access is managed on the catalog resource",
        "read statements run directly with sql_read",
        "one statement only",
    ]) {
        return Some(NOT_PLANNABLE_HINT);
    }
    if has(&["budget", "spent", "every tool call this task allows"]) {
        return Some(BUDGET_HINT);
    }
    None
}

/// The result the model hears with a `hint` beside its `error` when [`recovery_hint`] knows
/// the class; unchanged otherwise.
fn with_hint(result: Value) -> Value {
    let Some(hint) = result
        .get("error")
        .and_then(Value::as_str)
        .and_then(recovery_hint)
    else {
        return result;
    };
    let mut result = result;
    if let Some(object) = result.as_object_mut() {
        object.insert("hint".to_string(), json!(hint));
    }
    result
}
/// The line the server adds to an answer the tool cap cut short (#3113): the person must
/// know the answer may be incomplete, whatever the model wrote.
pub(crate) fn stopped_at_cap(max_tool_calls: usize) -> String {
    format!(
        "I stopped after {max_tool_calls} tool calls, so this answer may be incomplete; ask a narrower follow-up to go on."
    )
}
/// What the model hears when it calls a tool that is not in its menu: the tool, its class,
/// the mode, the rule and what would allow it (#3100 slice 2, #3215). `tool_class` is the
/// class `mcp::tools()` publishes.
pub(crate) fn not_available(name: &str) -> String {
    if name.is_empty() {
        return "the call named no tool; call one of the tools you were offered".to_string();
    }
    match crate::mcp::tool_class(name) {
        "read" => format!(
            "{name} is a read tool (class read) offered in Ask mode and in Agent mode alike, but it is not in this conversation's tool list; this is a fault of the platform, not of the person's permissions: say so, and do not retry"
        ),
        "metadata" => format!(
            "{name} writes documentation, an eval, a notebook or a dashboard (class metadata); in Agent mode propose it as a step of propose_actions, in Ask mode the person makes this change"
        ),
        "data" => format!(
            "{name} changes data (class data); in Ask mode and in Agent mode alike this assistant cannot call it directly, the person starts it from the Pipelines page"
        ),
        _ => format!(
            "{name} is not a tool this assistant has in Ask mode or in Agent mode (unknown name, or class destructive or execute); use only the tools you were offered"
        ),
    }
}
/// How the model is told what `propose_actions` does (#2877, #3263), built from the plan lists.
fn propose_description() -> String {
    let tools = crate::agent_actions::PLAN_TOOLS.join(", ");
    let operations = crate::agent_actions::PLAN_OPERATIONS
        .iter()
        .map(|(name, _)| *name)
        .collect::<Vec<_>>()
        .join(", ");
    let body_operations = crate::agent_actions::PLAN_BODY_OPERATIONS
        .iter()
        .map(|(name, _)| *name)
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "Propose a plan of 1 to 5 steps, SQL first: anything you can say in SQL, propose as SQL, one complete statement per SQL step as {{\"sql\": \"…\"}}. A SQL step is in one of three classes: change (INSERT, UPDATE, DELETE with WHERE, MERGE, CREATE TABLE … AS) runs after the person approves; destructive (DROP, TRUNCATE, DELETE without WHERE, ALTER … DROP, CREATE OR REPLACE over an existing object) shows the step red and the person must type the object's name, must name its catalog, and on a production catalog only an administrator may propose it; never (GRANT, REVOKE and role/access statements) is refused with `access is managed on the Catalog resource, not with SQL`, and a statement that cannot be parsed is refused with `this statement cannot be proposed`; say the refusal's sentence and do not retry it. Then tool steps as {{\"tool\": \"<tool>\", \"arguments\": {{…}}}} with a tool from [{tools}] and that tool's arguments, and the person's own buttons as {{\"operation\": \"<operationId>\", \"path\": {{…}}}} from [{operations}]. A button that takes a JSON body carries it as `body`: one of [{body_operations}]; call operation_schema with the operation for the body's shape first. Creating a pipeline, a stream or a namespace, backfilling a pipeline, stopping or resuming a stream, ensuring a compute group, recording an eval run, uploading a file into a table and transferring a table are non-destructive writes the person's own buttons make: propose them as {{\"operation\": \"…\", \"path\": {{…}}, \"body\": {{…}}}} and call operation_schema with the operation first for the body's shape. Nothing runs: the person sees the steps and approves or rejects them once, and approval runs them in order, as the person. You may call this at most 3 times per task; a refusal explains why and what to do next."
    )
}
/// The parameters of `propose_actions`.
fn propose_parameters() -> Value {
    let dashboard = crate::mcp::dashboard_apply_schema()["properties"]["dashboard"].clone();
    json!({
        "type": "object",
        "properties": {
            "steps": {
                "type": "array",
                "minItems": 1,
                "maxItems": 5,
                "description": format!(
                    "The ordered steps. Each is {{\"sql\": \"…\"}}, a tool step as {{\"tool\": \"<tool>\", \"arguments\": {{…}}}} with a tool from [{}], or one of the person's buttons as {{\"operation\": \"<operationId>\", \"path\": {{…}}}}; a body-carrying operation carries `body`, whose shape operation_schema answers.",
                    crate::agent_actions::PLAN_TOOLS.join(", ")
                ),
                "items": {
                    "type": "object",
                    "properties": {
                        "sql": {
                            "type": "string",
                            "description": "One complete Trino SQL statement — a change or a destructive statement. Look the table's columns up first.",
                        },
                        "tool": {
                            "type": "string",
                            "description": format!(
                                "The MCP tool for a tool step: {}.",
                                crate::agent_actions::PLAN_TOOLS.join(", ")
                            ),
                            "enum": crate::agent_actions::PLAN_TOOLS,
                        },
                        "operation": {
                            "type": "string",
                            "description": "For an API step instead of sql or tool: the operation the person's button calls.",
                            "enum": crate::agent_actions::PLAN_OPERATIONS.iter().chain(crate::agent_actions::PLAN_BODY_OPERATIONS).map(|(name, _)| *name).collect::<Vec<_>>(),
                        },
                        "path": {
                            "type": "object",
                            "description": "An API step's path parameters by name, for example {\"namespace\": \"stardelt\", \"name\": \"shop-1-bronze\"}; look them up with platform_read or pipeline_runs first.",
                        },
                        "query": {
                            "type": "object",
                            "description": "An API step's query parameters by name",
                        },
                        "body": {
                            "type": "object",
                            "description": format!(
                                "An API step's JSON request body, required for these operations that take one: {}; call operation_schema with the operation for its shape",
                                crate::agent_actions::PLAN_BODY_OPERATIONS
                                    .iter()
                                    .map(|(name, _)| *name)
                                    .collect::<Vec<_>>()
                                    .join(", ")
                            ),
                        },
                        "arguments": {
                            "type": "object",
                            "description": "The tool's own arguments, for example {\"pipeline\": \"demo/shop-1-bronze\"} or {\"catalog\": \"bronze\", \"namespace\": \"shop\", \"table\": \"customers\", \"description\": \"…\"}. For dashboard_apply: {\"dashboard\": {\"kind\": \"Dashboard\", \"title\": \"…\", \"slug\": \"…\", \"datasets\": [{\"name\": \"daily\", \"table\": \"gold.shop.daily_revenue\"}], \"charts\": [{\"name\": \"Revenue\", \"dataset\": \"daily\", \"type\": \"line\", \"x\": \"order_date\", \"metrics\": [\"SUM(revenue)\"]}], \"layout\": [[\"Revenue\"]]}, \"reason\": \"…\"}",
                            "properties": {
                                "pipeline": {
                                    "type": "string",
                                    "description": "The pipeline as <namespace>/<name>.",
                                },
                                "dashboard": dashboard,
                                "reason": {
                                    "type": "string",
                                    "description": "dashboard_apply only: one sentence, why the dashboard is created or changed",
                                },
                            },
                        },
                    },
                },
            },
            "reason": {
                "type": "string",
                "description": "Why this plan, in one sentence, for the person who approves it.",
            },
        },
        "required": ["steps", "reason"],
    })
}

/// One tool call an agent answer made, for the panel (D5).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AskStep {
    /// The MCP tool the model called.
    pub tool: String,
    /// The arguments it passed, as sent.
    #[schema(value_type = Object)]
    pub arguments: Value,
    /// One line for the step list, for example `sql_read: 12 rows`.
    pub summary: String,
    /// At most 50 rows of a `sql_read`, for the panel only; `null` for every other tool.
    #[schema(value_type = Option<Vec<Vec<Value>>>)]
    pub rows: Option<Value>,
    /// The column names of a sql_read result, in order; null for every other tool.
    #[schema(value_type = Option<Vec<String>>)]
    pub columns: Option<Value>,
}

/// The task budget's limits: model calls, tool calls, proposals and minutes one task may use.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TaskBudget {
    /// At most this many model calls per task.
    pub max_model_calls: usize,
    /// At most this many tool calls per task.
    pub max_tool_calls: usize,
    /// At most this many plan proposals per task.
    pub max_proposals: usize,
    /// At most this many minutes one task may run.
    pub max_minutes: usize,
}

impl TaskBudget {
    /// The inline Agent loop's budget: 16 model calls, 24 tool calls, 3 proposals, 10 minutes.
    pub(crate) fn inline() -> Self {
        Self {
            max_model_calls: MAX_MODEL_CALLS,
            max_tool_calls: MAX_TOOL_CALLS,
            max_proposals: MAX_PROPOSALS,
            max_minutes: MAX_TASK_MINUTES,
        }
    }

    /// The managed-pod harness budget: 60 model calls, 120 tool calls, 10 proposals, 120 minutes.
    pub(crate) fn pod() -> Self {
        Self {
            max_model_calls: POD_MAX_MODEL_CALLS,
            max_tool_calls: POD_MAX_TOOL_CALLS,
            max_proposals: POD_MAX_PROPOSALS,
            max_minutes: POD_MAX_TASK_MINUTES,
        }
    }
}

/// What a task has used so far.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TaskUsage {
    pub model_calls: usize,
    pub tool_calls: usize,
    pub proposals: usize,
    /// Whole seconds since the task started.
    pub elapsed_seconds: u64,
}

/// One task budget snapshot: its limits and the usage so far.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TaskBudgetStatus {
    pub limits: TaskBudget,
    pub used: TaskUsage,
}

fn snapshot(budget: &TaskBudget, usage: &TaskUsage, started_at: Instant) -> TaskBudgetStatus {
    let mut used = usage.clone();
    used.elapsed_seconds = started_at.elapsed().as_secs();
    TaskBudgetStatus {
        limits: budget.clone(),
        used,
    }
}

/// What the loop ended with.
pub(crate) struct AgentOutcome {
    /// The model's answer in words; `None` when it never answered without a tool call.
    pub text: Option<String>,
    /// The tool calls it made, in order.
    pub steps: Vec<AskStep>,
    /// The last `sql_read` statement it ran, for "Open in SQL editor".
    pub last_sql: Option<String>,
    /// The data change the model proposed and the person has not decided on (D3 of #2417);
    /// the turn ended there and nothing ran.
    pub pending: Option<PendingAction>,
    /// The task budget snapshot at the end of the turn.
    pub budget: TaskBudgetStatus,
    /// The conversation messages after the loop, ready to continue the task.
    pub messages: Vec<Value>,
}

/// The MCP tool list as an OpenAI `tools` array: the tools whose class (`_meta`) is `read`
/// (`writes` stays for the callers that still pass it; metadata tools are plan steps since
/// #3263 and are never offered directly). `data`,
/// `destructive` and `execute` tools are never offered directly, and a tool with no class is
/// refused: in Agent mode those are reached only as the steps of a plan (#2876). With
/// `propose`, `propose_actions` is offered too, in every stage: it runs nothing, and the
/// person's approval is the gate (#2877). Ask mode offers the read tools only, and no
/// proposal (#2874). A tool without `_meta` falls back to `mcp::tool_class` by name, so a
/// class-`read` tool the person may call runs in both modes whichever list built the menu
/// (#3215); the class system is unchanged.
pub(crate) fn openai_tools(mcp_tools: &Value, writes: bool, propose: bool) -> Value {
    let mut tools: Vec<Value> = mcp_tools
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[])
        .iter()
        .filter(|tool| {
            let name = tool.get("name").and_then(Value::as_str).unwrap_or_default();
            // The harness configuration reads the prompt itself; offering it would waste a
            // tool call on a model's own instructions. Inline chat handles approval
            // continuations automatically, so `proposal_status` stays external-only.
            if name == "harness_config" || name == "proposal_status" {
                return false;
            }
            let class = tool
                .pointer("/_meta/stardelt.io~1class")
                .and_then(Value::as_str)
                .unwrap_or_else(|| crate::mcp::tool_class(name));
            match class {
                "read" => true,
                "metadata" => writes,
                _ => false,
            }
        })
        .filter_map(|tool| {
            let name = tool.get("name")?.as_str()?;
            Some(json!({
                "type": "function",
                "function": {
                    "name": name,
                    "description": tool.get("description").cloned().unwrap_or(Value::Null),
                    "parameters": tool
                        .get("inputSchema")
                        .cloned()
                        .unwrap_or_else(|| json!({"type": "object"})),
                },
            }))
        })
        .collect();
    if propose {
        tools.push(json!({
            "type": "function",
            "function": {
                "name": PROPOSE_TOOL,
                "description": propose_description(),
                "parameters": propose_parameters(),
            },
        }));
    }
    Value::Array(tools)
}

/// Whether `name` is one of the tools the model was offered (D2). A write tool is never in
/// that list, so it is never allowed.
pub(crate) fn allowed(name: &str, offered: &Value) -> bool {
    offered
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[])
        .iter()
        .any(|tool| tool.pointer("/function/name").and_then(Value::as_str) == Some(name))
}

/// A tool result cut to `max_chars` characters of its JSON (D3). Under the limit it is
/// returned unchanged; past it the model gets the prefix and `truncated: true`.
pub(crate) fn cut(result: Value, max_chars: usize) -> Value {
    let text = serde_json::to_string(&result).unwrap_or_else(|_| "null".into());
    if text.chars().count() <= max_chars {
        return result;
    }
    let kept: String = text.chars().take(max_chars).collect();
    json!({ "truncated": true, "text": kept })
}

/// The number of rows a `sql_read` result holds. `QueryResult` serializes `row_count`; a
/// hand-built answer may say `rowCount`; a bare list of `rows` is counted. Never a silent `0`
/// for an answer that has rows.
fn row_count_of(result: &Value) -> u64 {
    result
        .get("row_count")
        .and_then(Value::as_u64)
        .or_else(|| result.get("rowCount").and_then(Value::as_u64))
        .or_else(|| {
            result
                .get("rows")
                .and_then(Value::as_array)
                .map(|rows| rows.len() as u64)
        })
        .unwrap_or(0)
}

/// A `sql_read` result without its rows, for an endpoint whose `sendRows` is off (D4).
pub(crate) fn without_rows(result: &Value) -> Value {
    // A failed statement carries Nova's own sentence, never rows: the model needs it to
    // correct the statement (the same rule as `without_log_text`).
    if result.get("error").is_some() {
        return result.clone();
    }
    json!({
        "columns": result.get("columns").cloned().unwrap_or_else(|| json!([])),
        "rowCount": row_count_of(result),
        "truncated": result.get("truncated").cloned().unwrap_or(Value::Null),
        "note": "rows are not sent to this model (sendRows is off); rowCount is the number of rows the query returned",
    })
}

/// Apply the endpoint's `sendRows`/`sendAggregates` policy to a `sql_read`-shaped result.
pub(crate) fn with_rows_policy(result: Value, send_rows: bool, send_aggregates: bool) -> Value {
    if send_rows || (send_aggregates && one_value(&result)) {
        result
    } else {
        without_rows(&result)
    }
}

/// A `sql_read` result that holds one value: one column and one row of one cell, no error
/// (#3112). Only such a result may reach a model whose `sendAggregates` is on.
pub(crate) fn one_value(result: &Value) -> bool {
    if result.get("error").is_some() {
        return false;
    }
    let columns = result
        .get("columns")
        .and_then(Value::as_array)
        .map(Vec::len);
    let rows = result.get("rows").and_then(Value::as_array);
    matches!(
        (
            columns,
            rows.map(Vec::len),
            rows.and_then(|r| r.first())
                .and_then(Value::as_array)
                .map(Vec::len)
        ),
        (Some(1), Some(1), Some(1))
    )
}

/// A `pipeline_task_log` result without its text, for an endpoint whose `sendLogs` is off
/// (#2678, #3100): a task that prints a DataFrame puts row values into its log. The model learns how
/// long the log is and how to read on; `pipeline_run` gives it the task's state. An error
/// answer is kept, because it carries Nova's own sentence, not the log.
pub(crate) fn without_log_text(result: &Value) -> Value {
    if result.get("error").is_some() {
        return result.clone();
    }
    json!({
        "lineCount": result.get("lines").and_then(Value::as_array).map(Vec::len),
        "nextToken": result.get("nextToken").cloned().unwrap_or(Value::Null),
        "truncated": result.get("truncated").cloned().unwrap_or(Value::Null),
        "note": "the log text is not sent to this model (sendLogs is off); pipeline_run names each task's state",
    })
}

/// What the model hears instead of an `expected` field it may not read.
const EXPECTED_WITHHELD: &str = "the expected answer is not sent to this model";

/// A list of evals or verified queries without their `expected` field. An eval's expected
/// answer is the key its run is compared with: a model that reads it can copy it into its
/// answer, so the Agent never sees it. A verified query's expected rows are query results, so
/// they reach a model only when its endpoint's `sendRows` is on. An error answer is kept, as
/// it carries Nova's own sentence; anything else that is not a list (a result `mcp` cut and
/// could not hand back as JSON) fails closed and becomes the note alone.
pub(crate) fn without_expected(result: &Value) -> Value {
    if result.get("error").is_some() {
        return result.clone();
    }
    let Some(items) = result.as_array() else {
        return json!({ "note": EXPECTED_WITHHELD });
    };
    Value::Array(
        items
            .iter()
            .map(|item| {
                let mut item = item.clone();
                if let Some(object) = item.as_object_mut()
                    && object.remove("expected").is_some()
                {
                    object.insert("expected".to_string(), json!(EXPECTED_WITHHELD));
                }
                item
            })
            .collect(),
    )
}

/// One line for the step list. `sql_read` reports its row count; a write says `wrote: <tool>
/// <target>` so the person sees what changed; a read tool names the table or the argument it
/// looked at.
fn summary_of(name: &str, arguments: &Value, result: &Value) -> String {
    if name == "sql_read" {
        let rows = row_count_of(result);
        return format!("sql_read: {rows} rows");
    }
    let part = |key: &str| arguments.get(key).and_then(Value::as_str);
    let target = if let (Some(namespace), Some(table)) = (part("namespace"), part("table")) {
        Some(format!("{namespace}.{table}"))
    } else if let (Some(group), Some(notebook)) = (part("group"), part("name")) {
        Some(format!("{group}/{notebook}"))
    } else {
        ["catalog", "query", "pipeline", "id"]
            .iter()
            .find_map(|key| part(key))
            .map(str::to_string)
    };
    if crate::mcp::required_scope(name) == crate::mcp::WRITE_SCOPE {
        return match target {
            Some(target) => format!("wrote: {name} {target}"),
            None => format!("wrote: {name}"),
        };
    }
    match target {
        Some(target) => format!("{name}: {target}"),
        None => name.to_string(),
    }
}

/// The column names of a `sql_read` result, in order: each entry's `name`, or the entry
/// itself when the engine answered a bare string (D1).
fn columns_of(result: &Value) -> Option<Value> {
    let columns = result.get("columns")?.as_array()?;
    Some(Value::Array(
        columns
            .iter()
            .map(|column| match column {
                Value::String(name) => Value::String(name.clone()),
                other => other
                    .get("name")
                    .and_then(Value::as_str)
                    .map(|name| Value::String(name.to_string()))
                    .unwrap_or(Value::Null),
            })
            .collect(),
    ))
}

/// The rows of a `sql_read` the panel keeps, at most [`STEP_ROWS`].
fn rows_of(result: &Value) -> Option<Value> {
    let rows = result.get("rows")?.as_array()?;
    Some(Value::Array(rows.iter().take(STEP_ROWS).cloned().collect()))
}

/// The agent loop: ask the model, run the tools it asks for, until it answers in words or a
/// cap is reached (D2, D3).
///
/// `model(messages, with_tools)` is one chat call; `tool(name, arguments)` runs one tool and
/// answers its JSON result; `propose(steps, reason)` checks the plan's steps, `EXPLAIN`s them
/// and stores the plan and answers it, or the sentence the model hears (#2877). All
/// three are closures so the tests drive the loop without a network.
/// `on_step` hears every step as it is pushed, before the model is asked again: the streaming
/// route sends it on, and `/api/ask` passes a no-op (D2 of stardelt/stardelt#2418).
// sendRows and sendLogs travel together; a params struct is later work if run() grows again (architect decision 2026-12-10 on #3187)
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run<M, T, P, MF, TF, PF>(
    mut model: M,
    mut tool: T,
    mut propose: P,
    messages: Value,
    offered: &Value,
    send_rows: bool,
    send_logs: bool,
    send_aggregates: bool,
    budget: TaskBudget,
    mut usage: TaskUsage,
    started_at: Instant,
    mut on_budget: impl FnMut(&TaskBudgetStatus),
    mut on_step: impl FnMut(&AskStep),
) -> Result<AgentOutcome, ChatError>
where
    M: FnMut(Value, bool) -> MF,
    MF: Future<Output = Result<Answer, ChatError>>,
    T: FnMut(String, Value) -> TF,
    TF: Future<Output = Value>,
    P: FnMut(Value, String) -> PF,
    PF: Future<Output = Result<PendingAction, String>>,
{
    let mut messages: Vec<Value> = messages.as_array().cloned().unwrap_or_default();
    let mut steps: Vec<AskStep> = Vec::new();
    let mut last_sql: Option<String> = None;
    let mut pending: Option<PendingAction> = None;
    let mut asked_final = false;
    let mut nudged = false;
    let mut text: Option<String> = None;
    let deadline = Duration::from_secs(budget.max_minutes as u64 * 60);
    on_budget(&snapshot(&budget, &usage, started_at));

    'turn: loop {
        if usage.model_calls >= budget.max_model_calls {
            break;
        }
        if started_at.elapsed() >= deadline {
            break;
        }
        let with_tools = usage.tool_calls < budget.max_tool_calls;
        let answer = model(Value::Array(messages.clone()), with_tools).await?;
        usage.model_calls += 1;
        on_budget(&snapshot(&budget, &usage, started_at));
        messages.push(answer.message.clone());
        let calls: Vec<Value> = answer
            .message
            .get("tool_calls")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        // A call naming a write tool or an unknown one is answered, never run — and with the
        // tools withdrawn there is nothing left to run at all.
        if calls.is_empty() || !with_tools {
            let words = answer.content.trim();
            if calls.is_empty()
                && with_tools
                && !nudged
                && usage.proposals == 0
                && allowed(PROPOSE_TOOL, offered)
                && write_intent(words)
                && usage.model_calls < budget.max_model_calls
            {
                nudged = true;
                messages.push(json!({"role": "user", "content": WRITE_INTENT_NUDGE}));
                continue 'turn;
            }
            text = (!words.is_empty()).then(|| words.to_string());
            break;
        }
        let mut calls = calls.into_iter();
        while let Some(call) = calls.next() {
            if usage.tool_calls >= budget.max_tool_calls {
                break;
            }
            let name = call
                .pointer("/function/name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let arguments = call
                .pointer("/function/arguments")
                .and_then(Value::as_str)
                .and_then(|text| serde_json::from_str::<Value>(text).ok())
                .unwrap_or(Value::Null);
            let id = call.get("id").cloned().unwrap_or(Value::Null);
            // A proposal never goes through a tool: Ask checks and stores the plan and
            // ends the turn, and nothing runs (#2877).
            if name == PROPOSE_TOOL && allowed(&name, offered) {
                if usage.proposals >= budget.max_proposals {
                    let heard = json!({ "error": USED_ALL_PROPOSALS, "hint": BUDGET_HINT });
                    messages.push(json!({
                        "role": "tool",
                        "tool_call_id": id,
                        "content": cut(with_hint(heard), MAX_TOOL_RESULT_CHARS).to_string(),
                    }));
                    continue;
                }
                usage.proposals += 1;
                let reason = arguments
                    .get("reason")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .trim()
                    .to_string();
                let steps = arguments.get("steps").cloned().unwrap_or(Value::Null);
                match propose(steps, reason).await {
                    Ok(action) => {
                        let words = answer.content.trim();
                        text = (!words.is_empty()).then(|| words.to_string());
                        messages.push(json!({
                            "role": "tool",
                            "tool_call_id": id,
                            "content": cut(
                                json!({
                                    "ok": true,
                                    "id": &action.id,
                                    "expiresAt": &action.expires_at,
                                }),
                                MAX_TOOL_RESULT_CHARS,
                            )
                            .to_string(),
                        }));
                        // Parallel calls in the same assistant message still need one tool
                        // reply each, or the continuation's next model call is refused.
                        for rest in calls {
                            let rest_id = rest.get("id").cloned().unwrap_or(Value::Null);
                            messages.push(json!({
                                "role": "tool",
                                "tool_call_id": rest_id,
                                "content": cut(
                                    json!({"error": "the task paused for approval; this call did not run"}),
                                    MAX_TOOL_RESULT_CHARS,
                                )
                                .to_string(),
                            }));
                        }
                        pending = Some(action);
                        on_budget(&snapshot(&budget, &usage, started_at));
                        break 'turn;
                    }
                    Err(sentence) => {
                        let heard = with_hint(json!({ "error": sentence }));
                        messages.push(json!({
                            "role": "tool",
                            "tool_call_id": id,
                            "content": cut(heard, MAX_TOOL_RESULT_CHARS).to_string(),
                        }));
                        if usage.proposals >= budget.max_proposals {
                            messages.push(json!({ "role": "user", "content": PROPOSALS_SPENT }));
                        }
                        on_budget(&snapshot(&budget, &usage, started_at));
                        continue;
                    }
                }
            }
            let result = if name.is_empty() || !allowed(&name, offered) {
                with_hint(json!({ "error": not_available(&name) }))
            } else {
                usage.tool_calls += 1;
                let raw = tool(name.clone(), arguments.clone()).await;
                if name == "sql_read" {
                    last_sql = arguments
                        .get("sql")
                        .and_then(Value::as_str)
                        .map(str::to_string);
                }
                // The person sees a step the moment the tool returned (D2 of #2418): it is
                // pushed, then handed to the caller's callback, before the model goes on.
                let step = AskStep {
                    summary: summary_of(&name, &arguments, &raw),
                    rows: (name == "sql_read").then(|| rows_of(&raw)).flatten(),
                    columns: (name == "sql_read").then(|| columns_of(&raw)).flatten(),
                    tool: name.clone(),
                    arguments: arguments.clone(),
                };
                steps.push(step.clone());
                on_step(&step);
                let result = with_hint(match name.as_str() {
                    "sql_read" => with_rows_policy(raw, send_rows, send_aggregates),
                    "pipeline_task_log" if !send_logs => without_log_text(&raw),
                    "evals" => without_expected(&raw),
                    "verified_queries" if !send_rows => without_expected(&raw),
                    _ => raw,
                });
                on_budget(&snapshot(&budget, &usage, started_at));
                result
            };
            messages.push(json!({
                "role": "tool",
                "tool_call_id": id,
                "content": cut(result, MAX_TOOL_RESULT_CHARS).to_string(),
            }));
        }
        if usage.tool_calls >= budget.max_tool_calls && !asked_final {
            asked_final = true;
            messages.push(json!({ "role": "user", "content": ANSWER_NOW }));
        }
    }
    // The cap cut the task short: say so after the model's words (#3113).
    if asked_final {
        text = text.map(|words| format!("{words}\n\n{}", stopped_at_cap(budget.max_tool_calls)));
    }
    let final_budget = snapshot(&budget, &usage, started_at);
    Ok(AgentOutcome {
        text,
        steps,
        last_sql,
        pending,
        budget: final_budget,
        messages,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    /// The MCP tools the endpoint offers: three read tools and the one data tool, each with
    /// the class `mcp::tools()` publishes (#2876).
    fn mcp_tools() -> Value {
        json!([
            {
                "name": "catalog_search",
                "description": "Find tables by name",
                "inputSchema": {"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]},
                "annotations": {"readOnlyHint": true, "destructiveHint": false},
                "_meta": {"stardelt.io/class": "read"},
            },
            {
                "name": "sql_read",
                "description": "Run one read-only statement",
                "inputSchema": {"type": "object", "properties": {"sql": {"type": "string"}}, "required": ["sql"]},
                "annotations": {"readOnlyHint": true, "destructiveHint": false},
                "_meta": {"stardelt.io/class": "read"},
            },
            {
                "name": "table_documentation",
                "description": "What a table means",
                "inputSchema": {"type": "object", "properties": {"namespace": {"type": "string"}, "table": {"type": "string"}}, "required": ["namespace", "table"]},
                "annotations": {"readOnlyHint": true, "destructiveHint": false},
                "_meta": {"stardelt.io/class": "read"},
            },
            {
                "name": "pipeline_start",
                "description": "Start one run",
                "inputSchema": {"type": "object", "properties": {"pipeline": {"type": "string"}, "reason": {"type": "string"}}, "required": ["pipeline", "reason"]},
                "annotations": {"readOnlyHint": false, "destructiveHint": true},
                "_meta": {"stardelt.io/class": "data"},
            },
        ])
    }

    /// One assistant message that asks for a tool.
    fn tool_call(name: &str, arguments: Value) -> Answer {
        Answer {
            content: String::new(),
            message: json!({
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "id": "call-1",
                    "type": "function",
                    "function": {"name": name, "arguments": arguments.to_string()},
                }],
            }),
            usage: None,
            finish_reason: None,
            thinking: None,
            latency_ms: 1,
        }
    }

    /// One assistant message that answers in words.
    fn words(text: &str) -> Answer {
        Answer {
            content: text.to_string(),
            message: json!({"role": "assistant", "content": text}),
            usage: None,
            finish_reason: None,
            thinking: None,
            latency_ms: 1,
        }
    }

    /// The loop's outcome, or the failure's sentence (the error carries no `Debug`).
    fn outcome_of(result: Result<AgentOutcome, ChatError>) -> AgentOutcome {
        match result {
            Ok(outcome) => outcome,
            Err(ChatError::Refused(message) | ChatError::Transport(message)) => {
                panic!("the loop failed: {message}")
            }
        }
    }

    /// A `sql_read` result as `mcp::call_tool` answers it.
    fn sql_result() -> Value {
        json!({
            "columns": [{"name": "id", "type": "bigint"}, {"name": "name", "type": "varchar"}],
            "rows": [[1, "a"], [2, "b"]],
            "row_count": 2,
            "query_id": "q-1",
            "stats": null,
            "truncated": false,
        })
    }

    /// A `propose` the tests that are not about proposals use: if the model ever reaches it,
    /// the loop hears a sentence instead of storing anything.
    fn refuse_proposals()
    -> impl FnMut(Value, String) -> std::future::Ready<Result<PendingAction, String>> {
        move |_steps: Value, _reason: String| {
            std::future::ready(Err("a proposal was not expected here".to_string()))
        }
    }

    /// Run the loop with the inline budget defaults, empty usage, a fresh start and no budget callback.
    #[allow(clippy::too_many_arguments)]
    async fn run_inline<M, T, P, MF, TF, PF>(
        model: M,
        tool: T,
        propose: P,
        messages: Value,
        offered: &Value,
        send_rows: bool,
        send_logs: bool,
        send_aggregates: bool,
        max_tool_calls: usize,
        on_step: impl FnMut(&AskStep),
    ) -> Result<AgentOutcome, ChatError>
    where
        M: FnMut(Value, bool) -> MF,
        MF: Future<Output = Result<Answer, ChatError>>,
        T: FnMut(String, Value) -> TF,
        TF: Future<Output = Value>,
        P: FnMut(Value, String) -> PF,
        PF: Future<Output = Result<PendingAction, String>>,
    {
        let budget = TaskBudget {
            max_tool_calls,
            ..TaskBudget::inline()
        };
        run(
            model,
            tool,
            propose,
            messages,
            offered,
            send_rows,
            send_logs,
            send_aggregates,
            budget,
            TaskUsage::default(),
            Instant::now(),
            |_| {},
            on_step,
        )
        .await
    }

    #[test]
    fn openai_tools_offers_only_read_only_tools() {
        let offered = openai_tools(&mcp_tools(), false, true);
        let names: Vec<&str> = offered
            .as_array()
            .expect("a list")
            .iter()
            .filter_map(|tool| tool.pointer("/function/name").and_then(Value::as_str))
            .collect();
        assert_eq!(
            names,
            vec![
                "catalog_search",
                "sql_read",
                "table_documentation",
                "propose_actions"
            ],
            "the write tool must not be offered; the proposal tool always is"
        );
        // The shape is OpenAI's: the schema moves under `function.parameters`.
        let search = &offered[0];
        assert_eq!(search["type"], json!("function"));
        assert_eq!(
            search["function"]["description"],
            json!("Find tables by name")
        );
        assert_eq!(
            search["function"]["parameters"]["properties"]["query"]["type"],
            json!("string")
        );
        assert!(!allowed("pipeline_start", &offered));
        assert!(allowed("sql_read", &offered));
    }

    #[test]
    fn ask_mode_offers_reads_only() {
        let list = json!([
            {
                "name": "sql_read",
                "description": "Run one read-only statement",
                "inputSchema": {"type": "object"},
                "annotations": {"readOnlyHint": true},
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
        // Ask mode: the read tool only. No metadata write, and no proposal either.
        let offered = openai_tools(&list, false, false);
        assert!(allowed("sql_read", &offered));
        assert!(
            !allowed("table_documentation_update", &offered),
            "{offered}"
        );
        assert!(!allowed("pipeline_start", &offered));
        assert!(
            !allowed(PROPOSE_TOOL, &offered),
            "Ask mode offers no proposal"
        );
        // Agent mode outside production: the non-destructive write and the proposal join.
        let offered = openai_tools(&list, true, true);
        assert!(allowed("sql_read", &offered));
        assert!(allowed("table_documentation_update", &offered));
        assert!(!allowed("pipeline_start", &offered));
        assert!(allowed(PROPOSE_TOOL, &offered));
    }

    #[test]
    fn writes_are_offered_only_outside_production() {
        let tools = crate::mcp::tools();
        // A development stage: the non-destructive writes are offered, the destructive one is not.
        let offered = openai_tools(&tools, true, true);
        assert!(allowed("notebook_save", &offered));
        assert!(allowed("table_documentation_update", &offered));
        assert!(!allowed("pipeline_start", &offered));
        // Production (or a client that asked for reads): neither write is offered.
        let offered = openai_tools(&tools, false, true);
        assert!(!allowed("notebook_save", &offered));
        assert!(!allowed("table_documentation_update", &offered));
        assert!(!allowed("pipeline_start", &offered));
        // Every read tool is offered either way.
        assert!(allowed("notebooks_list", &offered));
        assert!(allowed("notebook_read", &offered));
        // dashboard_apply is never offered directly; the proposal's enum names it (#3060).
        assert!(!allowed("dashboard_apply", &offered));
        let propose = propose_parameters();
        let tools = propose
            .pointer("/properties/steps/items/properties/tool/enum")
            .and_then(Value::as_array)
            .expect("the tool enum");
        assert!(tools.contains(&json!("dashboard_apply")), "{propose}");
    }

    #[test]
    fn propose_parameters_carry_the_dashboard_file_format() {
        let parameters = propose_parameters();
        let arguments = &parameters["properties"]["steps"]["items"]["properties"]["arguments"];
        assert_eq!(
            arguments["properties"]["dashboard"],
            crate::mcp::dashboard_apply_schema()["properties"]["dashboard"],
            "the model must see the dashboard file format"
        );
        let description = arguments["description"]
            .as_str()
            .expect("the arguments description");
        assert!(
            description.contains("\"kind\": \"Dashboard\""),
            "the example must show a dashboard file: {description}"
        );
    }

    #[test]
    fn propose_lists_have_one_source_of_truth() {
        let parameters = propose_parameters();
        let item = &parameters["properties"]["steps"]["items"]["properties"];
        assert_eq!(
            item["tool"]["enum"],
            json!(crate::agent_actions::PLAN_TOOLS),
            "the tool enum must equal PLAN_TOOLS"
        );
        let expected_operations: Vec<&str> = crate::agent_actions::PLAN_OPERATIONS
            .iter()
            .chain(crate::agent_actions::PLAN_BODY_OPERATIONS)
            .map(|(name, _)| *name)
            .collect();
        assert_eq!(
            item["operation"]["enum"],
            json!(expected_operations),
            "the operation enum must equal the chained operation names"
        );
        let description = propose_description();
        for tool in crate::agent_actions::PLAN_TOOLS {
            assert!(
                description.contains(tool),
                "description lost tool {tool}: {description}"
            );
        }
        for (name, _) in crate::agent_actions::PLAN_OPERATIONS {
            assert!(
                description.contains(name),
                "description lost operation {name}: {description}"
            );
        }
        for (name, _) in crate::agent_actions::PLAN_BODY_OPERATIONS {
            assert!(
                description.contains(name),
                "description lost body operation {name}: {description}"
            );
        }
        for needle in ["destructive", "Catalog resource"] {
            assert!(
                description.contains(needle),
                "description lost {needle}: {description}"
            );
        }
        assert!(
            item["tool"]["description"]
                .as_str()
                .unwrap()
                .contains("dashboard_apply")
        );
    }

    #[test]
    fn propose_parameters_name_the_sql_classes() {
        let parameters = propose_parameters();
        let description =
            parameters["properties"]["steps"]["items"]["properties"]["sql"]["description"]
                .as_str()
                .expect("the sql description");
        for needle in ["change", "destructive", "columns"] {
            assert!(
                description.contains(needle),
                "the sql description lost {needle}: {description}"
            );
        }
    }

    #[test]
    fn propose_parameters_carry_a_body_operations_body() {
        let parameters = propose_parameters();
        let item = &parameters["properties"]["steps"]["items"]["properties"];
        let operations = item["operation"]["enum"]
            .as_array()
            .expect("the operation enum");
        assert!(
            operations.contains(&json!("saved_queries_create")),
            "a body operation is not plannable by the model: {parameters}"
        );
        assert_eq!(item["body"]["type"], json!("object"), "{parameters}");
        let description = item["body"]["description"]
            .as_str()
            .expect("the body description");
        assert!(description.contains("operation_schema"), "{description}");
        assert!(
            propose_description().contains("operation_schema"),
            "the proposal must point at operation_schema"
        );
    }

    #[test]
    fn propose_parameters_name_the_data_body_operations() {
        let parameters = propose_parameters();
        let operations =
            parameters["properties"]["steps"]["items"]["properties"]["operation"]["enum"]
                .as_array()
                .expect("the operation enum");
        for operation in ["pipelines_create", "streams_put"] {
            assert!(
                operations.contains(&json!(operation)),
                "a data body operation is not plannable by the model: {operation}: {parameters}"
            );
        }
        let description = propose_description();
        for operation in ["pipelines_create", "streams_put"] {
            assert!(
                description.contains(operation),
                "the proposal description lost {operation}: {description}"
            );
        }
    }

    #[test]
    fn a_data_tool_is_never_offered_directly() {
        let offered = openai_tools(&crate::mcp::tools(), true, true);
        let names: Vec<&str> = offered
            .as_array()
            .expect("a list")
            .iter()
            .filter_map(|tool| tool.pointer("/function/name").and_then(Value::as_str))
            .collect();
        assert!(
            !names.contains(&"pipeline_start"),
            "a data tool reached the model: {names:?}"
        );
        assert!(names.contains(&"notebook_save"), "{names:?}");
        // The fixture's data tool is refused with `writes` on, too.
        let offered = openai_tools(&mcp_tools(), true, true);
        assert!(!allowed("pipeline_start", &offered));

        // A tool of each kind a policy can refuse — `data`, `execute`, `destructive` — and one
        // that declares no class at all: only `read` and (with `writes`) `metadata` get through.
        let list = json!([
            {"name": "a_read", "_meta": {"stardelt.io/class": "read"}},
            {"name": "a_metadata", "_meta": {"stardelt.io/class": "metadata"}},
            {"name": "a_data", "_meta": {"stardelt.io/class": "data"}},
            {"name": "an_execute", "_meta": {"stardelt.io/class": "execute"}},
            {"name": "a_destructive", "_meta": {"stardelt.io/class": "destructive"}},
            {"name": "a_classless"},
        ]);
        for writes in [false, true] {
            let offered = openai_tools(&list, writes, false);
            assert!(allowed("a_read", &offered), "writes={writes}: {offered}");
            assert_eq!(
                allowed("a_metadata", &offered),
                writes,
                "writes={writes}: {offered}"
            );
            for name in ["a_data", "an_execute", "a_destructive", "a_classless"] {
                assert!(
                    !allowed(name, &offered),
                    "{name} reached writes={writes}: {offered}"
                );
            }
        }
    }

    #[test]
    fn a_write_step_says_wrote_and_where() {
        assert_eq!(
            summary_of(
                "notebook_save",
                &json!({"group": "demo", "name": "revenue.ipynb"}),
                &json!({"objectVersion": "v1"})
            ),
            "wrote: notebook_save demo/revenue.ipynb"
        );
        assert_eq!(
            summary_of(
                "table_documentation_update",
                &json!({"namespace": "gold", "table": "shop", "reason": "clarify"}),
                &json!({"ok": true})
            ),
            "wrote: table_documentation_update gold.shop"
        );
        // A read tool keeps its colon form.
        assert_eq!(
            summary_of("catalog_search", &json!({"query": "trips"}), &json!({})),
            "catalog_search: trips"
        );
    }

    #[tokio::test]
    async fn the_loop_runs_a_tool_and_answers_in_words() {
        let offered = openai_tools(&mcp_tools(), false, true);
        let mut answers = vec![
            tool_call("catalog_search", json!({"query": "trips"})),
            words("Two tables hold trips."),
        ]
        .into_iter();
        let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let model = {
            let seen = Arc::clone(&seen);
            move |messages: Value, _with_tools: bool| {
                seen.lock().expect("the log").push(messages);
                let answer = answers.next().expect("two prepared answers");
                async move { Ok(answer) }
            }
        };
        let ran: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
        let tool = {
            let ran = Arc::clone(&ran);
            move |name: String, arguments: Value| {
                ran.lock().expect("the log").push((name, arguments));
                async {
                    json!({"matches": [{"catalog": "warehouse", "namespace": "bronze", "table": "trips"}]})
                }
            }
        };
        let outcome = run_inline(
            model,
            tool,
            refuse_proposals(),
            json!([{"role": "user", "content": "what is in trips?"}]),
            &offered,
            true,
            true,
            false,
            MAX_TOOL_CALLS,
            |_| {},
        )
        .await;
        let outcome = outcome_of(outcome);

        assert_eq!(outcome.steps.len(), 1);
        assert_eq!(outcome.steps[0].tool, "catalog_search");
        assert_eq!(outcome.steps[0].summary, "catalog_search: trips");
        assert_eq!(outcome.steps[0].rows, None);
        assert_eq!(outcome.text.as_deref(), Some("Two tables hold trips."));
        assert_eq!(outcome.last_sql, None);
        assert_eq!(ran.lock().expect("the log").len(), 1);
        // The model's second call carries the tool's answer as a `tool` message.
        let second = seen.lock().expect("the log")[1].clone();
        let last = second
            .as_array()
            .expect("a list")
            .last()
            .expect("a message");
        assert_eq!(last["role"], json!("tool"));
        assert_eq!(last["tool_call_id"], json!("call-1"));
        assert!(
            last["content"]
                .as_str()
                .expect("a string")
                .contains("trips")
        );
    }

    /// D2 of stardelt/stardelt#2418: the streaming route shows each step as the tool returns,
    /// so the callback hears every step once, in the order the model made the calls.
    #[tokio::test]
    async fn on_step_is_called_once_per_tool_call_in_order() {
        let offered = openai_tools(&mcp_tools(), false, true);
        let mut answers = vec![
            tool_call("catalog_search", json!({"query": "trips"})),
            tool_call("sql_read", json!({"sql": "SELECT id, name FROM bronze.t"})),
            words("Two rows."),
        ]
        .into_iter();
        let model = move |_messages: Value, _with_tools: bool| {
            let answer = answers.next().expect("three prepared answers");
            async move { Ok(answer) }
        };
        let tool = |name: String, _arguments: Value| async move {
            if name == "sql_read" {
                sql_result()
            } else {
                json!({"matches": []})
            }
        };
        let heard: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&heard);
        let outcome = outcome_of(
            run_inline(
                model,
                tool,
                refuse_proposals(),
                json!([{"role": "user", "content": "what is in trips?"}]),
                &offered,
                true,
                true,
                false,
                MAX_TOOL_CALLS,
                |step: &AskStep| {
                    log.lock()
                        .expect("the log")
                        .push((step.tool.clone(), step.summary.clone()))
                },
            )
            .await,
        );

        assert_eq!(
            *heard.lock().expect("the log"),
            vec![
                (
                    "catalog_search".to_string(),
                    "catalog_search: trips".to_string()
                ),
                ("sql_read".to_string(), "sql_read: 2 rows".to_string()),
            ],
            "one call per tool call, in order"
        );
        // The callback is a report, never a second source: the answer keeps the same steps.
        assert_eq!(outcome.steps.len(), 2);
        assert_eq!(outcome.steps[1].rows, Some(json!([[1, "a"], [2, "b"]])));
    }

    #[tokio::test]
    async fn a_sql_read_step_keeps_the_column_names() {
        let offered = openai_tools(&mcp_tools(), false, true);
        let mut answers = vec![
            tool_call(
                "sql_read",
                json!({"sql": "SELECT country, count(*) n FROM t"}),
            ),
            words("Two countries."),
        ]
        .into_iter();
        let model = move |_messages: Value, _with_tools: bool| {
            let answer = answers.next().expect("two prepared answers");
            async move { Ok(answer) }
        };
        let tool = |_name: String, _arguments: Value| async {
            json!({
                "columns": [{"name": "country", "type": "varchar"}, {"name": "n", "type": "bigint"}],
                "rows": [["US", 412]],
                "row_count": 1,
            })
        };
        let outcome = outcome_of(
            run_inline(
                model,
                tool,
                refuse_proposals(),
                json!([{"role": "user", "content": "which countries?"}]),
                &offered,
                true,
                true,
                false,
                MAX_TOOL_CALLS,
                |_| {},
            )
            .await,
        );

        assert_eq!(outcome.steps.len(), 1);
        assert_eq!(outcome.steps[0].columns, Some(json!(["country", "n"])));
        // The names come with the rows they name, and nothing else about the columns.
        assert_eq!(outcome.steps[0].rows, Some(json!([["US", 412]])));
        assert_eq!(
            columns_of(&json!({"columns": ["country", "n"]})),
            Some(json!(["country", "n"]))
        );
        assert_eq!(columns_of(&json!({"rowCount": 0})), None);
    }

    #[tokio::test]
    async fn a_write_tool_is_never_run() {
        let offered = openai_tools(&mcp_tools(), false, true);
        let mut answers = vec![
            tool_call(
                "pipeline_start",
                json!({"pipeline": "shop/orders", "reason": "I want to"}),
            ),
            words("I cannot start pipelines."),
        ]
        .into_iter();
        let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let model = {
            let seen = Arc::clone(&seen);
            move |messages: Value, _with_tools: bool| {
                seen.lock().expect("the log").push(messages);
                let answer = answers.next().expect("two prepared answers");
                async move { Ok(answer) }
            }
        };
        let ran: Arc<Mutex<usize>> = Arc::new(Mutex::new(0));
        let tool = {
            let ran = Arc::clone(&ran);
            move |_name: String, _arguments: Value| {
                *ran.lock().expect("the log") += 1;
                async { json!({"started": true}) }
            }
        };
        let outcome = run_inline(
            model,
            tool,
            refuse_proposals(),
            json!([{"role": "user", "content": "start the pipeline"}]),
            &offered,
            true,
            true,
            false,
            MAX_TOOL_CALLS,
            |_| {},
        )
        .await;
        let outcome = outcome_of(outcome);

        assert_eq!(*ran.lock().expect("the log"), 0, "a write tool was run");
        assert!(outcome.steps.is_empty());
        let second = seen.lock().expect("the log")[1].clone();
        let last = second
            .as_array()
            .expect("a list")
            .last()
            .expect("a message");
        assert_eq!(last["role"], json!("tool"));
        assert!(
            last["content"]
                .as_str()
                .expect("a string")
                .contains("class data"),
            "{last}"
        );
    }

    #[test]
    fn a_metadata_tool_outside_agent_mode_names_its_class() {
        let sentence = not_available("notebook_save");
        assert!(sentence.contains("class metadata"), "{sentence}");
        assert!(sentence.contains("propose_actions"), "{sentence}");
    }

    #[test]
    fn a_read_tool_missing_from_the_menu_says_it_is_a_platform_fault() {
        let sentence = not_available("notebook_read");
        assert!(sentence.contains("read tool"), "{sentence}");
        assert!(sentence.contains("fault of the platform"), "{sentence}");
    }

    #[test]
    fn an_empty_or_unknown_tool_name_says_what_to_do() {
        assert!(not_available("").contains("named no tool"));
        assert!(not_available("brand_new_tool").contains("use only the tools you were offered"));
    }

    /// #3215: `notebook_read` is class `read`, so the Ask-mode menu offers it and the loop
    /// runs it instead of refusing it.
    #[tokio::test]
    async fn ask_mode_runs_notebook_read() {
        let offered = openai_tools(&crate::mcp::tools(), false, false);
        assert!(allowed("notebook_read", &offered), "{offered}");
        let mut answers = vec![
            tool_call("notebook_read", json!({"group": "demo", "name": "report"})),
            words("The notebook reads fine."),
        ]
        .into_iter();
        let model = move |_messages: Value, _with_tools: bool| {
            let answer = answers.next().expect("two prepared answers");
            async move { Ok(answer) }
        };
        let ran: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
        let tool = {
            let ran = Arc::clone(&ran);
            move |name: String, arguments: Value| {
                ran.lock().expect("the log").push((name, arguments));
                async { json!({"notebook": "demo/report"}) }
            }
        };
        let outcome = outcome_of(
            run_inline(
                model,
                tool,
                refuse_proposals(),
                json!([{"role": "user", "content": "read the demo notebook"}]),
                &offered,
                true,
                true,
                false,
                MAX_TOOL_CALLS,
                |_| {},
            )
            .await,
        );
        let ran = ran.lock().expect("the log");
        assert_eq!(ran.len(), 1, "Ask mode refused notebook_read");
        assert_eq!(ran[0].0, "notebook_read");
        assert_eq!(outcome.steps.len(), 1);
        assert_eq!(outcome.steps[0].tool, "notebook_read");
        assert_eq!(outcome.text.as_deref(), Some("The notebook reads fine."));
    }

    /// #3215: `table_documentation` is class `read`, so the Ask-mode menu offers it and the
    /// loop runs it instead of refusing it.
    #[tokio::test]
    async fn ask_mode_runs_table_documentation() {
        let offered = openai_tools(&crate::mcp::tools(), false, false);
        assert!(allowed("table_documentation", &offered), "{offered}");
        let mut answers = vec![
            tool_call(
                "table_documentation",
                json!({"namespace": "bronze", "table": "customers"}),
            ),
            words("The table holds customers."),
        ]
        .into_iter();
        let model = move |_messages: Value, _with_tools: bool| {
            let answer = answers.next().expect("two prepared answers");
            async move { Ok(answer) }
        };
        let ran: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
        let tool = {
            let ran = Arc::clone(&ran);
            move |name: String, arguments: Value| {
                ran.lock().expect("the log").push((name, arguments));
                async { json!({"documentation": "customers"}) }
            }
        };
        let outcome = outcome_of(
            run_inline(
                model,
                tool,
                refuse_proposals(),
                json!([{"role": "user", "content": "what does bronze.customers mean"}]),
                &offered,
                true,
                true,
                false,
                MAX_TOOL_CALLS,
                |_| {},
            )
            .await,
        );
        let ran = ran.lock().expect("the log");
        assert_eq!(ran.len(), 1, "Ask mode refused table_documentation");
        assert_eq!(ran[0].0, "table_documentation");
        assert_eq!(outcome.steps.len(), 1);
        assert_eq!(outcome.steps[0].tool, "table_documentation");
        assert_eq!(outcome.text.as_deref(), Some("The table holds customers."));
    }

    /// #3215: `my_access` is class `read`, so the Ask-mode menu offers it and the loop runs
    /// it instead of refusing it.
    #[tokio::test]
    async fn ask_mode_runs_my_access() {
        let offered = openai_tools(&crate::mcp::tools(), false, false);
        assert!(allowed("my_access", &offered), "{offered}");
        let mut answers =
            vec![tool_call("my_access", json!({})), words("You may read.")].into_iter();
        let model = move |_messages: Value, _with_tools: bool| {
            let answer = answers.next().expect("two prepared answers");
            async move { Ok(answer) }
        };
        let ran: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
        let tool = {
            let ran = Arc::clone(&ran);
            move |name: String, arguments: Value| {
                ran.lock().expect("the log").push((name, arguments));
                async { json!({"access": "read"}) }
            }
        };
        let outcome = outcome_of(
            run_inline(
                model,
                tool,
                refuse_proposals(),
                json!([{"role": "user", "content": "what may I access"}]),
                &offered,
                true,
                true,
                false,
                MAX_TOOL_CALLS,
                |_| {},
            )
            .await,
        );
        let ran = ran.lock().expect("the log");
        assert_eq!(ran.len(), 1, "Ask mode refused my_access");
        assert_eq!(ran[0].0, "my_access");
        assert_eq!(outcome.steps.len(), 1);
        assert_eq!(outcome.steps[0].tool, "my_access");
        assert_eq!(outcome.text.as_deref(), Some("You may read."));
    }

    /// #3215: every refusal names the tool, its class and what would allow it.
    #[test]
    fn refusal_names_tool_class_and_remedy() {
        let sentence = not_available("table_documentation");
        assert!(sentence.contains("table_documentation"), "{sentence}");
        assert!(sentence.contains("class read"), "{sentence}");
        assert!(sentence.contains("Ask mode"), "{sentence}");
        assert!(sentence.contains("Agent mode"), "{sentence}");
        assert!(
            sentence.contains("fault of the platform") || sentence.contains("do not retry"),
            "{sentence}"
        );
        let sentence = not_available("notebook_save");
        assert!(sentence.contains("notebook_save"), "{sentence}");
        assert!(sentence.contains("class metadata"), "{sentence}");
        assert!(sentence.contains("propose_actions"), "{sentence}");
    }

    #[tokio::test]
    async fn the_loop_stops_at_six_tool_calls_and_asks_for_an_answer() {
        let offered = openai_tools(&mcp_tools(), false, true);
        let seen: Arc<Mutex<Vec<(Value, bool)>>> = Arc::new(Mutex::new(Vec::new()));
        let model = {
            let seen = Arc::clone(&seen);
            move |messages: Value, with_tools: bool| {
                seen.lock().expect("the log").push((messages, with_tools));
                let answer = if with_tools {
                    tool_call("catalog_search", json!({"query": "more"}))
                } else {
                    words("That is all I found.")
                };
                async move { Ok(answer) }
            }
        };
        let ran: Arc<Mutex<usize>> = Arc::new(Mutex::new(0));
        let tool = {
            let ran = Arc::clone(&ran);
            move |_name: String, _arguments: Value| {
                *ran.lock().expect("the log") += 1;
                async { json!({"matches": []}) }
            }
        };
        let outcome = run_inline(
            model,
            tool,
            refuse_proposals(),
            json!([{"role": "user", "content": "find everything"}]),
            &offered,
            true,
            true,
            false,
            6,
            |_| {},
        )
        .await;
        let outcome = outcome_of(outcome);

        assert_eq!(*ran.lock().expect("the log"), 6);
        assert_eq!(outcome.steps.len(), 6);
        assert_eq!(
            outcome.text,
            Some(format!("That is all I found.\n\n{}", stopped_at_cap(6)))
        );
        let log = seen.lock().expect("the log");
        let (last_messages, with_tools) = log.last().expect("a last call").clone();
        assert!(!with_tools, "the last call must withdraw the tools");
        let last = last_messages
            .as_array()
            .expect("a list")
            .last()
            .expect("a message")
            .clone();
        assert_eq!(last["role"], json!("user"));
        assert_eq!(last["content"], json!(ANSWER_NOW));
        // Six tool calls, then the call that answers: seven model calls, within the cap.
        assert_eq!(log.len(), 7);
        assert!(log.len() <= MAX_MODEL_CALLS);
    }

    #[tokio::test]
    async fn on_budget_hears_the_start_and_each_step() {
        let offered = openai_tools(&mcp_tools(), false, true);
        let mut answers = vec![
            tool_call("catalog_search", json!({"query": "trips"})),
            words("Two tables hold trips."),
        ]
        .into_iter();
        let model = move |_messages: Value, _with_tools: bool| {
            let answer = answers.next().expect("two prepared answers");
            async move { Ok(answer) }
        };
        let tool = |_name: String, _arguments: Value| async { json!({"matches": []}) };
        let seen: Arc<Mutex<Vec<(usize, usize, usize)>>> = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        let outcome = outcome_of(
            run(
                model,
                tool,
                refuse_proposals(),
                json!([{"role": "user", "content": "what is in trips?"}]),
                &offered,
                true,
                true,
                false,
                TaskBudget::inline(),
                TaskUsage::default(),
                Instant::now(),
                |status: &TaskBudgetStatus| {
                    log.lock().expect("the log").push((
                        status.used.model_calls,
                        status.used.tool_calls,
                        status.used.proposals,
                    ));
                },
                |_| {},
            )
            .await,
        );
        let heard = seen.lock().expect("the log");
        assert_eq!(
            *heard,
            vec![(0, 0, 0), (1, 0, 0), (1, 1, 0), (2, 1, 0)],
            "start, model call, tool call, final model call: {heard:?}"
        );
        assert_eq!(outcome.budget.used.model_calls, 2);
        assert_eq!(outcome.budget.used.tool_calls, 1);
        assert_eq!(outcome.budget.limits, TaskBudget::inline());
    }

    #[tokio::test]
    async fn an_old_started_at_stops_before_any_model_call() {
        let offered = openai_tools(&mcp_tools(), false, true);
        let called = Arc::new(Mutex::new(0usize));
        let log = Arc::clone(&called);
        let model = move |_messages: Value, _with_tools: bool| {
            *log.lock().expect("the log") += 1;
            async { Ok(words("should not be called")) }
        };
        let tool = |_name: String, _arguments: Value| async { json!({}) };
        let started_at = Instant::now()
            .checked_sub(Duration::from_secs(MAX_TASK_MINUTES as u64 * 60 + 5))
            .expect("an older instant");
        let outcome = outcome_of(
            run(
                model,
                tool,
                refuse_proposals(),
                json!([{"role": "user", "content": "too late"}]),
                &offered,
                true,
                true,
                false,
                TaskBudget::inline(),
                TaskUsage::default(),
                started_at,
                |_| {},
                |_| {},
            )
            .await,
        );
        assert_eq!(*called.lock().expect("the log"), 0);
        assert!(outcome.text.is_none());
        assert_eq!(outcome.budget.used.model_calls, 0);
        assert!(outcome.budget.used.elapsed_seconds >= MAX_TASK_MINUTES as u64 * 60);
    }

    #[test]
    fn the_cap_note_names_the_cap() {
        assert!(
            stopped_at_cap(6).starts_with("I stopped after 6 tool calls"),
            "{}",
            stopped_at_cap(6)
        );
        assert!(
            stopped_at_cap(2).starts_with("I stopped after 2 tool calls"),
            "{}",
            stopped_at_cap(2)
        );
    }

    /// #3113: the cap is the endpoint's `maxToolCalls`, not the compiled-in constant: with
    /// `max_tool_calls = 2` the loop stops after 2 steps and the stopped note names 2.
    #[tokio::test]
    async fn the_endpoint_cap_replaces_the_constant() {
        let offered = openai_tools(&mcp_tools(), false, true);
        let seen: Arc<Mutex<Vec<(Value, bool)>>> = Arc::new(Mutex::new(Vec::new()));
        let model = {
            let seen = Arc::clone(&seen);
            move |messages: Value, with_tools: bool| {
                seen.lock().expect("the log").push((messages, with_tools));
                let answer = if with_tools {
                    tool_call("catalog_search", json!({"query": "more"}))
                } else {
                    words("That is all I found.")
                };
                async move { Ok(answer) }
            }
        };
        let ran: Arc<Mutex<usize>> = Arc::new(Mutex::new(0));
        let tool = {
            let ran = Arc::clone(&ran);
            move |_name: String, _arguments: Value| {
                *ran.lock().expect("the log") += 1;
                async { json!({"matches": []}) }
            }
        };
        let outcome = run_inline(
            model,
            tool,
            refuse_proposals(),
            json!([{"role": "user", "content": "find everything"}]),
            &offered,
            true,
            true,
            false,
            2,
            |_| {},
        )
        .await;
        let outcome = outcome_of(outcome);

        assert_eq!(*ran.lock().expect("the log"), 2);
        assert_eq!(outcome.steps.len(), 2);
        assert_eq!(
            outcome.text,
            Some(format!("That is all I found.\n\n{}", stopped_at_cap(2)))
        );
        let log = seen.lock().expect("the log");
        let (last_messages, with_tools) = log.last().expect("a last call").clone();
        assert!(!with_tools, "the last call must withdraw the tools");
        let last = last_messages
            .as_array()
            .expect("a list")
            .last()
            .expect("a message")
            .clone();
        assert_eq!(last["role"], json!("user"));
        assert_eq!(last["content"], json!(ANSWER_NOW));
        // Two tool calls, then the call that answers: three model calls, within the cap.
        assert_eq!(log.len(), 3);
        assert!(log.len() <= MAX_MODEL_CALLS);
    }

    #[tokio::test]
    async fn rows_do_not_reach_the_model_without_send_rows() {
        let offered = openai_tools(&mcp_tools(), false, true);
        let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let tool = || {
            let _ = ();
            move |_name: String, _arguments: Value| async { sql_result() }
        };

        // sendRows off: the model gets the columns and the count, the step keeps the rows.
        let mut answers = vec![
            tool_call("sql_read", json!({"sql": "SELECT id, name FROM bronze.t"})),
            words("Two rows."),
        ]
        .into_iter();
        let model = {
            let seen = Arc::clone(&seen);
            move |messages: Value, _with_tools: bool| {
                seen.lock().expect("the log").push(messages);
                let answer = answers.next().expect("two prepared answers");
                async move { Ok(answer) }
            }
        };
        let outcome = run_inline(
            model,
            tool(),
            refuse_proposals(),
            json!([{"role": "user", "content": "what is in t?"}]),
            &offered,
            false,
            false,
            false,
            MAX_TOOL_CALLS,
            |_| {},
        )
        .await;
        let outcome = outcome_of(outcome);

        let second = seen.lock().expect("the log")[1].clone();
        let last = second
            .as_array()
            .expect("a list")
            .last()
            .expect("a message");
        let sent = last["content"].as_str().expect("a string");
        assert!(sent.contains("\"rowCount\":2"), "{sent}");
        assert!(sent.contains("sendRows is off"), "{sent}");
        assert!(!sent.contains("[1,"), "a row reached the model: {sent}");
        assert!(!sent.contains("\"rows\""), "{sent}");
        // The person still sees the rows and the statement.
        assert_eq!(outcome.steps[0].summary, "sql_read: 2 rows");
        assert_eq!(outcome.steps[0].rows, Some(json!([[1, "a"], [2, "b"]])));
        assert_eq!(
            outcome.last_sql.as_deref(),
            Some("SELECT id, name FROM bronze.t")
        );

        // sendRows on: the same result, rows and all, is what the model receives.
        let seen = Arc::new(Mutex::new(Vec::new()));
        let mut answers = vec![
            tool_call("sql_read", json!({"sql": "SELECT id, name FROM bronze.t"})),
            words("Two rows."),
        ]
        .into_iter();
        let model = {
            let seen = Arc::clone(&seen);
            move |messages: Value, _with_tools: bool| {
                seen.lock().expect("the log").push(messages);
                let answer = answers.next().expect("two prepared answers");
                async move { Ok(answer) }
            }
        };
        outcome_of(
            run_inline(
                model,
                tool(),
                refuse_proposals(),
                json!([{"role": "user", "content": "what is in t?"}]),
                &offered,
                true,
                true,
                false,
                MAX_TOOL_CALLS,
                |_| {},
            )
            .await,
        );
        let second = seen.lock().expect("the log")[1].clone();
        let last = second
            .as_array()
            .expect("a list")
            .last()
            .expect("a message");
        assert!(
            last["content"]
                .as_str()
                .expect("a string")
                .contains("[[1,\"a\"],[2,\"b\"]]"),
            "{last}"
        );
    }

    #[test]
    fn one_value_is_one_row_of_one_column() {
        assert!(one_value(
            &json!({"columns": [{"name": "n"}], "rows": [[42]]})
        ));
        assert!(!one_value(
            &json!({"columns": [{"name": "n"}], "rows": [[1], [2]]})
        ));
        assert!(!one_value(
            &json!({"columns": [{"name": "a"}, {"name": "b"}], "rows": [[1, 2]]})
        ));
        assert!(!one_value(&json!({"columns": [], "rows": []})));
        assert!(!one_value(&json!({"error": "SYNTAX_ERROR"})));
    }

    #[tokio::test]
    async fn a_single_value_reaches_the_model_only_with_send_aggregates() {
        let offered = openai_tools(&mcp_tools(), false, true);
        let single = json!({
            "columns": [{"name": "n", "type": "bigint"}],
            "rows": [[1284]],
            "row_count": 1,
            "truncated": false,
        });
        async fn sent_with(
            offered: &Value,
            raw: Value,
            send_rows: bool,
            send_aggregates: bool,
        ) -> String {
            let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
            let mut answers = vec![
                tool_call(
                    "sql_read",
                    json!({"sql": "SELECT count(*) n FROM bronze.shop.customers"}),
                ),
                words("1284 customers."),
            ]
            .into_iter();
            let model = {
                let seen = Arc::clone(&seen);
                move |messages: Value, _with_tools: bool| {
                    seen.lock().expect("the log").push(messages);
                    let answer = answers.next().expect("two prepared answers");
                    async move { Ok(answer) }
                }
            };
            let tool = move |_name: String, _arguments: Value| {
                let raw = raw.clone();
                async move { raw }
            };
            outcome_of(
                run_inline(
                    model,
                    tool,
                    refuse_proposals(),
                    json!([{"role": "user", "content": "how many customers?"}]),
                    offered,
                    send_rows,
                    false,
                    send_aggregates,
                    MAX_TOOL_CALLS,
                    |_| {},
                )
                .await,
            );
            let second = seen.lock().expect("the log")[1].clone();
            second
                .as_array()
                .expect("a list")
                .last()
                .expect("a message")["content"]
                .as_str()
                .expect("a string")
                .to_string()
        }

        let sent = sent_with(&offered, single.clone(), false, true).await;
        assert!(sent.contains("1284"), "{sent}");
        let sent = sent_with(&offered, single.clone(), false, false).await;
        assert!(!sent.contains("1284"), "{sent}");
        assert!(sent.contains("sendRows is off"), "{sent}");
        let two = json!({
            "columns": [{"name": "n", "type": "bigint"}],
            "rows": [[1], [2]],
            "row_count": 2,
            "truncated": false,
        });
        let sent = sent_with(&offered, two, false, true).await;
        assert!(!sent.contains("[1]"), "{sent}");
        assert!(sent.contains("sendRows is off"), "{sent}");
    }

    #[test]
    fn without_rows_keeps_the_true_count_and_a_failed_statements_error() {
        let kept = without_rows(&sql_result());
        assert_eq!(kept["rowCount"], json!(2), "{kept}");
        assert_eq!(kept["truncated"], json!(false), "{kept}");
        assert!(kept.get("rows").is_none(), "{kept}");
        let failed = json!({"error": "SYNTAX_ERROR: line 1:6: mismatched input 'VOLUMES'"});
        assert_eq!(without_rows(&failed), failed);
        assert_eq!(row_count_of(&json!({"rows": [[1], [2], [3]]})), 3);
        assert_eq!(row_count_of(&json!({"columns": []})), 0);
    }

    #[test]
    fn the_step_summary_counts_the_real_row_count_key() {
        assert_eq!(
            summary_of("sql_read", &json!({}), &json!({"row_count": 5})),
            "sql_read: 5 rows"
        );
    }

    #[test]
    fn without_expected_drops_every_expected_and_keeps_an_error() {
        let evals = json!([
            {"id": 1, "question": "how many orders?", "expected": {"kind": "value", "value": 1284}},
            {"id": 2, "question": "which tables?", "expected": {"kind": "uses", "tables": ["shop.orders"]}},
        ]);
        let kept = without_expected(&evals);
        let text = kept.to_string();
        assert!(!text.contains("1284"), "{text}");
        assert!(!text.contains("shop.orders"), "{text}");
        assert_eq!(kept[0]["question"], json!("how many orders?"));
        assert_eq!(kept[1]["expected"], json!(EXPECTED_WITHHELD));
        let failed = json!({"error": "you may not browse that catalog"});
        assert_eq!(without_expected(&failed), failed);
        let cut = json!({"text": "[{\"expected\": {\"kind\": \"value\", \"value\": 1284"});
        assert!(!without_expected(&cut).to_string().contains("1284"));
    }

    /// The eval's answer key never reaches the model, whatever `sendRows` says; a verified
    /// query's expected rows reach it only with `sendRows` on.
    #[tokio::test]
    async fn expected_answers_reach_the_model_only_as_the_rules_say() {
        let mut tools = mcp_tools();
        for name in ["evals", "verified_queries"] {
            tools.as_array_mut().expect("a list").push(json!({
                "name": name,
                "description": "catalog context",
                "inputSchema": {"type": "object"},
                "annotations": {"readOnlyHint": true, "destructiveHint": false},
                "_meta": {"stardelt.io/class": "read"},
            }));
        }
        let offered = openai_tools(&tools, false, true);
        let cases = [
            ("evals", false, false),
            ("evals", true, false),
            ("verified_queries", false, false),
            ("verified_queries", true, true),
        ];
        for (name, send_rows, leaks) in cases {
            let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
            let mut answers = vec![tool_call(name, json!({})), words("Done.")].into_iter();
            let model = {
                let seen = Arc::clone(&seen);
                move |messages: Value, _with_tools: bool| {
                    seen.lock().expect("the log").push(messages);
                    let answer = answers.next().expect("two prepared answers");
                    async move { Ok(answer) }
                }
            };
            let tool = |_name: String, _arguments: Value| async {
                json!([{"id": 7, "question": "how many orders?", "expected": [["CANARY-1284"]]}])
            };
            outcome_of(
                run_inline(
                    model,
                    tool,
                    refuse_proposals(),
                    json!([{"role": "user", "content": "check the evals"}]),
                    &offered,
                    send_rows,
                    true,
                    false,
                    MAX_TOOL_CALLS,
                    |_| {},
                )
                .await,
            );
            let second = seen.lock().expect("the log")[1].clone();
            let sent = second
                .as_array()
                .expect("a list")
                .last()
                .expect("a message")["content"]
                .as_str()
                .expect("a string")
                .to_string();
            assert_eq!(
                sent.contains("CANARY-1284"),
                leaks,
                "{name} sendRows {send_rows}: {sent}"
            );
            assert!(sent.contains("how many orders?"), "{sent}");
        }
    }

    /// #2678, #3100: with sendLogs off a task log reaches the model as its line count, never its text.
    #[tokio::test]
    async fn a_task_log_does_not_reach_the_model_without_send_logs() {
        let mut tools = mcp_tools();
        tools.as_array_mut().expect("a list").push(json!({
            "name": "pipeline_task_log",
            "description": "One page of a task's log",
            "inputSchema": {"type": "object", "properties": {"pipeline": {"type": "string"}, "run_id": {"type": "string"}, "task_id": {"type": "string"}}, "required": ["pipeline", "run_id", "task_id"]},
            "annotations": {"readOnlyHint": true, "destructiveHint": false},
            "_meta": {"stardelt.io/class": "read"},
        }));
        let offered = openai_tools(&tools, false, true);
        let log = json!({
            "lines": [
                {"timestamp": null, "level": "info", "text": "   id  name"},
                {"timestamp": null, "level": "info", "text": "0  42  alice@example.com"},
            ],
            "nextToken": null,
            "truncated": false,
        });
        for (send_logs, leaks) in [(false, false), (true, true)] {
            let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
            let mut answers = vec![
                tool_call(
                    "pipeline_task_log",
                    json!({"pipeline": "stardelt/shop", "run_id": "r1", "task_id": "load"}),
                ),
                words("It printed two lines."),
            ]
            .into_iter();
            let model = {
                let seen = Arc::clone(&seen);
                move |messages: Value, _with_tools: bool| {
                    seen.lock().expect("the log").push(messages);
                    let answer = answers.next().expect("two prepared answers");
                    async move { Ok(answer) }
                }
            };
            let raw = log.clone();
            let tool = move |_name: String, _arguments: Value| {
                let raw = raw.clone();
                async move { raw }
            };
            outcome_of(
                run_inline(
                    model,
                    tool,
                    refuse_proposals(),
                    json!([{"role": "user", "content": "what did load print?"}]),
                    &offered,
                    send_logs,
                    send_logs,
                    false,
                    MAX_TOOL_CALLS,
                    |_| {},
                )
                .await,
            );
            let second = seen.lock().expect("the log")[1].clone();
            let sent = second
                .as_array()
                .expect("a list")
                .last()
                .expect("a message")["content"]
                .as_str()
                .expect("a string")
                .to_string();
            assert_eq!(
                sent.contains("alice@example.com"),
                leaks,
                "sendLogs {send_logs}: {sent}"
            );
            if !send_logs {
                assert!(sent.contains("\"lineCount\":2"), "{sent}");
                assert!(sent.contains("sendLogs is off"), "{sent}");
            }
        }
    }

    /// #3100: with sendRows off and sendLogs on (the default), the model reads the log text.
    #[tokio::test]
    async fn a_task_log_reaches_the_model_with_send_logs_although_send_rows_is_off() {
        let mut tools = mcp_tools();
        tools.as_array_mut().expect("a list").push(json!({
            "name": "pipeline_task_log",
            "description": "One page of a task's log",
            "inputSchema": {"type": "object", "properties": {"pipeline": {"type": "string"}, "run_id": {"type": "string"}, "task_id": {"type": "string"}}, "required": ["pipeline", "run_id", "task_id"]},
            "annotations": {"readOnlyHint": true, "destructiveHint": false},
            "_meta": {"stardelt.io/class": "read"},
        }));
        let offered = openai_tools(&tools, false, true);
        let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let mut answers = vec![
            tool_call(
                "pipeline_task_log",
                json!({"pipeline": "stardelt/public-db-load", "run_id": "r1", "task_id": "run"}),
            ),
            words("The notebook has no active SQL connection."),
        ]
        .into_iter();
        let model = {
            let seen = Arc::clone(&seen);
            move |messages: Value, _with_tools: bool| {
                seen.lock().expect("the log").push(messages);
                let answer = answers.next().expect("two prepared answers");
                async move { Ok(answer) }
            }
        };
        let tool = |_name: String, _arguments: Value| async {
            json!({
                "lines": [{"timestamp": null, "level": "error", "text": "UsageError: No active connection."}],
                "nextToken": null,
                "truncated": false,
            })
        };
        outcome_of(
            run_inline(
                model,
                tool,
                refuse_proposals(),
                json!([{"role": "user", "content": "why did it fail?"}]),
                &offered,
                false,
                true,
                false,
                MAX_TOOL_CALLS,
                |_| {},
            )
            .await,
        );
        let second = seen.lock().expect("the log")[1].clone();
        let sent = second
            .as_array()
            .expect("a list")
            .last()
            .expect("a message")["content"]
            .as_str()
            .expect("a string")
            .to_string();
        assert!(sent.contains("No active connection"), "{sent}");
    }

    #[test]
    fn without_log_text_keeps_an_error_and_drops_a_text_fallback() {
        let error = json!({"error": "no such run"});
        assert_eq!(without_log_text(&error), error);
        // An answer too large for `structuredContent` reaches the loop as `{"text": …}`: the
        // redaction cannot rely on `lines` being present.
        let fallback = without_log_text(&json!({"text": "secret row"}));
        assert!(!fallback.to_string().contains("secret row"), "{fallback}");
        assert_eq!(fallback["lineCount"], json!(null));
    }

    #[test]
    fn a_long_tool_result_is_cut_and_says_so() {
        let big = json!({"text": "x".repeat(100)});
        let cut_down = cut(big.clone(), 20);
        assert_eq!(cut_down["truncated"], json!(true));
        let kept = cut_down["text"].as_str().expect("a string");
        assert_eq!(kept.chars().count(), 20);
        // Under the limit nothing changes.
        assert_eq!(cut(json!({"ok": true}), 20), json!({"ok": true}));
    }

    /// What one proposal answers when it is stored: the row the person decides on.
    fn stored_action(statement: &str) -> PendingAction {
        PendingAction {
            id: "5c1f1a2e-0000-4000-8000-000000000001".to_string(),
            statement: statement.to_string(),
            reason: "the person asked for 50 new customers".to_string(),
            expires_at: "2026-11-28T21:00:00Z".to_string(),
            steps: vec![crate::agent_actions::PlanStep {
                kind: "sql".to_string(),
                sql: Some(statement.to_string()),
                tool: None,
                arguments: None,
                class: "change".to_string(),
                target: crate::sql_class::statement_class(statement)
                    .ok()
                    .and_then(|(_, _, target)| target)
                    .and_then(|target| target.catalog),
                object: None,
                arguments_sha256: "abc".to_string(),
            }],
        }
    }

    #[tokio::test]
    async fn a_proposal_ends_the_turn_and_runs_nothing() {
        let offered = openai_tools(&mcp_tools(), false, true);
        // The model proposes in its first call and never speaks again.
        let mut answers = vec![tool_call(
            "propose_actions",
            json!({"steps": [{"sql": "INSERT INTO bronze.shop.customers VALUES (1)"}], "reason": "one more"}),
        )]
        .into_iter();
        let model = move |_messages: Value, _with_tools: bool| {
            let answer = answers.next().expect("one prepared answer");
            async move { Ok(answer) }
        };
        let ran: Arc<Mutex<usize>> = Arc::new(Mutex::new(0));
        let tool = {
            let ran = Arc::clone(&ran);
            move |_name: String, _arguments: Value| {
                *ran.lock().expect("the log") += 1;
                async { json!({"started": true}) }
            }
        };
        let proposed: Arc<Mutex<Vec<(Value, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let propose = {
            let proposed = Arc::clone(&proposed);
            move |steps: Value, reason: String| {
                proposed
                    .lock()
                    .expect("the log")
                    .push((steps.clone(), reason));
                let statement = steps
                    .get(0)
                    .and_then(|step| step.get("sql"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let action = stored_action(&statement);
                async move { Ok(action) }
            }
        };
        let outcome = outcome_of(
            run_inline(
                model,
                tool,
                propose,
                json!([{"role": "user", "content": "insert one customer"}]),
                &offered,
                true,
                true,
                false,
                MAX_TOOL_CALLS,
                |_| {},
            )
            .await,
        );

        // Nothing ran, and the proposal ended the turn.
        assert_eq!(
            *ran.lock().expect("the log"),
            0,
            "a tool ran for a proposal"
        );
        assert!(outcome.steps.is_empty(), "{:?}", outcome.steps);
        let seen = proposed.lock().expect("the log");
        assert_eq!(seen.len(), 1);
        assert_eq!(
            seen[0].0[0]["sql"],
            json!("INSERT INTO bronze.shop.customers VALUES (1)")
        );
        assert_eq!(seen[0].1, "one more");
        let pending = outcome.pending.expect("the action is pending");
        assert_eq!(
            pending.statement,
            "INSERT INTO bronze.shop.customers VALUES (1)"
        );
        assert_eq!(pending.id, "5c1f1a2e-0000-4000-8000-000000000001");
        let last = outcome.messages.last().expect("the synthetic tool message");
        assert_eq!(last["role"], json!("tool"));
        assert_eq!(last["tool_call_id"], json!("call-1"));
        assert!(
            last["content"]
                .as_str()
                .expect("a string")
                .contains("\"ok\":true"),
            "{last}"
        );
    }

    #[tokio::test]
    async fn a_parallel_proposal_answers_every_tool_call() {
        let offered = openai_tools(&mcp_tools(), false, true);
        let answer = Answer {
            content: String::new(),
            message: json!({
                "role": "assistant",
                "content": null,
                "tool_calls": [
                    {
                        "id": "call-1",
                        "type": "function",
                        "function": {
                            "name": "propose_actions",
                            "arguments": json!({"steps": [{"sql": "INSERT INTO bronze.shop.customers VALUES (1)"}], "reason": "one more"}).to_string(),
                        },
                    },
                    {
                        "id": "call-2",
                        "type": "function",
                        "function": {
                            "name": "catalog_search",
                            "arguments": json!({"query": "customers"}).to_string(),
                        },
                    },
                ],
            }),
            usage: None,
            finish_reason: None,
            thinking: None,
            latency_ms: 1,
        };
        let mut answers = vec![answer].into_iter();
        let model = move |_messages: Value, _with_tools: bool| {
            let answer = answers.next().expect("one prepared answer");
            async move { Ok(answer) }
        };
        let ran: Arc<Mutex<usize>> = Arc::new(Mutex::new(0));
        let tool = {
            let ran = Arc::clone(&ran);
            move |_name: String, _arguments: Value| {
                *ran.lock().expect("the log") += 1;
                async { json!({"started": true}) }
            }
        };
        let propose = |_steps: Value, _reason: String| async {
            Ok(stored_action(
                "INSERT INTO bronze.shop.customers VALUES (1)",
            ))
        };
        let outcome = outcome_of(
            run_inline(
                model,
                tool,
                propose,
                json!([{"role": "user", "content": "insert one customer"}]),
                &offered,
                true,
                true,
                false,
                MAX_TOOL_CALLS,
                |_| {},
            )
            .await,
        );
        assert_eq!(*ran.lock().expect("the log"), 0, "no tool ran");
        let tools: Vec<&Value> = outcome
            .messages
            .iter()
            .filter(|message| message["role"] == json!("tool"))
            .collect();
        assert_eq!(tools.len(), 2, "{:?}", outcome.messages);
        assert_eq!(tools[0]["tool_call_id"], json!("call-1"));
        assert_eq!(tools[1]["tool_call_id"], json!("call-2"));
        assert!(
            tools[1]["content"]
                .as_str()
                .expect("a string")
                .contains("paused for approval"),
            "{}",
            tools[1]
        );
    }

    #[tokio::test]
    async fn a_refused_proposal_goes_back_to_the_model() {
        let offered = openai_tools(&mcp_tools(), false, true);
        let mut answers = vec![
            tool_call(
                "propose_actions",
                json!({"steps": [{"sql": "DROP TABLE bronze.shop.customers"}], "reason": "cleanup"}),
            ),
            words("I cannot drop tables; I can only propose a data change."),
        ]
        .into_iter();
        let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let model = {
            let seen = Arc::clone(&seen);
            move |messages: Value, _with_tools: bool| {
                seen.lock().expect("the log").push(messages);
                let answer = answers.next().expect("two prepared answers");
                async move { Ok(answer) }
            }
        };
        let tool = |_name: String, _arguments: Value| async { json!({"started": true}) };
        let propose = |_steps: Value, _reason: String| async {
            Err(
                "only INSERT, UPDATE, DELETE, MERGE and CREATE TABLE AS can be proposed"
                    .to_string(),
            )
        };
        let outcome = outcome_of(
            run_inline(
                model,
                tool,
                propose,
                json!([{"role": "user", "content": "drop the customers table"}]),
                &offered,
                true,
                true,
                false,
                MAX_TOOL_CALLS,
                |_| {},
            )
            .await,
        );

        assert!(
            outcome.pending.is_none(),
            "a refused proposal is not pending"
        );
        assert_eq!(
            outcome.text.as_deref(),
            Some("I cannot drop tables; I can only propose a data change.")
        );
        // The model's second call carries the refusal as the proposal call's tool result.
        let second = seen.lock().expect("the log")[1].clone();
        let last = second
            .as_array()
            .expect("a list")
            .last()
            .expect("a message");
        assert_eq!(last["role"], json!("tool"));
        assert_eq!(last["tool_call_id"], json!("call-1"));
        assert!(
            last["content"]
                .as_str()
                .expect("a string")
                .contains("only INSERT, UPDATE, DELETE, MERGE and CREATE TABLE AS"),
            "{last}"
        );
    }

    #[test]
    fn recovery_hint_has_four_classes() {
        let cases = [
            (
                "you may not write gold: none of your groups holds write or create on it; call my_access to see which groups may",
                Some(PERMISSION_HINT),
            ),
            (
                "a destructive statement on the production catalog gold is proposed only by an administrator",
                Some(PERMISSION_HINT),
            ),
            (
                "you may not run team/prod: no such pipeline, or it is not visible to you",
                Some(PERMISSION_HINT),
            ),
            (
                "Table 'gold.shop.orders' does not exist",
                Some(NOT_FOUND_HINT),
            ),
            ("Column 'age' cannot be resolved", Some(NOT_FOUND_HINT)),
            ("unknown table shop", Some(NOT_FOUND_HINT)),
            (
                "this tool cannot be part of a plan yet",
                Some(NOT_PLANNABLE_HINT),
            ),
            (
                "this statement cannot be proposed",
                Some(NOT_PLANNABLE_HINT),
            ),
            (
                "access is managed on the Catalog resource, not with SQL",
                Some(NOT_PLANNABLE_HINT),
            ),
            (
                "read statements run directly with sql_read, not in a plan",
                Some(NOT_PLANNABLE_HINT),
            ),
            ("the model budget is spent", Some(BUDGET_HINT)),
            (ANSWER_NOW, Some(BUDGET_HINT)),
            ("the engine is not reachable", None),
        ];
        for (sentence, expected) in cases {
            assert_eq!(recovery_hint(sentence), expected, "{sentence}");
        }
    }

    #[tokio::test]
    async fn a_refused_proposal_carries_its_hint() {
        let offered = openai_tools(&mcp_tools(), false, true);
        let mut answers = vec![
            tool_call(
                "propose_actions",
                json!({"steps": [{"sql": "DELETE FROM gold.shop.orders"}], "reason": "cleanup"}),
            ),
            words("I cannot write gold."),
        ]
        .into_iter();
        let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let model = {
            let seen = Arc::clone(&seen);
            move |messages: Value, _with_tools: bool| {
                seen.lock().expect("the log").push(messages);
                let answer = answers.next().expect("two prepared answers");
                async move { Ok(answer) }
            }
        };
        let tool = |_name: String, _arguments: Value| async { json!({"started": true}) };
        let sentence = "you may not write gold: none of your groups holds write or create on it; call my_access to see which groups may";
        let propose = |_steps: Value, _reason: String| async move { Err(sentence.to_string()) };
        outcome_of(
            run_inline(
                model,
                tool,
                propose,
                json!([{"role": "user", "content": "delete the orders"}]),
                &offered,
                true,
                true,
                false,
                MAX_TOOL_CALLS,
                |_| {},
            )
            .await,
        );
        let second = seen.lock().expect("the log")[1].clone();
        let last = second
            .as_array()
            .expect("a list")
            .last()
            .expect("a message");
        assert_eq!(last["role"], json!("tool"));
        let heard: Value =
            serde_json::from_str(last["content"].as_str().expect("a string")).expect("JSON");
        assert_eq!(heard["error"], json!(sentence));
        assert!(
            heard["hint"]
                .as_str()
                .expect("a hint")
                .contains("my_access"),
            "{heard}"
        );
    }

    #[tokio::test]
    async fn a_tool_error_carries_its_hint() {
        let offered = openai_tools(&mcp_tools(), false, true);
        let mut answers = vec![
            tool_call("sql_read", json!({"sql": "SELECT * FROM gold.shop.orders"})),
            words("The table does not exist."),
        ]
        .into_iter();
        let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let model = {
            let seen = Arc::clone(&seen);
            move |messages: Value, _with_tools: bool| {
                seen.lock().expect("the log").push(messages);
                let answer = answers.next().expect("two prepared answers");
                async move { Ok(answer) }
            }
        };
        let tool = |_name: String, _arguments: Value| async {
            json!({"error": "Table 'gold.shop.orders' does not exist"})
        };
        outcome_of(
            run_inline(
                model,
                tool,
                refuse_proposals(),
                json!([{"role": "user", "content": "how many orders?"}]),
                &offered,
                true,
                true,
                false,
                MAX_TOOL_CALLS,
                |_| {},
            )
            .await,
        );
        let second = seen.lock().expect("the log")[1].clone();
        let last = second
            .as_array()
            .expect("a list")
            .last()
            .expect("a message");
        let heard: Value =
            serde_json::from_str(last["content"].as_str().expect("a string")).expect("JSON");
        assert!(
            heard["hint"]
                .as_str()
                .expect("a hint")
                .contains("catalog_search"),
            "{heard}"
        );
    }

    #[tokio::test]
    async fn a_question_allows_three_proposals() {
        let offered = openai_tools(&mcp_tools(), false, true);
        let mut answers: Vec<Answer> = (0..4)
            .map(|_| {
                tool_call(
                    "propose_actions",
                    json!({"steps": [{"sql": "INSERT INTO bronze.shop.customers VALUES (1)"}], "reason": "add one"}),
                )
            })
            .collect();
        answers.push(words("I could not propose a plan."));
        let mut answers = answers.into_iter();
        let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let model = {
            let seen = Arc::clone(&seen);
            move |messages: Value, _with_tools: bool| {
                seen.lock().expect("the log").push(messages);
                let answer = answers.next().expect("five prepared answers");
                async move { Ok(answer) }
            }
        };
        let tool = |_name: String, _arguments: Value| async { json!({"started": true}) };
        let called: Arc<Mutex<usize>> = Arc::new(Mutex::new(0));
        let propose = {
            let called = Arc::clone(&called);
            move |_steps: Value, _reason: String| {
                *called.lock().expect("the log") += 1;
                async { Err("this statement cannot be proposed".to_string()) }
            }
        };
        let outcome = outcome_of(
            run_inline(
                model,
                tool,
                propose,
                json!([{"role": "user", "content": "add a customer"}]),
                &offered,
                true,
                true,
                false,
                MAX_TOOL_CALLS,
                |_| {},
            )
            .await,
        );
        assert_eq!(*called.lock().expect("the log"), 3);
        let seen = seen.lock().expect("the log");
        let fourth = seen[3].as_array().expect("a list");
        assert_eq!(
            fourth.last().expect("a message"),
            &json!({"role": "user", "content": PROPOSALS_SPENT})
        );
        assert_eq!(outcome.text.as_deref(), Some("I could not propose a plan."));
    }

    #[tokio::test]
    async fn the_fourth_proposal_never_reaches_propose() {
        let offered = openai_tools(&mcp_tools(), false, true);
        let mut answers: Vec<Answer> = (0..4)
            .map(|_| {
                tool_call(
                    "propose_actions",
                    json!({"steps": [{"sql": "INSERT INTO bronze.shop.customers VALUES (1)"}], "reason": "add one"}),
                )
            })
            .collect();
        answers.push(words("I could not propose a plan."));
        let mut answers = answers.into_iter();
        let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let model = {
            let seen = Arc::clone(&seen);
            move |messages: Value, _with_tools: bool| {
                seen.lock().expect("the log").push(messages);
                let answer = answers.next().expect("five prepared answers");
                async move { Ok(answer) }
            }
        };
        let tool = |_name: String, _arguments: Value| async { json!({"started": true}) };
        let called: Arc<Mutex<usize>> = Arc::new(Mutex::new(0));
        let propose = {
            let called = Arc::clone(&called);
            move |_steps: Value, _reason: String| {
                *called.lock().expect("the log") += 1;
                async { Err("this statement cannot be proposed".to_string()) }
            }
        };
        outcome_of(
            run_inline(
                model,
                tool,
                propose,
                json!([{"role": "user", "content": "add a customer"}]),
                &offered,
                true,
                true,
                false,
                MAX_TOOL_CALLS,
                |_| {},
            )
            .await,
        );
        assert_eq!(*called.lock().expect("the log"), 3);
        let seen = seen.lock().expect("the log");
        let fifth = seen[4].as_array().expect("a list");
        let last = fifth.last().expect("a message");
        assert_eq!(last["role"], json!("tool"));
        let heard: Value =
            serde_json::from_str(last["content"].as_str().expect("a string")).expect("JSON");
        assert_eq!(heard["error"], json!(USED_ALL_PROPOSALS));
        assert_eq!(heard["hint"], json!(BUDGET_HINT));
    }

    #[test]
    fn write_intent_reads_blocks_and_phrases() {
        assert!(write_intent(
            "```sql\nINSERT INTO bronze.shop.t VALUES (1)\n```"
        ));
        assert!(write_intent("```\nDROP TABLE bronze.shop.t\n```"));
        assert!(write_intent(
            "```sql\nCREATE TABLE bronze.x AS SELECT 1\n```"
        ));
        assert!(write_intent("Run this yourself in the SQL editor."));
        assert!(!write_intent("```sql\nSELECT * FROM bronze.shop.t\n```"));
        assert!(!write_intent(
            "```sql\nGRANT SELECT ON bronze.shop.t TO bob\n```"
        ));
        assert!(!write_intent("```sql\n```"));
        assert!(!write_intent(
            "I cannot change data; my tools are read-only."
        ));
    }

    #[tokio::test]
    async fn a_write_handover_is_nudged_once() {
        let offered = openai_tools(&mcp_tools(), false, true);
        let handover = "Here is the statement:\n```sql\nCREATE TABLE bronze.x AS SELECT 1\n```\nRun it yourself.";
        let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let model = {
            let seen = Arc::clone(&seen);
            move |messages: Value, _with_tools: bool| {
                seen.lock().expect("the log").push(messages);
                let answer = words(handover);
                async move { Ok(answer) }
            }
        };
        let tool = |_name: String, _arguments: Value| async { json!({"started": true}) };
        let outcome = outcome_of(
            run_inline(
                model,
                tool,
                refuse_proposals(),
                json!([{"role": "user", "content": "create a table"}]),
                &offered,
                true,
                true,
                false,
                MAX_TOOL_CALLS,
                |_| {},
            )
            .await,
        );

        let seen = seen.lock().expect("the log");
        assert_eq!(seen.len(), 2, "the model is asked exactly twice");
        let second = seen[1].as_array().expect("a list");
        assert_eq!(
            second.last().expect("a message"),
            &json!({"role": "user", "content": WRITE_INTENT_NUDGE})
        );
        assert_eq!(outcome.text.as_deref(), Some(handover));
    }

    #[tokio::test]
    async fn a_read_only_answer_is_not_nudged() {
        let offered = openai_tools(&mcp_tools(), false, true);
        let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let model = {
            let seen = Arc::clone(&seen);
            move |messages: Value, _with_tools: bool| {
                seen.lock().expect("the log").push(messages);
                let answer = words("```sql\nSELECT 1\n```");
                async move { Ok(answer) }
            }
        };
        let tool = |_name: String, _arguments: Value| async { json!({"started": true}) };
        let outcome = outcome_of(
            run_inline(
                model,
                tool,
                refuse_proposals(),
                json!([{"role": "user", "content": "show one"}]),
                &offered,
                true,
                true,
                false,
                MAX_TOOL_CALLS,
                |_| {},
            )
            .await,
        );

        let seen = seen.lock().expect("the log");
        assert_eq!(seen.len(), 1, "no nudge for a read-only answer");
        assert!(
            !seen[0]
                .as_array()
                .expect("a list")
                .iter()
                .any(|message| message["content"] == json!(WRITE_INTENT_NUDGE)),
            "a nudge message was sent"
        );
        assert_eq!(outcome.text.as_deref(), Some("```sql\nSELECT 1\n```"));
    }

    #[tokio::test]
    async fn ask_mode_without_propose_is_not_nudged() {
        let offered = openai_tools(&mcp_tools(), false, false);
        let handover = "Here is the statement:\n```sql\nCREATE TABLE bronze.x AS SELECT 1\n```\nRun it yourself.";
        let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let model = {
            let seen = Arc::clone(&seen);
            move |messages: Value, _with_tools: bool| {
                seen.lock().expect("the log").push(messages);
                let answer = words(handover);
                async move { Ok(answer) }
            }
        };
        let tool = |_name: String, _arguments: Value| async { json!({"started": true}) };
        let outcome = outcome_of(
            run_inline(
                model,
                tool,
                refuse_proposals(),
                json!([{"role": "user", "content": "create a table"}]),
                &offered,
                true,
                true,
                false,
                MAX_TOOL_CALLS,
                |_| {},
            )
            .await,
        );

        let seen = seen.lock().expect("the log");
        assert_eq!(seen.len(), 1, "Ask mode has no proposal to nudge toward");
        assert_eq!(outcome.text.as_deref(), Some(handover));
    }

    #[tokio::test]
    async fn a_nudge_can_lead_to_a_proposal() {
        let offered = openai_tools(&mcp_tools(), false, true);
        let handover = "Here is the statement:\n```sql\nCREATE TABLE bronze.x AS SELECT 1\n```\nRun it yourself.";
        let mut answers = vec![
            words(handover),
            tool_call(
                PROPOSE_TOOL,
                json!({"steps": [{"sql": "CREATE TABLE bronze.x AS SELECT 1"}], "reason": "asked"}),
            ),
        ]
        .into_iter();
        let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let model = {
            let seen = Arc::clone(&seen);
            move |messages: Value, _with_tools: bool| {
                seen.lock().expect("the log").push(messages);
                let answer = answers.next().expect("two prepared answers");
                async move { Ok(answer) }
            }
        };
        let tool = |_name: String, _arguments: Value| async { json!({"started": true}) };
        let called: Arc<Mutex<usize>> = Arc::new(Mutex::new(0));
        let propose = {
            let called = Arc::clone(&called);
            move |_steps: Value, _reason: String| {
                *called.lock().expect("the log") += 1;
                let action = stored_action("CREATE TABLE bronze.x AS SELECT 1");
                async move { Ok(action) }
            }
        };
        let outcome = outcome_of(
            run_inline(
                model,
                tool,
                propose,
                json!([{"role": "user", "content": "create a table"}]),
                &offered,
                true,
                true,
                false,
                MAX_TOOL_CALLS,
                |_| {},
            )
            .await,
        );

        assert_eq!(seen.lock().expect("the log").len(), 2);
        assert_eq!(*called.lock().expect("the log"), 1);
        assert!(outcome.pending.is_some());
    }
}
