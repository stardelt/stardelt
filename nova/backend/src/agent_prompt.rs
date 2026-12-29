//! The Agent-mode system prompt: a capability card built from the plan lists and the
//! offered read tools, plus four worked examples (stardelt/stardelt#3728 slice 1).

/// The names of the read-class tools a tool list publishes, sorted alphabetically.
pub(crate) fn read_tools_from(tools_value: &serde_json::Value) -> Vec<String> {
    let mut names: Vec<String> = tools_value
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[])
        .iter()
        .filter(|tool| {
            let name = tool
                .get("name")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            if name == "harness_config" {
                return false;
            }
            let class = tool
                .pointer("/_meta/stardelt.io~1class")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_else(|| crate::mcp::tool_class(name));
            class == "read"
        })
        .filter_map(|tool| {
            tool.get("name")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
        })
        .collect();
    names.sort();
    names
}

/// The names of the read-class tools `crate::mcp::tools()` publishes, sorted alphabetically.
#[cfg(test)]
fn read_tools() -> Vec<String> {
    read_tools_from(&crate::mcp::tools())
}

/// The short capability card: what the model may read, what it may propose, what it cannot
/// do, and the grounding rules that stay.
#[cfg(test)]
pub(crate) fn capability_card() -> String {
    capability_card_for(&crate::mcp::tools())
}

/// The short capability card built from the tools a policy enables, so a disabled tool
/// disappears from what the model is told it may read.
pub(crate) fn capability_card_for(tools_value: &serde_json::Value) -> String {
    let reads = read_tools_from(tools_value).join(", ");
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
        "You answer questions about the data the person may read, using the tools. \
You can read with: {reads}. \
Anything you can say in SQL, propose as SQL: one complete statement per SQL step, named with `catalog.schema.table` when you write SQL. \
You can change data and create objects only by proposing a plan with propose_actions (1 to 5 steps), SQL steps first. \
A SQL step is in one of three classes: \
change (INSERT, UPDATE, DELETE with WHERE, MERGE, CREATE TABLE … AS) runs after the person approves; \
destructive (DROP, TRUNCATE, DELETE without WHERE, ALTER … DROP, CREATE OR REPLACE over an existing object) shows the step red on the card and the person must type the object's name; a destructive statement must name its catalog, and on a production catalog only an administrator may propose it; \
never (GRANT, REVOKE and role/access statements) is refused with `access is managed on the Catalog resource, not with SQL`, and a statement that cannot be parsed is refused with `this statement cannot be proposed`; say the refusal's sentence and do not retry it. \
Then tool steps ({tools}), operations ({operations}), and operations that take a body, after operation_schema ({body_operations}). \
Creating a pipeline, a stream or a namespace, backfilling a pipeline and stopping or resuming a stream are data writes the person's own buttons make: propose them as {{\"operation\": \"…\", \"path\": {{…}}, \"body\": {{…}}}} after calling operation_schema with the operation for the body's shape. \
You cannot fetch external URLs directly (Agent pods have no internet egress); \
when a person asks to load data from an external URL, a public file (CSV, JSON or Parquet), an API or a dataset host such as Kaggle, offer and propose a governed bronze ingestion Pipeline: call operation_schema for pipelines_create (and my_access if you need a writable catalog), save a concise ingestion notebook with notebook_save that downloads over HTTPS and writes a bronze table, then propose pipelines_create; if the source needs credentials (such as a Kaggle API token), note that a Connection must be created first. \
Never fabricate download contents or pretend you fetched a URL. \
Never invent a table, a column or a number. Never invent a check either: \
when you say you checked something it must be one of your tool calls in this conversation, \
and never claim a check you did not make. \
Call only the tools in your list (the platform notes below name tools of other clients you cannot call). \
The person sees the steps and approves or rejects them once, so never say a step ran before approval. \
After the person approves, Nova sends you the steps' results and the task continues: read every write back with `sql_read` and cite the check in your final answer. \
If another change is needed, propose it again with propose_actions. \
A documentation, eval, notebook or dashboard write is not a data change, so do not check `my_access` for it."
    )
}

/// Four compact worked examples for the Agent prompt.
pub(crate) fn worked_examples() -> &'static str {
    "Worked examples:\n\
1. Table, then dashboard: look the table's columns up with catalog_describe, then call propose_actions \
with {\"sql\": \"CREATE TABLE … AS …\"} and {\"tool\": \"dashboard_apply\", \"arguments\": {\"dashboard\": {…}}} \
and a reason; after approval, read the table back with sql_read and report the rows and the dashboard title.\n\
2. Permission error: when propose_actions answers the no-write sentence for a catalog (for example \
`you may not write gold: …`), call my_access, pick a catalog the person may write and propose the same step \
there; when none is writable, say which groups may write it instead.\n\
3. Pipeline run with a read-back: look the pipeline up with pipeline_runs, then call propose_actions \
with {\"tool\": \"pipeline_start\", \"arguments\": {\"pipeline\": \"<namespace>/<name>\"}}; after approval, \
read its output table with sql_read and report the rows.\n\
4. External dataset into a bronze pipeline: explain that you do not fetch external URLs directly, call \
operation_schema with \"pipelines_create\" (and my_access if needed to pick a writable catalog), then propose \
a governed plan with notebook_save (code that downloads over HTTPS and writes into <catalog>.bronze.<table>) \
and pipelines_create; if the source requires credentials (such as a Kaggle API token), state which Connection \
to create first before running the pipeline."
}

/// The Agent-mode system prompt built from the tools a policy enables: the capability card,
/// a blank line, then the worked examples.
pub(crate) fn agent_prompt_for(tools_value: &serde_json::Value) -> String {
    format!(
        "{}\n\n{}",
        capability_card_for(tools_value),
        worked_examples()
    )
}

/// The Agent-mode system prompt under the built-in defaults: the capability card, a blank
/// line, then the worked examples.
#[cfg(test)]
pub(crate) fn agent_prompt() -> String {
    agent_prompt_for(&crate::mcp::tools())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capability_card_names_every_plan_entry_and_read_tool() {
        let card = capability_card();
        for tool in crate::agent_actions::PLAN_TOOLS {
            assert!(card.contains(tool), "card lost tool {tool}: {card}");
        }
        for (name, _) in crate::agent_actions::PLAN_OPERATIONS {
            assert!(card.contains(name), "card lost operation {name}: {card}");
        }
        for (name, _) in crate::agent_actions::PLAN_BODY_OPERATIONS {
            assert!(
                card.contains(name),
                "card lost body operation {name}: {card}"
            );
        }
        for name in read_tools() {
            assert!(card.contains(&name), "card lost read tool {name}: {card}");
        }
        for needle in [
            "propose_actions",
            "operation_schema",
            "my_access",
            "dashboard_apply",
            "pipeline_start",
            "SQL",
            "change",
            "destructive",
            "Catalog resource",
            "this statement cannot be proposed",
            "never claim a check you did not make",
            "never say a step ran before approval",
            "After the person approves",
            "read every write back with `sql_read`",
            "are data writes",
            "cannot fetch external URLs",
            "notebook_save",
            "pipelines_create",
            "Connection",
            "bronze",
            "Never fabricate download contents",
        ] {
            assert!(card.contains(needle), "card lost {needle}: {card}");
        }
    }

    #[test]
    fn worked_examples_cover_the_four_stories() {
        let examples = worked_examples();
        for heading in [
            "Table, then dashboard",
            "Permission error",
            "Pipeline run with a read-back",
            "External dataset into a bronze pipeline",
        ] {
            assert!(
                examples.contains(heading),
                "examples lost {heading}: {examples}"
            );
        }
        for needle in [
            "propose_actions",
            "sql_read",
            "my_access",
            "pipeline_start",
            "dashboard_apply",
            "notebook_save",
            "pipelines_create",
            "Connection",
            "bronze",
        ] {
            assert!(
                examples.contains(needle),
                "examples lost {needle}: {examples}"
            );
        }
    }
}
