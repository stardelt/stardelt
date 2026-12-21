"""``stardelt agent``: an agent in the terminal (agent harness slice 3, stardelt/stardelt#2381).

The agent runs on the person's own device and holds no key of its own:

- its tools are the package's own read-only MCP tools, in-process (``stardelt.mcp.Server``), so a call
  runs as the signed-in person through the same public API;
- its model is a ``ModelEndpoint`` of the platform, reached through Nova's OpenAI-compatible proxy
  ``/api/models/{endpoint}/v1/chat/completions`` with the person's token, so the endpoint's key stays in
  the cluster;
- its identity is the sign-in ``stardelt login`` already stored.

The loop is bounded: a task costs at most ``max_steps`` model calls and ``max_tools`` tool calls, then
the model is asked once more without tools to answer in words. The served ``harness_config`` inline
budget sets the defaults; an explicit argument or the endpoint's ``maxToolCalls`` (1..24) wins.

The loop withholds ``sql_read``'s rows unless the endpoint's ``sendRows`` is on, and the model then gets
the columns and the row count.
"""

import json
import time

from stardelt.api import StardeltApiError

NO_ENDPOINT = "no model endpoint is offered to agents; an administrator adds the agents purpose to one"
ROWS_WITHHELD = "rows are not sent to this model (sendRows is off)"
SHOWN_ARGUMENTS = 120

PROPOSE_TOOL = "propose_actions"
PROPOSE_UNAVAILABLE = "this tool is not available in Ask mode"
PROPOSED_TEXT = "I proposed a plan; approve or reject it in the Agent panel."

JOB_POLL_SECONDS = 2
JOB_REJECTED_TEXT = "The person rejected the plan."
JOB_EXPIRED_TEXT = "The plan expired before the person approved it."
JOB_FAILED_TEXT = "The job failed before the plan was decided."


class _BudgetCap(Exception):
    def __init__(self, kind, limit, spent):
        super().__init__(kind)
        self.kind = kind
        self.limit = limit
        self.spent = spent


def load_config(nova):
    """The served Agent loop specification, or ValueError when the answer is not one."""
    config = nova.call("harness_config")
    if (
        not isinstance(config, dict)
        or not isinstance(config.get("systemPrompt"), str)
        or not isinstance(config.get("tools"), list)
    ):
        raise ValueError("harness_config did not return the loop specification")
    return config


def openai_tools(listed, propose=False, config=None):
    """MCP `tools/list` entries -> OpenAI function tools (D2)."""
    tools = [
        {
            "type": "function",
            "function": {
                "name": tool["name"],
                "description": tool.get("description") or "",
                "parameters": tool.get("inputSchema") or {"type": "object", "properties": {}},
            },
        }
        for tool in listed
    ]
    if propose:
        schema = None
        if isinstance(config, dict):
            for tool in config.get("tools") or []:
                function = tool.get("function") if isinstance(tool, dict) else None
                if isinstance(function, dict) and function.get("name") == PROPOSE_TOOL:
                    schema = function
                    break
        if schema is None:
            raise ValueError("harness_config has no propose_actions tool")
        tools.append(
            {
                "type": "function",
                "function": {
                    "name": PROPOSE_TOOL,
                    "description": schema.get("description") or "",
                    "parameters": schema.get("parameters") or {"type": "object", "properties": {}},
                },
            }
        )
    return tools


def pick_endpoint(rows, wanted=None):
    """The endpoint name to use (D1), or raise ValueError with the D1 sentence."""
    if wanted:
        return wanted
    for row in rows or []:
        if "agents" in (row.get("purposes") or []) and row.get("reachable") is True:
            return row.get("name")
    raise ValueError(NO_ENDPOINT)


def endpoint_send_rows(rows, name):
    """Whether that endpoint lets query rows reach the model (D4); off unless its row says true."""
    for row in rows or []:
        if row.get("name") == name:
            return row.get("sendRows") is True
    return False


def endpoint_send_aggregates(rows, name):
    """Whether that endpoint lets a one-row, one-column result reach the model (#3112); off unless its row says true."""
    for row in rows or []:
        if row.get("name") == name:
            return row.get("sendAggregates") is True
    return False


def one_value(text):
    """A `sql_read` result text holding one row of one column, and no error."""
    try:
        result = json.loads(text)
    except (TypeError, ValueError):
        return False
    if not isinstance(result, dict) or "error" in result:
        return False
    rows = result.get("rows")
    columns = result.get("columns")
    return (
        isinstance(rows, list) and len(rows) == 1 and isinstance(rows[0], list) and len(rows[0]) == 1
        and isinstance(columns, list) and len(columns) == 1
    )


def endpoint_max_tools(rows, name):
    """This endpoint's tool-call cap (D5), 1 to 24 as the resource allows; None when its row names none."""
    for row in rows or []:
        if row.get("name") == name and isinstance(row.get("maxToolCalls"), int):
            return min(24, max(1, row["maxToolCalls"]))
    return None


def without_rows(text):
    """A `sql_read` result with its rows replaced by its count, as Nova's Agent serves it (D4)."""
    try:
        result = json.loads(text)
    except (TypeError, ValueError):
        # `mcp` cuts a tool result at MAX_TEXT; a cut result is no longer JSON and may end inside a
        # row. Fail closed: the model gets no rows rather than the raw text.
        if isinstance(text, str) and text.lstrip().startswith("{"):
            return json.dumps({"columns": [], "rowCount": 0, "note": ROWS_WITHHELD}, ensure_ascii=False)
        return text
    if not isinstance(result, dict) or "rows" not in result:
        return text
    return json.dumps(
        {
            "columns": result.get("columns", []),
            "rowCount": result.get("rowCount", 0),
            "note": ROWS_WITHHELD,
        },
        ensure_ascii=False,
    )


def ask(nova, server, endpoint, messages, *, max_steps=None, max_tools=None, send_rows=False, send_aggregates=False, say=lambda line: None, propose=None, config=None):
    """Run the loop for the last user message in `messages`; return the answer text.

    `messages` is extended in place, so a REPL keeps the thread. When `propose` is a
    callable, the model is offered `propose_actions`: a call to it invokes
    `propose(arguments)` and ends the turn. Without it, such a call is answered
    "this tool is not available in Ask mode" and the loop goes on.
    """
    if config is None:
        config = load_config(nova)
    inline = config["budgets"]["inline"]
    if max_steps is None:
        max_steps = inline["maxModelCalls"]
    if max_tools is None:
        max_tools = inline["maxToolCalls"]
    result_limit = inline["maxToolResultChars"]
    budget_hint = config["recoveryHints"]["budgetSpent"]
    system_prompt = config["systemPrompt"]
    listed = (server.handle({"jsonrpc": "2.0", "id": 0, "method": "tools/list"}) or {}).get("result") or {}
    offer_propose = callable(propose)
    tools = openai_tools(listed.get("tools") or [], propose=offer_propose, config=config)
    path = f"/api/models/{endpoint}/v1/chat/completions"
    used_tools = 0
    hit_cap = False
    for _ in range(max(0, max_steps)):
        body = {"messages": [{"role": "system", "content": system_prompt}] + messages}
        if tools:
            body["tools"] = tools
        message = _message_of(nova._request("POST", path, json=body).json())
        calls = message.get("tool_calls") or []
        if not calls:
            text = message.get("content") or ""
            messages.append({"role": "assistant", "content": text})
            return text
        if used_tools + len(calls) > max_tools:
            hit_cap = True
            break
        messages.append(message)
        for index, call in enumerate(calls):
            name = (call.get("function") or {}).get("name") or ""
            arguments = _arguments_of(call)
            if name == PROPOSE_TOOL:
                if offer_propose:
                    propose(arguments)
                    messages.append({"role": "assistant", "content": PROPOSED_TEXT})
                    return PROPOSED_TEXT
                text = PROPOSE_UNAVAILABLE
                messages.append({"role": "tool", "tool_call_id": call.get("id"), "content": text})
                continue
            say(f"· {name} {_cut(json.dumps(arguments, ensure_ascii=False), SHOWN_ARGUMENTS)}")
            reply = server.handle(
                {
                    "jsonrpc": "2.0",
                    "id": index + 1,
                    "method": "tools/call",
                    "params": {"name": name, "arguments": arguments},
                }
            )
            result = (reply or {}).get("result") or {}
            text = "".join(
                part.get("text") or "" for part in result.get("content") or [] if isinstance(part, dict)
            )
            if name == "sql_read" and not send_rows and not (send_aggregates and one_value(text)):
                text = without_rows(text)
            if len(text) > result_limit:
                text = text[:result_limit] + f"\n… cut at {result_limit} characters; narrow the request"
            messages.append({"role": "tool", "tool_call_id": call.get("id"), "content": text or "(no content)"})
            used_tools += 1
    messages.append({"role": "user", "content": budget_hint})
    body = {"messages": [{"role": "system", "content": system_prompt}] + messages}
    message = _message_of(nova._request("POST", path, json=body).json())
    text = message.get("content") or ""
    if text and (used_tools >= max_tools or hit_cap):
        text = f"{text}\n\nI stopped after {max_tools} tool calls, so this answer may be incomplete; ask a narrower follow-up to go on."
    messages.append({"role": "assistant", "content": text})
    return text


def run_job(
    nova,
    server,
    endpoint,
    messages,
    *,
    job_id,
    config=None,
    say=lambda line: None,
    on_budget=lambda event: None,
    poll_seconds=None,
    send_rows=False,
    send_aggregates=False,
):
    """Run one durable pod job: the pod budget, plans through Nova, and final words.

    The loop uses the served ``budgets.pod`` limits. A ``propose_actions`` call posts the
    plan to Nova (``agent_job_propose``) and polls ``agent_job_proposal`` until the person
    decides; an approved plan's observation continues the loop, a rejected or expired plan
    ends it with that sentence, and a cancelled job raises the door's 409 sentence. Each
    budget cap emits one ``on_budget`` event and asks the model once more without tools.
    """
    if config is None:
        config = load_config(nova)
    pod = config["budgets"]["pod"]
    max_model_calls = pod["maxModelCalls"]
    max_tool_calls = pod["maxToolCalls"]
    max_proposals = pod["maxProposals"]
    max_minutes = pod["maxMinutes"]
    result_limit = pod["maxToolResultChars"]
    budget_hint = config["recoveryHints"]["budgetSpent"]
    system_prompt = config["systemPrompt"]
    listed = (server.handle({"jsonrpc": "2.0", "id": 0, "method": "tools/list"}) or {}).get("result") or {}
    tools = openai_tools(listed.get("tools") or [], propose=True, config=config)
    path = f"/api/models/{endpoint}/v1/chat/completions"
    poll = JOB_POLL_SECONDS if poll_seconds is None else poll_seconds
    started = time.monotonic()
    deadline = started + max_minutes * 60
    model_calls = 0
    used_tools = 0
    proposals = 0

    def check_wall():
        if time.monotonic() >= deadline:
            raise _BudgetCap("minutes", max_minutes, int((time.monotonic() - started) // 60))

    def stop(text):
        messages.append({"role": "assistant", "content": text})
        return text

    try:
        while True:
            check_wall()
            if model_calls >= max_model_calls:
                raise _BudgetCap("modelCalls", max_model_calls, model_calls)
            if used_tools >= max_tool_calls:
                raise _BudgetCap("toolCalls", max_tool_calls, used_tools)
            if proposals >= max_proposals:
                raise _BudgetCap("proposals", max_proposals, proposals)
            body = {"messages": [{"role": "system", "content": system_prompt}] + messages}
            if tools:
                body["tools"] = tools
            message = _message_of(nova._request("POST", path, json=body).json())
            model_calls += 1
            calls = message.get("tool_calls") or []
            if not calls:
                text = message.get("content") or ""
                return stop(text)
            planned_tools = sum(
                1 for call in calls if ((call.get("function") or {}).get("name") or "") != PROPOSE_TOOL
            )
            planned_proposals = len(calls) - planned_tools
            if used_tools + planned_tools > max_tool_calls:
                raise _BudgetCap("toolCalls", max_tool_calls, used_tools)
            if proposals + planned_proposals > max_proposals:
                raise _BudgetCap("proposals", max_proposals, proposals)
            messages.append(message)
            for index, call in enumerate(calls):
                name = (call.get("function") or {}).get("name") or ""
                arguments = _arguments_of(call)
                if name == PROPOSE_TOOL:
                    proposals += 1
                    try:
                        plan = nova.call(
                            "agent_job_propose",
                            path={"id": job_id},
                            body={"steps": arguments.get("steps"), "reason": arguments.get("reason") or ""},
                        )
                    except StardeltApiError as error:
                        messages.append(
                            {
                                "role": "tool",
                                "tool_call_id": call.get("id"),
                                "content": f"the plan was not accepted: {error.message}",
                            }
                        )
                        continue
                    outcome = _poll_proposal(nova, job_id, plan, poll, check_wall, deadline)
                    if outcome[0] == "approved":
                        messages.append(
                            {"role": "tool", "tool_call_id": call.get("id"), "content": outcome[1]}
                        )
                        continue
                    return stop(outcome[1])
                say(f"· {name} {_cut(json.dumps(arguments, ensure_ascii=False), SHOWN_ARGUMENTS)}")
                reply = server.handle(
                    {
                        "jsonrpc": "2.0",
                        "id": index + 1,
                        "method": "tools/call",
                        "params": {"name": name, "arguments": arguments},
                    }
                )
                result = (reply or {}).get("result") or {}
                text = "".join(
                    part.get("text") or "" for part in result.get("content") or [] if isinstance(part, dict)
                )
                if name == "sql_read" and not send_rows and not (send_aggregates and one_value(text)):
                    text = without_rows(text)
                if len(text) > result_limit:
                    text = text[:result_limit] + f"\n… cut at {result_limit} characters; narrow the request"
                messages.append(
                    {"role": "tool", "tool_call_id": call.get("id"), "content": text or "(no content)"}
                )
                used_tools += 1
    except _BudgetCap as cap:
        on_budget({"kind": cap.kind, "limit": cap.limit, "spent": cap.spent})
        messages.append({"role": "user", "content": budget_hint})
        body = {"messages": [{"role": "system", "content": system_prompt}] + messages}
        message = _message_of(nova._request("POST", path, json=body).json())
        text = message.get("content") or ""
        if text:
            text = (
                f"{text}\n\nI stopped after {max_tool_calls} tool calls, so this answer may be "
                "incomplete; ask a narrower follow-up to go on."
            )
        return stop(text)


def _poll_proposal(nova, job_id, plan, poll_seconds, check_wall, deadline):
    """Poll Nova for one stored plan's decision; return ("approved", text) or ("stop", sentence)."""
    action_id = plan.get("id")
    while True:
        check_wall()
        result = nova.call("agent_job_proposal", path={"id": job_id, "actionId": action_id}) or {}
        state = result.get("state")
        if state == "pending":
            check_wall()
            remaining = deadline - time.monotonic()
            wait = min(poll_seconds, max(0.0, remaining))
            if wait > 0:
                time.sleep(wait)
            continue
        if state == "approved":
            return ("approved", result.get("observation") or "")
        if state == "rejected":
            return ("stop", JOB_REJECTED_TEXT)
        if state == "expired":
            return ("stop", JOB_EXPIRED_TEXT)
        if state == "cancelled":
            raise StardeltApiError(409, "the job was cancelled")
        return ("stop", JOB_FAILED_TEXT)


def _message_of(answer):
    """The first choice's message of an OpenAI chat-completions answer."""
    choices = answer.get("choices") if isinstance(answer, dict) else None
    if not choices:
        return {"content": ""}
    return choices[0].get("message") or {"content": ""}


def _arguments_of(call):
    """A tool call's arguments as an object: the proxy passes the provider's JSON text through."""
    function = call.get("function") or {}
    arguments = function.get("arguments")
    if isinstance(arguments, dict):
        return arguments
    if not arguments:
        return {}
    try:
        parsed = json.loads(arguments)
    except (TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _cut(text, limit):
    return text if len(text) <= limit else text[: limit - 1] + "…"
