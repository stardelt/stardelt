"""The agent in the terminal (stardelt.agent, `stardelt agent`). No network: a fake Nova and a real mcp.Server."""

import json

import pytest

from stardelt import agent, api, mcp
from tests.test_api import FakeResponse

CATALOG_SEARCH = {"results": [{"namespace": "shop", "table": "orders", "catalog": "silver"}]}
HARNESS_CONFIG = {
    "systemPrompt": "served prompt",
    "tools": [
        {
            "type": "function",
            "function": {
                "name": "propose_actions",
                "description": "served propose",
                "parameters": {
                    "type": "object",
                    "properties": {"steps": {"type": "array"}, "reason": {"type": "string"}},
                    "required": ["steps", "reason"],
                },
            },
        }
    ],
    "budgets": {
        "inline": {
            "maxModelCalls": 3,
            "maxToolCalls": 2,
            "maxProposals": 3,
            "maxMinutes": 10,
            "maxToolResultChars": 50,
        },
        "pod": {
            "maxModelCalls": 60,
            "maxToolCalls": 120,
            "maxProposals": 10,
            "maxMinutes": 120,
            "maxToolResultChars": 8000,
        },
    },
    "recoveryHints": {"budgetSpent": "served budget hint"},
}


def config_with(**inline):
    config = json.loads(json.dumps(HARNESS_CONFIG))
    config["budgets"]["inline"].update(inline)
    return config


def job_config(**pod):
    config = json.loads(json.dumps(HARNESS_CONFIG))
    config["budgets"]["pod"].update(pod)
    return config


ROOMY_CONFIG = config_with(maxToolResultChars=20000)

SQL_VIEW = {
    "statementId": "q1",
    "state": "SUCCEEDED",
    "columns": [{"name": "one", "type": "integer"}],
    "rows": [[1]],
    "rowCount": 1,
    "truncated": False,
}


class FakeNova:
    """A Nova that answers canned chat-completions bodies, job operations and one catalog operation."""

    def __init__(
        self,
        *answers,
        endpoints=None,
        operation=None,
        config=None,
        plans=None,
        proposal_answers=None,
        propose_errors=None,
    ):
        self.answers = list(answers)
        self.bodies = []
        self.requests = []
        self.endpoints = list(endpoints or [])
        self.operation = CATALOG_SEARCH if operation is None else operation
        self.config = HARNESS_CONFIG if config is None else config
        self.plans = list(plans or [])
        self.proposal_answers = list(proposal_answers or [])
        self.propose_errors = list(propose_errors or [])
        self.proposed = []
        self.polled = []

    def _request(self, method, path, **kwargs):
        self.requests.append((method, path))
        self.bodies.append(kwargs.get("json"))
        return FakeResponse(payload=self.answers.pop(0))

    def call(self, operation_id, path=None, query=None, body=None):
        if operation_id == "harness_config":
            return self.config
        if operation_id == "model_endpoints_list":
            return self.endpoints
        if operation_id == "agent_job_propose":
            self.proposed.append({"path": path, "body": body})
            if self.propose_errors:
                error = self.propose_errors.pop(0)
                if error is not None:
                    raise error
            if self.plans:
                return self.plans.pop(0) if len(self.plans) > 1 else self.plans[0]
            return {
                "id": "action-1",
                "statement": "add one customer",
                "reason": (body or {}).get("reason") or "",
                "expiresAt": "2026-12-21T20:15:00Z",
                "steps": (body or {}).get("steps") or [],
            }
        if operation_id == "agent_job_proposal":
            self.polled.append({"path": path})
            if not self.proposal_answers:
                return {"state": "approved", "observation": "the approved observation"}
            if len(self.proposal_answers) > 1:
                return self.proposal_answers.pop(0)
            return self.proposal_answers[0]
        return self.operation


def answer(content=None, tool_calls=None):
    message = {"role": "assistant", "content": content}
    if tool_calls:
        message["tool_calls"] = tool_calls
    finish = "tool_calls" if tool_calls else "stop"
    return {"choices": [{"index": 0, "message": message, "finish_reason": finish}]}


def tool_call(id_, name, arguments):
    return {"id": id_, "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}}


def test_openai_tools_converts_the_mcp_list():
    listed = mcp.Server(FakeNova()).handle({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})["result"]["tools"]
    converted = agent.openai_tools(listed)
    assert [t["function"]["name"] for t in converted] == [t["name"] for t in listed]
    assert all(t["type"] == "function" for t in converted)
    search = next(t for t in converted if t["function"]["name"] == "catalog_search")
    listed_search = next(t for t in listed if t["name"] == "catalog_search")
    assert search["function"]["parameters"] == listed_search["inputSchema"]
    assert search["function"]["description"] == listed_search["description"]


def test_pick_endpoint_takes_the_first_reachable_agents_endpoint():
    rows = [
        {"name": "ask-only", "purposes": ["ask"], "reachable": True},
        {"name": "unreachable", "purposes": ["ask", "agents"], "reachable": False},
        {"name": "not-probed", "purposes": ["ask", "agents"], "reachable": None},
        {"name": "first", "purposes": ["ask", "agents"], "reachable": True},
        {"name": "second", "purposes": ["agents"], "reachable": True},
    ]
    assert agent.pick_endpoint(rows) == "first"
    assert agent.pick_endpoint(rows, "second") == "second"


def test_pick_endpoint_without_one_raises_the_sentence():
    rows = [
        {"name": "ask-only", "purposes": ["ask"], "reachable": True},
        {"name": "dark", "purposes": ["ask", "agents"], "reachable": False},
    ]
    with pytest.raises(ValueError) as raised:
        agent.pick_endpoint(rows)
    assert str(raised.value) == agent.NO_ENDPOINT
    assert str(raised.value) == (
        "no model endpoint is offered to agents; an administrator adds the agents purpose to one"
    )
    with pytest.raises(ValueError):
        agent.pick_endpoint([])


def test_ask_runs_a_tool_and_returns_the_answer():
    nova = FakeNova(
        answer(tool_calls=[tool_call("call_1", "catalog_search", {"q": "orders"})]),
        answer(content="silver.shop.orders holds the orders."),
    )
    server = mcp.Server(nova)
    messages = [{"role": "user", "content": "where are the orders?"}]
    said = []

    text = agent.ask(nova, server, "local", messages, say=said.append, config=ROOMY_CONFIG)

    assert text == "silver.shop.orders holds the orders."
    assert nova.requests == [
        ("POST", "/api/models/local/v1/chat/completions"),
        ("POST", "/api/models/local/v1/chat/completions"),
    ]
    first = nova.bodies[0]
    assert first["messages"][0] == {"role": "system", "content": HARNESS_CONFIG["systemPrompt"]}
    offered = server.handle({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})["result"]["tools"]
    assert [t["function"]["name"] for t in first["tools"]] == [t["name"] for t in offered]
    tool_messages = [m for m in nova.bodies[1]["messages"] if m["role"] == "tool"]
    assert tool_messages == [
        {"role": "tool", "tool_call_id": "call_1", "content": json.dumps(CATALOG_SEARCH, ensure_ascii=False)}
    ]
    assert said == ['· catalog_search {"q": "orders"}']
    assert messages[-1] == {"role": "assistant", "content": "silver.shop.orders holds the orders."}


def test_ask_stops_at_the_tool_cap_and_asks_for_words():
    nova = FakeNova(
        answer(tool_calls=[tool_call("call_1", "catalog_search", {"q": "orders"})]),
        answer(tool_calls=[tool_call("call_2", "catalog_search", {"q": "customers"})]),
        answer(content="I could not finish looking; here is what I know."),
    )
    server = mcp.Server(nova)
    messages = [{"role": "user", "content": "everything about shop"}]
    said = []

    text = agent.ask(nova, server, "local", messages, max_tools=1, say=said.append)

    assert text == (
        "I could not finish looking; here is what I know.\n\n"
        "I stopped after 1 tool calls, so this answer may be incomplete; "
        "ask a narrower follow-up to go on."
    )
    assert len(nova.bodies) == 3
    last = nova.bodies[-1]
    assert "tools" not in last
    assert last["messages"][-1] == {"role": "user", "content": HARNESS_CONFIG["recoveryHints"]["budgetSpent"]}
    assert said == ['· catalog_search {"q": "orders"}']


def test_ask_notes_the_cap_when_one_answer_carries_too_many_calls():
    nova = FakeNova(
        answer(
            tool_calls=[
                tool_call("call_1", "catalog_search", {"q": "orders"}),
                tool_call("call_2", "catalog_search", {"q": "customers"}),
            ]
        ),
        answer(content="I could not finish looking; here is what I know."),
    )
    server = mcp.Server(nova)
    messages = [{"role": "user", "content": "everything about shop"}]
    said = []

    text = agent.ask(nova, server, "local", messages, max_tools=1, say=said.append)

    assert text == (
        "I could not finish looking; here is what I know.\n\n"
        "I stopped after 1 tool calls, so this answer may be incomplete; "
        "ask a narrower follow-up to go on."
    )
    assert len(nova.bodies) == 2
    last = nova.bodies[-1]
    assert "tools" not in last
    assert last["messages"][-1] == {"role": "user", "content": HARNESS_CONFIG["recoveryHints"]["budgetSpent"]}
    assert said == []


def test_endpoint_max_tools_defaults_without_a_row_value():
    rows = [
        {"name": "capped", "maxToolCalls": 3},
        {"name": "missing"},
        {"name": "string", "maxToolCalls": "many"},
        {"name": "zero", "maxToolCalls": 0},
        {"name": "huge", "maxToolCalls": 4000000000},
    ]
    assert agent.endpoint_max_tools(rows, "capped") == 3
    assert agent.endpoint_max_tools(rows, "zero") == 1
    assert agent.endpoint_max_tools(rows, "huge") == 24
    assert agent.endpoint_max_tools(rows, "missing") is None
    assert agent.endpoint_max_tools(rows, "string") is None
    assert agent.endpoint_max_tools(rows, "unknown") is None
    assert agent.endpoint_max_tools([], "capped") is None


def test_the_thread_is_kept_between_questions():
    nova = FakeNova(
        answer(content="silver.shop.orders is the orders table."),
        answer(content="it has 42 rows."),
    )
    server = mcp.Server(nova)
    messages = []

    messages.append({"role": "user", "content": "where are the orders?"})
    agent.ask(nova, server, "local", messages)
    messages.append({"role": "user", "content": "how many rows?"})
    agent.ask(nova, server, "local", messages)

    assert nova.bodies[1]["messages"][1:] == [
        {"role": "user", "content": "where are the orders?"},
        {"role": "assistant", "content": "silver.shop.orders is the orders table."},
        {"role": "user", "content": "how many rows?"},
    ]


def test_endpoint_send_rows_is_off_unless_the_row_says_true():
    rows = [
        {"name": "off", "sendRows": False},
        {"name": "on", "sendRows": True},
        {"name": "missing"},
        {"name": "string", "sendRows": "yes"},
    ]
    assert agent.endpoint_send_rows(rows, "on") is True
    assert agent.endpoint_send_rows(rows, "off") is False
    assert agent.endpoint_send_rows(rows, "missing") is False
    assert agent.endpoint_send_rows(rows, "string") is False
    assert agent.endpoint_send_rows(rows, "unknown") is False
    assert agent.endpoint_send_rows([], "on") is False


def test_sql_read_rows_reach_the_model_only_when_send_rows_is_on():
    def sent(send_rows):
        nova = FakeNova(
            answer(tool_calls=[tool_call("call_1", "sql_read", {"sql": "select 1 as one"})]),
            answer(content="one is 1"),
            operation=SQL_VIEW,
        )
        messages = [{"role": "user", "content": "what is one?"}]
        agent.ask(nova, mcp.Server(nova), "local", messages, send_rows=send_rows, config=ROOMY_CONFIG)
        return json.loads(nova.bodies[1]["messages"][-1]["content"])

    assert sent(False) == {
        "columns": [{"name": "one", "type": "integer"}],
        "rowCount": 1,
        "note": agent.ROWS_WITHHELD,
    }
    assert sent(True)["rows"] == [[1]]


def test_endpoint_send_aggregates_is_off_unless_the_row_says_true():
    rows = [
        {"name": "off", "sendAggregates": False},
        {"name": "on", "sendAggregates": True},
        {"name": "missing"},
        {"name": "string", "sendAggregates": "yes"},
    ]
    assert agent.endpoint_send_aggregates(rows, "on") is True
    assert agent.endpoint_send_aggregates(rows, "off") is False
    assert agent.endpoint_send_aggregates(rows, "missing") is False
    assert agent.endpoint_send_aggregates(rows, "string") is False
    assert agent.endpoint_send_aggregates(rows, "unknown") is False
    assert agent.endpoint_send_aggregates([], "on") is False


def test_a_single_value_reaches_the_model_with_send_aggregates():
    def sent(send_rows, send_aggregates, operation=SQL_VIEW):
        nova = FakeNova(
            answer(tool_calls=[tool_call("call_1", "sql_read", {"sql": "select 1 as one"})]),
            answer(content="one is 1"),
            operation=operation,
        )
        messages = [{"role": "user", "content": "what is one?"}]
        agent.ask(nova, mcp.Server(nova), "local", messages, send_rows=send_rows, send_aggregates=send_aggregates, config=ROOMY_CONFIG)
        return nova.bodies[1]["messages"][-1]["content"]

    assert json.loads(sent(False, True))["rows"] == [[1]]
    withheld = json.loads(sent(False, False))
    assert withheld == {
        "columns": [{"name": "one", "type": "integer"}],
        "rowCount": 1,
        "note": agent.ROWS_WITHHELD,
    }
    two_rows = dict(SQL_VIEW, rows=[[1], [2]], rowCount=2)
    withheld = json.loads(sent(False, True, operation=two_rows))
    assert "rows" not in withheld
    assert withheld["note"] == agent.ROWS_WITHHELD


def test_without_rows_fails_closed_when_mcp_cut_the_result():
    secret = "SECRET-" + "x" * 190
    view = dict(
        SQL_VIEW,
        columns=[{"name": "c", "type": "varchar"}],
        rows=[[secret] for _ in range(200)],
        rowCount=200,
    )
    nova = FakeNova(
        answer(tool_calls=[tool_call("call_1", "sql_read", {"sql": "select c from t"})]),
        answer(content="done"),
        operation=view,
    )
    messages = [{"role": "user", "content": "what is in c?"}]

    raw = mcp.Server(FakeNova(operation=view)).handle(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "sql_read", "arguments": {"sql": "select c from t"}},
        }
    )["result"]["content"][0]["text"]
    assert len(raw) > mcp.MAX_TEXT and "SECRET-" in raw  # mcp cut it: not JSON any more
    agent.ask(nova, mcp.Server(nova), "local", messages, config=ROOMY_CONFIG)

    sent = nova.bodies[1]["messages"][-1]["content"]
    assert "SECRET-" not in sent
    assert json.loads(sent) == {"columns": [], "rowCount": 0, "note": agent.ROWS_WITHHELD}


def test_without_rows_keeps_a_sentence_that_is_not_a_result():
    assert agent.without_rows("cannot reach the platform") == "cannot reach the platform"


def test_propose_is_offered_only_with_a_callback():
    listed = mcp.Server(FakeNova()).handle({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})["result"]["tools"]

    offered = agent.openai_tools(listed)
    assert [t["function"]["name"] for t in offered] == [t["name"] for t in listed]
    assert agent.PROPOSE_TOOL not in [t["function"]["name"] for t in offered]

    with_propose = agent.openai_tools(listed, propose=True, config=HARNESS_CONFIG)
    propose = next(t for t in with_propose if t["function"]["name"] == agent.PROPOSE_TOOL)
    assert propose["function"]["description"] == "served propose"
    assert propose["function"]["parameters"] == HARNESS_CONFIG["tools"][0]["function"]["parameters"]


def test_a_proposal_ends_the_turn():
    plan = {"steps": [{"sql": "INSERT INTO silver.shop (id) VALUES (1)"}], "reason": "add one customer"}
    nova = FakeNova(answer(tool_calls=[tool_call("call_1", agent.PROPOSE_TOOL, plan)]))
    messages = [{"role": "user", "content": "add one customer"}]
    seen = []

    text = agent.ask(nova, mcp.Server(nova), "local", messages, propose=seen.append)

    assert text == agent.PROPOSED_TEXT
    assert seen == [plan]
    assert messages[-1] == {"role": "assistant", "content": agent.PROPOSED_TEXT}
    assert len(nova.bodies) == 1, "the turn ends: the model is not asked again"
    offered = nova.bodies[0]["tools"]
    assert agent.PROPOSE_TOOL in [t["function"]["name"] for t in offered]


def test_a_proposal_without_a_callback_is_refused_and_the_loop_goes_on():
    plan = {"steps": [{"sql": "INSERT INTO silver.shop (id) VALUES (1)"}], "reason": "add one customer"}
    nova = FakeNova(
        answer(tool_calls=[tool_call("call_1", agent.PROPOSE_TOOL, plan)]),
        answer(content="I can only read here."),
    )
    messages = [{"role": "user", "content": "add one customer"}]
    said = []

    text = agent.ask(nova, mcp.Server(nova), "local", messages, say=said.append)

    assert text == "I can only read here."
    tool_messages = [m for m in messages if m.get("role") == "tool"]
    assert tool_messages == [
        {"role": "tool", "tool_call_id": "call_1", "content": agent.PROPOSE_UNAVAILABLE}
    ]
    assert said == [], "a refused proposal is not a step"
    offered = nova.bodies[0]["tools"]
    assert agent.PROPOSE_TOOL not in [t["function"]["name"] for t in offered]


def test_the_system_prompt_comes_from_harness_config():
    config = json.loads(json.dumps(HARNESS_CONFIG))
    config["systemPrompt"] = "a served system prompt"
    nova = FakeNova(answer(content="ok"), config=config)
    agent.ask(nova, mcp.Server(nova), "local", [{"role": "user", "content": "hi"}])
    assert nova.bodies[0]["messages"][0] == {"role": "system", "content": "a served system prompt"}


def test_the_propose_schema_comes_from_harness_config():
    listed = mcp.Server(FakeNova()).handle({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})["result"]["tools"]
    with_propose = agent.openai_tools(listed, propose=True, config=HARNESS_CONFIG)
    propose = next(t for t in with_propose if t["function"]["name"] == agent.PROPOSE_TOOL)
    assert propose["function"]["description"] == "served propose"
    assert propose["function"]["parameters"] == HARNESS_CONFIG["tools"][0]["function"]["parameters"]

    with pytest.raises(ValueError) as missing:
        agent.openai_tools(listed, propose=True)
    assert str(missing.value) == "harness_config has no propose_actions tool"
    with pytest.raises(ValueError) as empty:
        agent.openai_tools(listed, propose=True, config={"tools": []})
    assert str(empty.value) == "harness_config has no propose_actions tool"

    nova = FakeNova(answer(content="ok"))
    agent.ask(nova, mcp.Server(nova), "local", [{"role": "user", "content": "hi"}], propose=lambda plan: None)
    offered = next(t for t in nova.bodies[0]["tools"] if t["function"]["name"] == agent.PROPOSE_TOOL)
    assert offered["function"]["description"] == "served propose"
    assert offered["function"]["parameters"] == HARNESS_CONFIG["tools"][0]["function"]["parameters"]


def test_the_inline_budgets_come_from_harness_config():
    # maxToolCalls = 2: the third tool call stops the loop and asks for words.
    nova = FakeNova(
        answer(tool_calls=[tool_call("1", "catalog_search", {"q": "a"})]),
        answer(tool_calls=[tool_call("2", "catalog_search", {"q": "b"})]),
        answer(tool_calls=[tool_call("3", "catalog_search", {"q": "c"})]),
        answer(content="done"),
    )
    text = agent.ask(nova, mcp.Server(nova), "local", [{"role": "user", "content": "hi"}], max_steps=5)
    assert len(nova.bodies) == 4
    assert text == (
        "done\n\nI stopped after 2 tool calls, so this answer may be incomplete; "
        "ask a narrower follow-up to go on."
    )

    # maxModelCalls = 3: three tool-call turns, then one final answer turn without tools.
    nova_model = FakeNova(
        answer(tool_calls=[tool_call("1", "catalog_search", {"q": "a"})]),
        answer(tool_calls=[tool_call("2", "catalog_search", {"q": "b"})]),
        answer(tool_calls=[tool_call("3", "catalog_search", {"q": "c"})]),
        answer(content="done"),
    )
    text = agent.ask(
        nova_model, mcp.Server(nova_model), "local", [{"role": "user", "content": "hi"}], max_tools=10
    )
    assert text == "done"
    assert len(nova_model.bodies) == 4
    assert "tools" not in nova_model.bodies[-1]


def test_a_tool_result_is_cut_at_max_tool_result_chars():
    nova = FakeNova(
        answer(tool_calls=[tool_call("1", "catalog_search", {"q": "orders"})]),
        answer(content="done"),
    )
    agent.ask(nova, mcp.Server(nova), "local", [{"role": "user", "content": "hi"}])
    full = json.dumps(CATALOG_SEARCH, ensure_ascii=False)
    assert len(full) > HARNESS_CONFIG["budgets"]["inline"]["maxToolResultChars"]
    sent = nova.bodies[1]["messages"][-1]["content"]
    assert sent == full[:50] + "\n… cut at 50 characters; narrow the request"


def test_the_budget_spent_hint_comes_from_harness_config():
    config = json.loads(json.dumps(HARNESS_CONFIG))
    config["recoveryHints"]["budgetSpent"] = "a served budget hint"
    nova = FakeNova(
        answer(tool_calls=[tool_call("1", "catalog_search", {"q": "x"})]),
        answer(content="done"),
        config=config,
    )
    agent.ask(nova, mcp.Server(nova), "local", [{"role": "user", "content": "hi"}], max_steps=1)
    assert nova.bodies[-1]["messages"][-1] == {"role": "user", "content": "a served budget hint"}


def test_load_config_rejects_an_answer_that_is_not_the_loop_specification():
    class Bad:
        def __init__(self, answer):
            self.answer = answer

        def call(self, operation_id):
            return self.answer

    for bad in (None, [], {}, {"systemPrompt": "x"}, {"systemPrompt": 1, "tools": []}, {"systemPrompt": "x", "tools": {}}):
        with pytest.raises(ValueError) as raised:
            agent.load_config(Bad(bad))
        assert str(raised.value) == "harness_config did not return the loop specification"


def test_run_job_streams_a_tool_and_answers_with_the_pod_budget():
    nova = FakeNova(
        answer(tool_calls=[tool_call("call_1", "catalog_search", {"q": "orders"})]),
        answer(content="silver.shop.orders holds the orders."),
    )
    messages = [{"role": "user", "content": "where are the orders?"}]
    said = []
    budgets = []

    text = agent.run_job(
        nova,
        mcp.Server(nova),
        "local",
        messages,
        job_id="job-1",
        say=said.append,
        on_budget=budgets.append,
        config=ROOMY_CONFIG,
    )

    assert text == "silver.shop.orders holds the orders."
    assert said == ['· catalog_search {"q": "orders"}']
    assert budgets == []
    assert messages[-1] == {"role": "assistant", "content": "silver.shop.orders holds the orders."}
    assert agent.PROPOSE_TOOL in [t["function"]["name"] for t in nova.bodies[0]["tools"]]


def test_run_job_posts_a_plan_and_feeds_the_observation_back():
    plan = {"steps": [{"sql": "INSERT INTO silver.shop (id) VALUES (1)"}], "reason": "add one"}
    nova = FakeNova(
        answer(tool_calls=[tool_call("call_1", agent.PROPOSE_TOOL, plan)]),
        answer(content="added one"),
        plans=[dict(plan, id="action-9", statement="add one", expiresAt="2026-12-21T20:15:00Z")],
        proposal_answers=[{"state": "pending"}, {"state": "approved", "observation": "the plan ran"}],
    )
    messages = [{"role": "user", "content": "add one customer"}]
    polled = []

    text = agent.run_job(
        nova,
        mcp.Server(nova),
        "local",
        messages,
        job_id="job-1",
        poll_seconds=0,
        config=ROOMY_CONFIG,
    )

    assert text == "added one"
    assert nova.proposed == [{"path": {"id": "job-1"}, "body": plan}]
    assert nova.polled == [{"path": {"id": "job-1", "actionId": "action-9"}}] * 2
    tool = [m for m in nova.bodies[1]["messages"] if m["role"] == "tool"][-1]
    assert tool == {"role": "tool", "tool_call_id": "call_1", "content": "the plan ran"}
    assert len(polled) == 0


def test_run_job_rejection_and_expiry_stop_with_the_sentence():
    plan = {"steps": [{"sql": "SELECT 1"}], "reason": "check"}
    for decision, expected in [
        ("rejected", agent.JOB_REJECTED_TEXT),
        ("expired", agent.JOB_EXPIRED_TEXT),
        ("failed", agent.JOB_FAILED_TEXT),
    ]:
        nova = FakeNova(
            answer(tool_calls=[tool_call("call_1", agent.PROPOSE_TOOL, plan)]),
            proposal_answers=[{"state": decision}],
        )
        messages = [{"role": "user", "content": "check"}]
        text = agent.run_job(
            nova, mcp.Server(nova), "local", messages, job_id="job-1", poll_seconds=0, config=ROOMY_CONFIG
        )
        assert text == expected
        assert len(nova.bodies) == 1, "the model is not asked again after a stopped plan"
        assert messages[-1] == {"role": "assistant", "content": expected}


def test_run_job_cancelled_plan_raises_the_409():
    plan = {"steps": [{"sql": "SELECT 1"}], "reason": "check"}
    nova = FakeNova(
        answer(tool_calls=[tool_call("call_1", agent.PROPOSE_TOOL, plan)]),
        proposal_answers=[{"state": "cancelled"}],
    )
    with pytest.raises(api.StardeltApiError) as raised:
        agent.run_job(
            nova,
            mcp.Server(nova),
            "local",
            [{"role": "user", "content": "check"}],
            job_id="job-1",
            poll_seconds=0,
            config=ROOMY_CONFIG,
        )
    assert raised.value.status == 409
    assert raised.value.message == "the job was cancelled"


def test_run_job_validation_error_is_an_observation_and_the_model_reproposes():
    bad = {"steps": [{"sql": "DROP TABLE silver.shop"}], "reason": "bad"}
    good = {"steps": [{"sql": "SELECT 1"}], "reason": "good"}
    nova = FakeNova(
        answer(tool_calls=[tool_call("call_1", agent.PROPOSE_TOOL, bad)]),
        answer(tool_calls=[tool_call("call_2", agent.PROPOSE_TOOL, good)]),
        answer(content="done"),
        propose_errors=[api.StardeltApiError(400, "the step is not plannable")],
        proposal_answers=[{"state": "approved", "observation": "the plan ran"}],
    )
    text = agent.run_job(
        nova,
        mcp.Server(nova),
        "local",
        [{"role": "user", "content": "do it"}],
        job_id="job-2",
        poll_seconds=0,
        config=ROOMY_CONFIG,
    )
    assert text == "done"
    assert [entry["body"] for entry in nova.proposed] == [bad, good]
    replies = [m for m in nova.bodies[-1]["messages"] if m["role"] == "tool"]
    assert replies[0]["content"] == "the plan was not accepted: the step is not plannable"
    assert replies[1]["content"] == "the plan ran"


def test_run_job_budget_caps_emit_one_budget_event_and_ask_for_words_without_tools():
    def run(config, *answers):
        nova = FakeNova(*answers, config=config)
        budgets = []
        messages = [{"role": "user", "content": "hi"}]
        text = agent.run_job(
            nova,
            mcp.Server(nova),
            "local",
            messages,
            job_id="job-1",
            on_budget=budgets.append,
            poll_seconds=0,
            config=config,
        )
        return text, budgets, nova

    call = answer(tool_calls=[tool_call("1", "catalog_search", {"q": "x"})])

    text, budgets, nova = run(job_config(maxModelCalls=1), call, answer(content="done"))
    assert budgets == [{"kind": "modelCalls", "limit": 1, "spent": 1}]
    assert text.endswith(
        "I stopped after 120 tool calls, so this answer may be incomplete; ask a narrower follow-up to go on."
    )
    assert "tools" not in nova.bodies[-1]

    text, budgets, nova = run(job_config(maxToolCalls=1), call, answer(content="done"))
    assert budgets == [{"kind": "toolCalls", "limit": 1, "spent": 1}]
    assert "tools" not in nova.bodies[-1]

    plan = {"steps": [{"sql": "SELECT 1"}], "reason": "check"}
    text, budgets, nova = run(
        job_config(maxProposals=1),
        answer(tool_calls=[tool_call("1", agent.PROPOSE_TOOL, plan)]),
        answer(content="done"),
    )
    assert budgets == [{"kind": "proposals", "limit": 1, "spent": 1}]
    assert "tools" not in nova.bodies[-1]

    text, budgets, nova = run(job_config(maxMinutes=0), answer(content="done"))
    assert budgets == [{"kind": "minutes", "limit": 0, "spent": 0}]
    assert text.endswith(
        "I stopped after 120 tool calls, so this answer may be incomplete; ask a narrower follow-up to go on."
    )
    assert "tools" not in nova.bodies[-1]


def test_run_job_withholds_rows_unless_send_rows_is_on():
    nova = FakeNova(
        answer(tool_calls=[tool_call("1", "sql_read", {"sql": "select 1 as one"})]),
        answer(content="one is 1"),
        operation=SQL_VIEW,
    )
    agent.run_job(
        nova,
        mcp.Server(nova),
        "local",
        [{"role": "user", "content": "what is one?"}],
        job_id="job-1",
        config=ROOMY_CONFIG,
    )
    tool = [m for m in nova.bodies[1]["messages"] if m["role"] == "tool"][-1]
    assert json.loads(tool["content"]) == {
        "columns": [{"name": "one", "type": "integer"}],
        "rowCount": 1,
        "note": agent.ROWS_WITHHELD,
    }
