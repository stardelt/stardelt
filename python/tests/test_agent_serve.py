"""The harness behind an HTTP door (stardelt.agent_serve). No network: a fake Nova and a real mcp.Server."""

import http.client
import json
import threading

import pytest

from stardelt import agent, agent_serve, api, mcp
from tests.test_agent import FakeNova, ROOMY_CONFIG, SQL_VIEW, answer, tool_call


@pytest.fixture
def door():
    """A running `stardelt agent serve` on an ephemeral port, stopped after the test."""
    running = []

    def start(nova, **kwargs):
        httpd = agent_serve.server(nova, "fast", port=0, **kwargs)
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        running.append(httpd)
        return httpd.server_address[1]

    yield start
    for httpd in running:
        httpd.shutdown()
        httpd.server_close()


def call(port, method, path, body=None, token=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        data = json.dumps(body).encode() if body is not None else None
        headers = {"Content-Type": "application/json"}
        if token is not None:
            headers["Authorization"] = f"Bearer {token}"
        connection.request(method, path, body=data, headers=headers)
        response = connection.getresponse()
        return response.status, response.getheader("Content-Type"), response.read().decode()
    finally:
        connection.close()


def events(text):
    """The SSE frames as (event, data) pairs."""
    frames = []
    for block in text.strip().split("\n\n"):
        lines = dict(line.split(": ", 1) for line in block.splitlines() if ": " in line)
        if "event" in lines:
            frames.append((lines["event"], json.loads(lines["data"])))
    return frames


def test_healthz_names_the_endpoint(door):
    port = door(FakeNova())
    status, content_type, body = call(port, "GET", "/healthz")
    assert (status, content_type) == (200, "application/json")
    assert json.loads(body) == {"status": "ok", "endpoint": "fast"}


def test_an_answer_is_one_answer_event(door):
    port = door(FakeNova(answer("two tables: shop.orders and shop.customers")))
    status, content_type, body = call(port, "POST", "/v1/ask", {"messages": [{"role": "user", "content": "what tables?"}]})
    assert (status, content_type) == (200, "text/event-stream")
    assert events(body) == [("answer", {"text": "two tables: shop.orders and shop.customers"})]


def test_a_tool_call_is_a_step_before_the_answer(door):
    port = door(
        FakeNova(
            answer(tool_calls=[tool_call("1", "catalog_search", {"query": "orders"})]),
            answer("one table: shop.orders"),
        )
    )
    status, _, body = call(port, "POST", "/v1/ask", {"messages": [{"role": "user", "content": "orders?"}]})
    assert status == 200
    frames = events(body)
    assert [name for name, _ in frames] == ["step", "answer"]
    assert "catalog_search" in frames[0][1]["text"]
    assert frames[1] == ("answer", {"text": "one table: shop.orders"})


def test_a_bad_thread_is_a_400_before_the_stream(door):
    port = door(FakeNova())
    status, content_type, body = call(port, "POST", "/v1/ask", {"messages": []})
    assert (status, content_type) == (400, "application/json")
    assert json.loads(body) == {"error": "messages must be a non-empty list"}


def test_a_second_question_is_refused_while_one_runs(door):
    nova = FakeNova(answer("this answer is never asked for"))
    port = door(nova)
    assert agent_serve.ASK_LOCK.acquire(blocking=False), "the test holds the one question slot"
    try:
        status, content_type, body = call(port, "POST", "/v1/ask", {"messages": [{"role": "user", "content": "hi"}]})
    finally:
        agent_serve.ASK_LOCK.release()
    assert (status, content_type) == (429, "application/json")
    assert json.loads(body) == {"error": "another question is running on this pod; try again when it finishes"}
    assert nova.bodies == [], "a fake Nova that would answer is never asked"


def test_a_nova_refusal_is_an_error_event_with_its_status(door):
    class Down(FakeNova):
        def _request(self, method, path, **kwargs):
            raise api.StardeltApiError(401, "sign in to continue")

    port = door(Down())
    status, _, body = call(port, "POST", "/v1/ask", {"messages": [{"role": "user", "content": "hi"}]})
    assert status == 200
    assert events(body) == [("error", {"error": "sign in to continue", "status": 401})]


CREDENTIAL = "a" * 48


def test_the_door_refuses_a_missing_credential(door, monkeypatch):
    monkeypatch.setenv("STARDELT_DOOR_TOKEN", CREDENTIAL)
    port = door(FakeNova(answer("two")))
    status, content_type, body = call(port, "POST", "/v1/ask", {"messages": [{"role": "user", "content": "hi"}]})
    assert (status, content_type) == (401, "application/json")
    assert json.loads(body) == {"error": "the door needs the credential Nova sends"}
    assert events(body) == [], "no SSE frame before the credential arrives"

    status, content_type, body = call(
        port, "POST", "/v1/ask", {"messages": [{"role": "user", "content": "hi"}]}, token="b" * 48
    )
    assert (status, content_type) == (401, "application/json")
    assert events(body) == [], "a different credential is refused too"

    status, content_type, _ = call(port, "GET", "/healthz")
    assert (status, content_type) == (200, "application/json"), "the readiness probe stays open"


def test_the_door_accepts_the_credential_nova_sends(door, monkeypatch):
    monkeypatch.setenv("STARDELT_DOOR_TOKEN", CREDENTIAL)
    port = door(FakeNova(answer("two")))
    status, content_type, body = call(
        port,
        "POST",
        "/v1/ask",
        {"messages": [{"role": "user", "content": "hi"}]},
        token=CREDENTIAL,
    )
    assert (status, content_type) == (200, "text/event-stream")
    assert events(body) == [("answer", {"text": "two"})]


def test_the_door_is_open_without_a_credential(door, monkeypatch):
    monkeypatch.delenv("STARDELT_DOOR_TOKEN", raising=False)
    port = door(FakeNova(answer("two")))
    status, content_type, body = call(port, "POST", "/v1/ask", {"messages": [{"role": "user", "content": "hi"}]})
    assert (status, content_type) == (200, "text/event-stream")
    assert events(body) == [("answer", {"text": "two"})]


def test_the_door_withholds_sql_rows_by_default(door):
    nova = FakeNova(
        answer(tool_calls=[tool_call("1", "sql_read", {"sql": "select 1 as one"})]),
        answer("one is 1"),
        operation=SQL_VIEW,
        config=ROOMY_CONFIG,
    )
    port = door(nova)
    status, _, body = call(port, "POST", "/v1/ask", {"messages": [{"role": "user", "content": "what is one?"}]})
    assert status == 200
    assert [name for name, _ in events(body)] == ["step", "answer"]
    tool = [m for m in nova.bodies[1]["messages"] if m["role"] == "tool"][-1]
    assert json.loads(tool["content"]) == {
        "columns": [{"name": "one", "type": "integer"}],
        "rowCount": 1,
        "note": agent.ROWS_WITHHELD,
    }


def test_the_door_passes_send_rows_on(door):
    nova = FakeNova(
        answer(tool_calls=[tool_call("1", "sql_read", {"sql": "select 1 as one"})]),
        answer("one is 1"),
        operation=SQL_VIEW,
        config=ROOMY_CONFIG,
    )
    port = door(nova, send_rows=True)
    status, _, body = call(port, "POST", "/v1/ask", {"messages": [{"role": "user", "content": "what is one?"}]})
    assert status == 200
    assert [name for name, _ in events(body)] == ["step", "answer"]
    tool = [m for m in nova.bodies[1]["messages"] if m["role"] == "tool"][-1]
    assert json.loads(tool["content"])["rows"] == [[1]]


def test_agent_mode_streams_a_proposal_event(door):
    plan = {"steps": [{"sql": "INSERT INTO silver.shop (id) VALUES (1)"}], "reason": "add one customer"}
    nova = FakeNova(answer(tool_calls=[tool_call("1", agent.PROPOSE_TOOL, plan)]))
    port = door(nova)
    status, content_type, body = call(
        port, "POST", "/v1/ask", {"messages": [{"role": "user", "content": "add one customer"}], "mode": "agent"}
    )
    assert (status, content_type) == (200, "text/event-stream")
    assert events(body) == [
        ("proposal", plan),
        ("answer", {"text": agent.PROPOSED_TEXT}),
    ]


def test_a_proposal_in_ask_mode_is_refused_and_the_loop_goes_on(door):
    plan = {"steps": [{"sql": "INSERT INTO silver.shop (id) VALUES (1)"}], "reason": "add one customer"}
    nova = FakeNova(
        answer(tool_calls=[tool_call("1", agent.PROPOSE_TOOL, plan)]),
        answer("I can only read here."),
    )
    port = door(nova)
    status, _, body = call(port, "POST", "/v1/ask", {"messages": [{"role": "user", "content": "add one"}]})
    assert status == 200
    frames = events(body)
    assert [name for name, _ in frames] == ["answer"]
    assert frames == [("answer", {"text": "I can only read here."})]


def test_an_unknown_mode_is_a_400(door):
    port = door(FakeNova())
    status, content_type, body = call(
        port, "POST", "/v1/ask", {"messages": [{"role": "user", "content": "hi"}], "mode": "write"}
    )
    assert (status, content_type) == (400, "application/json")
    assert json.loads(body) == {"error": "mode is ask or agent"}
