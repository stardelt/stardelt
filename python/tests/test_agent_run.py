"""``stardelt agent run``: start an autonomous Agent job and follow its events (stardelt.agent_run).

No network: a fake Nova answers ``ask_jobs_create`` and streams canned SSE lines.
"""

import io
import json

from stardelt import agent_run


def sse(event, data):
    return f"event: {event}\ndata: {json.dumps(data)}\n\n"


class FakeEvents:
    """The streaming response of ``GET /api/ask/runs/{id}/events``."""

    def __init__(self, *blocks):
        self.lines = [
            line
            for block in blocks
            for line in block.splitlines(keepends=True)
        ]
        self.closed = False

    def iter_lines(self, decode_unicode=False):
        assert decode_unicode is True
        yield from self.lines

    def close(self):
        self.closed = True


class FakeNova:
    def __init__(self, job=..., stream=None, error=None):
        self.job = {"id": "0b7e9a52-3f4c-4d7a-9a1e-0123456789ab", "state": "queued"} if job is ... else job
        self.stream = stream
        self.error = error
        self.calls = []
        self.requests = []

    def call(self, operation_id, path=None, query=None, body=None):
        self.calls.append((operation_id, path, query, body))
        if self.error is not None:
            raise self.error
        return self.job

    def _request(self, method, path, **kwargs):
        self.requests.append((method, path, kwargs))
        return self.stream


def out_err():
    return io.StringIO(), io.StringIO()


def test_parse_sse_parses_events_and_multiline_data():
    lines = [
        ": keep-alive\n",
        "\n",
        "event: run\n",
        'data: {"id": "j1"}\n',
        "\n",
        "event: step\n",
        'data: {"summary": "read the catalog",\n',
        'data:  "tool": "catalog_search"}\n',
        "\n",
        ": another keep-alive\n",
        "\n",
    ]
    assert list(agent_run.parse_sse(lines)) == [
        ("run", {"id": "j1"}),
        ("step", {"summary": "read the catalog", "tool": "catalog_search"}),
    ]


def test_parse_sse_skips_non_json_data_and_blocks_without_an_event():
    lines = [
        "event: step\n",
        "data: not json\n",
        "\n",
        'data: {"summary": "no event"}\n',
        "\n",
        "event: answer\n",
        'data: {"answer": "done"}\n',
        "\n",
    ]
    assert list(agent_run.parse_sse(lines)) == [("answer", {"answer": "done"})]


def test_run_without_wait_posts_the_goal_and_prints_the_job_id():
    out, err = out_err()
    nova = FakeNova()

    code = agent_run.run(nova, "what changed in shop.orders?", out=out, err=err)

    assert code == 0
    assert out.getvalue() == "0b7e9a52-3f4c-4d7a-9a1e-0123456789ab\n"
    assert err.getvalue() == ""
    assert nova.calls == [
        ("ask_jobs_create", None, None, {"goal": "what changed in shop.orders?", "origin": "autonomous"}),
    ]
    assert nova.requests == []


def test_run_without_wait_sends_the_endpoint_only_when_given():
    out, err = out_err()
    nova = FakeNova()

    assert agent_run.run(nova, "goal", endpoint="fast", out=out, err=err) == 0
    assert nova.calls[-1][3] == {"goal": "goal", "origin": "autonomous", "endpoint": "fast"}

    assert agent_run.run(nova, "goal", endpoint="", out=out, err=err) == 0
    assert nova.calls[-1][3] == {"goal": "goal", "origin": "autonomous"}


def test_run_wait_follows_the_events_to_the_answer():
    out, err = out_err()
    stream = FakeEvents(
        sse("run", {"id": "j1"}),
        sse("step", {"summary": "read the catalog"}),
        sse("budget", {"limits": {"maxModelCalls": 60}, "used": {"modelCalls": 1}}),
        sse("pending", {"id": "action-1"}),
        ": keep-alive\n",
        "\n",
        sse("answer", {"answer": "two tables: shop.orders and shop.customers"}),
    )
    nova = FakeNova(stream=stream)

    code = agent_run.run(nova, "what tables?", wait=True, out=out, err=err)

    assert code == 0
    assert out.getvalue() == "two tables: shop.orders and shop.customers\n"
    assert err.getvalue() == (
        "step: read the catalog\n"
        "budget: " + json.dumps({"limits": {"maxModelCalls": 60}, "used": {"modelCalls": 1}}, sort_keys=True) + "\n"
        "proposal pending: action-1\n"
    )
    assert nova.requests == [
        ("GET", "/api/ask/runs/0b7e9a52-3f4c-4d7a-9a1e-0123456789ab/events", {"stream": True}),
    ]
    assert stream.closed is True


def test_run_wait_notes_a_pending_action_on_the_answer():
    out, err = out_err()
    stream = FakeEvents(sse("answer", {"answer": "proposed", "pendingAction": {"id": "action-9"}}))
    nova = FakeNova(stream=stream)

    code = agent_run.run(nova, "add one row", wait=True, out=out, err=err)

    assert (code, out.getvalue(), err.getvalue()) == (0, "proposed\n", "proposal pending: action-9\n")
    assert stream.closed is True


def test_run_wait_reports_an_error_event():
    out, err = out_err()
    stream = FakeEvents(sse("error", {"error": "the model refused", "status": 502}))
    nova = FakeNova(stream=stream)

    code = agent_run.run(nova, "goal", wait=True, out=out, err=err)

    assert (code, out.getvalue(), err.getvalue()) == (1, "", "stardelt: the model refused\n")
    assert stream.closed is True


def test_run_wait_reports_a_stream_that_ends_before_an_answer():
    out, err = out_err()
    stream = FakeEvents(sse("step", {"summary": "read the catalog"}))
    nova = FakeNova(stream=stream)

    code = agent_run.run(nova, "goal", wait=True, out=out, err=err)

    assert (code, out.getvalue(), err.getvalue()) == (
        1,
        "",
        "step: read the catalog\nstardelt: the Agent job stream ended before an answer\n",
    )
    assert stream.closed is True


def test_a_refused_job_id_never_reaches_a_url():
    for job in (
        {"id": "../../admin"},
        {"id": "abc/def"},
        {"id": "abc?state=done"},
        {"id": ""},
        {"id": None},
        {"id": 7},
        {},
        None,
    ):
        out, err = out_err()
        stream = FakeEvents(sse("answer", {"answer": "never"}))
        nova = FakeNova(job=job, stream=stream)

        code = agent_run.run(nova, "goal", wait=True, out=out, err=err)

        assert (code, out.getvalue(), err.getvalue()) == (1, "", "stardelt: Nova returned no job id\n"), job
        assert nova.requests == []
        assert stream.closed is False


def test_hostile_goal_and_event_text_are_plain_text():
    goal = 'line one\nline two "quoted" </script><script>alert(1)</script> \x1b[31mred'
    out, err = out_err()
    stream = FakeEvents(
        sse("step", {"summary": "<img src=x onerror=alert(1)>\x1b[31mstep"}),
        sse("answer", {"answer": "<img src=x onerror=alert(1)>\x1b[31manswer"}),
    )
    nova = FakeNova(stream=stream)

    code = agent_run.run(nova, goal, wait=True, out=out, err=err)

    assert code == 0
    # The goal goes into the JSON body unchanged: newlines, quotes and markup are data.
    assert nova.calls == [("ask_jobs_create", None, None, {"goal": goal, "origin": "autonomous"})]
    # The hostile text is written literally to stdout/stderr, injecting no extra line.
    assert out.getvalue() == "<img src=x onerror=alert(1)>\x1b[31manswer\n"
    assert err.getvalue() == "step: <img src=x onerror=alert(1)>\x1b[31mstep\n"
    assert out.getvalue().count("\n") == 1
    assert err.getvalue().count("\n") == 1
