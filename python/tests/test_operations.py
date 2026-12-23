"""The contract-driven part of the SDK and the CLI: operations.json, Client.call and `stardelt api`."""

import importlib.util
import io
import json
import re
from pathlib import Path

import pytest

import stardelt.api as api
from stardelt import cli
from tests.test_api import FakeResponse, FakeSession

ROOT = Path(__file__).parent.parent
ENV = {"STARDELT_NOVA_URL": "https://nova.example", "STARDELT_TOKEN": "t"}


def sync_module():
    spec = importlib.util.spec_from_file_location("sync_contract", ROOT / "scripts" / "sync_contract.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def run(argv, *responses, environ=ENV):
    out, err = io.StringIO(), io.StringIO()
    session = FakeSession(*responses)
    code = cli.main(argv, environ=environ, stdout=out, stderr=err, session=session)
    return code, out.getvalue(), err.getvalue(), session


def test_the_shipped_operations_are_well_formed():
    ops = api.operations()
    assert len(ops) >= 40
    for name in ("me", "query_run", "pipelines_get", "table_history", "query_log_list", "deployments_get"):
        assert name in ops, name
    for op_id, op in ops.items():
        assert op["method"] in {"GET", "POST", "PUT", "DELETE", "PATCH"}, op_id
        assert op["path"].startswith("/api/"), op_id
        assert op["path_params"] == re.findall(r"\{(\w+)\}", op["path"]), op_id
        assert re.fullmatch(r"[a-z0-9]+(_[a-z0-9]+)*", op_id), op_id


def test_the_shipped_operations_match_the_contract():
    """operations.json is generated: a stale file fails here, not in a user's CLI."""
    contract = ROOT.parent / "nova" / "openapi" / "nova.json"
    if not contract.exists():
        pytest.skip("nova/openapi/nova.json is not in this checkout")
    classes = ROOT.parent / "nova" / "openapi" / "agent-classes.json"
    expected = sync_module().operations_of(
        json.loads(contract.read_text(encoding="utf-8")),
        json.loads(classes.read_text(encoding="utf-8")),
    )
    shipped = json.loads((ROOT / "stardelt" / "operations.json").read_text(encoding="utf-8"))
    assert shipped == expected, (
        "operations.json is stale — run `python scripts/sync_contract.py` in python/ and commit the result"
    )


def test_the_sync_script_keeps_public_operations_only_and_sorts_them(tmp_path):
    out = tmp_path / "operations.json"
    code = sync_module().main(
        [
            "--contract", str(ROOT / "tests" / "data" / "contract-mini.json"),
            "--classes", str(ROOT / "tests" / "data" / "agent-classes-mini.json"),
            "--out", str(out),
        ]
    )
    assert code == 0
    assert json.loads(out.read_text()) == {
        "contract_version": "9.9.9",
        "operations": {
            "things_get": {"method": "GET", "path": "/api/things/{id}", "path_params": ["id"],
                           "query_params": ["verbose"], "body": False,
                           "agent": {"class": "read", "exposed": True}},
            "things_update": {"method": "PUT", "path": "/api/things/{id}", "path_params": ["id"],
                              "query_params": [], "body": True,
                              "agent": {"class": "data", "exposed": True}},
        },
    }


def test_the_sync_script_names_an_operation_without_a_class(tmp_path):
    # An operation added to the contract and not classified must stop the refresh, not ship as a guess (#2470).
    contract = json.loads((ROOT / "tests" / "data" / "contract-mini.json").read_text())
    contract["paths"]["/api/unclassified"] = {
        "post": {"operationId": "unclassified_create", "tags": ["public"]}
    }
    local = tmp_path / "contract.json"
    local.write_text(json.dumps(contract), encoding="utf-8")
    with pytest.raises(SystemExit, match="unclassified_create has no agent class"):
        sync_module().main(
            [
                "--contract", str(local),
                "--classes", str(ROOT / "tests" / "data" / "agent-classes-mini.json"),
                "--out", str(tmp_path / "operations.json"),
            ]
        )


def test_the_compute_operations_are_in_the_contract():
    ops = api.operations()
    assert ops["compute_list"] == {
        "method": "GET", "path": "/api/compute", "path_params": [], "query_params": [], "body": False,
        "agent": {"class": "read", "exposed": True},
    }
    assert ops["compute_start"] == {
        "method": "POST", "path": "/api/compute/{name}/start", "path_params": ["name"],
        "query_params": [], "body": False, "agent": {"class": "execute", "exposed": True},
    }
    assert ops["compute_stop"] == {
        "method": "POST", "path": "/api/compute/{name}/stop", "path_params": ["name"],
        "query_params": [], "body": False, "agent": {"class": "execute", "exposed": True},
    }


def test_the_pipeline_retry_operation_is_in_the_contract():
    op = api.operations()["pipelines_run_retry"]
    assert op["method"] == "POST"
    assert op["path"] == "/api/pipelines/{namespace}/{name}/runs/{run_id}/retry"
    assert op["path_params"] == ["namespace", "name", "run_id"]
    assert op["body"] is False


def test_the_query_history_operation_is_in_the_contract():
    op = api.operations()["query_log_history"]
    assert op == {
        "method": "GET", "path": "/api/query-log/{id}/history", "path_params": ["id"],
        "query_params": [], "body": False, "agent": {"class": "read", "exposed": True},
    }


def test_the_pipeline_run_queries_operation_is_in_the_contract():
    op = api.operations()["pipelines_run_queries"]
    assert op == {
        "method": "GET",
        "path": "/api/pipelines/{namespace}/{name}/runs/{run_id}/queries",
        "path_params": ["namespace", "name", "run_id"],
        "query_params": [],
        "body": False,
        "agent": {"class": "read", "exposed": True},
    }


def test_the_model_endpoints_operation_is_in_the_contract():
    op = api.operations()["model_endpoints_list"]
    assert op == {
        "method": "GET",
        "path": "/api/model-endpoints",
        "path_params": [],
        "query_params": [],
        "body": False,
        "agent": {"class": "read", "exposed": True},
    }


def test_stardelt_compute_start_is_a_shortcut_for_the_start_operation():
    code, out, err, session = run(
        ["compute", "start", "trial"],
        FakeResponse(payload={"name": "trial", "phase": "Starting"}),
    )
    assert (code, err) == (0, "")
    assert json.loads(out) == {"name": "trial", "phase": "Starting"}
    method, url, _ = session.calls[0]
    assert (method, url) == ("POST", "https://nova.example/api/compute/trial/start")


def client(*responses):
    session = FakeSession(*responses)
    return api.Client(base_url="https://nova.example", token="t", session=session), session


def test_call_fills_and_quotes_path_parameters_and_sends_query_and_body():
    c, session = client(FakeResponse(payload={"ok": True}))
    answer = c.call("table_history", path={"ns": "a b", "tbl": "t/x"}, query={"catalog": "main"})
    assert answer == {"ok": True}
    method, url, kwargs = session.calls[0]
    assert (method, url) == ("GET", "https://nova.example/api/catalog/tables/a%20b/t%2Fx/history")
    assert kwargs["params"] == {"catalog": "main"} and "json" not in kwargs
    c, session = client(FakeResponse(payload={}))
    c.call("query_run", body={"sql": "select 1"})
    assert session.calls[0][0:2] == ("POST", "https://nova.example/api/query")
    assert session.calls[0][2]["json"] == {"sql": "select 1"}


def test_call_returns_none_for_an_empty_answer():
    c, _ = client(FakeResponse(status=204))
    assert c.call("saved_queries_remove", path={"id": "7"}) is None


def test_call_refuses_an_unknown_operation_and_wrong_path_parameters():
    c, session = client()
    with pytest.raises(ValueError, match="unknown operation"):
        c.call("no_such_operation")
    with pytest.raises(ValueError, match="missing .*name"):
        c.call("pipelines_get", path={"namespace": "a"})
    with pytest.raises(ValueError, match="unexpected .*extra"):
        c.call("me", path={"extra": "1"})
    assert session.calls == []


def test_stardelt_api_list_needs_no_host_and_no_token():
    code, out, err, session = run(["api", "--list"], environ={})
    assert (code, err, session.calls) == (0, "", [])
    lines = out.splitlines()
    assert lines == sorted(lines) and any(re.fullmatch(r"me\s+GET\s+/api/me", line) for line in lines)


def test_stardelt_api_calls_an_operation_and_prints_the_json():
    code, out, _, session = run(
        ["api", "pipelines_get", "-p", "namespace=a", "-p", "name=b", "-q", "x=1"],
        FakeResponse(payload={"name": "b"}),
    )
    assert code == 0 and json.loads(out) == {"name": "b"}
    method, url, kwargs = session.calls[0]
    assert (method, url, kwargs["params"]) == ("GET", "https://nova.example/api/pipelines/a/b", {"x": "1"})


def test_stardelt_api_sends_a_json_body_and_is_silent_on_204():
    code, out, _, session = run(
        ["api", "saved_queries_create", "--body", '{"title": "t", "sql": "select 1"}'],
        FakeResponse(status=204),
    )
    assert (code, out) == (0, "")
    assert session.calls[0][2]["json"] == {"title": "t", "sql": "select 1"}


def test_body_at_a_file_sends_the_json_in_the_file(tmp_path):
    notebook = tmp_path / "trips.ipynb"
    notebook.write_text('{"cells": [], "nbformat": 4}', encoding="utf-8")
    code, out, err, session = run(
        ["notebooks", "publish", "analytics", "trips.ipynb", "--body", f"@{notebook}"],
        FakeResponse(payload={"name": "trips.ipynb"}),
    )
    assert (code, err) == (0, "")
    method, url, kwargs = session.calls[0]
    assert (method, url) == ("PUT", "https://nova.example/api/notebooks/analytics/trips.ipynb")
    assert kwargs["json"] == {"cells": [], "nbformat": 4}


def test_body_at_a_dash_reads_standard_input():
    out, err = io.StringIO(), io.StringIO()
    session = FakeSession(FakeResponse(status=204))
    code = cli.main(
        ["api", "saved_queries_create", "--body", "@-"],
        environ=ENV, stdout=out, stderr=err, session=session, stdin=io.StringIO('{"title": "t", "sql": "select 1"}'),
    )
    assert code == 0 and session.calls[0][2]["json"] == {"title": "t", "sql": "select 1"}


def test_body_file_problems_exit_2_before_any_request(tmp_path):
    bad = tmp_path / "bad.json"
    bad.write_text("{not json", encoding="utf-8")
    for value, said in ((f"@{tmp_path / 'missing.json'}", "missing.json"), (f"@{bad}", "the body is not JSON")):
        code, out, err, session = run(["api", "query_run", "--body", value])
        assert (code, out, session.calls) == (2, "", []) and said in err, value


def test_stardelt_api_usage_mistakes_exit_2_before_any_request():
    for argv in (
        ["api"],
        ["api", "no_such_operation"],
        ["api", "pipelines_get", "-p", "namespace=a"],
        ["api", "me", "-p", "broken"],
        ["api", "query_run", "--body", "{not json"],
    ):
        code, out, err, session = run(argv)
        assert (code, out, session.calls) == (2, "", []) and err.startswith("stardelt: "), argv


ITEMS = {"items": [{"id": "q1", "state": "FINISHED", "sql": "select 1"}, {"id": "q2", "state": "FAILED"}], "nextCursor": None}


def test_the_table_format_prints_the_one_list_of_objects_in_an_answer():
    code, out, _, _ = run(["api", "query_log_list", "--format", "table"], FakeResponse(payload=ITEMS))
    assert code == 0
    assert out == "id  state     sql\nq1  FINISHED  select 1\nq2  FAILED\n"


def test_the_table_format_takes_a_top_level_list_and_cuts_long_and_nested_cells():
    payload = [{"name": "a", "tags": ["x", "y"], "text": "w" * 80}]
    code, out, _, _ = run(["api", "warehouses_list", "--format", "table"], FakeResponse(payload=payload))
    assert code == 0
    header, row = out.splitlines()
    assert header.split() == ["name", "tags", "text"]
    assert '["x", "y"]' in row and row.endswith("w" * 39 + "…")


def test_the_table_format_falls_back_to_json_when_the_answer_is_not_a_list_of_objects():
    code, out, _, _ = run(["api", "me", "--format", "table"], FakeResponse(payload={"user": "analyst"}))
    assert (code, json.loads(out)) == (0, {"user": "analyst"})
    code, out, _, _ = run(["api", "query_log_list", "--format", "table"], FakeResponse(payload={"items": [], "nextCursor": None}))
    assert (code, json.loads(out)) == (0, {"items": [], "nextCursor": None})


def client(*responses):
    session = FakeSession(*responses)
    return api.Client(base_url="https://nova.example", token="t", session=session), session


def test_ops_calls_an_operation_by_resource_and_verb_with_keyword_arguments():
    nova, session = client(FakeResponse(payload={"name": "daily"}))
    assert nova.ops.pipelines.get(namespace="etl", name="daily") == {"name": "daily"}
    assert session.calls[0][:2] == ("GET", "https://nova.example/api/pipelines/etl/daily")


def test_ops_sends_query_parameters_and_the_body():
    nova, session = client(FakeResponse(payload=[]), FakeResponse(payload={}))
    nova.ops.query.log_list(scope="mine", limit=5)
    assert session.calls[0][2]["params"] == {"scope": "mine", "limit": 5}
    nova.ops.saved.queries_create(body={"title": "t", "sql": "select 1"})
    assert session.calls[1][2]["json"] == {"title": "t", "sql": "select 1"}


def test_ops_resource_with_one_unnamed_operation_is_called_directly():
    nova, session = client(FakeResponse(payload={"status": "ok"}))
    assert nova.ops.health() == {"status": "ok"}
    assert session.calls[0][:2] == ("GET", "https://nova.example/api/health")


def test_ops_names_what_is_accepted_when_an_argument_is_wrong():
    nova, session = client()
    with pytest.raises(TypeError, match=r"pipelines_get takes \['namespace', 'name'\], not \['nmae'\]"):
        nova.ops.pipelines.get(namespace="etl", nmae="daily")
    with pytest.raises(ValueError, match="missing"):
        nova.ops.pipelines.get(namespace="etl")
    assert session.calls == []


def test_ops_lists_resources_and_verbs_for_tab_completion_and_refuses_unknown_ones():
    nova, _ = client()
    assert {"pipelines", "table", "query", "notebooks"} <= set(dir(nova.ops))
    assert "run_get" in dir(nova.ops.pipelines) and "" not in dir(nova.ops.pipelines)
    with pytest.raises(AttributeError, match="no resource 'nope'"):
        nova.ops.nope
    with pytest.raises(AttributeError, match="has no verb 'nope'"):
        nova.ops.pipelines.nope
    with pytest.raises(TypeError, match="call a verb"):
        nova.ops.pipelines()


def test_every_operation_is_reachable_through_ops():
    nova, _ = client()
    for operation_id in api.operations():
        resource, _, verb = operation_id.partition("_")
        target = getattr(nova.ops, resource)
        assert verb == "" or callable(getattr(target, verb)), operation_id


def test_the_verified_queries_operations_are_in_the_contract():
    ops = api.operations()
    assert ops["verified_queries_list"] == {
        "method": "GET",
        "path": "/api/catalog/tables/{ns}/{tbl}/verified-queries",
        "path_params": ["ns", "tbl"],
        "query_params": ["catalog"],
        "body": False,
        "agent": {"class": "read", "exposed": True},
    }
    assert ops["verified_queries_create"] == {
        **ops["verified_queries_list"],
        "method": "POST",
        "body": True,
        "agent": {"class": "metadata", "exposed": True},
    }
    assert ops["verified_queries_delete"] == {
        "method": "DELETE",
        "path": "/api/verified-queries/{id}",
        "path_params": ["id"],
        "query_params": [],
        "body": False,
        "agent": {"class": "destructive", "exposed": True},
    }


def test_the_ask_feedback_operation_is_in_the_contract():
    assert api.operations()["ask_feedback"] == {
        "method": "POST",
        "path": "/api/ask/feedback",
        "path_params": [],
        "query_params": [],
        "body": True,
        "agent": {"class": "metadata", "exposed": False},
    }
