"""Tests for the `stardelt` command (stardelt.cli). No network: a fake session stands in."""

import io
import json
import subprocess
import sys
import tomllib
from pathlib import Path

import requests

import stardelt

from stardelt import agent, bundle, cli
from tests.test_api import CANARY, RESULT, FakeResponse, FakeSession

ENV = {"STARDELT_NOVA_URL": "https://nova.example", "STARDELT_TOKEN": CANARY}


def run(argv, *responses, environ=ENV):
    out, err = io.StringIO(), io.StringIO()
    session = FakeSession(*responses)
    code = cli.main(argv, environ=environ, stdout=out, stderr=err, session=session)
    return code, out.getvalue(), err.getvalue(), session


def test_whoami_prints_the_answer_as_json_with_the_bearer_token():
    code, out, err, session = run(["whoami"], FakeResponse(payload={"user": "analyst"}))
    assert (code, json.loads(out), err) == (0, {"user": "analyst"}, "")
    method, url, kwargs = session.calls[0]
    assert (method, url) == ("GET", "https://nova.example/api/me")
    assert kwargs["headers"] == {"Authorization": f"Bearer {CANARY}"}


def test_a_server_of_another_release_warns_once_and_names_the_install_line():
    code, out, err, _ = run(
        ["whoami"], FakeResponse(payload={"user": "analyst"}, headers={"X-Stardelt-Version": "0.0.9"})
    )
    assert code == 0 and json.loads(out) == {"user": "analyst"}
    assert err.count("stardelt: warning:") == 1, err
    assert f"the server runs 0.0.9, this CLI is {stardelt.__version__}" in err
    assert "releases/download/v0.0.9/stardelt-0.0.9-py3-none-any.whl" in err


def test_a_server_of_the_same_release_says_nothing():
    code, out, err, _ = run(
        ["whoami"],
        FakeResponse(payload={"user": "analyst"}, headers={"X-Stardelt-Version": stardelt.__version__}),
    )
    assert (code, err) == (0, "")


def test_the_warning_is_printed_once_even_when_a_command_makes_two_requests():
    done = {"statementId": "q1", "state": "SUCCEEDED", "columns": RESULT["columns"], "rows": RESULT["rows"], "rowCount": 2, "chunks": 1, "truncated": False}
    code, _, err, _ = run(
        ["sql", "select x, y", "--long"],
        FakeResponse(200, done, headers={"X-Stardelt-Version": "0.0.9"}),
        FakeResponse(204, None, headers={"X-Stardelt-Version": "0.0.9"}),
    )
    assert code == 0
    assert err.count("stardelt: warning:") == 1, err


def test_sql_prints_an_aligned_table_by_default():
    code, out, _, session = run(["sql", "select x, y"], FakeResponse(payload=RESULT))
    assert code == 0
    assert out == "x  y\n1  a\n2  b\n"
    assert session.calls[0][2]["json"] == {"sql": "select x, y"}


def test_sql_json_is_one_object_per_row_keyed_by_column():
    code, out, _, _ = run(["sql", "q", "--format", "json"], FakeResponse(payload=RESULT))
    assert code == 0
    assert json.loads(out) == [{"x": 1, "y": "a"}, {"x": 2, "y": "b"}]


def test_sql_csv_has_a_header_row():
    code, out, _, _ = run(["sql", "q", "--format", "csv"], FakeResponse(payload=RESULT))
    assert (code, out) == (0, "x,y\n1,a\n2,b\n")


def test_sql_long_runs_the_query_as_a_statement_and_prints_the_same_table():
    done = {"statementId": "q1", "state": "SUCCEEDED", "columns": RESULT["columns"], "rows": RESULT["rows"], "rowCount": 2, "chunks": 1, "truncated": False}
    code, out, _, session = run(["sql", "select x, y", "--long"], FakeResponse(200, done), FakeResponse(204, None))
    assert (code, out) == (0, "x  y\n1  a\n2  b\n")
    assert [(m, u.rsplit("/api", 1)[1]) for m, u, _ in session.calls] == [("POST", "/statements"), ("DELETE", "/statements/q1")]


def test_sql_long_exits_1_with_the_engine_sentence_when_the_statement_fails():
    failed = {"statementId": "q1", "state": "FAILED", "error": "SYNTAX_ERROR: line 1:1", "columns": [], "rowCount": 0, "chunks": 0, "truncated": False}
    code, out, err, _ = run(["sql", "select x from", "--long"], FakeResponse(200, failed), FakeResponse(204, None))
    assert (code, out, err) == (1, "", "stardelt: SYNTAX_ERROR: line 1:1\n")


def test_ctrl_c_during_sql_long_says_interrupted_and_exits_1():
    class Interrupted(FakeSession):
        def request(self, method, url, **kwargs):
            raise KeyboardInterrupt

    out, err = io.StringIO(), io.StringIO()
    code = cli.main(["sql", "select 1", "--long"], environ=ENV, stdout=out, stderr=err, session=Interrupted())
    assert (code, out.getvalue(), err.getvalue()) == (1, "", "stardelt: interrupted\n")


def run_answer(state, *tasks):
    return FakeResponse(
        200, {"run": {"runId": "manual__1", "state": state, "type": "manual"}, "tasks": [{"taskId": t, "state": v, "tryNumber": 1} for t, v in tasks]}
    )


QUEUED = FakeResponse(201, {"runId": "manual__1", "state": "queued", "type": "manual"})


def test_run_starts_a_pipeline_and_prints_the_queued_run():
    code, out, err, session = run(["run", "etl", "daily"], QUEUED)
    assert (code, json.loads(out)["state"], err) == (0, "queued", "")
    assert [(m, u.rsplit("/api", 1)[1]) for m, u, _ in session.calls] == [("POST", "/pipelines/etl/daily/runs")]


def test_run_for_another_date_sends_the_date_and_the_params():
    code, out, err, session = run(["run", "etl", "daily", "--date", "2026-11-20", "--param", "region=eu", "--param", "limit=10"], QUEUED)
    assert (code, err) == (0, "")
    assert session.calls[0][2]["json"] == {"runDate": "2026-11-20", "params": {"region": "eu", "limit": "10"}}


def test_run_with_a_param_that_is_not_name_value_starts_nothing():
    code, out, err, session = run(["run", "etl", "daily", "--param", "region"])
    assert (code, out, err) == (2, "", "stardelt: 'region' is not NAME=VALUE\n")
    assert session.calls == []


def test_run_says_which_deploy_it_came_from_on_stderr():
    answer = FakeResponse(
        201,
        {"runId": "manual__1", "state": "queued", "type": "manual",
         "bundle": "shop-etl", "target": "dev", "revision": "9f3c2a1"},
    )
    code, out, err, _ = run(["run", "etl", "daily"], answer)
    assert (code, err) == (0, "stardelt: deployed from shop-etl dev at 9f3c2a1\n")
    assert json.loads(out) == {
        "runId": "manual__1", "state": "queued", "type": "manual",
        "bundle": "shop-etl", "target": "dev", "revision": "9f3c2a1",
    }


def test_run_wait_exits_0_when_the_run_succeeded_and_prints_its_tasks():
    code, out, _, _ = run(["run", "etl", "daily", "--wait", "--interval", "0"], QUEUED, run_answer("success", ("load", "success")))
    assert code == 0 and json.loads(out)["tasks"] == [{"taskId": "load", "state": "success", "tryNumber": 1}]


def test_run_wait_exits_1_and_names_the_failed_tasks_when_the_run_failed():
    answer = run_answer("failed", ("extract", "success"), ("load", "failed"), ("report", "upstream_failed"))
    code, out, err, _ = run(["run", "etl", "daily", "--wait", "--interval", "0"], QUEUED, answer)
    assert (code, err) == (1, "stardelt: run manual__1 ended failed; failed tasks: load\n")
    assert json.loads(out)["state"] == "failed"


def test_sql_reads_the_statement_from_a_file(tmp_path):
    query = tmp_path / "q.sql"
    query.write_text("select x, y\nfrom t\n", encoding="utf-8")
    code, out, _, session = run(["sql", "-f", str(query)], FakeResponse(payload=RESULT))
    assert (code, out) == (0, "x  y\n1  a\n2  b\n")
    assert session.calls[0][2]["json"] == {"sql": "select x, y\nfrom t\n"}


def test_sql_dash_reads_the_statement_from_standard_input():
    out, err = io.StringIO(), io.StringIO()
    session = FakeSession(FakeResponse(payload=RESULT))
    code = cli.main(["sql", "-f", "-"], environ=ENV, stdout=out, stderr=err, session=session, stdin=io.StringIO("select 1"))
    assert code == 0 and session.calls[0][2]["json"] == {"sql": "select 1"}


def test_sql_needs_exactly_one_of_the_statement_and_a_file(tmp_path):
    query = tmp_path / "q.sql"
    query.write_text("select 1", encoding="utf-8")
    for argv in (["sql"], ["sql", "select 1", "-f", str(query)]):
        code, _, err, session = run(argv)
        assert (code, session.calls) == (2, []) and "not both and not neither" in err


def test_sql_file_problems_are_usage_errors_and_send_nothing(tmp_path):
    empty = tmp_path / "empty.sql"
    empty.write_text(" \n", encoding="utf-8")
    code, _, err, session = run(["sql", "-f", str(empty)])
    assert (code, session.calls) == (2, []) and "the statement is empty" in err
    code, _, err, session = run(["sql", "-f", str(tmp_path / "missing.sql")])
    assert (code, session.calls) == (2, []) and "missing.sql" in err


def test_max_rows_cuts_what_is_printed():
    code, out, _, _ = run(["sql", "q", "--max-rows", "1"], FakeResponse(payload=RESULT))
    assert (code, out) == (0, "x  y\n1  a\n")


def test_a_result_nova_cut_is_said_on_stderr_not_stdout():
    cut = dict(RESULT, truncated=True)
    code, out, err, _ = run(["sql", "q"], FakeResponse(payload=cut))
    assert code == 0 and "Nova cut the result at 2 rows" in err and "Nova cut" not in out


def test_no_host_is_a_usage_error_and_no_token_needs_authentication():
    code, _, err, session = run(["whoami"], environ={"STARDELT_TOKEN": CANARY})
    assert (code, session.calls) == (2, []) and "no host" in err
    code, _, err, session = run(["whoami"], environ={"STARDELT_NOVA_URL": "https://n"})
    assert (code, session.calls) == (3, []) and "STARDELT_TOKEN" in err


def test_the_host_flag_wins_over_the_environment():
    _, _, _, session = run(["--host", "https://other.example", "whoami"], FakeResponse(payload={}))
    assert session.calls[0][1] == "https://other.example/api/me"


def test_the_host_flag_may_follow_the_command():
    _, _, _, session = run(["whoami", "--host", "https://other.example"], FakeResponse(payload={}))
    assert session.calls[0][1] == "https://other.example/api/me"
    _, _, _, session = run(["whoami", "--host=https://other.example"], FakeResponse(payload={}))
    assert session.calls[0][1] == "https://other.example/api/me"


def test_the_host_after_a_separator_stays_where_it_is():
    assert cli._hoist_host(["api", "x", "--", "--host", "y"]) == ["api", "x", "--", "--host", "y"]
    assert cli._hoist_host(["setup", "vscode", "--host", "y"]) == ["setup", "vscode", "--host", "y"]


def test_a_401_exits_3_and_other_errors_exit_1_with_nova_s_sentence():
    code, _, err, _ = run(["whoami"], FakeResponse(status=401, payload={"error": "sign in again"}))
    assert code == 3 and "authentication needed: sign in again (HTTP 401)" in err
    code, _, err, _ = run(["sql", "bad"], FakeResponse(status=400, payload={"error": "no such table"}))
    assert code == 1 and "no such table (HTTP 400)" in err


def test_an_unreachable_host_exits_1_without_a_traceback():
    class Down:
        def request(self, *args, **kwargs):
            raise requests.ConnectionError("boom")

    out, err = io.StringIO(), io.StringIO()
    code = cli.main(["whoami"], environ=ENV, stdout=out, stderr=err, session=Down())
    assert code == 1 and err.getvalue() == "stardelt: cannot reach https://nova.example\n"


def test_the_token_is_never_printed():
    for responses in (
        [FakeResponse(status=500, payload={"error": "server said no"})],
        [FakeResponse(status=401, text="denied")],
    ):
        _, out, err, _ = run(["whoami"], *responses)
        assert CANARY not in out + err


def test_wrong_usage_exits_2_on_stderr():
    for argv in ([], ["nosuch"], ["sql"], ["sql", "q", "--format", "xml"]):
        code, out, err, _ = run(argv)
        assert (code, out) == (2, "") and err.startswith("stardelt: ")


def test_the_console_script_is_declared_and_python_dash_m_works():
    pyproject = tomllib.loads((Path(__file__).parent.parent / "pyproject.toml").read_text())
    assert pyproject["project"]["scripts"] == {"stardelt": "stardelt.cli:main"}
    done = subprocess.run(
        [sys.executable, "-m", "stardelt", "--help"], capture_output=True, text=True, timeout=120
    )
    assert done.returncode == 0 and "usage: stardelt" in done.stdout


def test_catalog_search_passes_the_tag_owner_and_domain_filters():
    code, _, _, session = run(
        ["catalog", "search", "-q", "q=revenue", "-q", "tag=finance", "-q", "owner=team-mobility", "-q", "domain=retail"],
        FakeResponse(payload={"query": "revenue", "matches": [], "truncated": False}),
    )
    assert code == 0
    method, url, kwargs = session.calls[0]
    assert (method, url) == ("GET", "https://nova.example/api/catalog/search")
    assert kwargs["params"] == {"q": "revenue", "tag": "finance", "owner": "team-mobility", "domain": "retail"}


def test_deployments_list_prints_a_table_and_passes_the_filters():
    row = {"id": 7, "bundle": "sales", "ownerGroup": "analytics", "target": "prod",
           "revision": "0123456789abcdef", "repository": None, "status": "applied",
           "pipelines": [], "resources": [], "actor": "sub-1", "actorName": "Ada",
           "createdAt": "2026-11-20T10:55:00.000Z"}
    code, out, err, session = run(["deployments", "list", "--bundle", "sales"], FakeResponse(payload=[row]))
    assert code == 0 and err == ""
    assert out.splitlines()[0].split() == ["id", "bundle", "target", "commit", "status", "by", "when"]
    assert out.splitlines()[1].split() == ["7", "sales", "prod", "0123456", "applied", "Ada", "2026-11-20T10:55:00.000Z"]
    assert (session.calls[0][0], session.calls[0][1]) == ("GET", "https://nova.example/api/deployments")
    assert session.calls[0][2]["params"] == {"bundle": "sales"}


def test_deployments_show_prints_the_facts_and_the_pipelines():
    row = {"id": 7, "bundle": "sales", "ownerGroup": "analytics", "target": "prod",
           "revision": "0123456789abcdef", "repository": None, "status": "applied",
           "pipelines": [{"namespace": "stardelt", "name": "shop-3-gold", "action": "created"}],
           "resources": [{"kind": "Pipeline"}], "files": [{"path": "pipelines/shop.yaml", "sha256": "ab" * 32}],
           "actor": "sub-1", "actorName": "Ada",
           "createdAt": "2026-11-20T10:55:00.000Z"}
    code, out, err, session = run(["deployments", "show", "7"], FakeResponse(payload=row))
    assert code == 0 and err == ""
    assert out.splitlines()[0] == "id          7"
    assert "  created   stardelt/shop-3-gold" in out.splitlines()
    assert out.splitlines()[-1] == "  file      pipelines/shop.yaml  abababababab"
    assert "files       1" in out
    assert (session.calls[0][0], session.calls[0][1]) == ("GET", "https://nova.example/api/deployments/7")


def test_deployments_show_resources_prints_each_rendered_document():
    row = {"id": 7, "bundle": "sales", "ownerGroup": "analytics", "target": "prod",
           "revision": None, "repository": None, "status": "applied", "pipelines": [],
           "resources": [{"kind": "Pipeline", "metadata": {"name": "load"}}], "files": [],
           "actor": "sub-1", "actorName": "Ada", "createdAt": "2026-11-20T10:55:00.000Z"}
    code, out, err, _ = run(["deployments", "show", "7", "--resources"], FakeResponse(payload=row))
    assert (code, err) == (0, "")
    assert json.loads(out.splitlines()[-1]) == {"kind": "Pipeline", "metadata": {"name": "load"}}
    assert out.splitlines()[0] == "id          7"


def test_version_prints_the_package_version_and_calls_nothing():
    code, out, err, session = run(["--version"])
    assert (code, out, err) == (0, f"stardelt {stardelt.__version__}\n", "")
    assert session.calls == []


def test_setup_vscode_prints_the_kernelspec_path(tmp_path):
    out, err = io.StringIO(), io.StringIO()
    code = cli.main(
        ["setup", "vscode", "--host", "https://alpha.dev.stardelt.io", "--cluster", "analytics", "--no-mcp"],
        environ={"JUPYTER_DATA_DIR": str(tmp_path)},
        stdout=out,
        stderr=err,
    )
    assert (code, err.getvalue()) == (0, "")
    assert out.getvalue().endswith("kernels/stardelt-analytics-alpha-dev-stardelt-io/kernel.json\n")
    assert Path(out.getvalue().strip()).exists()


def test_setup_vscode_takes_the_host_before_the_command(tmp_path):
    out, err = io.StringIO(), io.StringIO()
    code = cli.main(
        ["--host", "https://partner.example.com", "setup", "vscode", "--cluster", "analytics", "--no-mcp"],
        environ={"JUPYTER_DATA_DIR": str(tmp_path)},
        stdout=out,
        stderr=err,
    )
    assert (code, err.getvalue()) == (0, "")
    slug = "stardelt-analytics-partner-example-com"
    assert out.getvalue().endswith(f"kernels/{slug}/kernel.json\n")
    assert Path(out.getvalue().strip()).exists()


def test_setup_vscode_defaults_to_the_persons_own_cluster(tmp_path):
    out, err = io.StringIO(), io.StringIO()
    session = FakeSession(
        FakeResponse(
            payload={
                "clusters": [
                    {"name": "analytics", "kind": "cluster", "shared": False, "canAct": True, "ownerMine": True}
                ]
            }
        )
    )
    code = cli.main(
        ["setup", "vscode", "--host", "https://alpha.dev.stardelt.io", "--no-mcp"],
        environ={**ENV, "JUPYTER_DATA_DIR": str(tmp_path)},
        stdout=out,
        stderr=err,
        session=session,
    )
    assert (code, err.getvalue()) == (0, "")
    spec = json.loads(Path(out.getvalue().strip()).read_text())
    assert spec["env"]["SPARK_REMOTE"] == "sc://spark-analytics.alpha.dev.stardelt.io:443/;use_ssl=true;token=__TOKEN__"
    assert spec["display_name"] == "stardelt — analytics on alpha.dev.stardelt.io"
    assert session.calls[0][1] == "https://alpha.dev.stardelt.io/api/compute"


def test_setup_vscode_without_a_cluster_of_their_own_names_the_next_command(tmp_path):
    out, err = io.StringIO(), io.StringIO()
    session = FakeSession(FakeResponse(payload={"clusters": []}))
    code = cli.main(
        ["setup", "vscode", "--host", "https://alpha.dev.stardelt.io"],
        environ={**ENV, "JUPYTER_DATA_DIR": str(tmp_path)},
        stdout=out,
        stderr=err,
        session=session,
    )
    assert code == 2 and out.getvalue() == ""
    assert "stardelt.compute.ensure" in err.getvalue()


def test_setup_vscode_without_a_sign_in_asks_for_login_or_a_flag(tmp_path):
    out, err = io.StringIO(), io.StringIO()
    code = cli.main(
        ["setup", "vscode", "--host", "https://alpha.dev.stardelt.io"],
        environ={"JUPYTER_DATA_DIR": str(tmp_path)},
        stdout=out,
        stderr=err,
    )
    assert (code, out.getvalue()) == (3, "")
    assert err.getvalue() == (
        "stardelt: authentication needed: run `stardelt login`, "
        "or pass --cluster <name> or --spark-host <host>\n"
    )


def test_setup_vscode_cluster_uses_the_per_cluster_front(tmp_path):
    out, err = io.StringIO(), io.StringIO()
    code = cli.main(
        ["setup", "vscode", "--host", "https://alpha.dev.stardelt.io", "--cluster", "analytics", "--no-mcp"],
        environ={"JUPYTER_DATA_DIR": str(tmp_path)},
        stdout=out,
        stderr=err,
    )
    assert (code, err.getvalue()) == (0, "")
    path = Path(out.getvalue().strip())
    assert path.parent.name == "stardelt-analytics-alpha-dev-stardelt-io"
    remote = json.loads(path.read_text())["env"]["SPARK_REMOTE"]
    assert remote == "sc://spark-analytics.alpha.dev.stardelt.io:443/;use_ssl=true;token=__TOKEN__"


def test_bundle_validate_json_prints_one_object(tmp_path):
    bundle.init(tmp_path, "shop-etl", "shop")
    code, out, err, _ = run(["bundle", "validate", str(tmp_path), "--format", "json"])
    assert (code, err) == (0, "")
    assert json.loads(out) == {
        "ok": True,
        "problems": [],
        "warnings": [],
        "targets": [
            {"name": "dev", "mode": "development", "pipelines": ["daily"]},
            {"name": "prod", "mode": "production", "pipelines": ["daily"]},
        ],
    }


def test_bundle_validate_json_keeps_the_exit_code(tmp_path):
    bundle.init(tmp_path, "shop-etl", "shop")
    (tmp_path / "bundle.yaml").write_text("targts:\n  dev:\n    mode: development\n", encoding="utf-8")
    code, out, err, _ = run(["bundle", "validate", str(tmp_path), "--format", "json"])
    assert (code, err) == (2, "")
    answer = json.loads(out)
    assert answer["ok"] is False
    assert answer["problems"][0]["path"] == "bundle.yaml"
    assert answer["problems"][0]["message"].startswith("unknown key")


def test_bundle_validate_text_is_unchanged(tmp_path):
    bundle.init(tmp_path, "shop-etl", "shop")
    code, out, err, _ = run(["bundle", "validate", str(tmp_path)])
    assert (code, out, err) == (0, "dev (development): daily\nprod (production): daily\n", "")


def test_samples_load_prints_what_it_loaded():
    code, out, err, session = run(
        ["samples", "load", "trips", "--catalog", "playground"],
        FakeResponse(
            201,
            {"created": True, "catalog": "playground", "namespace": "samples", "table": "trips", "rows": 10000},
        ),
    )
    assert (code, err) == (0, "")
    assert out == "loaded 10,000 rows into playground.samples.trips\n"
    assert session.calls[0][1] == "https://nova.example/api/samples/trips"
    assert session.calls[0][2]["params"] == {"catalog": "playground"}


def test_a_token_file_is_read_on_every_request(tmp_path):
    path = tmp_path / "token"
    path.write_text("first-token\n", encoding="utf-8")
    environ = {"STARDELT_NOVA_URL": "https://nova.example", "STARDELT_TOKEN_FILE": str(path)}
    code, out, err, session = run(["whoami"], FakeResponse(payload={"user": "analyst"}), environ=environ)
    assert (code, json.loads(out), err) == (0, {"user": "analyst"}, "")
    assert session.calls[0][2]["headers"] == {"Authorization": "Bearer first-token"}
    # The pod's projected token rotates while the process lives: the file is read per request.
    read = cli._token_reader(str(path))
    assert read() == "first-token"
    path.write_text("second-token", encoding="utf-8")
    assert read() == "second-token"


def test_a_missing_token_file_is_a_sentence_not_a_traceback(tmp_path):
    environ = {"STARDELT_NOVA_URL": "https://nova.example", "STARDELT_TOKEN_FILE": str(tmp_path / "gone")}
    code, out, err, session = run(["whoami"], environ=environ)
    assert (code, session.calls) == (3, [])
    assert "cannot read the token file" in err and "gone" in err


def test_agent_withholds_sql_rows_when_send_rows_is_off():
    rows = [{"name": "local", "purposes": ["agents"], "reachable": True, "sendRows": False}]
    tool = {
        "id": "call_1",
        "type": "function",
        "function": {"name": "sql_read", "arguments": json.dumps({"sql": "select 1 as one"})},
    }
    first = {"choices": [{"message": {"role": "assistant", "content": None, "tool_calls": [tool]}}]}
    last = {"choices": [{"message": {"role": "assistant", "content": "one is 1"}}]}
    view = {
        "statementId": "q1", "state": "SUCCEEDED",
        "columns": [{"name": "one", "type": "integer"}],
        "rows": [[1]], "rowCount": 1, "truncated": False,
    }
    config = {
        "systemPrompt": "served prompt",
        "tools": [],
        "budgets": {
            "inline": {"maxModelCalls": 3, "maxToolCalls": 2, "maxProposals": 3, "maxToolResultChars": 20000},
            "pod": {"maxModelCalls": 60, "maxToolCalls": 120, "maxProposals": 10, "maxToolResultChars": 8000},
        },
        "recoveryHints": {"budgetSpent": "served budget hint"},
    }
    code, out, err, session = run(
        ["agent", "--once", "what is one?"],
        FakeResponse(payload=rows),
        FakeResponse(payload=config),
        FakeResponse(payload=first),
        FakeResponse(payload=view),
        FakeResponse(204, None),
        FakeResponse(payload=last),
    )
    assert code == 0 and out == "one is 1\n"
    assert "· sql_read" in err
    sent = session.calls[5][2]["json"]["messages"][-1]
    assert sent["role"] == "tool"
    assert json.loads(sent["content"]) == {
        "columns": [{"name": "one", "type": "integer"}],
        "rowCount": 1,
        "note": "rows are not sent to this model (sendRows is off)",
    }
