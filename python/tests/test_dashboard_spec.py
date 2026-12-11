"""The dashboard file of `stardelt dashboards validate` (stardelt/stardelt#3060 slice 1)."""

import io
import json

import yaml

from stardelt import cli, dashboard_spec
from tests.test_api import FakeResponse
from tests.test_cli import run as run_with_nova

GOOD = """
kind: Dashboard
title: Shop revenue
slug: shop-revenue
datasets:
  - name: daily_revenue
    table: gold.shop.daily_revenue
  - name: top_customers
    sql: SELECT customer, SUM(amount) AS ltv FROM orders GROUP BY customer
    catalog: gold
    schema: shop
charts:
  - name: Daily revenue
    dataset: daily_revenue
    type: line
    x: order_date
    metrics: [SUM(revenue)]
  - name: Revenue by category
    dataset: daily_revenue
    type: pie
    metrics: [SUM(revenue)]
    groupby: [category]
  - name: Top customers
    dataset: top_customers
    type: table
    columns: [customer, ltv]
  - name: Orders
    dataset: daily_revenue
    type: big_number
    metrics: [COUNT(*)]
layout:
  - [Daily revenue]
  - [Revenue by category, Top customers, Orders]
"""


def good():
    return yaml.safe_load(GOOD)


def run(argv):
    out, err = io.StringIO(), io.StringIO()
    code = cli.main(argv, environ={}, stdout=out, stderr=err)
    return code, out.getvalue(), err.getvalue()


def test_a_complete_file_is_valid():
    assert dashboard_spec.validate(good()) == []


def test_every_chart_type_maps_to_a_superset_viz_type():
    assert dashboard_spec.VIZ_TYPES == {
        "line": "echarts_timeseries_line",
        "bar": "echarts_timeseries_bar",
        "pie": "pie",
        "table": "table",
        "big_number": "big_number_total",
    }


def test_a_dataset_needs_exactly_one_of_table_and_sql():
    doc = good()
    doc["datasets"][0]["sql"] = "SELECT 1"
    assert ("datasets[0]", "needs exactly one of table or sql") in dashboard_spec.validate(doc)


def test_a_table_is_catalog_schema_table_and_sql_needs_catalog_and_schema():
    doc = good()
    doc["datasets"][0]["table"] = "shop.daily_revenue"
    del doc["datasets"][1]["schema"]
    problems = dashboard_spec.validate(doc)
    assert ("datasets[0].table", "must be catalog.schema.table") in problems
    assert ("datasets[1].schema", "is required with sql") in problems


def test_a_chart_names_a_dataset_of_the_file():
    doc = good()
    doc["charts"][0]["dataset"] = "nope"
    assert ("charts[0].dataset", "'nope' is not a dataset of this file") in dashboard_spec.validate(doc)


def test_a_value_of_the_wrong_shape_is_a_problem_not_a_crash():
    for key, value, where in (
        ("dataset", ["daily_revenue"], "charts[0].dataset"),
        ("dataset", {"name": "daily_revenue"}, "charts[0].dataset"),
        ("type", ["line"], "charts[0].type"),
        ("type", {"line": True}, "charts[0].type"),
    ):
        doc = good()
        doc["charts"][0][key] = value
        assert where in [w for w, _ in dashboard_spec.validate(doc)], (key, value)


def test_the_command_names_a_list_where_a_name_belongs(tmp_path):
    path = tmp_path / "dashboard.yaml"
    path.write_text(GOOD.replace("type: line", "type: [line]"), encoding="utf-8")
    code, out, err = run(["dashboards", "validate", str(path)])
    assert (code, out) == (2, "")
    assert f"stardelt: {path}: charts[0].type: must be one of line, bar, pie, table, big_number\n" in err


def test_type_rules():
    doc = good()
    del doc["charts"][0]["x"]
    doc["charts"][1]["metrics"].append("AVG(revenue)")
    doc["charts"][3]["metrics"] = ["MEDIAN(revenue)"]
    problems = dashboard_spec.validate(doc)
    assert ("charts[0].x", "is required for line: the column on the x axis") in problems
    assert ("charts[1].metrics", "pie needs exactly one metric") in problems
    assert (
        "charts[3].metrics[0]",
        "'MEDIAN(revenue)' is not AGG(column): SUM, AVG, MIN, MAX, COUNT, COUNT_DISTINCT",
    ) in problems


def test_an_unknown_type_and_an_unknown_key_are_named():
    doc = good()
    doc["charts"][0]["type"] = "sankey"
    doc["colour"] = "red"
    problems = dashboard_spec.validate(doc)
    assert ("charts[0].type", "must be one of line, bar, pie, table, big_number") in problems
    assert ("", "unknown key 'colour'") in problems


def test_layout_places_every_chart_once_at_most_four_a_row():
    doc = good()
    doc["layout"] = [["Daily revenue", "Daily revenue"], ["Revenue by category", "Top customers", "Orders", "Ghost", "x"]]
    problems = dashboard_spec.validate(doc)
    assert ("layout[0][1]", "'Daily revenue' is placed twice") in problems
    assert ("layout[1]", "a row holds 1 to 4 chart names") in problems
    assert ("layout", "the chart 'Orders' is not placed") in problems


def test_no_layout_is_valid():
    doc = good()
    del doc["layout"]
    assert dashboard_spec.validate(doc) == []


def test_the_command_validates_offline_and_prints_a_summary(tmp_path):
    path = tmp_path / "dashboard.yaml"
    path.write_text(GOOD, encoding="utf-8")
    assert run(["dashboards", "validate", str(path)]) == (0, "ok: Shop revenue: 2 datasets, 4 charts\n", "")


def test_the_command_names_each_problem_and_exits_2(tmp_path):
    path = tmp_path / "dashboard.yaml"
    path.write_text("kind: Dashboard\ntitle: x\ndatasets: []\ncharts: []\n", encoding="utf-8")
    code, out, err = run(["dashboards", "validate", str(path)])
    assert (code, out) == (2, "")
    assert err == (
        f"stardelt: {path}: datasets: needs at least one dataset\n"
        f"stardelt: {path}: charts: needs at least one chart\n"
    )


def test_a_missing_file_is_a_usage_error_with_a_sentence(tmp_path):
    code, out, err = run(["dashboards", "validate", str(tmp_path / "nope.yaml")])
    assert (code, out) == (2, "") and "cannot read the file" in err


# --- `stardelt dashboards apply` and `list` (stardelt/stardelt#3074) -----------------------

APPLIED = {
    "id": 7,
    "slug": "shop-revenue",
    "url": "/superset/dashboard/shop-revenue/",
    "created": True,
    "datasets": [
        {"name": "daily_revenue", "id": 11, "created": True},
        {"name": "top_customers", "id": 12, "created": False},
    ],
    "charts": [
        {"name": "Daily revenue", "id": 21, "created": True},
        {"name": "Revenue by category", "id": 22, "created": True},
        {"name": "Top customers", "id": 23, "created": True},
        {"name": "Orders", "id": 24, "created": False},
    ],
}


def test_apply_sends_the_checked_file_to_nova_and_prints_one_line(tmp_path):
    path = tmp_path / "dashboard.yaml"
    path.write_text(GOOD, encoding="utf-8")
    code, out, err, session = run_with_nova(["dashboards", "apply", str(path)], FakeResponse(payload=APPLIED))
    assert (code, err) == (0, "")
    assert out == (
        "created dashboard 7 (shop-revenue): 3 chart(s) created, 1 updated; "
        "1 dataset(s) created, 1 reused; open /superset/dashboard/shop-revenue/\n"
    )
    method, url, kwargs = session.calls[0]
    assert (method, url) == ("POST", "https://nova.example/api/superset/dashboards/apply")
    assert kwargs["json"] == yaml.safe_load(GOOD)


def test_apply_checks_the_file_before_it_calls_nova(tmp_path):
    path = tmp_path / "dashboard.yaml"
    path.write_text("kind: Dashboard\ntitle: x\ndatasets: []\ncharts: []\n", encoding="utf-8")
    code, out, err, session = run_with_nova(["dashboards", "apply", str(path)])
    assert (code, out) == (2, "")
    assert err == (
        f"stardelt: {path}: datasets: needs at least one dataset\n"
        f"stardelt: {path}: charts: needs at least one chart\n"
    )
    assert session.calls == []


def test_apply_dry_run_asks_for_the_plan_and_changes_nothing(tmp_path):
    path = tmp_path / "dashboard.yaml"
    path.write_text(GOOD, encoding="utf-8")
    plan = {"title": "Shop revenue", "slug": "shop-revenue", "datasets": [], "charts": [], "rows": []}
    code, out, err, session = run_with_nova(["dashboards", "apply", str(path), "--dry-run"], FakeResponse(payload=plan))
    assert (code, err) == (0, "")
    assert json.loads(out) == plan
    assert [(m, u) for m, u, _ in session.calls] == [("POST", "https://nova.example/api/superset/dashboards/plan")]


def test_a_refusal_from_superset_is_its_sentence_and_exit_1(tmp_path):
    path = tmp_path / "dashboard.yaml"
    path.write_text(GOOD, encoding="utf-8")
    refusal = {"error": "Superset shows you no database Trino Gold: you have no access to catalog gold there"}
    code, out, err, _ = run_with_nova(["dashboards", "apply", str(path)], FakeResponse(status=403, payload=refusal))
    assert (code, out) == (1, "")
    assert err == f"stardelt: {refusal['error']} (HTTP 403)\n"


def test_list_prints_the_dashboards_superset_shows_you():
    row = {"id": 7, "title": "Shop revenue", "slug": "shop-revenue", "url": "/superset/dashboard/shop-revenue/",
           "published": False, "changedOn": "2026-12-09T10:00:00.000000+0000", "owners": ["Demo User"]}
    code, out, err, session = run_with_nova(["dashboards", "list"], FakeResponse(payload=[row]))
    assert (code, err) == (0, "")
    assert out.splitlines()[0].split() == ["id", "title", "slug", "owners", "changed"]
    assert "Shop revenue" in out.splitlines()[1] and "Demo User" in out.splitlines()[1]
    assert (session.calls[0][0], session.calls[0][1]) == ("GET", "https://nova.example/api/superset/dashboards")
