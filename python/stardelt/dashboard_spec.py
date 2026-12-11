"""A dashboard as one YAML file: datasets, charts and their layout (stardelt/stardelt#3060).

``stardelt dashboards validate FILE`` checks the file offline, with no host and no sign-in. Slice 4 of
#3060 (``stardelt dashboards apply``) sends a valid file to Nova, which creates it in Superset as the
signed-in person. ``VIZ_TYPES`` maps the spec's chart types to Superset's ``viz_type`` names.

    kind: Dashboard
    title: Shop revenue
    slug: shop-revenue                      # optional
    datasets:
      - name: daily_revenue
        table: gold.shop.daily_revenue      # catalog.schema.table, or `sql` + `catalog` + `schema`
    charts:
      - name: Daily revenue
        dataset: daily_revenue
        type: line                          # line, bar, pie, table, big_number
        x: order_date
        metrics: [SUM(revenue)]
    layout:                                 # optional: rows of chart names, at most 4 per row
      - [Daily revenue]
"""

import re

import yaml

VIZ_TYPES = {
    "line": "echarts_timeseries_line",
    "bar": "echarts_timeseries_bar",
    "pie": "pie",
    "table": "table",
    "big_number": "big_number_total",
}
TOP = {"kind", "title", "slug", "datasets", "charts", "layout"}
DATASET = {"name", "table", "sql", "catalog", "schema"}
CHART = {"name", "dataset", "type", "x", "metrics", "groupby", "columns"}
IDENT = re.compile(r"[a-z_][a-z0-9_]*\Z")
NAME = re.compile(r"[a-z][a-z0-9_]{0,62}\Z")
SLUG = re.compile(r"[a-z0-9][a-z0-9-]{0,254}\Z")
TABLE = re.compile(r"[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*\Z")
METRIC = re.compile(r"(?:(SUM|AVG|MIN|MAX|COUNT|COUNT_DISTINCT)\(([a-z_][a-z0-9_]*)\)|COUNT\(\*\))\Z")
ROW_MAX = 4


def _text(value, limit):
    return isinstance(value, str) and 0 < len(value.strip()) <= limit


def _unknown(item, allowed, where, problems):
    for key in sorted(set(item) - allowed):
        problems.append((where, f"unknown key {key!r}"))


def _names(value, where, problems, pattern=IDENT, what="a column name"):
    if not isinstance(value, list):
        problems.append((where, "must be a list"))
        return []
    for i, entry in enumerate(value):
        if not isinstance(entry, str) or not pattern.match(entry):
            problems.append((f"{where}[{i}]", f"{entry!r} is not {what}"))
    return value


def _dataset(item, where, problems):
    if not isinstance(item, dict):
        problems.append((where, "must be a mapping"))
        return None
    _unknown(item, DATASET, where, problems)
    name = item.get("name")
    if not isinstance(name, str) or not NAME.match(name):
        problems.append((f"{where}.name", "lowercase letters, digits and _, starting with a letter, at most 63"))
    if ("table" in item) == ("sql" in item):
        problems.append((where, "needs exactly one of table or sql"))
    elif "table" in item:
        if not isinstance(item["table"], str) or not TABLE.match(item["table"]):
            problems.append((f"{where}.table", "must be catalog.schema.table"))
        for key in ("catalog", "schema"):
            if key in item:
                problems.append((f"{where}.{key}", "only with sql: table already names it"))
    else:
        if not _text(item["sql"], 100_000):
            problems.append((f"{where}.sql", "must be a non-empty SQL query"))
        for key in ("catalog", "schema"):
            if not isinstance(item.get(key), str) or not IDENT.match(item[key]):
                problems.append((f"{where}.{key}", "is required with sql"))
    return name if isinstance(name, str) else None


def _chart(item, where, datasets, problems):
    if not isinstance(item, dict):
        problems.append((where, "must be a mapping"))
        return None
    _unknown(item, CHART, where, problems)
    name = item.get("name")
    if not _text(name, 250):
        problems.append((f"{where}.name", "must be text of 1 to 250 characters"))
    dataset = item.get("dataset")
    if not isinstance(dataset, str) or dataset not in datasets:
        problems.append((f"{where}.dataset", f"{item.get('dataset')!r} is not a dataset of this file"))
    kind = item.get("type")
    if not isinstance(kind, str) or kind not in VIZ_TYPES:
        problems.append((f"{where}.type", f"must be one of {', '.join(VIZ_TYPES)}"))
        return name if isinstance(name, str) else None
    metrics = item.get("metrics", [])
    if not isinstance(metrics, list):
        problems.append((f"{where}.metrics", "must be a list"))
        metrics = []
    for i, metric in enumerate(metrics):
        if not isinstance(metric, str) or not METRIC.match(metric):
            problems.append((f"{where}.metrics[{i}]", f"{metric!r} is not AGG(column): SUM, AVG, MIN, MAX, COUNT, COUNT_DISTINCT"))
    groupby = _names(item.get("groupby", []), f"{where}.groupby", problems)
    columns = _names(item.get("columns", []), f"{where}.columns", problems)
    if kind in ("line", "bar"):
        if not isinstance(item.get("x"), str) or not IDENT.match(item["x"]):
            problems.append((f"{where}.x", f"is required for {kind}: the column on the x axis"))
        if not metrics:
            problems.append((f"{where}.metrics", f"{kind} needs at least one metric"))
    elif "x" in item:
        problems.append((f"{where}.x", f"only line and bar have an x axis, not {kind}"))
    if kind in ("pie", "big_number") and len(metrics) != 1:
        problems.append((f"{where}.metrics", f"{kind} needs exactly one metric"))
    if kind == "pie" and not groupby:
        problems.append((f"{where}.groupby", "pie needs at least one groupby column"))
    if kind == "big_number" and groupby:
        problems.append((f"{where}.groupby", "big_number has no groupby"))
    if kind == "table" and not columns and not metrics:
        problems.append((where, "table needs columns or metrics"))
    if kind != "table" and columns:
        problems.append((f"{where}.columns", f"only table has columns, not {kind}"))
    return name if isinstance(name, str) else None


def validate(document):
    """Every problem of one dashboard file, as ``(where, message)`` pairs; an empty list is valid."""
    if not isinstance(document, dict):
        return [("", "the file must be a YAML mapping")]
    problems = []
    _unknown(document, TOP, "", problems)
    if document.get("kind") != "Dashboard":
        problems.append(("kind", "must be Dashboard"))
    if not _text(document.get("title"), 500):
        problems.append(("title", "must be text of 1 to 500 characters"))
    if "slug" in document and (not isinstance(document["slug"], str) or not SLUG.match(document["slug"])):
        problems.append(("slug", "lowercase letters, digits and -, at most 255"))
    datasets, charts = [], []
    raw = document.get("datasets")
    if not isinstance(raw, list) or not raw:
        problems.append(("datasets", "needs at least one dataset"))
    else:
        datasets = [_dataset(item, f"datasets[{i}]", problems) for i, item in enumerate(raw)]
    for name in sorted({n for n in datasets if n and datasets.count(n) > 1}):
        problems.append(("datasets", f"the name {name!r} is used twice"))
    raw = document.get("charts")
    if not isinstance(raw, list) or not raw:
        problems.append(("charts", "needs at least one chart"))
    else:
        charts = [_chart(item, f"charts[{i}]", set(filter(None, datasets)), problems) for i, item in enumerate(raw)]
    for name in sorted({n for n in charts if n and charts.count(n) > 1}):
        problems.append(("charts", f"the name {name!r} is used twice"))
    if "layout" in document:
        placed = []
        rows = document["layout"]
        if not isinstance(rows, list):
            problems.append(("layout", "must be a list of rows"))
            rows = []
        for r, row in enumerate(rows):
            if not isinstance(row, list) or not 1 <= len(row) <= ROW_MAX:
                problems.append((f"layout[{r}]", f"a row holds 1 to {ROW_MAX} chart names"))
                continue
            for c, name in enumerate(row):
                if name not in charts:
                    problems.append((f"layout[{r}][{c}]", f"{name!r} is not a chart of this file"))
                elif name in placed:
                    problems.append((f"layout[{r}][{c}]", f"{name!r} is placed twice"))
                placed.append(name)
        for name in charts:
            if name and name not in placed:
                problems.append(("layout", f"the chart {name!r} is not placed"))
    return problems


def load(path):
    """``(document, problems)`` for the YAML file at ``path``; a file that cannot be read is a problem."""
    try:
        with open(path, encoding="utf-8") as handle:
            document = yaml.safe_load(handle)
    except OSError as err:
        return None, [("", f"cannot read the file: {err.strerror}")]
    except yaml.YAMLError as err:
        return None, [("", f"not YAML: {str(err).splitlines()[0]}")]
    return document, validate(document)


def applied_summary(answer):
    """One line for ``stardelt dashboards apply``: the dashboard, and what was created or updated."""

    def count(items, created):
        return sum(1 for item in items or [] if bool(item.get("created")) is created)

    verb = "created" if answer.get("created") else "updated"
    return (
        f"{verb} dashboard {answer['id']} ({answer['slug']}): "
        f"{count(answer.get('charts'), True)} chart(s) created, {count(answer.get('charts'), False)} updated; "
        f"{count(answer.get('datasets'), True)} dataset(s) created, {count(answer.get('datasets'), False)} reused; "
        f"open {answer['url']}"
    )
