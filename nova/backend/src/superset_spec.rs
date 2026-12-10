//! The dashboard file (`kind: Dashboard`) as Nova reads it, and the Superset payloads it turns
//! into (stardelt/stardelt#3060).
//!
//! The format is `python/stardelt/dashboard_spec.py` (#3071): `stardelt dashboards validate`
//! checks a file offline, and `POST /api/superset/dashboards/apply` checks it again here,
//! because an MCP client or the Agent sends it without the CLI. The rules are the same; the
//! sentences are `<where>: <message>` like the CLI's.
//!
//! Everything here is pure: no Superset call, no state. `POST /api/superset/dashboards/plan`
//! answers what an apply would send, without sending it; `superset_person.rs` makes the calls.

use axum::{
    Json,
    body::Bytes,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::{Value, json};
use utoipa::ToSchema;

/// The spec's chart types and Superset's `viz_type` for each (`dashboard_spec.VIZ_TYPES`).
pub const VIZ_TYPES: [(&str, &str); 5] = [
    ("line", "echarts_timeseries_line"),
    ("bar", "echarts_timeseries_bar"),
    ("pie", "pie"),
    ("table", "table"),
    ("big_number", "big_number_total"),
];

/// At most this many charts in one row of the layout (`dashboard_spec.ROW_MAX`).
const ROW_MAX: usize = 4;
/// At most this many charts in one file: Superset has no cap, a request needs one.
pub const MAX_CHARTS: usize = 24;
/// The aggregates a metric may use (`dashboard_spec.METRIC`).
const AGGREGATES: [&str; 6] = ["SUM", "AVG", "MIN", "MAX", "COUNT", "COUNT_DISTINCT"];

/// One dashboard file.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct DashboardSpec {
    /// Always `Dashboard`.
    pub kind: String,
    pub title: String,
    /// Lowercase letters, digits and `-`; derived from the title when absent ([`slug_of`]).
    #[serde(default)]
    pub slug: Option<String>,
    pub datasets: Vec<DatasetSpec>,
    pub charts: Vec<ChartSpec>,
    /// Rows of chart names, 1 to 4 a row; two charts a row when absent.
    #[serde(default)]
    pub layout: Option<Vec<Vec<String>>>,
}

/// One dataset: a table (`catalog.schema.table`), or a SQL query with its catalog and schema.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct DatasetSpec {
    pub name: String,
    #[serde(default)]
    pub table: Option<String>,
    #[serde(default)]
    pub sql: Option<String>,
    #[serde(default)]
    pub catalog: Option<String>,
    #[serde(default)]
    pub schema: Option<String>,
}

/// One chart on one dataset of the file.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ChartSpec {
    pub name: String,
    pub dataset: String,
    /// `line`, `bar`, `pie`, `table` or `big_number`.
    #[serde(rename = "type")]
    pub kind: String,
    /// The x-axis column of `line` and `bar`.
    #[serde(default)]
    pub x: Option<String>,
    /// `AGG(column)` or `COUNT(*)`.
    #[serde(default)]
    pub metrics: Vec<String>,
    #[serde(default)]
    pub groupby: Vec<String>,
    /// The columns of a `table`.
    #[serde(default)]
    pub columns: Vec<String>,
}

/// `[a-z_][a-z0-9_]*`: a column, catalog or schema name (`dashboard_spec.IDENT`).
fn is_ident(value: &str) -> bool {
    let mut chars = value.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_lowercase() || c == '_')
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// `[a-z][a-z0-9_]{0,62}`: a dataset name (`dashboard_spec.NAME`).
fn is_name(value: &str) -> bool {
    value.len() <= 63 && value.starts_with(|c: char| c.is_ascii_lowercase()) && is_ident(value)
}

/// `[a-z0-9][a-z0-9-]{0,254}` (`dashboard_spec.SLUG`).
fn is_slug(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 255
        && !value.starts_with('-')
        && value
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

/// `(aggregate, column)` of `AGG(column)`, `("COUNT", "*")` for `COUNT(*)`, else `None`.
fn metric_parts(metric: &str) -> Option<(&str, &str)> {
    let (aggregate, rest) = metric.split_once('(')?;
    let column = rest.strip_suffix(')')?;
    if column == "*" {
        return (aggregate == "COUNT").then_some((aggregate, column));
    }
    (AGGREGATES.contains(&aggregate) && is_ident(column)).then_some((aggregate, column))
}

/// `(catalog, schema, table)` of a dataset: the three parts of `table`, or `catalog`, `schema`
/// and no table for a SQL dataset. `None` for a dataset [`validate`] refuses.
pub fn location(dataset: &DatasetSpec) -> Option<(String, String, Option<String>)> {
    match (&dataset.table, &dataset.sql) {
        (Some(table), None) => {
            let parts: Vec<&str> = table.split('.').collect();
            (parts.len() == 3 && parts.iter().all(|p| is_ident(p))).then(|| {
                (
                    parts[0].to_string(),
                    parts[1].to_string(),
                    Some(parts[2].to_string()),
                )
            })
        }
        (None, Some(_)) => Some((dataset.catalog.clone()?, dataset.schema.clone()?, None)),
        _ => None,
    }
}

/// Every problem of one file, as `<where>: <message>` sentences; empty is valid.
pub fn validate(spec: &DashboardSpec) -> Vec<String> {
    let mut problems = Vec::new();
    if spec.kind != "Dashboard" {
        problems.push("kind: must be Dashboard".to_string());
    }
    if spec.title.trim().is_empty() || spec.title.chars().count() > 500 {
        problems.push("title: must be text of 1 to 500 characters".to_string());
    }
    if let Some(slug) = &spec.slug
        && !is_slug(slug)
    {
        problems.push("slug: lowercase letters, digits and -, at most 255".to_string());
    }
    if spec.datasets.is_empty() {
        problems.push("datasets: needs at least one dataset".to_string());
    }
    let mut names = std::collections::BTreeSet::new();
    for (i, dataset) in spec.datasets.iter().enumerate() {
        if !is_name(&dataset.name) {
            problems.push(format!(
                "datasets[{i}].name: lowercase letters, digits and _, starting with a letter, at most 63"
            ));
        }
        if !names.insert(dataset.name.as_str()) {
            problems.push(format!(
                "datasets: the name '{}' is used twice",
                dataset.name
            ));
        }
        match (&dataset.table, &dataset.sql) {
            (Some(_), Some(_)) | (None, None) => {
                problems.push(format!("datasets[{i}]: needs exactly one of table or sql"))
            }
            (Some(_), None) => {
                if location(dataset).is_none() {
                    problems.push(format!("datasets[{i}].table: must be catalog.schema.table"));
                }
                if dataset.catalog.is_some() || dataset.schema.is_some() {
                    problems.push(format!(
                        "datasets[{i}]: catalog and schema only with sql: table already names them"
                    ));
                }
            }
            (None, Some(sql)) => {
                if sql.trim().is_empty() || sql.len() > 100_000 {
                    problems.push(format!("datasets[{i}].sql: must be a non-empty SQL query"));
                }
                for (key, value) in [("catalog", &dataset.catalog), ("schema", &dataset.schema)] {
                    if !value.as_deref().is_some_and(is_ident) {
                        problems.push(format!("datasets[{i}].{key}: is required with sql"));
                    }
                }
            }
        }
    }
    if spec.charts.is_empty() {
        problems.push("charts: needs at least one chart".to_string());
    }
    if spec.charts.len() > MAX_CHARTS {
        problems.push(format!("charts: at most {MAX_CHARTS} charts in one file"));
    }
    let mut charts = std::collections::BTreeSet::new();
    for (i, chart) in spec.charts.iter().enumerate() {
        let at = format!("charts[{i}]");
        if chart.name.trim().is_empty() || chart.name.chars().count() > 250 {
            problems.push(format!("{at}.name: must be text of 1 to 250 characters"));
        }
        if !charts.insert(chart.name.as_str()) {
            problems.push(format!("charts: the name '{}' is used twice", chart.name));
        }
        if !names.contains(chart.dataset.as_str()) {
            problems.push(format!(
                "{at}.dataset: '{}' is not a dataset of this file",
                chart.dataset
            ));
        }
        if viz_type(&chart.kind).is_none() {
            problems.push(format!(
                "{at}.type: must be one of line, bar, pie, table, big_number"
            ));
            continue;
        }
        for (j, metric) in chart.metrics.iter().enumerate() {
            if metric_parts(metric).is_none() {
                problems.push(format!(
                    "{at}.metrics[{j}]: '{metric}' is not AGG(column): SUM, AVG, MIN, MAX, COUNT, COUNT_DISTINCT"
                ));
            }
        }
        for (key, list) in [("groupby", &chart.groupby), ("columns", &chart.columns)] {
            for (j, column) in list.iter().enumerate() {
                if !is_ident(column) {
                    problems.push(format!("{at}.{key}[{j}]: '{column}' is not a column name"));
                }
            }
        }
        let kind = chart.kind.as_str();
        match kind {
            "line" | "bar" => {
                if !chart.x.as_deref().is_some_and(is_ident) {
                    problems.push(format!(
                        "{at}.x: is required for {kind}: the column on the x axis"
                    ));
                }
                if chart.metrics.is_empty() {
                    problems.push(format!("{at}.metrics: {kind} needs at least one metric"));
                }
            }
            _ if chart.x.is_some() => problems.push(format!(
                "{at}.x: only line and bar have an x axis, not {kind}"
            )),
            _ => {}
        }
        if matches!(kind, "pie" | "big_number") && chart.metrics.len() != 1 {
            problems.push(format!("{at}.metrics: {kind} needs exactly one metric"));
        }
        if kind == "pie" && chart.groupby.is_empty() {
            problems.push(format!(
                "{at}.groupby: pie needs at least one groupby column"
            ));
        }
        if kind == "big_number" && !chart.groupby.is_empty() {
            problems.push(format!("{at}.groupby: big_number has no groupby"));
        }
        if kind == "table" && chart.columns.is_empty() && chart.metrics.is_empty() {
            problems.push(format!("{at}: table needs columns or metrics"));
        }
        if kind != "table" && !chart.columns.is_empty() {
            problems.push(format!("{at}.columns: only table has columns, not {kind}"));
        }
    }
    if let Some(layout) = &spec.layout {
        let mut placed = std::collections::BTreeSet::new();
        for (r, row) in layout.iter().enumerate() {
            if row.is_empty() || row.len() > ROW_MAX {
                problems.push(format!(
                    "layout[{r}]: a row holds 1 to {ROW_MAX} chart names"
                ));
                continue;
            }
            for (c, name) in row.iter().enumerate() {
                if !charts.contains(name.as_str()) {
                    problems.push(format!(
                        "layout[{r}][{c}]: '{name}' is not a chart of this file"
                    ));
                } else if !placed.insert(name.as_str()) {
                    problems.push(format!("layout[{r}][{c}]: '{name}' is placed twice"));
                }
            }
        }
        for chart in &spec.charts {
            if !placed.contains(chart.name.as_str()) {
                problems.push(format!("layout: the chart '{}' is not placed", chart.name));
            }
        }
    }
    problems
}

/// Superset's `viz_type` for a spec type.
pub fn viz_type(kind: &str) -> Option<&'static str> {
    VIZ_TYPES.iter().find(|(k, _)| *k == kind).map(|(_, v)| *v)
}

/// The slug the dashboard is found by: the file's, or the title lowercased with every run of
/// other characters turned into one `-`, at most 255 characters. A second apply of the same
/// file therefore finds the same dashboard.
pub fn slug_of(spec: &DashboardSpec) -> String {
    if let Some(slug) = &spec.slug {
        return slug.clone();
    }
    let mut slug = String::new();
    for c in spec.title.to_lowercase().chars() {
        if c.is_ascii_lowercase() || c.is_ascii_digit() {
            slug.push(c);
        } else if !slug.is_empty() && !slug.ends_with('-') {
            slug.push('-');
        }
    }
    let slug: String = slug.trim_end_matches('-').chars().take(255).collect();
    if slug.is_empty() {
        "dashboard".to_string()
    } else {
        slug
    }
}

/// The Superset database of a catalog: `gold` → `Trino Gold`, `raw_events` → `Trino Raw Events`
/// (`platform/scripts/superset-group-roles.py`, `database_name_for_catalog`).
pub fn database_name(catalog: &str) -> String {
    let words: Vec<String> = catalog
        .split(['-', '_'])
        .filter(|w| !w.is_empty())
        .map(|w| {
            let mut chars = w.chars();
            chars
                .next()
                .map(|c| c.to_uppercase().collect::<String>() + chars.as_str())
                .unwrap_or_default()
        })
        .collect();
    format!("Trino {}", words.join(" "))
}

/// One metric as Superset's ad-hoc metric: `SUM(revenue)` is a SIMPLE metric on the column,
/// `COUNT(*)` a SQL one. Call it on a metric [`validate`] accepted.
pub fn metric_json(metric: &str) -> Value {
    match metric_parts(metric) {
        Some((_, "*")) | None => json!({
            "expressionType": "SQL",
            "sqlExpression": "COUNT(*)",
            "label": metric,
        }),
        Some((aggregate, column)) => json!({
            "expressionType": "SIMPLE",
            "column": { "column_name": column },
            "aggregate": aggregate,
            "label": metric,
        }),
    }
}

/// The chart's `params` (Superset's form data) on the dataset `datasource_id`.
pub fn chart_params(chart: &ChartSpec, datasource_id: i64) -> Value {
    let viz = viz_type(&chart.kind).unwrap_or("table");
    let metrics: Vec<Value> = chart.metrics.iter().map(|m| metric_json(m)).collect();
    let mut params = json!({
        "datasource": format!("{datasource_id}__table"),
        "viz_type": viz,
        "row_limit": 10000,
    });
    let extra = match chart.kind.as_str() {
        "line" | "bar" => json!({
            "x_axis": chart.x,
            "metrics": metrics,
            "groupby": chart.groupby,
        }),
        "pie" | "big_number" => json!({
            "metric": metrics.first().cloned().unwrap_or(Value::Null),
            "groupby": chart.groupby,
        }),
        _ if chart.metrics.is_empty() => json!({
            "query_mode": "raw",
            "all_columns": chart.columns,
        }),
        _ => json!({
            "query_mode": "aggregate",
            "groupby": chart.columns.iter().chain(&chart.groupby).collect::<Vec<_>>(),
            "metrics": metrics,
        }),
    };
    if let (Some(params), Some(extra)) = (params.as_object_mut(), extra.as_object()) {
        params.extend(extra.clone());
    }
    params
}

/// The rows of chart names: the file's layout, else two charts a row in file order.
pub fn rows(spec: &DashboardSpec) -> Vec<Vec<String>> {
    match &spec.layout {
        Some(layout) => layout.clone(),
        None => spec
            .charts
            .chunks(2)
            .map(|pair| pair.iter().map(|c| c.name.clone()).collect())
            .collect(),
    }
}

/// Superset's `position_json` for rows of `(chart id, chart name)`: one ROW per row, the 12
/// columns of Superset's grid shared equally, each chart 50 units high.
pub fn position_json(title: &str, rows: &[Vec<(i64, String)>]) -> Value {
    let mut position = json!({
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": { "type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"] },
        "HEADER_ID": { "type": "HEADER", "id": "HEADER_ID", "meta": { "text": title } },
    });
    let mut row_ids = Vec::new();
    for (r, row) in rows.iter().enumerate() {
        let row_id = format!("ROW-{r}");
        let width = 12 / row.len().max(1);
        let mut children = Vec::new();
        for (id, name) in row {
            let chart_id = format!("CHART-{id}");
            position[&chart_id] = json!({
                "type": "CHART",
                "id": chart_id,
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "meta": { "chartId": id, "sliceName": name, "width": width, "height": 50 },
            });
            children.push(Value::String(chart_id));
        }
        position[&row_id] = json!({
            "type": "ROW",
            "id": row_id,
            "children": children,
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": { "background": "BACKGROUND_TRANSPARENT" },
        });
        row_ids.push(Value::String(row_id));
    }
    position["GRID_ID"] = json!({
        "type": "GRID",
        "id": "GRID_ID",
        "children": row_ids,
        "parents": ["ROOT_ID"],
    });
    position
}

/// A file read from a request body: the spec, or `400` with serde's sentence, or `422` with
/// every problem [`validate`] found.
pub fn read(body: &[u8]) -> Result<DashboardSpec, (StatusCode, Value)> {
    let spec: DashboardSpec = serde_json::from_slice(body).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            json!({ "error": format!("not a dashboard file: {e}") }),
        )
    })?;
    let problems = validate(&spec);
    if !problems.is_empty() {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            json!({
                "error": format!("the dashboard file has {} problem(s)", problems.len()),
                "problems": problems,
            }),
        ));
    }
    Ok(spec)
}

/// What an apply of `spec` sends, before any id is known: the slug it is found by, each
/// dataset's Superset database, schema and table or SQL, each chart's `viz_type` and form data
/// (its dataset as `0__table` until the dataset exists), and the rows.
pub fn plan(spec: &DashboardSpec) -> Value {
    let datasets: Vec<Value> = spec
        .datasets
        .iter()
        .filter_map(|d| {
            let (catalog, schema, table) = location(d)?;
            Some(json!({
                "name": d.name,
                "database": database_name(&catalog),
                "schema": schema,
                "table": table.unwrap_or_else(|| d.name.clone()),
                "sql": d.sql,
            }))
        })
        .collect();
    let charts: Vec<Value> = spec
        .charts
        .iter()
        .map(|c| {
            json!({
                "name": c.name,
                "dataset": c.dataset,
                "vizType": viz_type(&c.kind),
                "params": chart_params(c, 0),
            })
        })
        .collect();
    json!({
        "title": spec.title,
        "slug": slug_of(spec),
        "datasets": datasets,
        "charts": charts,
        "rows": rows(spec),
    })
}

/// `POST /api/superset/dashboards/plan`: check a dashboard file and answer what an apply would
/// send. Nothing reaches Superset.
#[utoipa::path(
    post,
    path = "/api/superset/dashboards/plan",
    tag = "public",
    operation_id = "superset_dashboard_plan",
    description = "Check a dashboard file (`kind: Dashboard`, the format of `stardelt dashboards validate`; JSON) and answer what applying it would send to Superset: the slug the dashboard is found by, each dataset's Superset database (`Trino <Catalog>`), schema and table or SQL, each chart's Superset type and form data, and the layout rows. Nothing is created or changed. A file with problems answers 422 with every problem as `<where>: <message>`.",
    request_body(content = DashboardSpec, description = "The dashboard file as JSON", content_type = "application/json"),
    responses(
        (status = 200, description = "What an apply would send", body = Object),
        (status = 400, description = "The body is not a dashboard file (unknown key, wrong type)", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 422, description = "The file has problems: `error` says how many, and `problems` lists each as `<where>: <message>`", body = crate::openapi::ErrorResponse),
    )
)]
pub async fn plan_dashboard(body: Bytes) -> Response {
    match read(&body) {
        Ok(spec) => Json(plan(&spec)).into_response(),
        Err((status, body)) => (status, Json(body)).into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The file of `python/tests/test_dashboard_spec.py` (`GOOD`), as JSON.
    fn good() -> Value {
        json!({
            "kind": "Dashboard",
            "title": "Shop revenue",
            "slug": "shop-revenue",
            "datasets": [
                {"name": "daily_revenue", "table": "gold.shop.daily_revenue"},
                {"name": "top_customers",
                 "sql": "SELECT customer, SUM(amount) AS ltv FROM orders GROUP BY customer",
                 "catalog": "gold", "schema": "shop"}
            ],
            "charts": [
                {"name": "Daily revenue", "dataset": "daily_revenue", "type": "line",
                 "x": "order_date", "metrics": ["SUM(revenue)"]},
                {"name": "Revenue by category", "dataset": "daily_revenue", "type": "pie",
                 "metrics": ["SUM(revenue)"], "groupby": ["category"]},
                {"name": "Top customers", "dataset": "top_customers", "type": "table",
                 "columns": ["customer", "ltv"]},
                {"name": "Orders", "dataset": "daily_revenue", "type": "big_number",
                 "metrics": ["COUNT(*)"]}
            ],
            "layout": [["Daily revenue"], ["Revenue by category", "Top customers", "Orders"]]
        })
    }

    fn spec(value: Value) -> DashboardSpec {
        serde_json::from_value(value).expect("a dashboard file")
    }

    #[test]
    fn the_cli_example_is_valid() {
        assert_eq!(validate(&spec(good())), Vec::<String>::new());
    }

    #[test]
    fn an_unknown_key_is_refused_when_the_file_is_read() {
        let mut file = good();
        file["colour"] = json!("red");
        let error = serde_json::from_value::<DashboardSpec>(file)
            .unwrap_err()
            .to_string();
        assert!(error.contains("unknown field `colour`"), "{error}");
    }

    #[test]
    fn the_cli_rules_hold_here_too() {
        let mut file = good();
        file["datasets"][0]["sql"] = json!("SELECT 1");
        file["charts"][0]["x"] = Value::Null;
        file["charts"][1]["metrics"] = json!(["SUM(revenue)", "AVG(revenue)"]);
        file["charts"][3]["metrics"] = json!(["MEDIAN(revenue)"]);
        file["charts"][2]["dataset"] = json!("nope");
        file["layout"] = json!([["Daily revenue", "Daily revenue"]]);
        let problems = validate(&spec(file));
        for expected in [
            "datasets[0]: needs exactly one of table or sql",
            "charts[0].x: is required for line: the column on the x axis",
            "charts[1].metrics: pie needs exactly one metric",
            "charts[3].metrics[0]: 'MEDIAN(revenue)' is not AGG(column): SUM, AVG, MIN, MAX, COUNT, COUNT_DISTINCT",
            "charts[2].dataset: 'nope' is not a dataset of this file",
            "layout[0][1]: 'Daily revenue' is placed twice",
            "layout: the chart 'Orders' is not placed",
        ] {
            assert!(
                problems.iter().any(|p| p == expected),
                "missing {expected:?} in {problems:?}"
            );
        }
    }

    #[test]
    fn more_than_24_charts_is_refused() {
        let mut file = good();
        let chart = file["charts"][3].clone();
        file["charts"] = Value::Array(
            (0..25)
                .map(|i| {
                    let mut c = chart.clone();
                    c["name"] = json!(format!("Orders {i}"));
                    c
                })
                .collect(),
        );
        file.as_object_mut().expect("object").remove("layout");
        assert_eq!(
            validate(&spec(file)),
            vec!["charts: at most 24 charts in one file"]
        );
    }

    #[test]
    fn the_slug_is_the_files_or_the_title_made_safe() {
        assert_eq!(slug_of(&spec(good())), "shop-revenue");
        let mut file = good();
        file.as_object_mut().expect("object").remove("slug");
        file["title"] = json!("  Shop: Revenue & Orders (2026)! ");
        assert_eq!(slug_of(&spec(file)), "shop-revenue-orders-2026");
    }

    #[test]
    fn a_catalog_names_its_trino_database() {
        assert_eq!(database_name("gold"), "Trino Gold");
        assert_eq!(database_name("raw_events"), "Trino Raw Events");
        assert_eq!(database_name("mobility-eu"), "Trino Mobility Eu");
        let file = spec(good());
        assert_eq!(
            location(&file.datasets[0]),
            Some(("gold".into(), "shop".into(), Some("daily_revenue".into())))
        );
        assert_eq!(
            location(&file.datasets[1]),
            Some(("gold".into(), "shop".into(), None))
        );
    }

    #[test]
    fn each_chart_type_has_its_form_data() {
        let file = spec(good());
        let line = chart_params(&file.charts[0], 11);
        assert_eq!(line["viz_type"], "echarts_timeseries_line");
        assert_eq!(line["datasource"], "11__table");
        assert_eq!(line["x_axis"], "order_date");
        assert_eq!(
            line["metrics"][0],
            json!({"expressionType": "SIMPLE", "column": {"column_name": "revenue"},
                   "aggregate": "SUM", "label": "SUM(revenue)"})
        );
        let pie = chart_params(&file.charts[1], 11);
        assert_eq!(pie["viz_type"], "pie");
        assert_eq!(pie["metric"]["aggregate"], "SUM");
        assert_eq!(pie["groupby"], json!(["category"]));
        let table = chart_params(&file.charts[2], 12);
        assert_eq!(table["query_mode"], "raw");
        assert_eq!(table["all_columns"], json!(["customer", "ltv"]));
        let number = chart_params(&file.charts[3], 11);
        assert_eq!(number["viz_type"], "big_number_total");
        assert_eq!(
            number["metric"],
            json!({"expressionType": "SQL", "sqlExpression": "COUNT(*)", "label": "COUNT(*)"})
        );
    }

    #[test]
    fn the_layout_is_the_files_or_two_charts_a_row() {
        let file = spec(good());
        assert_eq!(rows(&file).len(), 2);
        let mut file = good();
        file.as_object_mut().expect("object").remove("layout");
        assert_eq!(
            rows(&spec(file)),
            vec![
                vec![
                    "Daily revenue".to_string(),
                    "Revenue by category".to_string()
                ],
                vec!["Top customers".to_string(), "Orders".to_string()],
            ]
        );
    }

    #[test]
    fn the_layout_shares_the_twelve_columns_of_a_row() {
        let position = position_json(
            "Shop revenue",
            &[
                vec![(1, "Daily revenue".into())],
                vec![(2, "A".into()), (3, "B".into()), (4, "C".into())],
            ],
        );
        assert_eq!(position["GRID_ID"]["children"], json!(["ROW-0", "ROW-1"]));
        assert_eq!(position["CHART-1"]["meta"]["width"], 12);
        assert_eq!(position["CHART-4"]["meta"]["width"], 4);
        assert_eq!(position["CHART-4"]["meta"]["chartId"], 4);
        assert_eq!(
            position["CHART-4"]["parents"],
            json!(["ROOT_ID", "GRID_ID", "ROW-1"])
        );
        assert_eq!(position["HEADER_ID"]["meta"]["text"], "Shop revenue");
    }

    #[test]
    fn a_plan_names_the_database_the_type_and_the_slug() {
        let plan = plan(&spec(good()));
        assert_eq!(plan["slug"], "shop-revenue");
        assert_eq!(
            plan["datasets"][0],
            json!({"name": "daily_revenue", "database": "Trino Gold", "schema": "shop",
                   "table": "daily_revenue", "sql": null})
        );
        assert_eq!(plan["datasets"][1]["table"], "top_customers");
        assert_eq!(plan["charts"][0]["vizType"], "echarts_timeseries_line");
        assert_eq!(plan["charts"][0]["params"]["datasource"], "0__table");
        assert_eq!(
            plan["rows"][1],
            json!(["Revenue by category", "Top customers", "Orders"])
        );
    }

    #[test]
    fn read_answers_400_for_a_wrong_shape_and_422_with_every_problem() {
        let (status, body) = read(br#"{"kind": "Dashboard", "colour": 1}"#).unwrap_err();
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(
            body["error"]
                .as_str()
                .unwrap_or_default()
                .starts_with("not a dashboard file: ")
        );
        let (status, body) =
            read(br#"{"kind": "Dashboard", "title": "x", "datasets": [], "charts": []}"#)
                .unwrap_err();
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            body["problems"],
            json!([
                "datasets: needs at least one dataset",
                "charts: needs at least one chart"
            ])
        );
        assert!(read(serde_json::to_vec(&good()).expect("json").as_slice()).is_ok());
    }
}
