//! Superset as the signed-in person (stardelt/stardelt#3060, #3073).
//!
//! `superset.rs` speaks to Superset as Nova's service user, for bundles. This module speaks to it
//! as the **caller**: Nova exchanges the caller's token for one whose audience is `superset`
//! (RFC 8693, `token_exchange.rs`, actor `nova`), and Superset's `request_loader`
//! (`platform/helm-values/superset.yaml`, #3072) turns that bearer into the person's own user row,
//! roles synced from the token's groups. What the person may not see in Superset, Nova cannot
//! see here either; what the person creates is owned by them.
//!
//! - `AppState::superset_exchange` holds the exchange; it is `None` without sign-in (dev mode),
//!   and every route here then answers 503.
//! - The API base is `AppState::superset_api_url`, the public https URL, as for the bundle import:
//!   a write needs Superset's `Secure` session cookie (`superset.rs`, module doc).
//! - Neither token reaches a log line, an error or a `Debug`: the bearer is a [`Secret`], Superset's
//!   message is scrubbed of it and cut to 200 characters.

use std::sync::Arc;

use axum::{
    Extension, Json,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Serialize;
use serde_json::{Value, json};
use utoipa::ToSchema;

use crate::AppState;
use crate::auth::{Principal, Secret};
use crate::superset::SupersetError;

/// How long one Superset call may take.
const REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// The longest Superset message an error keeps.
const MAX_DETAIL: usize = 200;

/// Superset's API, called with the caller's exchanged `aud: superset` token.
pub struct PersonClient {
    http: reqwest::Client,
    base: String,
    bearer: Secret,
}

impl PersonClient {
    /// `base` is the public https URL; a trailing slash is dropped. The cookie store keeps the
    /// session cookie a write's CSRF token belongs to (#3073 slice 2 uses it).
    pub fn new(base: &str, bearer: Secret) -> Self {
        let http = crate::add_platform_ca(reqwest::Client::builder().cookie_store(true))
            .and_then(|builder| {
                builder
                    .timeout(REQUEST_TIMEOUT)
                    .build()
                    .map_err(|e| anyhow::anyhow!("Superset client: {e}"))
            })
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            http,
            base: base.trim().trim_end_matches('/').to_string(),
            bearer,
        }
    }

    /// `GET <base><path>` as the person; Superset's JSON answer, or its status and scrubbed message.
    pub async fn get(&self, path: &str) -> Result<Value, SupersetError> {
        let response = self
            .http
            .get(format!("{}{path}", self.base))
            .bearer_auth(self.bearer.expose())
            .send()
            .await
            .map_err(|e| SupersetError::Transport(e.to_string()))?;
        let status = response.status();
        if !status.is_success() {
            return Err(self.status_error(status, response).await);
        }
        response
            .json()
            .await
            .map_err(|_| SupersetError::Transport("Superset's answer is not JSON".into()))
    }

    /// `GET /api/v1/security/csrf_token/` as the person: the token Superset's CSRF check wants on
    /// every write, bound to the session cookie this client's cookie store now holds.
    pub async fn csrf(&self) -> Result<String, SupersetError> {
        let body = self.get("/api/v1/security/csrf_token/").await?;
        body["result"].as_str().map(str::to_string).ok_or_else(|| {
            SupersetError::Transport("Superset's CSRF answer carries no result".into())
        })
    }

    /// A write as the person: `method <base><path>` with the JSON `body`, the bearer, `csrf`
    /// (from [`Self::csrf`]) and the `Referer` Superset's CSRF check compares (spike #1210).
    pub async fn send(
        &self,
        method: reqwest::Method,
        path: &str,
        body: &Value,
        csrf: &str,
    ) -> Result<Value, SupersetError> {
        let response = self
            .http
            .request(method, format!("{}{path}", self.base))
            .bearer_auth(self.bearer.expose())
            .header("X-CSRFToken", csrf)
            .header(reqwest::header::REFERER, format!("{}/", self.base))
            .json(body)
            .send()
            .await
            .map_err(|e| SupersetError::Transport(e.to_string()))?;
        let status = response.status();
        if !status.is_success() {
            return Err(match self.status_error(status, response).await {
                SupersetError::Status(code, message) => {
                    SupersetError::Status(code, message.replace(csrf, "[redacted]"))
                }
                other => other,
            });
        }
        response
            .json()
            .await
            .map_err(|_| SupersetError::Transport("Superset's answer is not JSON".into()))
    }

    /// Superset's status and its JSON `message` (or `msg`), with the bearer removed, cut to
    /// [`MAX_DETAIL`] characters.
    async fn status_error(&self, status: StatusCode, response: reqwest::Response) -> SupersetError {
        let body = response.text().await.unwrap_or_default();
        let message = serde_json::from_str::<Value>(&body)
            .ok()
            .and_then(|v| {
                v.get("message").or_else(|| v.get("msg")).map(|m| {
                    m.as_str()
                        .map(str::to_string)
                        .unwrap_or_else(|| m.to_string())
                })
            })
            .unwrap_or_default()
            .replace(self.bearer.expose(), "[redacted]");
        SupersetError::Status(status.as_u16(), message.chars().take(MAX_DETAIL).collect())
    }
}

/// The client for this caller: their token exchanged for `aud: superset`. The `Err` is the
/// status and the sentence a route answers.
pub(crate) async fn person_client(
    state: &Arc<AppState>,
    caller: Option<&Principal>,
) -> Result<PersonClient, (StatusCode, String)> {
    let Some(caller) = caller else {
        return Err((
            StatusCode::UNAUTHORIZED,
            "sign in to use Superset as yourself".into(),
        ));
    };
    let Some(lazy) = state.superset_exchange.as_ref() else {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "this instance has no sign-in, so Nova cannot act in Superset as you".into(),
        ));
    };
    let Some(subject) = caller.access_token.as_ref() else {
        return Err((
            StatusCode::UNAUTHORIZED,
            "there is no token to act as you in Superset; sign in again".into(),
        ));
    };
    let Some(exchange) = lazy.get().await else {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "the identity provider is not reachable; try again in a minute".into(),
        ));
    };
    let bearer = exchange.exchange(subject).await.map_err(|e| {
        let sentence = match e {
            crate::token_exchange::Error::Unreachable => {
                "your Superset token could not be minted: the identity provider is not reachable"
                    .to_string()
            }
            crate::token_exchange::Error::Refused(status, code) => format!(
                "your Superset token could not be minted: exchange refused (HTTP {status} {code})"
            ),
            crate::token_exchange::Error::Malformed => {
                "your Superset token could not be minted: the identity provider answered no usable token"
                    .to_string()
            }
        };
        (StatusCode::BAD_GATEWAY, sentence.trim_end().to_string())
    })?;
    Ok(PersonClient::new(&state.superset_api_url, bearer))
}

/// The status and body a route answers for a Superset error: Superset's `401`/`403`/`404` keep
/// their status (the person may not, or it is not there), anything else is `502`.
pub(crate) fn superset_refusal(error: &SupersetError) -> (StatusCode, String) {
    match error {
        SupersetError::Status(code @ (401 | 403 | 404), message) => (
            StatusCode::from_u16(*code).unwrap_or(StatusCode::BAD_GATEWAY),
            if message.is_empty() {
                format!("Superset answered {code}")
            } else {
                format!("Superset answered {code}: {message}")
            },
        ),
        other => (StatusCode::BAD_GATEWAY, other.to_string()),
    }
}

/// One dashboard Superset shows the caller.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PersonDashboard {
    /// Superset's numeric id.
    pub id: i64,
    pub title: String,
    /// The dashboard's slug, when it has one.
    pub slug: Option<String>,
    /// Superset's path to open it, for example `/superset/dashboard/shop-revenue/`.
    pub url: String,
    pub published: bool,
    /// When it last changed, as Superset says (UTC, ISO 8601).
    pub changed_on: Option<String>,
    /// The owners' names: `first last`.
    pub owners: Vec<String>,
}

/// The rows of Superset's `GET /api/v1/dashboard/` answer; a row without a numeric id is skipped.
fn dashboards_of(body: &Value) -> Vec<PersonDashboard> {
    body["result"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[])
        .iter()
        .filter_map(|row| {
            Some(PersonDashboard {
                id: row["id"].as_i64()?,
                title: row["dashboard_title"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string(),
                slug: row["slug"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_string),
                url: row["url"].as_str().unwrap_or_default().to_string(),
                published: row["published"].as_bool().unwrap_or(false),
                changed_on: row["changed_on_utc"].as_str().map(str::to_string),
                owners: row["owners"]
                    .as_array()
                    .map(Vec::as_slice)
                    .unwrap_or(&[])
                    .iter()
                    .map(|o| {
                        format!(
                            "{} {}",
                            o["first_name"].as_str().unwrap_or_default(),
                            o["last_name"].as_str().unwrap_or_default()
                        )
                        .trim()
                        .to_string()
                    })
                    .collect(),
            })
        })
        .collect()
}

/// `GET /api/superset/dashboards`: the dashboards Superset shows the caller, newest change first.
#[utoipa::path(
    get,
    path = "/api/superset/dashboards",
    tag = "public",
    operation_id = "superset_dashboards_list",
    description = "The dashboards Superset shows you, as you: Nova exchanges your sign-in for a Superset token, so Superset's own roles decide what is listed (the dashboards you own, published ones on data you may read, and your groups'). Newest change first, at most 100. Each has Superset's id, title, slug, path, whether it is published, when it changed and its owners.",
    responses(
        (status = 200, description = "The dashboards Superset shows the caller", body = Vec<PersonDashboard>),
        (status = 401, description = "Not signed in, or Superset refused the caller's token", body = crate::openapi::ErrorResponse),
        (status = 502, description = "Superset or the identity provider answered an error, or could not be reached", body = crate::openapi::ErrorResponse),
        (status = 503, description = "This instance has no sign-in, or the identity provider is not reachable yet", body = crate::openapi::ErrorResponse),
    )
)]
pub async fn list_dashboards(
    State(state): State<Arc<AppState>>,
    caller: Option<Extension<Principal>>,
) -> Response {
    let client = match person_client(&state, caller.as_ref().map(|c| &c.0)).await {
        Ok(client) => client,
        Err((status, sentence)) => {
            return (status, Json(json!({ "error": sentence }))).into_response();
        }
    };
    match client
        .get("/api/v1/dashboard/?q=(order_column:changed_on_delta_humanized,order_direction:desc,page_size:100)")
        .await
    {
        Ok(body) => Json(dashboards_of(&body)).into_response(),
        Err(error) => {
            let (status, sentence) = superset_refusal(&error);
            (status, Json(json!({ "error": sentence }))).into_response()
        }
    }
}

/// The ids of the caller's dashboards whose title is in `titles`.
pub(crate) async fn dashboard_ids_titled(
    client: &PersonClient,
    titles: &[String],
) -> Result<Vec<i64>, SupersetError> {
    let body = client
        .get("/api/v1/dashboard/?q=(order_column:changed_on_delta_humanized,order_direction:desc,page_size:100)")
        .await?;
    Ok(dashboards_of(&body)
        .into_iter()
        .filter(|dashboard| titles.iter().any(|title| title == &dashboard.title))
        .map(|dashboard| dashboard.id)
        .collect())
}

/// Delete one dashboard by id as the person, with the person client's CSRF. Superset's
/// person API removes what the person owns; unlike `DELETE /api/dashboards/{id}` it does
/// not require a bundle stamp.
pub(crate) async fn delete_dashboard(client: &PersonClient, id: i64) -> Result<(), SupersetError> {
    let csrf = client.csrf().await?;
    client
        .send(
            reqwest::Method::DELETE,
            &format!("/api/v1/dashboard/{id}"),
            &serde_json::json!({}),
            &csrf,
        )
        .await
        .map(|_| ())
}

/// What one apply did, for the answer.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AppliedItem {
    pub name: String,
    /// Superset's numeric id.
    pub id: i64,
    /// `true` when this apply created it, `false` when it found and updated it.
    pub created: bool,
}

/// The answer of `POST /api/superset/dashboards/apply`.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AppliedDashboard {
    pub id: i64,
    pub slug: String,
    /// Superset's path to open it: `/superset/dashboard/<slug>/`.
    pub url: String,
    pub created: bool,
    pub datasets: Vec<AppliedItem>,
    pub charts: Vec<AppliedItem>,
}

/// A rison string value: `'…'` with `'` and `!` escaped by `!` (Superset's `q=` syntax).
fn rison(value: &str) -> String {
    format!("'{}'", value.replace('!', "!!").replace('\'', "!'"))
}

/// The id of the first row of a Superset list answer, if any.
fn first_id(body: &Value) -> Option<i64> {
    body["result"].as_array()?.first()?["id"].as_i64()
}

/// The id in a Superset create answer (`{"id": 12, "result": {…}}`).
fn created_id(body: &Value) -> Result<i64, SupersetError> {
    body["id"]
        .as_i64()
        .ok_or_else(|| SupersetError::Transport("Superset's create answer carries no id".into()))
}

/// The whole apply, as the person. Order: databases, datasets, the dashboard, its charts, then
/// the dashboard's layout. A second apply of the same file finds everything by name (the slug,
/// each dataset's schema and table name, each chart's name on that dashboard) and updates it.
async fn apply(
    client: &PersonClient,
    spec: &crate::superset_spec::DashboardSpec,
) -> Result<AppliedDashboard, (StatusCode, String)> {
    use crate::superset_spec::{
        chart_params, database_name, location, position_json, rows, slug_of, viz_type,
    };
    let refuse = |e: SupersetError| superset_refusal(&e);
    let csrf = client.csrf().await.map_err(refuse)?;

    // 1. Every dataset's database, found as the person: Superset lists only what they may
    // use. GETs only, so a forbidden catalog refuses before anything is written.
    let mut database_ids = std::collections::BTreeMap::new();
    for dataset in &spec.datasets {
        let Some((catalog, _, _)) = location(dataset) else {
            continue; // `read` refused such a file already
        };
        if database_ids.contains_key(&catalog) {
            continue;
        }
        let database = database_name(&catalog);
        let found = client
            .get(&format!(
                "/api/v1/database/?q=(filters:!((col:database_name,opr:eq,value:{})))",
                rison(&database)
            ))
            .await
            .map_err(refuse)?;
        let Some(database_id) = first_id(&found) else {
            return Err((
                StatusCode::FORBIDDEN,
                format!(
                    "Superset shows you no database {database}: you have no access to catalog {catalog} there"
                ),
            ));
        };
        database_ids.insert(catalog, database_id);
    }
    // 2. The datasets: the table's name, or the dataset's name for a SQL dataset.
    let mut dataset_ids = std::collections::BTreeMap::new();
    let mut datasets = Vec::new();
    for dataset in &spec.datasets {
        let Some((catalog, schema, table)) = location(dataset) else {
            continue; // `read` refused such a file already
        };
        let Some(&database_id) = database_ids.get(&catalog) else {
            continue; // phase 1 resolved every reachable catalog already
        };
        let table_name = table.unwrap_or_else(|| dataset.name.clone());
        let existing = client
            .get(&format!(
                "/api/v1/dataset/?q=(filters:!((col:table_name,opr:eq,value:{}),(col:schema,opr:eq,value:{}),(col:database,opr:rel_o_m,value:{database_id})))",
                rison(&table_name),
                rison(&schema)
            ))
            .await
            .map_err(refuse)?;
        let (id, created) = match first_id(&existing) {
            Some(id) => {
                if let Some(sql) = &dataset.sql {
                    client
                        .send(
                            reqwest::Method::PUT,
                            &format!("/api/v1/dataset/{id}"),
                            &json!({ "sql": sql }),
                            &csrf,
                        )
                        .await
                        .map_err(refuse)?;
                }
                (id, false)
            }
            None => {
                let mut body =
                    json!({ "database": database_id, "schema": schema, "table_name": table_name });
                if let Some(sql) = &dataset.sql {
                    body["sql"] = json!(sql);
                }
                let answer = client
                    .send(reqwest::Method::POST, "/api/v1/dataset/", &body, &csrf)
                    .await
                    .map_err(refuse)?;
                (created_id(&answer).map_err(refuse)?, true)
            }
        };
        dataset_ids.insert(dataset.name.clone(), id);
        datasets.push(AppliedItem {
            name: dataset.name.clone(),
            id,
            created,
        });
    }

    // 3. The dashboard, by slug.
    let slug = slug_of(spec);
    let (dashboard_id, dashboard_created) =
        match client.get(&format!("/api/v1/dashboard/{slug}")).await {
            Ok(body) => (
                body["result"]["id"].as_i64().ok_or_else(|| {
                    refuse(SupersetError::Transport(
                        "Superset's dashboard answer carries no id".into(),
                    ))
                })?,
                false,
            ),
            Err(SupersetError::Status(404, _)) => {
                let answer = client
                    .send(
                        reqwest::Method::POST,
                        "/api/v1/dashboard/",
                        &json!({ "dashboard_title": spec.title, "slug": slug, "published": false }),
                        &csrf,
                    )
                    .await
                    .map_err(refuse)?;
                (created_id(&answer).map_err(refuse)?, true)
            }
            Err(e) => return Err(refuse(e)),
        };

    // 4. The charts, by name on that dashboard.
    let on_board = client
        .get(&format!("/api/v1/dashboard/{dashboard_id}/charts"))
        .await
        .map_err(refuse)?;
    let mut charts = Vec::new();
    let mut chart_ids = std::collections::BTreeMap::new();
    for chart in &spec.charts {
        let datasource_id = dataset_ids.get(&chart.dataset).copied().unwrap_or_default();
        let body = json!({
            "slice_name": chart.name,
            "viz_type": viz_type(&chart.kind),
            "datasource_id": datasource_id,
            "datasource_type": "table",
            "params": chart_params(chart, datasource_id).to_string(),
            "dashboards": [dashboard_id],
        });
        let existing = on_board["result"].as_array().and_then(|rows| {
            rows.iter()
                .find(|row| row["slice_name"].as_str() == Some(chart.name.as_str()))
                .and_then(|row| row["id"].as_i64())
        });
        let (id, created) = match existing {
            Some(id) => {
                client
                    .send(
                        reqwest::Method::PUT,
                        &format!("/api/v1/chart/{id}"),
                        &body,
                        &csrf,
                    )
                    .await
                    .map_err(refuse)?;
                (id, false)
            }
            None => {
                let answer = client
                    .send(reqwest::Method::POST, "/api/v1/chart/", &body, &csrf)
                    .await
                    .map_err(refuse)?;
                (created_id(&answer).map_err(refuse)?, true)
            }
        };
        chart_ids.insert(chart.name.clone(), id);
        charts.push(AppliedItem {
            name: chart.name.clone(),
            id,
            created,
        });
    }

    // 5. The layout and the title.
    let placed: Vec<Vec<(i64, String)>> = rows(spec)
        .into_iter()
        .map(|row| {
            row.into_iter()
                .filter_map(|name| chart_ids.get(&name).map(|id| (*id, name)))
                .collect()
        })
        .collect();
    client
        .send(
            reqwest::Method::PUT,
            &format!("/api/v1/dashboard/{dashboard_id}"),
            &json!({
                "dashboard_title": spec.title,
                "slug": slug,
                "position_json": position_json(&spec.title, &placed).to_string(),
            }),
            &csrf,
        )
        .await
        .map_err(refuse)?;
    Ok(AppliedDashboard {
        id: dashboard_id,
        url: format!("/superset/dashboard/{slug}/"),
        slug,
        created: dashboard_created,
        datasets,
        charts,
    })
}

/// `POST /api/superset/dashboards/apply`: create or update one dashboard from its file, as the
/// caller.
#[utoipa::path(
    post,
    path = "/api/superset/dashboards/apply",
    tag = "public",
    operation_id = "superset_dashboard_apply",
    description = "Create or update one Superset dashboard from a dashboard file (`kind: Dashboard`, JSON; the format of `stardelt dashboards validate`), as you: Nova exchanges your sign-in for a Superset token, so you own what is created and Superset's roles decide what you may use. In order: each dataset (found by schema and table name in the catalog's `Trino <Catalog>` database, else created), the dashboard (found by its slug, else created unpublished), each chart (found by name on that dashboard, else created) and the layout. A second apply of the same file updates, it creates no copy. Nothing is deleted. At most 24 charts. A file with problems answers 422 with every problem.",
    request_body(content = crate::superset_spec::DashboardSpec, description = "The dashboard file as JSON", content_type = "application/json"),
    responses(
        (status = 200, description = "The dashboard, its datasets and charts, each created or updated", body = AppliedDashboard),
        (status = 400, description = "The body is not a dashboard file", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in, or Superset refused the caller's token", body = crate::openapi::ErrorResponse),
        (status = 403, description = "Superset refused the caller: no access to the catalog's database, or not an owner of the dashboard or chart", body = crate::openapi::ErrorResponse),
        (status = 422, description = "The file has problems: `error` says how many, and `problems` lists each as `<where>: <message>`", body = crate::openapi::ErrorResponse),
        (status = 502, description = "Superset or the identity provider answered an error, or could not be reached", body = crate::openapi::ErrorResponse),
        (status = 503, description = "This instance has no sign-in, or the identity provider is not reachable yet", body = crate::openapi::ErrorResponse),
    )
)]
pub async fn apply_dashboard(
    State(state): State<Arc<AppState>>,
    caller: Option<Extension<Principal>>,
    body: axum::body::Bytes,
) -> Response {
    let spec = match crate::superset_spec::read(&body) {
        Ok(spec) => spec,
        Err((status, body)) => return (status, Json(body)).into_response(),
    };
    let client = match person_client(&state, caller.as_ref().map(|c| &c.0)).await {
        Ok(client) => client,
        Err((status, sentence)) => {
            return (status, Json(json!({ "error": sentence }))).into_response();
        }
    };
    match apply(&client, &spec).await {
        Ok(applied) => {
            tracing::info!(
                target: "audit",
                sub = %caller.as_ref().map(|c| c.0.identity.sub.as_str()).unwrap_or(""),
                dashboard = applied.id,
                created = applied.created,
                charts = applied.charts.len(),
                "superset dashboard applied as the person"
            );
            Json(applied).into_response()
        }
        Err((status, sentence)) => (status, Json(json!({ "error": sentence }))).into_response(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::Router;
    use axum::body::Body;
    use axum::http::{HeaderMap, Request, StatusCode};
    use axum::routing::{get, post};
    use serde_json::{Value, json};
    use tower::ServiceExt;

    use crate::auth::{Identity, Principal, Secret};
    use crate::token_exchange::{TokenExchange, TokenExchangeConfig};

    const SUBJECT_CANARY: &str = "person-subject-canary-71c2";
    const SUPERSET_TOKEN_CANARY: &str = "superset-token-canary-0b9e";

    async fn serve(app: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move { axum::serve(listener, app).await.expect("serve") });
        format!("http://{addr}")
    }

    /// A token endpoint that mints the canary for audience `superset` only.
    async fn idp() -> String {
        let base = serve(Router::new().route(
            "/token",
            post(|axum::Form(form): axum::Form<std::collections::HashMap<String, String>>| async move {
                if form.get("audience").map(String::as_str) != Some("superset")
                    || form.get("subject_token").map(String::as_str) != Some(SUBJECT_CANARY)
                {
                    return (StatusCode::BAD_REQUEST, axum::Json(json!({"error": "invalid_request"})));
                }
                (
                    StatusCode::OK,
                    axum::Json(json!({"access_token": SUPERSET_TOKEN_CANARY, "expires_in": 300})),
                )
            }),
        ))
        .await;
        format!("{base}/token")
    }

    /// A Superset whose dashboard list answers only the exchanged bearer.
    async fn superset(status: StatusCode) -> String {
        serve(Router::new().route(
            "/api/v1/dashboard/",
            get(move |headers: HeaderMap| async move {
                let bearer = headers
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_string();
                if bearer != format!("Bearer {SUPERSET_TOKEN_CANARY}") {
                    return (
                        StatusCode::UNAUTHORIZED,
                        axum::Json(json!({"msg": "Not authorized"})),
                    );
                }
                if status != StatusCode::OK {
                    return (
                        status,
                        axum::Json(json!({"message": format!("no {bearer}")})),
                    );
                }
                (
                    StatusCode::OK,
                    axum::Json(json!({"count": 2, "result": [
                        {"id": 7, "dashboard_title": "Shop revenue", "slug": "shop-revenue",
                         "url": "/superset/dashboard/shop-revenue/", "published": true,
                         "changed_on_utc": "2026-12-09T10:00:00.000000+0000",
                         "owners": [{"id": 3, "first_name": "Demo", "last_name": "User"}]},
                        {"id": "not a number"}
                    ]})),
                )
            }),
        ))
        .await
    }

    fn exchange(token_url: &str) -> TokenExchange {
        TokenExchange::new(
            reqwest::Client::new(),
            TokenExchangeConfig {
                token_url: token_url.to_string(),
                client_id: "nova".into(),
                client_secret: Secret::new("client-secret"),
                audience: "superset".into(),
            },
        )
    }

    fn demo(token: Option<&str>) -> Principal {
        Principal {
            identity: Identity {
                sub: "demo-sub".into(),
                display_name: "demo".into(),
                email: None,
                name: None,
                groups: vec!["demo".into()],
                roles: vec![],
                groups_overage: false,
                is_admin: false,
            },
            via: "bearer",
            access_token: token.map(Secret::new),
            client_id: Some("stardelt-dev".into()),
        }
    }

    async fn call(
        state: Arc<crate::AppState>,
        principal: Option<Principal>,
    ) -> (StatusCode, Value) {
        let app = Router::new()
            .route("/api/superset/dashboards", get(super::list_dashboards))
            .with_state(state);
        let mut request = Request::builder()
            .uri("/api/superset/dashboards")
            .body(Body::empty())
            .expect("request");
        if let Some(principal) = principal {
            request.extensions_mut().insert(principal);
        }
        let response = app.oneshot(request).await.expect("response");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        (status, serde_json::from_slice(&bytes).expect("json"))
    }

    #[tokio::test]
    async fn the_caller_sees_superset_as_themself() {
        let state = crate::router_tests::test_state_with_superset(
            &superset(StatusCode::OK).await,
            exchange(&idp().await),
        );
        let (status, body) = call(state, Some(demo(Some(SUBJECT_CANARY)))).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            json!([{"id": 7, "title": "Shop revenue", "slug": "shop-revenue",
                    "url": "/superset/dashboard/shop-revenue/", "published": true,
                    "changedOn": "2026-12-09T10:00:00.000000+0000", "owners": ["Demo User"]}])
        );
    }

    #[tokio::test]
    async fn supersets_refusal_keeps_its_status_and_never_the_token() {
        let state = crate::router_tests::test_state_with_superset(
            &superset(StatusCode::FORBIDDEN).await,
            exchange(&idp().await),
        );
        let (status, body) = call(state, Some(demo(Some(SUBJECT_CANARY)))).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        let text = body.to_string();
        assert!(text.contains("Superset answered 403"), "{text}");
        assert!(!text.contains(SUPERSET_TOKEN_CANARY), "{text}");
        assert!(!text.contains(SUBJECT_CANARY), "{text}");
    }

    #[tokio::test]
    async fn a_refused_exchange_is_502_with_the_idps_code_only() {
        let state = crate::router_tests::test_state_with_superset(
            &superset(StatusCode::OK).await,
            exchange(&idp().await),
        );
        let (status, body) = call(state, Some(demo(Some("another-subject")))).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert_eq!(
            body["error"],
            "your Superset token could not be minted: exchange refused (HTTP 400 invalid_request)"
        );
    }

    #[tokio::test]
    async fn no_caller_is_401_and_a_caller_without_a_token_is_401() {
        let state = crate::router_tests::test_state_with_superset(
            "http://127.0.0.1:1",
            exchange("http://127.0.0.1:1/token"),
        );
        assert_eq!(call(state.clone(), None).await.0, StatusCode::UNAUTHORIZED);
        assert_eq!(
            call(state, Some(demo(None))).await.0,
            StatusCode::UNAUTHORIZED
        );
    }

    #[tokio::test]
    async fn without_sign_in_there_is_no_superset_as_you() {
        let (status, body) = call(
            crate::router_tests::test_state(),
            Some(demo(Some(SUBJECT_CANARY))),
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            body["error"],
            "this instance has no sign-in, so Nova cannot act in Superset as you"
        );
    }

    /// What the fake Superset was sent: method, path with query, headers, JSON body.
    type Seen = Arc<std::sync::Mutex<Vec<(String, String, HeaderMap, Value)>>>;

    /// A Superset that answers the apply's calls. `second`: everything already exists (the
    /// second apply of the same file); `no_database`: the person may use no `Trino Gold`.
    async fn superset_for_apply(second: bool, no_database: bool) -> (String, Seen) {
        let seen: Seen = Arc::default();
        let next = Arc::new(std::sync::atomic::AtomicI64::new(21));
        let next_dataset = Arc::new(std::sync::atomic::AtomicI64::new(11));
        let log = seen.clone();
        let app = Router::new().fallback(
            move |method: axum::http::Method, uri: axum::http::Uri, headers: HeaderMap, body: axum::body::Bytes| {
                let log = log.clone();
                let next = next.clone();
                let next_dataset = next_dataset.clone();
                async move {
                    use axum::response::IntoResponse;
                    let path = uri.path_and_query().map(|p| p.as_str().to_string()).unwrap_or_default();
                    let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                    log.lock().expect("seen").push((method.to_string(), path.clone(), headers.clone(), body));
                    let bearer = headers.get("authorization").and_then(|v| v.to_str().ok()).unwrap_or_default();
                    if bearer != format!("Bearer {SUPERSET_TOKEN_CANARY}") {
                        return (StatusCode::UNAUTHORIZED, axum::Json(json!({"msg": "Not authorized"}))).into_response();
                    }
                    let id = || next.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let names = json!({"result": [
                        {"id": 21, "slice_name": "Daily revenue"}, {"id": 22, "slice_name": "Revenue by category"},
                        {"id": 23, "slice_name": "Top customers"}, {"id": 24, "slice_name": "Orders"}]});
                    let answer = match (method.as_str(), uri.path()) {
                        ("GET", "/api/v1/security/csrf_token/") => {
                            return (
                                [(axum::http::header::SET_COOKIE, "session=fake-session; Path=/")],
                                axum::Json(json!({"result": "csrf-canary"})),
                            )
                                .into_response();
                        }
                        ("GET", "/api/v1/database/") if no_database => json!({"result": []}),
                        ("GET", "/api/v1/database/") if !path.contains("Gold") => json!({"result": []}),
                        ("GET", "/api/v1/database/") => json!({"result": [{"id": 3, "database_name": "Trino Gold"}]}),
                        ("GET", "/api/v1/dataset/") if second => json!({"result": [{"id": 11}]}),
                        ("GET", "/api/v1/dataset/") => json!({"result": []}),
                        ("POST", "/api/v1/dataset/") => {
                            json!({"id": next_dataset.fetch_add(1, std::sync::atomic::Ordering::SeqCst)})
                        }
                        ("GET", "/api/v1/dashboard/shop-revenue") if second => json!({"result": {"id": 7}}),
                        ("GET", "/api/v1/dashboard/shop-revenue") => {
                            return (StatusCode::NOT_FOUND, axum::Json(json!({"message": "Not found"}))).into_response();
                        }
                        ("POST", "/api/v1/dashboard/") => json!({"id": 7}),
                        ("GET", "/api/v1/dashboard/7/charts") if second => names,
                        ("GET", "/api/v1/dashboard/7/charts") => json!({"result": []}),
                        ("POST", "/api/v1/chart/") => json!({"id": id()}),
                        ("PUT", _) => json!({"result": {}}),
                        _ => return (StatusCode::NOT_FOUND, axum::Json(json!({"message": "unexpected"}))).into_response(),
                    };
                    axum::Json(answer).into_response()
                }
            },
        );
        (serve(app).await, seen)
    }

    /// The file of `python/tests/test_dashboard_spec.py` (`GOOD`), as JSON.
    fn shop_file() -> Value {
        json!({
            "kind": "Dashboard", "title": "Shop revenue", "slug": "shop-revenue",
            "datasets": [
                {"name": "daily_revenue", "table": "gold.shop.daily_revenue"},
                {"name": "top_customers", "sql": "SELECT customer, SUM(amount) AS ltv FROM orders GROUP BY customer",
                 "catalog": "gold", "schema": "shop"}
            ],
            "charts": [
                {"name": "Daily revenue", "dataset": "daily_revenue", "type": "line", "x": "order_date", "metrics": ["SUM(revenue)"]},
                {"name": "Revenue by category", "dataset": "daily_revenue", "type": "pie", "metrics": ["SUM(revenue)"], "groupby": ["category"]},
                {"name": "Top customers", "dataset": "top_customers", "type": "table", "columns": ["customer", "ltv"]},
                {"name": "Orders", "dataset": "daily_revenue", "type": "big_number", "metrics": ["COUNT(*)"]}
            ],
            "layout": [["Daily revenue"], ["Revenue by category", "Top customers", "Orders"]]
        })
    }

    async fn apply(state: Arc<crate::AppState>, file: &Value) -> (StatusCode, Value) {
        let app = Router::new()
            .route(
                "/api/superset/dashboards/apply",
                post(super::apply_dashboard),
            )
            .with_state(state);
        let mut request = Request::builder()
            .method("POST")
            .uri("/api/superset/dashboards/apply")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(file).expect("json")))
            .expect("request");
        request.extensions_mut().insert(demo(Some(SUBJECT_CANARY)));
        let response = app.oneshot(request).await.expect("response");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        (status, serde_json::from_slice(&bytes).expect("json"))
    }

    fn writes(seen: &Seen) -> Vec<(String, String, HeaderMap, Value)> {
        seen.lock()
            .expect("seen")
            .iter()
            .filter(|(method, ..)| method != "GET")
            .cloned()
            .collect()
    }

    #[tokio::test]
    async fn a_first_apply_creates_everything_as_the_person_with_the_csrf_session() {
        let (base, seen) = superset_for_apply(false, false).await;
        let state = crate::router_tests::test_state_with_superset(&base, exchange(&idp().await));
        let (status, body) = apply(state, &shop_file()).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["id"], 7);
        assert_eq!(body["created"], true);
        assert_eq!(body["url"], "/superset/dashboard/shop-revenue/");
        assert_eq!(body["datasets"].as_array().map(Vec::len), Some(2));
        assert_eq!(body["charts"].as_array().map(Vec::len), Some(4));
        let writes = writes(&seen);
        // 2 datasets, the dashboard, 4 charts, the layout.
        assert_eq!(writes.len(), 8, "{writes:?}");
        for (method, path, headers, _) in &writes {
            assert_eq!(
                headers.get("x-csrftoken").and_then(|v| v.to_str().ok()),
                Some("csrf-canary"),
                "{method} {path}"
            );
            assert!(
                headers
                    .get("cookie")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .contains("session=fake-session"),
                "{method} {path} carries no session cookie"
            );
            assert!(
                headers.get("referer").is_some(),
                "{method} {path} carries no Referer"
            );
        }
        let virtual_dataset = &writes[1].3;
        assert_eq!(virtual_dataset["table_name"], "top_customers");
        assert_eq!(virtual_dataset["database"], 3);
        let (_, layout_path, _, layout) = writes.last().expect("the layout");
        assert_eq!(layout_path, "/api/v1/dashboard/7");
        let position: Value =
            serde_json::from_str(layout["position_json"].as_str().expect("a string"))
                .expect("json");
        assert_eq!(
            position["ROW-1"]["children"],
            json!(["CHART-22", "CHART-23", "CHART-24"])
        );
        let chart = &writes[3].3;
        assert_eq!(chart["dashboards"], json!([7]));
        let params: Value =
            serde_json::from_str(chart["params"].as_str().expect("a string")).expect("json");
        assert_eq!(
            params["datasource"],
            format!("{}__table", chart["datasource_id"])
        );
    }

    #[tokio::test]
    async fn a_second_apply_updates_and_creates_no_copy() {
        let (base, seen) = superset_for_apply(true, false).await;
        let state = crate::router_tests::test_state_with_superset(&base, exchange(&idp().await));
        let (status, body) = apply(state, &shop_file()).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["created"], false);
        assert!(
            body["charts"]
                .as_array()
                .expect("charts")
                .iter()
                .all(|c| c["created"] == false)
        );
        let writes = writes(&seen);
        assert!(
            writes.iter().all(|(method, ..)| method == "PUT"),
            "{writes:?}"
        );
        // The SQL dataset's query, 4 charts, the layout.
        assert_eq!(writes.len(), 6);
    }

    #[tokio::test]
    async fn a_catalog_the_person_may_not_use_is_403_and_nothing_is_written() {
        let (base, seen) = superset_for_apply(false, true).await;
        let state = crate::router_tests::test_state_with_superset(&base, exchange(&idp().await));
        let (status, body) = apply(state, &shop_file()).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(
            body["error"],
            "Superset shows you no database Trino Gold: you have no access to catalog gold there"
        );
        assert!(writes(&seen).is_empty());
    }

    #[tokio::test]
    async fn a_forbidden_second_catalog_is_403_and_nothing_is_written() {
        let (base, seen) = superset_for_apply(false, false).await;
        let state = crate::router_tests::test_state_with_superset(&base, exchange(&idp().await));
        let mut file = shop_file();
        file["datasets"] = json!([
            {"name": "daily_revenue", "table": "gold.shop.daily_revenue"},
            {"name": "top_customers", "table": "platinum.shop.top_customers"}
        ]);
        let (status, body) = apply(state, &file).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert_eq!(
            body["error"],
            "Superset shows you no database Trino Platinum: you have no access to catalog platinum there"
        );
        assert!(writes(&seen).is_empty(), "{:?}", writes(&seen));
    }

    #[tokio::test]
    async fn a_file_with_problems_is_422_before_superset_is_asked() {
        let (base, seen) = superset_for_apply(false, false).await;
        let state = crate::router_tests::test_state_with_superset(&base, exchange(&idp().await));
        let mut file = shop_file();
        file["charts"][0]["type"] = json!("sankey");
        let (status, body) = apply(state, &file).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            body["problems"],
            json!(["charts[0].type: must be one of line, bar, pie, table, big_number"])
        );
        assert!(seen.lock().expect("seen").is_empty());
    }
}
