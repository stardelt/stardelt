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
}
