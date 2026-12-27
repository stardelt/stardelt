//! Table sharing over the Delta Sharing protocol (stardelt/stardelt#49 slice 2):
//! recipient bootstrap tokens and the discovery routes a Delta Sharing client calls first.
//!
//! A Delta Sharing profile is the small JSON document a recipient imports into its client:
//! `{"recipient": "<name>", "endpoint": "<NOVA_PUBLIC_URL>/api/delta-sharing",
//! "bearerToken": "<token>", "expiresAt": "<spec.expiresAt>",
//! "shareCredentialsVersion": 1, "expirationTime": "<spec.expiresAt>"}`. The
//! `shareCredentialsVersion` and `expirationTime` keys are the Delta Sharing profile fields
//! `DeltaSharingProfile.from_json` reads; Nova's own fields are `recipient`, `endpoint`,
//! `bearerToken` and `expiresAt`. An administrator or a member
//! of the Recipient's `spec.ownerGroup` issues it once with
//! `POST /api/shares/recipients/{name}/token`; Nova stores only the token's SHA-256 hex
//! digest and shows the token only in that answer.
//!
//! Issuing again replaces the recipient's token: the previous token stops working at once.
//! Deleting the `Recipient` or removing its name from a `Share`'s `spec.recipients` revokes
//! it without touching the token row.
//!
//! ## `allowedIps` and the network boundary
//!
//! `allowedIps` is enforced only when the request reaches Nova through the ingress that
//! overwrites the last `X-Forwarded-For` entry with the client address it saw. An in-cluster
//! caller admitted on 8080 (single-user notebook pods, agent pods), a pod holding a leaked
//! recipient token, or a `kubectl port-forward` / `make pf` bypasses that proxy and can
//! spoof `X-Forwarded-For` to any allowed address. The `nova-ingress` NetworkPolicy narrows
//! 8080 to the ingress controller namespace, same-namespace single-user notebook pods and
//! same-namespace agent pods, and admits 8081 only from the same-namespace Trino coordinator
//! and a scrape-labelled Prometheus; the chart, `manifests/nova-deployment.yaml` and the
//! operator all apply it. A `kubectl port-forward` / `make pf` reaches the pod from the node,
//! like a kubelet probe, and is not governed by the pod policy. To debug from a client
//! outside those peers, delete the policy for the session and re-apply it afterwards (the
//! chart/operator recreate it on the next upgrade or reconcile; on the plain-manifest path
//! re-apply the manifest):
//!
//! ```text
//! kubectl delete networkpolicy nova-ingress -n stardelt
//! kubectl apply -f platform/manifests/nova-deployment.yaml
//! ```

use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use apache_avro::types::Value as AvroValue;

use axum::{
    Extension, Json, Router,
    extract::{Path, State},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use kube::Api;
use kube::api::ListParams;
use serde::Serialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use stardelt_crds::recipient::{Recipient, RecipientSpec};
use stardelt_crds::share::Share;
use utoipa::ToSchema;

use crate::AppState;
use crate::auth::{Identity, Principal};
use crate::error::Fail;

pub(crate) fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/shares", get(shares_list))
        .route("/recipients", get(recipients_list))
        .route("/shares/recipients/{name}/token", post(issue_token))
        .route_layer(axum::middleware::from_fn(crate::notebooks::no_store))
}

/// One `Share` as the signed-in caller sees it.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ShareView {
    /// `metadata.name`.
    pub name: String,
    /// `spec.ownerGroup`: the group that manages the share.
    pub owner_group: String,
    /// `spec.description`, omitted when the resource has none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// `spec.tables`: the shared tables as `catalog.schema.table`.
    pub tables: Vec<String>,
    /// `spec.recipients`: the Recipient names allowed to read the share.
    pub recipients: Vec<String>,
    /// `status.phase`, or `Unknown` when the resource has no status.
    pub phase: String,
}

/// One `Recipient` as the signed-in caller sees it.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RecipientView {
    /// `metadata.name`.
    pub name: String,
    /// `spec.ownerGroup`: the group that manages the recipient.
    pub owner_group: String,
    /// `spec.displayName`, omitted when the resource has none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    /// `spec.expiresAt`, an RFC 3339 timestamp.
    pub expires_at: String,
    /// `spec.allowedIps`: addresses or CIDR ranges the recipient may read from.
    pub allowed_ips: Vec<String>,
    /// `status.phase`, or `Unknown` when the resource has no status.
    pub phase: String,
}

/// One share name as the Delta Sharing discovery protocol answers it.
#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct DeltaSharingShare {
    /// `metadata.name` of a Share granted to the calling recipient.
    pub name: String,
}

/// `GET /api/delta-sharing/shares`: the shares granted to the calling recipient.
#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct DeltaSharingShares {
    /// The share names, sorted.
    pub items: Vec<DeltaSharingShare>,
}

/// One schema as the Delta Sharing discovery protocol answers it.
#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct DeltaSharingSchema {
    /// `<catalog>.<schema>` of a schema in the share.
    pub name: String,
    /// The share that holds the schema.
    pub share: String,
}

/// `GET /api/delta-sharing/shares/{share}/schemas`: the schemas of a share.
#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct DeltaSharingSchemas {
    /// The schemas, sorted by name.
    pub items: Vec<DeltaSharingSchema>,
}

/// One table as the Delta Sharing discovery protocol answers it.
#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct DeltaSharingTable {
    /// The table name.
    pub name: String,
    /// The share that holds the table.
    pub share: String,
    /// The `<catalog>.<schema>` that holds the table.
    pub schema: String,
}

/// `GET /api/delta-sharing/shares/{share}/schemas/{schema}/tables`: the tables of a
/// schema.
#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct DeltaSharingTables {
    /// The tables, sorted by name.
    pub items: Vec<DeltaSharingTable>,
}

/// The Delta Sharing protocol error envelope.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DeltaSharingError {
    /// A protocol error code such as `UNAUTHORIZED` or `SHARE_NOT_FOUND`.
    pub error_code: String,
    /// Human-readable sentence; never contains a token value.
    pub message: String,
}

/// The Delta Sharing profile `POST /api/shares/recipients/{name}/token` answers: the
/// client-read `shareCredentialsVersion` and `expirationTime` keys plus Nova's
/// `recipient`, `endpoint`, `bearerToken` and `expiresAt`.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ShareRecipientToken {
    /// The Recipient's `metadata.name`.
    pub recipient: String,
    /// `<NOVA_PUBLIC_URL>/api/delta-sharing`.
    pub endpoint: String,
    /// The issued `stsh_…` bearer token; shown only in this answer.
    pub bearer_token: String,
    /// `spec.expiresAt`, an RFC 3339 timestamp.
    pub expires_at: String,
    /// The Delta Sharing profile version the client reads (`1`).
    pub share_credentials_version: u32,
    /// The Delta Sharing profile expiration, equal to `expiresAt`.
    pub expiration_time: String,
}

/// An administrator sees every resource; anyone else sees only the resources of their
/// own groups.
fn visible_to(owner_group: &str, who: &Identity) -> bool {
    who.is_admin || who.in_group(owner_group)
}

/// `GET /api/shares`: the `Share` resources the signed-in person may see, sorted by name.
#[utoipa::path(
    get,
    operation_id = "shares_list",
    path = "/api/shares",
    tag = "internal",
    description = "The `Share` resources of the platform namespace that the signed-in person may see, sorted by name: every Share for an administrator, and for anyone else only those whose `spec.ownerGroup` is one of their groups. The answer never carries a token, a digest or a secret. Unset cluster connection is 503; a cluster that fails is 502.",
    responses(
        (status = 200, description = "The shares the caller may see", body = [ShareView]),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The cluster did not answer", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Nova has no cluster connection", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn shares_list(
    State(state): State<Arc<AppState>>,
    principal: Option<Extension<Principal>>,
) -> Response {
    let who = crate::auth::caller_identity(&state.dev_user, principal.as_ref().map(|e| &e.0));
    let Some(client) = state.kube.as_ref() else {
        return Fail::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "the cluster is not reachable from Nova",
        )
        .into_response();
    };
    let shares = match Api::<Share>::namespaced(client.clone(), &crate::cluster::namespace())
        .list(&ListParams::default())
        .await
    {
        Ok(list) => list.items,
        Err(_) => {
            return Fail::new(StatusCode::BAD_GATEWAY, "the cluster did not answer")
                .into_response();
        }
    };
    let mut rows: Vec<ShareView> = shares
        .into_iter()
        .filter(|share| visible_to(&share.spec.owner_group, &who))
        .map(|share| ShareView {
            name: share.metadata.name.unwrap_or_default(),
            owner_group: share.spec.owner_group,
            description: share.spec.description,
            tables: share.spec.tables,
            recipients: share.spec.recipients,
            phase: share
                .status
                .map(|status| status.phase)
                .unwrap_or_else(|| "Unknown".to_string()),
        })
        .collect();
    rows.sort_by(|a, b| a.name.cmp(&b.name));
    (
        [(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))],
        Json(rows),
    )
        .into_response()
}

/// `GET /api/recipients`: the `Recipient` resources the signed-in person may see, sorted by
/// name.
#[utoipa::path(
    get,
    operation_id = "recipients_list",
    path = "/api/recipients",
    tag = "internal",
    description = "The `Recipient` resources of the platform namespace that the signed-in person may see, sorted by name: every Recipient for an administrator, and for anyone else only those whose `spec.ownerGroup` is one of their groups. The answer never carries a token, a digest or a secret. Unset cluster connection is 503; a cluster that fails is 502.",
    responses(
        (status = 200, description = "The recipients the caller may see", body = [RecipientView]),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The cluster did not answer", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Nova has no cluster connection", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn recipients_list(
    State(state): State<Arc<AppState>>,
    principal: Option<Extension<Principal>>,
) -> Response {
    let who = crate::auth::caller_identity(&state.dev_user, principal.as_ref().map(|e| &e.0));
    let Some(client) = state.kube.as_ref() else {
        return Fail::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "the cluster is not reachable from Nova",
        )
        .into_response();
    };
    let recipients =
        match Api::<Recipient>::namespaced(client.clone(), &crate::cluster::namespace())
            .list(&ListParams::default())
            .await
        {
            Ok(list) => list.items,
            Err(_) => {
                return Fail::new(StatusCode::BAD_GATEWAY, "the cluster did not answer")
                    .into_response();
            }
        };
    let mut rows: Vec<RecipientView> = recipients
        .into_iter()
        .filter(|recipient| visible_to(&recipient.spec.owner_group, &who))
        .map(|recipient| RecipientView {
            name: recipient.metadata.name.unwrap_or_default(),
            owner_group: recipient.spec.owner_group,
            display_name: recipient.spec.display_name,
            expires_at: recipient.spec.expires_at,
            allowed_ips: recipient.spec.allowed_ips,
            phase: recipient
                .status
                .map(|status| status.phase)
                .unwrap_or_else(|| "Unknown".to_string()),
        })
        .collect();
    rows.sort_by(|a, b| a.name.cmp(&b.name));
    (
        [(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))],
        Json(rows),
    )
        .into_response()
}

pub(crate) fn public_router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/delta-sharing/shares", get(list_shares))
        .route("/delta-sharing/shares/{share}/schemas", get(list_schemas))
        .route(
            "/delta-sharing/shares/{share}/schemas/{schema}/tables",
            get(list_tables),
        )
        .route(
            "/delta-sharing/shares/{share}/schemas/{schema}/tables/{table}/version",
            get(table_version),
        )
        .route(
            "/delta-sharing/shares/{share}/schemas/{schema}/tables/{table}/metadata",
            get(table_metadata),
        )
        .route(
            "/delta-sharing/shares/{share}/schemas/{schema}/tables/{table}/query",
            post(query_table),
        )
        .route_layer(axum::middleware::from_fn(crate::notebooks::no_store))
}

/// The Delta Sharing profile `POST /api/shares/recipients/{name}/token` answers: the
/// client-read `shareCredentialsVersion` and `expirationTime` keys plus Nova's
/// `recipient`, `endpoint`, `bearerToken` and `expiresAt`.
fn token_profile(recipient: &Recipient, endpoint: &str, bearer_token: &str) -> serde_json::Value {
    serde_json::to_value(ShareRecipientToken {
        recipient: recipient.metadata.name.clone().unwrap_or_default(),
        endpoint: endpoint.to_string(),
        bearer_token: bearer_token.to_string(),
        expires_at: recipient.spec.expires_at.clone(),
        share_credentials_version: 1,
        expiration_time: recipient.spec.expires_at.clone(),
    })
    .expect("the token profile serializes")
}

/// `POST /api/shares/recipients/{name}/token`: issue (or replace) one recipient's bearer
/// token and answer the Delta Sharing profile that carries it, once.
#[utoipa::path(
    post,
    operation_id = "share_recipient_token_issue",
    path = "/api/shares/recipients/{name}/token",
    tag = "internal",
    params(("name" = String, Path, description = "Recipient name")),
    description = "Issue (or replace) the bearer token for one Recipient and answer its Delta Sharing profile once. An administrator or a member of the Recipient's `spec.ownerGroup` may call this; issuing again replaces the previous token, which stops working at once. The answer carries the token only here and is sent with `Cache-Control: no-store`.",
    responses(
        (status = 200, description = "The one-time Delta Sharing profile", body = ShareRecipientToken),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 403, description = "The Recipient belongs to another group", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such Recipient", body = crate::openapi::ErrorResponse),
        (status = 500, description = "Could not generate a token", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The cluster or state store did not answer", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Nova has no cluster connection, state store or public URL", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn issue_token(
    State(state): State<Arc<AppState>>,
    Path(name): Path<String>,
    principal: Option<Extension<Principal>>,
) -> Response {
    if !recipient_name_ok(&name) {
        return Fail::new(StatusCode::NOT_FOUND, "no such recipient").into_response();
    }
    let Some(client) = state.kube.as_ref() else {
        return Fail::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "the cluster is not available",
        )
        .into_response();
    };
    let Some(db) = state.db.as_ref() else {
        return Fail::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "the state store is not configured",
        )
        .into_response();
    };
    let recipient = match Api::<Recipient>::namespaced(client.clone(), &crate::cluster::namespace())
        .get_opt(&name)
        .await
    {
        Ok(Some(recipient)) => recipient,
        Ok(None) => return Fail::new(StatusCode::NOT_FOUND, "no such recipient").into_response(),
        Err(_) => {
            return Fail::new(StatusCode::BAD_GATEWAY, "the cluster did not answer")
                .into_response();
        }
    };
    let who = crate::auth::caller_identity(&state.dev_user, principal.as_ref().map(|e| &e.0));
    if !who.is_admin && !who.in_group(&recipient.spec.owner_group) {
        return Fail::new(
            StatusCode::FORBIDDEN,
            "this recipient belongs to another group",
        )
        .into_response();
    }
    let Some(recipient_uid) = recipient
        .metadata
        .uid
        .as_deref()
        .filter(|uid| !uid.is_empty())
    else {
        return Fail::new(StatusCode::BAD_GATEWAY, "the Recipient has no uid").into_response();
    };
    let Some(endpoint) = delta_sharing_endpoint(&state) else {
        return Fail::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "the public URL is not configured",
        )
        .into_response();
    };
    let token = match new_token() {
        Ok(token) => token,
        Err(_) => {
            return Fail::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not generate a token",
            )
            .into_response();
        }
    };
    if store_token(db, &name, recipient_uid, &token, &who.sub)
        .await
        .is_err()
    {
        return Fail::new(StatusCode::BAD_GATEWAY, "the state store did not answer")
            .into_response();
    }
    audit_token_issued(&name, &who);
    let mut response = Json(token_profile(&recipient, &endpoint, &token)).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn store_token(
    pool: &sqlx::PgPool,
    recipient: &str,
    recipient_uid: &str,
    token: &str,
    issued_by: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO share_recipient_token (recipient, recipient_uid, token_sha256, issued_by) \
         VALUES ($1, $2, $3, $4) \
         ON CONFLICT (recipient) DO UPDATE SET \
             token_sha256 = EXCLUDED.token_sha256, \
             recipient_uid = EXCLUDED.recipient_uid, \
             issued_at = now(), \
             issued_by = EXCLUDED.issued_by",
    )
    .bind(recipient)
    .bind(recipient_uid)
    .bind(digest_hex(token))
    .bind(issued_by)
    .execute(pool)
    .await
    .map(|_| ())
}

/// A stored token row only authenticates when its pinned uid is non-empty and matches the
/// Recipient's current `metadata.uid`. A deleted-and-recreated name has a different uid.
fn recipient_uid_matches(stored: &str, current: Option<&str>) -> bool {
    !stored.is_empty() && current.is_some_and(|uid| !uid.is_empty() && uid == stored)
}

fn new_token() -> Result<String, String> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|_| "no randomness for the token".to_string())?;
    Ok(format!("stsh_{}", URL_SAFE_NO_PAD.encode(bytes)))
}

fn digest_hex(text: &str) -> String {
    crate::migrations::hex_lower(&Sha256::digest(text.as_bytes()))
}

fn recipient_name_ok(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 63
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && (bytes[bytes.len() - 1].is_ascii_lowercase() || bytes[bytes.len() - 1].is_ascii_digit())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

fn delta_sharing_endpoint(state: &AppState) -> Option<String> {
    let env = std::env::var("NOVA_PUBLIC_URL").ok();
    endpoint_from(
        state
            .auth
            .as_ref()
            .map(|auth| auth.config.public_url.as_str()),
        env.as_deref(),
    )
}

/// In OIDC mode the configured public URL is authoritative; only dev mode falls back to
/// `NOVA_PUBLIC_URL`. Mirror `auth.rs`'s origin rule: an http(s) origin only, with no path,
/// query, fragment or credentials; a malformed URL is no URL and issuance refuses.
fn endpoint_from(public_url: Option<&str>, env: Option<&str>) -> Option<String> {
    let raw = match public_url {
        Some(url) => url,
        None => env?,
    };
    let parsed = url::Url::parse(raw.trim()).ok()?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host_str().is_none()
        || parsed.path() != "/"
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
    {
        return None;
    }
    let origin = parsed.origin().ascii_serialization();
    Some(format!("{origin}/api/delta-sharing"))
}

fn ip_allowed(spec: &RecipientSpec, forwarded_for: Option<&str>) -> bool {
    if spec.allowed_ips.is_empty() {
        return true;
    }
    let Some(addr) = client_ip(forwarded_for) else {
        return false;
    };
    spec.allowed_ips.iter().any(|entry| ip_matches(entry, addr))
}

fn client_ip(forwarded_for: Option<&str>) -> Option<IpAddr> {
    forwarded_for?
        .rsplit(',')
        .next()?
        .trim()
        .parse::<IpAddr>()
        .ok()
}

fn ip_matches(entry: &str, addr: IpAddr) -> bool {
    if let Ok(exact) = entry.parse::<IpAddr>() {
        return exact == addr;
    }
    let Some((network, prefix)) = entry.split_once('/') else {
        return false;
    };
    let Ok(network) = network.parse::<IpAddr>() else {
        return false;
    };
    let Ok(prefix) = prefix.parse::<u8>() else {
        return false;
    };
    let bits = match (network, addr) {
        (IpAddr::V4(_), IpAddr::V4(_)) => 32u8,
        (IpAddr::V6(_), IpAddr::V6(_)) => 128u8,
        _ => return false,
    };
    if prefix > bits {
        return false;
    }
    if prefix == 0 {
        return true;
    }
    let to_u128 = |ip: IpAddr| match ip {
        IpAddr::V4(v) => u128::from(u32::from(v)),
        IpAddr::V6(v) => u128::from(v),
    };
    let shift = bits - prefix;
    (to_u128(network) >> shift) == (to_u128(addr) >> shift)
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?.trim();
    let (scheme, token) = value.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let token = token.trim();
    (!token.is_empty()).then_some(token)
}

/// The shape `new_token()` produces: `stsh_` + 43 base64url characters. Reject anything else
/// before touching the database, so random unauthenticated bearers cannot load the pool.
fn token_shape_ok(token: &str) -> bool {
    token.strip_prefix("stsh_").is_some_and(|rest| {
        rest.len() == 43
            && rest
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    })
}

fn protocol_error_response(status: StatusCode, code: &str, message: &str) -> Response {
    let body = DeltaSharingError {
        error_code: code.to_string(),
        message: message.to_string(),
    };
    let mut response = (status, Json(body)).into_response();
    if status == StatusCode::UNAUTHORIZED {
        response
            .headers_mut()
            .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    }
    response
}

fn protocol_error(status: StatusCode, code: &str, message: &str) -> Response {
    tracing::info!(
        target: "audit",
        action = "share_read_refused",
        status = status.as_u16(),
        code = %code,
        "share read refused"
    );
    protocol_error_response(status, code, message)
}

fn recipient_expired(spec: &RecipientSpec) -> bool {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(f64::MAX);
    crate::rfc3339::is_past(&spec.expires_at, now)
}

#[allow(clippy::result_large_err)]
async fn recipient_from_request(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Recipient, Response> {
    let Some(token) = bearer_token(headers) else {
        return Err(protocol_error(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "a bearer token is required",
        ));
    };
    if !token_shape_ok(token) {
        // Malformed tokens never reach the state store and stay out of the INFO audit log,
        // so an unauthenticated caller cannot flood it without a well-shaped guess.
        tracing::debug!(
            target: "audit",
            action = "share_read_refused",
            status = StatusCode::UNAUTHORIZED.as_u16(),
            code = "UNAUTHORIZED",
            "malformed bearer token refused"
        );
        return Err(protocol_error_response(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "unknown bearer token",
        ));
    }
    let Some(db) = state.db.as_ref() else {
        return Err(protocol_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "SERVICE_UNAVAILABLE",
            "the state store is not configured",
        ));
    };
    let Some(client) = state.kube.as_ref() else {
        return Err(protocol_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "SERVICE_UNAVAILABLE",
            "the cluster is not available",
        ));
    };
    let (recipient_name, pinned_uid) = match sqlx::query_as::<_, (String, String)>(
        "SELECT recipient, recipient_uid FROM share_recipient_token WHERE token_sha256 = $1",
    )
    .bind(digest_hex(token))
    .fetch_optional(db)
    .await
    {
        Ok(Some(row)) => row,
        Ok(None) => {
            return Err(protocol_error(
                StatusCode::UNAUTHORIZED,
                "UNAUTHORIZED",
                "unknown bearer token",
            ));
        }
        Err(_) => {
            return Err(protocol_error(
                StatusCode::BAD_GATEWAY,
                "INTERNAL_ERROR",
                "the state store did not answer",
            ));
        }
    };
    let recipient = match Api::<Recipient>::namespaced(client.clone(), &crate::cluster::namespace())
        .get_opt(&recipient_name)
        .await
    {
        Ok(Some(recipient)) => recipient,
        Ok(None) => {
            return Err(protocol_error(
                StatusCode::UNAUTHORIZED,
                "UNAUTHORIZED",
                "unknown bearer token",
            ));
        }
        Err(_) => {
            return Err(protocol_error(
                StatusCode::BAD_GATEWAY,
                "INTERNAL_ERROR",
                "the cluster did not answer",
            ));
        }
    };
    if !recipient_uid_matches(&pinned_uid, recipient.metadata.uid.as_deref()) {
        return Err(protocol_error(
            StatusCode::UNAUTHORIZED,
            "UNAUTHORIZED",
            "unknown bearer token",
        ));
    }
    if recipient_expired(&recipient.spec) {
        return Err(protocol_error(
            StatusCode::FORBIDDEN,
            "RECIPIENT_EXPIRED",
            "this recipient has expired",
        ));
    }
    let forwarded_for = headers
        .get("x-forwarded-for")
        .and_then(|value| value.to_str().ok());
    if !ip_allowed(&recipient.spec, forwarded_for) {
        return Err(protocol_error(
            StatusCode::FORBIDDEN,
            "IP_NOT_ALLOWED",
            "this caller is not on the recipient's allow-list",
        ));
    }
    Ok(recipient)
}

#[allow(clippy::result_large_err)]
async fn share_list(client: &kube::Client) -> Result<Vec<Share>, Response> {
    Api::<Share>::namespaced(client.clone(), &crate::cluster::namespace())
        .list(&ListParams::default())
        .await
        .map(|list| list.items)
        .map_err(|_| {
            protocol_error(
                StatusCode::BAD_GATEWAY,
                "INTERNAL_ERROR",
                "the cluster did not answer",
            )
        })
}

/// Split one `catalog.schema.table` entry into `<catalog>.<schema>` and the table name.
fn parse_table(entry: &str) -> Option<(String, &str)> {
    let mut parts = entry.split('.');
    let catalog = parts.next()?;
    let schema = parts.next()?;
    let table = parts.next()?;
    if parts.next().is_some() || catalog.is_empty() || schema.is_empty() || table.is_empty() {
        return None;
    }
    Some((format!("{catalog}.{schema}"), table))
}

/// `GET /api/delta-sharing/shares`: list the shares granted to the calling recipient.
#[utoipa::path(
    get,
    operation_id = "delta_sharing_shares",
    path = "/api/delta-sharing/shares",
    tag = "public",
    description = "Delta Sharing discovery: list the names of the shares granted to the calling recipient, sorted by name. The caller sends the recipient's `stsh_` bearer token (`Authorization: Bearer <recipient token>`, never the platform token).",
    responses(
        (status = 200, description = "The shares granted to the recipient", body = DeltaSharingShares),
        (status = 401, description = "Missing or unknown recipient token", body = DeltaSharingError),
        (status = 403, description = "The recipient is expired or the caller's address is not allowed", body = DeltaSharingError),
        (status = 502, description = "The cluster or state store did not answer", body = DeltaSharingError),
        (status = 503, description = "Nova has no cluster connection or state store", body = DeltaSharingError),
    )
)]
pub(crate) async fn list_shares(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    let recipient = match recipient_from_request(&state, &headers).await {
        Ok(recipient) => recipient,
        Err(response) => return response,
    };
    let recipient_name = recipient.metadata.name.unwrap_or_default();
    let Some(client) = state.kube.as_ref() else {
        return protocol_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "SERVICE_UNAVAILABLE",
            "the cluster is not available",
        );
    };
    let shares = match share_list(client).await {
        Ok(shares) => shares,
        Err(response) => return response,
    };
    audit_share_read("*", &recipient_name);
    let names: std::collections::BTreeSet<String> = shares
        .into_iter()
        .filter(|share| share.spec.recipients.contains(&recipient_name))
        .filter_map(|share| share.metadata.name)
        .collect();
    let items: Vec<DeltaSharingShare> = names
        .into_iter()
        .map(|name| DeltaSharingShare { name })
        .collect();
    Json(DeltaSharingShares { items }).into_response()
}

/// `GET /api/delta-sharing/shares/{share}/schemas`: list the schemas of one share.
#[utoipa::path(
    get,
    operation_id = "delta_sharing_schemas",
    path = "/api/delta-sharing/shares/{share}/schemas",
    tag = "public",
    params(("share" = String, Path, description = "Share name")),
    description = "Delta Sharing discovery: list the `<catalog>.<schema>` names in one share, sorted by name, each echoing the share name. The caller sends the recipient's `stsh_` bearer token (`Authorization: Bearer <recipient token>`, never the platform token).",
    responses(
        (status = 200, description = "The schemas of the share", body = DeltaSharingSchemas),
        (status = 401, description = "Missing or unknown recipient token", body = DeltaSharingError),
        (status = 403, description = "The recipient is expired or the caller's address is not allowed", body = DeltaSharingError),
        (status = 404, description = "No such share or it is not granted to the recipient", body = DeltaSharingError),
        (status = 502, description = "The cluster or state store did not answer", body = DeltaSharingError),
        (status = 503, description = "Nova has no cluster connection or state store", body = DeltaSharingError),
    )
)]
pub(crate) async fn list_schemas(
    State(state): State<Arc<AppState>>,
    Path(share_name): Path<String>,
    headers: HeaderMap,
) -> Response {
    let recipient = match recipient_from_request(&state, &headers).await {
        Ok(recipient) => recipient,
        Err(response) => return response,
    };
    let recipient_name = recipient.metadata.name.unwrap_or_default();
    let Some(client) = state.kube.as_ref() else {
        return protocol_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "SERVICE_UNAVAILABLE",
            "the cluster is not available",
        );
    };
    let shares = match share_list(client).await {
        Ok(shares) => shares,
        Err(response) => return response,
    };
    let Some(share) = shares.into_iter().find(|share| {
        share.metadata.name.as_deref() == Some(share_name.as_str())
            && share.spec.recipients.contains(&recipient_name)
    }) else {
        return protocol_error(StatusCode::NOT_FOUND, "SHARE_NOT_FOUND", "no such share");
    };
    audit_share_read(&share_name, &recipient_name);
    let names: std::collections::BTreeSet<String> = share
        .spec
        .tables
        .iter()
        .filter_map(|entry| parse_table(entry).map(|(schema, _)| schema))
        .collect();
    let items: Vec<DeltaSharingSchema> = names
        .into_iter()
        .map(|name| DeltaSharingSchema {
            name,
            share: share_name.clone(),
        })
        .collect();
    Json(DeltaSharingSchemas { items }).into_response()
}

/// `GET /api/delta-sharing/shares/{share}/schemas/{schema}/tables`: list the tables of
/// one schema.
#[utoipa::path(
    get,
    operation_id = "delta_sharing_tables",
    path = "/api/delta-sharing/shares/{share}/schemas/{schema}/tables",
    tag = "public",
    params(
        ("share" = String, Path, description = "Share name"),
        ("schema" = String, Path, description = "Schema name"),
    ),
    description = "Delta Sharing discovery: list the table names in one schema of a share, sorted by name, each echoing the share and schema names. The caller sends the recipient's `stsh_` bearer token (`Authorization: Bearer <recipient token>`, never the platform token).",
    responses(
        (status = 200, description = "The tables of the schema", body = DeltaSharingTables),
        (status = 401, description = "Missing or unknown recipient token", body = DeltaSharingError),
        (status = 403, description = "The recipient is expired or the caller's address is not allowed", body = DeltaSharingError),
        (status = 404, description = "No such share or schema", body = DeltaSharingError),
        (status = 502, description = "The cluster or state store did not answer", body = DeltaSharingError),
        (status = 503, description = "Nova has no cluster connection or state store", body = DeltaSharingError),
    )
)]
pub(crate) async fn list_tables(
    State(state): State<Arc<AppState>>,
    Path((share_name, schema_name)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    let recipient = match recipient_from_request(&state, &headers).await {
        Ok(recipient) => recipient,
        Err(response) => return response,
    };
    let recipient_name = recipient.metadata.name.unwrap_or_default();
    let Some(client) = state.kube.as_ref() else {
        return protocol_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "SERVICE_UNAVAILABLE",
            "the cluster is not available",
        );
    };
    let shares = match share_list(client).await {
        Ok(shares) => shares,
        Err(response) => return response,
    };
    let Some(share) = shares.into_iter().find(|share| {
        share.metadata.name.as_deref() == Some(share_name.as_str())
            && share.spec.recipients.contains(&recipient_name)
    }) else {
        return protocol_error(StatusCode::NOT_FOUND, "SHARE_NOT_FOUND", "no such share");
    };
    let known_schema = share
        .spec
        .tables
        .iter()
        .any(|entry| parse_table(entry).is_some_and(|(schema, _)| schema == schema_name));
    if !known_schema {
        return protocol_error(StatusCode::NOT_FOUND, "SCHEMA_NOT_FOUND", "no such schema");
    }
    audit_share_read(&share_name, &recipient_name);
    let names: std::collections::BTreeSet<String> = share
        .spec
        .tables
        .iter()
        .filter_map(|entry| {
            parse_table(entry)
                .and_then(|(schema, table)| (schema == schema_name).then(|| table.to_string()))
        })
        .collect();
    let items: Vec<DeltaSharingTable> = names
        .into_iter()
        .map(|name| DeltaSharingTable {
            name,
            share: share_name.clone(),
            schema: schema_name.clone(),
        })
        .collect();
    Json(DeltaSharingTables { items }).into_response()
}

fn version_header(version: i64) -> (HeaderName, HeaderValue) {
    (
        HeaderName::from_static("delta-table-version"),
        HeaderValue::from_str(&version.to_string()).expect("a version is a valid header value"),
    )
}

#[allow(clippy::result_large_err)]
async fn loaded_table(
    state: &AppState,
    recipient: &Recipient,
    share: &str,
    schema: &str,
    table: &str,
) -> Result<(serde_json::Value, String), Response> {
    let recipient_name = recipient.metadata.name.clone().unwrap_or_default();
    let Some(client) = state.kube.as_ref() else {
        return Err(protocol_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "SERVICE_UNAVAILABLE",
            "the cluster is not available",
        ));
    };
    let shares = share_list(client).await?;
    let Some(share_object) = shares
        .into_iter()
        .find(|candidate| candidate.metadata.name.as_deref() == Some(share))
    else {
        return Err(protocol_error(
            StatusCode::NOT_FOUND,
            "SHARE_NOT_FOUND",
            "no such share",
        ));
    };
    if !share_object.spec.recipients.contains(&recipient_name) {
        return Err(protocol_error(
            StatusCode::FORBIDDEN,
            "FORBIDDEN",
            "this share is not granted to the recipient",
        ));
    }
    let known_table = share_object.spec.tables.iter().any(|entry| {
        parse_table(entry).is_some_and(|(entry_schema, entry_table)| {
            entry_schema == schema && entry_table == table
        })
    });
    if !known_table {
        return Err(protocol_error(
            StatusCode::NOT_FOUND,
            "TABLE_NOT_FOUND",
            "no such table",
        ));
    }
    audit_share_read(share, &recipient_name);
    let Some((catalog, namespace)) = schema.split_once('.') else {
        return Err(protocol_error(
            StatusCode::NOT_FOUND,
            "TABLE_NOT_FOUND",
            "no such table",
        ));
    };
    let warehouse_id = match crate::catalog::warehouse_id_for(state, catalog).await {
        Ok(id) => id,
        Err(crate::catalog::WarehouseError::NotFound(_)) => {
            return Err(protocol_error(
                StatusCode::NOT_FOUND,
                "TABLE_NOT_FOUND",
                "no such table",
            ));
        }
        Err(_) => {
            return Err(protocol_error(
                StatusCode::BAD_GATEWAY,
                "CATALOG_UNAVAILABLE",
                "the catalog is not available",
            ));
        }
    };
    let (Some(namespace), Some(table_segment)) = (
        crate::catalog::path_segment(namespace),
        crate::catalog::path_segment(table),
    ) else {
        return Err(protocol_error(
            StatusCode::NOT_FOUND,
            "TABLE_NOT_FOUND",
            "no such table",
        ));
    };
    match crate::catalog::catalog_json(
        state,
        format!("/catalog/v1/{warehouse_id}/namespaces/{namespace}/tables/{table_segment}"),
    )
    .await
    {
        Ok(body) => match (
            body.get("metadata"),
            body.get("metadata-location")
                .and_then(serde_json::Value::as_str)
                .filter(|location| !location.is_empty()),
        ) {
            (Some(metadata), Some(location)) if metadata.is_object() => {
                Ok((metadata.clone(), location.to_string()))
            }
            _ => Err(protocol_error(
                StatusCode::BAD_GATEWAY,
                "CATALOG_UNAVAILABLE",
                "the catalog returned unexpected metadata",
            )),
        },
        Err(response) if response.status() == StatusCode::NOT_FOUND => Err(protocol_error(
            StatusCode::NOT_FOUND,
            "TABLE_NOT_FOUND",
            "no such table",
        )),
        Err(_) => Err(protocol_error(
            StatusCode::BAD_GATEWAY,
            "CATALOG_UNAVAILABLE",
            "the catalog is not available",
        )),
    }
}

/// `GET /api/delta-sharing/shares/{share}/schemas/{schema}/tables/{table}/version`: the
/// table's current version in the `Delta-Table-Version` header.
#[utoipa::path(
    get,
    operation_id = "delta_sharing_table_version",
    path = "/api/delta-sharing/shares/{share}/schemas/{schema}/tables/{table}/version",
    tag = "public",
    params(
        ("share" = String, Path, description = "Share name"),
        ("schema" = String, Path, description = "Schema name"),
        ("table" = String, Path, description = "Table name"),
    ),
    description = "Delta Sharing version: answer the current table version in the `Delta-Table-Version` header with an empty body. The caller sends the recipient's `stsh_` bearer token (`Authorization: Bearer <recipient token>`, never the platform token).",
    responses(
        (status = 200, description = "The current table version in the `Delta-Table-Version` header and an empty body", headers(("Delta-Table-Version" = String, description = "The current table version"))),
        (status = 401, description = "Missing or unknown recipient token", body = DeltaSharingError),
        (status = 403, description = "The recipient is expired, the caller's address is not allowed or the share is not granted to the recipient", body = DeltaSharingError),
        (status = 404, description = "No such share or table", body = DeltaSharingError),
        (status = 503, description = "Nova has no cluster connection or state store", body = DeltaSharingError),
    )
)]
pub(crate) async fn table_version(
    State(state): State<Arc<AppState>>,
    Path((share, schema, table)): Path<(String, String, String)>,
    headers: HeaderMap,
) -> Response {
    let recipient = match recipient_from_request(&state, &headers).await {
        Ok(recipient) => recipient,
        Err(response) => return response,
    };
    let (metadata, _metadata_location) =
        match loaded_table(&state, &recipient, &share, &schema, &table).await {
            Ok(loaded) => loaded,
            Err(response) => return response,
        };
    let (name, value) = version_header(table_version_of(&metadata));
    let mut response = StatusCode::OK.into_response();
    response.headers_mut().insert(name, value);
    response
}

/// `GET /api/delta-sharing/shares/{share}/schemas/{schema}/tables/{table}/metadata`: the
/// table's protocol and metadata as newline-delimited JSON.
#[utoipa::path(
    get,
    operation_id = "delta_sharing_table_metadata",
    path = "/api/delta-sharing/shares/{share}/schemas/{schema}/tables/{table}/metadata",
    tag = "public",
    params(
        ("share" = String, Path, description = "Share name"),
        ("schema" = String, Path, description = "Schema name"),
        ("table" = String, Path, description = "Table name"),
    ),
    description = "Delta Sharing metadata: answer the table as `application/x-ndjson`: a `protocol` line and a `metaData` line, with the current version in the `Delta-Table-Version` header. The caller sends the recipient's `stsh_` bearer token (`Authorization: Bearer <recipient token>`, never the platform token).",
    responses(
        (status = 200, description = "The protocol and metadata lines as newline-delimited JSON", body = String, content_type = "application/x-ndjson", headers(("Delta-Table-Version" = String, description = "The current table version"))),
        (status = 401, description = "Missing or unknown recipient token", body = DeltaSharingError),
        (status = 403, description = "The recipient is expired, the caller's address is not allowed or the share is not granted to the recipient", body = DeltaSharingError),
        (status = 404, description = "No such share or table", body = DeltaSharingError),
        (status = 503, description = "Nova has no cluster connection or state store", body = DeltaSharingError),
    )
)]
pub(crate) async fn table_metadata(
    State(state): State<Arc<AppState>>,
    Path((share, schema, table)): Path<(String, String, String)>,
    headers: HeaderMap,
) -> Response {
    let recipient = match recipient_from_request(&state, &headers).await {
        Ok(recipient) => recipient,
        Err(response) => return response,
    };
    let (metadata, _metadata_location) =
        match loaded_table(&state, &recipient, &share, &schema, &table).await {
            Ok(loaded) => loaded,
            Err(response) => return response,
        };
    let version = table_version_of(&metadata);
    let meta = match metadata_object(&metadata, &table) {
        Ok(meta) => meta,
        Err(_) => {
            return protocol_error(
                StatusCode::BAD_GATEWAY,
                "CATALOG_UNAVAILABLE",
                "the catalog returned unexpected metadata",
            );
        }
    };
    let body = metadata_ndjson(&meta, version);
    let mut response = (
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/x-ndjson"),
        )],
        body,
    )
        .into_response();
    let (name, value) = version_header(version);
    response.headers_mut().insert(name, value);
    response
}

/// One data file of the current snapshot as the query route answers it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SharedFile {
    path: String,
    size: i64,
    record_count: i64,
    partition_values: serde_json::Map<String, serde_json::Value>,
}

/// Why the query route could not list the current snapshot's data files.
#[derive(Debug, Clone, PartialEq, Eq)]
enum FilesError {
    DeleteFiles(usize),
    Unavailable(String),
}

/// The largest manifest-list or manifest object Nova reads.
const MAX_MANIFEST_BYTES: usize = 64 * 1024 * 1024;

/// Split an Iceberg object path into `<bucket>` and `<key>` and require it to stay inside
/// the table's location: same bucket, and a key under `<table-prefix>/`. A path without
/// `s3://` is resolved against the table's location.
fn s3_parts(path: &str, table_location: &str) -> Result<(String, String), String> {
    fn has_forbidden_chars(value: &str) -> bool {
        value
            .chars()
            .any(|c| c.is_control() || matches!(c, '?' | '#' | '\\'))
    }
    fn has_parent_segment(value: &str) -> bool {
        value.split('/').any(|segment| segment == "..")
    }
    if has_forbidden_chars(table_location) || has_parent_segment(table_location) {
        return Err(format!("invalid table location: {table_location}"));
    }
    let Some(rest) = table_location.strip_prefix("s3://") else {
        return Err(format!("not an s3 table location: {table_location}"));
    };
    let Some((expected_bucket, expected_prefix)) = rest.split_once('/') else {
        return Err(format!("not an s3 table location: {table_location}"));
    };
    let expected_prefix = expected_prefix.trim_end_matches('/');
    if expected_bucket.is_empty() || expected_prefix.is_empty() {
        return Err(format!("not an s3 table location: {table_location}"));
    }
    if has_forbidden_chars(path) || has_parent_segment(path) {
        return Err(format!("invalid s3 path: {path}"));
    }
    let (bucket, key) = if let Some(rest) = path.strip_prefix("s3://") {
        let Some((bucket, key)) = rest.split_once('/') else {
            return Err(format!("not an s3 path: {path}"));
        };
        (bucket.to_string(), key.to_string())
    } else {
        (
            expected_bucket.to_string(),
            format!("{expected_prefix}/{path}"),
        )
    };
    if bucket.is_empty() || key.is_empty() {
        return Err(format!("not an s3 path: {path}"));
    }
    if bucket != expected_bucket || !key.starts_with(&format!("{expected_prefix}/")) {
        return Err(format!(
            "s3 path {path} is outside table location {table_location}"
        ));
    }
    Ok((bucket, key))
}

/// The table's location: `metadata.location`, or the directory two levels above
/// `metadata-location` when the metadata omits it.
fn table_location(metadata: &serde_json::Value, metadata_location: &str) -> String {
    if let Some(location) = metadata
        .get("location")
        .and_then(serde_json::Value::as_str)
        .filter(|location| !location.is_empty())
    {
        return location.trim_end_matches('/').to_string();
    }
    let trimmed = metadata_location.trim_end_matches('/');
    let without_file = trimmed.rsplit_once('/').map_or(trimmed, |(dir, _)| dir);
    let without_metadata_dir = without_file
        .rsplit_once('/')
        .map_or(without_file, |(dir, _)| dir);
    without_metadata_dir.to_string()
}

fn unwrap_avro(value: &AvroValue) -> &AvroValue {
    match value {
        AvroValue::Union(_, inner) => unwrap_avro(inner),
        other => other,
    }
}

fn avro_field<'a>(record: &'a AvroValue, name: &str) -> Option<&'a AvroValue> {
    let AvroValue::Record(fields) = unwrap_avro(record) else {
        return None;
    };
    fields
        .iter()
        .find(|(field, _)| field == name)
        .map(|(_, value)| unwrap_avro(value))
}

fn avro_i64(value: Option<&AvroValue>) -> Option<i64> {
    match value? {
        AvroValue::Int(value) => Some(i64::from(*value)),
        AvroValue::Long(value) => Some(*value),
        _ => None,
    }
}

fn avro_str(value: Option<&AvroValue>) -> Option<&str> {
    match value? {
        AvroValue::String(value) => Some(value.as_str()),
        _ => None,
    }
}

fn avro_partition_value(value: &AvroValue) -> serde_json::Value {
    match unwrap_avro(value) {
        AvroValue::Null => serde_json::Value::Null,
        AvroValue::Boolean(value) => json!(value.to_string()),
        AvroValue::Int(value) => json!(value.to_string()),
        AvroValue::Long(value) => json!(value.to_string()),
        AvroValue::Float(value) => json!(value.to_string()),
        AvroValue::Double(value) => json!(value.to_string()),
        AvroValue::String(value) => json!(value),
        _ => serde_json::Value::Null,
    }
}

fn partition_values_of(
    partition: Option<&AvroValue>,
) -> serde_json::Map<String, serde_json::Value> {
    let mut values = serde_json::Map::new();
    let Some(AvroValue::Record(fields)) = partition.map(unwrap_avro) else {
        return values;
    };
    for (name, value) in fields {
        values.insert(name.clone(), avro_partition_value(value));
    }
    values
}

fn read_avro_records(bytes: &[u8]) -> Result<Vec<AvroValue>, String> {
    let reader = apache_avro::Reader::new(std::io::Cursor::new(bytes))
        .map_err(|error| format!("the table's manifests could not be read: {error}"))?;
    let mut records = Vec::new();
    for record in reader {
        records.push(
            record.map_err(|error| format!("the table's manifests could not be read: {error}"))?,
        );
    }
    Ok(records)
}

/// Read the current snapshot's manifest list and every manifest it names, counting delete
/// files and collecting data files in manifest order.
async fn snapshot_files(
    state: &AppState,
    metadata: &serde_json::Value,
    metadata_location: &str,
) -> Result<Vec<SharedFile>, FilesError> {
    let location = table_location(metadata, metadata_location);
    let current_id = metadata
        .get("current-snapshot-id")
        .and_then(serde_json::Value::as_i64);
    let Some(snapshot) = metadata
        .get("snapshots")
        .and_then(serde_json::Value::as_array)
        .and_then(|snapshots| {
            snapshots.iter().find(|snapshot| {
                snapshot
                    .get("snapshot-id")
                    .and_then(serde_json::Value::as_i64)
                    == current_id
            })
        })
    else {
        return Ok(Vec::new());
    };
    let Some(manifest_list) = snapshot
        .get("manifest-list")
        .and_then(serde_json::Value::as_str)
        .filter(|path| !path.is_empty())
    else {
        return Ok(Vec::new());
    };
    let Some(store) = state.notebooks.as_ref() else {
        return Err(FilesError::Unavailable(
            "share storage is not configured".to_string(),
        ));
    };
    let read_error = |error: crate::notebooks::StoreError| {
        FilesError::Unavailable(format!(
            "the table's manifests could not be read: {error:?}"
        ))
    };
    let (bucket, key) = s3_parts(manifest_list, &location).map_err(FilesError::Unavailable)?;
    let bytes = store
        .get_bytes(&bucket, &key, MAX_MANIFEST_BYTES)
        .await
        .map_err(read_error)?;
    let manifests = read_avro_records(&bytes).map_err(FilesError::Unavailable)?;
    let mut files = Vec::new();
    let mut delete_files = 0usize;
    for manifest in &manifests {
        let Some(manifest_path) = avro_str(avro_field(manifest, "manifest_path")) else {
            return Err(FilesError::Unavailable(
                "a manifest list entry has no manifest_path".to_string(),
            ));
        };
        let (bucket, key) = s3_parts(manifest_path, &location).map_err(FilesError::Unavailable)?;
        let bytes = store
            .get_bytes(&bucket, &key, MAX_MANIFEST_BYTES)
            .await
            .map_err(read_error)?;
        let entries = read_avro_records(&bytes).map_err(FilesError::Unavailable)?;
        for entry in &entries {
            if avro_i64(avro_field(entry, "status")) == Some(2) {
                continue;
            }
            let Some(data_file) = avro_field(entry, "data_file") else {
                continue;
            };
            match avro_i64(avro_field(data_file, "content")).unwrap_or(0) {
                0 => {}
                1 | 2 => {
                    delete_files += 1;
                    continue;
                }
                other => {
                    return Err(FilesError::Unavailable(format!(
                        "unsupported Iceberg data_file content type: {other}"
                    )));
                }
            }
            let Some(path) = avro_str(avro_field(data_file, "file_path")) else {
                continue;
            };
            files.push(SharedFile {
                path: path.to_string(),
                size: avro_i64(avro_field(data_file, "file_size_in_bytes")).unwrap_or(0),
                record_count: avro_i64(avro_field(data_file, "record_count")).unwrap_or(0),
                partition_values: partition_values_of(avro_field(data_file, "partition")),
            });
        }
    }
    if delete_files > 0 {
        return Err(FilesError::DeleteFiles(delete_files));
    }
    Ok(files)
}

fn query_ndjson(meta: &serde_json::Value, version: i64, files: &[serde_json::Value]) -> String {
    let mut body = metadata_ndjson(meta, version);
    for action in files {
        body.push_str(&format!("{}\n", json!({ "file": action })));
    }
    body
}

/// `POST /api/delta-sharing/shares/{share}/schemas/{schema}/tables/{table}/query`: the
/// current snapshot's data files as presigned URLs, or a 409 when the table carries
/// Iceberg v2 delete files.
#[utoipa::path(
    post,
    operation_id = "delta_sharing_query",
    path = "/api/delta-sharing/shares/{share}/schemas/{schema}/tables/{table}/query",
    tag = "public",
    params(
        ("share" = String, Path, description = "Share name"),
        ("schema" = String, Path, description = "Schema name"),
        ("table" = String, Path, description = "Table name"),
    ),
    description = "Delta Sharing query: answer the current snapshot of one table as `application/x-ndjson`: a `protocol` line, a `metaData` line and one `{\"file\": …}` line per data file, each with a presigned GET URL. A table that carries Iceberg v2 delete files is refused with 409 `DELETE_FILES_UNSUPPORTED` before any URL is minted. Request-body hints are ignored. The caller sends the recipient's `stsh_` bearer token (`Authorization: Bearer <recipient token>`, never the platform token).",
    request_body(content = Option<Object>, description = "Optional Delta Sharing query hints (`predicateHints`, `limitHint`, `version`, …); ignored"),
    responses(
        (status = 200, description = "The protocol, metadata and data-file actions as newline-delimited JSON", body = String, content_type = "application/x-ndjson"),
        (status = 400, description = "The request could not be read", body = DeltaSharingError),
        (status = 401, description = "Missing or unknown recipient token", body = DeltaSharingError),
        (status = 403, description = "The recipient is expired, the caller's address is not allowed or the share is not granted to the recipient", body = DeltaSharingError),
        (status = 404, description = "No such share or table", body = DeltaSharingError),
        (status = 409, description = "The table has Iceberg v2 delete files and is refused", body = DeltaSharingError),
        (status = 502, description = "The cluster, catalog or object store did not answer", body = DeltaSharingError),
        (status = 503, description = "Nova has no cluster connection, state store or share storage", body = DeltaSharingError),
    )
)]
pub(crate) async fn query_table(
    State(state): State<Arc<AppState>>,
    Path((share, schema, table)): Path<(String, String, String)>,
    headers: HeaderMap,
) -> Response {
    let recipient = match recipient_from_request(&state, &headers).await {
        Ok(recipient) => recipient,
        Err(response) => return response,
    };
    let (metadata, metadata_location) =
        match loaded_table(&state, &recipient, &share, &schema, &table).await {
            Ok(loaded) => loaded,
            Err(response) => return response,
        };
    let version = table_version_of(&metadata);
    let files = match snapshot_files(&state, &metadata, &metadata_location).await {
        Ok(files) => files,
        Err(FilesError::DeleteFiles(count)) => {
            return protocol_error(
                StatusCode::CONFLICT,
                "DELETE_FILES_UNSUPPORTED",
                &format!("table {table} has Iceberg v2 delete files ({count}); refusing to share"),
            );
        }
        Err(FilesError::Unavailable(reason)) if reason == "share storage is not configured" => {
            return protocol_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "SERVICE_UNAVAILABLE",
                &reason,
            );
        }
        Err(FilesError::Unavailable(_)) => {
            return protocol_error(
                StatusCode::BAD_GATEWAY,
                "CATALOG_UNAVAILABLE",
                "the table's files could not be read",
            );
        }
    };
    let location = table_location(&metadata, &metadata_location);
    let mut actions = Vec::with_capacity(files.len());
    for file in &files {
        let Some(store) = state.notebooks.as_ref() else {
            return protocol_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "SERVICE_UNAVAILABLE",
                "share storage is not configured",
            );
        };
        let (bucket, key) = match s3_parts(&file.path, &location) {
            Ok(parts) => parts,
            Err(_) => {
                return protocol_error(
                    StatusCode::BAD_GATEWAY,
                    "CATALOG_UNAVAILABLE",
                    "the table's files could not be read",
                );
            }
        };
        let url = match store.presign_get(&bucket, &key, Duration::from_secs(900)) {
            Ok(url) => url,
            Err(_) => {
                return protocol_error(
                    StatusCode::BAD_GATEWAY,
                    "CATALOG_UNAVAILABLE",
                    "the table's files could not be read",
                );
            }
        };
        let stats = serde_json::to_string(&json!({
            "numRecords": file.record_count,
            "minValues": {},
            "maxValues": {},
            "nullCount": {},
        }))
        .unwrap_or_default();
        actions.push(json!({
            "url": url,
            "id": file.path,
            "partitionValues": file.partition_values,
            "size": file.size,
            "stats": stats,
        }));
    }
    let meta = match metadata_object(&metadata, &table) {
        Ok(meta) => meta,
        Err(_) => {
            return protocol_error(
                StatusCode::BAD_GATEWAY,
                "CATALOG_UNAVAILABLE",
                "the catalog returned unexpected metadata",
            );
        }
    };
    let body = query_ndjson(&meta, version, &actions);
    let mut response = (
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/x-ndjson"),
        )],
        body,
    )
        .into_response();
    let (name, value) = version_header(version);
    response.headers_mut().insert(name, value);
    response
}

fn delta_type_str(s: &str) -> Result<String, String> {
    let s = s.trim();
    let mapped = match s {
        "boolean" => "boolean",
        "int" => "integer",
        "long" => "long",
        "float" => "float",
        "double" => "double",
        "date" => "date",
        "time" | "timestamp" | "timestamptz" | "timestamp_ns" | "timestamptz_ns" => "timestamp",
        "string" | "uuid" => "string",
        "binary" => "binary",
        _ => {
            if let Some(rest) = s
                .strip_prefix("decimal(")
                .and_then(|rest| rest.strip_suffix(')'))
            {
                let (precision, scale) = rest
                    .split_once(',')
                    .ok_or_else(|| format!("malformed decimal type: {s}"))?;
                let precision: u32 = precision
                    .trim()
                    .parse()
                    .map_err(|_| format!("malformed decimal precision: {s}"))?;
                let scale: u32 = scale
                    .trim()
                    .parse()
                    .map_err(|_| format!("malformed decimal scale: {s}"))?;
                return Ok(format!("decimal({precision},{scale})"));
            }
            if let Some(rest) = s
                .strip_prefix("fixed[")
                .and_then(|rest| rest.strip_suffix(']'))
            {
                rest.trim()
                    .parse::<u64>()
                    .map_err(|_| format!("malformed fixed type: {s}"))?;
                return Ok("binary".to_string());
            }
            return Err(format!("unsupported iceberg type: {s}"));
        }
    };
    Ok(mapped.to_string())
}

fn delta_type(iceberg_type: &serde_json::Value) -> Result<String, String> {
    match iceberg_type {
        serde_json::Value::String(s) => delta_type_str(s),
        serde_json::Value::Object(map) => {
            let kind = map
                .get("type")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| format!("unsupported iceberg type: {iceberg_type}"))?;
            match kind {
                "list" => {
                    let element = map
                        .get("element")
                        .ok_or_else(|| "list type has no element".to_string())?;
                    Ok(format!("array<{}>", delta_type(element)?))
                }
                "map" => {
                    let key = map
                        .get("key")
                        .ok_or_else(|| "map type has no key".to_string())?;
                    let value = map
                        .get("value")
                        .ok_or_else(|| "map type has no value".to_string())?;
                    Ok(format!("map<{},{}>", delta_type(key)?, delta_type(value)?))
                }
                "struct" => {
                    let fields = map
                        .get("fields")
                        .and_then(serde_json::Value::as_array)
                        .ok_or_else(|| "struct type has no fields".to_string())?;
                    let mut rendered = Vec::with_capacity(fields.len());
                    for field in fields {
                        let name = field
                            .get("name")
                            .and_then(serde_json::Value::as_str)
                            .ok_or_else(|| "struct field has no name".to_string())?;
                        let field_type = field
                            .get("type")
                            .ok_or_else(|| "struct field has no type".to_string())?;
                        rendered.push(format!("{name}: {}", delta_type(field_type)?));
                    }
                    Ok(format!("struct<{}>", rendered.join(", ")))
                }
                "decimal" => {
                    let precision = map
                        .get("precision")
                        .and_then(serde_json::Value::as_u64)
                        .ok_or_else(|| "decimal type has no precision".to_string())?;
                    let scale = map
                        .get("scale")
                        .and_then(serde_json::Value::as_u64)
                        .unwrap_or(0);
                    Ok(format!("decimal({precision},{scale})"))
                }
                "fixed" => {
                    map.get("length")
                        .and_then(serde_json::Value::as_u64)
                        .ok_or_else(|| "fixed type has no length".to_string())?;
                    Ok("binary".to_string())
                }
                other => delta_type_str(other),
            }
        }
        _ => Err(format!("unsupported iceberg type: {iceberg_type}")),
    }
}

fn delta_schema_string(metadata: &serde_json::Value) -> Result<String, String> {
    let schemas = metadata
        .get("schemas")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| "metadata has no schemas".to_string())?;
    let current_id = metadata
        .get("current-schema-id")
        .and_then(serde_json::Value::as_i64);
    let schema = match current_id {
        Some(id) => schemas
            .iter()
            .find(|schema| schema.get("schema-id").and_then(serde_json::Value::as_i64) == Some(id)),
        None => schemas.first(),
    }
    .ok_or_else(|| "metadata has no current schema".to_string())?;
    let fields = schema
        .get("fields")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| "schema has no fields".to_string())?;
    let mut rendered = Vec::with_capacity(fields.len());
    for field in fields {
        let name = field
            .get("name")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| "field has no name".to_string())?;
        let field_type = field
            .get("type")
            .ok_or_else(|| "field has no type".to_string())?;
        let nullable = !field
            .get("required")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
        rendered.push(json!({
            "name": name,
            "type": delta_type(field_type)?,
            "nullable": nullable,
            "metadata": {},
        }));
    }
    serde_json::to_string(&json!({ "type": "struct", "fields": rendered }))
        .map_err(|e| e.to_string())
}

fn partition_columns(metadata: &serde_json::Value) -> Vec<String> {
    let Some(default_spec_id) = metadata
        .get("default-spec-id")
        .and_then(serde_json::Value::as_i64)
    else {
        return Vec::new();
    };
    let Some(specs) = metadata
        .get("partition-specs")
        .and_then(serde_json::Value::as_array)
    else {
        return Vec::new();
    };
    let Some(spec) = specs.iter().find(|spec| {
        spec.get("spec-id").and_then(serde_json::Value::as_i64) == Some(default_spec_id)
    }) else {
        return Vec::new();
    };
    spec.get("fields")
        .and_then(serde_json::Value::as_array)
        .map(|fields| {
            fields
                .iter()
                .filter_map(|field| {
                    field
                        .get("name")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string)
                })
                .collect()
        })
        .unwrap_or_default()
}

fn table_version_of(metadata: &serde_json::Value) -> i64 {
    metadata
        .get("snapshots")
        .and_then(serde_json::Value::as_array)
        .map(|snapshots| snapshots.len() as i64)
        .unwrap_or(0)
}

fn metadata_object(
    metadata: &serde_json::Value,
    table_name: &str,
) -> Result<serde_json::Value, String> {
    let id = metadata
        .get("table-uuid")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "metadata has no table-uuid".to_string())?;
    Ok(json!({
        "id": id,
        "name": table_name,
        "description": "",
        "format": {"provider": "parquet", "options": {}},
        "schemaString": delta_schema_string(metadata)?,
        "partitionColumns": partition_columns(metadata),
        "configuration": {},
        "version": table_version_of(metadata),
    }))
}

fn metadata_ndjson(meta: &serde_json::Value, version: i64) -> String {
    let mut meta = meta.clone();
    if let Some(object) = meta.as_object_mut() {
        object.insert("version".to_string(), json!(version));
    }
    let protocol = json!({ "protocol": { "minReaderVersion": 1 } });
    let metadata = json!({ "metaData": meta });
    format!("{protocol}\n{metadata}\n")
}

fn audit_share_read(share: &str, recipient: &str) {
    tracing::info!(
        target: "audit",
        action = "share_read",
        share = %share,
        recipient = %recipient,
        "share read"
    );
}

fn audit_token_issued(recipient: &str, who: &Identity) {
    tracing::info!(
        target: "audit",
        action = "share_token_issued",
        recipient = %recipient,
        actor = %who.display_name,
        sub = %who.sub,
        "share token issued"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::HashMap;
    use std::sync::Mutex;

    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use serde_json::Value;
    use tower::ServiceExt;

    #[test]
    fn new_token_has_prefix_length_and_varies() {
        let first = new_token().expect("a token");
        let second = new_token().expect("a token");
        assert!(first.starts_with("stsh_"));
        assert_eq!(first.len(), "stsh_".len() + 43);
        assert_ne!(first, second);
    }

    #[test]
    fn token_profile_pins_the_delta_sharing_profile_keys_and_values() {
        let recipient: Recipient =
            serde_json::from_value(recipient_object("partner", "2999-01-01T00:00:00Z", vec![]))
                .expect("a Recipient");
        let profile = token_profile(
            &recipient,
            "https://nova.example.com/api/delta-sharing",
            "stsh_example",
        );
        assert_eq!(
            profile,
            json!({
                "recipient": "partner",
                "endpoint": "https://nova.example.com/api/delta-sharing",
                "bearerToken": "stsh_example",
                "expiresAt": "2999-01-01T00:00:00Z",
                "shareCredentialsVersion": 1,
                "expirationTime": "2999-01-01T00:00:00Z",
            })
        );
        assert_eq!(profile["shareCredentialsVersion"], 1);
        assert_eq!(profile["expirationTime"], profile["expiresAt"]);
    }

    #[test]
    fn digest_hex_is_the_known_sha256_of_abc() {
        assert_eq!(
            digest_hex("abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn bearer_token_accepts_any_scheme_case_and_rejects_empty_tokens() {
        let mut headers = HeaderMap::new();
        for value in ["Bearer stsh_x", "bearer stsh_x", "BEARER  stsh_x "] {
            headers.insert(header::AUTHORIZATION, HeaderValue::from_str(value).unwrap());
            assert_eq!(bearer_token(&headers), Some("stsh_x"), "{value}");
        }
        for value in ["Basic abc", "Bearer ", "Bearer", "bearer"] {
            headers.insert(header::AUTHORIZATION, HeaderValue::from_str(value).unwrap());
            assert_eq!(bearer_token(&headers), None, "{value}");
        }
    }

    #[test]
    fn token_shape_accepts_only_the_generated_form() {
        assert!(token_shape_ok(&new_token().expect("a token")));
        assert!(!token_shape_ok("stsh_unknown"));
        assert!(!token_shape_ok("Bearer token"));
        assert!(!token_shape_ok(&format!("stsh_{}", "a".repeat(44))));
        assert!(!token_shape_ok(&format!("stsh_{}", "!".repeat(43))));
    }

    #[test]
    fn endpoint_prefers_the_config_and_falls_back_to_the_environment() {
        assert_eq!(
            endpoint_from(
                Some("https://nova.example.com/"),
                Some("https://other.example")
            ),
            Some("https://nova.example.com/api/delta-sharing".into())
        );
        assert_eq!(
            endpoint_from(None, Some(" https://nova.example.com/ ")),
            Some("https://nova.example.com/api/delta-sharing".into())
        );
        assert_eq!(endpoint_from(None, None), None);
        assert_eq!(endpoint_from(Some("  "), None), None);
        assert_eq!(endpoint_from(None, Some("not-a-url")), None);
        assert_eq!(endpoint_from(Some("ftp://nova.example.com"), None), None);
        assert_eq!(
            endpoint_from(None, Some("https://nova.example.com/base?x=1")),
            None
        );
        assert_eq!(
            endpoint_from(None, Some("https://user:pw@nova.example.com")),
            None
        );
        assert_eq!(
            endpoint_from(None, Some("https://nova.example.com/#frag")),
            None
        );
        assert_eq!(
            endpoint_from(None, Some("https://NOVA.example.com:443")),
            Some("https://nova.example.com/api/delta-sharing".into())
        );
    }

    #[test]
    fn recipient_uid_must_be_non_empty_and_match() {
        assert!(recipient_uid_matches("uid-a", Some("uid-a")));
        assert!(!recipient_uid_matches("", Some("")));
        assert!(!recipient_uid_matches("", Some("uid-a")));
        assert!(!recipient_uid_matches("uid-a", Some("uid-b")));
        assert!(!recipient_uid_matches("uid-a", Some("")));
        assert!(!recipient_uid_matches("uid-a", None));
    }

    #[test]
    fn recipient_name_ok_matches_the_resource_rule() {
        assert!(recipient_name_ok("partner"));
        assert!(recipient_name_ok("partner-1"));
        assert!(recipient_name_ok("a"));
        assert!(!recipient_name_ok(""));
        assert!(!recipient_name_ok("-partner"));
        assert!(!recipient_name_ok("partner-"));
        assert!(!recipient_name_ok("Partner"));
        assert!(!recipient_name_ok("part_ner"));
        assert!(!recipient_name_ok(&"a".repeat(64)));
    }

    #[test]
    fn ip_matches_exact_v4() {
        assert!(ip_matches("192.0.2.10", "192.0.2.10".parse().unwrap()));
        assert!(!ip_matches("192.0.2.10", "192.0.2.11".parse().unwrap()));
    }

    #[test]
    fn ip_matches_cidr_v4() {
        assert!(ip_matches("10.0.0.0/8", "10.1.2.3".parse().unwrap()));
        assert!(ip_matches("192.0.2.0/24", "192.0.2.200".parse().unwrap()));
        assert!(!ip_matches("192.0.2.0/24", "192.0.3.1".parse().unwrap()));
        assert!(ip_matches("0.0.0.0/0", "203.0.113.9".parse().unwrap()));
        assert!(ip_matches("192.0.2.1/32", "192.0.2.1".parse().unwrap()));
        assert!(!ip_matches("192.0.2.1/32", "192.0.2.2".parse().unwrap()));
    }

    #[test]
    fn ip_matches_v6_and_cidr() {
        assert!(ip_matches("2001:db8::1", "2001:db8::1".parse().unwrap()));
        assert!(ip_matches(
            "2001:db8::/32",
            "2001:db8:1::5".parse().unwrap()
        ));
        assert!(!ip_matches("2001:db8::/32", "2001:db9::1".parse().unwrap()));
        assert!(!ip_matches("2001:db8::/32", "192.0.2.1".parse().unwrap()));
        assert!(ip_matches("::/0", "2001:db8::1".parse().unwrap()));
    }

    #[test]
    fn ip_matches_refuses_too_large_prefixes() {
        assert!(!ip_matches("10.0.0.0/33", "10.0.0.1".parse().unwrap()));
        assert!(!ip_matches(
            "2001:db8::/129",
            "2001:db8::1".parse().unwrap()
        ));
        assert!(!ip_matches("10.0.0.0/-1", "10.0.0.1".parse().unwrap()));
        assert!(!ip_matches("not-an-ip", "10.0.0.1".parse().unwrap()));
    }

    #[test]
    fn ip_allowed_exact_v4() {
        let spec = RecipientSpec {
            display_name: None,
            owner_group: "analytics".into(),
            expires_at: "2999-01-01T00:00:00Z".into(),
            allowed_ips: vec!["192.0.2.10".into()],
        };
        assert!(ip_allowed(&spec, Some("192.0.2.10")));
        assert!(!ip_allowed(&spec, Some("192.0.2.11")));
    }

    #[test]
    fn ip_allowed_cidr_v4_and_v6() {
        let spec = RecipientSpec {
            display_name: None,
            owner_group: "analytics".into(),
            expires_at: "2999-01-01T00:00:00Z".into(),
            allowed_ips: vec!["10.0.0.0/8".into(), "2001:db8::/32".into()],
        };
        assert!(ip_allowed(&spec, Some("10.9.8.7")));
        assert!(ip_allowed(&spec, Some("2001:db8:1::5")));
        assert!(!ip_allowed(&spec, Some("198.51.100.1")));
    }

    #[test]
    fn ip_allowed_ignores_an_earlier_forwarded_for_entry() {
        let spec = RecipientSpec {
            display_name: None,
            owner_group: "analytics".into(),
            expires_at: "2999-01-01T00:00:00Z".into(),
            allowed_ips: vec!["192.0.2.10".into()],
        };
        assert!(ip_allowed(&spec, Some("198.51.100.7, 192.0.2.10")));
        assert!(!ip_allowed(&spec, Some("192.0.2.10, 198.51.100.7")));
    }

    #[test]
    fn ip_allowed_refuses_without_a_header_and_allows_an_empty_list() {
        let restricted = RecipientSpec {
            display_name: None,
            owner_group: "analytics".into(),
            expires_at: "2999-01-01T00:00:00Z".into(),
            allowed_ips: vec!["192.0.2.10".into()],
        };
        assert!(!ip_allowed(&restricted, None));
        assert!(!ip_allowed(&restricted, Some("not-an-ip")));
        let open = RecipientSpec {
            display_name: None,
            owner_group: "analytics".into(),
            expires_at: "2999-01-01T00:00:00Z".into(),
            allowed_ips: Vec::new(),
        };
        assert!(ip_allowed(&open, None));
    }

    #[test]
    fn parse_table_splits_exactly_three_parts() {
        assert_eq!(
            parse_table("finance.orders.raw"),
            Some(("finance.orders".to_string(), "raw"))
        );
        assert_eq!(parse_table("finance.orders"), None);
        assert_eq!(parse_table("finance..raw"), None);
        assert_eq!(parse_table("a.b.c.d"), None);
    }

    fn load_table_metadata() -> Value {
        json!({
            "table-uuid": "5f8a1c2e-1b2d-4c3a-9f6e-2a7b8c9d0e1f",
            "location": "s3://warehouse/finance/orders/raw",
            "current-schema-id": 0,
            "schemas": [{
                "type": "struct",
                "schema-id": 0,
                "fields": [
                    {"id": 1, "name": "id", "required": false, "type": "long"},
                    {"id": 2, "name": "note", "required": true, "type": "string"}
                ]
            }],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "current-snapshot-id": 1,
            "snapshots": [{
                "snapshot-id": 1,
                "timestamp-ms": 1,
                "manifest-list": "s3://warehouse/finance/orders/raw/metadata/snap-1.avro"
            }]
        })
    }

    #[test]
    fn delta_schema_string_renders_fields_in_schema_order() {
        let metadata = load_table_metadata();
        let rendered = delta_schema_string(&metadata).expect("a schema string");
        let parsed: Value = serde_json::from_str(&rendered).expect("valid JSON");
        assert_eq!(
            parsed,
            json!({
                "type": "struct",
                "fields": [
                    {"metadata": {}, "name": "id", "nullable": true, "type": "long"},
                    {"metadata": {}, "name": "note", "nullable": false, "type": "string"}
                ]
            })
        );
    }

    #[test]
    fn delta_schema_string_falls_back_to_the_first_schema_without_a_current_id() {
        let mut metadata = load_table_metadata();
        metadata
            .as_object_mut()
            .unwrap()
            .remove("current-schema-id");
        let rendered = delta_schema_string(&metadata).expect("a schema string");
        let parsed: Value = serde_json::from_str(&rendered).expect("valid JSON");
        assert_eq!(parsed["fields"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn partition_columns_follow_the_default_partition_spec() {
        assert_eq!(
            partition_columns(&load_table_metadata()),
            Vec::<String>::new()
        );
        let mut metadata = load_table_metadata();
        metadata["partition-specs"][0]["fields"] =
            json!([{"source-id": 1, "field-id": 1000, "name": "dt", "transform": "day"}]);
        assert_eq!(partition_columns(&metadata), vec!["dt".to_string()]);
    }

    #[test]
    fn table_version_of_counts_snapshots() {
        assert_eq!(table_version_of(&load_table_metadata()), 1);
        let mut metadata = load_table_metadata();
        metadata["snapshots"] = json!([]);
        assert_eq!(table_version_of(&metadata), 0);
    }

    #[test]
    fn metadata_ndjson_is_two_lines_ending_in_a_newline() {
        let metadata = load_table_metadata();
        let meta = metadata_object(&metadata, "raw").expect("metadata");
        let text = metadata_ndjson(&meta, 1);
        assert!(text.ends_with('\n'));
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 2);
        let protocol: Value = serde_json::from_str(lines[0]).expect("protocol JSON");
        assert_eq!(protocol, json!({"protocol": {"minReaderVersion": 1}}));
        let metadata_line: Value = serde_json::from_str(lines[1]).expect("metaData JSON");
        let meta_data = metadata_line["metaData"]
            .as_object()
            .expect("metaData object");
        assert_eq!(meta_data["id"], "5f8a1c2e-1b2d-4c3a-9f6e-2a7b8c9d0e1f");
        assert_eq!(meta_data["name"], "raw");
        assert_eq!(meta_data["description"], "");
        assert_eq!(
            meta_data["format"],
            json!({"provider": "parquet", "options": {}})
        );
        assert!(meta_data["schemaString"].is_string());
        assert_eq!(meta_data["partitionColumns"], json!([]));
        assert_eq!(meta_data["configuration"], json!({}));
        assert_eq!(meta_data["version"], 1);
        assert!(meta_data.get("size").is_none());
        assert!(meta_data.get("numFiles").is_none());
    }

    #[test]
    fn delta_type_maps_iceberg_primitives() {
        let cases = [
            (json!("boolean"), "boolean"),
            (json!("int"), "integer"),
            (json!("long"), "long"),
            (json!("float"), "float"),
            (json!("double"), "double"),
            (json!("date"), "date"),
            (json!("time"), "timestamp"),
            (json!("timestamp"), "timestamp"),
            (json!("timestamptz"), "timestamp"),
            (json!("timestamp_ns"), "timestamp"),
            (json!("timestamptz_ns"), "timestamp"),
            (json!("string"), "string"),
            (json!("uuid"), "string"),
            (json!("binary"), "binary"),
            (json!("fixed[16]"), "binary"),
            (json!("decimal(9, 2)"), "decimal(9,2)"),
            (json!("decimal(9,2)"), "decimal(9,2)"),
            (json!({"type": "fixed", "length": 16}), "binary"),
            (
                json!({"type": "decimal", "precision": 9, "scale": 2}),
                "decimal(9,2)",
            ),
        ];
        for (input, expected) in cases {
            assert_eq!(
                delta_type(&input).expect("a delta type"),
                expected,
                "{input}"
            );
        }
    }

    #[test]
    fn delta_type_maps_nested_lists_maps_and_structs() {
        assert_eq!(
            delta_type(&json!({"type": "list", "element": {"type": "long"}})).unwrap(),
            "array<long>"
        );
        assert_eq!(
            delta_type(&json!({
                "type": "map",
                "key": "string",
                "value": {"type": "list", "element": "int"}
            }))
            .unwrap(),
            "map<string,array<integer>>"
        );
        assert_eq!(
            delta_type(&json!({
                "type": "struct",
                "fields": [
                    {"id": 1, "name": "a", "required": true, "type": "long"},
                    {"id": 2, "name": "b", "required": false, "type": "string"}
                ]
            }))
            .unwrap(),
            "struct<a: long, b: string>"
        );
        assert!(delta_type(&json!("not-a-type")).is_err());
    }

    // --- fake API server for the router tests -------------------------------------------

    struct FakeData {
        shares: Vec<Value>,
        recipients: HashMap<String, Value>,
    }

    type Shared = Arc<Mutex<FakeData>>;

    async fn fake_shares(State(state): State<Shared>) -> Json<Value> {
        let state = state.lock().unwrap();
        Json(json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "ShareList",
            "metadata": { "resourceVersion": "1" },
            "items": state.shares.clone()
        }))
    }

    async fn fake_recipients(State(state): State<Shared>) -> Json<Value> {
        let state = state.lock().unwrap();
        let items: Vec<Value> = state.recipients.values().cloned().collect();
        Json(json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "RecipientList",
            "metadata": { "resourceVersion": "1" },
            "items": items
        }))
    }

    async fn fake_recipient(
        State(state): State<Shared>,
        Path((_namespace, name)): Path<(String, String)>,
    ) -> Response {
        let state = state.lock().unwrap();
        match state.recipients.get(&name) {
            Some(value) => Json(value.clone()).into_response(),
            None => (
                StatusCode::NOT_FOUND,
                Json(json!({
                    "apiVersion": "v1",
                    "kind": "Status",
                    "status": "Failure",
                    "reason": "NotFound",
                    "code": 404,
                    "message": "not found"
                })),
            )
                .into_response(),
        }
    }

    async fn start_fake(shares: Vec<Value>, recipients: Vec<Value>) -> kube::Client {
        let recipients = recipients
            .into_iter()
            .filter_map(|value| {
                let name = value["metadata"]["name"].as_str()?.to_string();
                Some((name, value))
            })
            .collect();
        let shared: Shared = Arc::new(Mutex::new(FakeData { shares, recipients }));
        let app = Router::new()
            .route(
                "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/shares",
                get(fake_shares),
            )
            .route(
                "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/recipients",
                get(fake_recipients),
            )
            .route(
                "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/recipients/{name}",
                get(fake_recipient),
            )
            .with_state(shared);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let url = format!("http://{addr}").parse().unwrap();
        kube::Client::try_from(kube::Config::new(url)).expect("a client for the fake API")
    }

    fn recipient_uid(name: &str) -> String {
        format!("uid-{name}")
    }

    fn recipient_object(name: &str, expires_at: &str, allowed_ips: Vec<&str>) -> Value {
        json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Recipient",
            "metadata": { "name": name, "namespace": "stardelt", "uid": recipient_uid(name) },
            "spec": {
                "ownerGroup": "analytics",
                "expiresAt": expires_at,
                "allowedIps": allowed_ips
            }
        })
    }

    fn share_object(name: &str, tables: Vec<&str>, recipients: Vec<&str>) -> Value {
        json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Share",
            "metadata": { "name": name, "namespace": "stardelt" },
            "spec": {
                "ownerGroup": "analytics",
                "tables": tables,
                "recipients": recipients
            }
        })
    }

    async fn insert_token_row(pool: &sqlx::PgPool, recipient: &str, token: &str) {
        insert_token_row_with_uid(pool, recipient, &recipient_uid(recipient), token).await;
    }

    async fn insert_token_row_with_uid(
        pool: &sqlx::PgPool,
        recipient: &str,
        recipient_uid: &str,
        token: &str,
    ) {
        sqlx::query(
            "INSERT INTO share_recipient_token (recipient, recipient_uid, token_sha256, issued_by) \
             VALUES ($1, $2, $3, $4)",
        )
        .bind(recipient)
        .bind(recipient_uid)
        .bind(digest_hex(token))
        .bind("test")
        .execute(pool)
        .await
        .expect("insert the token row");
    }

    async fn get_json(
        state: Arc<AppState>,
        uri: &str,
        token: Option<&str>,
        forwarded_for: Option<&str>,
    ) -> (StatusCode, Value, axum::http::HeaderMap) {
        let app = public_router().with_state(state);
        let mut builder = Request::builder().method("GET").uri(uri);
        if let Some(token) = token {
            builder = builder.header("authorization", format!("Bearer {token}"));
        }
        if let Some(forwarded_for) = forwarded_for {
            builder = builder.header("x-forwarded-for", forwarded_for);
        }
        let response = app
            .oneshot(builder.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, value, headers)
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn protocol_routes_authenticate_and_answer_discovery_calls() {
        let pool = crate::db::test_support::migrated_pool().await;
        let partner_token = new_token().expect("a token");
        let lonely_token = new_token().expect("a token");
        let expired_token = new_token().expect("a token");
        let restricted_token = new_token().expect("a token");
        let deleted_token = new_token().expect("a token");
        let bad_date_token = new_token().expect("a token");
        let unknown_token = new_token().expect("a token");
        insert_token_row(&pool, "partner", &partner_token).await;
        insert_token_row(&pool, "lonely", &lonely_token).await;
        insert_token_row(&pool, "expired", &expired_token).await;
        insert_token_row(&pool, "restricted", &restricted_token).await;
        insert_token_row(&pool, "deleted", &deleted_token).await;
        insert_token_row(&pool, "bad-date", &bad_date_token).await;

        let client = start_fake(
            vec![
                share_object(
                    "sales",
                    vec![
                        "finance.orders.raw",
                        "finance.orders.clean",
                        "finance.customers.list",
                    ],
                    vec!["partner", "restricted"],
                ),
                share_object("secret", vec!["finance.hidden.t"], vec!["someone-else"]),
            ],
            vec![
                recipient_object("partner", "2999-01-01T00:00:00Z", vec![]),
                recipient_object("lonely", "2999-01-01T00:00:00Z", vec![]),
                recipient_object("expired", "2020-01-01T00:00:00Z", vec![]),
                recipient_object("restricted", "2999-01-01T00:00:00Z", vec!["192.0.2.10"]),
                recipient_object("bad-date", "not-a-date", vec![]),
            ],
        )
        .await;
        let mut state = crate::router_tests::test_state_with_kube(client.clone());
        Arc::get_mut(&mut state).expect("a fresh state").db = Some(pool);
        let state_without_db = crate::router_tests::test_state_with_kube(client);

        let (status, body, headers) =
            get_json(Arc::clone(&state), "/delta-sharing/shares", None, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
        assert_eq!(body["errorCode"], "UNAUTHORIZED", "{body}");
        assert_eq!(
            headers
                .get("www-authenticate")
                .and_then(|v| v.to_str().ok()),
            Some("Bearer")
        );

        let (status, body, headers) = get_json(
            Arc::clone(&state),
            "/delta-sharing/shares",
            Some(&partner_token),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body, json!({ "items": [{ "name": "sales" }] }));
        assert_eq!(
            headers.get("cache-control").and_then(|v| v.to_str().ok()),
            Some("no-store")
        );

        let (status, body, _) = get_json(
            Arc::clone(&state),
            "/delta-sharing/shares",
            Some(&lonely_token),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body, json!({ "items": [] }));

        let (status, body, _) = get_json(
            Arc::clone(&state),
            "/delta-sharing/shares/sales/schemas",
            Some(&partner_token),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            body,
            json!({ "items": [
                { "name": "finance.customers", "share": "sales" },
                { "name": "finance.orders", "share": "sales" }
            ] })
        );

        let (status, body, _) = get_json(
            Arc::clone(&state),
            "/delta-sharing/shares/sales/schemas/finance.orders/tables",
            Some(&partner_token),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            body,
            json!({ "items": [
                { "name": "clean", "share": "sales", "schema": "finance.orders" },
                { "name": "raw", "share": "sales", "schema": "finance.orders" }
            ] })
        );

        let (status, body, _) = get_json(
            Arc::clone(&state),
            "/delta-sharing/shares/secret/schemas",
            Some(&partner_token),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert_eq!(body["errorCode"], "SHARE_NOT_FOUND", "{body}");

        let (status, body, _) = get_json(
            Arc::clone(&state),
            "/delta-sharing/shares/sales/schemas/finance.nope/tables",
            Some(&partner_token),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert_eq!(body["errorCode"], "SCHEMA_NOT_FOUND", "{body}");

        let (status, body, _) = get_json(
            Arc::clone(&state),
            "/delta-sharing/shares",
            Some(&expired_token),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert_eq!(body["errorCode"], "RECIPIENT_EXPIRED", "{body}");

        let (status, body, _) = get_json(
            Arc::clone(&state),
            "/delta-sharing/shares",
            Some(&bad_date_token),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert_eq!(body["errorCode"], "RECIPIENT_EXPIRED", "{body}");

        let (status, body, _) = get_json(
            Arc::clone(&state),
            "/delta-sharing/shares",
            Some(&unknown_token),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
        assert_eq!(body["errorCode"], "UNAUTHORIZED", "{body}");

        let (status, body, _) = get_json(
            Arc::clone(&state),
            "/delta-sharing/shares",
            Some("stsh_short"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
        assert_eq!(body["errorCode"], "UNAUTHORIZED", "{body}");

        let (status, body, _) = get_json(
            Arc::clone(&state),
            "/delta-sharing/shares",
            Some(&deleted_token),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
        assert_eq!(body["errorCode"], "UNAUTHORIZED", "{body}");

        let (status, body, headers) = get_json(
            state_without_db,
            "/delta-sharing/shares",
            Some(&partner_token),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["errorCode"], "SERVICE_UNAVAILABLE", "{body}");
        assert_eq!(
            headers.get("cache-control").and_then(|v| v.to_str().ok()),
            Some("no-store")
        );

        let (status, body, _) = get_json(
            Arc::clone(&state),
            "/delta-sharing/shares",
            Some(&restricted_token),
            Some("192.0.2.10"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body, json!({ "items": [{ "name": "sales" }] }));

        let (status, body, _) = get_json(
            Arc::clone(&state),
            "/delta-sharing/shares",
            Some(&restricted_token),
            Some("198.51.100.7"),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert_eq!(body["errorCode"], "IP_NOT_ALLOWED", "{body}");

        let (status, body, _) = get_json(
            Arc::clone(&state),
            "/delta-sharing/shares",
            Some(&restricted_token),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert_eq!(body["errorCode"], "IP_NOT_ALLOWED", "{body}");

        let (status, body, _) = get_json(
            Arc::clone(&state),
            "/delta-sharing/shares",
            Some(&restricted_token),
            Some("192.0.2.10, 198.51.100.7"),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert_eq!(body["errorCode"], "IP_NOT_ALLOWED", "{body}");
    }

    async fn start_fake_lakekeeper(metadata: Value) -> String {
        let app = Router::new()
            .route(
                "/management/v1/warehouse",
                get(|| async {
                    Json(json!({
                        "warehouses": [{"id": "wid-finance", "name": "finance"}]
                    }))
                }),
            )
            .route(
                "/catalog/v1/wid-finance/namespaces/orders/tables/raw",
                get(move || {
                    let metadata = metadata.clone();
                    async move {
                        Json(json!({
                            "metadata-location": "s3://warehouse/finance/orders/raw/metadata/v1",
                            "metadata": metadata,
                            "config": {}
                        }))
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    async fn get_raw(
        state: Arc<AppState>,
        uri: &str,
        token: Option<&str>,
    ) -> (StatusCode, Vec<u8>, axum::http::HeaderMap) {
        let app = public_router().with_state(state);
        let mut builder = Request::builder().method("GET").uri(uri);
        if let Some(token) = token {
            builder = builder.header("authorization", format!("Bearer {token}"));
        }
        let response = app
            .oneshot(builder.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, bytes.to_vec(), headers)
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn table_version_and_metadata_routes_guard_access_and_serve_metadata() {
        let pool = crate::db::test_support::migrated_pool().await;
        let partner_token = new_token().expect("a token");
        insert_token_row(&pool, "partner", &partner_token).await;
        let lakekeeper_url = start_fake_lakekeeper(load_table_metadata()).await;
        let client = start_fake(
            vec![
                share_object("sales", vec!["finance.orders.raw"], vec!["partner"]),
                share_object("secret", vec!["finance.hidden.t"], vec!["someone-else"]),
            ],
            vec![recipient_object("partner", "2999-01-01T00:00:00Z", vec![])],
        )
        .await;
        let mut state = crate::router_tests::test_state_with_kube(client);
        {
            let s = Arc::get_mut(&mut state).expect("a fresh state");
            s.db = Some(pool);
            s.lakekeeper_url = lakekeeper_url;
        }

        let (status, bytes, _) = get_raw(
            Arc::clone(&state),
            "/delta-sharing/shares/sales/schemas/finance.orders/tables/raw/version",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let body: Value = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(body["errorCode"], "UNAUTHORIZED", "{body}");

        let (status, bytes, headers) = get_raw(
            Arc::clone(&state),
            "/delta-sharing/shares/sales/schemas/finance.orders/tables/raw/version",
            Some(&partner_token),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&bytes)
        );
        assert!(bytes.is_empty());
        assert_eq!(
            headers
                .get("delta-table-version")
                .and_then(|v| v.to_str().ok()),
            Some("1")
        );
        assert_eq!(
            headers.get("cache-control").and_then(|v| v.to_str().ok()),
            Some("no-store")
        );

        let (status, bytes, headers) = get_raw(
            Arc::clone(&state),
            "/delta-sharing/shares/sales/schemas/finance.orders/tables/raw/metadata",
            Some(&partner_token),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&bytes)
        );
        assert_eq!(
            headers.get("content-type").and_then(|v| v.to_str().ok()),
            Some("application/x-ndjson")
        );
        assert_eq!(
            headers
                .get("delta-table-version")
                .and_then(|v| v.to_str().ok()),
            Some("1")
        );
        let text = String::from_utf8(bytes.clone()).expect("utf-8");
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 2, "{text}");
        let protocol: Value = serde_json::from_str(lines[0]).expect("protocol JSON");
        assert_eq!(protocol, json!({"protocol": {"minReaderVersion": 1}}));
        let metadata_line: Value = serde_json::from_str(lines[1]).expect("metaData JSON");
        let meta_data = metadata_line["metaData"]
            .as_object()
            .expect("metaData object");
        let expected_schema: Value =
            serde_json::from_str(meta_data["schemaString"].as_str().expect("schemaString"))
                .expect("schemaString JSON");
        assert_eq!(
            expected_schema,
            json!({
                "type": "struct",
                "fields": [
                    {"metadata": {}, "name": "id", "nullable": true, "type": "long"},
                    {"metadata": {}, "name": "note", "nullable": false, "type": "string"}
                ]
            })
        );
        assert!(meta_data.get("size").is_none());
        assert!(meta_data.get("numFiles").is_none());

        let (status, bytes, _) = get_raw(
            Arc::clone(&state),
            "/delta-sharing/shares/sales/schemas/finance.orders/tables/missing/version",
            Some(&partner_token),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let body: Value = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(body["errorCode"], "TABLE_NOT_FOUND", "{body}");

        let (status, bytes, _) = get_raw(
            Arc::clone(&state),
            "/delta-sharing/shares/secret/schemas/finance.hidden/tables/t/metadata",
            Some(&partner_token),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        let body: Value = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(body["errorCode"], "FORBIDDEN", "{body}");
    }

    fn auth_with_public_url(public_url: &str) -> Arc<crate::auth::AuthState> {
        crate::auth::AuthState::new(
            crate::auth::OidcConfig {
                issuer: "https://id.example.com/realms/stardelt".into(),
                client_id: "nova".into(),
                client_secret: crate::auth::Secret::new("test-client-secret"),
                scopes: "openid".into(),
                audiences: vec!["nova".into()],
                deploy_audiences: vec!["stardelt-deploy".into()],
                public_url: public_url.into(),
                claims: crate::auth::ClaimConfig::default(),
                session_secret: crate::auth::Secret::new("x".repeat(32)),
                device_client_id: None,
            },
            reqwest::Client::new(),
            None,
        )
    }

    fn signed_in(groups: &[&str], is_admin: bool) -> Principal {
        Principal {
            identity: crate::auth::Identity {
                sub: "person-sub".into(),
                display_name: "A Person".into(),
                email: None,
                name: None,
                groups: groups.iter().map(|g| g.to_string()).collect(),
                roles: Vec::new(),
                groups_overage: false,
                is_admin,
            },
            via: "bearer",
            access_token: None,
            client_id: None,
        }
    }

    #[test]
    fn visible_to_an_administrator_is_every_owner() {
        let admin = signed_in(&["analytics"], true);
        assert!(visible_to("analytics", &admin.identity));
        assert!(visible_to("finance", &admin.identity));
    }

    #[test]
    fn visible_to_a_member_is_their_own_group_only() {
        let member = signed_in(&["analytics"], false);
        assert!(visible_to("analytics", &member.identity));
        assert!(
            !visible_to("Analytics", &member.identity),
            "group names are case-sensitive"
        );
        assert!(
            !visible_to("finance", &member.identity),
            "unknown group does not match"
        );
    }

    async fn get_signed_in(
        state: Arc<AppState>,
        uri: &str,
        who: Option<&Principal>,
    ) -> (StatusCode, Value, axum::http::HeaderMap) {
        let app = Router::new().nest("/api", router()).with_state(state);
        let mut request = Request::builder()
            .method("GET")
            .uri(uri)
            .body(Body::empty())
            .unwrap();
        if let Some(who) = who {
            request.extensions_mut().insert(who.clone());
        }
        let response = app.oneshot(request).await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, value, headers)
    }

    #[tokio::test]
    async fn share_and_recipient_lists_are_group_filtered_and_no_store() {
        let mut accessible_share =
            share_object("sales", vec!["finance.orders.raw"], vec!["partner"]);
        accessible_share["spec"]["description"] = json!("the sales share");
        accessible_share["status"] = json!({ "phase": "Ready" });
        let foreign_share = {
            let mut share = share_object("secret", vec!["finance.hidden.t"], vec!["other"]);
            share["spec"]["ownerGroup"] = json!("finance");
            share
        };
        let accessible_recipient = {
            let mut recipient =
                recipient_object("partner", "2999-01-01T00:00:00Z", vec!["10.0.0.0/8"]);
            recipient["spec"]["displayName"] = json!("Partner BI");
            recipient["status"] = json!({ "phase": "Ready" });
            recipient
        };
        let foreign_recipient = {
            let mut recipient = recipient_object("other", "2999-01-01T00:00:00Z", vec![]);
            recipient["spec"]["ownerGroup"] = json!("finance");
            recipient
        };
        let client = start_fake(
            vec![accessible_share, foreign_share],
            vec![accessible_recipient, foreign_recipient],
        )
        .await;
        let state = crate::router_tests::test_state_with_kube(client);

        let member = signed_in(&["analytics"], false);
        let (status, body, headers) =
            get_signed_in(Arc::clone(&state), "/api/shares", Some(&member)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            headers.get("cache-control").and_then(|v| v.to_str().ok()),
            Some("no-store")
        );
        assert_eq!(
            body,
            json!([{
                "name": "sales",
                "ownerGroup": "analytics",
                "description": "the sales share",
                "tables": ["finance.orders.raw"],
                "recipients": ["partner"],
                "phase": "Ready"
            }])
        );
        let (status, body, headers) =
            get_signed_in(Arc::clone(&state), "/api/recipients", Some(&member)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            headers.get("cache-control").and_then(|v| v.to_str().ok()),
            Some("no-store")
        );
        assert_eq!(
            body,
            json!([{
                "name": "partner",
                "ownerGroup": "analytics",
                "displayName": "Partner BI",
                "expiresAt": "2999-01-01T00:00:00Z",
                "allowedIps": ["10.0.0.0/8"],
                "phase": "Ready"
            }])
        );

        let admin = signed_in(&[], true);
        let (status, body, _) =
            get_signed_in(Arc::clone(&state), "/api/shares", Some(&admin)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let names: Vec<&str> = body
            .as_array()
            .expect("an array")
            .iter()
            .filter_map(|row| row["name"].as_str())
            .collect();
        assert_eq!(names, vec!["sales", "secret"], "sorted by resource name");
        assert_eq!(
            body[1].get("description"),
            None,
            "absent description is omitted"
        );
        assert_eq!(body[1]["phase"], "Unknown", "missing status is Unknown");

        let (status, body, _) =
            get_signed_in(Arc::clone(&state), "/api/recipients", Some(&admin)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let names: Vec<&str> = body
            .as_array()
            .expect("an array")
            .iter()
            .filter_map(|row| row["name"].as_str())
            .collect();
        assert_eq!(names, vec!["other", "partner"], "sorted by resource name");
        assert_eq!(
            body[0].get("displayName"),
            None,
            "absent displayName is omitted"
        );
        assert_eq!(body[0]["phase"], "Unknown", "missing status is Unknown");

        let no_cluster = crate::router_tests::test_state();
        let (status, body, _) = get_signed_in(no_cluster, "/api/shares", Some(&member)).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["error"], "the cluster is not reachable from Nova");
        let no_cluster = crate::router_tests::test_state();
        let (status, body, _) = get_signed_in(no_cluster, "/api/recipients", Some(&member)).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["error"], "the cluster is not reachable from Nova");
    }

    async fn post_token(
        state: Arc<AppState>,
        name: &str,
        who: Option<&Principal>,
    ) -> (StatusCode, Value, axum::http::HeaderMap) {
        let app = router().with_state(state);
        let mut request = Request::builder()
            .method("POST")
            .uri(format!("/shares/recipients/{name}/token"))
            .body(Body::empty())
            .unwrap();
        if let Some(who) = who {
            request.extensions_mut().insert(who.clone());
        }
        let response = app.oneshot(request).await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, value, headers)
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn issuing_a_token_is_authorized_and_rotates_the_protocol_token() {
        let pool = crate::db::test_support::migrated_pool().await;
        let client = start_fake(
            vec![share_object(
                "sales",
                vec!["finance.orders.raw"],
                vec!["partner"],
            )],
            vec![recipient_object("partner", "2999-01-01T00:00:00Z", vec![])],
        )
        .await;
        let mut state = crate::router_tests::test_state_with_kube(client.clone());
        {
            let s = Arc::get_mut(&mut state).expect("a fresh state");
            s.db = Some(pool.clone());
            s.auth = Some(auth_with_public_url("https://nova.example.com/"));
        }
        let mut no_url_state = crate::router_tests::test_state_with_kube(client);
        {
            let s = Arc::get_mut(&mut no_url_state).expect("a fresh state");
            s.db = Some(pool.clone());
            s.auth = Some(auth_with_public_url(""));
        }

        let outsider = signed_in(&["other-group"], false);
        let (status, body, _) = post_token(Arc::clone(&state), "partner", Some(&outsider)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert_eq!(body["error"], "this recipient belongs to another group");

        let member = signed_in(&["analytics"], false);
        let (status, body, _) = post_token(Arc::clone(&state), "ghost", Some(&member)).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

        let (status, body, _) =
            post_token(Arc::clone(&no_url_state), "partner", Some(&member)).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM share_recipient_token")
            .fetch_one(&pool)
            .await
            .expect("count the token rows");
        assert_eq!(rows, 0, "no token is written without a public URL");

        let (status, body, headers) =
            post_token(Arc::clone(&state), "partner", Some(&member)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["recipient"], "partner");
        assert_eq!(
            body["endpoint"],
            "https://nova.example.com/api/delta-sharing"
        );
        assert_eq!(body["expiresAt"], "2999-01-01T00:00:00Z");
        assert_eq!(body["shareCredentialsVersion"], 1);
        assert_eq!(body["expirationTime"], "2999-01-01T00:00:00Z");
        assert_eq!(body["expirationTime"], body["expiresAt"]);
        assert_eq!(
            headers.get("cache-control").and_then(|v| v.to_str().ok()),
            Some("no-store")
        );
        let first_token = body["bearerToken"]
            .as_str()
            .expect("a bearer token")
            .to_string();
        assert!(first_token.starts_with("stsh_"));
        let stored: String = sqlx::query_scalar(
            "SELECT token_sha256 FROM share_recipient_token WHERE recipient = 'partner'",
        )
        .fetch_one(&pool)
        .await
        .expect("read the stored digest");
        assert_eq!(stored, digest_hex(&first_token));
        assert_ne!(stored, first_token);

        let admin = signed_in(&[], true);
        let (status, body, _) = post_token(Arc::clone(&state), "partner", Some(&admin)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let second_token = body["bearerToken"]
            .as_str()
            .expect("a bearer token")
            .to_string();
        assert_ne!(first_token, second_token);

        // No principal (dev mode) acts as the development administrator.
        let (status, body, _) = post_token(Arc::clone(&state), "partner", None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let third_token = body["bearerToken"]
            .as_str()
            .expect("a bearer token")
            .to_string();
        assert_ne!(second_token, third_token);

        for old_token in [&first_token, &second_token] {
            let (status, body, _) = get_json(
                Arc::clone(&state),
                "/delta-sharing/shares",
                Some(old_token),
                None,
            )
            .await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
            assert_eq!(body["errorCode"], "UNAUTHORIZED", "{body}");
        }

        let (status, body, _) = get_json(
            Arc::clone(&state),
            "/delta-sharing/shares",
            Some(&third_token),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body, json!({ "items": [{ "name": "sales" }] }));
    }

    #[tokio::test]
    async fn oidc_boundary_exempts_delta_sharing_and_protects_token_issuance() {
        let mut state = crate::router_tests::test_state();
        let auth = auth_with_public_url("https://nova.example.com");
        Arc::get_mut(&mut state).expect("a fresh state").auth = Some(auth.clone());
        let ctx = crate::auth::AuthContext {
            auth,
            app: state.clone(),
        };
        let protected = crate::api_router().route_layer(axum::middleware::from_fn_with_state(
            ctx,
            crate::auth::require_auth,
        ));
        let api = Router::new().merge(crate::public_router()).merge(protected);
        let app: Router = Router::new().nest("/api", api).with_state(state);

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/delta-sharing/shares")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["errorCode"], "UNAUTHORIZED", "{body}");

        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/shares/recipients/partner/token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert!(
            body.get("errorCode").is_none(),
            "the issuance route sits behind require_auth, not the protocol bearer check: {body}"
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn recreating_a_recipient_name_does_not_revive_its_old_token() {
        let pool = crate::db::test_support::migrated_pool().await;
        let member = signed_in(&["analytics"], false);
        let share = || {
            vec![share_object(
                "sales",
                vec!["finance.orders.raw"],
                vec!["partner", "legacy"],
            )]
        };
        let client_a = start_fake(
            share(),
            vec![recipient_object("partner", "2999-01-01T00:00:00Z", vec![])],
        )
        .await;
        let mut state_a = crate::router_tests::test_state_with_kube(client_a);
        {
            let s = Arc::get_mut(&mut state_a).expect("a fresh state");
            s.db = Some(pool.clone());
            s.auth = Some(auth_with_public_url("https://nova.example.com/"));
        }
        let (status, body, _) = post_token(Arc::clone(&state_a), "partner", Some(&member)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let old_token = body["bearerToken"]
            .as_str()
            .expect("a bearer token")
            .to_string();

        // Same Recipient name, new uid: the fake server now answers the recreated object.
        let mut recreated = recipient_object("partner", "2999-01-01T00:00:00Z", vec![]);
        recreated["metadata"]["uid"] = json!("uid-partner-recreated");
        let client_b = start_fake(
            share(),
            vec![
                recreated,
                recipient_object("legacy", "2999-01-01T00:00:00Z", vec![]),
            ],
        )
        .await;
        let mut state_b = crate::router_tests::test_state_with_kube(client_b);
        {
            let s = Arc::get_mut(&mut state_b).expect("a fresh state");
            s.db = Some(pool.clone());
            s.auth = Some(auth_with_public_url("https://nova.example.com/"));
        }

        let (status, body, _) = get_json(
            Arc::clone(&state_b),
            "/delta-sharing/shares",
            Some(&old_token),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
        assert_eq!(body["errorCode"], "UNAUTHORIZED", "{body}");

        let (status, body, _) = post_token(Arc::clone(&state_b), "partner", Some(&member)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let new_token_value = body["bearerToken"]
            .as_str()
            .expect("a bearer token")
            .to_string();
        assert_ne!(old_token, new_token_value);
        let (status, body, _) = get_json(
            Arc::clone(&state_b),
            "/delta-sharing/shares",
            Some(&new_token_value),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body, json!({ "items": [{ "name": "sales" }] }));

        let empty_uid_token = new_token().expect("a token");
        insert_token_row_with_uid(&pool, "legacy", "", &empty_uid_token).await;
        let (status, body, _) = get_json(
            Arc::clone(&state_b),
            "/delta-sharing/shares",
            Some(&empty_uid_token),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
        assert_eq!(body["errorCode"], "UNAUTHORIZED", "{body}");
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn token_row_stores_only_the_digest_and_reissuing_replaces_it() {
        let pool = crate::db::test_support::fresh_pool().await;
        crate::db::migrate(&pool)
            .await
            .expect("apply the migrations");

        let first = new_token().expect("a token");
        store_token(&pool, "partner", "uid-a", &first, "alice")
            .await
            .expect("store the first token");
        let rows: Vec<(String, String, String, String)> = sqlx::query_as(
            "SELECT recipient, recipient_uid, token_sha256, issued_by FROM share_recipient_token",
        )
        .fetch_all(&pool)
        .await
        .expect("read the token row back");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, "partner");
        assert_eq!(rows[0].1, "uid-a");
        assert_eq!(rows[0].2, digest_hex(&first));
        assert_ne!(
            rows[0].2, first,
            "the stored value is the digest, never the token"
        );
        assert_eq!(rows[0].3, "alice");

        let second = new_token().expect("a token");
        store_token(&pool, "partner", "uid-b", &second, "bob")
            .await
            .expect("replace the token");
        let rows: Vec<(String, String, String, String)> = sqlx::query_as(
            "SELECT recipient, recipient_uid, token_sha256, issued_by FROM share_recipient_token",
        )
        .fetch_all(&pool)
        .await
        .expect("read the replaced row back");
        assert_eq!(rows.len(), 1, "re-issuing replaces the row");
        assert_eq!(rows[0].0, "partner");
        assert_eq!(rows[0].1, "uid-b");
        assert_eq!(rows[0].2, digest_hex(&second));
        assert_ne!(
            rows[0].2, second,
            "the stored value is the digest, never the token"
        );
        assert_ne!(rows[0].2, digest_hex(&first), "the old token is gone");
        assert_eq!(rows[0].3, "bob");
    }

    // --- Delta Sharing query route: Avro manifests and presigned file actions ---------

    use apache_avro::types::Value as AvroTestValue;

    const MANIFEST_LIST_SCHEMA: &str = r#"{"type":"record","name":"manifest_file","fields":[{"name":"manifest_path","type":"string"},{"name":"content","type":"int","default":0}]}"#;
    const MANIFEST_LIST_NULLABLE_SCHEMA: &str = r#"{"type":"record","name":"manifest_file","fields":[{"name":"manifest_path","type":["null","string"],"default":null},{"name":"content","type":"int","default":0}]}"#;
    const MANIFEST_SCHEMA: &str = r#"{"type":"record","name":"manifest_entry","fields":[{"name":"status","type":"int"},{"name":"data_file","type":{"type":"record","name":"r102","fields":[{"name":"content","type":"int"},{"name":"file_path","type":"string"},{"name":"file_size_in_bytes","type":"long"},{"name":"record_count","type":"long"},{"name":"partition","type":{"type":"record","name":"r102_partition","fields":[]}}]}}]}"#;
    const MANIFEST_SCHEMA_NULLABLE: &str = r#"{"type":"record","name":"manifest_entry","fields":[{"name":"status","type":"int"},{"name":"data_file","type":{"type":"record","name":"r102","fields":[{"name":"content","type":"int"},{"name":"file_path","type":"string"},{"name":"file_size_in_bytes","type":"long"},{"name":"record_count","type":"long"},{"name":"partition","type":{"type":"record","name":"r102_partition","fields":[{"name":"dt","type":["null","string"],"default":null}]}}]}}]}"#;

    fn avro_bytes(schema: &str, records: Vec<AvroTestValue>) -> Vec<u8> {
        let schema = apache_avro::Schema::parse_str(schema).expect("the Avro schema");
        let mut writer = apache_avro::Writer::new(&schema, Vec::new()).expect("an Avro writer");
        for record in records {
            writer.append_value(record).expect("write an Avro record");
        }
        writer.into_inner().expect("the Avro bytes")
    }

    fn manifest_list_record(path: &str, content: i32) -> AvroTestValue {
        AvroTestValue::Record(vec![
            (
                "manifest_path".to_string(),
                AvroTestValue::String(path.to_string()),
            ),
            ("content".to_string(), AvroTestValue::Int(content)),
        ])
    }

    fn manifest_list_record_nullable(path: &str, content: i32) -> AvroTestValue {
        AvroTestValue::Record(vec![
            (
                "manifest_path".to_string(),
                AvroTestValue::Union(1, Box::new(AvroTestValue::String(path.to_string()))),
            ),
            ("content".to_string(), AvroTestValue::Int(content)),
        ])
    }

    fn manifest_entry(
        status: i32,
        content: i32,
        path: &str,
        size: i64,
        record_count: i64,
    ) -> AvroTestValue {
        manifest_entry_with_partition(status, content, path, size, record_count, vec![])
    }

    fn manifest_entry_with_partition(
        status: i32,
        content: i32,
        path: &str,
        size: i64,
        record_count: i64,
        partition: Vec<(String, AvroTestValue)>,
    ) -> AvroTestValue {
        AvroTestValue::Record(vec![
            ("status".to_string(), AvroTestValue::Int(status)),
            (
                "data_file".to_string(),
                AvroTestValue::Record(vec![
                    ("content".to_string(), AvroTestValue::Int(content)),
                    (
                        "file_path".to_string(),
                        AvroTestValue::String(path.to_string()),
                    ),
                    ("file_size_in_bytes".to_string(), AvroTestValue::Long(size)),
                    (
                        "record_count".to_string(),
                        AvroTestValue::Long(record_count),
                    ),
                    ("partition".to_string(), AvroTestValue::Record(partition)),
                ]),
            ),
        ])
    }

    async fn start_fake_s3(objects: Vec<(String, Vec<u8>)>) -> String {
        async fn get_object(
            State(objects): State<Arc<HashMap<String, Vec<u8>>>>,
            uri: axum::http::Uri,
        ) -> Response {
            let key = uri.path().trim_start_matches('/').to_string();
            match objects.get(&key) {
                Some(bytes) => bytes.clone().into_response(),
                None => StatusCode::NOT_FOUND.into_response(),
            }
        }
        let objects: Arc<HashMap<String, Vec<u8>>> = Arc::new(objects.into_iter().collect());
        let app = Router::new().fallback(get_object).with_state(objects);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    fn notebook_store(s3_url: &str) -> crate::notebooks::NotebookStore {
        crate::notebooks::NotebookStore::new(
            reqwest::Client::new(),
            crate::notebooks::NotebookConfig {
                endpoint: url::Url::parse(s3_url).expect("fake S3 URL"),
                access_key: "test-access-key".into(),
                secret_key: crate::auth::Secret::new("test-secret-key"),
                bucket: "notebooks".into(),
            },
        )
        .expect("a notebook store")
    }

    async fn state_with_s3(s3_url: &str) -> Arc<AppState> {
        let mut state = crate::router_tests::test_state();
        Arc::get_mut(&mut state).expect("a fresh state").notebooks = Some(notebook_store(s3_url));
        state
    }

    fn snapshot_metadata() -> Value {
        json!({
            "location": "s3://warehouse/finance/orders/raw",
            "current-snapshot-id": 1,
            "snapshots": [{
                "snapshot-id": 1,
                "manifest-list": "s3://warehouse/finance/orders/raw/metadata/snap-1.avro"
            }]
        })
    }

    #[test]
    fn s3_parts_accepts_in_table_paths() {
        let location = "s3://warehouse/finance/orders/raw";
        assert_eq!(
            s3_parts("s3://warehouse/finance/orders/raw/data/a.parquet", location),
            Ok((
                "warehouse".to_string(),
                "finance/orders/raw/data/a.parquet".to_string()
            ))
        );
        assert_eq!(
            s3_parts("data/a.parquet", "s3://warehouse/finance/orders/raw/"),
            Ok((
                "warehouse".to_string(),
                "finance/orders/raw/data/a.parquet".to_string()
            ))
        );
    }

    #[test]
    fn s3_parts_rejects_paths_outside_the_table() {
        let location = "s3://warehouse/finance/orders/raw";
        for path in [
            "s3://other-bucket/finance/orders/raw/data/a.parquet",
            "s3://warehouse/finance/orders/raw2/data/a.parquet",
            "../other/a.parquet",
            "s3://warehouse/finance/orders/raw/../other/a.parquet",
        ] {
            assert!(s3_parts(path, location).is_err(), "{path} must be refused");
        }
        assert!(s3_parts("data/a.parquet", "file:///tmp/table").is_err());
    }

    #[tokio::test]
    async fn snapshot_files_reads_data_files_from_every_manifest_in_order() {
        let manifest_list = avro_bytes(
            MANIFEST_LIST_SCHEMA,
            vec![
                manifest_list_record("s3://warehouse/finance/orders/raw/metadata/m1.avro", 0),
                manifest_list_record("s3://warehouse/finance/orders/raw/metadata/m2.avro", 0),
            ],
        );
        let m1 = avro_bytes(
            MANIFEST_SCHEMA,
            vec![manifest_entry(
                0,
                0,
                "s3://warehouse/finance/orders/raw/data/a.parquet",
                100,
                2,
            )],
        );
        let m2 = avro_bytes(
            MANIFEST_SCHEMA,
            vec![manifest_entry(
                1,
                0,
                "s3://warehouse/finance/orders/raw/data/b.parquet",
                200,
                3,
            )],
        );
        let s3_url = start_fake_s3(vec![
            (
                "warehouse/finance/orders/raw/metadata/snap-1.avro".to_string(),
                manifest_list,
            ),
            (
                "warehouse/finance/orders/raw/metadata/m1.avro".to_string(),
                m1,
            ),
            (
                "warehouse/finance/orders/raw/metadata/m2.avro".to_string(),
                m2,
            ),
        ])
        .await;
        let state = state_with_s3(&s3_url).await;
        let files = snapshot_files(
            &state,
            &snapshot_metadata(),
            "s3://warehouse/finance/orders/raw/metadata/v1",
        )
        .await
        .expect("the snapshot files");
        assert_eq!(
            files,
            vec![
                SharedFile {
                    path: "s3://warehouse/finance/orders/raw/data/a.parquet".into(),
                    size: 100,
                    record_count: 2,
                    partition_values: serde_json::Map::new(),
                },
                SharedFile {
                    path: "s3://warehouse/finance/orders/raw/data/b.parquet".into(),
                    size: 200,
                    record_count: 3,
                    partition_values: serde_json::Map::new(),
                },
            ]
        );
    }

    #[tokio::test]
    async fn snapshot_files_counts_delete_files_and_refuses() {
        let manifest_list = avro_bytes(
            MANIFEST_LIST_SCHEMA,
            vec![manifest_list_record(
                "s3://warehouse/finance/orders/raw/metadata/m1.avro",
                0,
            )],
        );
        let m1 = avro_bytes(
            MANIFEST_SCHEMA,
            vec![
                manifest_entry(
                    0,
                    1,
                    "s3://warehouse/finance/orders/raw/data/deletes.parquet",
                    50,
                    1,
                ),
                manifest_entry(
                    0,
                    0,
                    "s3://warehouse/finance/orders/raw/data/a.parquet",
                    100,
                    2,
                ),
            ],
        );
        let s3_url = start_fake_s3(vec![
            (
                "warehouse/finance/orders/raw/metadata/snap-1.avro".to_string(),
                manifest_list,
            ),
            (
                "warehouse/finance/orders/raw/metadata/m1.avro".to_string(),
                m1,
            ),
        ])
        .await;
        let state = state_with_s3(&s3_url).await;
        let result = snapshot_files(&state, &snapshot_metadata(), "unused").await;
        assert_eq!(result, Err(FilesError::DeleteFiles(1)));
    }

    #[tokio::test]
    async fn snapshot_files_counts_equality_delete_files_and_refuses() {
        let manifest_list = avro_bytes(
            MANIFEST_LIST_SCHEMA,
            vec![manifest_list_record(
                "s3://warehouse/finance/orders/raw/metadata/m1.avro",
                0,
            )],
        );
        let m1 = avro_bytes(
            MANIFEST_SCHEMA,
            vec![
                manifest_entry(
                    0,
                    2,
                    "s3://warehouse/finance/orders/raw/data/equality-deletes.parquet",
                    50,
                    1,
                ),
                manifest_entry(
                    0,
                    0,
                    "s3://warehouse/finance/orders/raw/data/a.parquet",
                    100,
                    2,
                ),
            ],
        );
        let s3_url = start_fake_s3(vec![
            (
                "warehouse/finance/orders/raw/metadata/snap-1.avro".to_string(),
                manifest_list,
            ),
            (
                "warehouse/finance/orders/raw/metadata/m1.avro".to_string(),
                m1,
            ),
        ])
        .await;
        let state = state_with_s3(&s3_url).await;
        let result = snapshot_files(&state, &snapshot_metadata(), "unused").await;
        assert_eq!(result, Err(FilesError::DeleteFiles(1)));
    }

    #[tokio::test]
    async fn snapshot_files_refuses_unknown_data_file_content_type() {
        let manifest_list = avro_bytes(
            MANIFEST_LIST_SCHEMA,
            vec![manifest_list_record(
                "s3://warehouse/finance/orders/raw/metadata/m1.avro",
                0,
            )],
        );
        let m1 = avro_bytes(
            MANIFEST_SCHEMA,
            vec![manifest_entry(
                0,
                3,
                "s3://warehouse/finance/orders/raw/data/unknown.parquet",
                50,
                1,
            )],
        );
        let s3_url = start_fake_s3(vec![
            (
                "warehouse/finance/orders/raw/metadata/snap-1.avro".to_string(),
                manifest_list,
            ),
            (
                "warehouse/finance/orders/raw/metadata/m1.avro".to_string(),
                m1,
            ),
        ])
        .await;
        let state = state_with_s3(&s3_url).await;
        let result = snapshot_files(&state, &snapshot_metadata(), "unused").await;
        assert_eq!(
            result,
            Err(FilesError::Unavailable(
                "unsupported Iceberg data_file content type: 3".to_string()
            ))
        );
    }

    #[tokio::test]
    async fn snapshot_files_skips_status_two_entries() {
        let manifest_list = avro_bytes(
            MANIFEST_LIST_NULLABLE_SCHEMA,
            vec![manifest_list_record_nullable(
                "s3://warehouse/finance/orders/raw/metadata/m1.avro",
                0,
            )],
        );
        let m1 = avro_bytes(
            MANIFEST_SCHEMA,
            vec![
                manifest_entry(
                    0,
                    0,
                    "s3://warehouse/finance/orders/raw/data/kept.parquet",
                    100,
                    2,
                ),
                manifest_entry(
                    2,
                    0,
                    "s3://warehouse/finance/orders/raw/data/deleted.parquet",
                    999,
                    9,
                ),
            ],
        );
        let s3_url = start_fake_s3(vec![
            (
                "warehouse/finance/orders/raw/metadata/snap-1.avro".to_string(),
                manifest_list,
            ),
            (
                "warehouse/finance/orders/raw/metadata/m1.avro".to_string(),
                m1,
            ),
        ])
        .await;
        let state = state_with_s3(&s3_url).await;
        let files = snapshot_files(&state, &snapshot_metadata(), "unused")
            .await
            .expect("the snapshot files");
        assert_eq!(
            files,
            vec![SharedFile {
                path: "s3://warehouse/finance/orders/raw/data/kept.parquet".into(),
                size: 100,
                record_count: 2,
                partition_values: serde_json::Map::new(),
            }]
        );
    }

    #[tokio::test]
    async fn snapshot_files_reads_nullable_partition_values_and_relative_file_paths() {
        let manifest_list = avro_bytes(
            MANIFEST_LIST_SCHEMA,
            vec![manifest_list_record(
                "s3://warehouse/finance/orders/raw/metadata/m1.avro",
                0,
            )],
        );
        let m1 = avro_bytes(
            MANIFEST_SCHEMA_NULLABLE,
            vec![
                manifest_entry_with_partition(
                    0,
                    0,
                    "data/with-dt.parquet",
                    100,
                    2,
                    vec![(
                        "dt".to_string(),
                        AvroTestValue::Union(
                            1,
                            Box::new(AvroTestValue::String("2026-12-21".into())),
                        ),
                    )],
                ),
                manifest_entry_with_partition(
                    0,
                    0,
                    "data/without-dt.parquet",
                    200,
                    3,
                    vec![(
                        "dt".to_string(),
                        AvroTestValue::Union(0, Box::new(AvroTestValue::Null)),
                    )],
                ),
            ],
        );
        let s3_url = start_fake_s3(vec![
            (
                "warehouse/finance/orders/raw/metadata/snap-1.avro".to_string(),
                manifest_list,
            ),
            (
                "warehouse/finance/orders/raw/metadata/m1.avro".to_string(),
                m1,
            ),
        ])
        .await;
        let state = state_with_s3(&s3_url).await;
        let files = snapshot_files(&state, &snapshot_metadata(), "unused")
            .await
            .expect("the snapshot files");
        assert_eq!(files.len(), 2);
        assert_eq!(files[0].path, "data/with-dt.parquet");
        assert_eq!(files[0].partition_values["dt"], json!("2026-12-21"));
        assert_eq!(files[1].path, "data/without-dt.parquet");
        assert_eq!(files[1].partition_values["dt"], Value::Null);
    }

    async fn post_raw(
        state: Arc<AppState>,
        uri: &str,
        token: Option<&str>,
        body: &str,
    ) -> (StatusCode, Vec<u8>, axum::http::HeaderMap) {
        let app = public_router().with_state(state);
        let mut builder = Request::builder().method("POST").uri(uri);
        if let Some(token) = token {
            builder = builder.header("authorization", format!("Bearer {token}"));
        }
        let response = app
            .oneshot(builder.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, bytes.to_vec(), headers)
    }

    async fn query_route_state(
        pool: &sqlx::PgPool,
        s3_objects: Vec<(String, Vec<u8>)>,
    ) -> (Arc<AppState>, String) {
        let s3_url = start_fake_s3(s3_objects).await;
        let lakekeeper_url = start_fake_lakekeeper(load_table_metadata()).await;
        let client = start_fake(
            vec![share_object(
                "sales",
                vec!["finance.orders.raw"],
                vec!["partner"],
            )],
            vec![recipient_object("partner", "2999-01-01T00:00:00Z", vec![])],
        )
        .await;
        let mut state = crate::router_tests::test_state_with_kube(client);
        {
            let s = Arc::get_mut(&mut state).expect("a fresh state");
            s.db = Some(pool.clone());
            s.lakekeeper_url = lakekeeper_url;
            s.notebooks = Some(notebook_store(&s3_url));
        }
        (state, s3_url)
    }

    fn data_manifests() -> Vec<(String, Vec<u8>)> {
        let manifest_list = avro_bytes(
            MANIFEST_LIST_SCHEMA,
            vec![
                manifest_list_record("s3://warehouse/finance/orders/raw/metadata/m1.avro", 0),
                manifest_list_record("s3://warehouse/finance/orders/raw/metadata/m2.avro", 0),
            ],
        );
        let m1 = avro_bytes(
            MANIFEST_SCHEMA,
            vec![manifest_entry(
                0,
                0,
                "s3://warehouse/finance/orders/raw/data/a.parquet",
                100,
                2,
            )],
        );
        let m2 = avro_bytes(
            MANIFEST_SCHEMA,
            vec![manifest_entry(
                0,
                0,
                "s3://warehouse/finance/orders/raw/data/b.parquet",
                200,
                3,
            )],
        );
        vec![
            (
                "warehouse/finance/orders/raw/metadata/snap-1.avro".to_string(),
                manifest_list,
            ),
            (
                "warehouse/finance/orders/raw/metadata/m1.avro".to_string(),
                m1,
            ),
            (
                "warehouse/finance/orders/raw/metadata/m2.avro".to_string(),
                m2,
            ),
        ]
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn query_route_answers_presigned_file_actions() {
        let pool = crate::db::test_support::migrated_pool().await;
        let partner_token = new_token().expect("a token");
        insert_token_row(&pool, "partner", &partner_token).await;
        let (state, s3_url) = query_route_state(&pool, data_manifests()).await;
        let uri = "/delta-sharing/shares/sales/schemas/finance.orders/tables/raw/query";

        let (status, bytes, headers) =
            post_raw(Arc::clone(&state), uri, Some(&partner_token), "").await;
        let text = String::from_utf8(bytes.clone()).expect("utf-8");
        assert_eq!(status, StatusCode::OK, "{text}");
        assert_eq!(
            headers.get("content-type").and_then(|v| v.to_str().ok()),
            Some("application/x-ndjson")
        );
        assert_eq!(
            headers
                .get("delta-table-version")
                .and_then(|v| v.to_str().ok()),
            Some("1")
        );
        assert_eq!(
            headers.get("cache-control").and_then(|v| v.to_str().ok()),
            Some("no-store")
        );
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 4, "{text}");
        let protocol: Value = serde_json::from_str(lines[0]).expect("protocol JSON");
        assert_eq!(protocol, json!({"protocol": {"minReaderVersion": 1}}));
        let metadata_line: Value = serde_json::from_str(lines[1]).expect("metaData JSON");
        assert_eq!(
            metadata_line["metaData"]["id"],
            "5f8a1c2e-1b2d-4c3a-9f6e-2a7b8c9d0e1f"
        );
        assert_eq!(metadata_line["metaData"]["version"], 1);

        let first: Value = serde_json::from_str(lines[2]).expect("file JSON");
        let first_file = &first["file"];
        assert_eq!(
            first_file["id"],
            "s3://warehouse/finance/orders/raw/data/a.parquet"
        );
        assert_eq!(first_file["size"], 100);
        assert_eq!(first_file["partitionValues"], json!({}));
        let first_url = first_file["url"].as_str().expect("a presigned URL");
        assert!(first_url.starts_with(&s3_url), "{first_url}");
        assert!(first_url.contains("X-Amz-Signature="), "{first_url}");
        let first_stats: Value =
            serde_json::from_str(first_file["stats"].as_str().expect("stats string"))
                .expect("stats JSON");
        assert_eq!(
            first_stats,
            json!({"numRecords": 2, "minValues": {}, "maxValues": {}, "nullCount": {}})
        );

        let second: Value = serde_json::from_str(lines[3]).expect("file JSON");
        let second_file = &second["file"];
        assert_eq!(
            second_file["id"],
            "s3://warehouse/finance/orders/raw/data/b.parquet"
        );
        assert_eq!(second_file["size"], 200);
        let second_url = second_file["url"].as_str().expect("a presigned URL");
        assert!(second_url.starts_with(&s3_url), "{second_url}");
        assert!(second_url.contains("X-Amz-Signature="), "{second_url}");

        // The handler reads no request body: an invalid body still answers the same.
        let (status, bytes, _) =
            post_raw(Arc::clone(&state), uri, Some(&partner_token), "not json").await;
        assert_eq!(
            status,
            StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&bytes)
        );

        let (status, bytes, _) = post_raw(
            Arc::clone(&state),
            "/delta-sharing/shares/sales/schemas/finance.orders/tables/missing/query",
            Some(&partner_token),
            "",
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let body: Value = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(body["errorCode"], "TABLE_NOT_FOUND", "{body}");

        let (status, bytes, _) = post_raw(Arc::clone(&state), uri, None, "").await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let body: Value = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(body["errorCode"], "UNAUTHORIZED", "{body}");
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn query_route_refuses_a_table_with_delete_files() {
        let pool = crate::db::test_support::migrated_pool().await;
        let partner_token = new_token().expect("a token");
        insert_token_row(&pool, "partner", &partner_token).await;
        let manifest_list = avro_bytes(
            MANIFEST_LIST_SCHEMA,
            vec![manifest_list_record(
                "s3://warehouse/finance/orders/raw/metadata/m1.avro",
                0,
            )],
        );
        let m1 = avro_bytes(
            MANIFEST_SCHEMA,
            vec![
                manifest_entry(
                    0,
                    1,
                    "s3://warehouse/finance/orders/raw/data/deletes.parquet",
                    50,
                    1,
                ),
                manifest_entry(
                    0,
                    0,
                    "s3://warehouse/finance/orders/raw/data/a.parquet",
                    100,
                    2,
                ),
            ],
        );
        let (state, _) = query_route_state(
            &pool,
            vec![
                (
                    "warehouse/finance/orders/raw/metadata/snap-1.avro".to_string(),
                    manifest_list,
                ),
                (
                    "warehouse/finance/orders/raw/metadata/m1.avro".to_string(),
                    m1,
                ),
            ],
        )
        .await;
        let (status, bytes, _) = post_raw(
            Arc::clone(&state),
            "/delta-sharing/shares/sales/schemas/finance.orders/tables/raw/query",
            Some(&partner_token),
            "",
        )
        .await;
        let text = String::from_utf8(bytes).expect("utf-8");
        assert_eq!(status, StatusCode::CONFLICT, "{text}");
        assert!(!text.contains("X-Amz-Signature"), "{text}");
        assert!(!text.contains("\"url\""), "{text}");
        let body: Value = serde_json::from_str(&text).expect("json");
        assert_eq!(body["errorCode"], "DELETE_FILES_UNSUPPORTED", "{body}");
        assert_eq!(
            body["message"],
            "table raw has Iceberg v2 delete files (1); refusing to share"
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn query_route_refuses_a_table_with_equality_delete_files() {
        let pool = crate::db::test_support::migrated_pool().await;
        let partner_token = new_token().expect("a token");
        insert_token_row(&pool, "partner", &partner_token).await;
        let manifest_list = avro_bytes(
            MANIFEST_LIST_SCHEMA,
            vec![manifest_list_record(
                "s3://warehouse/finance/orders/raw/metadata/m1.avro",
                0,
            )],
        );
        let m1 = avro_bytes(
            MANIFEST_SCHEMA,
            vec![
                manifest_entry(
                    0,
                    2,
                    "s3://warehouse/finance/orders/raw/data/equality-deletes.parquet",
                    50,
                    1,
                ),
                manifest_entry(
                    0,
                    0,
                    "s3://warehouse/finance/orders/raw/data/a.parquet",
                    100,
                    2,
                ),
            ],
        );
        let (state, _) = query_route_state(
            &pool,
            vec![
                (
                    "warehouse/finance/orders/raw/metadata/snap-1.avro".to_string(),
                    manifest_list,
                ),
                (
                    "warehouse/finance/orders/raw/metadata/m1.avro".to_string(),
                    m1,
                ),
            ],
        )
        .await;
        let (status, bytes, _) = post_raw(
            Arc::clone(&state),
            "/delta-sharing/shares/sales/schemas/finance.orders/tables/raw/query",
            Some(&partner_token),
            "",
        )
        .await;
        let text = String::from_utf8(bytes).expect("utf-8");
        assert_eq!(status, StatusCode::CONFLICT, "{text}");
        assert!(!text.contains("X-Amz-Signature"), "{text}");
        assert!(!text.contains("\"url\""), "{text}");
        let body: Value = serde_json::from_str(&text).expect("json");
        assert_eq!(body["errorCode"], "DELETE_FILES_UNSUPPORTED", "{body}");
        assert_eq!(
            body["message"],
            "table raw has Iceberg v2 delete files (1); refusing to share"
        );
    }
}
