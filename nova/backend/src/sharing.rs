//! Table sharing over the Delta Sharing protocol (stardelt/stardelt#49 slice 2):
//! recipient bootstrap tokens and the discovery routes a Delta Sharing client calls first.
//!
//! A Delta Sharing profile is the small JSON document a recipient imports into its client:
//! `{"recipient": "<name>", "endpoint": "<NOVA_PUBLIC_URL>/api/delta-sharing",
//! "bearerToken": "<token>", "expiresAt": "<spec.expiresAt>"}`. An administrator or a member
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

use axum::{
    Extension, Json, Router,
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use kube::Api;
use kube::api::ListParams;
use serde_json::json;
use sha2::{Digest, Sha256};
use stardelt_crds::recipient::{Recipient, RecipientSpec};
use stardelt_crds::share::Share;

use crate::AppState;
use crate::auth::{Identity, Principal};
use crate::error::Fail;

pub(crate) fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/shares/recipients/{name}/token", post(issue_token))
        .route_layer(axum::middleware::from_fn(crate::notebooks::no_store))
}

pub(crate) fn public_router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/delta-sharing/shares", get(list_shares))
        .route("/delta-sharing/shares/{share}/schemas", get(list_schemas))
        .route(
            "/delta-sharing/shares/{share}/schemas/{schema}/tables",
            get(list_tables),
        )
        .route_layer(axum::middleware::from_fn(crate::notebooks::no_store))
}

/// `POST /api/shares/recipients/{name}/token`: issue (or replace) one recipient's bearer
/// token and answer the Delta Sharing profile that carries it, once.
async fn issue_token(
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
    if store_token(db, &name, &token, &who.sub).await.is_err() {
        return Fail::new(StatusCode::BAD_GATEWAY, "the state store did not answer")
            .into_response();
    }
    audit_token_issued(&name, &who);
    let mut response = Json(json!({
        "recipient": name,
        "endpoint": endpoint,
        "bearerToken": token,
        "expiresAt": recipient.spec.expires_at,
    }))
    .into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn store_token(
    pool: &sqlx::PgPool,
    recipient: &str,
    token: &str,
    issued_by: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO share_recipient_token (recipient, token_sha256, issued_by) \
         VALUES ($1, $2, $3) \
         ON CONFLICT (recipient) DO UPDATE SET \
             token_sha256 = EXCLUDED.token_sha256, \
             issued_at = now(), \
             issued_by = EXCLUDED.issued_by",
    )
    .bind(recipient)
    .bind(digest_hex(token))
    .bind(issued_by)
    .execute(pool)
    .await
    .map(|_| ())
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
    let mut response = (
        status,
        Json(json!({ "errorCode": code, "message": message })),
    )
        .into_response();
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
    let recipient_name = match sqlx::query_scalar::<_, String>(
        "SELECT recipient FROM share_recipient_token WHERE token_sha256 = $1",
    )
    .bind(digest_hex(token))
    .fetch_optional(db)
    .await
    {
        Ok(Some(name)) => name,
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

async fn list_shares(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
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
    let items: Vec<_> = names
        .into_iter()
        .map(|name| json!({ "name": name }))
        .collect();
    Json(json!({ "items": items })).into_response()
}

async fn list_schemas(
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
    let items: Vec<_> = names
        .into_iter()
        .map(|name| json!({ "name": name, "share": share_name }))
        .collect();
    Json(json!({ "items": items })).into_response()
}

async fn list_tables(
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
    let items: Vec<_> = names
        .into_iter()
        .map(|name| json!({ "name": name, "share": share_name, "schema": schema_name }))
        .collect();
    Json(json!({ "items": items })).into_response()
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

    fn recipient_object(name: &str, expires_at: &str, allowed_ips: Vec<&str>) -> Value {
        json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Recipient",
            "metadata": { "name": name, "namespace": "stardelt" },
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
        sqlx::query(
            "INSERT INTO share_recipient_token (recipient, token_sha256, issued_by) \
             VALUES ($1, $2, $3)",
        )
        .bind(recipient)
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
    async fn token_row_stores_only_the_digest_and_reissuing_replaces_it() {
        let pool = crate::db::test_support::fresh_pool().await;
        crate::db::migrate(&pool)
            .await
            .expect("apply the migrations");

        let first = new_token().expect("a token");
        store_token(&pool, "partner", &first, "alice")
            .await
            .expect("store the first token");
        let rows: Vec<(String, String, String)> =
            sqlx::query_as("SELECT recipient, token_sha256, issued_by FROM share_recipient_token")
                .fetch_all(&pool)
                .await
                .expect("read the token row back");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, "partner");
        assert_eq!(rows[0].1, digest_hex(&first));
        assert_ne!(
            rows[0].1, first,
            "the stored value is the digest, never the token"
        );
        assert_eq!(rows[0].2, "alice");

        let second = new_token().expect("a token");
        store_token(&pool, "partner", &second, "bob")
            .await
            .expect("replace the token");
        let rows: Vec<(String, String, String)> =
            sqlx::query_as("SELECT recipient, token_sha256, issued_by FROM share_recipient_token")
                .fetch_all(&pool)
                .await
                .expect("read the replaced row back");
        assert_eq!(rows.len(), 1, "re-issuing replaces the row");
        assert_eq!(rows[0].0, "partner");
        assert_eq!(rows[0].1, digest_hex(&second));
        assert_ne!(
            rows[0].1, second,
            "the stored value is the digest, never the token"
        );
        assert_ne!(rows[0].1, digest_hex(&first), "the old token is gone");
        assert_eq!(rows[0].2, "bob");
    }
}
